"""第七轮代码审计回归用例。

覆盖：
  1. 缩容后扩容按「当前数量」生成 worker 名，与存活 worker 重名导致静默不扩容；
  2. 重启恢复把任务标为 FAILED 时，页面/批次仍停在 processing（详情持续显示处理中）；
  3. cancel_unfinished_batches 只能收尾非终态批次。
"""

import asyncio

import pytest

import core.task_queue as tq
from models.database import DatabaseManager, PageBatchModel, TaskModel, TaskStatus, TaskType


class _BlockingQueue:
    async def get(self, timeout=5.0):
        await asyncio.sleep(3600)


class _FakePageModel:
    def __init__(self):
        self.calls = []

    async def cancel_unfinished_pages(self, task_id, error_message=None):
        self.calls.append((task_id, error_message))
        return True


class _FakeBatchModel:
    def __init__(self):
        self.calls = []

    async def cancel_unfinished_batches(self, task_id):
        self.calls.append(task_id)
        return True


class _FakeTaskModel:
    def __init__(self, tasks):
        self._tasks = tasks
        self.status_updates = []

    async def get_tasks_by_status(self, status):
        return list(self._tasks) if status == TaskStatus.PROCESSING else []

    async def update_task_status(self, task_id, status, error_message=None, **kwargs):
        self.status_updates.append((task_id, status, error_message))
        return True


@pytest.mark.asyncio
async def test_scale_up_after_scale_down_does_not_reuse_live_worker_id():
    """缩容后存活 worker-1，扩容必须补 worker-2 而不是重名早退。"""
    pool = tq.WorkerPool(_BlockingQueue(), min_workers=1, max_workers=2)
    pool._running = True
    # 模拟启动 2 个 worker 后缩容到 1：留下编号较大的 worker-1。
    survivor = asyncio.create_task(asyncio.sleep(3600))
    pool._workers = {"worker-1": survivor}
    pool._worker_stats = {
        "worker-1": {"started_at": None, "tasks_processed": 0, "last_task_at": None, "status": "idle"}
    }
    pool._worker_seq = 2
    pool._desired_workers = 1

    try:
        assert await pool.scale_workers(2) is True
        assert set(pool._workers) == {"worker-1", "worker-2"}
    finally:
        await pool.stop()


@pytest.mark.asyncio
async def test_restore_marks_unfinished_pages_and_batches_terminal(monkeypatch):
    """进程异常终止恢复后的任务不能残留 processing 的页面/批次。"""
    pages = _FakePageModel()
    batches = _FakeBatchModel()
    tasks = _FakeTaskModel([{"id": "round7-restore", "status": "processing", "metadata": None}])
    monkeypatch.setattr(tq, "task_model", tasks)
    monkeypatch.setattr(tq, "page_result_model", pages)
    monkeypatch.setattr(tq, "page_batch_model", batches)

    restored = await tq.TaskQueue().restore_from_database()

    assert restored == 1
    assert pages.calls == [("round7-restore", "程序异常终止，任务已取消")]
    assert batches.calls == ["round7-restore"]


@pytest.mark.asyncio
async def test_cancel_unfinished_batches_keeps_terminal_rows(tmp_path):
    db = DatabaseManager(str(tmp_path / "batches.db"))
    await db.initialize()
    await TaskModel(db).create_task(
        task_id="round7-batches",
        task_type=TaskType.PDF_OCR,
        file_name="a.pdf",
        file_size=8,
        total_pages=6,
    )
    batches = PageBatchModel(db)
    await batches.create_batch("round7-batches_batch_1", "round7-batches", 1, 1, 2, 2)
    await batches.create_batch("round7-batches_batch_2", "round7-batches", 2, 3, 4, 2)
    await batches.create_batch("round7-batches_batch_3", "round7-batches", 3, 5, 6, 2)
    await batches.update_batch_status("round7-batches_batch_1", "completed")
    await batches.update_batch_status("round7-batches_batch_2", "processing")

    assert await batches.cancel_unfinished_batches("round7-batches") is True

    rows = {row["batch_number"]: row for row in await batches.get_task_batches("round7-batches")}
    assert rows[1]["status"] == "completed"
    assert rows[2]["status"] == "cancelled"
    assert rows[3]["status"] == "cancelled"
