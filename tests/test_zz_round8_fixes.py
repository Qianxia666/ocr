"""第八轮代码审计回归用例。

覆盖：
  1. 任务以 FAILED 收尾（停机中断/超时/未捕获异常）时，页面与批次同样要收尾，
     不能永远停在 processing；
  2. cancel_unfinished_batches 必须把 partial 视为终态，不能改写已完成批次的失败信息；
  3. 反复以 PROCESSING 更新任务时 started_at 保持首次开始时间。
"""

import pytest

import core.task_queue as tq
from core.task_queue import TaskItem
from models.database import (
    DatabaseManager,
    PageBatchModel,
    TaskModel,
    TaskStatus,
    TaskType,
)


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
    def __init__(self):
        self.status_updates = []

    async def update_task_status(self, task_id, status, error_message=None, **kwargs):
        self.status_updates.append((task_id, status, error_message))
        return True


@pytest.mark.asyncio
async def test_failed_task_still_closes_pages_and_batches(monkeypatch):
    """FAILED 终态（如 worker 超时）不能留下 processing 的页面/批次。"""
    pages = _FakePageModel()
    batches = _FakeBatchModel()
    tasks = _FakeTaskModel()
    monkeypatch.setattr(tq, "task_model", tasks)
    monkeypatch.setattr(tq, "page_result_model", pages)
    monkeypatch.setattr(tq, "page_batch_model", batches)

    queue = tq.TaskQueue()
    queue._processing_tasks["round8-failed"] = TaskItem(
        task_id="round8-failed",
        task_type=TaskType.PDF_OCR,
        file_data=b"pdf",
        file_name="a.pdf",
        file_size=3,
    )

    assert await queue.task_done("round8-failed", success=False, error_message="task timeout (>5s)") is True

    assert pages.calls == [("round8-failed", "task timeout (>5s)")]
    assert batches.calls == ["round8-failed"]
    assert tasks.status_updates == [("round8-failed", TaskStatus.FAILED, "task timeout (>5s)")]


@pytest.mark.asyncio
async def test_cancel_unfinished_batches_keeps_partial_batches(tmp_path):
    """部分失败的批次已经是终态，取消收尾不能把它改写成 cancelled。"""
    db = DatabaseManager(str(tmp_path / "batches.db"))
    await db.initialize()
    await TaskModel(db).create_task(
        task_id="round8-batches",
        task_type=TaskType.PDF_OCR,
        file_name="a.pdf",
        file_size=8,
        total_pages=6,
    )
    batches = PageBatchModel(db)
    await batches.create_batch("round8-batches_batch_1", "round8-batches", 1, 1, 2, 2)
    await batches.create_batch("round8-batches_batch_2", "round8-batches", 2, 3, 4, 2)
    await batches.update_batch_status("round8-batches_batch_1", "partial", processed_pages=2, failed_pages=1)
    await batches.update_batch_status("round8-batches_batch_2", "processing")

    assert await batches.cancel_unfinished_batches("round8-batches") is True

    rows = {row["batch_number"]: row for row in await batches.get_task_batches("round8-batches")}
    assert rows[1]["status"] == "partial"
    assert rows[1]["failed_pages"] == 1
    assert rows[2]["status"] == "cancelled"


@pytest.mark.asyncio
async def test_repeated_processing_update_keeps_first_started_at(tmp_path):
    """按批次刷新进度不能把 started_at 改到最后一个批次的时间。"""
    db = DatabaseManager(str(tmp_path / "tasks.db"))
    await db.initialize()
    model = TaskModel(db)
    await model.create_task(
        task_id="round8-started",
        task_type=TaskType.PDF_OCR,
        file_name="a.pdf",
        file_size=8,
        total_pages=3,
    )
    first_started_at = "2026-01-01T00:00:00+00:00"
    async with db.get_connection() as conn:
        await conn.execute(
            "UPDATE tasks SET started_at = ? WHERE id = ?",
            (first_started_at, "round8-started"),
        )
        await conn.commit()

    assert await model.update_task_status("round8-started", TaskStatus.PROCESSING, progress=33.0) is True

    task = await model.get_task("round8-started")
    assert task is not None
    assert task["started_at"] == first_started_at
