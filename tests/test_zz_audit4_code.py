"""第四轮代码审计回归用例。

一个缺陷一条用例：
  1. 备用 PDF 完成消息携带非 TaskResultSummary 字段 -> TypeError 把成功任务改判 FAILED
  2. page_batches 写入不幂等 -> 任务重试必定「创建页面批次失败」
  3. 停机取消在跑任务 -> 落 CANCELLED 且不退配额
  4. WS 失败通知直接推送内部异常原文
"""

import asyncio

import pytest

import core.task_manager as tm
import core.task_queue as tq
from core.public_errors import DEFAULT_TASK_ERROR_MESSAGE
from core.task_manager import TaskManager
from core.task_queue import TaskItem, WorkerPool
from models.database import (
    DatabaseManager,
    PageBatchModel,
    TaskModel,
    TaskStatus,
    TaskType,
)


class _FakeWorkerPool:
    max_workers = 2
    min_workers = 1

    def __init__(self):
        self.processor = None

    def set_task_processor(self, processor):
        self.processor = processor


class _FakeTaskModel:
    def __init__(self):
        self.status_calls = []

    async def update_task_status(self, task_id, status, **kwargs):
        self.status_calls.append((task_id, getattr(status, "value", str(status))))
        return True

    async def get_task(self, task_id):
        return {"id": task_id, "status": "failed", "task_type": TaskType.PDF_OCR.value}

    def states(self):
        return [state for _, state in self.status_calls]


class _FakeWebSocketManager:
    def __init__(self):
        self.messages = []

    async def send_to_task_subscribers(self, task_id, payload):
        self.messages.append((task_id, payload))
        return True


class _FakePageResultModel:
    async def create_page_result(self, *args, **kwargs):
        return True

    async def update_page_result(self, *args, **kwargs):
        return True


class _Queue:
    """WorkerPool 需要的最小队列替身。"""

    def __init__(self):
        self._queue = asyncio.Queue()
        self.done_calls = []

    async def get(self, timeout=None):
        try:
            return await asyncio.wait_for(self._queue.get(), timeout=timeout)
        except TimeoutError:
            return None

    async def task_done(self, task_id, success=True, error_message=None, result_summary=None, final_status=None):
        self.done_calls.append(
            {
                "task_id": task_id,
                "success": success,
                "error_message": error_message,
                "final_status": final_status,
            }
        )
        return True

    async def put(self, item):
        await self._queue.put(item)


def _manager(task_model, websocket_manager=None):
    return TaskManager(None, None, _FakeWorkerPool(), _FakeWorkerPool(), None, {}, websocket_manager)


def _pdf_task(total_pages=2):
    return TaskItem(
        task_id="audit4-fallback",
        task_type=TaskType.PDF_OCR,
        file_data=b"%PDF-1.4",
        file_name="a.pdf",
        file_size=8,
        total_pages=total_pages,
        metadata={},
    )


def test_fallback_completion_message_accepts_local_stats(monkeypatch):
    """result_summary 里的 strategy_used 等本地字段不得进入 TaskResultSummary。"""
    fake_model = _FakeTaskModel()
    monkeypatch.setattr(tm, "task_model", fake_model)
    websocket = _FakeWebSocketManager()
    manager = _manager(fake_model, websocket)

    async def _open(_task_item):
        return object()

    async def _close(_pdf_document):
        return None

    async def _batch(_task_id, _pdf_document, page_numbers, _semaphore):
        return [{"success": True, "processing_time": 0.01} for _ in page_numbers]

    manager._open_task_pdf_document = _open
    manager._close_task_pdf_document = _close
    manager._process_page_batch_fallback = _batch

    summary = asyncio.run(manager._process_pdf_fallback(_pdf_task()))

    assert summary["successful_pages"] == 2
    assert TaskStatus.COMPLETED.value in fake_model.states()
    assert TaskStatus.FAILED.value not in fake_model.states()

    completed = [payload for _, payload in websocket.messages if payload.get("type") == "task_completed"]
    assert completed, "备用路径完成后必须发送任务完成消息"
    result = completed[0]["result_summary"]
    assert result["total_pages"] == 2
    assert result["successful_pages"] == 2


@pytest.mark.asyncio
async def test_create_batch_is_idempotent_for_retry(tmp_path):
    """同一任务重试时复用批次 ID，不得因主键冲突返回空批次列表。"""
    db = DatabaseManager(str(tmp_path / "batches.db"))
    await db.initialize()
    tasks = TaskModel(db)
    await tasks.create_task(
        task_id="retry-task",
        task_type=TaskType.PDF_OCR,
        file_name="a.pdf",
        file_size=8,
        total_pages=4,
    )
    batches = PageBatchModel(db)

    first = await batches.create_batch("retry-task_batch_001", "retry-task", 1, 1, 2, 2)
    second = await batches.create_batch("retry-task_batch_001", "retry-task", 1, 1, 2, 2)

    assert first is True
    assert second is True, "重试写同一批次必须幂等成功"
    async with db.get_connection() as conn:
        cursor = await conn.execute("SELECT COUNT(*) FROM page_batches WHERE task_id = ?", ("retry-task",))
        assert (await cursor.fetchone())[0] == 1


def test_pool_stop_marks_inflight_task_failed_and_refunds(monkeypatch):
    """停机取消不是用户取消：落 FAILED 并触发配额返还回调。"""
    refunded = []

    async def _get_task(task_id):
        return {"id": task_id, "status": "failed", "task_type": TaskType.IMAGE_OCR.value}

    monkeypatch.setattr(tq, "task_model", type("_M", (), {"get_task": staticmethod(_get_task)})())

    async def scenario():
        queue = _Queue()
        pool = WorkerPool(queue, min_workers=1, max_workers=1, worker_timeout=None, name="interrupt")
        started = asyncio.Event()

        async def processor(_item):
            started.set()
            await asyncio.sleep(30)

        async def handler(task):
            refunded.append(task)

        pool.set_task_processor(processor)
        pool.set_interrupt_handler(handler)
        await pool.start()
        await queue.put(
            TaskItem(
                task_id="inflight",
                task_type=TaskType.IMAGE_OCR,
                file_data=b"x",
                file_name="a.png",
                file_size=1,
            )
        )
        await asyncio.wait_for(started.wait(), timeout=2)
        await pool.stop()
        return queue.done_calls

    done_calls = asyncio.run(scenario())

    assert len(done_calls) == 1
    assert done_calls[0]["final_status"] is TaskStatus.FAILED
    assert "服务停止" in done_calls[0]["error_message"]
    assert refunded and refunded[0]["id"] == "inflight", "停机中断的任务没有触发配额返还"


def test_websocket_failure_message_masks_internal_error(monkeypatch):
    """WS 失败通知只给固定文案，内部异常原文不得直达用户。"""
    fake_model = _FakeTaskModel()
    websocket = _FakeWebSocketManager()
    manager = _manager(fake_model, websocket)
    monkeypatch.setattr(tm, "page_result_model", _FakePageResultModel())

    async def _boom(_task_id, _image_data):
        raise RuntimeError("upstream failed at /tmp/secret-token")

    monkeypatch.setattr(manager, "_call_ocr_api_protected", _boom)

    item = TaskItem(
        task_id="audit4-mask",
        task_type=TaskType.IMAGE_OCR,
        file_data=b"\x89PNG",
        file_name="a.png",
        file_size=4,
        total_pages=1,
        metadata={},
    )

    with pytest.raises(RuntimeError):
        asyncio.run(manager._process_image_task(item))

    failed = [payload for _, payload in websocket.messages if payload.get("type") == "task_failed"]
    assert failed, "失败路径必须发送 WS 失败通知"
    assert failed[0]["error_message"] == DEFAULT_TASK_ERROR_MESSAGE
    assert "secret-token" not in failed[0]["error_message"]
