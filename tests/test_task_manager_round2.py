"""task_manager 第二轮缺陷复查的回归用例（仅覆盖本轮修复的两处 P1）。

P1-A  core/task_manager.py:_process_pdf_fallback
      result_summary 原先只在 `if self.websocket_manager:` 分支内构建；
      无 websocket 的部署会走到 `log.info(... {result_summary})` 触发
      UnboundLocalError，被本方法 except 捕获 -> 全页成功的任务被改判 FAILED，
      并连带触发 _refund_task_quota（状态 + 计费双向错乱）。

P1-B  core/task_manager.py:_process_task
      `complete_task_monitoring` 两处调用原先都没有保护；
      - 成功路径上报失败 -> 已完成的结果被抛成任务失败；
      - 失败路径上报失败 -> 跳过 FAILED 落库与配额返还（任务停在 PROCESSING），
        且监控异常掩盖真实业务异常。
      修复后统一走 _complete_task_monitoring()，只 warning 不改变任务成败语义。
"""

import asyncio

import core.task_manager as tm
from core.task_queue import TaskItem, TaskStatus, TaskType


class _FakeWorkerPool:
    """TaskManager.__init__ 只需要 set_task_processor。"""

    max_workers = 2
    min_workers = 1

    def __init__(self):
        self.processor = None

    def set_task_processor(self, processor):
        self.processor = processor


class _FakeTaskModel:
    """记录 update_task_status 调用，供断言任务最终态。"""

    def __init__(self):
        self.status_calls: list[tuple[str, str]] = []

    async def update_task_status(self, task_id, status, **kwargs):
        self.status_calls.append((task_id, getattr(status, "value", str(status))))
        return True

    async def get_task(self, task_id):
        return None

    def states(self):
        return [state for _, state in self.status_calls]


class _BrokenIntegration:
    """监控后端故障：monitor 正常、complete 抛错、finalize 正常。"""

    async def monitor_task_execution(self, task_id, total_pages):
        return {"task_id": task_id, "total_pages": total_pages}

    async def complete_task_monitoring(self, task_id, timeout_context, success=True):
        raise RuntimeError("monitoring backend down")

    async def finalize_task_monitoring(self, task_id, timeout_context):
        return None


def _new_manager(monkeypatch, task_model, websocket_manager=None):
    monkeypatch.setattr(tm, "task_model", task_model)
    return tm.TaskManager(None, None, _FakeWorkerPool(), _FakeWorkerPool(), None, {}, websocket_manager)


def _pdf_task(total_pages=3):
    return TaskItem(
        task_id="tm-round2-fallback",
        task_type=TaskType.PDF_OCR,
        file_data=b"%PDF-1.4",
        file_name="a.pdf",
        file_size=8,
        total_pages=total_pages,
        metadata={},
    )


# --------------------------------------------------------------------------
# P1-A
# --------------------------------------------------------------------------
def test_pdf_fallback_without_websocket_returns_summary(monkeypatch):
    """无 websocket 管理器的部署：全页成功必须返回汇总，且不写 FAILED。"""
    fake_model = _FakeTaskModel()
    manager = _new_manager(monkeypatch, fake_model, websocket_manager=None)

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

    assert summary["strategy_used"] == "fallback"
    assert summary["total_pages"] == 3
    assert summary["successful_pages"] == 3
    assert summary["failed_pages"] == 0
    assert summary["success_rate"] == "100.0%"

    states = fake_model.states()
    assert TaskStatus.COMPLETED.value in states
    assert TaskStatus.FAILED.value not in states


def test_pdf_fallback_all_pages_failed_raises_and_marks_failed(monkeypatch):
    """备用路径全部页面失败时不得落 COMPLETED，否则整单不退配额。"""
    fake_model = _FakeTaskModel()
    manager = _new_manager(monkeypatch, fake_model)

    async def _open(_task_item):
        return object()

    async def _close(_pdf_document):
        return None

    async def _batch(_task_id, _pdf_document, page_numbers, _semaphore):
        return [{"success": False, "error": "upstream", "processing_time": 0} for _ in page_numbers]

    manager._open_task_pdf_document = _open
    manager._close_task_pdf_document = _close
    manager._process_page_batch_fallback = _batch

    try:
        asyncio.run(manager._process_pdf_fallback(_pdf_task()))
    except ValueError:
        pass
    else:
        raise AssertionError("全部页面失败时必须抛错，交由统一异常路径落 FAILED 并退款")

    states = fake_model.states()
    assert TaskStatus.FAILED.value in states
    assert TaskStatus.COMPLETED.value not in states


# --------------------------------------------------------------------------
# P1-B
# --------------------------------------------------------------------------
def test_success_path_survives_monitoring_failure(monkeypatch):
    """监控上报失败不得把成功的结果变成任务失败。"""
    fake_model = _FakeTaskModel()
    manager = _new_manager(monkeypatch, fake_model)
    monkeypatch.setattr(tm, "get_system_integration", lambda: _BrokenIntegration())

    async def _image_pipeline(_task_item):
        return {"ok": True, "text": "hello"}

    manager._process_image_task_protected = _image_pipeline

    item = TaskItem(
        task_id="tm-round2-success",
        task_type=TaskType.IMAGE_OCR,
        file_data=b"\x89PNG",
        file_name="a.png",
        file_size=4,
        total_pages=1,
        metadata={},
    )

    result = asyncio.run(manager._process_task(item))

    assert result == {"ok": True, "text": "hello"}
    states = fake_model.states()
    assert TaskStatus.PROCESSING.value in states
    assert TaskStatus.FAILED.value not in states


def test_failure_path_keeps_original_error_and_marks_failed(monkeypatch):
    """监控上报失败不得掩盖真实业务异常，也不得跳过 FAILED 落库。"""
    fake_model = _FakeTaskModel()
    manager = _new_manager(monkeypatch, fake_model)
    monkeypatch.setattr(tm, "get_system_integration", lambda: _BrokenIntegration())

    async def _image_pipeline(_task_item):
        raise ValueError("ocr boom")

    manager._process_image_task_protected = _image_pipeline

    item = TaskItem(
        task_id="tm-round2-failure",
        task_type=TaskType.IMAGE_OCR,
        file_data=b"\x89PNG",
        file_name="b.png",
        file_size=4,
        total_pages=1,
        metadata={},
    )

    try:
        asyncio.run(manager._process_task(item))
    except ValueError as exc:
        assert "ocr boom" in str(exc)
    else:  # pragma: no cover - 失败路径必须抛出原始异常
        raise AssertionError("_process_task 应当抛出原始 ValueError")

    assert TaskStatus.FAILED.value in fake_model.states()
