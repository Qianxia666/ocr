"""第六轮代码审计回归用例。

覆盖：
  1. 处理中的任务被取消时，页面结果没有任何收尾入口，会永久停在
     processing/pending，任务详情的页统计对已结束任务持续失真；
  2. 匿名落地页（landing.html）对要求登录的 /ws 做无限重连（模板断言）。
"""

import pytest

import core.task_queue as tq
from core.task_queue import TaskItem
from models.database import (
    DatabaseManager,
    PageResultModel,
    TaskModel,
    TaskStatus,
    TaskType,
)


class _FakeTaskModel:
    async def update_task_status(self, *args, **kwargs):
        return True


class _FakePageResultModel:
    def __init__(self):
        self.calls = []

    async def cancel_unfinished_pages(self, task_id, error_message=None):
        self.calls.append((task_id, error_message))
        return True


@pytest.mark.asyncio
async def test_cancelled_processing_task_closes_unfinished_pages(monkeypatch):
    """CancelledError 路径（task_done(CANCELLED)）必须把未完成页面置终态。"""
    pages = _FakePageResultModel()
    monkeypatch.setattr(tq, "task_model", _FakeTaskModel())
    monkeypatch.setattr(tq, "page_result_model", pages)

    queue = tq.TaskQueue()
    item = TaskItem(
        task_id="round6-cancel",
        task_type=TaskType.PDF_OCR,
        file_data=b"%PDF-1.4",
        file_name="a.pdf",
        file_size=8,
        total_pages=3,
        metadata={},
    )
    queue._processing_tasks[item.task_id] = item

    done = await queue.task_done(
        item.task_id,
        success=False,
        error_message="任务已取消",
        final_status=TaskStatus.CANCELLED,
    )

    assert done is True
    assert pages.calls == [("round6-cancel", "任务已取消")]


@pytest.mark.asyncio
async def test_cancel_unfinished_pages_keeps_terminal_rows(tmp_path):
    """收尾只能改非终态页面，已完成/失败的页面结果不得被覆盖。"""
    db = DatabaseManager(str(tmp_path / "pages.db"))
    await db.initialize()
    tasks = TaskModel(db)
    await tasks.create_task(
        task_id="round6-pages",
        task_type=TaskType.PDF_OCR,
        file_name="a.pdf",
        file_size=8,
        total_pages=3,
    )

    pages = PageResultModel(db)
    await pages.create_page_result("round6-pages", 1, "completed")
    await pages.create_page_result("round6-pages", 2, "processing")
    await pages.create_page_result("round6-pages", 3, "pending")

    assert await pages.cancel_unfinished_pages("round6-pages", "任务已取消") is True

    rows = {row["page_number"]: row for row in await pages.get_task_page_results("round6-pages")}
    assert rows[1]["status"] == "completed"
    assert rows[2]["status"] == "cancelled"
    assert rows[3]["status"] == "cancelled"


def test_landing_page_does_not_open_websocket():
    """匿名落地页不得再对 /ws 发起握手（会被 4401 拒绝并无限重连）。"""
    from pathlib import Path

    template = (Path(__file__).resolve().parents[1] / "templates" / "landing.html").read_text(encoding="utf-8")
    assert "new WebSocket" not in template
    assert "setInterval(loadBroadcast" in template


def test_task_detail_polling_treats_cancelled_as_terminal():
    """前端轮询必须把 cancelled 当终态，否则会空转到超时并误报。"""
    from pathlib import Path

    template = (Path(__file__).resolve().parents[1] / "templates" / "web.html").read_text(encoding="utf-8")
    assert "taskStatus === 'cancelled'" in template
