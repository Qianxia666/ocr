"""第五轮审计回归：终态时序、取消判定与令牌删除。

覆盖三处真实缺陷：
1. PDF 任务原先在「空内容修复」之前就写 COMPLETED，修复期间被停机中断会把
   已完成状态覆盖成 FAILED，结果接口随即读不到内容；
2. WorkerPool 在任务已跑完、worker 尚未清理 ``_active_tasks`` 时仍返回取消
   成功，导致误发 ``task_cancelled`` 并对已完成任务退配额；
3. ``registration_token_history.token`` 外键没有级联动作，删除「用过的」
   注册令牌必然 IntegrityError，接口固定 500。
"""

import asyncio

import core.page_processor as page_processor_module
import core.task_manager as tm
from core.task_queue import TaskItem, TaskStatus, TaskType, WorkerPool


class _FakeWorkerPool:
    max_workers = 2
    min_workers = 1

    def set_task_processor(self, processor):
        pass


class _StatusRecorder:
    def __init__(self):
        self.states = []

    async def update_task_status(self, task_id, status, **kwargs):
        self.states.append(getattr(status, "value", str(status)))
        return True

    async def get_task(self, task_id):
        return None


class _EmptyContentPages:
    async def get_task_page_results(self, task_id):
        return [{"page_number": 1, "status": "completed", "content": ""}]


class _FakeProcessor:
    async def process_pdf_with_pagination(self, **kwargs):
        return {"successful_pages": 1, "total_pages": 1, "failed_pages": 0}


def test_completed_status_is_written_after_empty_content_repair(monkeypatch):
    """空内容修复期间不得提前落 COMPLETED，否则中断会覆盖已完成结果。"""
    recorder = _StatusRecorder()
    observed_during_repair = []

    manager = tm.TaskManager(None, None, _FakeWorkerPool(), _FakeWorkerPool(), None, {})
    monkeypatch.setattr(tm, "task_model", recorder)
    monkeypatch.setattr(tm, "page_result_model", _EmptyContentPages())
    monkeypatch.setattr(tm, "is_page_processor_ready", lambda: True)
    monkeypatch.setattr(page_processor_module, "page_processor", _FakeProcessor())

    async def _open(_task_item):
        return object()

    async def _close(_pdf_document):
        return None

    async def _retry(*_args, **_kwargs):
        observed_during_repair.append(list(recorder.states))
        return False

    manager._open_task_pdf_document = _open
    manager._close_task_pdf_document = _close
    manager._retry_empty_content_page = _retry

    item = TaskItem(
        task_id="round10-empty-content",
        task_type=TaskType.PDF_OCR,
        file_data=b"%PDF-1.4",
        file_name="empty.pdf",
        file_size=8,
        total_pages=1,
        metadata={},
    )

    asyncio.run(manager._process_pdf_task(item))

    assert observed_during_repair, "空内容页面应触发修复流程"
    assert TaskStatus.COMPLETED.value not in observed_during_repair[0]
    assert recorder.states[-1] == TaskStatus.COMPLETED.value


def test_cancel_task_reports_false_when_task_already_finished():
    """worker 清理 _active_tasks 之前，已完成任务不能被谎报取消成功。"""
    pool = WorkerPool(task_queue=object(), min_workers=1, max_workers=1)

    async def scenario():
        async def finished():
            return "done"

        task = asyncio.create_task(finished())
        await task  # 任务已跑完，但 worker 的 finally 还没来得及清理
        pool._active_tasks["finished-task"] = task
        return await pool.cancel_task("finished-task")

    assert asyncio.run(scenario()) is False
    assert pool._cancellation_reasons == {}


def test_used_registration_token_can_be_deleted_and_history_kept(tmp_path):
    """用过一次的令牌必须可以删除，且使用历史作为审计数据保留。"""
    from models.database import DatabaseManager
    from models.user import RegistrationTokenModel

    manager = DatabaseManager(str(tmp_path / "tasks.db"))

    async def scenario():
        await manager.initialize()
        async with manager.get_connection() as db:
            await db.execute(
                "INSERT INTO users (id, username, password_hash, created_at) VALUES (?, ?, ?, ?)",
                ("u1", "alice", "hash", "2026-01-01T00:00:00+00:00"),
            )
            await db.execute(
                """
                INSERT INTO registration_tokens (
                    token, max_uses, used_count, created_by, created_at, is_active
                ) VALUES (?, ?, ?, ?, ?, ?)
                """,
                ("tok-used", 1, 1, "u1", "2026-01-01T00:00:00+00:00", 0),
            )
            await db.execute(
                """
                INSERT INTO registration_token_history (
                    user_id, token, username, user_uuid, registered_at
                ) VALUES (?, ?, ?, ?, ?)
                """,
                ("u1", "tok-used", "alice", "u1", "2026-01-01T00:00:00+00:00"),
            )
            await db.commit()

        model = RegistrationTokenModel(manager)
        deleted = await model.delete_token("tok-used")

        async with manager.get_connection() as db:
            async with db.execute("SELECT COUNT(*) FROM registration_tokens WHERE token = ?", ("tok-used",)) as cursor:
                remaining = (await cursor.fetchone())[0]
            async with db.execute(
                "SELECT COUNT(*) FROM registration_token_history WHERE token = ?", ("tok-used",)
            ) as cursor:
                history_rows = (await cursor.fetchone())[0]
        return deleted, remaining, history_rows

    deleted, remaining, history_rows = asyncio.run(scenario())

    assert deleted is True
    assert remaining == 0
    assert history_rows == 1
