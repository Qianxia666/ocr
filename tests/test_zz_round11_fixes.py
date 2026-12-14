"""第十一轮审计回归用例。

覆盖：
  1. 任务从终态（FAILED）重新进入 PROCESSING 时必须清空 completed_at，
     与 started_at 的「只记首次」语义配套；
  2. 批次终态 partial 与 completed/failed 一样写入 completed_at；
  3. 队列满导致入队失败时，已落库的页结果要一并收尾为 cancelled；
  4. 管理端任务/用户/兑换码的状态筛选在 SQL 侧生效（不再只过滤当前页）。
"""

from datetime import UTC, datetime, timedelta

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
from models.user import RedemptionCodeModel, UserModel


@pytest.mark.asyncio
async def test_processing_clears_completed_at(tmp_path):
    """重新进入处理态的任务不能保留上一轮终态的完成时间。"""
    db = DatabaseManager(str(tmp_path / "tasks.db"))
    await db.initialize()
    tasks = TaskModel(db)

    assert await tasks.create_task("round11-t1", TaskType.IMAGE_OCR, "a.png", 1)
    assert await tasks.update_task_status("round11-t1", TaskStatus.PROCESSING)
    first = await tasks.get_task("round11-t1")
    assert first["started_at"] is not None

    assert await tasks.update_task_status("round11-t1", TaskStatus.FAILED, error_message="boom")
    failed = await tasks.get_task("round11-t1")
    assert failed["completed_at"] is not None

    assert await tasks.update_task_status("round11-t1", TaskStatus.PROCESSING)
    retried = await tasks.get_task("round11-t1")
    assert retried["completed_at"] is None, "重新进入处理态后仍带着旧的完成时间"
    assert retried["started_at"] == first["started_at"], "started_at 应保持首次开始时间"


@pytest.mark.asyncio
async def test_partial_batch_records_completed_at(tmp_path):
    """partial 是终态，必须与 completed/failed 一样落完成时间。"""
    db = DatabaseManager(str(tmp_path / "batches.db"))
    await db.initialize()
    batches = PageBatchModel(db)
    tasks = TaskModel(db)

    assert await tasks.create_task("round11-t1", TaskType.PDF_OCR, "a.pdf", 1, total_pages=2)
    assert await batches.create_batch("round11-b1", "round11-t1", 1, 1, 2, 2)
    assert await batches.update_batch_status("round11-b1", "partial", processed_pages=1, failed_pages=1)

    rows = await batches.get_task_batches("round11-t1")
    assert len(rows) == 1
    assert rows[0]["status"] == "partial"
    assert rows[0]["completed_at"] is not None


class _FakePageModel:
    def __init__(self):
        self.created = []
        self.cancelled = []

    async def create_page_result(self, task_id, page_number, status="pending"):
        self.created.append((task_id, page_number, status))
        return True

    async def cancel_unfinished_pages(self, task_id, error_message=None):
        self.cancelled.append((task_id, error_message))
        return True


class _FakeTaskModel:
    def __init__(self):
        self.status_updates = []

    async def create_task(self, **kwargs):
        return True

    async def update_task_status(self, task_id, status, error_message=None, **kwargs):
        self.status_updates.append((task_id, status, error_message))
        return True


@pytest.mark.asyncio
async def test_queue_full_cancels_pending_page_results(monkeypatch):
    """队列满时任务已落 FAILED，页结果不能永远停在 pending。"""
    pages = _FakePageModel()
    tasks = _FakeTaskModel()
    monkeypatch.setattr(tq, "task_model", tasks)
    monkeypatch.setattr(tq, "page_result_model", pages)

    queue = tq.TaskQueue(maxsize=1)
    queue._ensure_loop_bound()
    queue._queue.put_nowait((0, -1, object()))

    item = TaskItem(
        task_id="round11-full",
        task_type=TaskType.PDF_OCR,
        file_data=b"pdf",
        file_name="a.pdf",
        file_size=3,
        total_pages=2,
    )

    assert await queue.put(item) is False
    assert pages.created == [
        ("round11-full", 1, "pending"),
        ("round11-full", 2, "pending"),
    ]
    assert pages.cancelled == [("round11-full", "任务队列已满，提交失败")]
    assert tasks.status_updates == [("round11-full", TaskStatus.FAILED, "任务队列已满，提交失败")]


@pytest.mark.asyncio
async def test_user_status_filter_runs_in_sql(tmp_path):
    """管理端用户筛选必须进入 SQL，否则只能筛到当前页。"""
    db = DatabaseManager(str(tmp_path / "users.db"))
    await db.initialize()
    users = UserModel(db)

    assert await users.create_user("round11_admin", "AdminPass123", is_admin=True)
    assert await users.create_user("round11_normal", "UserPass123")
    disabled_id = await users.create_user("round11_disabled", "UserPass123")
    assert disabled_id and await users.disable_user(disabled_id)

    assert [u["username"] for u in await users.get_all_users(status="admin")] == ["round11_admin"]
    assert [u["username"] for u in await users.get_all_users(status="disabled")] == ["round11_disabled"]
    assert [u["username"] for u in await users.get_all_users(status="active")] == ["round11_normal"]

    assert await users.count_users() == 3
    assert await users.count_users(status="admin") == 1
    assert await users.count_users(status="disabled") == 1
    assert await users.count_users(status="active") == 1
    assert await users.count_users(search="round11_", status="active") == 1


@pytest.mark.asyncio
async def test_code_status_filter_runs_in_sql(tmp_path):
    """兑换码四种状态筛选同样在 SQL 侧生效，并与分页总数一致。"""
    db = DatabaseManager(str(tmp_path / "codes.db"))
    await db.initialize()

    owner_id = await UserModel(db).create_user("round11_code_owner", "OwnerPass123", is_admin=True)
    assert owner_id

    past = (datetime.now(UTC) - timedelta(days=1)).isoformat()
    async with db.get_connection() as conn:
        rows = [
            ("round11-unused", 2, 0, None),
            ("round11-used", 3, 1, None),
            ("round11-exhausted", 2, 2, None),
            ("round11-expired", 2, 0, past),
        ]
        for code, max_uses, used_count, expires_at in rows:
            await conn.execute(
                """
                INSERT INTO redemption_codes (
                    code, pages, max_uses, used_count, created_by, created_at,
                    expires_at, is_active, description
                ) VALUES (?, ?, ?, ?, ?, ?, ?, 1, NULL)
                """,
                (code, 10, max_uses, used_count, owner_id, datetime.now(UTC).isoformat(), expires_at),
            )
        await conn.commit()

    codes = RedemptionCodeModel(db)

    def names(items):
        return sorted(item["code"] for item in items)

    assert names(await codes.get_all_codes(status="unused")) == ["round11-expired", "round11-unused"]
    assert names(await codes.get_all_codes(status="used")) == ["round11-used"]
    assert names(await codes.get_all_codes(status="exhausted")) == ["round11-exhausted"]
    assert names(await codes.get_all_codes(status="expired")) == ["round11-expired"]

    assert await codes.count_codes() == 4
    assert await codes.count_codes(status="expired") == 1
    assert await codes.count_codes(status="used") == 1


@pytest.mark.asyncio
async def test_clear_completed_tasks_also_purges_cancelled():
    """取消的任务同样要按保留期清理，否则缓存会随任务数无界增长。"""
    queue = tq.TaskQueue()
    old = datetime.now(UTC) - timedelta(hours=48)
    for bucket in (queue._completed_tasks, queue._cancelled_tasks):
        bucket["round11-cache"] = TaskItem(
            task_id="round11-cache",
            task_type=TaskType.IMAGE_OCR,
            file_data=b"x",
            file_name="a.png",
            file_size=1,
            created_at=old,
        )

    assert await queue.clear_completed_tasks(max_age_hours=24) == 2
    assert queue._completed_tasks == {}
    assert queue._cancelled_tasks == {}


@pytest.mark.asyncio
async def test_task_status_filter_runs_in_sql(tmp_path):
    db = DatabaseManager(str(tmp_path / "all_tasks.db"))
    await db.initialize()
    tasks = TaskModel(db)

    assert await tasks.create_task("round11-pending", TaskType.IMAGE_OCR, "a.png", 1)
    assert await tasks.create_task("round11-failed", TaskType.IMAGE_OCR, "b.png", 1)
    assert await tasks.create_task("round11-done", TaskType.IMAGE_OCR, "c.png", 1)
    assert await tasks.update_task_status("round11-failed", TaskStatus.FAILED, error_message="boom")
    assert await tasks.update_task_status("round11-done", TaskStatus.COMPLETED)

    failed = await tasks.get_all_tasks_with_users(status="failed")
    assert [row["id"] for row in failed] == ["round11-failed"]
    assert await tasks.count_tasks(status="failed") == 1
    assert await tasks.count_tasks(status="completed") == 1
    assert await tasks.count_tasks() == 3
