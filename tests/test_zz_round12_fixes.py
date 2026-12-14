"""第十二轮审计回归用例。

覆盖：
  1. 页结果重新进入 processing 时清空上一轮 completed_at，started_at 只记首次；
  2. 批次重新进入 processing 时同样清空 completed_at；
  3. 管理端统计改走聚合查询，不再受列表接口的 limit 截断；
  4. 「已过期」筛选与 validate_code 的解析口径一致（兼容空格分隔时间与非法值）。
"""

from datetime import UTC, datetime, timedelta

import pytest

from models.database import (
    DatabaseManager,
    PageBatchModel,
    PageResultModel,
    TaskModel,
    TaskType,
)
from models.user import RedemptionCodeModel, UserModel


@pytest.mark.asyncio
async def test_page_processing_clears_completed_at(tmp_path):
    """整单重试把页面改回 processing 时，不能保留上一轮的完成时间。"""
    db = DatabaseManager(str(tmp_path / "tasks.db"))
    await db.initialize()
    assert await TaskModel(db).create_task("round12-page", TaskType.IMAGE_OCR, "a.png", 1)

    pages = PageResultModel(db)
    assert await pages.create_page_result("round12-page", 1)
    assert await pages.update_page_result("round12-page", 1, "processing")
    first = await pages.get_page_result("round12-page", 1)
    started_at = first["started_at"]
    assert started_at

    assert await pages.update_page_result("round12-page", 1, "completed", content="ok")
    assert (await pages.get_page_result("round12-page", 1))["completed_at"]

    assert await pages.update_page_result("round12-page", 1, "processing")
    retried = await pages.get_page_result("round12-page", 1)
    assert retried["completed_at"] is None
    assert retried["started_at"] == started_at


@pytest.mark.asyncio
async def test_batch_processing_clears_completed_at(tmp_path):
    """批次重跑同样只记首次开始时间，并清空上一轮的完成时间。"""
    db = DatabaseManager(str(tmp_path / "tasks.db"))
    await db.initialize()
    assert await TaskModel(db).create_task("round12-batch", TaskType.PDF_OCR, "a.pdf", 1)

    batches = PageBatchModel(db)
    assert await batches.create_batch("round12-batch-1", "round12-batch", 1, 1, 1, 1)
    assert await batches.update_batch_status("round12-batch-1", "processing")
    started_at = (await batches.get_batch("round12-batch-1"))["started_at"]
    assert started_at

    assert await batches.update_batch_status("round12-batch-1", "completed")
    assert (await batches.get_batch("round12-batch-1"))["completed_at"]

    assert await batches.update_batch_status("round12-batch-1", "processing")
    retried = await batches.get_batch("round12-batch-1")
    assert retried["completed_at"] is None
    assert retried["started_at"] == started_at


@pytest.mark.asyncio
async def test_admin_stats_use_aggregates(tmp_path):
    """统计数字来自 COUNT/SUM，而不是被 limit 截断的列表长度。"""
    db = DatabaseManager(str(tmp_path / "tasks.db"))
    await db.initialize()

    users = UserModel(db)
    await users.create_user("round12-admin", "AdminPass123", is_admin=True, total_pages=100)
    user_id = await users.create_user("round12-user", "UserPass123", total_pages=50)
    assert user_id
    assert await users.consume_pages(user_id, 20)

    user_stats = await users.get_user_stats()
    assert user_stats == {"total": 2, "admins": 1, "total_pages": 150, "used_pages": 20}

    async with db.get_connection() as conn:
        await conn.execute(
            """
            INSERT INTO redemption_codes (
                code, pages, max_uses, used_count, created_by, created_at,
                expires_at, is_active, description
            ) VALUES (?, 10, 1, 0, ?, ?, NULL, 1, NULL)
            """,
            ("round12-code-active", user_id, datetime.now(UTC).isoformat()),
        )
        await conn.execute(
            """
            INSERT INTO redemption_codes (
                code, pages, max_uses, used_count, created_by, created_at,
                expires_at, is_active, description
            ) VALUES (?, 10, 1, 0, ?, ?, NULL, 0, NULL)
            """,
            ("round12-code-inactive", user_id, datetime.now(UTC).isoformat()),
        )
        await conn.commit()

    code_stats = await RedemptionCodeModel(db).get_code_stats()
    assert code_stats == {"total": 2, "active": 1}


@pytest.mark.asyncio
async def test_expired_filter_matches_validate_code(tmp_path):
    """「已过期」筛选要兼容非 isoformat 时间，并把非法值按已过期处理。"""
    db = DatabaseManager(str(tmp_path / "tasks.db"))
    await db.initialize()
    owner_id = await UserModel(db).create_user("round12-owner", "OwnerPass123", is_admin=True)
    assert owner_id

    now = datetime.now(UTC)
    rows = [
        ("round12-iso-past", (now - timedelta(days=1)).isoformat()),
        ("round12-space-past", (now - timedelta(days=1)).strftime("%Y-%m-%d %H:%M:%S")),
        ("round12-future", (now + timedelta(days=1)).isoformat()),
        ("round12-garbage", "not-a-timestamp"),
    ]
    async with db.get_connection() as conn:
        for code, expires_at in rows:
            await conn.execute(
                """
                INSERT INTO redemption_codes (
                    code, pages, max_uses, used_count, created_by, created_at,
                    expires_at, is_active, description
                ) VALUES (?, 10, 1, 0, ?, ?, ?, 1, NULL)
                """,
                (code, owner_id, now.isoformat(), expires_at),
            )
        await conn.commit()

    codes = RedemptionCodeModel(db)
    expired = sorted(item["code"] for item in await codes.get_all_codes(status="expired"))
    assert expired == ["round12-garbage", "round12-iso-past", "round12-space-past"]

    # 与兑换校验保持同一口径：空格分隔的过期时间同样判定为已过期。
    assert await codes.validate_code("round12-space-past") == (False, "兑换码已过期")
    assert await codes.validate_code("round12-future") == (True, "有效")
