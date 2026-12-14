"""第十三轮审计回归用例。

覆盖：
  1. 管理端「删除选中」兑换码使用的 DELETE 路由必须存在，删除后兑换历史保留；
  2. 注册令牌列表的状态筛选必须下推到 SQL，分页总数与筛选结果一致；
  3. 页结果重新进入 processing 时清空上一轮的正文与错误信息；
  4. IP 滥用检测配置缺失/读取失败时按未启用处理，不能 fail-open 成默认阈值。
"""

from datetime import UTC, datetime, timedelta

import pytest

from models.database import DatabaseManager, PageResultModel, TaskModel, TaskType
from models.user import RedemptionCodeModel, RegistrationTokenModel, UserModel


@pytest.mark.asyncio
async def test_redemption_code_delete_keeps_history(tmp_path):
    """删除已被兑换的码：码本身消失，兑换历史仍可审计。"""
    db = DatabaseManager(str(tmp_path / "tasks.db"))
    await db.initialize()

    owner_id = await UserModel(db).create_user("round13-owner", "OwnerPass123", is_admin=True)
    user_id = await UserModel(db).create_user("round13-user", "UserPass123", total_pages=0)

    codes = RedemptionCodeModel(db)
    code = await codes.create_code(owner_id, pages=10, max_uses=1)
    assert code
    assert await codes.use_code(code, user_id) == (True, "兑换成功", 10)

    assert await codes.delete_code(code) is True
    assert await codes.get_code(code) is None

    async with db.get_connection() as conn, conn.execute(
        "SELECT COUNT(*) FROM redemption_history WHERE code = ?", (code,)
    ) as cursor:
        row = await cursor.fetchone()
    assert row[0] == 1

    # 不存在的码要返回 False，而不是抛异常或误报成功。
    assert await codes.delete_code(code) is False


@pytest.mark.asyncio
async def test_token_status_filter_is_applied_in_sql(tmp_path):
    """状态筛选必须作用于整张表，计数与列表使用同一条件。"""
    db = DatabaseManager(str(tmp_path / "tasks.db"))
    await db.initialize()

    owner_id = await UserModel(db).create_user("round13-token-owner", "OwnerPass123")
    tokens = RegistrationTokenModel(db)

    unused = await tokens.create_token(owner_id, max_uses=2)
    used = await tokens.create_token(owner_id, max_uses=3)
    exhausted = await tokens.create_token(owner_id, max_uses=1)
    expired = await tokens.create_token(owner_id, max_uses=5, expires_days=1)
    assert unused and used and exhausted and expired

    assert await tokens.use_token(used, owner_id, "round13-token-owner")
    assert await tokens.use_token(exhausted, owner_id, "round13-token-owner")

    past = (datetime.now(UTC) - timedelta(days=1)).isoformat()
    async with db.get_connection() as conn:
        await conn.execute(
            "UPDATE registration_tokens SET expires_at = ? WHERE token = ?",
            (past, expired),
        )
        await conn.commit()

    # 「未使用」按 used_count 判定，因此从未使用过的过期令牌也会同时命中；
    # 三种状态互斥关系与兑换码页保持一致。
    expected = {
        "unused": {unused, expired},
        "used": {used},
        "exhausted": {exhausted},
        "expired": {expired},
    }
    for status, expected_tokens in expected.items():
        rows = await tokens.get_all_tokens(status=status)
        assert {row["token"] for row in rows} == expected_tokens
        assert await tokens.count_tokens(status=status) == len(rows)


@pytest.mark.asyncio
async def test_page_processing_clears_previous_content(tmp_path):
    """整单重试把页面改回 processing 时，上一轮正文/错误信息不能残留。"""
    db = DatabaseManager(str(tmp_path / "tasks.db"))
    await db.initialize()
    assert await TaskModel(db).create_task("round13-page", TaskType.IMAGE_OCR, "a.png", 1)

    pages = PageResultModel(db)
    assert await pages.create_page_result("round13-page", 1)
    assert await pages.update_page_result(
        "round13-page", 1, "failed", error_message="上一轮失败"
    )
    assert await pages.update_page_result("round13-page", 1, "processing")

    page = await pages.get_page_result("round13-page", 1)
    assert page["content"] is None
    assert page["content_length"] == 0
    assert page["error_message"] is None


@pytest.mark.asyncio
async def test_abuse_detection_is_disabled_when_setting_missing(monkeypatch):
    """缺键时按未启用处理，避免一次读失败就按默认阈值批量封号。"""
    from models.database import ip_tracking_model

    async def empty_settings():
        return {}

    monkeypatch.setattr(ip_tracking_model, "get_settings", empty_settings)
    result = await ip_tracking_model.check_and_suspend_abuse(None)
    assert result == {"status": "disabled", "suspended_count": 0}


def test_redemption_code_delete_route_is_registered():
    """模板里的 DELETE 请求必须真的有后端路由承接。"""
    from main import app

    routes = [
        route
        for route in app.routes
        if getattr(route, "path", "").endswith("/api/admin/codes/{code}")
    ]
    assert any("DELETE" in getattr(route, "methods", set()) for route in routes)
