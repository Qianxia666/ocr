"""第 9 轮回归：内部异常文本不得回吐给终端用户（P1）。

修复前（models/user.py:767 / :1110）：

    except Exception as e:
        logger.error(f"使用兑换码失败 {code}: {e}")
        return False, f"兑换失败: {e!s}", 0

`use_code` / `use_token` 的返回值会被 `main.py:1341` 原样塞进 HTTP 响应
（兑换码接口），`main.py:1211-1217` 的令牌结果会进注册流程的错误文案。
异常文本里可能带 SQL 片段、表结构、数据库/临时文件绝对路径，属信息泄漏。

修复后：对外统一为「兑换失败，请稍后重试」/「使用失败，请稍后重试」，
详细原因只写服务端日志。
"""

from __future__ import annotations

import pytest

from models import user as user_module
from models.database import DatabaseManager
from models.user import RedemptionCodeModel, RegistrationTokenModel, UserModel

NAIVE_FUTURE = "2099-01-01 00:00:00"
LEAKY_TEXT = "sqlite3.OperationalError: /var/secret/ocr.db is locked"


async def _insert_code(db: DatabaseManager, code: str, created_by: str) -> None:
    async with db.get_connection() as conn:
        await conn.execute(
            """
            INSERT INTO redemption_codes (
                code, pages, max_uses, used_count, created_by, created_at,
                expires_at, is_active, description
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (code, 10, 5, 0, created_by, NAIVE_FUTURE, NAIVE_FUTURE, 1, None),
        )
        await conn.commit()


async def _insert_token(db: DatabaseManager, token: str, created_by: str) -> None:
    async with db.get_connection() as conn:
        await conn.execute(
            """
            INSERT INTO registration_tokens (
                token, max_uses, used_count, created_by, created_at,
                expires_at, is_active, description
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (token, 5, 0, created_by, NAIVE_FUTURE, NAIVE_FUTURE, 1, None),
        )
        await conn.commit()


async def _used_count(db: DatabaseManager, sql: str, key: str) -> int:
    async with db.get_connection() as conn, conn.execute(sql, (key,)) as cursor:
        row = await cursor.fetchone()
    return row[0] if row else -1


def _boom(_value):
    raise RuntimeError(LEAKY_TEXT)


@pytest.mark.asyncio
async def test_use_code_hides_internal_exception_text(tmp_path, monkeypatch):
    db = DatabaseManager(str(tmp_path / "leak_code.db"))
    await db.initialize()
    users = UserModel(db)
    admin_id = await users.create_user("admin_leak_code", "secret123", is_admin=True)
    user_id = await users.create_user("leak_code_user", "secret123")
    assert admin_id and user_id

    codes = RedemptionCodeModel(db)
    await _insert_code(db, "OCR-LEAK", admin_id)
    monkeypatch.setattr(user_module, "_parse_expiry_utc", _boom)

    ok, message, pages = await codes.use_code("OCR-LEAK", user_id)
    assert ok is False
    assert pages == 0
    assert message == "兑换失败，请稍后重试", f"对外文案泄漏内部信息: {message!r}"
    for fragment in ("sqlite3", "/var/secret", "locked", "Traceback"):
        assert fragment not in message
    # 失败路径不得留下半写入
    assert await _used_count(db, "SELECT used_count FROM redemption_codes WHERE code = ?", "OCR-LEAK") == 0


@pytest.mark.asyncio
async def test_use_token_hides_internal_exception_text(tmp_path, monkeypatch):
    db = DatabaseManager(str(tmp_path / "leak_token.db"))
    await db.initialize()
    users = UserModel(db)
    admin_id = await users.create_user("admin_leak_token", "secret123", is_admin=True)
    user_id = await users.create_user("leak_token_user", "secret123")
    assert admin_id and user_id

    tokens = RegistrationTokenModel(db)
    await _insert_token(db, "leak-token", admin_id)
    monkeypatch.setattr(user_module, "_parse_expiry_utc", _boom)

    ok, message = await tokens.use_token("leak-token", user_id, "leak_token_user")
    assert ok is False
    assert message == "使用失败，请稍后重试", f"对外文案泄漏内部信息: {message!r}"
    for fragment in ("sqlite3", "/var/secret", "locked", "Traceback"):
        assert fragment not in message
    assert (
        await _used_count(db, "SELECT used_count FROM registration_tokens WHERE token = ?", "leak-token") == 0
    )
