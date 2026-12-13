"""第 8 轮回归：models/user.py 过期时间解析的时区归一化（P1）。

修复前的缺陷（models/user.py:658-661 / :692-698 / :1013-1016 / :1042-1048）：

    expires_at = datetime.fromisoformat(code_info['expires_at'])
    if datetime.now(UTC) > expires_at:   # aware 与 naive 比较

数据库里的 `expires_at` 可能是不带时区的朴素字符串——建表默认值
`DEFAULT (datetime('now','+7 days'))`（models/database.py:64/:85 一类）、
历史迁移数据、或人工 SQL 写入。此时比较抛

    TypeError: can't compare offset-naive and offset-aware datetimes

影响：
    1. `validate_code` 的调用链没有兜底 → 兑换码接口 500；
    2. `validate_token` 被注册入口调用（main.py:1194/1199/2565）→ 注册入口 500；
    3. `use_code` / `use_token` 虽在 `BEGIN IMMEDIATE` 事务内，异常会跳出事务并把
       「过期」误报为「兑换失败: can't compare ...」，内部异常文本直接回给终端用户。

修复后：抽出 `_parse_expiry_utc`，四处统一按 UTC 归一化；解析失败 fail-closed
（按已过期处理，与 `_session_is_expired` 的策略一致）。
"""

from datetime import UTC, datetime

import pytest

from models import user as user_module
from models.database import DatabaseManager
from models.user import RedemptionCodeModel, RegistrationTokenModel, UserModel

# SQLite `datetime('now','+7 days')` 的产物格式：空格分隔、无时区后缀
NAIVE_FUTURE = "2099-01-01 00:00:00"
NAIVE_PAST = "2000-01-01 00:00:00"
GARBAGE = "not-a-timestamp"


async def _insert_code(db: DatabaseManager, code: str, expires_at: str, created_by: str) -> None:
    """绕过 create_code 直接落一行朴素 expires_at，模拟 SQLite 默认值/历史数据。"""
    async with db.get_connection() as conn:
        await conn.execute(
            """
            INSERT INTO redemption_codes (
                code, pages, max_uses, used_count, created_by, created_at,
                expires_at, is_active, description
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (code, 10, 5, 0, created_by, datetime.now(UTC).isoformat(), expires_at, 1, None),
        )
        await conn.commit()


async def _insert_token(db: DatabaseManager, token: str, expires_at: str, created_by: str) -> None:
    async with db.get_connection() as conn:
        await conn.execute(
            """
            INSERT INTO registration_tokens (
                token, max_uses, used_count, created_by, created_at,
                expires_at, is_active, description
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (token, 5, 0, created_by, datetime.now(UTC).isoformat(), expires_at, 1, None),
        )
        await conn.commit()


async def _used_count(db: DatabaseManager, sql: str, key: str) -> int:
    async with db.get_connection() as conn, conn.execute(sql, (key,)) as cursor:
        row = await cursor.fetchone()
    return row[0] if row else -1


def test_parse_expiry_utc_normalizes_and_rejects_garbage():
    """助手函数本身：空值 → None，朴素 → UTC aware，垃圾 → ValueError。"""
    parse = user_module._parse_expiry_utc
    assert parse(None) is None
    assert parse("") is None
    assert parse("   ") is None

    naive = parse(NAIVE_FUTURE)
    assert naive is not None
    assert naive.tzinfo is UTC
    assert naive == datetime(2099, 1, 1, tzinfo=UTC)
    assert parse("2099-01-01T00:00:00+00:00") == naive
    assert parse(datetime(2099, 1, 1)) == naive

    with pytest.raises(ValueError):
        parse(GARBAGE)


def test_session_is_expired_keeps_legacy_semantics():
    """重构 `_session_is_expired` 复用助手后，行为必须与改前一致。"""
    is_expired = user_module._session_is_expired
    assert is_expired(None) is False
    assert is_expired("") is False
    assert is_expired(NAIVE_PAST) is True
    assert is_expired(NAIVE_FUTURE) is False
    assert is_expired(GARBAGE) is True


@pytest.mark.asyncio
async def test_validate_code_naive_expiry_does_not_raise(tmp_path):
    db = DatabaseManager(str(tmp_path / "code_validate.db"))
    await db.initialize()
    admin_id = await UserModel(db).create_user("admin_code", "secret123", is_admin=True)
    assert admin_id
    codes = RedemptionCodeModel(db)

    await _insert_code(db, "OCR-NAIVE-FUTURE", NAIVE_FUTURE, admin_id)
    assert await codes.validate_code("OCR-NAIVE-FUTURE") == (True, "有效")

    await _insert_code(db, "OCR-NAIVE-PAST", NAIVE_PAST, admin_id)
    assert await codes.validate_code("OCR-NAIVE-PAST") == (False, "兑换码已过期")

    # 无法解析 → fail-closed（不是 500，也不是放行）
    await _insert_code(db, "OCR-GARBAGE", GARBAGE, admin_id)
    assert await codes.validate_code("OCR-GARBAGE") == (False, "兑换码已过期")


@pytest.mark.asyncio
async def test_use_code_naive_expiry_expires_without_partial_write(tmp_path):
    db = DatabaseManager(str(tmp_path / "code_use.db"))
    await db.initialize()
    users = UserModel(db)
    admin_id = await users.create_user("admin_use_code", "secret123", is_admin=True)
    user_id = await users.create_user("code_user", "secret123")
    assert admin_id and user_id
    codes = RedemptionCodeModel(db)

    await _insert_code(db, "OCR-USE-PAST", NAIVE_PAST, admin_id)
    assert await codes.use_code("OCR-USE-PAST", user_id) == (False, "兑换码已过期", 0)
    # 事务必须回滚：用码次数与配额都不变
    assert await _used_count(db, "SELECT used_count FROM redemption_codes WHERE code = ?", "OCR-USE-PAST") == 0
    assert (await users.get_quota(user_id))["remaining_pages"] == 0

    await _insert_code(db, "OCR-USE-FUTURE", NAIVE_FUTURE, admin_id)
    ok, msg, pages = await codes.use_code("OCR-USE-FUTURE", user_id)
    assert ok is True, msg
    assert pages == 10
    assert (await users.get_quota(user_id))["remaining_pages"] == 10


@pytest.mark.asyncio
async def test_validate_token_naive_expiry_does_not_raise(tmp_path):
    db = DatabaseManager(str(tmp_path / "token_validate.db"))
    await db.initialize()
    admin_id = await UserModel(db).create_user("admin_token", "secret123", is_admin=True)
    assert admin_id
    tokens = RegistrationTokenModel(db)

    await _insert_token(db, "naive-future-token", NAIVE_FUTURE, admin_id)
    assert await tokens.validate_token("naive-future-token") == (True, "有效")

    await _insert_token(db, "naive-past-token", NAIVE_PAST, admin_id)
    assert await tokens.validate_token("naive-past-token") == (False, "注册令牌已过期")

    await _insert_token(db, "garbage-token", GARBAGE, admin_id)
    assert await tokens.validate_token("garbage-token") == (False, "注册令牌已过期")


@pytest.mark.asyncio
async def test_use_token_naive_expiry_expires_without_partial_write(tmp_path):
    db = DatabaseManager(str(tmp_path / "token_use.db"))
    await db.initialize()
    users = UserModel(db)
    admin_id = await users.create_user("admin_use_token", "secret123", is_admin=True)
    user_id = await users.create_user("token_user", "secret123")
    assert admin_id and user_id
    tokens = RegistrationTokenModel(db)

    await _insert_token(db, "use-past-token", NAIVE_PAST, admin_id)
    assert await tokens.use_token("use-past-token", user_id, "token_user") == (False, "注册令牌已过期")
    assert await _used_count(db, "SELECT used_count FROM registration_tokens WHERE token = ?", "use-past-token") == 0

    await _insert_token(db, "use-future-token", NAIVE_FUTURE, admin_id)
    assert await tokens.use_token("use-future-token", user_id, "token_user") == (True, "使用成功")
    assert await _used_count(db, "SELECT used_count FROM registration_tokens WHERE token = ?", "use-future-token") == 1
