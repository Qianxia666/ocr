import asyncio
import hashlib
import logging
import secrets
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

from core import aiosqlite_compat as aiosqlite
from core.password_hashing import hash_password as _hash_password
from core.password_hashing import verify_password as _verify_password

logger = logging.getLogger(__name__)

# 会话有效期（天）。Cookie 与服务端 session_expires_at 统一以此为准。
SESSION_TTL_DAYS = 7


def hash_session_token(token: str) -> str:
    """计算 Session Token 的入库摘要。

    明文 token 只允许存在于 Cookie 与内存中；数据库仅保存 SHA-256 十六进制摘要，
    这样即使数据库/备份泄漏，攻击者也无法直接复用会话。
    """
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


def _session_expiry_iso(days: int = SESSION_TTL_DAYS) -> str:
    """生成 session 过期时间（UTC ISO8601）。"""
    return (datetime.now(UTC) + timedelta(days=days)).isoformat()


def _parse_expiry_utc(value: Any) -> datetime | None:
    """把数据库中的过期时间解析为带时区（UTC）的 ``datetime``。

    - ``None`` / 空串：返回 ``None``，表示「无过期时间」；
    - 朴素时间（SQLite ``datetime('now','+7 days')`` 产物、历史迁移数据、人工
      SQL 写入）：按 UTC 解释。生产代码统一用 ``datetime.now(UTC)``（aware），
      与朴素值比较会抛 ``TypeError: can't compare offset-naive and offset-aware``；
    - 格式非法：抛 ``ValueError``，由调用方决定 fail-open / fail-closed。
    """
    if value is None or (isinstance(value, str) and not value.strip()):
        return None
    expires_at = value if isinstance(value, datetime) else datetime.fromisoformat(str(value).strip().replace(" ", "T"))
    if expires_at.tzinfo is None:
        expires_at = expires_at.replace(tzinfo=UTC)
    return expires_at


def _session_is_expired(value: Any) -> bool:
    """判断 session_expires_at 是否已过期。

    - None / 空值：视为历史遗留会话（迁移前写入，无过期字段），交由调用方走升级路径；
    - 无法解析：按已过期处理（fail-closed）；
    - 同时兼容 SQLite ``datetime('now','+7 days')`` 产生的朴素 UTC 字符串。
    """
    if value is None or (isinstance(value, str) and not value.strip()):
        return False
    try:
        expires_at = _parse_expiry_utc(value)
    except (TypeError, ValueError):
        logger.warning("无法解析 session_expires_at=%r，按已过期处理", value)
        return True
    if expires_at is None:
        return False
    return expires_at <= datetime.now(UTC)


class UserModel:
    """用户模型,提供用户相关的数据库操作"""

    def __init__(self, db_manager):
        self.db_manager = db_manager

    def hash_password(self, password: str) -> str:
        """对密码进行哈希加密"""
        return _hash_password(password)

    def verify_password(self, password: str, password_hash: str) -> bool:
        """验证密码是否正确"""
        try:
            return _verify_password(password, password_hash)
        except Exception as e:
            logger.error(f"密码验证失败: {e}")
            return False

    async def create_user(
        self, username: str, password: str, is_admin: bool = False, total_pages: int = 0, auto_first_admin: bool = False
    ) -> str | None:
        """创建新用户，返回用户ID"""
        try:
            user_id = str(uuid.uuid4())
            # 密码哈希属于 CPU 密集操作，放到线程池避免阻塞事件循环
            password_hash = await asyncio.to_thread(self.hash_password, password)
            # 明文 token 不落库：仅保存摘要（该 token 不会下发给客户端，等价于「无活跃会话」占位）
            session_token_hash = hash_session_token(secrets.token_urlsafe(32))
            session_expires_at = _session_expiry_iso()

            async with self.db_manager.get_connection() as db:
                effective_is_admin = bool(is_admin)
                effective_total_pages = total_pages
                if auto_first_admin:
                    await db.execute("BEGIN IMMEDIATE")
                    async with db.execute("SELECT COUNT(*) FROM users") as cursor:
                        row = await cursor.fetchone()
                    effective_is_admin = bool(row and row[0] == 0)
                    effective_total_pages = 1000000 if effective_is_admin else 0

                await db.execute(
                    """
                    INSERT INTO users (
                        id, username, password_hash, is_admin, total_pages, used_pages,
                        created_at, last_login, session_token, session_expires_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                    (
                        user_id,
                        username,
                        password_hash,
                        1 if effective_is_admin else 0,
                        effective_total_pages,
                        0,
                        datetime.now(UTC).isoformat(),
                        datetime.now(UTC).isoformat(),
                        session_token_hash,
                        session_expires_at,
                    ),
                )
                await db.commit()
                logger.info(f"用户 {username} ({user_id[:8]}...) 创建成功 (管理员: {effective_is_admin})")
                return user_id
        except Exception as e:
            logger.error(f"创建用户失败 {username}: {e}")
            return None

    async def authenticate(self, username: str, password: str) -> dict[str, Any] | None:
        """验证用户名和密码，返回用户信息"""
        try:
            user = await self.get_user_by_username(username)
            if not user:
                return None

            # 检查用户是否被禁用
            if user.get("is_disabled", False):
                logger.warning(f"用户 {username} 已被禁用，拒绝登录")
                return None

            if await asyncio.to_thread(self.verify_password, password, user["password_hash"]):
                # 更新最后登录时间
                await self.update_last_login(user["id"])
                return user
            return None
        except Exception as e:
            logger.error(f"用户认证失败 {username}: {e}")
            return None

    async def get_user(self, user_id: str) -> dict[str, Any] | None:
        """根据ID获取用户信息"""
        try:
            async with self.db_manager.get_connection() as db:
                db.row_factory = aiosqlite.Row
                async with db.execute(
                    """
                    SELECT * FROM users WHERE id = ?
                """,
                    (user_id,),
                ) as cursor:
                    row = await cursor.fetchone()
                    if row:
                        user = dict(row)
                        # 转换布尔值
                        user["is_admin"] = bool(user["is_admin"])
                        user["is_disabled"] = bool(user.get("is_disabled", 0))
                        return user
                    return None
        except Exception as e:
            logger.error(f"获取用户失败 {user_id}: {e}")
            return None

    async def get_user_by_session(self, session_token: str) -> dict[str, Any] | None:
        """根据Session Token获取用户信息（按 SHA-256 摘要查询，并校验过期）

        兼容路径：迁移前写入数据库的是明文 token。先按摘要查，未命中再用明文查一次；
        命中即立刻把该行升级为摘要存储，并补一个有效期，避免历史会话无限期有效。
        """
        if not session_token:
            return None

        token_hash = hash_session_token(session_token)
        try:
            async with self.db_manager.get_connection() as db:
                db.row_factory = aiosqlite.Row
                async with db.execute(
                    """
                    SELECT * FROM users WHERE session_token = ?
                """,
                    (token_hash,),
                ) as cursor:
                    row = await cursor.fetchone()

                legacy_upgraded = False
                if row is None:
                    # 兼容历史明文 token（仅此一处允许明文比对，命中后立即转哈希）
                    async with db.execute(
                        """
                        SELECT * FROM users WHERE session_token = ?
                    """,
                        (session_token,),
                    ) as cursor:
                        row = await cursor.fetchone()
                    if row is not None:
                        legacy_upgraded = True
                        await db.execute(
                            """
                            UPDATE users
                            SET session_token = ?,
                                session_expires_at = COALESCE(session_expires_at, ?)
                            WHERE id = ?
                        """,
                            (token_hash, _session_expiry_iso(), row["id"]),
                        )
                        await db.commit()
                        logger.warning(
                            "检测到遗留明文 session token，已自动升级为哈希存储 (user=%s...)", str(row["id"])[:8]
                        )

                if row is None:
                    return None

                user = dict(row)
                user["is_admin"] = bool(user["is_admin"])
                user["is_disabled"] = bool(user.get("is_disabled", 0))
                if legacy_upgraded:
                    user["session_token"] = token_hash
                    user["session_expires_at"] = user.get("session_expires_at") or _session_expiry_iso()

                # 过期会话：清空该行 token/过期时间并视为未登录
                if _session_is_expired(user.get("session_expires_at")):
                    await db.execute(
                        """
                        UPDATE users SET session_token = NULL, session_expires_at = NULL
                        WHERE id = ?
                    """,
                        (user["id"],),
                    )
                    await db.commit()
                    logger.warning("用户 %s... 的 session 已过期，已失效该会话", str(user["id"])[:8])
                    return None

                return user
        except Exception as e:
            logger.error(f"根据Session获取用户失败: {e}")
            return None

    async def get_user_by_username(self, username: str) -> dict[str, Any] | None:
        """根据用户名获取用户信息"""
        try:
            async with self.db_manager.get_connection() as db:
                db.row_factory = aiosqlite.Row
                async with db.execute(
                    """
                    SELECT * FROM users WHERE username = ?
                """,
                    (username,),
                ) as cursor:
                    row = await cursor.fetchone()
                    if row:
                        user = dict(row)
                        user["is_admin"] = bool(user["is_admin"])
                        user["is_disabled"] = bool(user.get("is_disabled", 0))
                        return user
                    return None
        except Exception as e:
            logger.error(f"根据用户名获取用户失败 {username}: {e}")
            return None

    async def update_last_login(self, user_id: str) -> bool:
        """更新最后登录时间"""
        try:
            async with self.db_manager.get_connection() as db:
                await db.execute(
                    """
                    UPDATE users SET last_login = ? WHERE id = ?
                """,
                    (datetime.now(UTC).isoformat(), user_id),
                )
                await db.commit()
                return True
        except Exception as e:
            logger.error(f"更新登录时间失败 {user_id}: {e}")
            return False

    async def update_session_token(
        self, user_id: str, session_token: str | None, expires_in_days: int = SESSION_TTL_DAYS
    ) -> bool:
        """写入/清除用户的Session Token（入参为明文，入库自动转哈希；None 表示清除）"""
        try:
            async with self.db_manager.get_connection() as db:
                if session_token is None:
                    await db.execute(
                        """
                        UPDATE users SET session_token = NULL, session_expires_at = NULL
                        WHERE id = ?
                    """,
                        (user_id,),
                    )
                else:
                    await db.execute(
                        """
                        UPDATE users SET session_token = ?, session_expires_at = ?
                        WHERE id = ?
                    """,
                        (hash_session_token(session_token), _session_expiry_iso(expires_in_days), user_id),
                    )
                await db.commit()
                return True
        except Exception as e:
            logger.error(f"更新Session Token失败 {user_id}: {e}")
            return False

    async def add_pages(self, user_id: str, pages: int) -> bool:
        """增加用户的总页数"""
        if not isinstance(pages, int) or isinstance(pages, bool) or pages < 0:
            return False
        try:
            async with self.db_manager.get_connection() as db:
                cursor = await db.execute(
                    """
                    UPDATE users SET total_pages = total_pages + ? WHERE id = ?
                """,
                    (pages, user_id),
                )
                await db.commit()
                if cursor.rowcount != 1:
                    return False
                logger.info(f"用户 {user_id} 增加 {pages} 页配额")
                return True
        except Exception as e:
            logger.error(f"增加页数失败 {user_id}: {e}")
            return False

    async def consume_pages(self, user_id: str, pages: int) -> bool:
        """原子预占页数：余额校验与扣减在同一条 UPDATE 内完成。

        语义约定：
        - 返回 True  == 本次请求已成功占用 ``pages`` 页（rowcount == 1）；
        - 返回 False == 页数非法 / 用户不存在 / 剩余配额不足（三者均不产生副作用）。

        关键点：条件 ``total_pages - used_pages >= ?`` 交给数据库判定，SQLite 对
        单条 UPDATE 持有写锁，因此并发请求不会出现「都通过 SELECT 校验、随后一起
        扣减导致 used_pages > total_pages」的超额窗口，也不需要应用层加锁。
        """
        if not isinstance(pages, int) or isinstance(pages, bool) or pages <= 0:
            logger.warning("配额预占参数非法 user_id=%s pages=%r reason=invalid_pages", user_id, pages)
            return False
        try:
            async with self.db_manager.get_connection() as db:
                cursor = await db.execute(
                    """
                    UPDATE users
                    SET used_pages = used_pages + ?
                    WHERE id = ? AND total_pages - used_pages >= ?
                    """,
                    (pages, user_id, pages),
                )
                await db.commit()
                if cursor.rowcount != 1:
                    logger.warning(
                        "配额预占失败 user_id=%s pages=%s reason=insufficient_or_missing",
                        user_id,
                        pages,
                    )
                    return False
                logger.info("用户 %s 预占 %s 页", user_id, pages)
                return True
        except Exception as e:
            logger.error(f"配额预占异常 {user_id} (pages={pages}): {e}")
            return False

    async def deduct_pages(self, user_id: str, pages: int) -> bool:
        """扣除用户使用的页数

        .. deprecated::
            请改用 :meth:`consume_pages`。本方法名称暗示「无条件扣减」，
            容易与「先 get_quota 再 deduct」的两步写法配对使用而产生并发超额。
        """
        if not isinstance(pages, int) or isinstance(pages, bool) or pages <= 0:
            return False
        try:
            async with self.db_manager.get_connection() as db:
                cursor = await db.execute(
                    """
                    UPDATE users
                    SET used_pages = used_pages + ?
                    WHERE id = ? AND used_pages + ? <= total_pages
                """,
                    (pages, user_id, pages),
                )
                await db.commit()
                if cursor.rowcount != 1:
                    logger.warning(f"用户 {user_id} 配额不足或不存在")
                    return False
                logger.info(f"用户 {user_id} 扣除 {pages} 页")
                return True
        except Exception as e:
            logger.error(f"扣除页数失败 {user_id}: {e}")
            return False

    async def refund_pages(self, user_id: str, pages: int) -> bool:
        """返还用户已扣除的页数"""
        if not isinstance(pages, int) or isinstance(pages, bool):
            return False
        if pages <= 0:
            return True
        try:
            async with self.db_manager.get_connection() as db:
                cursor = await db.execute(
                    """
                    UPDATE users
                    SET used_pages = CASE
                        WHEN used_pages >= ? THEN used_pages - ?
                        ELSE 0
                    END
                    WHERE id = ?
                """,
                    (pages, pages, user_id),
                )
                await db.commit()
                if cursor.rowcount != 1:
                    return False
                logger.info(f"用户 {user_id} 返还 {pages} 页配额")
                return True
        except Exception as e:
            logger.error(f"返还页数失败 {user_id}: {e}")
            return False

    async def get_quota(self, user_id: str) -> dict[str, int] | None:
        """获取用户配额信息"""
        try:
            async with (
                self.db_manager.get_connection() as db,
                db.execute(
                    """
                    SELECT total_pages, used_pages FROM users WHERE id = ?
                    """,
                    (user_id,),
                ) as cursor,
            ):
                row = await cursor.fetchone()
                if row:
                    total_pages, used_pages = row
                    return {
                        "total_pages": total_pages,
                        "used_pages": used_pages,
                        "remaining_pages": total_pages - used_pages,
                    }
                return None
        except Exception as e:
            logger.error(f"获取配额失败 {user_id}: {e}")
            return None

    async def set_quota(self, user_id: str, total_pages: int) -> bool:
        """设置用户总配额"""
        if not isinstance(total_pages, int) or isinstance(total_pages, bool) or total_pages < 0:
            return False
        try:
            async with self.db_manager.get_connection() as db:
                cursor = await db.execute(
                    """
                    UPDATE users
                    SET total_pages = ?
                    WHERE id = ? AND used_pages <= ?
                """,
                    (total_pages, user_id, total_pages),
                )
                await db.commit()
                if cursor.rowcount != 1:
                    return False
                logger.info(f"用户 {user_id} 配额设置为 {total_pages} 页")
                return True
        except Exception as e:
            logger.error(f"设置配额失败 {user_id}: {e}")
            return False

    @staticmethod
    def _status_condition(status: str | None) -> str | None:
        """把管理端的状态筛选映射为 SQL 条件。

        筛选必须在数据库里做：只在前端过滤当前页会让其它页的命中项全部漏报，
        总数与分页也会与实际结果不一致。
        """
        if status == "active":
            return "is_disabled = 0 AND is_admin = 0"
        if status == "disabled":
            return "is_disabled = 1"
        if status == "admin":
            return "is_admin = 1"
        return None

    async def get_all_users(
        self,
        limit: int = 100,
        offset: int = 0,
        search: str | None = None,
        status: str | None = None,
    ) -> list[dict[str, Any]]:
        """获取所有用户列表，支持搜索与状态筛选"""
        try:
            async with self.db_manager.get_connection() as db:
                db.row_factory = aiosqlite.Row

                conditions = []
                params = []
                if search:
                    # 支持按用户名或UUID搜索（模糊匹配）
                    search_pattern = f"%{search}%"
                    conditions.append("(username LIKE ? OR id LIKE ?)")
                    params.extend([search_pattern, search_pattern])

                status_condition = self._status_condition(status)
                if status_condition:
                    conditions.append(status_condition)

                where_clause = f"WHERE {' AND '.join(conditions)}" if conditions else ""
                query = f"""
                    SELECT id, username, is_admin, is_disabled, total_pages, used_pages,
                           created_at, last_login
                    FROM users
                    {where_clause}
                    ORDER BY created_at DESC
                    LIMIT ? OFFSET ?
                """
                params.extend([limit, offset])

                async with db.execute(query, params) as cursor:
                    rows = await cursor.fetchall()
                    users = []
                    for row in rows:
                        user = dict(row)
                        user["is_admin"] = bool(user["is_admin"])
                        user["is_disabled"] = bool(user.get("is_disabled", 0))
                        user["remaining_pages"] = user["total_pages"] - user["used_pages"]
                        users.append(user)
                    return users
        except Exception as e:
            logger.error(f"获取用户列表失败: {e}")
            return []

    async def count_users(self, search: str | None = None, status: str | None = None) -> int:
        """统计用户总数，支持搜索与状态过滤"""
        try:
            async with self.db_manager.get_connection() as db:
                conditions = []
                params = []
                if search:
                    search_pattern = f"%{search}%"
                    conditions.append("(username LIKE ? OR id LIKE ?)")
                    params.extend([search_pattern, search_pattern])

                status_condition = self._status_condition(status)
                if status_condition:
                    conditions.append(status_condition)

                where_clause = f"WHERE {' AND '.join(conditions)}" if conditions else ""
                async with db.execute(f"SELECT COUNT(*) FROM users {where_clause}", params) as cursor:
                    row = await cursor.fetchone()
                    return row[0] if row else 0
        except Exception as e:
            logger.error(f"统计用户数失败: {e}")
            return 0

    async def get_user_stats(self) -> dict[str, int]:
        """管理端用户统计：聚合查询，避免按行数截断导致数字偏小。"""
        try:
            async with (
                self.db_manager.get_connection() as db,
                db.execute("""
                    SELECT COUNT(*),
                           COALESCE(SUM(is_admin), 0),
                           COALESCE(SUM(total_pages), 0),
                           COALESCE(SUM(used_pages), 0)
                    FROM users
                """) as cursor,
            ):
                row = await cursor.fetchone()
                if not row:
                    return {"total": 0, "admins": 0, "total_pages": 0, "used_pages": 0}
                return {
                    "total": int(row[0] or 0),
                    "admins": int(row[1] or 0),
                    "total_pages": int(row[2] or 0),
                    "used_pages": int(row[3] or 0),
                }
        except Exception as e:
            logger.error(f"统计用户聚合数据失败: {e}")
            return {"total": 0, "admins": 0, "total_pages": 0, "used_pages": 0}

    async def disable_user(self, user_id: str) -> bool:
        """禁用用户。

        Returns:
            bool: True 表示已禁用；False 表示数据库错误（可重试）。

        Raises:
            LookupError: 目标用户不存在（调用方应映射为 404，而不是 500）。
        """
        try:
            async with self.db_manager.get_connection() as db:
                cursor = await db.execute(
                    """
                    UPDATE users
                    SET is_disabled = 1, session_token = NULL, session_expires_at = NULL
                    WHERE id = ?
                """,
                    (user_id,),
                )
                await db.commit()
                if cursor.rowcount != 1:
                    raise LookupError(f"user not found: {user_id}")
                logger.info(f"用户 {user_id} 已被禁用")
                return True
        except LookupError:
            raise
        except Exception as e:
            logger.error(f"禁用用户失败 {user_id}: {e}")
            return False

    async def enable_user(self, user_id: str) -> bool:
        """启用用户。

        Returns:
            bool: True 表示已启用；False 表示数据库错误（可重试）。

        Raises:
            LookupError: 目标用户不存在（调用方应映射为 404，而不是 500）。
        """
        try:
            async with self.db_manager.get_connection() as db:
                cursor = await db.execute(
                    """
                    UPDATE users SET is_disabled = 0 WHERE id = ?
                """,
                    (user_id,),
                )
                await db.commit()
                if cursor.rowcount != 1:
                    raise LookupError(f"user not found: {user_id}")
                logger.info(f"用户 {user_id} 已被启用")
                return True
        except LookupError:
            raise
        except Exception as e:
            logger.error(f"启用用户失败 {user_id}: {e}")
            return False

    async def delete_user(self, user_id: str) -> bool:
        """Delete a user when a multi-step registration cannot be finalized."""
        try:
            async with self.db_manager.get_connection() as db:
                cursor = await db.execute("DELETE FROM users WHERE id = ?", (user_id,))
                await db.commit()
                return cursor.rowcount == 1
        except Exception as exc:
            logger.error("删除未完成注册的用户失败 %s: %s", user_id, exc)
            return False


class RedemptionCodeModel:
    """兑换码模型,提供兑换码相关的数据库操作"""

    def __init__(self, db_manager):
        self.db_manager = db_manager

    def generate_code(self) -> str:
        """生成唯一兑换码"""
        # 使用secrets生成安全的随机码
        return f"OCR-{secrets.token_hex(8).upper()}"

    async def create_code(
        self,
        created_by: str,
        pages: int,
        max_uses: int = 1,
        expires_days: int | None = None,
        description: str | None = None,
    ) -> str | None:
        """创建兑换码"""
        if not isinstance(pages, int) or isinstance(pages, bool) or pages <= 0:
            return None
        if not isinstance(max_uses, int) or isinstance(max_uses, bool) or max_uses <= 0:
            return None
        if expires_days is not None and (
            not isinstance(expires_days, int) or isinstance(expires_days, bool) or expires_days <= 0
        ):
            return None
        try:
            code = self.generate_code()
            expires_at = None
            if expires_days:
                expires_at = (datetime.now(UTC) + timedelta(days=expires_days)).isoformat()

            async with self.db_manager.get_connection() as db:
                await db.execute(
                    """
                    INSERT INTO redemption_codes (
                        code, pages, max_uses, used_count, created_by,
                        created_at, expires_at, is_active, description
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                    (code, pages, max_uses, 0, created_by, datetime.now(UTC).isoformat(), expires_at, 1, description),
                )
                await db.commit()
                logger.info(f"兑换码 {code} 创建成功 (页数: {pages}, 用途: {max_uses})")
                return code
        except Exception as e:
            import traceback

            logger.error(f"创建兑换码失败: {e}\n{traceback.format_exc()}")
            return None

    async def get_code(self, code: str) -> dict[str, Any] | None:
        """获取兑换码信息"""
        try:
            async with self.db_manager.get_connection() as db:
                db.row_factory = aiosqlite.Row
                async with db.execute(
                    """
                    SELECT * FROM redemption_codes WHERE code = ?
                """,
                    (code,),
                ) as cursor:
                    row = await cursor.fetchone()
                    if row:
                        code_info = dict(row)
                        code_info["is_active"] = bool(code_info["is_active"])
                        return code_info
                    return None
        except Exception as e:
            logger.error(f"获取兑换码失败 {code}: {e}")
            return None

    async def validate_code(self, code: str) -> tuple[bool, str]:
        """验证兑换码是否有效"""
        code_info = await self.get_code(code)

        if not code_info:
            return False, "兑换码不存在"

        if not code_info["is_active"]:
            return False, "兑换码已被禁用"

        if code_info["used_count"] >= code_info["max_uses"]:
            return False, "兑换码已达到最大使用次数"

        raw_expires_at = code_info["expires_at"]
        if raw_expires_at:
            try:
                expires_at = _parse_expiry_utc(raw_expires_at)
            except (TypeError, ValueError):
                logger.warning(f"兑换码 {code} 的 expires_at 非法: {raw_expires_at!r}，按已过期处理")
                return False, "兑换码已过期"
            if expires_at is not None and datetime.now(UTC) > expires_at:
                return False, "兑换码已过期"

        return True, "有效"

    async def use_code(self, code: str, user_id: str) -> tuple[bool, str, int]:
        """Consume a code and grant pages in one serialized transaction."""
        now = datetime.now(UTC)
        try:
            async with self.db_manager.get_connection() as db:
                await db.execute("BEGIN IMMEDIATE")

                async with db.execute(
                    """
                    SELECT pages, max_uses, used_count, expires_at, is_active
                    FROM redemption_codes WHERE code = ?
                    """,
                    (code,),
                ) as cursor:
                    row = await cursor.fetchone()

                if not row:
                    await db.rollback()
                    return False, "兑换码不存在", 0

                pages, max_uses, used_count, expires_at, is_active = row
                if not is_active:
                    await db.rollback()
                    return False, "兑换码已被禁用", 0
                if used_count >= max_uses:
                    await db.rollback()
                    return False, "兑换码已达到最大使用次数", 0
                if expires_at:
                    try:
                        expiry = _parse_expiry_utc(expires_at)
                    except (TypeError, ValueError):
                        logger.warning(f"兑换码 {code} 的 expires_at 非法: {expires_at!r}，按已过期处理")
                        await db.rollback()
                        return False, "兑换码已过期", 0
                    if expiry is not None and now > expiry:
                        await db.rollback()
                        return False, "兑换码已过期", 0

                async with db.execute(
                    "SELECT 1 FROM redemption_history WHERE user_id = ? AND code = ? LIMIT 1",
                    (user_id, code),
                ) as cursor:
                    if await cursor.fetchone():
                        await db.rollback()
                        return False, "您不能重复兑换该兑换码", 0

                update_cursor = await db.execute(
                    """
                    UPDATE redemption_codes
                    SET used_count = used_count + 1
                    WHERE code = ? AND is_active = 1 AND used_count < max_uses
                    """,
                    (code,),
                )
                if update_cursor.rowcount != 1:
                    await db.rollback()
                    return False, "兑换码已达到最大使用次数", 0

                user_cursor = await db.execute(
                    "UPDATE users SET total_pages = total_pages + ? WHERE id = ?",
                    (pages, user_id),
                )
                if user_cursor.rowcount != 1:
                    await db.rollback()
                    return False, "用户不存在", 0

                await db.execute(
                    """
                    INSERT INTO redemption_history (
                        user_id, code, pages_granted, redeemed_at
                    ) VALUES (?, ?, ?, ?)
                    """,
                    (user_id, code, pages, now.isoformat()),
                )
                await db.commit()
                logger.info("用户 %s 兑换码 %s 成功,获得 %s 页", user_id, code, pages)
                return True, "兑换成功", pages
        except Exception as e:
            # 详细原因只进日志：异常文本可能含 SQL / 表结构 / 文件路径，
            # 回吐给终端用户即信息泄漏（P1）。
            logger.error(f"使用兑换码失败 {code}: {e}")
            return False, "兑换失败，请稍后重试", 0

    async def deactivate_code(self, code: str) -> bool:
        """禁用兑换码"""
        try:
            async with self.db_manager.get_connection() as db:
                cursor = await db.execute(
                    """
                    UPDATE redemption_codes SET is_active = 0 WHERE code = ?
                """,
                    (code,),
                )
                await db.commit()
                if cursor.rowcount != 1:
                    logger.warning(f"禁用兑换码失败，兑换码不存在: {code}")
                    return False
                logger.info(f"兑换码 {code} 已禁用")
                return True
        except Exception as e:
            logger.error(f"禁用兑换码失败 {code}: {e}")
            return False

    async def activate_code(self, code: str) -> bool:
        """激活兑换码"""
        try:
            async with self.db_manager.get_connection() as db:
                cursor = await db.execute(
                    """
                    UPDATE redemption_codes SET is_active = 1 WHERE code = ?
                """,
                    (code,),
                )
                await db.commit()
                if cursor.rowcount != 1:
                    logger.warning(f"激活兑换码失败，兑换码不存在: {code}")
                    return False
                logger.info(f"兑换码 {code} 已激活")
                return True
        except Exception as e:
            logger.error(f"激活兑换码失败 {code}: {e}")
            return False

    async def delete_code(self, code: str) -> bool:
        """删除兑换码。

        ``redemption_history.code`` 有外键指向 ``redemption_codes`` 且没有级联
        动作，而兑换记录是要长期保留的审计数据：直接 DELETE 会让「删除已被
        兑换过的兑换码」必然触发 IntegrityError。与 ``delete_token`` 一致，
        在独立连接上临时关闭外键，删除后历史行作为归档保留。
        """
        try:
            async with self.db_manager.get_connection() as db:
                await db.execute("PRAGMA foreign_keys = OFF")
                try:
                    cursor = await db.execute(
                        "DELETE FROM redemption_codes WHERE code = ?",
                        (code,),
                    )
                    await db.commit()
                finally:
                    await db.execute("PRAGMA foreign_keys = ON")
                if cursor.rowcount != 1:
                    logger.warning(f"删除兑换码失败，兑换码不存在: {code}")
                    return False
                logger.info(f"兑换码 {code} 已删除（兑换历史保留）")
                return True
        except Exception as e:
            logger.error(f"删除兑换码失败 {code}: {e}")
            return False

    @staticmethod
    def _code_status_condition(status: str | None) -> tuple[str | None, list[Any]]:
        """把管理端的状态筛选映射为 SQL 条件（含参数）。"""
        if status == "unused":
            return "used_count = 0", []
        if status == "used":
            return "used_count > 0 AND used_count < max_uses", []
        if status == "exhausted":
            return "used_count >= max_uses", []
        if status == "expired":
            # 与 validate_code 的解析口径保持一致：兼容 'YYYY-MM-DD HH:MM:SS'
            # 等非 isoformat 的历史值；无法解析的值按「已过期」处理（fail-closed），
            # 不能像字符串比较那样把它们静默排除在外。
            normalized = "datetime(replace(expires_at, ' ', 'T'))"
            return (
                "(expires_at IS NOT NULL AND TRIM(expires_at) != '' "
                f"AND ({normalized} IS NULL OR {normalized} < datetime('now')))"
            ), []
        return None, []

    async def get_all_codes(
        self,
        created_by: str | None = None,
        limit: int = 100,
        offset: int = 0,
        search: str | None = None,
        status: str | None = None,
    ) -> list[dict[str, Any]]:
        """获取所有兑换码列表，支持搜索与状态筛选"""
        try:
            async with self.db_manager.get_connection() as db:
                db.row_factory = aiosqlite.Row

                # 构建查询条件
                conditions = []
                params = []

                if created_by:
                    conditions.append("created_by = ?")
                    params.append(created_by)

                if search:
                    # 搜索兑换码和描述字段
                    search_pattern = f"%{search}%"
                    conditions.append("(code LIKE ? OR description LIKE ?)")
                    params.extend([search_pattern, search_pattern])

                status_condition, status_params = self._code_status_condition(status)
                if status_condition:
                    conditions.append(status_condition)
                    params.extend(status_params)

                where_clause = ""
                if conditions:
                    where_clause = "WHERE " + " AND ".join(conditions)

                query = f"""
                    SELECT * FROM redemption_codes
                    {where_clause}
                    ORDER BY created_at DESC
                    LIMIT ? OFFSET ?
                """
                params.extend([limit, offset])

                async with db.execute(query, params) as cursor:
                    rows = await cursor.fetchall()
                    codes = []
                    for row in rows:
                        code_info = dict(row)
                        code_info["is_active"] = bool(code_info["is_active"])
                        code_info["remaining_uses"] = code_info["max_uses"] - code_info["used_count"]
                        codes.append(code_info)
                    return codes
        except Exception as e:
            logger.error(f"获取兑换码列表失败: {e}")
            return []

    async def count_codes(self, search: str | None = None, status: str | None = None) -> int:
        """统计兑换码总数，支持搜索与状态过滤"""
        try:
            async with self.db_manager.get_connection() as db:
                conditions = []
                params = []
                if search:
                    search_pattern = f"%{search}%"
                    conditions.append("(code LIKE ? OR description LIKE ?)")
                    params.extend([search_pattern, search_pattern])

                status_condition, status_params = self._code_status_condition(status)
                if status_condition:
                    conditions.append(status_condition)
                    params.extend(status_params)

                where_clause = f"WHERE {' AND '.join(conditions)}" if conditions else ""
                async with db.execute(f"SELECT COUNT(*) FROM redemption_codes {where_clause}", params) as cursor:
                    row = await cursor.fetchone()
                    return row[0] if row else 0
        except Exception as e:
            logger.error(f"统计兑换码数失败: {e}")
            return 0

    async def get_code_stats(self) -> dict[str, int]:
        """管理端兑换码统计：聚合查询，不受列表分页上限影响。"""
        try:
            async with (
                self.db_manager.get_connection() as db,
                db.execute("""
                    SELECT COUNT(*), COALESCE(SUM(is_active), 0)
                    FROM redemption_codes
                """) as cursor,
            ):
                row = await cursor.fetchone()
                if not row:
                    return {"total": 0, "active": 0}
                return {"total": int(row[0] or 0), "active": int(row[1] or 0)}
        except Exception as e:
            logger.error(f"统计兑换码聚合数据失败: {e}")
            return {"total": 0, "active": 0}

    async def get_redemption_history(
        self,
        user_id: str | None = None,
        code: str | None = None,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        """获取兑换历史"""
        try:
            async with self.db_manager.get_connection() as db:
                db.row_factory = aiosqlite.Row

                if user_id:
                    query = """
                        SELECT * FROM redemption_history
                        WHERE user_id = ?
                        ORDER BY redeemed_at DESC LIMIT ?
                    """
                    params = (user_id, limit)
                elif code:
                    query = """
                        SELECT * FROM redemption_history
                        WHERE code = ?
                        ORDER BY redeemed_at DESC LIMIT ?
                    """
                    params = (code, limit)
                else:
                    query = """
                        SELECT * FROM redemption_history
                        ORDER BY redeemed_at DESC LIMIT ?
                    """
                    params = (limit,)

                async with db.execute(query, params) as cursor:
                    rows = await cursor.fetchall()
                    return [dict(row) for row in rows]
        except Exception as e:
            logger.error(f"获取兑换历史失败: {e}")
            return []

    async def get_redemption_history_with_users(
        self,
        code: str | None = None,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        """获取兑换历史（包含用户信息）"""
        try:
            async with self.db_manager.get_connection() as db:
                db.row_factory = aiosqlite.Row

                if code:
                    query = """
                        SELECT
                            rh.id, rh.user_id, rh.code, rh.pages_granted, rh.redeemed_at,
                            u.username, u.id as user_uuid
                        FROM redemption_history rh
                        LEFT JOIN users u ON rh.user_id = u.id
                        WHERE rh.code = ?
                        ORDER BY rh.redeemed_at DESC LIMIT ?
                    """
                    params = (code, limit)
                else:
                    query = """
                        SELECT
                            rh.id, rh.user_id, rh.code, rh.pages_granted, rh.redeemed_at,
                            u.username, u.id as user_uuid
                        FROM redemption_history rh
                        LEFT JOIN users u ON rh.user_id = u.id
                        ORDER BY rh.redeemed_at DESC LIMIT ?
                    """
                    params = (limit,)

                async with db.execute(query, params) as cursor:
                    rows = await cursor.fetchall()
                    return [dict(row) for row in rows]
        except Exception as e:
            logger.error(f"获取兑换历史（含用户信息）失败: {e}")
            return []


class RegistrationTokenModel:
    """注册令牌模型,提供注册令牌相关的数据库操作"""

    def __init__(self, db_manager):
        self.db_manager = db_manager

    def generate_token(self) -> str:
        """生成唯一注册令牌"""
        return secrets.token_urlsafe(32)

    async def create_token(
        self, created_by: str, max_uses: int = 1, expires_days: int | None = None, description: str | None = None
    ) -> str | None:
        """创建注册令牌"""
        if not isinstance(max_uses, int) or isinstance(max_uses, bool) or max_uses <= 0:
            return None
        if expires_days is not None and (
            not isinstance(expires_days, int) or isinstance(expires_days, bool) or expires_days <= 0
        ):
            return None
        try:
            token = self.generate_token()
            expires_at = None
            if expires_days:
                expires_at = (datetime.now(UTC) + timedelta(days=expires_days)).isoformat()

            async with self.db_manager.get_connection() as db:
                await db.execute(
                    """
                    INSERT INTO registration_tokens (
                        token, max_uses, used_count, created_by,
                        created_at, expires_at, is_active, description
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                    (token, max_uses, 0, created_by, datetime.now(UTC).isoformat(), expires_at, 1, description),
                )
                await db.commit()
                logger.info(f"注册令牌创建成功 (最大使用次数: {max_uses})")
                return token
        except Exception as e:
            logger.error(f"创建注册令牌失败: {e}")
            return None

    async def get_token(self, token: str) -> dict[str, Any] | None:
        """获取注册令牌信息"""
        try:
            async with self.db_manager.get_connection() as db:
                db.row_factory = aiosqlite.Row
                async with db.execute(
                    """
                    SELECT * FROM registration_tokens WHERE token = ?
                """,
                    (token,),
                ) as cursor:
                    row = await cursor.fetchone()
                    if row:
                        token_info = dict(row)
                        token_info["is_active"] = bool(token_info["is_active"])
                        return token_info
                    return None
        except Exception as e:
            logger.error(f"获取注册令牌失败: {e}")
            return None

    async def validate_token(self, token: str) -> tuple[bool, str]:
        """验证注册令牌是否有效"""
        token_info = await self.get_token(token)

        if not token_info:
            return False, "注册令牌不存在"

        if not token_info["is_active"]:
            return False, "注册令牌已被禁用"

        if token_info["used_count"] >= token_info["max_uses"]:
            # 自动关闭达到上限的令牌
            await self.deactivate_token(token)
            return False, "注册令牌已达到最大使用次数"

        raw_expires_at = token_info["expires_at"]
        if raw_expires_at:
            try:
                expires_at = _parse_expiry_utc(raw_expires_at)
            except (TypeError, ValueError):
                logger.warning(f"注册令牌的 expires_at 非法: {raw_expires_at!r}，按已过期处理")
                return False, "注册令牌已过期"
            if expires_at is not None and datetime.now(UTC) > expires_at:
                return False, "注册令牌已过期"

        return True, "有效"

    async def use_token(self, token: str, user_id: str, username: str) -> tuple[bool, str]:
        """Consume a registration token in one serialized transaction."""
        now = datetime.now(UTC)
        try:
            async with self.db_manager.get_connection() as db:
                await db.execute("BEGIN IMMEDIATE")
                async with db.execute(
                    """
                    SELECT max_uses, used_count, expires_at, is_active
                    FROM registration_tokens WHERE token = ?
                    """,
                    (token,),
                ) as cursor:
                    row = await cursor.fetchone()
                if not row:
                    await db.rollback()
                    return False, "注册令牌不存在"

                max_uses, used_count, expires_at, is_active = row
                if not is_active or used_count >= max_uses:
                    await db.rollback()
                    return False, "注册令牌已达到最大使用次数或已禁用"
                if expires_at:
                    try:
                        expiry = _parse_expiry_utc(expires_at)
                    except (TypeError, ValueError):
                        logger.warning(f"注册令牌的 expires_at 非法: {expires_at!r}，按已过期处理")
                        await db.rollback()
                        return False, "注册令牌已过期"
                    if expiry is not None and now > expiry:
                        await db.rollback()
                        return False, "注册令牌已过期"

                cursor = await db.execute(
                    """
                    UPDATE registration_tokens
                    SET used_count = used_count + 1,
                        is_active = CASE WHEN used_count + 1 >= max_uses THEN 0 ELSE is_active END
                    WHERE token = ? AND is_active = 1 AND used_count < max_uses
                    """,
                    (token,),
                )
                if cursor.rowcount != 1:
                    await db.rollback()
                    return False, "注册令牌已达到最大使用次数"

                await db.execute(
                    """
                    INSERT INTO registration_token_history (
                        user_id, token, username, user_uuid, registered_at
                    ) VALUES (?, ?, ?, ?, ?)
                    """,
                    (user_id, token, username, user_id, now.isoformat()),
                )
                await db.commit()
                # 注册令牌等同凭据：日志只留可关联的前缀，不写完整值。
                logger.info(
                    "注册令牌使用成功: user=%s, token_prefix=%s...",
                    username,
                    token[:6],
                )
                return True, "使用成功"
        except Exception as e:
            # 同上：异常文本只进日志，不回吐终端用户（P1）。
            logger.error(f"使用注册令牌失败: {e}")
            return False, "使用失败，请稍后重试"

    async def deactivate_token(self, token: str) -> bool:
        """禁用注册令牌"""
        try:
            async with self.db_manager.get_connection() as db:
                cursor = await db.execute(
                    """
                    UPDATE registration_tokens SET is_active = 0 WHERE token = ?
                """,
                    (token,),
                )
                await db.commit()
                if cursor.rowcount != 1:
                    logger.warning("禁用注册令牌失败，令牌不存在")
                    return False
                logger.info("注册令牌已禁用")
                return True
        except Exception as e:
            logger.error(f"禁用注册令牌失败: {e}")
            return False

    async def activate_token(self, token: str) -> bool:
        """激活注册令牌"""
        try:
            async with self.db_manager.get_connection() as db:
                cursor = await db.execute(
                    """
                    UPDATE registration_tokens SET is_active = 1 WHERE token = ?
                """,
                    (token,),
                )
                await db.commit()
                if cursor.rowcount != 1:
                    logger.warning("激活注册令牌失败，令牌不存在")
                    return False
                logger.info("注册令牌已激活")
                return True
        except Exception as e:
            logger.error(f"激活注册令牌失败: {e}")
            return False

    @staticmethod
    def _token_status_condition(status: str | None) -> tuple[str | None, list[Any]]:
        """把管理端的状态筛选映射为 SQL 条件（含参数）。"""
        if status == "unused":
            return "used_count = 0", []
        if status == "used":
            return "used_count > 0 AND used_count < max_uses", []
        if status == "exhausted":
            return "used_count >= max_uses", []
        if status == "expired":
            normalized = "datetime(replace(expires_at, ' ', 'T'))"
            return (
                "(expires_at IS NOT NULL AND TRIM(expires_at) != '' "
                f"AND ({normalized} IS NULL OR {normalized} < datetime('now')))"
            ), []
        return None, []

    async def get_all_tokens(
        self,
        created_by: str | None = None,
        limit: int = 100,
        offset: int = 0,
        search: str | None = None,
        status: str | None = None,
    ) -> list[dict[str, Any]]:
        """获取所有注册令牌列表，支持搜索与状态筛选"""
        try:
            async with self.db_manager.get_connection() as db:
                db.row_factory = aiosqlite.Row

                # 构建查询条件
                conditions = []
                params = []

                if created_by:
                    conditions.append("created_by = ?")
                    params.append(created_by)

                if search:
                    # 搜索令牌和描述字段
                    search_pattern = f"%{search}%"
                    conditions.append("(token LIKE ? OR description LIKE ?)")
                    params.extend([search_pattern, search_pattern])

                status_condition, status_params = self._token_status_condition(status)
                if status_condition:
                    conditions.append(status_condition)
                    params.extend(status_params)

                where_clause = ""
                if conditions:
                    where_clause = "WHERE " + " AND ".join(conditions)

                query = f"""
                    SELECT * FROM registration_tokens
                    {where_clause}
                    ORDER BY created_at DESC
                    LIMIT ? OFFSET ?
                """
                params.extend([limit, offset])

                async with db.execute(query, params) as cursor:
                    rows = await cursor.fetchall()
                    tokens = []
                    for row in rows:
                        token_info = dict(row)
                        token_info["is_active"] = bool(token_info["is_active"])
                        token_info["remaining_uses"] = token_info["max_uses"] - token_info["used_count"]
                        tokens.append(token_info)
                    return tokens
        except Exception as e:
            logger.error(f"获取注册令牌列表失败: {e}")
            return []

    async def count_tokens(self, search: str | None = None, status: str | None = None) -> int:
        """统计注册令牌总数，支持搜索与状态过滤"""
        try:
            async with self.db_manager.get_connection() as db:
                conditions = []
                params: list[Any] = []
                if search:
                    search_pattern = f"%{search}%"
                    conditions.append("(token LIKE ? OR description LIKE ?)")
                    params.extend([search_pattern, search_pattern])

                status_condition, status_params = self._token_status_condition(status)
                if status_condition:
                    conditions.append(status_condition)
                    params.extend(status_params)

                where_clause = ""
                if conditions:
                    where_clause = "WHERE " + " AND ".join(conditions)

                query = f"SELECT COUNT(*) FROM registration_tokens {where_clause}"
                async with db.execute(query, params) as cursor:
                    row = await cursor.fetchone()
                    return row[0] if row else 0
        except Exception as e:
            logger.error(f"统计注册令牌数失败: {e}")
            return 0

    async def delete_token(self, token: str) -> bool:
        """删除注册令牌。

        ``registration_token_history.token`` 有外键指向 ``registration_tokens``
        且没有级联动作，而历史记录是要长期保留的审计数据：直接 DELETE 会让
        「删除已使用过的令牌」必然触发 IntegrityError，接口统一变成 500。
        这里在独立连接上临时关闭外键（此时连接尚未开启事务，PRAGMA 才生效），
        删除令牌后历史行作为归档保留，随后恢复开关。
        """
        try:
            async with self.db_manager.get_connection() as db:
                await db.execute("PRAGMA foreign_keys = OFF")
                try:
                    cursor = await db.execute(
                        """
                        DELETE FROM registration_tokens WHERE token = ?
                    """,
                        (token,),
                    )
                    await db.commit()
                finally:
                    await db.execute("PRAGMA foreign_keys = ON")
                if cursor.rowcount != 1:
                    logger.warning("删除注册令牌失败，令牌不存在")
                    return False
                logger.info("注册令牌已删除（使用历史保留）")
                return True
        except Exception as e:
            logger.error(f"删除注册令牌失败: {e}")
            return False

    async def get_token_history(self) -> list:
        """获取所有令牌使用历史记录"""
        try:
            async with self.db_manager.get_connection() as db:
                db.row_factory = aiosqlite.Row
                async with db.execute("""
                    SELECT * FROM registration_token_history
                    ORDER BY registered_at DESC
                """) as cursor:
                    rows = await cursor.fetchall()
                    return [dict(row) for row in rows]
        except Exception as e:
            logger.error(f"获取令牌使用历史失败: {e}")
            return []
