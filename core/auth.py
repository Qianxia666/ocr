import logging
import os
import secrets
from typing import Any

from fastapi import HTTPException, Request, Response

# Cookie 生命周期与服务端 session_expires_at 统一由 models.user.SESSION_TTL_DAYS 决定
from models.user import SESSION_TTL_DAYS

logger = logging.getLogger(__name__)


def _secure_session_cookie() -> bool:
    # fail-secure：缺省即 true。仅当显式设置 SESSION_COOKIE_SECURE=false/0/no/off
    # 时才降级（本地纯 HTTP 开发），生产漏配环境变量不会再退化成非 Secure Cookie。
    return os.getenv("SESSION_COOKIE_SECURE", "true").strip().lower() in {"1", "true", "yes", "on"}


class AuthManager:
    """认证管理器,处理用户Session和权限验证"""

    def __init__(self, user_model, db_manager):
        self.user_model = user_model
        self.db_manager = db_manager
        self.session_cookie_name = "ocr_session"

    def generate_session_token(self) -> str:
        """生成安全的Session Token"""
        return secrets.token_urlsafe(32)

    async def login(self, username: str, password: str, response: Response) -> dict[str, Any] | None:
        """
        用户登录
        - 验证用户名和密码
        - 设置Session Cookie
        - 返回用户信息
        """
        user = await self.user_model.authenticate(username, password)
        if not user:
            return None

        # 生成新的session token
        new_session_token = self.generate_session_token()
        await self.user_model.update_session_token(user['id'], new_session_token)

        # 设置Cookie
        response.set_cookie(
            key=self.session_cookie_name,
            value=new_session_token,
            path='/',
            max_age=SESSION_TTL_DAYS * 24 * 60 * 60,  # 与 session_expires_at 一致
            httponly=True,
            samesite='lax',
            secure=_secure_session_cookie(),
        )

        logger.info(f"用户 {username} 登录成功")
        return user

    async def register(self, username: str, password: str) -> tuple[bool, str, str | None]:
        """
        用户注册
        - 检查用户名是否已存在
        - 首个注册用户自动成为管理员
        - 返回: (成功, 消息, 用户ID)
        """
        # 检查用户名是否已存在
        existing_user = await self.user_model.get_user_by_username(username)
        if existing_user:
            return False, "用户名已存在", None

        # The database transaction decides the first administrator atomically.
        user_id = await self.user_model.create_user(
            username=username,
            password=password,
            auto_first_admin=True,
        )

        if not user_id:
            return False, "用户创建失败", None

        created_user = await self.user_model.get_user(user_id)
        is_first_user = bool(created_user and created_user.get("is_admin"))

        if is_first_user:
            logger.info(f"首个用户 {username} 注册成功,已设置为管理员")
            return True, "注册成功！您是第一个用户，已自动获得管理员权限", user_id
        logger.info(f"新用户 {username} 注册成功")
        return True, "注册成功", user_id

    async def logout(self, response: Response, request: Request | None = None):
        """用户登出"""
        # 如果提供了 request，先清除数据库中的 session
        if request:
            session_token = request.cookies.get(self.session_cookie_name)
            if session_token:
                # 清除数据库中的 session token
                try:
                    user = await self.user_model.get_user_by_session(session_token)
                    if user:
                        await self.user_model.update_session_token(user['id'], None)
                except Exception as e:
                    logger.error(f"清除数据库 session 失败: {e}")

        # 删除 cookie - 必须匹配设置时的参数
        response.delete_cookie(
            key=self.session_cookie_name,
            path='/',
            samesite='lax'
        )
        logger.info("用户已登出")

    async def get_current_user(self, request: Request) -> dict[str, Any] | None:
        """获取当前登录用户"""
        session_token = request.cookies.get(self.session_cookie_name)
        if not session_token:
            return None

        user = await self.user_model.get_user_by_session(session_token)
        if user and user.get("is_disabled"):
            return None
        return user

    async def require_user(self, request: Request) -> dict[str, Any]:
        """要求用户已登录,否则抛出异常"""
        user = await self.get_current_user(request)
        if not user:
            raise HTTPException(status_code=401, detail="未登录")
        return user

    async def require_admin(self, request: Request) -> dict[str, Any]:
        """要求管理员权限,否则抛出异常"""
        user = await self.require_user(request)
        if not user.get('is_admin'):
            raise HTTPException(status_code=403, detail="需要管理员权限")
        return user

    async def reserve_quota(self, user_id: str, pages: int) -> tuple[bool, str]:
        """原子预占配额（新代码唯一入口）。

        检查与扣减由 ``UserModel.consume_pages`` 的单条条件 UPDATE 完成，
        不存在「先查再扣」的时间窗，并发下不会超额。

        返回 ``(是否预占成功, 提示文案)``。提示文案仅用于拼接用户可见错误，
        **不参与任何判断**：失败时再读一次配额只是为了告诉用户"还差多少"，
        即使读到的值已被其他并发请求改变，也不会影响 True/False 结论。
        """
        if not isinstance(pages, int) or isinstance(pages, bool) or pages <= 0:
            return False, "请求页数无效"

        if await self.user_model.consume_pages(user_id, pages):
            logger.info(f"用户 {user_id} 预留配额 {pages} 页")
            return True, "配额充足"

        # 以下仅为文案，不参与判定
        quota = await self.user_model.get_quota(user_id)
        if not quota:
            return False, "无法获取用户配额信息"
        remaining = max(int(quota.get("remaining_pages", 0)), 0)
        return False, f"配额不足,需要{pages}页,剩余{remaining}页"

    async def check_quota(self, user_id: str, required_pages: int) -> tuple[bool, str]:
        """检查用户配额是否充足

        .. deprecated::
            只读检查，返回值随时会被并发请求作废。新代码请改用
            :meth:`reserve_quota`（单条 SQL 原子预占），不要再用
            「check_quota 通过后再 deduct_quota」的组合。
        """
        if not isinstance(required_pages, int) or isinstance(required_pages, bool) or required_pages <= 0:
            return False, "请求页数无效"
        quota = await self.user_model.get_quota(user_id)
        if not quota:
            return False, "无法获取用户配额信息"

        if quota['remaining_pages'] < required_pages:
            return False, f"配额不足,需要{required_pages}页,剩余{quota['remaining_pages']}页"

        return True, "配额充足"

    async def deduct_quota(self, user_id: str, pages: int) -> bool:
        """扣除用户配额

        .. deprecated::
            已被 :meth:`reserve_quota` 取代。单独调用它无法阻止「先查后扣」
            造成的并发超额；仍保留仅为不破坏既有调用方的导入与签名。
        """
        success = await self.user_model.deduct_pages(user_id, pages)
        if success:
            logger.info(f"用户 {user_id} 扣除配额 {pages} 页")
        else:
            logger.error(f"用户 {user_id} 配额扣除失败")
        return success


# 全局认证管理器实例(将在main.py中初始化)
auth_manager: AuthManager | None = None


def get_auth_manager() -> AuthManager:
    """获取全局认证管理器实例"""
    if auth_manager is None:
        raise RuntimeError("认证管理器未初始化")
    return auth_manager


async def init_auth_manager(user_model, db_manager):
    """初始化全局认证管理器"""
    global auth_manager
    auth_manager = AuthManager(user_model, db_manager)
    logger.info("认证管理器初始化完成")
    return auth_manager
