import asyncio
import ipaddress
import logging
import os

# 配置日志记录 - 尽量使用宿主终端的原生编码，避免导入模块时修改代码页。
import sys
from contextlib import asynccontextmanager, suppress
from datetime import UTC, datetime
from io import BytesIO
from typing import Any
from urllib.parse import urlsplit

import aiohttp
import fitz  # PyMuPDF
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException, Query, Request, Response
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from PIL import Image
from starlette.exceptions import HTTPException as StarletteHTTPException

from core.image_utils import build_image_data_url
from core.log_redaction import redact_for_log
from core.rate_limit import SlidingWindowLimiter, login_limiter
from core.routes.system_routes import register_system_routes
from core.routes.task_advanced_routes import register_task_advanced_routes
from core.routes.task_basic_routes import register_task_basic_routes
from core.routes.ui_websocket_routes import register_ui_websocket_routes
from core.runtime_settings import (
    ApiRuntimeConfig,
    RuntimeConfig,
    TurnstileRuntimeConfig,
    _mask_secret,
    _parse_bool,
)
from core.task_manager import init_task_manager, shutdown_task_manager

# S2-05：上游 base_url 白名单校验（SSRF 收敛）。实现见 core/url_security.py，
# 这里只负责在所有「出网请求前」调用它，不重复实现策略。
from core.url_security import UnsafeAPIBaseURLError, validate_api_base_url
from core.websocket_manager import (
    init_websocket_manager,
    shutdown_websocket_manager,
    websocket_manager,
)

if sys.platform == "win32":
    with suppress(AttributeError, OSError):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)
logger = logging.getLogger(__name__)

# 注册限速单例：注册接口没有登录态，也没有「用户名已存在」这一稳定维度（攻击者
# 每次都能换用户名），因此只能按客户端 IP 计数。5 次 / 10 分钟与登录限速同构，
# 超限回 429 + Retry-After。
register_limiter = SlidingWindowLimiter(max_attempts=5, window_seconds=600)


def _raise_internal_error(
    code: str,
    exc: BaseException,
    route: str | None = None,
    **context: Any,
) -> None:
    """S-12 统一出口：内部异常只进日志，响应体固定文案。

    与 core/routes/*_routes.py 的 ``_raise_internal_error`` 保持同一约定：
    - 异常原文 / 堆栈 / 文件路径 / 上游密钥只写服务端日志（``exc_info``）；
    - 返回给调用方的 body 恒为「服务器内部错误」，不含任何异常细节；
    - 机器可读的错误码走 ``X-Error-Code`` 响应头，便于前端提示与日志关联。
    """
    context_str = " ".join(f"{key}={value}" for key, value in context.items() if value is not None)
    logger.error(
        "api_route_failed route=%s code=%s %s error=%s",
        route or "-",
        code,
        context_str,
        exc,
        exc_info=True,
    )
    raise HTTPException(
        status_code=500,
        detail="服务器内部错误",
        headers={"X-Error-Code": code},
    )


# 加载 .env 文件（如果存在）
load_dotenv()

# 从环境变量中读取配置
API_BASE_URL = os.getenv("API_BASE_URL", "https://api.openai.com")
API_KEY = os.getenv("OPENAI_API_KEY", "")
MODEL = os.getenv("MODEL", "gpt-4o")
PASSWORD = os.getenv("PASSWORD", "")
TURNSTILE_SITE_KEY = os.getenv("TURNSTILE_SITE_KEY", "")
TURNSTILE_SECRET_KEY = os.getenv("TURNSTILE_SECRET_KEY", "")


# 并发限制和重试机制
def _env_int(name: str, default: int, minimum: int = 1) -> int:
    """Read a positive integer ENV value without breaking module import."""
    try:
        return max(int(os.getenv(name, str(default))), minimum)
    except (TypeError, ValueError):
        return default


def _env_float(name: str, default: float, minimum: float, maximum: float) -> float:
    try:
        return max(minimum, min(maximum, float(os.getenv(name, str(default)))))
    except (TypeError, ValueError):
        return default


def _require_int(value: Any, field_name: str, *, minimum: int, maximum: int | None = None) -> int:
    if not isinstance(value, int) or isinstance(value, bool):
        raise HTTPException(status_code=400, detail=f"{field_name}必须是整数")
    if value < minimum or (maximum is not None and value > maximum):
        if maximum is None:
            detail = f"{field_name}必须大于或等于{minimum}"
        else:
            detail = f"{field_name}必须在{minimum}-{maximum}之间"
        raise HTTPException(status_code=400, detail=detail)
    return value


def _require_string(value: Any, field_name: str) -> str:
    if not isinstance(value, str):
        raise HTTPException(status_code=400, detail=f"{field_name}必须是字符串")
    return value


CONCURRENCY = _env_int("CONCURRENCY", 5)
MAX_RETRIES = _env_int("MAX_RETRIES", 5)
RETRY_DELAY = 0.5  # 重试延迟时间（秒）

# 图片和PDF独立并发配置
IMAGE_CONCURRENCY = _env_int("IMAGE_CONCURRENCY", 2)
PDF_CONCURRENCY = _env_int("PDF_CONCURRENCY", 2)

# PDF处理优化配置
PDF_DPI = _env_int("PDF_DPI", 200)
BATCH_SIZE = _env_int("BATCH_SIZE", 8)

# 文件大小限制配置
MAX_IMAGE_SIZE_MB = _env_int("MAX_IMAGE_SIZE_MB", 50)
MAX_PDF_SIZE_MB = _env_int("MAX_PDF_SIZE_MB", 200)
MAX_PDF_PAGES = _env_int("MAX_PDF_PAGES", 500)

# 图片压缩配置
IMAGE_COMPRESSION_RATIO = _env_float("IMAGE_COMPRESSION_RATIO", 0.2, 0.1, 1.0)

# 运行时配置管理器
runtime_config = RuntimeConfig()

api_runtime_config = ApiRuntimeConfig(API_BASE_URL, API_KEY, MODEL)
turnstile_config = TurnstileRuntimeConfig(TURNSTILE_SITE_KEY, TURNSTILE_SECRET_KEY, os.getenv("TURNSTILE_ENABLED"))


def get_current_api_settings() -> dict[str, str]:
    """获取当前生效的API配置（包含敏感信息）"""
    return api_runtime_config.get_effective_config(include_sensitive=True)


def apply_api_runtime_config():
    """将最新的API运行时配置应用到任务管理器和页面处理器"""
    effective = get_current_api_settings()

    try:
        if task_manager:
            task_manager.api_config.update(
                {
                    "api_base_url": effective.get("api_base_url"),
                    "api_key": effective.get("api_key"),
                    "model": effective.get("model"),
                }
            )
    except Exception as e:
        logger.warning(f"更新任务管理器API配置失败: {e}")

    try:
        from core.page_processor import page_processor

        if page_processor:
            page_processor.api_config.update(
                {
                    "api_base_url": effective.get("api_base_url"),
                    "api_key": effective.get("api_key"),
                    "model": effective.get("model"),
                }
            )
    except Exception as e:
        logger.warning(f"更新页面处理器API配置失败: {e}")


async def apply_runtime_settings():
    """将运行时设置同步到当前内存对象。"""
    effective = runtime_config.get_all()

    try:
        if task_manager:
            if hasattr(task_manager, "refresh_runtime_config"):
                await task_manager.refresh_runtime_config()
            else:
                task_manager.api_config.update(
                    {
                        "concurrency": effective.get("concurrency"),
                        "image_concurrency": effective.get("image_concurrency"),
                        "pdf_concurrency": effective.get("pdf_concurrency"),
                        "batch_size": effective.get("batch_size"),
                        "pdf_dpi": effective.get("pdf_dpi"),
                        "max_retries": effective.get("max_retries"),
                    }
                )
    except Exception as e:
        logger.warning(f"更新任务管理器运行时配置失败: {e}")

    try:
        from core.page_processor import page_processor

        if page_processor:
            page_processor.api_config.update(
                {
                    "concurrency": effective.get("concurrency"),
                    "batch_size": effective.get("batch_size"),
                    "pdf_dpi": effective.get("pdf_dpi"),
                }
            )
    except Exception as e:
        logger.warning(f"更新页面处理器运行时配置失败: {e}")


async def get_turnstile_enabled_status() -> tuple[bool, str]:
    """获取 Turnstile 验证开关状态"""
    return turnstile_config.get_enabled_with_source()


# Cloudflare Turnstile 验证函数
async def verify_turnstile_token(token: str, remote_ip: str | None = None) -> tuple[bool, str]:
    """
    验证 Cloudflare Turnstile token
    返回: (是否成功, 消息)
    """
    # 检查是否启用 Turnstile 验证
    enabled, source = await get_turnstile_enabled_status()

    if not enabled:
        logger.info(f"Turnstile 验证已禁用 (配置来源: {source})")
        return True, "验证已跳过"

    # 检查必要的密钥配置
    secret_key = turnstile_config.get_config("secret_key")
    if not secret_key:
        logger.warning("Turnstile Secret Key 未配置,无法验证")
        return False, "人机验证配置错误,请联系管理员"

    if not token:
        return False, "缺少验证令牌"

    url = "https://challenges.cloudflare.com/turnstile/v0/siteverify"
    data = {"secret": secret_key, "response": token}
    if remote_ip:
        data["remoteip"] = remote_ip

    try:
        async with (
            aiohttp.ClientSession() as session,
            session.post(url, json=data) as response,
        ):
            result = await response.json()

            if result.get("success"):
                return True, "验证成功"
            error_codes = result.get("error-codes", [])
            logger.warning(f"Turnstile 验证失败: {error_codes}")
            return False, "人机验证失败，请刷新页面重试"
    except Exception as e:
        logger.error(f"Turnstile 验证请求失败: {e}")
        return False, "验证服务暂时不可用，请稍后重试"


# 定义生命周期管理器
def _log_processor_init_config(runtime_config: Any, static_api_config: dict[str, Any]) -> None:
    """记录页面处理器初始化配置。

    这里必须走 ``redact_for_log``：``static_api_config`` 含明文 api_key，
    直接 f-string 插值会把密钥永久写进日志。同时保留非敏感键，
    让排障时仍能看到生效的 base_url / model / 并发数。
    """
    runtime_snapshot = runtime_config.get_all() if hasattr(runtime_config, "get_all") else runtime_config
    logger.warning(
        "传递给页面处理器: runtime_config=%s, static_api_config=%s",
        redact_for_log(runtime_snapshot) if isinstance(runtime_snapshot, dict) else runtime_snapshot,
        redact_for_log(static_api_config),
    )


@asynccontextmanager
async def lifespan(app: FastAPI):
    """应用生命周期管理"""
    # 启动时执行
    try:
        # 初始化数据库
        from models.database import db_manager, init_database

        await init_database()
        logger.info("数据库初始化完成")

        # 初始化用户模型和认证管理器
        from core.auth import init_auth_manager
        from models.user import RedemptionCodeModel, RegistrationTokenModel, UserModel

        global user_model, redemption_code_model, registration_token_model, auth_manager_instance
        user_model = UserModel(db_manager)
        redemption_code_model = RedemptionCodeModel(db_manager)
        registration_token_model = RegistrationTokenModel(db_manager)
        auth_manager_instance = await init_auth_manager(user_model, db_manager)
        logger.info("用户系统初始化完成")

        # 初始化WebSocket管理器
        await init_websocket_manager()
        logger.info("WebSocket管理器初始化完成")

        # 准备API配置

        effective_api_config = api_runtime_config.get_effective_config(include_sensitive=True)

        api_config = {
            "api_base_url": effective_api_config.get("api_base_url", API_BASE_URL),
            "api_key": effective_api_config.get("api_key", API_KEY),
            "model": effective_api_config.get("model", MODEL),
            "concurrency": runtime_config.concurrency,
            "image_concurrency": runtime_config.image_concurrency,
            "pdf_concurrency": runtime_config.pdf_concurrency,
            "batch_size": runtime_config.batch_size,
            "max_retries": runtime_config.max_retries,
            "retry_delay": RETRY_DELAY,
            "pdf_dpi": runtime_config.pdf_dpi,
            "api_timeout": runtime_config.api_timeout,
        }

        # 初始化页面处理器
        from core.page_processor import (
            init_page_processor,
            is_page_processor_ready,
            shutdown_page_processor,
        )

        logger.info("开始初始化页面处理器")

        # 准备静态API配置(不会变化的配置)
        static_api_config = {
            "api_base_url": effective_api_config.get("api_base_url", API_BASE_URL),
            "api_key": effective_api_config.get("api_key", API_KEY),
            "model": effective_api_config.get("model", MODEL),
            "concurrency": runtime_config.concurrency,
            "batch_size": runtime_config.batch_size,
            "pdf_dpi": runtime_config.pdf_dpi,
            "retry_delay": RETRY_DELAY,
            "health_check_interval": 300,
        }

        # 先检查是否已经初始化，避免重复初始化
        if is_page_processor_ready():
            logger.info("页面处理器已经初始化且就绪，跳过初始化")
        else:
            # 安全地检查现有实例
            try:
                from core.page_processor import page_processor

                if page_processor is not None:
                    logger.info("发现旧的页面处理器实例，进行清理...")
                    await shutdown_page_processor()
                    await asyncio.sleep(0.5)  # 等待清理完成
            except Exception as e:
                logger.error(f"检查现有页面处理器实例时出错: {e}")

            # 进行初始化,传递runtime_config引用
            _log_processor_init_config(runtime_config, static_api_config)
            await init_page_processor(runtime_config, static_api_config)

            # 验证页面处理器状态
            if is_page_processor_ready():
                logger.info("页面处理器初始化完成且就绪")
            else:
                logger.error("页面处理器初始化完成但未就绪")

        # 初始化任务管理器

        # 检查系统内存状况
        try:
            import psutil

            memory = psutil.virtual_memory()
            if memory.percent > 95:
                logger.error(f"系统内存使用率过高: {memory.percent}%")
                import gc

                gc.collect()
        except ImportError:
            logger.info("无法检查内存状况 (psutil未安装)")

        # 强制初始化任务管理器
        logger.info("开始强制初始化任务管理器...")
        init_success = False

        for attempt in range(3):  # 最多尝试3次
            try:
                logger.info(f"任务管理器初始化尝试 {attempt + 1}/3")

                # 在每次尝试前清理内存
                import gc

                gc.collect()

                # 强制重新初始化任务管理器,传递runtime_config引用
                await init_task_manager(runtime_config, api_config, websocket_manager)

                # 直接从模块获取最新的任务管理器实例
                from core.task_manager import (
                    task_manager as global_task_manager_instance,
                )

                # 更新本地全局变量
                global task_manager
                task_manager = global_task_manager_instance

                # 验证任务管理器状态
                if task_manager and hasattr(task_manager, "_initialized") and task_manager._initialized:
                    logger.info("任务管理器初始化成功（双队列模式）")
                    init_success = True

                    # 验证核心组件
                    if not (task_manager.image_worker_pool and task_manager.image_worker_pool._running):
                        logger.error("图片工作者池未正确启动")
                    if not (task_manager.pdf_worker_pool and task_manager.pdf_worker_pool._running):
                        logger.error("PDF工作者池未正确启动")

                    if not task_manager.image_task_queue:
                        logger.error("图片任务队列未正确初始化")
                    if not task_manager.pdf_task_queue:
                        logger.error("PDF任务队列未正确初始化")

                    break
                else:
                    logger.error("任务管理器初始化状态验证失败")

            except Exception as e:
                # logger.exception 会把栈写进日志文件，避免 traceback.print_exc() 只打到 stderr
                logger.error(f"任务管理器初始化失败 (尝试 {attempt + 1}/3): {e}")
                logger.exception("任务管理器初始化异常栈")

                # 如果不是最后一次尝试，等待一段时间再重试
                if attempt < 2:
                    logger.info("等待2秒后重试...")
                    await asyncio.sleep(2)

        # 如果所有尝试都失败，记录严重错误
        if not init_success:
            logger.critical("任务管理器初始化失败，API将返回503错误")
            task_manager = None

        # 初始化IP跟踪模型并启动定时检测任务
        from models.database import ip_tracking_model

        global ip_tracking_model_instance, ip_abuse_detection_task, task_cache_cleanup_task
        ip_tracking_model_instance = ip_tracking_model

        # 补齐缺失的IP滥用检测配置（保留管理后台已持久化的设置）
        await ip_tracking_model_instance.reset_to_env_defaults()
        logger.info("IP滥用检测配置缺失项已按ENV补齐")

        # 创建IP滥用检测定时任务（每5分钟执行一次）
        async def ip_abuse_detection_loop():
            """IP滥用检测定时任务"""
            while True:
                try:
                    await asyncio.sleep(300)  # 5分钟
                    logger.info("开始执行IP滥用检测...")

                    # 使用超时保护，避免检测任务卡死
                    try:
                        result = await asyncio.wait_for(
                            ip_tracking_model_instance.check_and_suspend_abuse(user_model),
                            timeout=60.0,  # 60秒超时
                        )
                        if result["status"] == "success" and result["suspended_count"] > 0:
                            logger.warning(f"IP滥用检测: 封停了 {result['suspended_count']} 个账户")
                        elif result["status"] == "success":
                            logger.debug("IP滥用检测: 未发现滥用行为")
                    except TimeoutError:
                        logger.error("IP滥用检测超时（60秒），已跳过本次检测")

                except asyncio.CancelledError:
                    logger.info("IP滥用检测任务已取消")
                    break
                except Exception as e:
                    logger.error(f"IP滥用检测任务执行失败: {e}")
                    logger.exception("IP滥用检测任务异常栈")

        ip_abuse_detection_task = asyncio.create_task(ip_abuse_detection_loop())
        logger.info("IP滥用检测定时任务已启动（每5分钟执行一次）")

        # 任务队列会把 completed/failed/cancelled 的 TaskItem 留在内存里做统计
        # 与去重，长期运行会随任务数无界增长；这里每小时清理超过保留期的条目。
        async def task_cache_cleanup_loop():
            while True:
                try:
                    await asyncio.sleep(3600)
                    manager = task_manager
                    if not manager:
                        continue
                    cleared = 0
                    for queue in (manager.image_task_queue, manager.pdf_task_queue):
                        if queue is not None:
                            cleared += await queue.clear_completed_tasks()
                    if cleared:
                        logger.info(f"任务队列缓存清理完成: {cleared} 条")
                except asyncio.CancelledError:
                    logger.info("任务缓存清理任务已取消")
                    break
                except Exception as e:
                    logger.error(f"任务缓存清理任务执行失败: {e}")

        task_cache_cleanup_task = asyncio.create_task(task_cache_cleanup_loop())
        logger.info("任务队列缓存清理定时任务已启动（每小时执行一次）")

        logger.info("应用启动完成")

    except Exception as e:
        logger.error(f"应用启动失败: {e}")
        raise

    yield  # 应用运行期间

    # 关闭时执行
    try:
        # 取消IP滥用检测任务（模块级已初始化为 None，不再依赖 globals() 探测）
        if ip_abuse_detection_task:
            ip_abuse_detection_task.cancel()
            with suppress(asyncio.CancelledError):
                await ip_abuse_detection_task
            logger.info("IP滥用检测任务已停止")

        if task_cache_cleanup_task:
            task_cache_cleanup_task.cancel()
            with suppress(asyncio.CancelledError):
                await task_cache_cleanup_task
            logger.info("任务缓存清理任务已停止")

        # 关闭任务管理器
        await shutdown_task_manager()

        # 关闭WebSocket管理器
        await shutdown_websocket_manager()

        logger.info("应用关闭完成")

    except Exception as e:
        logger.error(f"应用关闭失败: {e}")


# 初始化 FastAPI 应用
app = FastAPI(lifespan=lifespan)


@app.exception_handler(StarletteHTTPException)
async def http_exception_handler(request: Request, exc: StarletteHTTPException):
    """Avoid returning database/network exception details to API clients."""
    detail = "internal server error" if exc.status_code >= 500 else exc.detail
    return JSONResponse(status_code=exc.status_code, content={"detail": detail}, headers=exc.headers)


# 任务管理器将在初始化后设置为全局变量
task_manager = None

# 用户系统全局变量
user_model = None
redemption_code_model = None
auth_manager_instance = None
ip_tracking_model_instance = None
ip_abuse_detection_task = None
task_cache_cleanup_task = None

# Resolve resource paths relative to this file so the app can be launched
# from any working directory (for example: uvicorn package.main:app).
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
app.mount("/static", StaticFiles(directory=os.path.join(BASE_DIR, "static")), name="static")

# 环境变量配置
FAVICON_URL = os.getenv("FAVICON_URL", "/static/favicon.ico")
TITLE = os.getenv("TITLE", "智能图文识别服务")
BACK_URL = os.getenv("BACK_URL", "")

# 配置 Jinja2 模板目录
templates = Jinja2Templates(directory=os.path.join(BASE_DIR, "templates"))

# Cross-origin support. Wildcard origins cannot be combined with credentialed
# cookies; use explicit origins whenever the UI is hosted elsewhere.
_cors_origins = [origin.strip() for origin in os.getenv("CORS_ORIGINS", "").split(",") if origin.strip()]
if not _cors_origins:
    _cors_origins = ["*"]
_cors_allow_credentials = "*" not in _cors_origins
app.add_middleware(
    CORSMiddleware,
    allow_origins=_cors_origins,
    allow_credentials=_cors_allow_credentials,
    allow_methods=["*"],
    allow_headers=["*"],
)


# ---------------------------------------------------------------------------
# S-15: CSRF 纵深防御 —— Origin / Referer 同源校验
# ---------------------------------------------------------------------------
# 会话 Cookie 已设置 SameSite=Lax，能挡住绝大多数跨站表单提交，但那只是浏览器
# 的默认策略，不是服务端协议保证。这里补一层服务端校验：状态变更请求必须来自本站。
#
# 豁免清单（缺一条都会误伤合法调用）：
#   1. 显式开关 `OCR_ALLOW_ORIGIN_CHECK_DISABLED=true`（历史名
#      `DISABLE_ORIGIN_CHECK=1` 仍兼容），仅用于隔离测试环境。**不做任何隐式判断**
#      —— S2-14 之前只要 `DATABASE_PATH` 含 `ocr-tests-` 就自动豁免，等于「改一个
#      路径就能静默关掉这层防护」，且日志里看不出差别，现已取消；
#   2. `Origin` 与 `Referer` **同时缺失** —— 说明请求不是浏览器发起的（curl、
#      CI、服务间调用、健康检查、Web 端老客户端）。传统 CSRF 的攻击前提是
#      「浏览器自动附带 Cookie」，没有浏览器上下文就没有这条攻击面，因此放行；
#   3. `CORS_ORIGINS` 中显式列举的来源（含 "*" 时不算），用于有意为之的
#      前后端分离部署，避免把已授权的跨域调用误判成攻击。
#
# 安全约定：来源原文（Origin/Referer/Host）只写入日志与 JSON 响应体，
# 绝不拼接进 HTML 回显，避免把校验点变成反射型 XSS 的新出口。
_SAFE_METHODS = frozenset({"GET", "HEAD", "OPTIONS", "TRACE"})
_DEFAULT_PORTS = {"http": 80, "https": 443}
_TRUSTED_ORIGINS = frozenset(origin.rstrip("/") for origin in _cors_origins if origin and origin != "*")


# S2-14：豁免只认显式环境开关，不再从 DATABASE_PATH 等间接信号推断。
_ORIGIN_CHECK_DISABLED_ENVS = ("OCR_ALLOW_ORIGIN_CHECK_DISABLED", "DISABLE_ORIGIN_CHECK")
_ORIGIN_CHECK_DISABLED_WARNED: set = set()


def _origin_check_disabled() -> bool:
    """CSRF 同源校验豁免：**只认显式环境开关**，不做任何隐式推断。

    S2-14：旧实现里 `DATABASE_PATH` 含 `ocr-tests-` 就自动关闭校验，属于「隐式豁免」
    —— 任何能让进程读到这种路径的部署（照抄测试配置、CI 变量泄漏、别人写的
    docker-compose）都会静默关掉第二层 CSRF 防护。现在必须显式设置
    `OCR_ALLOW_ORIGIN_CHECK_DISABLED=true`（或历史名 `DISABLE_ORIGIN_CHECK=1`）
    才生效，且每个开关变量在进程内首次命中时打一条 WARNING，便于生产环境审计。
    """
    for name in _ORIGIN_CHECK_DISABLED_ENVS:
        flag = (os.getenv(name) or "").strip().lower()
        if flag in {"1", "true", "yes", "on"}:
            if name not in _ORIGIN_CHECK_DISABLED_WARNED:
                _ORIGIN_CHECK_DISABLED_WARNED.add(name)
                logger.warning(
                    "S2-14 CSRF 同源校验被显式关闭（%s=%s）；该开关只允许用于隔离测试环境，生产部署请勿设置",
                    name,
                    flag,
                )
            return True
    return False


def _split_host_port(authority: str) -> tuple:
    """把 `host[:port]` 拆成 (host, port)，端口非法时视为未提供端口。"""
    authority = authority.strip()
    if authority.startswith("["):  # IPv6 字面量，如 [::1]:8000
        end = authority.find("]")
        if end == -1:
            return authority.lower(), None
        rest = authority[end + 1 :]
        port = int(rest[1:]) if rest.startswith(":") and rest[1:].isdigit() else None
        return authority[: end + 1].lower(), port
    if authority.count(":") == 1:
        host, _, port_text = authority.partition(":")
        return host.lower(), int(port_text) if port_text.isdigit() else None
    return authority.lower(), None


def _origin_authority(value: str | None) -> tuple | None:
    """把 URL 或 Host 头归一化为 (host, port)，默认端口折叠成 None。

    返回 None 表示无法解析（畸形来源一律按「不匹配」处理）。
    """
    raw = (value or "").strip()
    if not raw:
        return None
    try:
        if "://" in raw:
            parts = urlsplit(raw)
            scheme = (parts.scheme or "").lower()
            host = (parts.hostname or "").lower()
            port = parts.port
        else:
            scheme = ""
            host, port = _split_host_port(raw)
    except ValueError:
        return None
    if not host:
        return None
    if port is not None and port == _DEFAULT_PORTS.get(scheme):
        port = None
    return (host, port)


@app.middleware("http")
async def enforce_same_origin(request: Request, call_next):
    """S-15: 非安全方法校验 Origin（缺失回退 Referer）与本站是否同源。

    仅处理 http scope，WebSocket 升级请求走独立通道，不受影响。
    """
    if request.method.upper() in _SAFE_METHODS or _origin_check_disabled():
        return await call_next(request)

    origin = request.headers.get("origin")
    referer = request.headers.get("referer")
    source = origin or referer

    if not source:
        # Origin / Referer 都缺失：非浏览器客户端（curl / 服务间调用 / 探活），
        # 不存在「浏览器自动携带 Cookie」这一 CSRF 前提，放行。
        return await call_next(request)

    source_authority = _origin_authority(source)
    request_authority = _origin_authority(request.url.netloc)

    same_origin = (
        source_authority is not None and request_authority is not None and source_authority == request_authority
    )
    if not same_origin and source.rstrip("/") in _TRUSTED_ORIGINS:
        same_origin = True

    if same_origin:
        return await call_next(request)

    # 只记录必要字段，绝不记录 Cookie / Authorization 等凭据。
    logger.warning(
        "S-15 跨站请求被拒绝: method=%s path=%s origin=%r referer=%r host=%r",
        request.method,
        str(request.url.path)[:200].replace("\n", " ").replace("\r", " "),
        str(origin)[:200] if origin else None,
        str(referer)[:200] if referer else None,
        str(request.url.netloc)[:200],
    )
    return JSONResponse(status_code=403, content={"detail": "跨站请求被拒绝"})


@app.middleware("http")
async def add_security_headers(request: Request, call_next):
    """S-16: 为每个 HTTP 响应补齐基线安全响应头。

    - ``X-Content-Type-Options: nosniff``：阻止浏览器按内容嗅探改写 Content-Type，
      截断「上传文件被当 HTML 执行」这条 XSS 前置路径。
    - ``X-Frame-Options: DENY``：禁止被任意站点 iframe 嵌套（点击劫持）。
    - ``Referrer-Policy: no-referrer``：本仓库路由形如 ``/<PASSWORD>/api/...``，
      密码段会随 Referer 泄漏给任何外链目标，故直接不发 Referer。
    - ``Permissions-Policy``：默认关闭摄像头 / 麦克风 / 定位，前端不使用这些能力。
    - CSP 只下发 ``frame-ancestors`` / ``base-uri`` 两条：本仓库模板大量使用内联
      ``<script>``，写 ``script-src 'self'`` 会直接打断页面（严格 CSP 不可照搬）。

    一律用 ``setdefault``：路由自身或前置反向代理已显式设置的同名头不被覆盖。
    """
    response = await call_next(request)
    response.headers.setdefault("X-Content-Type-Options", "nosniff")
    response.headers.setdefault("X-Frame-Options", "DENY")
    response.headers.setdefault("Referrer-Policy", "no-referrer")
    response.headers.setdefault("Permissions-Policy", "camera=(), microphone=(), geolocation=()")
    response.headers.setdefault("Content-Security-Policy", "frame-ancestors 'none'; base-uri 'self'")
    return response


def _first_valid_ip(candidates: Any) -> str | None:
    """返回第一个合法的 IP 文本，跳过空值与畸形值。"""
    for candidate in candidates:
        text = str(candidate or "").strip()
        if not text:
            continue
        try:
            ipaddress.ip_address(text)
        except ValueError:
            continue
        return text
    return None


def get_client_ip(request: Request) -> str:
    """获取客户端真实IP地址。

    代理头只有显式开启 ``TRUST_PROXY_HEADERS`` 时才解析，且必须取**最右**一跳：
    反向代理（如 nginx 的 ``$proxy_add_x_forwarded_for``）会把真实地址追加在
    ``X-Forwarded-For`` 末尾，左侧全部是客户端可伪造的内容。取最左等于让攻击者
    每次请求换一个 IP，从而绕过登录限速与 IP 滥用检测。

    该实现只支持**单层可信代理**：若链路存在多级代理，最右一跳会变成最后一级
    代理的地址而非真实客户端地址；此时必须让最外层代理「覆盖写入」
    ``X-Forwarded-For``（而不是追加），否则限速与滥用检测会按代理地址聚合。
    """
    if _parse_bool(os.getenv("TRUST_PROXY_HEADERS")) is True:
        forwarded = request.headers.get("X-Forwarded-For") or ""
        candidate = _first_valid_ip(reversed(forwarded.split(",")))
        if candidate:
            return candidate

        candidate = _first_valid_ip([request.headers.get("X-Real-IP")])
        if candidate:
            return candidate

    # 否则从request.client获取
    if request.client:
        return request.client.host

    return "unknown"


async def process_image(session, image_data, semaphore, max_retries=None):
    """使用 OCR 识别图像并进行 Markdown 格式化"""
    if max_retries is None:
        max_retries = runtime_config.max_retries

    api_base_url = api_runtime_config.get_config("api_base_url") or API_BASE_URL
    api_key = api_runtime_config.get_config("api_key") or API_KEY
    api_model = api_runtime_config.get_config("model") or MODEL

    if not api_key:
        raise Exception("API密钥未配置")

    # S2-05：这条路径是进程内最老的 OCR 出网点（请求会带上 Bearer api_key），
    # api_base_url 来自环境变量 / 管理员运行时配置，出网前必须过白名单。
    # 非法目标直接拒绝并记 ERROR 日志，**不静默降级**（不回落默认域名，
    # 避免把带凭据的请求悄悄发到别的地址）。校验失败抛
    # UnsafeAPIBaseURLError（ValueError 子类），由 process_single_page_ocr
    # 的 except 分支转成页级失败文案，不回显该 URL。
    try:
        api_base_url = validate_api_base_url(str(api_base_url or "").strip())
    except UnsafeAPIBaseURLError as exc:
        logger.error("S2-05 拒绝出网：process_image 的 api_base_url 未通过安全校验: %s", exc)
        raise

    system_prompt = (
        "\n"
        "You are an expert OCR assistant. Your job is to extract all text from the provided image and convert it "
        "into a well-structured, easy-to-read Markdown document that mirrors the intended structure of the "
        "original. Follow these precise guidelines:\n"
        "\n"
        "- Use Markdown headings, paragraphs, lists, and tables to match the document’s hierarchy and flow.\n"
        "- For tables, use standard Markdown table syntax and merge cells if needed. If a table has a title, "
        "include it as plain text above the table.\n"
        "- Render mathematical formulas with LaTeX syntax: use $...$ for inline and $$...$$ for display equations.\n"
        "- For images, use the syntax ![descriptive alt text](link) with a clear, descriptive alt text.\n"
        "- Remove unnecessary line breaks so that the text flows naturally without awkward breaks.\n"
        "- Your final Markdown output must be direct text (do not wrap it in code blocks).\n"
        "\n"
        "Ensure your output is clear, accurate, and faithfully reflects the original image’s content and "
        "structure.\n"
        "    "
    )
    for attempt in range(max_retries):
        try:
            async with semaphore:
                image_data_url = build_image_data_url(image_data)
                response = await session.post(
                    f"{api_base_url}/v1/chat/completions",
                    headers={"Authorization": f"Bearer {api_key}"},
                    json={
                        "messages": [
                            {"role": "system", "content": system_prompt},
                            {
                                "role": "user",
                                "content": [
                                    {
                                        "type": "text",
                                        "text": (
                                            "Analyze the image and return the recognized content directly. "
                                            "Do not wrap the result in JSON and do not add any extra explanations."
                                        ),
                                    },
                                    {"type": "image_url", "image_url": {"url": image_data_url}},
                                ],
                            },
                        ],
                        "stream": False,
                        "model": api_model,
                        "temperature": 0.5,
                        "presence_penalty": 0,
                        "frequency_penalty": 0,
                        "top_p": 1,
                    },
                )
                if response.status == 200:
                    result = await response.json()
                    return result["choices"][0]["message"]["content"]
                raise Exception(f"请求失败, 状态码: {response.status}")
        except Exception as e:
            if attempt == max_retries - 1:
                return f"识别失败: {e!s}"
            await asyncio.sleep(2 * attempt)  # 指数退避
    return None


def check_pdf_info(pdf_source: Any) -> tuple[int, float]:
    """
    Return basic PDF metadata.
    :param pdf_source: PDF bytes or a local file path
    :return: (page_count, file_size_mb)
    """
    pdf_document = None
    try:
        if isinstance(pdf_source, (str, os.PathLike)):
            pdf_path = os.fspath(pdf_source)
            pdf_document = fitz.open(pdf_path)
            file_size_mb = os.path.getsize(pdf_path) / (1024 * 1024)
        elif isinstance(pdf_source, (bytes, bytearray, memoryview)):
            pdf_bytes = bytes(pdf_source)
            pdf_document = fitz.open(stream=pdf_bytes, filetype="pdf")
            file_size_mb = len(pdf_bytes) / (1024 * 1024)
        else:
            raise TypeError("pdf_source must be bytes-like or a filesystem path")

        page_count = len(pdf_document)
        logger.info("pdf_info_ok pages=%s size_mb=%.2f", page_count, file_size_mb)
        return page_count, file_size_mb
    except Exception:
        logger.exception("pdf_info_failed source_type=%s", type(pdf_source).__name__)
        raise
    finally:
        if pdf_document:
            pdf_document.close()


def pdf_to_images_generator(pdf_bytes: bytes, dpi: int | None = None):
    """
    使用生成器流式处理PDF转图片，减少内存占用
    :param pdf_bytes: PDF 文件的字节数据
    :param dpi: 图像分辨率 (默认200 DPI)
    :yield: (页码, 图片字节数据) 元组
    """
    if dpi is None:
        dpi = runtime_config.pdf_dpi

    pdf_document = None
    try:
        pdf_document = fitz.open(stream=pdf_bytes, filetype="pdf")
        logger.info(f"开始流式处理PDF，共 {len(pdf_document)} 页，DPI: {dpi}")

        for page_number in range(len(pdf_document)):
            try:
                page = pdf_document.load_page(page_number)
                pix = page.get_pixmap(dpi=dpi)

                # 转换为PNG字节数据
                with BytesIO() as buffer:
                    image = Image.open(BytesIO(pix.tobytes("png")))
                    image.save(buffer, format="PNG")
                    image_data = buffer.getvalue()

                # 释放内存
                pix = None
                page = None
                image = None

                logger.debug(f"第 {page_number + 1} 页转换完成")
                yield page_number + 1, image_data

            except Exception as e:
                logger.error(f"第 {page_number + 1} 页转换失败: {e}")
                yield page_number + 1, None

    except Exception as e:
        logger.error(f"PDF 流式处理失败: {e}")
        raise
    finally:
        if pdf_document:
            pdf_document.close()


async def process_single_page_ocr(
    session: aiohttp.ClientSession,
    image_data: bytes,
    page_number: int,
    semaphore: asyncio.Semaphore,
):
    """
    处理单页OCR识别，改进错误处理和重试机制
    """
    if image_data is None:
        return f"第 {page_number} 页: 图片转换失败，跳过处理"

    for attempt in range(runtime_config.max_retries):
        try:
            async with semaphore:
                logger.info(f"开始OCR处理第 {page_number} 页 (尝试 {attempt + 1}/{runtime_config.max_retries})")
                result = await process_image(session, image_data, semaphore, max_retries=1)

                content = (result or "").strip()
                if content.startswith("```") and content.endswith("```"):
                    lines = content.splitlines()
                    content = "\n".join(lines[1:-1]).strip() if len(lines) >= 2 else content.strip("`").strip()

                if content:
                    logger.info(f"第{page_number} 页OCR处理成功")
                    return content

                raise Exception("OCR返回内容为空")

        except Exception as e:
            logger.warning(f"第 {page_number} 页处理失败 (尝试 {attempt + 1}/{runtime_config.max_retries}): {e}")
            if attempt < runtime_config.max_retries - 1:
                await asyncio.sleep(RETRY_DELAY * (attempt + 1))
            else:
                logger.error(f"第 {page_number} 页最终处理失败: {e}")
                return f"第 {page_number} 页处理失败: {e!s}"
    return None


async def process_pages_batch(session: aiohttp.ClientSession, pages_data: list, semaphore: asyncio.Semaphore):
    """
    分批处理页面，避免创建过多并发任务
    :param session: aiohttp会话
    :param pages_data: [(页码, 图片数据)] 列表
    :param semaphore: 并发控制信号量
    :return: 处理结果列表
    """
    logger.info(f"开始处理批次，包含 {len(pages_data)} 页")

    tasks = []
    for page_number, image_data in pages_data:
        task = process_single_page_ocr(session, image_data, page_number, semaphore)
        tasks.append(task)

    results = await asyncio.gather(*tasks, return_exceptions=True)

    # 处理异常情况
    processed_results = []
    for i, result in enumerate(results):
        if isinstance(result, Exception):
            page_number = pages_data[i][0]
            error_msg = f"第 {page_number} 页处理异常: {result!s}"
            logger.error(error_msg)
            processed_results.append(error_msg)
        else:
            processed_results.append(result)

    return processed_results


register_ui_websocket_routes(
    app=app,
    password=PASSWORD,
    templates=templates,
    favicon_url=FAVICON_URL,
    title=TITLE,
    back_url=BACK_URL,
    runtime_config=runtime_config,
    api_runtime_config=api_runtime_config,
    default_model=MODEL,
    get_auth_manager=lambda: auth_manager_instance,
    websocket_manager=websocket_manager,
    logger=logger,
)

register_task_basic_routes(
    app=app,
    password=PASSWORD,
    runtime_config=runtime_config,
    websocket_manager=websocket_manager,
    logger=logger,
    get_task_manager=lambda: task_manager,
    get_auth_manager=lambda: auth_manager_instance,
    get_client_ip=get_client_ip,
    check_pdf_info=check_pdf_info,
)

register_task_advanced_routes(
    app=app,
    password=PASSWORD,
    runtime_config=runtime_config,
    logger=logger,
    get_task_manager=lambda: task_manager,
    get_auth_manager=lambda: auth_manager_instance,
    get_client_ip=get_client_ip,
    check_pdf_info=check_pdf_info,
)


@app.get(f"/{PASSWORD}/api/broadcast/config" if PASSWORD else "/api/broadcast/config")
async def get_broadcast_config():
    """获取广播条配置 - 所有用户可访问"""
    try:
        from models.database import db_manager

        async with db_manager.get_connection() as db:
            cursor = await db.execute("""
                SELECT key, value FROM system_settings
                WHERE key IN ('broadcast_enabled', 'broadcast_message', 'broadcast_link',
                              'broadcast_type', 'broadcast_closable')
            """)
            rows = await cursor.fetchall()
            config = {row[0]: row[1] for row in rows}

        return JSONResponse(
            {
                "status": "success",
                "enabled": config.get("broadcast_enabled") == "true",
                "message": config.get("broadcast_message", ""),
                "link": config.get("broadcast_link", ""),
                "type": config.get("broadcast_type", "info"),
                "closable": config.get("broadcast_closable") == "true",
            }
        )
    except Exception as e:
        logger.error(f"获取广播配置失败: {e}")
        return JSONResponse({"status": "error", "message": "获取广播配置失败"}, status_code=500)


@app.get(f"/{PASSWORD}/api/announcement/config" if PASSWORD else "/api/announcement/config")
async def get_announcement_config():
    """获取公告配置 - 所有用户可访问"""
    try:
        from models.database import db_manager

        async with db_manager.get_connection() as db:
            cursor = await db.execute("""
                SELECT key, value FROM system_settings
                WHERE key IN ('announcement_enabled', 'announcement_content',
                             'announcement_type', 'announcement_closable')
            """)
            rows = await cursor.fetchall()
            config = {row[0]: row[1] for row in rows}

        return JSONResponse(
            {
                "status": "success",
                "enabled": config.get("announcement_enabled") == "true",
                "content": config.get("announcement_content", ""),
                "type": config.get("announcement_type", "info"),
                "closable": config.get("announcement_closable") == "true",
            }
        )
    except Exception as e:
        logger.error(f"获取公告配置失败: {e}")
        return JSONResponse({"status": "error", "message": "获取公告配置失败"}, status_code=500)


# ==================== 认证 API 端点 ====================


@app.get("/login", response_class=HTMLResponse)
async def login_page(request: Request):
    """登录页面"""
    # 获取注册开关状态
    from models.database import db_manager

    try:
        async with (
            db_manager.get_connection() as db,
            db.execute("SELECT value FROM system_settings WHERE key = 'registration_enabled'") as cursor,
        ):
            row = await cursor.fetchone()
            registration_enabled = row[0] == "true" if row else True
    except Exception as e:
        logger.error(f"获取注册状态失败: {e}")
        registration_enabled = False

    # 获取 Turnstile 验证开关状态
    turnstile_enabled, _ = await get_turnstile_enabled_status()

    turnstile_site_key = turnstile_config.get_config("site_key")

    return templates.TemplateResponse(
        request,
        "login.html",
        {
            "request": request,
            "favicon_url": FAVICON_URL,
            "title": TITLE,
            "registration_enabled": registration_enabled,
            "turnstile_site_key": turnstile_site_key,
            "turnstile_enabled": turnstile_enabled,
        },
    )


def _test_login_enabled() -> bool:
    """``/test-login`` 调试页开关：仅显式开发模式开放，缺省即生产。

    仓库内没有统一的运行环境开关（全仓无 ``APP_ENV`` / ``ENVIRONMENT`` / ``DEBUG``
    约定，Dockerfile 与 docker-compose 也未注入），因此沿用仓内既有做法
    —— 读单个布尔环境变量并复用已导入的 ``core.runtime_settings._parse_bool``，
    这里取 ``DEBUG``（FastAPI/uvicorn 生态的通用名字），不新造概念。
    每次请求实时读取，便于测试与运维在运行期切换。
    """
    return bool(_parse_bool(os.getenv("DEBUG", "false")))


@app.get("/test-login", response_class=HTMLResponse)
async def test_login_page(request: Request):
    """测试登录页面（仅开发模式；非开发模式按「页面不存在」隐藏该调试入口）"""
    if not _test_login_enabled():
        raise HTTPException(status_code=404, detail="Not Found")
    return templates.TemplateResponse(request, "test_login.html", {"request": request})


@app.get("/register", response_class=HTMLResponse)
@app.get(f"/{PASSWORD}/register" if PASSWORD else "/register-disabled", response_class=HTMLResponse)
async def register_page(request: Request, token: str = ""):
    """注册页面"""
    # 获取 Turnstile 验证开关状态
    turnstile_enabled, _ = await get_turnstile_enabled_status()
    turnstile_site_key = turnstile_config.get_config("site_key")

    return templates.TemplateResponse(
        request,
        "register.html",
        {
            "request": request,
            "token": token,
            "favicon_url": FAVICON_URL,
            "title": TITLE,
            "turnstile_site_key": turnstile_site_key,
            "turnstile_enabled": turnstile_enabled,
        },
    )


@app.post("/api/auth/register")
async def register_api(user_data: dict, request: Request):
    """用户注册（支持开放注册和令牌注册）"""
    try:
        username = _require_string(user_data.get("username", ""), "用户名").strip()
        password = _require_string(user_data.get("password", ""), "密码")
        token = _require_string(user_data.get("token", ""), "注册令牌").strip()
        turnstile_token = _require_string(user_data.get("turnstile_token", ""), "Turnstile令牌").strip()

        # 验证 Turnstile
        client_ip = get_client_ip(request)
        is_valid, message = await verify_turnstile_token(turnstile_token, client_ip)
        if not is_valid:
            raise HTTPException(status_code=400, detail=message)

        # 服务端注册限速：注册无会话也无固定用户名维度，只能按 IP 计数。
        # 位置在创建用户之前 —— 超限响应与「用户名是否已存在」无关，不构成账号枚举通道。
        allowed, retry_after = register_limiter.allow(client_ip)
        if not allowed:
            logger.warning(f"注册尝试过于频繁，已限速: ip={client_ip}")
            raise HTTPException(
                status_code=429,
                detail="注册尝试过于频繁，请稍后再试",
                headers={"Retry-After": str(retry_after)},
            )

        # 验证必填字段
        if not username or not password:
            raise HTTPException(status_code=400, detail="用户名和密码不能为空")

        if len(username) < 3 or len(username) > 20:
            raise HTTPException(status_code=400, detail="用户名长度应为3-20个字符")

        if len(password) < 6:
            raise HTTPException(status_code=400, detail="密码长度至少为6个字符")

        if len(password) > 128:
            raise HTTPException(status_code=400, detail="密码长度不能超过128个字符")

        # 获取注册开关状态
        from models.database import db_manager

        async with (
            db_manager.get_connection() as db,
            db.execute("SELECT value FROM system_settings WHERE key = 'registration_enabled'") as cursor,
        ):
            row = await cursor.fetchone()
            registration_enabled = row[0] == "true" if row else True

        # 如果注册功能关闭，必须使用有效令牌
        if not registration_enabled:
            if not token:
                raise HTTPException(status_code=400, detail="注册功能已关闭，请使用管理员提供的注册令牌")
            is_valid, message = await registration_token_model.validate_token(token)
            if not is_valid:
                raise HTTPException(status_code=400, detail=message)
        # 如果注册功能开放，但提供了token，也需要验证token
        elif token:
            is_valid, message = await registration_token_model.validate_token(token)
            if not is_valid:
                raise HTTPException(status_code=400, detail=message)

        # 创建用户
        success, register_message, user_id = await auth_manager_instance.register(username, password)

        if not success:
            raise HTTPException(status_code=400, detail=register_message)

        # 如果使用了令牌，标记令牌为已使用并记录使用者信息
        if token:
            token_success, token_message = await registration_token_model.use_token(
                token=token,
                user_id=user_id,
                username=username,
            )
            if not token_success:
                logger.error(f"用户创建成功但令牌使用失败: {token_message}")
                await user_model.delete_user(user_id)
                raise HTTPException(status_code=400, detail=token_message)

        return JSONResponse({"status": "success", "message": "注册成功", "user_id": user_id})
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"用户注册失败: {e}")
        raise HTTPException(status_code=500, detail="注册失败") from e


@app.post("/api/auth/login")
async def login_api(user_data: dict, request: Request):
    """用户登录：Turnstile → 服务端限速 → 凭据校验（会话下发统一走 AuthManager）"""
    try:
        username = _require_string(user_data.get("username", ""), "用户名").strip()
        password = _require_string(user_data.get("password", ""), "密码")
        turnstile_token = _require_string(user_data.get("turnstile_token", ""), "Turnstile令牌").strip()

        # 验证 Turnstile
        client_ip = get_client_ip(request)
        is_valid, message = await verify_turnstile_token(turnstile_token, client_ip)
        if not is_valid:
            raise HTTPException(status_code=400, detail=message)

        if not username or not password:
            raise HTTPException(status_code=400, detail="用户名和密码不能为空")

        # 服务端登录限速：按客户端 IP 计数（登录成功清零）。
        # 不能把用户名拼进 key：攻击者可以用受害者的用户名反复失败来给
        # 「攻击者IP:受害者用户名」刷满额度，定向锁死他人账号。
        # 位置在凭据校验之前 —— 超限响应与「用户是否存在」无关，不构成账号枚举通道。
        rate_limit_key = client_ip or "unknown"
        allowed, retry_after = login_limiter.allow(rate_limit_key)
        if not allowed:
            logger.warning(f"登录尝试过于频繁，已限速: ip={client_ip or 'unknown'}")
            raise HTTPException(
                status_code=429,
                detail="登录尝试过于频繁，请稍后再试",
                headers={"Retry-After": str(retry_after)},
            )

        # 凭据校验 + 会话 Cookie 统一由 AuthManager 负责（生命周期以 SESSION_TTL_DAYS 为准）
        cookie_sink = Response()
        user = await auth_manager_instance.login(username, password, cookie_sink)
        if not user:
            raise HTTPException(status_code=401, detail="用户名或密码错误")

        # 登录成功清零该 IP 的失败计数
        login_limiter.reset(rate_limit_key)

        response = JSONResponse(
            {
                "status": "success",
                "message": "登录成功",
                "data": {"user_id": user["id"], "username": user["username"], "is_admin": user["is_admin"]},
            }
        )
        # 只搬运 Set-Cookie，避免把 cookie_sink 的空 content-length 混进响应
        for cookie_header in cookie_sink.headers.getlist("set-cookie"):
            response.headers.append("set-cookie", cookie_header)

        return response
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"用户登录失败: {e}")
        raise HTTPException(status_code=500, detail="登录失败") from e


@app.post(f"/{PASSWORD}/api/auth/logout" if PASSWORD else "/api/auth/logout")
async def logout_api(request: Request, response: Response):
    """用户登出"""
    try:
        logout_response = JSONResponse({"status": "success", "message": "已登出"})
        await auth_manager_instance.logout(logout_response, request)
        return logout_response
    except Exception as e:
        logger.error(f"用户登出失败: {e}")
        raise HTTPException(status_code=500, detail="登出失败") from e


# ==================== 用户系统 API 端点 ====================


@app.get(f"/{PASSWORD}/api/user/current" if PASSWORD else "/api/user/current")
async def get_current_user_api(request: Request):
    """获取当前用户信息"""
    try:
        user = await auth_manager_instance.get_current_user(request)
        if not user:
            raise HTTPException(status_code=401, detail="未登录")

        quota = await user_model.get_quota(user["id"])

        return JSONResponse(
            {
                "status": "success",
                "data": {
                    "user_id": user["id"],
                    "username": user["username"],
                    "is_admin": user["is_admin"],
                    "quota": quota,
                },
            }
        )
    except HTTPException:
        raise
    except Exception as e:
        _raise_internal_error("GET_CURRENT_USER_FAILED", e, route="get_current_user_api")


@app.post(f"/{PASSWORD}/api/user/redeem" if PASSWORD else "/api/user/redeem")
async def redeem_code_api(request: Request, code_data: dict):
    """兑换码兑换"""
    try:
        user = await auth_manager_instance.require_user(request)
        code = _require_string(code_data.get("code", ""), "兑换码").strip().upper()

        if not code:
            raise HTTPException(status_code=400, detail="兑换码不能为空")

        # 使用兑换码
        success, message, pages = await redemption_code_model.use_code(code, user["id"])

        if not success:
            return JSONResponse({"status": "error", "message": message}, status_code=400)

        # 获取更新后的配额
        quota = await user_model.get_quota(user["id"])

        return JSONResponse(
            {"status": "success", "message": f"兑换成功!获得{pages}页配额", "pages_granted": pages, "quota": quota}
        )

    except HTTPException:
        raise
    except Exception as e:
        _raise_internal_error("REDEEM_CODE_FAILED", e, route="redeem_code_api")


@app.get(f"/{PASSWORD}/api/user/quota" if PASSWORD else "/api/user/quota")
async def get_user_quota_api(request: Request):
    """获取用户配额信息"""
    try:
        user = await auth_manager_instance.require_user(request)
        quota = await user_model.get_quota(user["id"])

        if not quota:
            raise HTTPException(status_code=404, detail="配额信息不存在")

        return JSONResponse({"status": "success", "data": quota})
    except HTTPException:
        raise
    except Exception as e:
        _raise_internal_error("GET_USER_QUOTA_FAILED", e, route="get_user_quota_api")


@app.get(f"/{PASSWORD}/api/user/history" if PASSWORD else "/api/user/history")
async def get_user_redemption_history_api(request: Request):
    """获取用户兑换历史"""
    try:
        user = await auth_manager_instance.require_user(request)
        history = await redemption_code_model.get_redemption_history(user_id=user["id"])

        return JSONResponse({"status": "success", "data": history})
    except HTTPException:
        raise
    except Exception as e:
        _raise_internal_error("GET_USER_REDEMPTION_HISTORY_FAILED", e, route="get_user_redemption_history_api")


# ==================== 管理员 API 端点 ====================


@app.post(f"/{PASSWORD}/api/admin/codes/generate" if PASSWORD else "/api/admin/codes/generate")
async def generate_redemption_code_api(request: Request, code_config: dict):
    """生成兑换码(仅管理员)"""
    try:
        user = await auth_manager_instance.require_admin(request)

        logger.info(f"管理员 {user.get('username')} (ID: {user.get('id')}) 尝试生成兑换码")

        pages = code_config.get("pages", 0)
        max_uses = code_config.get("max_uses", 1)
        expires_days = code_config.get("expires_days")
        description = code_config.get("description")
        batch_count = code_config.get("batch_count", 1)  # 批量生成数量,默认为1

        pages = _require_int(pages, "页数", minimum=1)
        max_uses = _require_int(max_uses, "使用次数", minimum=1)
        batch_count = _require_int(batch_count, "批量生成数量", minimum=1, maximum=100)
        if expires_days is not None:
            expires_days = _require_int(expires_days, "有效天数", minimum=1, maximum=36500)
        if description is not None and not isinstance(description, str):
            raise HTTPException(status_code=400, detail="描述必须是字符串")

        logger.info(
            f"创建兑换码参数: pages={pages}, max_uses={max_uses}, "
            f"expires_days={expires_days}, batch_count={batch_count}, "
            f"created_by={user.get('id')}"
        )

        # 批量生成兑换码
        codes = []
        for i in range(batch_count):
            code = await redemption_code_model.create_code(
                created_by=user["id"],
                pages=pages,
                max_uses=max_uses,
                expires_days=expires_days,
                description=description,
            )
            if code:
                codes.append(code)
            else:
                logger.error(f"第{i + 1}个兑换码创建失败, user_id={user.get('id')}")

        if not codes:
            logger.error(f"兑换码创建全部失败, user_id={user.get('id')}")
            raise HTTPException(status_code=500, detail="兑换码生成失败: 请检查日志获取详细错误信息")

        # 如果是批量生成,返回所有兑换码;如果是单个生成,保持原有格式
        if batch_count == 1:
            return JSONResponse(
                {
                    "status": "success",
                    "message": "兑换码生成成功",
                    "code": codes[0],
                    "pages": pages,
                    "max_uses": max_uses,
                    "expires_days": expires_days,
                }
            )
        return JSONResponse(
            {
                "status": "success",
                "message": f"成功生成{len(codes)}个兑换码",
                "codes": codes,
                "pages": pages,
                "max_uses": max_uses,
                "expires_days": expires_days,
                "total": len(codes),
                "requested": batch_count,
            }
        )

    except HTTPException:
        raise
    except Exception as e:
        _raise_internal_error("GENERATE_REDEMPTION_CODE_FAILED", e, route="generate_redemption_code_api")


@app.get(f"/{PASSWORD}/api/admin/codes/list" if PASSWORD else "/api/admin/codes/list")
async def list_redemption_codes_api(
    request: Request,
    page: int = Query(1, ge=1),
    page_size: int = Query(100, ge=1, le=1000),
    search: str | None = Query(None, description="搜索关键词"),
    status: str | None = Query(None, pattern="^(unused|used|exhausted|expired)$"),
):
    """查看所有兑换码(仅管理员)"""
    try:
        await auth_manager_instance.require_admin(request)

        offset = (page - 1) * page_size
        codes = await redemption_code_model.get_all_codes(limit=page_size, offset=offset, search=search, status=status)
        total = await redemption_code_model.count_codes(search=search, status=status)

        return JSONResponse(
            {
                "status": "success",
                "data": codes,
                "total": total,
                "page": page,
                "page_size": page_size,
                "total_pages": (total + page_size - 1) // page_size,
            }
        )

    except HTTPException:
        raise
    except Exception as e:
        _raise_internal_error("LIST_REDEMPTION_CODES_FAILED", e, route="list_redemption_codes_api")


@app.post(f"/{PASSWORD}/api/admin/codes/{{code}}/deactivate" if PASSWORD else "/api/admin/codes/{code}/deactivate")
async def deactivate_redemption_code_api(request: Request, code: str):
    """禁用兑换码(仅管理员)"""
    try:
        await auth_manager_instance.require_admin(request)
        success = await redemption_code_model.deactivate_code(code)

        if not success:
            raise HTTPException(status_code=500, detail="禁用失败")

        return JSONResponse({"status": "success", "message": f"兑换码 {code} 已禁用"})

    except HTTPException:
        raise
    except Exception as e:
        _raise_internal_error("DEACTIVATE_REDEMPTION_CODE_FAILED", e, route="deactivate_redemption_code_api")


@app.post(f"/{PASSWORD}/api/admin/codes/{{code}}/activate" if PASSWORD else "/api/admin/codes/{code}/activate")
async def activate_redemption_code_api(request: Request, code: str):
    """激活兑换码(仅管理员)"""
    try:
        await auth_manager_instance.require_admin(request)
        success = await redemption_code_model.activate_code(code)

        if not success:
            raise HTTPException(status_code=500, detail="激活失败")

        return JSONResponse({"status": "success", "message": f"兑换码 {code} 已激活"})

    except HTTPException:
        raise
    except Exception as e:
        _raise_internal_error("ACTIVATE_REDEMPTION_CODE_FAILED", e, route="activate_redemption_code_api")


@app.delete(f"/{PASSWORD}/api/admin/codes/{{code}}" if PASSWORD else "/api/admin/codes/{code}")
async def delete_redemption_code_api(request: Request, code: str):
    """删除兑换码(仅管理员，兑换历史保留)"""
    try:
        await auth_manager_instance.require_admin(request)

        success = await redemption_code_model.delete_code(code)

        if not success:
            raise HTTPException(status_code=404, detail="兑换码不存在")

        return JSONResponse({"status": "success", "message": f"兑换码 {code} 已删除"})

    except HTTPException:
        raise
    except Exception as e:
        _raise_internal_error("DELETE_REDEMPTION_CODE_FAILED", e, route="delete_redemption_code_api")


@app.get(f"/{PASSWORD}/api/admin/codes/history" if PASSWORD else "/api/admin/codes/history")
async def get_redemption_history_api(request: Request):
    """获取所有兑换记录(仅管理员)"""
    try:
        await auth_manager_instance.require_admin(request)
        history = await redemption_code_model.get_redemption_history_with_users(limit=500)

        return JSONResponse({"status": "success", "data": history, "total": len(history)})

    except HTTPException:
        raise
    except Exception as e:
        _raise_internal_error("GET_REDEMPTION_HISTORY_FAILED", e, route="get_redemption_history_api")


@app.get(f"/{PASSWORD}/api/admin/users/list" if PASSWORD else "/api/admin/users/list")
async def list_users_api(
    request: Request,
    page: int = Query(1, ge=1),
    page_size: int = Query(100, ge=1, le=1000),
    search: str = Query(None, description="搜索用户名或UUID"),
    status: str | None = Query(None, pattern="^(active|disabled|admin)$"),
):
    """查看所有用户(仅管理员)，支持搜索与状态筛选"""
    try:
        await auth_manager_instance.require_admin(request)

        offset = (page - 1) * page_size
        users = await user_model.get_all_users(limit=page_size, offset=offset, search=search, status=status)
        total = await user_model.count_users(search=search, status=status)

        return JSONResponse(
            {
                "status": "success",
                "data": users,
                "total": total,
                "page": page,
                "page_size": page_size,
                "total_pages": (total + page_size - 1) // page_size,
            }
        )

    except HTTPException:
        raise
    except Exception as e:
        _raise_internal_error("LIST_USERS_FAILED", e, route="list_users_api")


@app.post(f"/{PASSWORD}/api/admin/users/{{user_id}}/quota" if PASSWORD else "/api/admin/users/{user_id}/quota")
async def adjust_user_quota_api(request: Request, user_id: str, quota_data: dict):
    """调整用户配额(仅管理员)"""
    try:
        await auth_manager_instance.require_admin(request)

        action = quota_data.get("action")  # 'set' or 'add'
        pages = quota_data.get("pages", 0)

        if isinstance(pages, bool) or not isinstance(pages, int):
            raise HTTPException(status_code=400, detail="页数必须是整数")
        if pages < 0:
            raise HTTPException(status_code=400, detail="页数不能为负数")

        if action == "set":
            current_quota = await user_model.get_quota(user_id)
            if not current_quota:
                raise HTTPException(status_code=404, detail="用户不存在")
            if pages < current_quota["used_pages"]:
                raise HTTPException(status_code=400, detail=f"配额不能低于已使用页数({current_quota['used_pages']}页)")
            success = await user_model.set_quota(user_id, pages)
            message = f"用户 {user_id} 配额已设置为 {pages} 页"
        elif action == "add":
            success = await user_model.add_pages(user_id, pages)
            message = f"用户 {user_id} 配额已增加 {pages} 页"
        else:
            raise HTTPException(status_code=400, detail="action必须是'set'或'add'")

        if not success:
            raise HTTPException(status_code=500, detail="配额调整失败")

        quota = await user_model.get_quota(user_id)

        return JSONResponse({"status": "success", "message": message, "quota": quota})

    except HTTPException:
        raise
    except Exception as e:
        _raise_internal_error("ADJUST_USER_QUOTA_FAILED", e, route="adjust_user_quota_api")


@app.post(f"/{PASSWORD}/api/admin/users/{{user_id}}/disable" if PASSWORD else "/api/admin/users/{user_id}/disable")
async def disable_user_api(request: Request, user_id: str):
    """禁用用户(仅管理员)"""
    try:
        admin = await auth_manager_instance.require_admin(request)

        # 防止管理员禁用自己
        if admin["id"] == user_id:
            raise HTTPException(status_code=400, detail="不能禁用自己的账户")

        success = await user_model.disable_user(user_id)

        if not success:
            raise HTTPException(status_code=500, detail="禁用用户失败")

        return JSONResponse({"status": "success", "message": "用户已被禁用"})

    except LookupError:
        raise HTTPException(status_code=404, detail="用户不存在") from None
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"禁用用户失败 {user_id}: {e}")
        raise HTTPException(status_code=500, detail="禁用用户失败") from e


@app.post(f"/{PASSWORD}/api/admin/users/{{user_id}}/enable" if PASSWORD else "/api/admin/users/{user_id}/enable")
async def enable_user_api(request: Request, user_id: str):
    """启用用户(仅管理员)"""
    try:
        await auth_manager_instance.require_admin(request)

        success = await user_model.enable_user(user_id)

        if not success:
            raise HTTPException(status_code=500, detail="启用用户失败")

        return JSONResponse({"status": "success", "message": "用户已被启用"})

    except LookupError:
        raise HTTPException(status_code=404, detail="用户不存在") from None
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"启用用户失败 {user_id}: {e}")
        raise HTTPException(status_code=500, detail="启用用户失败") from e


@app.get(f"/{PASSWORD}/api/admin/settings/registration" if PASSWORD else "/api/admin/settings/registration")
async def get_registration_status_api(request: Request):
    """获取注册开关状态(仅管理员)"""
    try:
        await auth_manager_instance.require_admin(request)

        from models.database import db_manager

        async with (
            db_manager.get_connection() as db,
            db.execute("SELECT value FROM system_settings WHERE key = 'registration_enabled'") as cursor,
        ):
            row = await cursor.fetchone()
            enabled = row[0] == "true" if row else True

        return JSONResponse({"status": "success", "registration_enabled": enabled})
    except HTTPException:
        raise
    except Exception as e:
        _raise_internal_error("GET_REGISTRATION_STATUS_FAILED", e, route="get_registration_status_api")


@app.post(f"/{PASSWORD}/api/admin/settings/registration" if PASSWORD else "/api/admin/settings/registration")
async def toggle_registration_api(request: Request, settings_data: dict):
    """切换注册开关状态(仅管理员)"""
    try:
        await auth_manager_instance.require_admin(request)

        enabled = _parse_bool(settings_data.get("enabled", True))
        if enabled is None:
            raise HTTPException(status_code=400, detail="enabled 参数无效")

        from datetime import datetime

        from models.database import db_manager

        async with db_manager.get_connection() as db:
            await db.execute(
                """
                UPDATE system_settings
                SET value = ?, updated_at = ?
                WHERE key = 'registration_enabled'
            """,
                ("true" if enabled else "false", datetime.now(UTC).isoformat()),
            )
            await db.commit()

        return JSONResponse(
            {
                "status": "success",
                "message": f"注册功能已{'开放' if enabled else '禁止'}",
                "registration_enabled": enabled,
            }
        )
    except HTTPException:
        raise
    except Exception as e:
        _raise_internal_error("TOGGLE_REGISTRATION_FAILED", e, route="toggle_registration_api")


# ==================== Turnstile 验证开关管理 API ====================


@app.get(f"/{PASSWORD}/api/admin/settings/turnstile" if PASSWORD else "/api/admin/settings/turnstile")
async def get_turnstile_settings_api(request: Request):
    """获取 Turnstile 验证配置(仅管理员)"""
    try:
        await auth_manager_instance.require_admin(request)

        import os

        from models.database import db_manager

        # 检查 .env 是否强制控制
        env_value = os.getenv("TURNSTILE_ENABLED", "").lower()
        env_forced = env_value in ("true", "false")

        # 获取数据库配置
        async with (
            db_manager.get_connection() as db,
            db.execute("SELECT value FROM system_settings WHERE key = 'turnstile_enabled'") as cursor,
        ):
            row = await cursor.fetchone()
            db_enabled = row[0].lower() == "true" if row else False

        # 计算最终生效状态
        enabled, source = await get_turnstile_enabled_status()
        effective_config = turnstile_config.get_effective_config(include_sensitive=False)
        config_sources = turnstile_config.get_sources()

        return JSONResponse(
            {
                "status": "success",
                "enabled": enabled,
                "source": source,
                "env_forced": env_forced,
                "env_value": env_value if env_forced else None,
                "db_value": db_enabled,
                "site_key": effective_config.get("site_key", ""),
                "has_secret_key": turnstile_config.has_secret_key(),
                "config_sources": config_sources,
            }
        )
    except HTTPException:
        raise
    except Exception as e:
        _raise_internal_error("GET_TURNSTILE_SETTINGS_FAILED", e, route="get_turnstile_settings_api")


@app.post(f"/{PASSWORD}/api/admin/settings/turnstile" if PASSWORD else "/api/admin/settings/turnstile")
async def update_turnstile_settings_api(request: Request, settings_data: dict):
    """更新 Turnstile 验证配置(仅管理员)"""
    try:
        admin = await auth_manager_instance.require_admin(request)

        from datetime import datetime

        from models.database import db_manager

        enabled_raw = settings_data.get("enabled", False)
        parsed_enabled = _parse_bool(enabled_raw)
        if parsed_enabled is None:
            raise HTTPException(status_code=400, detail="enabled 参数无效")
        enabled = parsed_enabled

        # 更新数据库配置（运行时立即生效）
        async with db_manager.get_connection() as db:
            await db.execute(
                """
                UPDATE system_settings
                SET value = ?, updated_at = ?
                WHERE key = 'turnstile_enabled'
            """,
                ("true" if enabled else "false", datetime.now(UTC).isoformat()),
            )
            await db.commit()

        turnstile_config.update_runtime({"enabled": enabled})

        logger.info(f"管理员{admin['username']} 更新 Turnstile 验证: {enabled} (运行时生效)")

        return JSONResponse(
            {"status": "success", "message": f"Turnstile 验证已{'启用' if enabled else '禁用'}", "enabled": enabled}
        )
    except HTTPException:
        raise
    except Exception as e:
        _raise_internal_error("UPDATE_TURNSTILE_SETTINGS_FAILED", e, route="update_turnstile_settings_api")


# ==================== API 配置管理API ====================


@app.get(f"/{PASSWORD}/api/admin/settings/api-config" if PASSWORD else "/api/admin/settings/api-config")
async def get_api_runtime_settings_api(request: Request):
    """获取 OCR API 运行时配置(仅管理员)"""
    try:
        await auth_manager_instance.require_admin(request)

        config = api_runtime_config.get_effective_config(include_sensitive=True)
        masked_api_key = _mask_secret(config.get("api_key", ""))
        sources = api_runtime_config.get_sources()

        return JSONResponse(
            {
                "status": "success",
                "data": {
                    "api_base_url": config.get("api_base_url", ""),
                    "api_key": masked_api_key,
                    "api_key_masked": bool(masked_api_key),
                    "model": config.get("model", ""),
                },
                "sources": sources,
                "masked": {"api_key": _mask_secret(config.get("api_key", ""))},
            }
        )
    except HTTPException:
        raise
    except Exception as e:
        _raise_internal_error("GET_API_RUNTIME_SETTINGS_FAILED", e, route="get_api_runtime_settings_api")


@app.post(f"/{PASSWORD}/api/admin/settings/api-config" if PASSWORD else "/api/admin/settings/api-config")
async def update_api_runtime_settings_api(request: Request, config_data: dict):
    """更新 OCR API 运行时配置(仅管理员)"""
    try:
        admin = await auth_manager_instance.require_admin(request)

        data = config_data or {}
        update_payload = {}

        for key in ("api_base_url", "api_key", "model"):
            if key in data and data[key] is not None:
                update_payload[key] = data[key]

        if data.get("clear_api_key"):
            update_payload["clear_api_key"] = True

        if not update_payload:
            raise HTTPException(status_code=400, detail="没有可更新的配置项")

        api_runtime_config.update_runtime(update_payload)
        apply_api_runtime_config()

        safe_payload = update_payload.copy()
        if "api_key" in safe_payload:
            safe_payload["api_key"] = "***"
        logger.info(f"管理员{admin['username']} 更新 API 配置: {safe_payload}")

        config = api_runtime_config.get_effective_config(include_sensitive=True)
        masked_api_key = _mask_secret(config.get("api_key", ""))

        return JSONResponse(
            {
                "status": "success",
                "message": "API 配置已更新（仅本次运行有效，重启后恢复ENV默认值）",
                "data": {
                    "api_base_url": config.get("api_base_url", ""),
                    "api_key": masked_api_key,
                    "api_key_masked": bool(masked_api_key),
                    "model": config.get("model", ""),
                },
                "sources": api_runtime_config.get_sources(),
            }
        )
    except HTTPException:
        raise
    except Exception as e:
        _raise_internal_error("UPDATE_API_RUNTIME_SETTINGS_FAILED", e, route="update_api_runtime_settings_api")


@app.post(f"/{PASSWORD}/api/admin/settings/api-config/reset" if PASSWORD else "/api/admin/settings/api-config/reset")
async def reset_api_runtime_settings_api(request: Request):
    """重置 OCR API 运行时配置(仅管理员)"""
    try:
        admin = await auth_manager_instance.require_admin(request)

        api_runtime_config.reset_runtime()
        apply_api_runtime_config()

        config = api_runtime_config.get_effective_config(include_sensitive=True)
        masked_api_key = _mask_secret(config.get("api_key", ""))

        logger.info(f"管理员{admin['username']} 重置 API 配置为 ENV 默认值")

        return JSONResponse(
            {
                "status": "success",
                "message": "API 配置已重置为ENV默认值",
                "data": {
                    "api_base_url": config.get("api_base_url", ""),
                    "api_key": masked_api_key,
                    "api_key_masked": bool(masked_api_key),
                    "model": config.get("model", ""),
                },
                "sources": api_runtime_config.get_sources(),
            }
        )
    except HTTPException:
        raise
    except Exception as e:
        _raise_internal_error("RESET_API_RUNTIME_SETTINGS_FAILED", e, route="reset_api_runtime_settings_api")


# ==================== Turnstile 运行时配置管理API ====================


@app.get(f"/{PASSWORD}/api/admin/settings/turnstile/config" if PASSWORD else "/api/admin/settings/turnstile/config")
async def get_turnstile_runtime_config_api(request: Request):
    """获取 Turnstile 运行时配置(仅管理员)"""
    try:
        await auth_manager_instance.require_admin(request)

        config = turnstile_config.get_effective_config(include_sensitive=True)
        masked_secret_key = _mask_secret(config.get("secret_key", ""))
        sources = turnstile_config.get_sources()

        return JSONResponse(
            {
                "status": "success",
                "data": {
                    "enabled": bool(config.get("enabled", False)),
                    "site_key": config.get("site_key", ""),
                    "secret_key": masked_secret_key,
                    "secret_key_masked": bool(masked_secret_key),
                },
                "sources": sources,
                "masked": {"secret_key": _mask_secret(config.get("secret_key", ""))},
            }
        )
    except HTTPException:
        raise
    except Exception as e:
        _raise_internal_error("GET_TURNSTILE_RUNTIME_CONFIG_FAILED", e, route="get_turnstile_runtime_config_api")


@app.post(f"/{PASSWORD}/api/admin/settings/turnstile/config" if PASSWORD else "/api/admin/settings/turnstile/config")
async def update_turnstile_runtime_config_api(request: Request, config_data: dict):
    """更新 Turnstile 运行时配置(仅管理员)"""
    try:
        admin = await auth_manager_instance.require_admin(request)

        data = config_data or {}
        update_payload = {}

        if "enabled" in data:
            parsed = _parse_bool(data.get("enabled"))
            if parsed is None:
                raise HTTPException(status_code=400, detail="enabled 参数无效")
            update_payload["enabled"] = parsed

        if "site_key" in data and data["site_key"] is not None:
            update_payload["site_key"] = str(data["site_key"]).strip()

        if "secret_key" in data and data["secret_key"] is not None:
            update_payload["secret_key"] = str(data["secret_key"]).strip()

        if data.get("clear_secret_key"):
            update_payload["clear_secret_key"] = True

        if not update_payload:
            raise HTTPException(status_code=400, detail="没有可更新的配置项")

        turnstile_config.update_runtime(update_payload)

        safe_payload = update_payload.copy()
        if "secret_key" in safe_payload:
            safe_payload["secret_key"] = "***"
        logger.info(f"管理员{admin['username']} 更新 Turnstile 运行时配置: {safe_payload}")

        config = turnstile_config.get_effective_config(include_sensitive=True)
        masked_secret_key = _mask_secret(config.get("secret_key", ""))

        return JSONResponse(
            {
                "status": "success",
                "message": "Turnstile 配置已更新（仅本次运行有效，重启后恢复ENV默认值）",
                "data": {
                    "enabled": bool(config.get("enabled", False)),
                    "site_key": config.get("site_key", ""),
                    "secret_key": masked_secret_key,
                    "secret_key_masked": bool(masked_secret_key),
                },
                "sources": turnstile_config.get_sources(),
            }
        )
    except HTTPException:
        raise
    except Exception as e:
        _raise_internal_error("UPDATE_TURNSTILE_RUNTIME_CONFIG_FAILED", e, route="update_turnstile_runtime_config_api")


@app.post(
    f"/{PASSWORD}/api/admin/settings/turnstile/config/reset"
    if PASSWORD
    else "/api/admin/settings/turnstile/config/reset"
)
async def reset_turnstile_runtime_config_api(request: Request):
    """重置 Turnstile 运行时配置(仅管理员)"""
    try:
        admin = await auth_manager_instance.require_admin(request)

        turnstile_config.reset_runtime()

        logger.info(f"管理员{admin['username']} 重置 Turnstile 运行时配置为 ENV 默认值")

        config = turnstile_config.get_effective_config(include_sensitive=True)
        masked_secret_key = _mask_secret(config.get("secret_key", ""))

        return JSONResponse(
            {
                "status": "success",
                "message": "Turnstile 配置已重置为ENV默认值",
                "data": {
                    "enabled": bool(config.get("enabled", False)),
                    "site_key": config.get("site_key", ""),
                    "secret_key": masked_secret_key,
                    "secret_key_masked": bool(masked_secret_key),
                },
                "sources": turnstile_config.get_sources(),
            }
        )
    except HTTPException:
        raise
    except Exception as e:
        _raise_internal_error("RESET_TURNSTILE_RUNTIME_CONFIG_FAILED", e, route="reset_turnstile_runtime_config_api")


@app.get(f"/{PASSWORD}/api/admin/settings/ip-abuse" if PASSWORD else "/api/admin/settings/ip-abuse")
async def get_ip_abuse_settings_api(request: Request):
    """获取IP滥用检测配置(仅管理员)"""
    try:
        await auth_manager_instance.require_admin(request)

        settings = await ip_tracking_model_instance.get_settings()

        return JSONResponse(
            {
                "status": "success",
                "enabled": settings.get("enabled", True),
                "threshold": settings.get("threshold", 3),
                "days": settings.get("days", 7),
            }
        )
    except HTTPException:
        raise
    except Exception as e:
        _raise_internal_error("GET_IP_ABUSE_SETTINGS_FAILED", e, route="get_ip_abuse_settings_api")


@app.post(f"/{PASSWORD}/api/admin/settings/ip-abuse" if PASSWORD else "/api/admin/settings/ip-abuse")
async def update_ip_abuse_settings_api(request: Request, settings_data: dict):
    """更新IP滥用检测配置(仅管理员)"""
    try:
        await auth_manager_instance.require_admin(request)

        enabled_raw = settings_data.get("enabled")
        enabled = _parse_bool(enabled_raw) if enabled_raw is not None else None
        threshold = settings_data.get("threshold")
        days = settings_data.get("days")

        # 验证参数
        if enabled_raw is not None and enabled is None:
            raise HTTPException(status_code=400, detail="enabled 参数无效")
        if threshold is not None and (not isinstance(threshold, int) or isinstance(threshold, bool) or threshold < 1):
            raise HTTPException(status_code=400, detail="账户数阈值必须是大于0的整数")
        if days is not None and (not isinstance(days, int) or isinstance(days, bool) or days < 1):
            raise HTTPException(status_code=400, detail="天数窗口必须是大于0的整数")

        success = await ip_tracking_model_instance.update_settings(enabled=enabled, threshold=threshold, days=days)

        if not success:
            raise HTTPException(status_code=500, detail="更新配置失败")

        # 获取最新配置返回
        updated_settings = await ip_tracking_model_instance.get_settings()

        return JSONResponse(
            {
                "status": "success",
                "message": "IP滥用检测配置已更新",
                "enabled": updated_settings.get("enabled", True),
                "threshold": updated_settings.get("threshold", 3),
                "days": updated_settings.get("days", 7),
            }
        )
    except HTTPException:
        raise
    except Exception as e:
        _raise_internal_error("UPDATE_IP_ABUSE_SETTINGS_FAILED", e, route="update_ip_abuse_settings_api")


@app.get(f"/{PASSWORD}/api/admin/settings/config" if PASSWORD else "/api/admin/settings/config")
async def get_runtime_config_api(request: Request):
    """获取运行时配置(仅管理员)"""
    try:
        await auth_manager_instance.require_admin(request)

        return JSONResponse({"status": "success", "config": runtime_config.get_all()})
    except HTTPException:
        raise
    except Exception as e:
        _raise_internal_error("GET_RUNTIME_CONFIG_FAILED", e, route="get_runtime_config_api")


@app.post(f"/{PASSWORD}/api/admin/settings/config" if PASSWORD else "/api/admin/settings/config")
async def update_runtime_config_api(request: Request, config_data: dict):
    """更新运行时配置(仅管理员)"""
    try:
        await auth_manager_instance.require_admin(request)

        # 更新配置
        try:
            runtime_config.update(config_data)
        except (ValueError, TypeError) as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        await apply_runtime_settings()

        return JSONResponse(
            {
                "status": "success",
                "message": "配置已更新(仅在内存中,重启后恢复默认值)",
                "config": runtime_config.get_all(),
            }
        )
    except HTTPException:
        raise
    except Exception as e:
        _raise_internal_error("UPDATE_RUNTIME_CONFIG_FAILED", e, route="update_runtime_config_api")


@app.get(f"/{PASSWORD}/api/frontend/config" if PASSWORD else "/api/frontend/config")
async def get_frontend_config_api():
    """获取前端配置"""
    try:
        return JSONResponse(
            {
                "status": "success",
                "config": {
                    "frontend_poll_timeout": runtime_config.frontend_poll_timeout,
                    "max_image_size_mb": runtime_config.max_image_size_mb,
                    "max_pdf_size_mb": runtime_config.max_pdf_size_mb,
                    "max_pdf_pages": runtime_config.max_pdf_pages,
                },
            }
        )
    except Exception as e:
        _raise_internal_error("GET_FRONTEND_CONFIG_FAILED", e, route="get_frontend_config_api")


@app.post(f"/{PASSWORD}/api/admin/settings/broadcast" if PASSWORD else "/api/admin/settings/broadcast")
async def update_broadcast_settings(request: Request):
    """更新广播条配置 - 仅管理员"""
    try:
        admin = await auth_manager_instance.require_admin(request)
        data = await request.json()

        from models.database import db_manager

        now = datetime.now(UTC).isoformat()
        async with db_manager.get_connection() as db:
            # 更新所有广播相关配置 - 使用 INSERT OR REPLACE 确保key存在
            for key in [
                "broadcast_enabled",
                "broadcast_message",
                "broadcast_link",
                "broadcast_type",
                "broadcast_closable",
            ]:
                if key in data:
                    value = str(data[key]).lower() if isinstance(data[key], bool) else str(data[key])
                    await db.execute(
                        "INSERT OR REPLACE INTO system_settings "
                        "(key, value, updated_at, description) VALUES (?, ?, ?, ?)",
                        (key, value, now, f"{key}配置"),
                    )
            await db.commit()

        # 通过WebSocket推送更新通知 (添加安全检查)
        if websocket_manager:
            try:
                await websocket_manager.broadcast({"type": "broadcast_updated", "message": "广播条配置已更新"})
            except Exception as ws_error:
                logger.warning(f"WebSocket广播失败(非致命): {ws_error}")
        else:
            logger.warning("WebSocket管理器未初始化,跳过广播")

        return JSONResponse({"status": "success", "message": "广播设置已保存并推送更新"})
    except HTTPException:
        raise
    except Exception as e:
        import traceback

        logger.error(f"更新广播配置失败: {e}")
        logger.error(f"堆栈跟踪: {traceback.format_exc()}")
        logger.error(f"请求数据键: {sorted(data) if 'data' in locals() and isinstance(data, dict) else 'N/A'}")
        return JSONResponse(
            {"status": "error", "message": "更新失败，请稍后重试"},
            status_code=500,
            headers={"X-Error-Code": "UPDATE_BROADCAST_FAILED"},
        )


@app.post(f"/{PASSWORD}/api/admin/settings/announcement" if PASSWORD else "/api/admin/settings/announcement")
async def update_announcement_settings(request: Request):
    """更新公告配置 - 仅管理员"""
    try:
        admin = await auth_manager_instance.require_admin(request)
        data = await request.json()

        from models.database import db_manager

        now = datetime.now(UTC).isoformat()
        async with db_manager.get_connection() as db:
            # 更新所有公告相关配置 - 使用 INSERT OR REPLACE 确保key存在
            for key in ["announcement_enabled", "announcement_content", "announcement_type", "announcement_closable"]:
                if key in data:
                    value = str(data[key]).lower() if isinstance(data[key], bool) else str(data[key])
                    await db.execute(
                        "INSERT OR REPLACE INTO system_settings "
                        "(key, value, updated_at, description) VALUES (?, ?, ?, ?)",
                        (key, value, now, f"{key}配置"),
                    )
            await db.commit()

        # 通过WebSocket推送更新通知 (添加安全检查)
        if websocket_manager:
            try:
                await websocket_manager.broadcast({"type": "announcement_updated", "message": "公告配置已更新"})
            except Exception as ws_error:
                logger.warning(f"WebSocket广播失败(非致命): {ws_error}")
        else:
            logger.warning("WebSocket管理器未初始化,跳过广播")

        return JSONResponse({"status": "success", "message": "公告设置已保存并推送更新"})
    except HTTPException:
        raise
    except Exception as e:
        import traceback

        logger.error(f"更新公告配置失败: {e}")
        logger.error(f"堆栈跟踪: {traceback.format_exc()}")
        logger.error(f"请求数据键: {sorted(data) if 'data' in locals() and isinstance(data, dict) else 'N/A'}")
        return JSONResponse(
            {"status": "error", "message": "更新失败，请稍后重试"},
            status_code=500,
            headers={"X-Error-Code": "UPDATE_ANNOUNCEMENT_FAILED"},
        )


# ==================== 用户协议管理API ====================


@app.get(f"/{PASSWORD}/api/admin/settings/user-agreement" if PASSWORD else "/api/admin/settings/user-agreement")
async def get_user_agreement_admin(request: Request):
    """获取当前用户协议 - 管理员接口"""
    try:
        await auth_manager_instance.require_admin(request)
        from models.database import user_agreement_model

        agreement = await user_agreement_model.get_active_agreement()
        if not agreement:
            return JSONResponse({"status": "success", "agreement": None, "message": "暂无用户协议"})

        return JSONResponse(
            {
                "status": "success",
                "agreement": {
                    "id": agreement["id"],
                    "content": agreement["content"],
                    "version": agreement["version"],
                    "created_at": agreement["created_at"],
                    "updated_at": agreement["updated_at"],
                },
            }
        )
    except HTTPException:
        raise
    except Exception as e:
        import traceback

        logger.error(f"获取用户协议失败: {e}")
        logger.error(f"堆栈跟踪: {traceback.format_exc()}")
        return JSONResponse(
            {"status": "error", "message": "获取失败，请稍后重试"},
            status_code=500,
            headers={"X-Error-Code": "GET_USER_AGREEMENT_FAILED"},
        )


@app.post(f"/{PASSWORD}/api/admin/settings/user-agreement" if PASSWORD else "/api/admin/settings/user-agreement")
async def update_user_agreement_admin(request: Request):
    """更新用户协议 - 管理员接口"""
    try:
        await auth_manager_instance.require_admin(request)
        data = await request.json()
        content = _require_string(data.get("content", ""), "协议内容").strip()

        if not content:
            raise HTTPException(status_code=400, detail="协议内容不能为空")

        from models.database import user_agreement_model

        success = await user_agreement_model.update_agreement(content)

        if success:
            return JSONResponse({"status": "success", "message": "用户协议已更新"})
        raise HTTPException(status_code=500, detail="更新用户协议失败")
    except HTTPException:
        raise
    except Exception as e:
        import traceback

        logger.error(f"更新用户协议失败: {e}")
        logger.error(f"堆栈跟踪: {traceback.format_exc()}")
        logger.error(f"请求内容长度: {len(content) if 'content' in locals() else 'N/A'}")
        return JSONResponse(
            {"status": "error", "message": "更新失败，请稍后重试"},
            status_code=500,
            headers={"X-Error-Code": "UPDATE_USER_AGREEMENT_FAILED"},
        )


@app.get("/api/user-agreement/current")
async def get_current_user_agreement():
    """获取当前激活的用户协议 - 公开接口"""
    try:
        from models.database import user_agreement_model

        agreement = await user_agreement_model.get_active_agreement()

        if not agreement:
            return JSONResponse({"status": "success", "agreement": None, "message": "暂无用户协议"})

        return JSONResponse(
            {
                "status": "success",
                "agreement": {"id": agreement["id"], "content": agreement["content"], "version": agreement["version"]},
            }
        )
    except Exception as e:
        logger.error(f"获取用户协议失败: {e}")
        return JSONResponse({"status": "error", "message": "获取用户协议失败"}, status_code=500)


# ==================== 注册令牌管理API ====================


@app.post(f"/{PASSWORD}/api/admin/registration-tokens/create" if PASSWORD else "/api/admin/registration-tokens/create")
async def create_registration_token_api(request: Request, token_data: dict):
    """创建注册令牌(仅管理员)"""
    try:
        admin = await auth_manager_instance.require_admin(request)

        max_uses = token_data.get("max_uses", 1)
        expires_days = token_data.get("expires_days")
        description = token_data.get("description")
        batch_count = token_data.get("batch_count", 1)  # 批量生成数量,默认为1

        max_uses = _require_int(max_uses, "最大使用次数", minimum=1)
        batch_count = _require_int(batch_count, "批量生成数量", minimum=1, maximum=100)
        if expires_days is not None:
            expires_days = _require_int(expires_days, "有效天数", minimum=1, maximum=36500)
        if description is not None and not isinstance(description, str):
            raise HTTPException(status_code=400, detail="描述必须是字符串")

        logger.info(
            f"创建注册令牌参数: max_uses={max_uses}, expires_days={expires_days}, "
            f"batch_count={batch_count}, created_by={admin.get('id')}"
        )

        # 批量生成注册令牌
        tokens = []
        registration_urls = []
        base_url = str(request.base_url).rstrip("/")
        password_prefix = f"/{PASSWORD}" if PASSWORD else ""

        for i in range(batch_count):
            token = await registration_token_model.create_token(
                created_by=admin["id"], max_uses=max_uses, expires_days=expires_days, description=description
            )
            if token:
                tokens.append(token)
                registration_urls.append(f"{base_url}{password_prefix}/register?token={token}")
            else:
                logger.error(f"第{i + 1}个注册令牌创建失败, admin_id={admin.get('id')}")

        if not tokens:
            logger.error(f"注册令牌创建全部失败, admin_id={admin.get('id')}")
            raise HTTPException(status_code=500, detail="创建注册令牌失败")

        # 如果是批量生成,返回所有令牌;如果是单个生成,保持原有格式
        if batch_count == 1:
            return JSONResponse(
                {
                    "status": "success",
                    "message": "注册令牌创建成功",
                    "token": tokens[0],
                    "registration_url": registration_urls[0],
                    "max_uses": max_uses,
                    "expires_days": expires_days,
                }
            )
        return JSONResponse(
            {
                "status": "success",
                "message": f"成功创建{len(tokens)}个注册令牌",
                "tokens": tokens,
                "registration_urls": registration_urls,
                "max_uses": max_uses,
                "expires_days": expires_days,
                "total": len(tokens),
                "requested": batch_count,
            }
        )

    except HTTPException:
        raise
    except Exception as e:
        _raise_internal_error("CREATE_REGISTRATION_TOKEN_FAILED", e, route="create_registration_token_api")


@app.get(f"/{PASSWORD}/api/admin/registration-tokens/list" if PASSWORD else "/api/admin/registration-tokens/list")
async def list_registration_tokens_api(
    request: Request,
    page: int = Query(1, ge=1),
    page_size: int = Query(100, ge=1, le=1000),
    search: str | None = Query(None, description="搜索关键词"),
    status: str | None = Query(None, pattern="^(unused|used|exhausted|expired)$", description="状态筛选"),
):
    """获取所有注册令牌列表(仅管理员)"""
    try:
        await auth_manager_instance.require_admin(request)

        offset = (page - 1) * page_size
        tokens = await registration_token_model.get_all_tokens(
            limit=page_size, offset=offset, search=search, status=status
        )
        total = await registration_token_model.count_tokens(search=search, status=status)

        return JSONResponse(
            {
                "status": "success",
                "data": tokens,
                "total": total,
                "page": page,
                "page_size": page_size,
                "total_pages": (total + page_size - 1) // page_size,
            }
        )

    except HTTPException:
        raise
    except Exception as e:
        _raise_internal_error("LIST_REGISTRATION_TOKENS_FAILED", e, route="list_registration_tokens_api")


@app.post(
    f"/{PASSWORD}/api/admin/registration-tokens/{{token}}/toggle"
    if PASSWORD
    else "/api/admin/registration-tokens/{token}/toggle"
)
async def toggle_registration_token_api(request: Request, token: str):
    """启用/禁用注册令牌(仅管理员)"""
    try:
        await auth_manager_instance.require_admin(request)

        token_info = await registration_token_model.get_token(token)
        if not token_info:
            raise HTTPException(status_code=404, detail="注册令牌不存在")

        if token_info["is_active"]:
            success = await registration_token_model.deactivate_token(token)
            message = "注册令牌已禁用"
        else:
            success = await registration_token_model.activate_token(token)
            message = "注册令牌已启用"

        if not success:
            raise HTTPException(status_code=500, detail="操作失败")

        return JSONResponse({"status": "success", "message": message})

    except HTTPException:
        raise
    except Exception as e:
        _raise_internal_error("TOGGLE_REGISTRATION_TOKEN_FAILED", e, route="toggle_registration_token_api")


@app.delete(
    f"/{PASSWORD}/api/admin/registration-tokens/{{token}}" if PASSWORD else "/api/admin/registration-tokens/{token}"
)
async def delete_registration_token_api(request: Request, token: str):
    """删除注册令牌(仅管理员)"""
    try:
        await auth_manager_instance.require_admin(request)

        success = await registration_token_model.delete_token(token)

        if not success:
            raise HTTPException(status_code=500, detail="删除失败")

        return JSONResponse({"status": "success", "message": "注册令牌已删除"})

    except HTTPException:
        raise
    except Exception as e:
        _raise_internal_error("DELETE_REGISTRATION_TOKEN_FAILED", e, route="delete_registration_token_api")


@app.get(f"/{PASSWORD}/api/admin/registration-tokens/history" if PASSWORD else "/api/admin/registration-tokens/history")
async def get_registration_token_history_api(request: Request):
    """获取所有注册令牌使用历史(仅管理员)"""
    try:
        await auth_manager_instance.require_admin(request)

        history = await registration_token_model.get_token_history()

        return JSONResponse({"status": "success", "data": history})

    except HTTPException:
        raise
    except Exception as e:
        _raise_internal_error("GET_REGISTRATION_TOKEN_HISTORY_FAILED", e, route="get_registration_token_history_api")


@app.get("/api/registration/validate-token")
async def validate_registration_token_api(token: str):
    """验证注册令牌是否有效(公开接口,用于注册页面检查)"""
    try:
        if not token:
            raise HTTPException(status_code=400, detail="缺少令牌参数")

        is_valid, message = await registration_token_model.validate_token(token)

        if not is_valid:
            return JSONResponse({"status": "error", "message": message}, status_code=400)

        return JSONResponse({"status": "success", "message": "令牌有效"})

    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"验证注册令牌失败: {e}")
        raise HTTPException(status_code=500, detail="验证失败") from e


@app.get(f"/{PASSWORD}/api/admin/stats" if PASSWORD else "/api/admin/stats")
async def get_admin_stats_api(request: Request):
    """获取系统统计信息(仅管理员)"""
    try:
        await auth_manager_instance.require_admin(request)

        # 用户统计（聚合查询：列表接口有 1000 上限，按行数统计会在数据量大时静默偏小）
        user_stats = await user_model.get_user_stats()
        total_users = user_stats["total"]
        admin_users = user_stats["admins"]
        total_pages_granted = user_stats["total_pages"]
        total_pages_used = user_stats["used_pages"]

        # 兑换码统计
        code_stats = await redemption_code_model.get_code_stats()
        total_codes = code_stats["total"]
        active_codes = code_stats["active"]

        return JSONResponse(
            {
                "status": "success",
                "data": {
                    "users": {
                        "total": total_users,
                        "admin": admin_users,
                    },
                    "pages": {
                        "total_granted": total_pages_granted,
                        "total_used": total_pages_used,
                    },
                    "codes": {
                        "total": total_codes,
                        "active": active_codes,
                    },
                },
            }
        )

    except HTTPException:
        raise
    except Exception as e:
        _raise_internal_error("GET_ADMIN_STATS_FAILED", e, route="get_admin_stats_api")


# 注册系统监控路由
register_system_routes(
    app=app,
    password=PASSWORD,
    get_task_manager=lambda: task_manager,
    get_auth_manager=lambda: auth_manager_instance,
)

if __name__ == "__main__":
    import argparse

    import uvicorn

    # 解析命令行参数
    parser = argparse.ArgumentParser(description="Web OCR API Server")
    # 从环境变量读取默认端口，如果没有则使用 54188
    default_port = _env_int("PORT", 54188)
    parser.add_argument(
        "--port",
        type=int,
        default=default_port,
        help=f"Port to run the server on (default: {default_port})",
    )
    parser.add_argument("--host", type=str, default="0.0.0.0", help="Host to bind the server to (default: 0.0.0.0)")
    args = parser.parse_args()

    # 自定义日志过滤器 - 过滤掉轮询请求的日志
    class PollingFilter(logging.Filter):
        def filter(self, record):
            # 过滤掉GET请求（轮询）的访问日志
            message = record.getMessage()
            # 只过滤200状态的GET请求，保留错误日志
            return not ('"GET' in message and "200" in message)

    # 配置uvicorn日志 - 确保所有日志输出到控制台
    log_config = {
        "version": 1,
        "disable_existing_loggers": False,  # 不禁用现有的loggers
        "formatters": {
            "default": {
                "format": "%(asctime)s - %(name)s - %(levelname)s - %(message)s",
            },
            "access": {
                "format": "%(asctime)s - %(levelname)s - %(message)s",
            },
        },
        "filters": {
            "polling_filter": {
                "()": PollingFilter,
            }
        },
        "handlers": {
            "default": {
                "formatter": "default",
                "class": "logging.StreamHandler",
                "stream": "ext://sys.stdout",
            },
            "access": {
                "formatter": "access",
                "class": "logging.StreamHandler",
                "stream": "ext://sys.stdout",
                "filters": ["polling_filter"],  # 为access日志添加过滤器
            },
        },
        "root": {
            "level": "INFO",  # 设置为INFO级别
            "handlers": ["default"],
        },
        "loggers": {
            "uvicorn": {"handlers": ["default"], "level": "INFO", "propagate": False},
            "uvicorn.error": {"handlers": ["default"], "level": "INFO", "propagate": False},
            "uvicorn.access": {"handlers": ["access"], "level": "INFO", "propagate": False},
            "core.page_processor": {"level": "INFO"},
            "core.task_manager": {"level": "INFO"},
            "models.database": {"level": "INFO"},
        },
    }

    # 显示启动信息
    try:
        print("\n" + "=" * 70)
        print("启动 Web OCR API 服务器")
        print("=" * 70)
        print(f"访问地址: http://{args.host}:{args.port}")
        if PASSWORD:
            print(f"受密码保护的路径: http://{args.host}:{args.port}/{PASSWORD}")
        else:
            print(f"主页: http://{args.host}:{args.port}/")
        print(f"API文档: http://{args.host}:{args.port}/docs")
        print("=" * 70 + "\n")
    except UnicodeEncodeError:
        # Windows控制台编码问题，使用ASCII字符
        print("\n" + "=" * 70)
        print("Starting Web OCR API Server")
        print("=" * 70)
        print(f"URL: http://{args.host}:{args.port}")
        if PASSWORD:
            print(f"Protected path: http://{args.host}:{args.port}/{PASSWORD}")
        else:
            print(f"Home: http://{args.host}:{args.port}/")
        print(f"API Docs: http://{args.host}:{args.port}/docs")
        print("=" * 70 + "\n")

    uvicorn.run(
        app,
        host=args.host,
        port=args.port,
        log_config=log_config,  # 使用自定义日志配置
    )
