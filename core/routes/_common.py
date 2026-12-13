"""路由层共用工具：临时文件生命周期、统一内部错误响应、任务访问守卫。

``task_basic_routes`` 与 ``task_advanced_routes`` 历史上各持一份
``_cleanup_temp_file`` / ``_write_upload_to_temp_file`` / ``_raise_internal_error``
以及三个守卫函数的副本，且副本之间已经行为分叉：

* 清理函数：basic 版静默吞掉 ``OSError``，advanced 版会记 warning；
* 同一个「任务不属于你」的语义：basic 版回 ``task not found``，
  advanced 版回 ``任务不存在``；同一个「管理器未就绪」也是中英混用。

这里合并成唯一实现，两个任务路由模块共用，顺带把错误文案统一掉
（状态码本来就一致，统一的是同一语义的文案）。

注意：上传落盘必须 ``import tempfile`` 后以属性调用。测试通过
``monkeypatch.setattr(core.routes._common.tempfile, "NamedTemporaryFile", spy)``
观察「未认证请求不落盘」，``from tempfile import NamedTemporaryFile`` 会在导入时
把引用绑死，使该补丁失效。
"""
from __future__ import annotations

import logging
import os
import tempfile
from collections.abc import Callable
from typing import Any

from fastapi import HTTPException

logger = logging.getLogger(__name__)

# 上传流式落盘分片大小：1MiB
UPLOAD_CHUNK_SIZE = 1024 * 1024

# 单个任务 ID 的最大长度。批量状态接口会把 task_id 原样回显，
# 不设上限等于允许「请求体 30KB → 响应体 30KB」的放大；UUID 只有 36 字符。
MAX_TASK_ID_LENGTH = 200

TASK_NOT_FOUND_DETAIL = "任务不存在"
TASK_MANAGER_UNAVAILABLE_DETAIL = "任务管理器未初始化"
AUTH_MANAGER_UNAVAILABLE_DETAIL = "认证管理器未初始化"
INTERNAL_ERROR_DETAIL = "internal server error"


def cleanup_temp_file(
    path: str | None,
    log: logging.Logger | None = None,
    context: str = "",
) -> None:
    """删除临时文件；文件不存在时静默，删除失败按需记 warning。"""
    if not path or not os.path.exists(path):
        return
    try:
        os.unlink(path)
    except OSError as exc:
        if log is not None:
            log.warning(
                "temp_file_cleanup_failed path=%s context=%s error=%s", path, context, exc
            )


def raise_internal_error(
    log: logging.Logger,
    code: str,
    exc: Exception,
    route: str | None = None,
    **context: Any,
) -> None:
    """记录内部异常原文（含堆栈）后抛出统一的 500。

    S-12：异常原文只进日志；响应体固定文案 + ``X-Error-Code`` 便于对日志定位。
    """
    context_str = " ".join(f"{key}={value}" for key, value in context.items() if value is not None)
    log.error(
        "task_route_failed route=%s code=%s %s error=%s",
        route or "-",
        code,
        context_str,
        exc,
        exc_info=True,
    )
    raise HTTPException(
        status_code=500,
        detail=INTERNAL_ERROR_DETAIL,
        headers={"X-Error-Code": code},
    )


async def write_upload_to_temp_file(
    upload_file: Any,
    *,
    suffix: str,
    max_file_size_mb: int,
    error_message: str,
) -> tuple[str, float]:
    """把 ``UploadFile`` 流式落盘到临时文件，返回 (路径, 大小MB)。

    超限立即 400 并删除已写入的部分；空文件同样 400。
    """
    tmp_file_path: str | None = None
    try:
        with tempfile.NamedTemporaryFile(delete=False, suffix=suffix) as tmp_file:
            tmp_file_path = tmp_file.name
            total_size = 0
            max_file_size = max_file_size_mb * 1024 * 1024

            while chunk := await upload_file.read(UPLOAD_CHUNK_SIZE):
                total_size += len(chunk)
                if total_size > max_file_size:
                    raise HTTPException(status_code=400, detail=error_message)
                tmp_file.write(chunk)

        if total_size <= 0:
            raise HTTPException(status_code=400, detail="empty file")

        return tmp_file_path, total_size / (1024 * 1024)
    except Exception:
        cleanup_temp_file(tmp_file_path)
        raise


def build_task_guards(
    *,
    get_task_manager: Callable[[], Any],
    get_auth_manager: Callable[[], Any],
):
    """构造 (require_task_manager, require_auth_manager, require_task_access)。

    ``require_task_access`` 对非属主一律回 404（而非 403），避免把
    「任务存在但不属于你」这一事实泄露给其它用户。
    """

    def require_task_manager():
        manager = get_task_manager()
        if not manager:
            raise HTTPException(status_code=503, detail=TASK_MANAGER_UNAVAILABLE_DETAIL)
        return manager

    def require_auth_manager():
        auth_manager = get_auth_manager()
        if not auth_manager:
            raise HTTPException(status_code=503, detail=AUTH_MANAGER_UNAVAILABLE_DETAIL)
        return auth_manager

    async def require_task_access(request: Any, task_id: str):
        auth_manager = require_auth_manager()
        task_manager = require_task_manager()
        user = await auth_manager.require_user(request)
        task_info = await task_manager.get_task_info(task_id)
        if not task_info:
            raise HTTPException(status_code=404, detail=TASK_NOT_FOUND_DETAIL)
        if not user.get("is_admin") and task_info.get("user_id") != user.get("id"):
            raise HTTPException(status_code=404, detail=TASK_NOT_FOUND_DETAIL)
        return user, task_info

    return require_task_manager, require_auth_manager, require_task_access
