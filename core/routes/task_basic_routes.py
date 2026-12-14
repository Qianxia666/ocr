import asyncio
import logging
from collections.abc import Callable
from typing import Any

from fastapi import APIRouter, HTTPException, Query, Request, Response, UploadFile
from fastapi.encoders import jsonable_encoder
from fastapi.responses import JSONResponse

from core.public_errors import sanitize_task_info, sanitize_task_list
from core.routes._common import build_task_guards
from core.routes._common import cleanup_temp_file as _cleanup_temp_file
from core.routes._common import raise_internal_error as _raise_internal_error
from core.routes._common import write_upload_to_temp_file as _write_upload_to_temp_file
from models.database import task_model


def register_task_basic_routes(
    app,
    *,
    password: str,
    runtime_config: Any,
    websocket_manager: Any,
    logger: logging.Logger,
    get_task_manager: Callable[[], Any],
    get_auth_manager: Callable[[], Any],
    get_client_ip: Callable[[Request], str],
    check_pdf_info: Callable[[Any], tuple[int, float]],
) -> None:
    """Register synchronous/basic task APIs."""

    router = APIRouter()
    # 与路由注册一致的前缀：带 PASSWORD 部署时响应里的 URL 也必须指向同一路径，
    # 否则前端按 url 回连会 404。
    url_prefix = f"/{password}" if password else ""

    # 三个守卫与 advanced 路由共用一套实现（文案/状态码统一），见 core/routes/_common.py
    (
        _require_task_manager,
        _require_auth_manager,
        _require_task_access,
    ) = build_task_guards(
        get_task_manager=get_task_manager,
        get_auth_manager=get_auth_manager,
    )

    @router.post(f"/{password}/process/image" if password else "/process/image")
    async def process_image_endpoint(file: UploadFile, request: Request, response: Response):
        _ = response
        task_manager = _require_task_manager()
        auth_manager = _require_auth_manager()

        if not file:
            raise HTTPException(status_code=400, detail="file missing")

        user = await auth_manager.get_current_user(request)
        if not user:
            raise HTTPException(status_code=401, detail="unauthorized")

        if not file.content_type or not file.content_type.startswith("image/"):
            raise HTTPException(status_code=400, detail="不支持的文件类型，请上传图片文件")

        tmp_file_path = None
        task_submitted = False

        # 单条原子预占：配额不足直接 403，且不产生临时文件 I/O
        quota_reserved, quota_message = await auth_manager.reserve_quota(user["id"], 1)
        if not quota_reserved:
            raise HTTPException(status_code=403, detail=f"quota exceeded: {quota_message}")

        try:
            tmp_file_path, file_size_mb = await _write_upload_to_temp_file(
                file,
                suffix=".img",
                max_file_size_mb=runtime_config.max_image_size_mb,
                error_message=f"Image file too large (max {runtime_config.max_image_size_mb}MB)",
            )
            client_ip = get_client_ip(request)

            task_id = await task_manager.submit_image_task_from_file(
                file_path=tmp_file_path,
                file_name=file.filename or "image",
                metadata={
                    "source": "sync_endpoint",
                    "sync_mode": True,
                    "file_size_mb": file_size_mb,
                    "user_id": user["id"],
                    "client_ip": client_ip,
                },
            )
            task_submitted = True
            tmp_file_path = None

            return JSONResponse(
                {
                    "status": "accepted",
                    "task_id": task_id,
                    "message": "task submitted",
                    "estimated_time": 30,
                    "websocket_url": f"{url_prefix}/ws?client_id=sync_{task_id}",
                    "status_url": f"{url_prefix}/api/tasks/{task_id}",
                    "result_url": f"{url_prefix}/api/tasks/{task_id}/result",
                }
            )
        except HTTPException:
            _cleanup_temp_file(tmp_file_path)
            if quota_reserved and not task_submitted:
                await auth_manager.user_model.refund_pages(user["id"], 1)
            raise
        except Exception as exc:
            _cleanup_temp_file(tmp_file_path)
            if quota_reserved and not task_submitted:
                await auth_manager.user_model.refund_pages(user["id"], 1)
            _raise_internal_error(
                logger,
                "TASK_BASIC_SYNC_IMAGE_FAILED",
                exc,
                route="process_image_endpoint",
                user_id=user.get("id"),
                filename=file.filename,
            )

    @router.post(f"/{password}/process/pdf" if password else "/process/pdf")
    async def process_pdf_endpoint(file: UploadFile, request: Request, response: Response):
        _ = response
        task_manager = _require_task_manager()
        auth_manager = _require_auth_manager()

        if not file:
            raise HTTPException(status_code=400, detail="file missing")

        user = await auth_manager.get_current_user(request)
        if not user:
            raise HTTPException(status_code=401, detail="unauthorized")

        tmp_file_path = None
        quota_reserved = False
        task_submitted = False
        page_count = 0
        try:
            tmp_file_path, _ = await _write_upload_to_temp_file(
                file,
                suffix=".pdf",
                max_file_size_mb=runtime_config.max_pdf_size_mb,
                error_message=f"PDF file too large (max {runtime_config.max_pdf_size_mb}MB)",
            )

            try:
                page_count, file_size_mb = await asyncio.to_thread(check_pdf_info, tmp_file_path)
            except Exception as exc:
                logger.warning("task_basic_pdf_inspection_failed filename=%s error=%s", file.filename, exc)
                _cleanup_temp_file(tmp_file_path)
                raise HTTPException(status_code=400, detail="invalid pdf") from exc

            if page_count <= 0:
                raise HTTPException(status_code=400, detail="invalid pdf")
            if page_count > runtime_config.max_pdf_pages:
                _cleanup_temp_file(tmp_file_path)
                raise HTTPException(
                    status_code=400,
                    detail=f"PDF has too many pages (max {runtime_config.max_pdf_pages})",
                )

            # 页数确定后再原子预占（page_count 依赖文件解析，无法提前）
            quota_reserved, quota_message = await auth_manager.reserve_quota(user["id"], page_count)
            if not quota_reserved:
                _cleanup_temp_file(tmp_file_path)
                raise HTTPException(status_code=403, detail=f"quota exceeded: {quota_message}")

            client_ip = get_client_ip(request)
            task_id = await task_manager.submit_pdf_task_from_file(
                file_path=tmp_file_path,
                file_name=file.filename or "document.pdf",
                metadata={
                    "source": "sync_endpoint",
                    "sync_mode": True,
                    "file_size_mb": file_size_mb,
                    "total_pages": page_count,
                    "user_id": user["id"],
                    "client_ip": client_ip,
                },
            )
            task_submitted = True
            tmp_file_path = None

            return JSONResponse(
                {
                    "status": "accepted",
                    "task_id": task_id,
                    "message": "task submitted",
                    "total_pages": page_count,
                    "file_size_mb": f"{file_size_mb:.2f}",
                    "estimated_time": page_count * 3,
                    "websocket_url": f"{url_prefix}/ws?client_id=sync_{task_id}",
                    "status_url": f"{url_prefix}/api/tasks/{task_id}",
                    "result_url": f"{url_prefix}/api/tasks/{task_id}/result",
                }
            )
        except HTTPException:
            _cleanup_temp_file(tmp_file_path)
            if quota_reserved and not task_submitted:
                await auth_manager.user_model.refund_pages(user["id"], page_count)
            raise
        except Exception as exc:
            _cleanup_temp_file(tmp_file_path)
            if quota_reserved and not task_submitted:
                await auth_manager.user_model.refund_pages(user["id"], page_count)
            _raise_internal_error(
                logger,
                "TASK_BASIC_SYNC_PDF_FAILED",
                exc,
                route="process_pdf_endpoint",
                user_id=user.get("id"),
                filename=file.filename,
            )

    @router.post(f"/{password}/api/tasks/image" if password else "/api/tasks/image")
    async def submit_image_task_api(file: UploadFile, request: Request):
        task_manager = _require_task_manager()
        auth_manager = _require_auth_manager()
        if not file:
            raise HTTPException(status_code=400, detail="file missing")
        user = await auth_manager.require_user(request)

        # 与 /process/image 一致：先拦非图片，避免把任意文件写盘并计入一次 OCR 任务
        if not file.content_type or not file.content_type.startswith("image/"):
            raise HTTPException(status_code=400, detail="不支持的文件类型，请上传图片文件")

        tmp_file_path = None
        task_submitted = False
        # 单条原子预占，替代「check_quota + 之后 deduct_quota」两步
        quota_reserved, quota_message = await auth_manager.reserve_quota(user["id"], 1)
        if not quota_reserved:
            raise HTTPException(status_code=403, detail=f"quota exceeded: {quota_message}")
        try:
            tmp_file_path, file_size_mb = await _write_upload_to_temp_file(
                file,
                suffix=".img",
                max_file_size_mb=runtime_config.max_image_size_mb,
                error_message=f"Image file too large (max {runtime_config.max_image_size_mb}MB)",
            )
            task_id = await task_manager.submit_image_task_from_file(
                file_path=tmp_file_path,
                file_name=file.filename or "image",
                metadata={
                    "source": "api",
                    "user_id": user["id"],
                    "client_ip": get_client_ip(request),
                    "file_size_mb": file_size_mb,
                },
            )
            task_submitted = True
            tmp_file_path = None
            return JSONResponse({"status": "success", "task_id": task_id, "message": "task submitted"})
        except HTTPException:
            _cleanup_temp_file(tmp_file_path)
            if quota_reserved and not task_submitted:
                await auth_manager.user_model.refund_pages(user["id"], 1)
            raise
        except Exception as exc:
            _cleanup_temp_file(tmp_file_path)
            if quota_reserved and not task_submitted:
                await auth_manager.user_model.refund_pages(user["id"], 1)
            _raise_internal_error(
                logger,
                "TASK_BASIC_IMAGE_SUBMIT_FAILED",
                exc,
                route="submit_image_task_api",
                user_id=user.get("id"),
                filename=file.filename,
            )

    @router.post(f"/{password}/api/tasks/pdf" if password else "/api/tasks/pdf")
    async def submit_pdf_task_api(file: UploadFile, request: Request):
        task_manager = _require_task_manager()
        auth_manager = _require_auth_manager()
        if not file:
            raise HTTPException(status_code=400, detail="file missing")

        # 先鉴权再落盘：未登录请求不应消耗磁盘 I/O 与 PDF 解析 CPU
        user = await auth_manager.require_user(request)

        tmp_file_path = None
        quota_reserved = False
        task_submitted = False
        page_count = 0
        try:
            tmp_file_path, file_size_mb = await _write_upload_to_temp_file(
                file,
                suffix=".pdf",
                max_file_size_mb=runtime_config.max_pdf_size_mb,
                error_message=f"PDF file too large (max {runtime_config.max_pdf_size_mb}MB)",
            )

            try:
                page_count, _ = await asyncio.to_thread(check_pdf_info, tmp_file_path)
            except Exception as exc:
                logger.warning("task_basic_pdf_api_inspection_failed filename=%s error=%s", file.filename, exc)
                raise HTTPException(status_code=400, detail="invalid pdf") from exc
            if page_count <= 0:
                raise HTTPException(status_code=400, detail="invalid pdf")
            if page_count > runtime_config.max_pdf_pages:
                _cleanup_temp_file(tmp_file_path)
                raise HTTPException(
                    status_code=400,
                    detail=f"PDF has too many pages (max {runtime_config.max_pdf_pages})",
                )

            # 页数确定后再原子预占
            quota_reserved, quota_message = await auth_manager.reserve_quota(user["id"], page_count)
            if not quota_reserved:
                raise HTTPException(status_code=403, detail=f"quota exceeded: {quota_message}")

            task_id = await task_manager.submit_pdf_task_from_file(
                file_path=tmp_file_path,
                file_name=file.filename or "document.pdf",
                metadata={
                    "source": "api",
                    "user_id": user["id"],
                    "client_ip": get_client_ip(request),
                    "file_size_mb": file_size_mb,
                    "total_pages": page_count,
                },
            )
            task_submitted = True
            tmp_file_path = None
            return JSONResponse({"status": "success", "task_id": task_id, "message": "task submitted"})
        except HTTPException:
            _cleanup_temp_file(tmp_file_path)
            if quota_reserved and not task_submitted:
                await auth_manager.user_model.refund_pages(user["id"], page_count)
            raise
        except Exception as exc:
            _cleanup_temp_file(tmp_file_path)
            if quota_reserved and not task_submitted:
                await auth_manager.user_model.refund_pages(user["id"], page_count)
            _raise_internal_error(
                logger,
                "TASK_BASIC_PDF_SUBMIT_FAILED",
                exc,
                route="submit_pdf_task_api",
                user_id=user.get("id"),
                filename=file.filename,
            )

    @router.get(f"/{password}/api/tasks/{{task_id}}" if password else "/api/tasks/{task_id}")
    async def get_task_info_api(task_id: str, request: Request):
        try:
            user, task_info = await _require_task_access(request, task_id)
            # S-12：内部异常文本只进日志，响应体回固定文案
            safe_task_info = sanitize_task_info(task_info, logger, route="get_task_info_api", user_id=user.get("id"))
            return JSONResponse({"status": "success", "data": safe_task_info})
        except HTTPException:
            raise
        except Exception as exc:
            _raise_internal_error(logger, "TASK_BASIC_INFO_FAILED", exc, task_id=task_id)

    @router.get(f"/{password}/api/tasks/{{task_id}}/result" if password else "/api/tasks/{task_id}/result")
    async def get_task_result_api(task_id: str, request: Request):
        try:
            user, _ = await _require_task_access(request, task_id)
            task_manager = _require_task_manager()
            task_result = await task_manager.get_task_result(task_id)
            if not task_result:
                raise HTTPException(status_code=404, detail="task not found")

            # S-12：内部异常文本只进日志，响应体回固定文案
            safe_task_result = sanitize_task_info(
                task_result, logger, route="get_task_result_api", user_id=user.get("id")
            )
            return JSONResponse({"status": "success", "data": safe_task_result})
        except HTTPException:
            raise
        except Exception as exc:
            _raise_internal_error(logger, "TASK_BASIC_RESULT_FAILED", exc, task_id=task_id)

    @router.get(f"/{password}/api/tasks" if password else "/api/tasks")
    async def get_tasks_list_api(
        request: Request,
        status: str | None = Query(None, description="task status filter"),
        limit: int = Query(100, ge=1, le=1000, description="result limit"),
        offset: int = Query(0, ge=0, description="result offset"),
    ):
        _require_task_manager()
        auth_manager = _require_auth_manager()
        # 错误分支要读 user["id"]；require_user 抛非 HTTPException 时 user 仍未绑定，
        # 预置 None 可避免「异常处理器自己抛 NameError」把 401/500 变成 500。
        user: dict | None = None

        try:
            user = await auth_manager.require_user(request)
            tasks = await task_model.get_recent_tasks(limit=limit, offset=offset, user_id=user["id"], status=status)
            # S-12：内部异常文本只进日志，响应体回固定文案
            safe_tasks = sanitize_task_list(tasks, logger, route="get_tasks_list_api", user_id=user.get("id"))
            return JSONResponse({"status": "success", "data": safe_tasks})
        except HTTPException:
            raise
        except Exception as exc:
            _raise_internal_error(
                logger,
                "TASK_BASIC_LIST_FAILED",
                exc,
                route="get_tasks_list_api",
                user_id=(user or {}).get("id"),
                limit=limit,
                offset=offset,
            )

    @router.get(f"/{password}/api/system/stats" if password else "/api/system/stats")
    async def get_system_stats_api(request: Request):
        task_manager = _require_task_manager()
        auth_manager = _require_auth_manager()
        try:
            await auth_manager.require_admin(request)
            stats = await task_manager.get_system_stats()
            websocket_stats = websocket_manager.get_connection_stats() if websocket_manager else {}
            return JSONResponse(
                content=jsonable_encoder(
                    {
                        "status": "success",
                        "data": {"task_system": stats, "websocket": websocket_stats},
                    }
                )
            )
        except HTTPException:
            raise
        except Exception as exc:
            _raise_internal_error(logger, "TASK_BASIC_SYSTEM_STATS_FAILED", exc)

    app.include_router(router)
