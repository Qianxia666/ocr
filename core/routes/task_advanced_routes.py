from __future__ import annotations

import asyncio
import json
import logging
import re
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any

from fastapi import APIRouter, HTTPException, Query, Request, Response, UploadFile
from fastapi.responses import JSONResponse

from core.public_errors import (
    public_task_error,
    sanitize_task_info,
    truncate_error_detail,
)
from core.routes._common import MAX_TASK_ID_LENGTH, build_task_guards
from core.routes._common import cleanup_temp_file as _cleanup_temp_file
from core.routes._common import raise_internal_error as _raise_internal_error
from core.routes._common import write_upload_to_temp_file as _write_upload_to_temp_file
from models.database import page_result_model, task_model

# 批量上传的文件数上限（与错误文案共用同一个来源，避免两处各写一个 20）
MAX_BATCH_FILES = 20
# 批量状态查询的任务数上限
MAX_BATCH_STATUS_TASKS = 50
# 下载文件名里只允许安全字符：task_id 来自 URL 路径，直接拼进
# Content-Disposition 会带来 CRLF/引号破坏头部的风险
_UNSAFE_FILENAME_CHARS = re.compile(r"[^A-Za-z0-9_.-]")


# 批量接口允许逐条回显的 HTTP 状态码：仅限业务语义的 4xx（参数/鉴权/配额/超限）。
# 5xx 或非字符串 detail 一律降级为固定文案，防止内部异常文本随批量结果下发。
_BATCH_ITEM_SAFE_STATUS = frozenset({400, 403, 413, 422})


def _safe_batch_item_error(
    exc: HTTPException, filename: str | None, logger: logging.Logger, user_id: str | None = None
) -> str:
    """S-12: 批量任务单文件失败文案，内部异常文本只进日志。"""
    detail = exc.detail
    if exc.status_code in _BATCH_ITEM_SAFE_STATUS and isinstance(detail, str) and 0 < len(detail) <= 200:
        return detail
    logger.error(
        "batch_task_item_internal_error route=submit_batch_tasks user_id=%s filename=%s status=%s detail=%r",
        user_id,
        filename,
        exc.status_code,
        detail,
        exc_info=True,
    )
    return "文件处理失败"


def _calculate_page_statistics(pages: list[dict[str, Any]]) -> dict[str, Any]:
    stats = {
        "total_pages": len(pages),
        "completed_pages": 0,
        "failed_pages": 0,
        "cancelled_pages": 0,
        "pending_pages": 0,
        "processing_pages": 0,
        "average_processing_time": 0,
        "total_content_length": 0,
        "success_rate": 0,
    }

    if not pages:
        return stats

    total_processing_time = 0.0
    processing_time_count = 0

    for page in pages:
        status = page.get("status", "pending")

        if status == "completed":
            stats["completed_pages"] += 1
            content_length = page.get("content_length", 0) or 0
            if isinstance(content_length, (int, float)):
                stats["total_content_length"] += content_length
        elif status == "failed":
            stats["failed_pages"] += 1
        elif status == "processing":
            stats["processing_pages"] += 1
        elif status == "cancelled":
            stats["cancelled_pages"] += 1
        else:
            stats["pending_pages"] += 1

        processing_time = page.get("processing_time")
        if isinstance(processing_time, (int, float)) and processing_time > 0:
            total_processing_time += processing_time
            processing_time_count += 1

    if processing_time_count > 0:
        stats["average_processing_time"] = total_processing_time / processing_time_count

    if stats["total_pages"] > 0:
        stats["success_rate"] = (stats["completed_pages"] / stats["total_pages"]) * 100

    return stats


def register_task_advanced_routes(
    app,
    *,
    password: str,
    runtime_config: Any,
    logger: logging.Logger,
    get_task_manager: Callable[[], Any],
    get_auth_manager: Callable[[], Any],
    get_client_ip: Callable[[Request], str],
    check_pdf_info: Callable[[Any], tuple[int, float]],
) -> None:
    """Register advanced task APIs including batch, export and admin task management."""

    router = APIRouter()
    # 与路由注册一致的前缀：带 PASSWORD 部署时响应里的 URL 也必须指向同一路径，
    # 否则前端按 url 回连会 404。与 task_basic_routes.py 保持一致。
    url_prefix = f"/{password}" if password else ""

    # 三个守卫与 basic 路由共用一套实现（文案/状态码统一），见 core/routes/_common.py
    (
        _require_task_manager,
        _require_auth_manager,
        _require_task_access,
    ) = build_task_guards(
        get_task_manager=get_task_manager,
        get_auth_manager=get_auth_manager,
    )

    async def _inspect_pdf_source(pdf_source: Any) -> tuple[int, float]:
        return await asyncio.to_thread(check_pdf_info, pdf_source)

    @router.get(f"/{password}/api/admin/tasks/list" if password else "/api/admin/tasks/list")
    async def list_all_tasks_api(
        request: Request,
        page: int = Query(1, ge=1),
        page_size: int = Query(100, ge=1, le=1000),
        user_id: str | None = Query(None),
        search: str | None = Query(None),
        status: str | None = Query(None, pattern="^(pending|processing|completed|failed|cancelled)$"),
    ):
        auth_manager = _require_auth_manager()
        try:
            await auth_manager.require_admin(request)

            offset = (page - 1) * page_size
            tasks = await task_model.get_all_tasks_with_users(
                limit=page_size,
                offset=offset,
                user_id_filter=user_id,
                search_query=search,
                status=status,
            )
            total = await task_model.count_tasks(user_id_filter=user_id, search_query=search, status=status)

            # 与 get_task_content_api 口径一致：管理员保留诊断信息但统一切断，
            # 避免整段可能含内部路径/上游原文的错误文本随列表下发。
            for task in tasks:
                task["error_message"] = truncate_error_detail(task.get("error_message"))

            return JSONResponse(
                {
                    "status": "success",
                    "data": tasks,
                    "total": total,
                    "page": page,
                    "page_size": page_size,
                    "total_pages": (total + page_size - 1) // page_size,
                }
            )
        except HTTPException:
            raise
        except Exception as exc:
            _raise_internal_error(
                logger,
                "TASK_ADMIN_LIST_FAILED",
                exc,
                route="list_all_tasks_api",
                page=page,
                page_size=page_size,
                user_id=user_id,
            )

    @router.get(f"/{password}/api/admin/tasks/stats" if password else "/api/admin/tasks/stats")
    async def get_tasks_stats_api(request: Request, user_id: str | None = Query(None)):
        auth_manager = _require_auth_manager()
        try:
            await auth_manager.require_admin(request)

            stats = await task_model.get_task_stats_by_user(user_id=user_id)
            return JSONResponse({"status": "success", "data": stats})
        except HTTPException:
            raise
        except Exception as exc:
            _raise_internal_error(logger, "TASK_ADMIN_STATS_FAILED", exc, route="get_tasks_stats_api", user_id=user_id)

    @router.post(f"/{password}/api/admin/tasks/{{task_id}}/cancel" if password else "/api/admin/tasks/{task_id}/cancel")
    async def cancel_task_api(request: Request, task_id: str):
        auth_manager = _require_auth_manager()
        task_manager = _require_task_manager()
        try:
            await auth_manager.require_admin(request)
            success, message = await task_manager.cancel_task(task_id, reason="管理员手动停止")
            return JSONResponse({"status": "success" if success else "error", "message": message})
        except HTTPException:
            raise
        except Exception as exc:
            _raise_internal_error(logger, "TASK_ADMIN_CANCEL_FAILED", exc, route="cancel_task_api", task_id=task_id)

    @router.get(
        f"/{password}/api/admin/tasks/{{task_id}}/content" if password else "/api/admin/tasks/{task_id}/content"
    )
    async def get_task_content_api(request: Request, task_id: str):
        auth_manager = _require_auth_manager()
        try:
            await auth_manager.require_admin(request)

            task = await task_model.get_task(task_id)
            if not task:
                raise HTTPException(status_code=404, detail="任务不存在")

            page_results = await page_result_model.get_task_page_results(task_id)
            content_data = {
                "task_id": task_id,
                "file_name": task.get("file_name"),
                "status": task.get("status"),
                "total_pages": task.get("total_pages", 0),
                "processed_pages": task.get("processed_pages", 0),
                "created_at": task.get("created_at"),
                "pages": [
                    {
                        "page_number": page.get("page_number"),
                        "status": page.get("status"),
                        "content": page.get("content", ""),
                        # 管理员接口：保留诊断价值但截断，避免整段内部文本下发
                        "error_message": truncate_error_detail(page.get("error_message")),
                    }
                    for page in page_results
                ],
            }

            return JSONResponse({"status": "success", "data": content_data})
        except HTTPException:
            raise
        except Exception as exc:
            _raise_internal_error(
                logger,
                "TASK_ADMIN_CONTENT_FAILED",
                exc,
                route="get_task_content_api",
                task_id=task_id,
            )

    @router.post(f"/{password}/api/async/image" if password else "/api/async/image")
    async def submit_async_image_task(file: UploadFile, request: Request):
        task_manager = _require_task_manager()
        auth_manager = _require_auth_manager()
        user = await auth_manager.require_user(request)
        if not file:
            raise HTTPException(status_code=400, detail="未收到文件")
        if not file.content_type or not file.content_type.startswith("image/"):
            raise HTTPException(status_code=400, detail="不支持的文件类型，请上传图片文件")

        tmp_file_path: str | None = None
        quota_reserved = False
        task_submitted = False
        try:
            tmp_file_path, file_size_mb = await _write_upload_to_temp_file(
                file,
                suffix=".img",
                max_file_size_mb=runtime_config.max_image_size_mb,
                error_message=f"文件过大，最大支持{runtime_config.max_image_size_mb}MB",
            )
            # 单条原子预占：取代 check_quota + deduct_quota 的两步写法
            quota_reserved, quota_message = await auth_manager.reserve_quota(user["id"], 1)
            if not quota_reserved:
                raise HTTPException(status_code=403, detail=f"quota exceeded: {quota_message}")
            client_ip = get_client_ip(request)
            task_id = await task_manager.submit_image_task_from_file(
                file_path=tmp_file_path,
                file_name=file.filename or "image",
                metadata={
                    "source": "async_api",
                    "user_id": user["id"],
                    "file_type": file.content_type,
                    "original_filename": file.filename,
                    "file_size_mb": file_size_mb,
                    "client_ip": client_ip,
                },
            )
            task_submitted = True
            tmp_file_path = None

            return JSONResponse(
                {
                    "status": "success",
                    "task_id": task_id,
                    "message": "图片任务已提交",
                    "estimated_time": 30,
                    "endpoints": {
                        "status": f"{url_prefix}/api/tasks/{task_id}",
                        "result": f"{url_prefix}/api/tasks/{task_id}/result",
                        "cancel": f"{url_prefix}/api/tasks/{task_id}",
                        "websocket": f"{url_prefix}/ws",
                    },
                }
            )
        except HTTPException:
            _cleanup_temp_file(tmp_file_path, logger, "submit_async_image_task")
            if quota_reserved and not task_submitted:
                await auth_manager.user_model.refund_pages(user["id"], 1)
            raise
        except Exception as exc:
            _cleanup_temp_file(tmp_file_path, logger, "submit_async_image_task")
            if quota_reserved and not task_submitted:
                await auth_manager.user_model.refund_pages(user["id"], 1)
            _raise_internal_error(
                logger,
                "TASK_ASYNC_IMAGE_SUBMIT_FAILED",
                exc,
                route="submit_async_image_task",
                user_id=user.get("id"),
                filename=file.filename,
            )

    @router.post(f"/{password}/api/async/pdf" if password else "/api/async/pdf")
    async def submit_async_pdf_task(file: UploadFile, request: Request):
        task_manager = _require_task_manager()
        auth_manager = _require_auth_manager()
        user = await auth_manager.require_user(request)
        if not file:
            raise HTTPException(status_code=400, detail="未收到文件")
        if file.content_type != "application/pdf":
            raise HTTPException(status_code=400, detail="不支持的文件类型，请上传PDF文件")

        tmp_file_path: str | None = None
        quota_reserved = False
        task_submitted = False
        page_count = 0
        try:
            tmp_file_path, file_size_mb = await _write_upload_to_temp_file(
                file,
                suffix=".pdf",
                max_file_size_mb=runtime_config.max_pdf_size_mb,
                error_message=f"文件过大，最大支持{runtime_config.max_pdf_size_mb}MB",
            )
            try:
                page_count, _ = await _inspect_pdf_source(tmp_file_path)
            except Exception as exc:
                logger.warning("async_pdf_inspection_failed filename=%s error=%s", file.filename, exc)
                raise HTTPException(status_code=400, detail="PDF文件格式错误或损坏") from exc

            if page_count <= 0:
                raise HTTPException(status_code=400, detail="PDF文件没有可处理页面")
            if page_count > runtime_config.max_pdf_pages:
                raise HTTPException(status_code=400, detail=f"PDF页数过多，最大支持{runtime_config.max_pdf_pages}页")

            quota_reserved, quota_message = await auth_manager.reserve_quota(user["id"], page_count)
            if not quota_reserved:
                raise HTTPException(status_code=403, detail=f"quota exceeded: {quota_message}")

            client_ip = get_client_ip(request)
            task_id = await task_manager.submit_pdf_task_from_file(
                file_path=tmp_file_path,
                file_name=file.filename or "document.pdf",
                metadata={
                    "source": "async_api",
                    "user_id": user["id"],
                    "file_type": file.content_type,
                    "original_filename": file.filename,
                    "file_size_mb": file_size_mb,
                    "total_pages": page_count,
                    "client_ip": client_ip,
                },
            )
            task_submitted = True
            tmp_file_path = None

            return JSONResponse(
                {
                    "status": "success",
                    "task_id": task_id,
                    "message": "PDF任务已提交",
                    "total_pages": page_count,
                    "file_size_mb": f"{file_size_mb:.2f}",
                    "estimated_time": page_count * 3,
                    "endpoints": {
                        "status": f"{url_prefix}/api/tasks/{task_id}",
                        "result": f"{url_prefix}/api/tasks/{task_id}/result",
                        "cancel": f"{url_prefix}/api/tasks/{task_id}",
                        "websocket": f"{url_prefix}/ws",
                    },
                }
            )
        except HTTPException:
            _cleanup_temp_file(tmp_file_path, logger, "submit_async_pdf_task")
            if quota_reserved and not task_submitted:
                await auth_manager.user_model.refund_pages(user["id"], page_count)
            raise
        except Exception as exc:
            _cleanup_temp_file(tmp_file_path, logger, "submit_async_pdf_task")
            if quota_reserved and not task_submitted:
                await auth_manager.user_model.refund_pages(user["id"], page_count)
            _raise_internal_error(
                logger,
                "TASK_ASYNC_PDF_SUBMIT_FAILED",
                exc,
                route="submit_async_pdf_task",
                user_id=user.get("id"),
                filename=file.filename,
            )

    @router.post(f"/{password}/api/async/batch" if password else "/api/async/batch")
    async def submit_batch_tasks(files: list[UploadFile], request: Request):
        task_manager = _require_task_manager()
        auth_manager = _require_auth_manager()
        user = await auth_manager.require_user(request)
        if not files:
            raise HTTPException(status_code=400, detail="未收到文件")
        if len(files) > MAX_BATCH_FILES:
            raise HTTPException(status_code=400, detail=f"批量上传最多支持{MAX_BATCH_FILES}个文件")

        try:
            client_ip = get_client_ip(request)
            submitted_tasks = []
            failed_files = []

            for file in files:
                tmp_file_path: str | None = None
                reserved_pages = 0
                task_submitted = False
                try:
                    if file.content_type and file.content_type.startswith("image/"):
                        tmp_file_path, file_size_mb = await _write_upload_to_temp_file(
                            file,
                            suffix=".img",
                            max_file_size_mb=runtime_config.max_image_size_mb,
                            error_message=f"图片文件过大(最大{runtime_config.max_image_size_mb}MB)",
                        )
                        quota_ok, quota_message = await auth_manager.reserve_quota(user["id"], 1)
                        if not quota_ok:
                            raise HTTPException(status_code=403, detail=f"quota exceeded: {quota_message}")
                        reserved_pages = 1
                        task_id = await task_manager.submit_image_task_from_file(
                            file_path=tmp_file_path,
                            file_name=file.filename or "image",
                            priority=1,
                            metadata={
                                "source": "batch_api",
                                "user_id": user["id"],
                                "file_type": file.content_type,
                                "original_filename": file.filename,
                                "file_size_mb": file_size_mb,
                                "client_ip": client_ip,
                            },
                        )
                        task_submitted = True
                        submitted_tasks.append(
                            {
                                "task_id": task_id,
                                "filename": file.filename,
                                "type": "image",
                                "estimated_time": 30,
                            }
                        )
                        tmp_file_path = None
                    elif file.content_type == "application/pdf":
                        tmp_file_path, file_size_mb = await _write_upload_to_temp_file(
                            file,
                            suffix=".pdf",
                            max_file_size_mb=runtime_config.max_pdf_size_mb,
                            error_message=f"PDF文件过大(最大{runtime_config.max_pdf_size_mb}MB)",
                        )
                        page_count, _ = await _inspect_pdf_source(tmp_file_path)
                        if page_count <= 0:
                            failed_files.append({"filename": file.filename, "error": "PDF文件没有可处理页面"})
                            continue
                        if page_count > runtime_config.max_pdf_pages:
                            failed_files.append(
                                {
                                    "filename": file.filename,
                                    "error": f"PDF页数过多(最大{runtime_config.max_pdf_pages}页)",
                                }
                            )
                            continue

                        quota_ok, quota_message = await auth_manager.reserve_quota(user["id"], page_count)
                        if not quota_ok:
                            raise HTTPException(status_code=403, detail=f"quota exceeded: {quota_message}")
                        reserved_pages = page_count

                        task_id = await task_manager.submit_pdf_task_from_file(
                            file_path=tmp_file_path,
                            file_name=file.filename or "document.pdf",
                            priority=1,
                            metadata={
                                "source": "batch_api",
                                "user_id": user["id"],
                                "file_type": file.content_type,
                                "original_filename": file.filename,
                                "file_size_mb": file_size_mb,
                                "total_pages": page_count,
                                "client_ip": client_ip,
                            },
                        )
                        task_submitted = True
                        submitted_tasks.append(
                            {
                                "task_id": task_id,
                                "filename": file.filename,
                                "type": "pdf",
                                "total_pages": page_count,
                                "estimated_time": page_count * 3,
                            }
                        )
                        tmp_file_path = None
                    else:
                        failed_files.append({"filename": file.filename, "error": "不支持的文件类型"})
                except HTTPException as exc:
                    failed_files.append(
                        {
                            "filename": file.filename,
                            "error": _safe_batch_item_error(exc, file.filename, logger, user.get("id")),
                        }
                    )
                except Exception as exc:
                    failed_files.append({"filename": file.filename, "error": "文件处理失败"})
                    logger.warning(
                        "batch_task_item_failed route=submit_batch_tasks user_id=%s filename=%s error=%s",
                        user.get("id"),
                        file.filename,
                        exc,
                        exc_info=True,
                    )
                finally:
                    _cleanup_temp_file(tmp_file_path, logger, "submit_batch_tasks")
                    if reserved_pages and not task_submitted:
                        await auth_manager.user_model.refund_pages(user["id"], reserved_pages)

            total_estimated_time = sum(task.get("estimated_time", 0) for task in submitted_tasks)
            return JSONResponse(
                {
                    "status": "success",
                    "message": f"批量任务提交完成，成功: {len(submitted_tasks)}, 失败: {len(failed_files)}",
                    "submitted_tasks": submitted_tasks,
                    "failed_files": failed_files,
                    "total_tasks": len(submitted_tasks),
                    "total_estimated_time": total_estimated_time,
                    "endpoints": {
                        "batch_status": f"{url_prefix}/api/tasks/batch/status",
                        "websocket": f"{url_prefix}/ws",
                    },
                }
            )
        except HTTPException:
            raise
        except Exception as exc:
            _raise_internal_error(
                logger,
                "TASK_BATCH_SUBMIT_FAILED",
                exc,
                route="submit_batch_tasks",
                user_id=user.get("id"),
                files_count=len(files),
            )

    @router.post(f"/{password}/api/tasks/batch/status" if password else "/api/tasks/batch/status")
    async def get_batch_tasks_status(task_ids: dict, request: Request):
        task_manager = _require_task_manager()
        auth_manager = _require_auth_manager()
        user = await auth_manager.require_user(request)
        task_id_list = task_ids.get("task_ids", [])
        if not isinstance(task_id_list, list) or any(
            not isinstance(task_id, str) or not task_id.strip() for task_id in task_id_list
        ):
            raise HTTPException(status_code=400, detail="task_ids必须是非空字符串数组")
        if not task_id_list:
            raise HTTPException(status_code=400, detail="未提供任务ID")
        if len(task_id_list) > MAX_BATCH_STATUS_TASKS:
            raise HTTPException(status_code=400, detail=f"批量查询最多支持{MAX_BATCH_STATUS_TASKS}个任务")
        # task_id 会原样回显进响应，限制长度避免「请求体放大成响应体」；
        # 顺手去掉首尾空白，避免 " abc " 与 "abc" 命中两份缓存/两次查询。
        if any(len(task_id) > MAX_TASK_ID_LENGTH for task_id in task_id_list):
            raise HTTPException(status_code=400, detail="task_id过长")
        task_id_list = [task_id.strip() for task_id in task_id_list]

        try:
            tasks_status = []
            for task_id in task_id_list:
                try:
                    task_info = await task_manager.get_task_info(task_id)
                    if task_info and (user.get("is_admin") or task_info.get("user_id") == user.get("id")):
                        tasks_status.append(
                            {
                                "task_id": task_id,
                                "status": task_info["status"],
                                "progress": task_info.get("progress", 0),
                                "created_at": task_info["created_at"],
                                "completed_at": task_info.get("completed_at"),
                                # S-12：内部异常文本只进日志
                                "error_message": public_task_error(
                                    task_info.get("status"),
                                    task_info.get("error_message"),
                                    logger,
                                    task_id=task_id,
                                    user_id=user.get("id"),
                                    route="get_batch_tasks_status",
                                ),
                            }
                        )
                    else:
                        tasks_status.append({"task_id": task_id, "status": "not_found", "error_message": "任务不存在"})
                except Exception as exc:
                    logger.warning("batch_status_item_failed task_id=%s error=%s", task_id, exc)
                    tasks_status.append({"task_id": task_id, "status": "error", "error_message": "任务状态查询失败"})

            status_counts: dict[str, int] = {}
            for task in tasks_status:
                status = task["status"]
                status_counts[status] = status_counts.get(status, 0) + 1

            return JSONResponse(
                {
                    "status": "success",
                    "tasks": tasks_status,
                    "summary": {"total_tasks": len(tasks_status), "status_counts": status_counts},
                }
            )
        except HTTPException:
            raise
        except Exception as exc:
            _raise_internal_error(
                logger,
                "TASK_BATCH_STATUS_FAILED",
                exc,
                route="get_batch_tasks_status",
                user_id=user.get("id"),
                task_count=len(task_id_list),
            )

    @router.get(f"/{password}/api/tasks/{{task_id}}/pages" if password else "/api/tasks/{task_id}/pages")
    async def get_task_pages_api(task_id: str, request: Request):
        task_manager = _require_task_manager()
        try:
            # _require_task_access 也会访问数据库（get_task_info），必须放进 try，
            # 否则 sqlite 异常会绕过统一 500 处理（无 X-Error-Code、无上下文日志）。
            await _require_task_access(request, task_id)
            # 任务存在即可返回：尚未产生页结果（排队中/刚开始）不是 404，
            # 调用方应拿到「0 页」而不是「任务不存在」。
            pages = await task_manager.get_task_pages(task_id)

            # S-12：页面级内部异常文本只进日志
            safe_pages = [
                sanitize_task_info(page, logger, route="get_task_pages_api", task_id=task_id) for page in pages
            ]
            return JSONResponse(
                {
                    "status": "success",
                    "data": {
                        "task_id": task_id,
                        "pages": safe_pages,
                        "total_pages": len(safe_pages),
                        "page_statistics": _calculate_page_statistics(safe_pages),
                    },
                }
            )
        except HTTPException:
            raise
        except Exception as exc:
            _raise_internal_error(logger, "TASK_PAGES_FAILED", exc, route="get_task_pages_api", task_id=task_id)

    @router.get(
        f"/{password}/api/tasks/{{task_id}}/pages/{{page_num}}" if password else "/api/tasks/{task_id}/pages/{page_num}"
    )
    async def get_task_page_api(task_id: str, page_num: int, request: Request):
        task_manager = _require_task_manager()
        if page_num < 1:
            raise HTTPException(status_code=400, detail="页码必须大于0")

        try:
            _, task_info = await _require_task_access(request, task_id)
            page_result = await task_manager.get_task_page(task_id, page_num)
            if not page_result:
                if page_num > task_info.get("total_pages", 0):
                    raise HTTPException(status_code=404, detail="页码超出范围")
                raise HTTPException(status_code=404, detail="页面结果不存在")

            # S-12：页面级内部异常文本只进日志
            safe_page_result = sanitize_task_info(page_result, logger, route="get_task_page_api", task_id=task_id)
            return JSONResponse(
                {
                    "status": "success",
                    "data": {
                        "task_id": task_id,
                        "page_number": page_num,
                        "page_result": safe_page_result,
                    },
                }
            )
        except HTTPException:
            raise
        except Exception as exc:
            _raise_internal_error(
                logger,
                "TASK_PAGE_FAILED",
                exc,
                route="get_task_page_api",
                task_id=task_id,
                page_num=page_num,
            )

    @router.get(f"/{password}/api/tasks/{{task_id}}/progress" if password else "/api/tasks/{task_id}/progress")
    async def get_task_progress_detail_api(task_id: str, request: Request):
        task_manager = _require_task_manager()
        try:
            await _require_task_access(request, task_id)
            progress_detail = await task_manager.get_task_progress_detail(task_id)
            if not progress_detail:
                raise HTTPException(status_code=404, detail="任务不存在")
            return JSONResponse({"status": "success", "data": progress_detail})
        except HTTPException:
            raise
        except Exception as exc:
            _raise_internal_error(
                logger,
                "TASK_PROGRESS_FAILED",
                exc,
                route="get_task_progress_detail_api",
                task_id=task_id,
            )

    @router.get(f"/{password}/api/tasks/{{task_id}}/batches" if password else "/api/tasks/{task_id}/batches")
    async def get_task_batches_api(task_id: str, request: Request):
        task_manager = _require_task_manager()
        try:
            await _require_task_access(request, task_id)
            progress_detail = await task_manager.get_task_progress_detail(task_id)
            if not progress_detail:
                raise HTTPException(status_code=404, detail="任务不存在")

            batches = progress_detail.get("batches", [])
            return JSONResponse(
                {
                    "status": "success",
                    "data": {"task_id": task_id, "batches": batches, "total_batches": len(batches)},
                }
            )
        except HTTPException:
            raise
        except Exception as exc:
            _raise_internal_error(logger, "TASK_BATCHES_FAILED", exc, route="get_task_batches_api", task_id=task_id)

    @router.get(f"/{password}/api/tasks/{{task_id}}/export" if password else "/api/tasks/{task_id}/export")
    async def export_task_result_api(
        task_id: str,
        request: Request,
        format: str = Query("json", description="导出格式: json, txt, md"),
    ):
        task_manager = _require_task_manager()
        if format not in ("json", "txt", "md"):
            raise HTTPException(status_code=400, detail="不支持的导出格式，支持: json, txt, md")

        try:
            # 归属校验与 format 校验同样会触库/依赖参数，统一放进 try，
            # 保证 500 走统一文案（X-Error-Code）而不是裸异常
            user, _ = await _require_task_access(request, task_id)
            task_result = await task_manager.get_task_result(task_id)
            if not task_result:
                raise HTTPException(status_code=404, detail="任务不存在")
            if task_result.get("status") != "completed":
                raise HTTPException(status_code=400, detail="任务未完成，无法导出")

            # S-12：导出体同样不带内部异常文本
            task_result = sanitize_task_info(
                task_result, logger, route="export_task_result_api", task_id=task_id, user_id=user.get("id")
            )

            content = task_result.get("content", "")
            # task_id 来自 URL 路径，只保留安全字符再拼进响应头，避免 CRLF/引号破坏内容。
            filename = _UNSAFE_FILENAME_CHARS.sub("_", f"task_{task_id}_result")

            if format == "json":
                response_content = json.dumps(
                    {
                        "task_id": task_id,
                        "export_time": datetime.now(UTC).isoformat(),
                        "task_info": task_result,
                        "content": content,
                    },
                    ensure_ascii=False,
                    indent=2,
                )
                media_type = "application/json"
                filename += ".json"
            elif format == "txt":
                response_content = content
                media_type = "text/plain"
                filename += ".txt"
            else:
                response_content = f"# Task {task_id} Result\n\n{content}"
                media_type = "text/markdown"
                filename += ".md"

            return Response(
                content=response_content,
                media_type=media_type,
                headers={
                    "Content-Disposition": f'attachment; filename="{filename}"',
                    "Content-Type": f"{media_type}; charset=utf-8",
                },
            )
        except HTTPException:
            raise
        except Exception as exc:
            _raise_internal_error(
                logger,
                "TASK_EXPORT_FAILED",
                exc,
                route="export_task_result_api",
                task_id=task_id,
                format=format,
            )

    app.include_router(router)
