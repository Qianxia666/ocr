"""S-12：对外任务错误文案收敛。

内部异常文本（`str(exc)`，可能包含临时文件路径、上游 OCR 接口返回、库内部
细节）只写日志，响应体一律返回固定文案，防止通过下列通道外泄：

- ``GET /api/tasks/{task_id}``            -> task_info / page_results
- ``GET /api/tasks/{task_id}/result``     -> result
- ``GET /api/tasks``                      -> 任务列表
- ``POST /api/tasks/batch/status``        -> tasks_status
- ``WS task_status_response.task_info``   -> task_info

管理员接口（``/api/admin/...``）保留诊断信息，但统一切断到 300 字符，
避免超长内部文本整段落到前端。
"""

from __future__ import annotations

import logging
from collections.abc import Iterable
from typing import Any

DEFAULT_TASK_ERROR_MESSAGE = "任务处理失败，请稍后重试或联系管理员"

_STATUS_PUBLIC_MESSAGES: dict[str, str] = {
    "cancelled": "任务已取消",
    "canceled": "任务已取消",
    "timeout": "任务处理超时，请稍后重试",
    "failed": DEFAULT_TASK_ERROR_MESSAGE,
    "error": DEFAULT_TASK_ERROR_MESSAGE,
}

_LOG_VALUE_LIMIT = 300
ADMIN_DETAIL_LIMIT = 300


def public_task_error(
    status: str | None,
    error_message: Any,
    logger: logging.Logger | None = None,
    *,
    task_id: str | None = None,
    user_id: str | None = None,
    route: str = "-",
) -> str | None:
    """把内部错误文本替换为按状态区分的固定文案；原始文本只进日志。"""
    if error_message is None:
        return None
    if not isinstance(error_message, str):
        error_message = str(error_message)
    if not error_message.strip():
        return None

    if logger is not None:
        logger.warning(
            "task_error_masked route=%s task_id=%s user_id=%s status=%s error=%r",
            route,
            task_id,
            user_id,
            status,
            error_message[:_LOG_VALUE_LIMIT],
        )

    key = (status or "").strip().lower()
    return _STATUS_PUBLIC_MESSAGES.get(key, DEFAULT_TASK_ERROR_MESSAGE)


def truncate_error_detail(error_message: Any, limit: int = ADMIN_DETAIL_LIMIT) -> str | None:
    """管理员接口专用：保留诊断信息但截断，返回值仍视为内部数据。"""
    if error_message is None:
        return None
    if not isinstance(error_message, str):
        error_message = str(error_message)
    error_message = error_message.strip()
    if not error_message:
        return None
    return error_message[:limit]


def _sanitize_record(
    record: Any,
    logger: logging.Logger | None,
    *,
    route: str,
    task_id: str | None,
    user_id: str | None,
) -> Any:
    if not isinstance(record, dict) or "error_message" not in record:
        return record
    sanitized = dict(record)
    sanitized["error_message"] = public_task_error(
        sanitized.get("status"),
        sanitized.get("error_message"),
        logger,
        task_id=task_id,
        user_id=user_id,
        route=route,
    )
    return sanitized


def sanitize_task_info(
    task_info: Any,
    logger: logging.Logger | None = None,
    *,
    route: str = "-",
    user_id: str | None = None,
    task_id: str | None = None,
) -> Any:
    """净化单条任务信息（含 PDF 任务的 page_results[*].error_message）。

    也适用于单页结果字典（只含 ``error_message``），此时请显式传 ``task_id``。
    """
    if not isinstance(task_info, dict):
        return task_info

    task_id = task_id or task_info.get("task_id") or task_info.get("id")
    sanitized = _sanitize_record(
        task_info, logger, route=route, task_id=task_id, user_id=user_id
    )
    page_results = sanitized.get("page_results")
    if isinstance(page_results, list):
        sanitized["page_results"] = [
            _sanitize_record(page, logger, route=route, task_id=task_id, user_id=user_id)
            for page in page_results
        ]
    return sanitized


def sanitize_task_list(
    tasks: Iterable[Any],
    logger: logging.Logger | None = None,
    *,
    route: str = "-",
    user_id: str | None = None,
) -> list[Any]:
    """批量净化任务列表。"""
    return [
        sanitize_task_info(task, logger, route=route, user_id=user_id) for task in tasks
    ]
