"""第二轮安全复审回归测试（2026-12-11）。

覆盖两个「敏感信息外泄」风险点：

1. ``core/content_moderator.py:ModerationConfig.update_runtime`` 把含 ``api_key``
   的运行时配置整条写进日志（明文密钥落盘）。
2. ``core/error_handler.py`` 的错误通知 / 升级通知把 ``str(exc)`` 与 ``metadata``
   原样推给 WebSocket 任务订阅者，绕过 ``core/public_errors.py`` 的 S-12 出口净化。

第三轮追加 S2-05（``api_base_url`` SSRF）用例。
"""

import asyncio
import json
import logging

SECRET_API_KEY = "sk-round2-LEAK-8f3a9c"
SECRET_INTERNAL = "/srv/app/data/tasks.db password=hunter2"


class _FakeWebSocketManager:
    """记录 send_to_task_subscribers 的调用载荷。"""

    def __init__(self):
        self.calls = []

    async def send_to_task_subscribers(self, task_id, message, **kwargs):
        self.calls.append((task_id, message))
        return 1


def _make_context(exception, task_id="task-round2"):
    from core.error_handler import ErrorContext, ErrorSeverity, ErrorType

    return ErrorContext(
        error_id="err_round2",
        error_type=ErrorType.SYSTEM_ERROR,
        severity=ErrorSeverity.HIGH,
        exception=exception,
        task_id=task_id,
        metadata={"db_path": "/srv/app/data/tasks.db", "internal_host": "10.0.0.7"},
    )


# --------------------------------------------------------------- 1. 日志脱敏
def test_moderation_update_runtime_masks_api_key(caplog):
    """update_runtime 不得把 api_key 明文写进日志，但必须仍然生效。"""
    from core.content_moderator import ModerationConfig

    config = ModerationConfig()
    with caplog.at_level(logging.INFO, logger="core.content_moderator"):
        config.update_runtime({"api_key": SECRET_API_KEY, "model": "gpt-4o-mini"})

    assert SECRET_API_KEY not in caplog.text, "api_key 明文进入日志"
    assert "***" in caplog.text, "日志里应出现脱敏占位符"
    # 功能不受损：运行时配置仍保存真实密钥供请求使用
    assert config.get_config("api_key") == SECRET_API_KEY


def test_moderation_update_runtime_keeps_non_sensitive_fields(caplog):
    """脱敏只针对敏感键，其余字段照常记录以保留可诊断性。"""
    from core.content_moderator import ModerationConfig

    config = ModerationConfig()
    with caplog.at_level(logging.INFO, logger="core.content_moderator"):
        config.update_runtime({"api_key": SECRET_API_KEY, "model": "qwen-vl-max"})

    assert "qwen-vl-max" in caplog.text


# --------------------------------------------------- 2. WS 错误通知不泄露内部文本
def test_error_notification_does_not_leak_internal_text(caplog):
    from core.error_handler import ErrorHandler
    from core.public_errors import DEFAULT_TASK_ERROR_MESSAGE

    fake_ws = _FakeWebSocketManager()
    handler = ErrorHandler(websocket_manager=fake_ws)
    ctx = _make_context(RuntimeError(f"open failed: {SECRET_INTERNAL}"))

    with caplog.at_level(logging.DEBUG):
        asyncio.run(handler._send_error_notification(ctx))

    assert fake_ws.calls, "错误通知应投递到任务订阅者"
    _task_id, payload = fake_ws.calls[-1]
    serialized = json.dumps(payload, ensure_ascii=False)
    assert "hunter2" not in serialized, "原始异常文本推给了前端"
    assert "/srv/app/data/tasks.db" not in serialized, "内部路径推给了前端"
    assert "10.0.0.7" not in serialized, "metadata 内部字段推给了前端"
    assert payload["error_message"] == DEFAULT_TASK_ERROR_MESSAGE
    assert "metadata" not in payload
    # 诊断信息必须仍然进服务端日志
    assert "hunter2" in caplog.text


def test_escalation_notification_does_not_leak_internal_text(caplog):
    from core.error_handler import ErrorHandler, RecoveryConfig, RecoveryStrategy
    from core.public_errors import DEFAULT_TASK_ERROR_MESSAGE

    fake_ws = _FakeWebSocketManager()
    handler = ErrorHandler(websocket_manager=fake_ws)
    ctx = _make_context(RuntimeError(f"token check failed for {SECRET_INTERNAL}"))

    config = RecoveryConfig(strategy=RecoveryStrategy.ESCALATE, max_retries=0)
    with caplog.at_level(logging.DEBUG):
        asyncio.run(handler._handle_escalation(ctx, config))

    assert fake_ws.calls, "升级通知应投递到任务订阅者"
    _task_id, payload = fake_ws.calls[-1]
    serialized = json.dumps(payload, ensure_ascii=False)
    assert "hunter2" not in serialized
    assert "/srv/app/data/tasks.db" not in serialized
    assert payload["error_message"] == DEFAULT_TASK_ERROR_MESSAGE
    assert "hunter2" in caplog.text
