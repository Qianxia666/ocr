"""ui_websocket_routes.py WebSocket 消息边界回归（P1-route-ws-message-boundary）。

修复前的漏洞面：
  accept() 之后的文本帧没有体积上限，也没有频率上限。uvicorn/starlette 的
  `ws_max_size` 缺省 16MiB，任何已登录用户都能反复发送接近该上限的帧：
  帧先被 `receive_text()` 解成 str 常驻内存，再进
  `websocket_manager.handle_client_message()` 整条 `json.loads`（CPU），
  解析失败时 `websocket_manager.py` 还会把**整条原文**写进 ERROR 日志（日志盘）。
  → 单连接即可做内存 / CPU / 日志三处放大。

修复后的行为（本文件断言的就是它）：
  1. `len(payload) > WS_MAX_MESSAGE_BYTES`  → close(1009, message too big)
  2. 10 秒窗口内条数 > WS_MAX_MESSAGES_PER_WINDOW → close(1008, policy violation)
  3. 恰好等于上限的帧照常交给 manager（不误伤正常客户端）
  4. JSON 解析失败的日志被截断（只留前 200 字符 + 总长度）
"""

from __future__ import annotations

import json
import logging
import os
import time
import uuid

import pytest
from fastapi.testclient import TestClient
from starlette.websockets import WebSocketDisconnect

from core.routes.ui_websocket_routes import (
    WS_MAX_MESSAGE_BYTES,
    WS_MAX_MESSAGES_PER_WINDOW,
)


@pytest.fixture
def client():
    from main import app

    with TestClient(app) as test_client:
        yield test_client


def _ws_path() -> str:
    """与路由注册一致的 WebSocket 路径（PASSWORD 为空时是 /ws）。"""
    password = os.getenv("PASSWORD", "")
    return f"/{password}/ws" if password else "/ws"


def _login(client) -> str:
    """注册并登录一个新用户，返回会话 cookie。"""
    username = f"wsb_{uuid.uuid4().hex[:8]}"  # 3-20 字符是注册接口的硬约束
    password = "Passw0rd123"
    response = client.post(
        "/api/auth/register", json={"username": username, "password": password}
    )
    assert response.status_code in (200, 201), response.text
    response = client.post(
        "/api/auth/login", json={"username": username, "password": password}
    )
    assert response.status_code == 200, response.text
    cookie = client.cookies.get("ocr_session")
    assert cookie, "登录后必须拿到会话 cookie"
    return cookie


def _drain_until_close(ws, max_reads: int) -> int | None:
    """读帧直到服务端 close，返回 close code；读完仍未见 close 则返回 None。

    `max_reads` 必须由调用方给足：修复前服务端不关连接，这里要靠「读满预期
    帧数后返回 None」让断言失败，而不是永久阻塞在 receive_text()。
    """
    for _ in range(max_reads):
        try:
            ws.receive_text()
        except WebSocketDisconnect as exc:
            return exc.code
    return None


def _wait_disconnected(client_id: str, timeout: float = 2.0) -> bool:
    """等待路由层 finally 把连接移出连接表。"""
    from core.websocket_manager import websocket_manager

    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if client_id not in websocket_manager.connections:
            return True
        time.sleep(0.02)
    return False


def test_oversized_frame_is_closed_with_1009(client):
    """修复前：65537 字节的帧会被完整 json.loads 再回 error，连接不断。"""
    from core.websocket_manager import websocket_manager

    _login(client)
    before = len(websocket_manager.connections)
    payload = "x" * (WS_MAX_MESSAGE_BYTES + 1)

    with client.websocket_connect(_ws_path()) as ws:
        established = ws.receive_json()
        assert established["type"] == "connection_established"
        ws.send_text(payload)
        try:
            reply = ws.receive_json()
        except WebSocketDisconnect as exc:
            code = exc.code
        else:
            pytest.fail(f"超限帧未被拒绝，服务端仍回 {reply}")

    assert code == 1009, f"超限帧必须 1009 断开，实际 close code={code}"
    assert len(websocket_manager.connections) == before, "断开后连接必须被移出连接表"


def test_message_at_limit_is_still_accepted(client):
    """边界不误伤：恰好 WS_MAX_MESSAGE_BYTES 的帧必须继续交给 manager 处理。"""
    _login(client)
    payload = "x" * WS_MAX_MESSAGE_BYTES  # 非 JSON → manager 回 JSON格式错误

    with client.websocket_connect(_ws_path()) as ws:
        assert ws.receive_json()["type"] == "connection_established"
        ws.send_text(payload)
        reply = ws.receive_json()
        assert reply["type"] == "error"
        assert reply["message"] == "JSON格式错误"
        # 连接仍然可用：再发一次 ping 必须收到 pong
        ws.send_json({"type": "ping"})
        assert ws.receive_json()["type"] == "pong"


def test_message_flood_is_closed_with_1008(client):
    """修复前：条数无上限，10000 条 ping 全部被处理；修复后第 121 条触发 1008。"""
    _login(client)
    with client.websocket_connect(_ws_path()) as ws:
        assert ws.receive_json()["type"] == "connection_established"
        for _ in range(WS_MAX_MESSAGES_PER_WINDOW + 1):
            ws.send_text(json.dumps({"type": "ping"}))
        code = _drain_until_close(ws, max_reads=WS_MAX_MESSAGES_PER_WINDOW + 1)

    assert code == 1008, f"频率超限必须 1008 断开，实际 close code={code}"


def test_json_error_log_is_truncated(client, caplog):
    """manager 侧日志不得原样落整条 payload（日志盘放大）。"""
    _login(client)
    body = "y" * 4096  # 非法 JSON，且远小于体积上限，一定走到 json.JSONDecodeError

    with caplog.at_level(logging.ERROR), client.websocket_connect(_ws_path()) as ws:
        assert ws.receive_json()["type"] == "connection_established"
        ws.send_text(body)
        assert ws.receive_json()["message"] == "JSON格式错误"

    records = [r.getMessage() for r in caplog.records if "JSON解析失败" in r.getMessage()]
    assert records, "解析失败必须留下一条 ERROR 日志"
    for line in records:
        assert len(line) < 500, f"日志必须被截断，实际长度 {len(line)}"
        assert body not in line, "日志不得包含整条原始 payload"
