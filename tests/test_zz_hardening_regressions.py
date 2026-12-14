"""安全加固回归测试：未认证上传、无效 PDF 处理、WebSocket 连接上限。"""

import pytest
from fastapi.testclient import TestClient


@pytest.fixture(scope="module")
def client():
    from main import app

    with TestClient(app) as test_client:
        yield test_client


def _login_or_register(client, username="admin_tester", password="AdminPass123"):
    """复用已有账号，避免新注册用户抢占「首个用户即管理员」语义。"""
    response = client.post("/api/auth/login", json={"username": username, "password": password})
    if response.status_code == 200:
        return
    client.post("/api/auth/register", json={"username": username, "password": password})
    response = client.post("/api/auth/login", json={"username": username, "password": password})
    assert response.status_code == 200, response.text


def test_pdf_api_rejects_unauthenticated_before_writing(client, monkeypatch):
    """未登录调用 /api/tasks/pdf 必须 401，且不得创建任何临时文件。"""
    # 落盘实现已抽到 core.routes._common（task_basic/advanced 共用），
    # 所以补丁必须打在真正调用 tempfile 的那个模块命名空间上。
    import core.routes._common as routes

    created = []
    original = routes.tempfile.NamedTemporaryFile

    def spy(*args, **kwargs):
        created.append(kwargs.get("suffix"))
        return original(*args, **kwargs)

    monkeypatch.setattr(routes.tempfile, "NamedTemporaryFile", spy)

    response = client.post(
        "/api/tasks/pdf",
        files={"file": ("sample.pdf", b"%PDF-1.4 fake", "application/pdf")},
    )

    assert response.status_code == 401, response.text
    assert created == [], f"未认证请求不应落盘，但创建了 {created}"


def test_pdf_api_invalid_pdf_returns_400_after_auth(client):
    """已登录但上传损坏 PDF 时，应返回 400 而不是 500。"""
    _login_or_register(client)

    response = client.post(
        "/api/tasks/pdf",
        files={"file": ("broken.pdf", b"not a real pdf at all", "application/pdf")},
    )

    assert response.status_code == 400, response.text
    assert response.json()["detail"] == "invalid pdf"


def test_websocket_manager_rejects_connection_over_capacity():
    """连接数达到上限后，connect 必须抛错而不是无限接收。"""
    from core.websocket_manager import WebSocketManager

    manager = WebSocketManager()
    manager.max_connections = 1
    manager.connections["occupied"] = object()

    assert manager.is_at_capacity() is True

    import asyncio

    with pytest.raises(RuntimeError):
        asyncio.get_event_loop_policy().new_event_loop().run_until_complete(manager.connect(websocket=object()))


def test_websocket_manager_capacity_configurable(monkeypatch):
    """WS_MAX_CONNECTIONS 环境变量应能调整上限且非法值有兜底。"""
    from core.websocket_manager import WebSocketManager

    monkeypatch.setenv("WS_MAX_CONNECTIONS", "7")
    assert WebSocketManager().max_connections == 7

    monkeypatch.setenv("WS_MAX_CONNECTIONS", "not-a-number")
    assert WebSocketManager().max_connections == 500


def test_image_pixel_limit_raises_business_error(monkeypatch):
    """S-06: 像素总量超限的图片必须抛明确业务错误（ValueError 子类），而不是未捕获异常。"""
    import io

    from PIL import Image as PILImage

    from core.image_utils import (
        ImageTooLargeError,
        compress_image_to_target_ratio,
        detect_image_mime_type,
    )

    buffer = io.BytesIO()
    PILImage.new("RGB", (64, 64), (255, 255, 255)).save(buffer, format="PNG")
    payload = buffer.getvalue()

    # 默认上限（50M 像素）下，普通小图可正常识别
    assert detect_image_mime_type(payload) == "image/png"

    # 把上限压到 16 像素，模拟解压炸弹拦截
    monkeypatch.setattr(PILImage, "MAX_IMAGE_PIXELS", 16)

    with pytest.raises(ImageTooLargeError) as compress_error:
        compress_image_to_target_ratio(payload, 0.5)

    assert isinstance(compress_error.value, ValueError)
    assert "像素总量超限" in str(compress_error.value)

    with pytest.raises(ImageTooLargeError):
        detect_image_mime_type(payload)


@pytest.mark.asyncio
async def test_ocr_failure_marks_page_failed_without_placeholder(monkeypatch):
    """QC-01: OCR 全失败时页面必须置为 failed，且不得把占位/降级文本当作识别结果。"""
    import asyncio

    import core.page_processor as page_processor_module
    from core.ocr_client import OCRServiceError
    from core.page_processor import PageProcessor

    processor = PageProcessor()

    async def _raise_ocr_error(image_data, task_id=None):
        raise OCRServiceError(
            "OCR_SERVICE_UNAVAILABLE",
            "上游 OCR 服务不可用",
            retryable=True,
            details={"reason": "regression"},
        )

    updates = []

    async def _record_update(task_id, page_number, status, **kwargs):
        updates.append({"task_id": task_id, "page_number": page_number, "status": status, **kwargs})
        return True

    async def _fake_render(pdf_document, page_number, strategy):
        return b"fake-png-bytes"

    monkeypatch.setattr(processor, "_make_ocr_request", _raise_ocr_error)
    monkeypatch.setattr(processor, "_render_page_to_png", _fake_render)
    monkeypatch.setattr(page_processor_module.page_result_model, "update_page_result", _record_update)

    result = await processor._process_single_page(
        task_id="qc01-task",
        page_number=1,
        pdf_document=None,
        semaphore=asyncio.Semaphore(1),
        batch_id="qc01-task_batch_0",
        strategy={"memory_optimization": False},
    )

    # 1) 结果必须是失败，不得假成功
    assert result["success"] is False
    assert "error" in result

    # 2) 页面状态落到 failed，且从未写入 completed / content
    assert [item["status"] for item in updates] == ["processing", "failed"]
    assert all("content" not in item for item in updates)

    # 3) 任何用户可见产物中都不得出现占位/降级文本
    rendered = repr(result) + repr(updates)
    assert "OCR 服务暂不可用" not in rendered
    assert "降级" not in rendered
    # 4) 占位文本生成入口已彻底删除，防止死代码回流
    assert not hasattr(processor, "_generate_fallback_content")


def _ws_path() -> str:
    """按 PASSWORD 环境变量拼出与路由注册一致的 WebSocket 路径。"""
    import os

    password = os.getenv("PASSWORD", "")
    return f"/{password}/ws" if password else "/ws"


def _login_non_admin(client):
    """登录一个**经服务端确认**为非管理员的账号，返回 (cookie_value, 用户名)。

    注意：不要用 /api/auth/me —— 该路由在本项目不存在（实测 404），
    会让 payload.get("data") 取到 {"detail": "Not Found"}，
    is_admin 恒为 None，从而把管理员账号误判成非管理员，使 S-10 用例变成
    永远收不到广播的假通过 / 或直接失败。真实接口是 /api/user/current。
    """
    for index in range(2):
        username = f"ws_plain_user_{index}"
        password = "AdminPass123"
        # 先删掉 jar 里的旧 canvas cookie：TestClient 的 cookies.set() 会造出
        # 一个 domain 为空的同名 cookie，与 domain=testserver 的那个并存，
        # 请求时可能带上旧的那个，导致「登录了 A 却是 B 的身份」的假故障。
        client.cookies.delete("ocr_session")
        client.post("/api/auth/register", json={"username": username, "password": password})
        response = client.post("/api/auth/login", json={"username": username, "password": password})
        assert response.status_code == 200, response.text
        payload = client.get("/api/user/current").json()
        user = payload.get("data") or {}
        assert user.get("username") == username, f"会话串号: {payload}"
        if not user.get("is_admin"):
            return client.cookies.get("ocr_session"), username
    raise AssertionError("无法获得非管理员账号，测试前置条件不成立")


def test_websocket_rejects_anonymous_handshake(client):
    """S-09: 未携带会话 cookie 的握手必须在 accept 前被拒（4401），且不占用连接表。"""
    from starlette.websockets import WebSocketDisconnect

    from core.websocket_manager import websocket_manager

    saved_cookie = client.cookies.get("ocr_session")
    if saved_cookie:
        # TestClient 的 websocket_connect 会复用 cookie jar，这里先清掉以模拟匿名客户端
        client.cookies.delete("ocr_session")
    before = len(websocket_manager.connections)
    try:
        with (
            pytest.raises(WebSocketDisconnect) as exc_info,
            client.websocket_connect(_ws_path()),
        ):
            pass
    finally:
        if saved_cookie:
            # 先删再设，避免 domain 为空的重名 cookie 与 testserver 域 cookie 并存
            client.cookies.delete("ocr_session")
            client.cookies.set("ocr_session", saved_cookie)

    assert exc_info.value.code == 4401
    assert len(websocket_manager.connections) == before, "匿名握手不得进入连接表"


def test_websocket_non_admin_does_not_receive_admin_only_broadcast(client):
    """S-10: 管理员专属广播（监控/告警）不得推给非管理员连接。"""
    import functools

    from core.websocket_manager import websocket_manager

    saved_cookie = client.cookies.get("ocr_session")
    cookie, _ = _login_non_admin(client)
    assert cookie, "非管理员账号必须拿到会话 cookie"

    admin_payload = {
        "type": "monitoring_update",
        "performance_stats": {"cpu_percent": 97.0, "memory_percent": 91.0},
        "active_alerts": [{"alert_id": "cpu", "level": "critical"}],
    }
    try:
        with client.websocket_connect(_ws_path()) as ws:
            established = ws.receive_json()
            assert established["type"] == "connection_established"

            client.portal.call(functools.partial(websocket_manager.broadcast, admin_payload, require_admin=True))

            # 若管理员消息泄漏，下一条收到的将是 monitoring_update 而不是 pong
            ws.send_json({"type": "ping"})
            assert ws.receive_json()["type"] == "pong"
    finally:
        if saved_cookie:
            # 先删再设，避免 domain 为空的重名 cookie 与 testserver 域 cookie 并存
            client.cookies.delete("ocr_session")
            client.cookies.set("ocr_session", saved_cookie)
        else:
            client.cookies.delete("ocr_session")


def test_websocket_manager_rejects_anonymous_connect():
    """S-09: user_id 为空的连接不得进入连接表（路由层之外的第二道收口）。"""
    import asyncio

    from core.websocket_manager import WebSocketManager

    class _FakeWebSocket:
        async def send_text(self, text):  # pragma: no cover - 匿名连接建连前即失败
            raise AssertionError("匿名连接不应收到任何消息")

    manager = WebSocketManager()

    async def _run():
        with pytest.raises(PermissionError):
            await manager.connect(_FakeWebSocket(), "anon", user_id=None)
        assert manager.connections == {}

    asyncio.new_event_loop().run_until_complete(_run())


@pytest.mark.asyncio
async def test_task_subscriber_broadcast_skips_non_admin_and_non_owner(monkeypatch):
    """S-10: 任务订阅通道发送前复核归属/管理员身份，非授权连接收不到消息。"""
    import json

    from core.websocket_manager import WebSocketManager

    class _FakeWebSocket:
        def __init__(self):
            self.sent = []

        async def send_text(self, text):
            self.sent.append(json.loads(text))

    manager = WebSocketManager()
    admin_ws, plain_ws = _FakeWebSocket(), _FakeWebSocket()
    admin_client = await manager.connect(admin_ws, "admin-conn", user_id="admin-1", is_admin=True)
    plain_client = await manager.connect(plain_ws, "plain-conn", user_id="user-2", is_admin=False)

    # 模拟两条连接都订阅了同一个任务，但任务实际属于第三个用户
    manager.task_subscribers["task-s10"] = {admin_client, plain_client}

    async def _fake_load_task(task_id):
        return {"id": task_id, "user_id": "user-3"}

    monkeypatch.setattr(manager, "_load_task", _fake_load_task)

    delivered = await manager.send_to_task_subscribers(
        "task-s10", {"type": "task_updated", "task_id": "task-s10", "status": "processing"}
    )
    assert delivered == 0, "非属主且非管理员的订阅者不得收到任务消息"
    assert [m["type"] for m in plain_ws.sent] == ["connection_established"]

    admin_delivered = await manager.send_to_task_subscribers(
        "task-s10",
        {"type": "admin_task_alert", "task_id": "task-s10"},
        require_admin=True,
    )
    assert admin_delivered == 1
    assert admin_ws.sent[-1]["type"] == "admin_task_alert"
    assert [m["type"] for m in plain_ws.sent] == ["connection_established"]


def test_login_persists_hashed_session_token_only(client):
    """S-05: 登录后数据库中只允许出现 64 位十六进制 SHA-256 摘要，不得出现明文 token。"""
    import hashlib
    import os
    import sqlite3

    username = "s05_hash_tester"
    password = "AdminPass123"
    client.post("/api/auth/register", json={"username": username, "password": password})
    response = client.post("/api/auth/login", json={"username": username, "password": password})
    assert response.status_code == 200, response.text

    # 明文 token 只从本次响应的 Set-Cookie 头读取：共享 module 级 cookie jar 可能残留
    # 同名 cookie（如鉴权用例 set/delete 后遗留），直接读 jar 会触发 CookieConflict。
    set_cookie = "; ".join(response.headers.get_list("set-cookie"))
    marker = "ocr_session="
    assert marker in set_cookie, f"登录后必须下发 ocr_session cookie: {set_cookie!r}"
    token = set_cookie.split(marker, 1)[1].split(";", 1)[0].strip()
    assert token, "ocr_session cookie 值不得为空"

    with sqlite3.connect(os.environ["DATABASE_PATH"]) as conn:
        stored, expires_at = conn.execute(
            "SELECT session_token, session_expires_at FROM users WHERE username = ?",
            (username,),
        ).fetchone()

    assert stored != token, "session_token 列不得保存明文 token"
    assert stored == hashlib.sha256(token.encode()).hexdigest()
    assert len(stored) == 64
    assert all(ch in "0123456789abcdef" for ch in stored)
    assert expires_at, "登录路径必须写入 session_expires_at"


@pytest.mark.asyncio
async def test_expired_session_is_rejected_and_token_cleared():
    """S-05: session_expires_at 过期后 get_user_by_session 返回 None，且该行 token 被置 NULL。"""
    import os
    import sqlite3

    from models.database import DatabaseManager
    from models.user import UserModel

    db_path = os.environ["DATABASE_PATH"]
    db_manager = DatabaseManager(db_path)
    await db_manager.initialize()
    user_model = UserModel(db_manager)

    user_id = await user_model.create_user(username="s05_expiry_tester", password="AdminPass123")
    assert user_id, "测试用户创建失败"

    token = "s05-regression-token-0123456789"
    assert await user_model.update_session_token(user_id, token) is True

    # 未过期时走哈希查询路径应能取回用户
    fresh = await user_model.get_user_by_session(token)
    assert fresh is not None and fresh["id"] == user_id

    with sqlite3.connect(db_path) as conn:
        conn.execute(
            "UPDATE users SET session_expires_at = datetime('now','-1 day') WHERE id = ?",
            (user_id,),
        )
        conn.commit()

    assert await user_model.get_user_by_session(token) is None

    with sqlite3.connect(db_path) as conn:
        stored, expires_at = conn.execute(
            "SELECT session_token, session_expires_at FROM users WHERE id = ?",
            (user_id,),
        ).fetchone()

    assert stored is None, "过期会话必须清空 session_token"
    assert expires_at is None, "过期会话必须清空 session_expires_at"


@pytest.mark.asyncio
async def test_reserve_quota_is_atomic_under_concurrency():
    """S-13：total=5 时并发 10 次 reserve_quota(user, 1)，必须恰好 5 次成功。

    旧的「check_quota 读余额 → deduct_quota 扣减」两步写法在并发下会让多个
    请求同时通过检查，把 used_pages 推过 total_pages；改为单条条件 UPDATE 后，
    余额判定由数据库在写锁内完成，超额请求必然 rowcount == 0。
    """
    import asyncio
    import os
    import uuid

    from core.auth import AuthManager
    from models.database import DatabaseManager
    from models.user import UserModel

    db_path = os.environ["DATABASE_PATH"]
    db_manager = DatabaseManager(db_path)
    await db_manager.initialize()
    user_model = UserModel(db_manager)
    auth_manager = AuthManager(user_model, db_manager)

    user_id = await user_model.create_user(
        username=f"s13_quota_race_{uuid.uuid4().hex[:8]}",
        password="AdminPass123",
        total_pages=5,
    )
    assert user_id, "测试用户创建失败"

    before = await user_model.get_quota(user_id)
    assert before == {"total_pages": 5, "used_pages": 0, "remaining_pages": 5}

    results = await asyncio.gather(
        *(auth_manager.reserve_quota(user_id, 1) for _ in range(10)),
        return_exceptions=True,
    )

    raised = [r for r in results if isinstance(r, BaseException)]
    assert not raised, f"并发预占不应抛异常: {raised!r}"

    successes = [r for r in results if r[0] is True]
    assert len(successes) == 5, f"应恰好 5 次成功，实际 {len(successes)} 次: {results!r}"
    assert all(status is True for status, _ in successes)
    for _status, message in (r for r in results if r[0] is False):
        assert message, "失败时必须有用户可见提示"

    after = await user_model.get_quota(user_id)
    assert after["used_pages"] == 5, f"used_pages 必须恰好等于总配额，实际 {after['used_pages']}"
    assert after["remaining_pages"] == 0, f"剩余配额必须为 0，实际 {after['remaining_pages']}"

    # 配额耗尽后再预占 1 页必须失败，且不改变任何计数
    assert await auth_manager.reserve_quota(user_id, 1) == (False, "配额不足,需要1页,剩余0页")
    assert (await user_model.get_quota(user_id))["used_pages"] == 5


def test_login_rate_limit_returns_429_with_retry_after(client, monkeypatch):
    """S-04: 同一 IP 连续 MAX 次失败登录后第 MAX+1 次必须 429 + Retry-After，且不暴露账号是否存在。"""
    import main as main_module

    limiter = main_module.login_limiter
    username = "s04_ratelimit_tester"
    password = "AdminPass123"
    ghost_username = "s04_no_such_user_at_all"
    client.post("/api/auth/register", json={"username": username, "password": password})

    # 收紧额度便于断言；按 IP 计数，重置 key 即可隔离其他用例
    monkeypatch.setattr(limiter, "max_attempts", 3)
    rate_limit_key = "testclient"
    limiter.reset(rate_limit_key)

    try:
        for attempt in range(3):
            response = client.post("/api/auth/login", json={"username": username, "password": "WrongPass123"})
            assert response.status_code == 401, f"第 {attempt + 1} 次失败登录应为 401: {response.text}"

        # 第 MAX+1 次即使密码正确也必须被拦：证明限速发生在凭据校验之前
        blocked = client.post("/api/auth/login", json={"username": username, "password": password})
        assert blocked.status_code == 429, blocked.text
        retry_after = blocked.headers.get("Retry-After")
        assert retry_after is not None, f"429 响应缺少 Retry-After 头: {dict(blocked.headers)}"
        assert int(retry_after) >= 1
        assert blocked.json()["detail"] == "登录尝试过于频繁，请稍后再试"

        # 不存在的用户名同样按 IP 计数，超限后响应与存在账号的完全一致 → 无枚举通道
        limiter.reset(rate_limit_key)
        for _ in range(3):
            ghost = client.post("/api/auth/login", json={"username": ghost_username, "password": "WrongPass123"})
            assert ghost.status_code == 401, ghost.text
        ghost_blocked = client.post("/api/auth/login", json={"username": ghost_username, "password": "WrongPass123"})
        assert ghost_blocked.status_code == 429, ghost_blocked.text
        assert "Retry-After" in ghost_blocked.headers
        assert ghost_blocked.json() == blocked.json(), "超限响应不得区分账号是否存在"

        # 登录成功必须清零计数，否则正常用户会被前序失败拖累
        limiter.reset(rate_limit_key)
        ok = client.post("/api/auth/login", json={"username": username, "password": password})
        assert ok.status_code == 200, ok.text
        assert limiter.peek(rate_limit_key) == 0, "登录成功后必须清零该 key 的失败计数"
    finally:
        limiter.reset(rate_limit_key)


def test_sliding_window_limiter_expires_and_resets():
    """S-04: 窗口内超限拒绝并给出递减的 Retry-After；滑出窗口后放行；reset 清零；可整体关闭。"""
    from core.rate_limit import SlidingWindowLimiter

    now = [1000.0]
    limiter = SlidingWindowLimiter(max_attempts=2, window_seconds=10, clock=lambda: now[0])

    assert limiter.allow("k") == (True, 0)
    assert limiter.allow("k") == (True, 0)
    assert limiter.allow("k") == (False, 10), "第三次应被拒并提示窗口剩余 10 秒"

    now[0] += 4
    assert limiter.allow("k") == (False, 6), "Retry-After 必须随窗口滑出而递减"

    now[0] += 6.5  # 全部时间戳滑出窗口
    assert limiter.allow("k") == (True, 0)

    limiter.reset("k")
    assert limiter.peek("k") == 0

    disabled = SlidingWindowLimiter(max_attempts=1, window_seconds=10, enabled=False, clock=lambda: now[0])
    for _ in range(5):
        assert disabled.allow("k") == (True, 0), "关闭限速时不得拒绝任何请求"


def test_sliding_window_limiter_caps_tracked_keys():
    """S-04: 随机 key 刷量时，字典规模受 max_keys 硬上限约束，不会无限增长。"""
    from core.rate_limit import SlidingWindowLimiter

    now = [2000.0]
    limiter = SlidingWindowLimiter(max_attempts=5, window_seconds=60, max_keys=2, clock=lambda: now[0])
    for index in range(20):
        assert limiter.allow(f"host:{index}")[0] is True

    assert limiter.tracked_keys() == 2, f"key 数必须被压到 2，实际 {limiter.tracked_keys()}"
    assert limiter.evicted_keys == 18


def test_login_rate_limit_is_per_ip_not_per_username(client, monkeypatch):
    """S-04: 限速按 IP 计数；攻击者无法用自己的 IP 定向锁死他人账号。"""
    import main as main_module

    monkeypatch.setenv("TRUST_PROXY_HEADERS", "true")
    limiter = main_module.login_limiter
    victim, bystander = "s04_nat_victim", "s04_nat_bystander"
    password = "AdminPass123"
    for name in (victim, bystander):
        client.post("/api/auth/register", json={"username": name, "password": password})

    monkeypatch.setattr(limiter, "max_attempts", 3)
    attacker_ip = "203.0.113.50"
    victim_ip = "198.51.100.20"
    limiter.reset(attacker_ip)
    limiter.reset(victim_ip)

    try:
        for _ in range(3):
            client.post(
                "/api/auth/login",
                json={"username": victim, "password": "WrongPass123"},
                headers={"X-Forwarded-For": attacker_ip},
            )
        assert (
            client.post(
                "/api/auth/login",
                json={"username": victim, "password": password},
                headers={"X-Forwarded-For": attacker_ip},
            ).status_code
            == 429
        )

        # 同一出口 IP 的账号共用该 IP 额度（按 IP 计数的固有代价），但用户名不再单独开洞
        assert (
            client.post(
                "/api/auth/login",
                json={"username": bystander, "password": password},
                headers={"X-Forwarded-For": attacker_ip},
            ).status_code
            == 429
        )

        # 受害者从自己的 IP 登录，不受攻击者 IP 计数影响 → 无法被定向锁死
        own = client.post(
            "/api/auth/login",
            json={"username": victim, "password": password},
            headers={"X-Forwarded-For": victim_ip},
        )
        assert own.status_code == 200, f"其他 IP 不应被攻击者的计数影响: {own.text}"
    finally:
        limiter.reset(attacker_ip)
        limiter.reset(victim_ip)


def test_s15_cross_site_origin_post_is_rejected(client, monkeypatch):
    """S-15: 带跨站 Origin 的 POST 必须 403（先摘掉测试环境豁免，验证真实校验）。"""
    import main as main_module

    monkeypatch.setattr(main_module, "_origin_check_disabled", lambda: False)

    response = client.post(
        "/api/auth/login",
        json={"username": "s15_cross_site_probe", "password": "AdminPass123"},
        headers={"Origin": "https://evil.example"},
    )

    assert response.status_code == 403, response.text
    assert response.json()["detail"] == "跨站请求被拒绝"


def test_s15_same_origin_post_is_not_rejected(client, monkeypatch):
    """S-15: 同源 Origin 的 POST 不得被误杀，应继续走到路由（返回业务状态码）。"""
    import main as main_module

    monkeypatch.setattr(main_module, "_origin_check_disabled", lambda: False)

    response = client.post(
        "/api/auth/login",
        json={"username": "s15_same_origin_probe", "password": "WrongPass123"},
        headers={"Origin": "http://testserver"},
    )

    assert response.status_code != 403, response.text


def test_s15_cross_site_referer_post_is_rejected(client, monkeypatch):
    """S-15: Origin 缺失时回退 Referer，跨站 Referer 同样必须 403。"""
    import main as main_module

    monkeypatch.setattr(main_module, "_origin_check_disabled", lambda: False)

    response = client.post(
        "/api/auth/login",
        json={"username": "s15_cross_referer_probe", "password": "AdminPass123"},
        headers={"Referer": "https://evil.example/steal"},
    )

    assert response.status_code == 403, response.text
    assert response.json()["detail"] == "跨站请求被拒绝"


# ---------------------------------------------------------------------------
# S-12：任务错误文案收敛（内部异常文本只进日志）
# ---------------------------------------------------------------------------
def test_s12_public_task_error_masks_internal_text(caplog):
    """S-12: 帮助函数对普通用户只回固定文案，原始文本写日志。"""
    import logging

    from core.public_errors import public_task_error

    raw = "Traceback: OPENAI_API_KEY=sk-live-should-never-leak path=/tmp/secret.pdf"
    test_logger = logging.getLogger("s12_test_logger")

    with caplog.at_level(logging.WARNING, logger="s12_test_logger"):
        masked = public_task_error("failed", raw, test_logger, task_id="t1", user_id="u1", route="unit")

    assert masked == "任务处理失败，请稍后重试或联系管理员"
    # 原始文本必须留在日志里，便于排障
    assert "sk-live-should-never-leak" in caplog.text
    # 其他状态映射
    assert public_task_error("cancelled", raw) == "任务已取消"
    assert public_task_error("timeout", raw) == "任务处理超时，请稍后重试"
    # 空值原样返回 None，不伪造错误
    assert public_task_error("completed", "") is None
    assert public_task_error("completed", None) is None


def test_s12_task_endpoints_mask_internal_error(client, monkeypatch):
    """S-12: 任务详情/分页/批量状态接口不得回显内部异常文本。"""
    import main as main_module

    # 前序用例（S-09/S-10）在同一个 module 级 client 上 delete/set 过同名
    # ocr_session，jar 里可能残留 domain 为空的重名 cookie，表现为「登录返回
    # 200 但 /api/user/current 仍 401」。这里整体清空后重新登录。
    client.cookies.clear()
    _login_or_register(client)
    current = client.get("/api/user/current")
    assert current.status_code == 200, current.text
    user_id = current.json()["data"]["user_id"]

    raw_error = "HTTPStatusError 500 from upstream https://api.siliconflow.cn/v1 key=sk-live-should-never-leak"
    raw_page_error = "Traceback ... /tmp/upload_secret_page.pdf line 42"

    manager = main_module.task_manager
    assert manager is not None, "任务管理器未初始化"

    def _fake_task_info(task_id):
        if task_id != "s12-task":
            return None
        return {
            "id": "s12-task",
            "task_id": "s12-task",
            "user_id": user_id,
            "task_type": "pdf_ocr",
            "status": "failed",
            "progress": 0,
            "created_at": "2026-01-01T00:00:00+00:00",
            "completed_at": None,
            "error_message": raw_error,
            "page_results": [
                {
                    "task_id": "s12-task",
                    "page_number": 1,
                    "status": "failed",
                    "content": "",
                    "error_message": raw_page_error,
                }
            ],
        }

    async def _fake_get_task_info(task_id):
        return _fake_task_info(task_id)

    async def _fake_get_task_pages(task_id):
        info = _fake_task_info(task_id)
        return info["page_results"] if info else []

    async def _fake_get_task_page(task_id, page_num):
        info = _fake_task_info(task_id)
        if not info:
            return None
        for page in info["page_results"]:
            if page["page_number"] == page_num:
                return page
        return None

    # 实例级替换：路由通过 get_task_manager() 取到的就是这个单例；
    # 用 type(manager) 打补丁会把 self 一并注入，与调用点签名不符。
    monkeypatch.setattr(manager, "get_task_info", _fake_get_task_info)
    monkeypatch.setattr(manager, "get_task_pages", _fake_get_task_pages)
    monkeypatch.setattr(manager, "get_task_page", _fake_get_task_page)

    # 1) 任务详情
    detail = client.get("/api/tasks/s12-task")
    assert detail.status_code == 200, detail.text
    assert "sk-live-should-never-leak" not in detail.text
    assert "/tmp/upload_secret_page.pdf" not in detail.text
    detail_data = detail.json()["data"]
    assert detail_data["error_message"] == "任务处理失败，请稍后重试或联系管理员"
    assert detail_data["page_results"][0]["error_message"] == "任务处理失败，请稍后重试或联系管理员"

    # 2) 分页列表
    pages = client.get("/api/tasks/s12-task/pages")
    assert pages.status_code == 200, pages.text
    assert "sk-live-should-never-leak" not in pages.text
    assert "/tmp/upload_secret_page.pdf" not in pages.text
    assert pages.json()["data"]["pages"][0]["error_message"] == "任务处理失败，请稍后重试或联系管理员"

    # 3) 单页详情
    page = client.get("/api/tasks/s12-task/pages/1")
    assert page.status_code == 200, page.text
    assert "/tmp/upload_secret_page.pdf" not in page.text

    # 4) 批量状态
    batch = client.post("/api/tasks/batch/status", json={"task_ids": ["s12-task"]})
    assert batch.status_code == 200, batch.text
    assert "sk-live-should-never-leak" not in batch.text
    assert batch.json()["tasks"][0]["error_message"] == "任务处理失败，请稍后重试或联系管理员"

    # 5) 任务列表
    listing = client.get("/api/tasks")
    assert listing.status_code == 200, listing.text
    assert "sk-live-should-never-leak" not in listing.text
