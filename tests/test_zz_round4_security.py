"""第 4 轮安全回归：S2-05 / S2-14 修复后的「已不可利用」证据。

三个此前停在「有实现但没有接入 / 有隐式豁免」状态的风险点：

* **S2-05**：``core/url_security.validate_api_base_url`` 之前只接在
  ``build_ocr_request_config``（OCR 主链路）与启动自检上，
  ``main.process_image``、``core/content_moderator._ai_moderation``、
  ``PageProcessor._precheck_api_connection`` 这三条**独立出网点**都直接拿
  ``api_base_url`` 拼 URL 出网。本文件对每条出口都用真实载荷验证：恶意目标
  被拒且**一个请求都没发出去**（``session.calls == []``）。
* **S2-14**：CSRF 同源校验此前会因 ``DATABASE_PATH`` 含 ``ocr-tests-`` 而隐式豁免，
  现在必须显式开环境变量才生效。

用例只做行为断言，不改被测实现。
"""

import io

import pytest
from PIL import Image

from core.url_security import UnsafeAPIBaseURLError, clear_resolution_cache

# 恶意目标：云元数据（link-local）+ 不在白名单的外部域名 + 非 http(s) scheme
MALICIOUS_BASE_URLS = (
    "http://169.254.169.254/latest/meta-data/",
    "https://169.254.169.254/latest/meta-data/",
    "https://evil.example.com/v1",
    "file:///etc/passwd",
)


@pytest.fixture(autouse=True)
def _clean_resolution_cache():
    """DNS 结果在进程内有 5 分钟缓存，逐用例清空，避免用例互相污染。"""
    clear_resolution_cache()
    yield
    clear_resolution_cache()


def _tiny_png() -> bytes:
    buffer = io.BytesIO()
    Image.new("RGB", (2, 2), "white").save(buffer, format="PNG")
    return buffer.getvalue()


class _FakeApiRuntimeConfig:
    """替身：只需要 ``get_config``，行为与 ``core.runtime_settings.ApiRuntimeConfig`` 一致。"""

    def __init__(self, base_url, api_key="sk-test-not-real", model="gpt-4o"):
        self._cfg = {"api_base_url": base_url, "api_key": api_key, "model": model}

    def get_config(self, key):
        return self._cfg.get(key, "")


class _FakeResponse:
    status = 200

    def __init__(self, payload):
        self._payload = payload

    async def json(self):
        return {"choices": [{"message": {"content": self._payload}}]}


class _RecordingSession:
    """记录每次出网 URL；用于证明「拒绝时一个请求都没发」。"""

    def __init__(self, payload="OK"):
        self.calls = []
        self._payload = payload

    async def post(self, url, **kwargs):
        self.calls.append(url)
        return _FakeResponse(self._payload)


# ---------------------------------------------------------------------------
# S2-05 ①：main.process_image（最老的 OCR 出网点，请求带 Bearer api_key）
# ---------------------------------------------------------------------------
@pytest.mark.asyncio
@pytest.mark.parametrize("bad_url", MALICIOUS_BASE_URLS)
async def test_process_image_rejects_unsafe_base_url(monkeypatch, bad_url):
    import main as main_module

    monkeypatch.setattr(
        main_module, "api_runtime_config", _FakeApiRuntimeConfig(bad_url)
    )
    session = _RecordingSession()

    with pytest.raises(UnsafeAPIBaseURLError):
        await main_module.process_image(
            session, _tiny_png(), __import__("asyncio").Semaphore(1), max_retries=1
        )

    assert session.calls == [], f"恶意目标仍被请求: {session.calls}"


@pytest.mark.asyncio
async def test_process_image_allows_whitelisted_host(monkeypatch):
    """反向确认：白名单内的域名仍能正常出网，证明拒绝不是「请求写错」。"""
    import asyncio

    import main as main_module

    monkeypatch.setattr(
        main_module,
        "api_runtime_config",
        _FakeApiRuntimeConfig("https://api.siliconflow.cn/v1"),
    )
    session = _RecordingSession()

    result = await main_module.process_image(
        session, _tiny_png(), asyncio.Semaphore(1), max_retries=1
    )

    assert result == "OK"
    assert session.calls == ["https://api.siliconflow.cn/v1/v1/chat/completions"]


# ---------------------------------------------------------------------------
# S2-05 ②：core.content_moderator._ai_moderation（MODERATION_API_BASE_URL 同样带凭据）
# ---------------------------------------------------------------------------
class _FakeModerationConfig:
    def __init__(self, base_url):
        self._cfg = {
            "api_base_url": base_url,
            "api_key": "sk-test-not-real",
            "model": "gpt-4o-mini",
            "system_prompt": "moderation prompt",
        }

    def get_config(self, key):
        return self._cfg.get(key)


@pytest.mark.asyncio
@pytest.mark.parametrize("bad_url", MALICIOUS_BASE_URLS)
async def test_moderation_rejects_unsafe_base_url(bad_url, caplog):
    from core.content_moderator import ContentModerator

    moderator = ContentModerator(_FakeModerationConfig(bad_url))

    with caplog.at_level("ERROR"), pytest.raises(UnsafeAPIBaseURLError) as exc:
        await moderator._ai_moderation("待审查内容", "task-s2-05")

    # 对外文案不含具体 host（避免把配置/内网信息回显给内容作者）
    assert bad_url not in str(exc.value)
    # 但服务端日志必须留痕，且不用「静默降级」的方式跳过校验
    assert any("S2-05" in record.message for record in caplog.records)


# ---------------------------------------------------------------------------
# S2-05 ③：PageProcessor._precheck_api_connection（独立出网点，自带 Authorization）
# ---------------------------------------------------------------------------
class _DummyPageProcessor:
    """只补齐预检查用到的属性，避免构造完整 PageProcessor（要 aiohttp/PDF 依赖）。"""

    health_check_interval = 300
    _last_health_check_ok = True
    _last_health_check_ts = 0.0

    async def _get_session(self):  # pragma: no cover - 不应被调用
        raise AssertionError("预检查在校验阶段就应拒绝，不应建立 HTTP 会话")


@pytest.mark.asyncio
@pytest.mark.parametrize("bad_url", MALICIOUS_BASE_URLS)
async def test_precheck_rejects_unsafe_base_url(bad_url):
    from core.page_processor import PageProcessor

    dummy = _DummyPageProcessor()
    with pytest.raises(UnsafeAPIBaseURLError):
        await PageProcessor._precheck_api_connection(dummy, bad_url, "sk-test-not-real", force=True)

    assert dummy._last_health_check_ok is False


# ---------------------------------------------------------------------------
# S2-14：Origin 校验豁免必须显式开关，不再由 DATABASE_PATH 隐式生效
# ---------------------------------------------------------------------------
def test_origin_exemption_ignores_database_path(monkeypatch):
    """即便 DATABASE_PATH 含 ``ocr-tests-``（conftest 就是这个前缀），默认也不豁免。"""
    import main as main_module

    monkeypatch.delenv("OCR_ALLOW_ORIGIN_CHECK_DISABLED", raising=False)
    monkeypatch.delenv("DISABLE_ORIGIN_CHECK", raising=False)
    monkeypatch.setenv("DATABASE_PATH", "/tmp/ocr-tests-abc123/tasks.db")

    assert main_module._origin_check_disabled() is False


def test_origin_exemption_requires_explicit_switch(monkeypatch):
    import main as main_module

    monkeypatch.delenv("DISABLE_ORIGIN_CHECK", raising=False)
    monkeypatch.setenv("OCR_ALLOW_ORIGIN_CHECK_DISABLED", "true")
    assert main_module._origin_check_disabled() is True

    monkeypatch.delenv("OCR_ALLOW_ORIGIN_CHECK_DISABLED", raising=False)
    monkeypatch.setenv("DISABLE_ORIGIN_CHECK", "1")  # 历史名仍需兼容
    assert main_module._origin_check_disabled() is True

    # 非法值不算开启（不能靠随便写点东西就关掉校验）
    monkeypatch.setenv("OCR_ALLOW_ORIGIN_CHECK_DISABLED", "maybe")
    monkeypatch.setenv("DISABLE_ORIGIN_CHECK", "disabled")
    assert main_module._origin_check_disabled() is False


@pytest.fixture(scope="module")
def client():
    """不进入 lifespan：跨站请求在中间件层就被 403，用不到数据库。"""
    from fastapi.testclient import TestClient

    from main import app

    return TestClient(app)


def test_cross_site_post_still_rejected_without_exemption(client, monkeypatch):
    """默认环境（无显式开关 + ocr-tests- 数据库路径）下，跨站 POST 必须仍被 403。"""
    monkeypatch.delenv("OCR_ALLOW_ORIGIN_CHECK_DISABLED", raising=False)
    monkeypatch.delenv("DISABLE_ORIGIN_CHECK", raising=False)
    monkeypatch.setenv("DATABASE_PATH", "/tmp/ocr-tests-abc123/tasks.db")

    response = client.post(
        "/api/auth/login",
        json={"username": "s214_probe", "password": "WrongPass123"},
        headers={"Origin": "https://evil.example"},
    )

    assert response.status_code == 403, response.text
    assert response.json()["detail"] == "跨站请求被拒绝"
