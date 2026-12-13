"""第 3 轮安全回归：OCR base_url SSRF 防护 + ``/test-login`` 调试入口守卫。

覆盖两个此前「有实现、零测试」的风险点：

1. ``core.url_security.validate_api_base_url``（已接在
   ``core/page_processor.py`` / ``core/ocr_policy.py`` 上，但没有任何用例锁死行为）；
2. ``main.py`` 的 ``/test-login`` 路由（原先是裸页面，生产环境直接可访问）。

用例只做行为断言，不修改被测实现。
"""

import pytest

from core.url_security import (
    UnsafeAPIBaseURLError,
    clear_resolution_cache,
    validate_api_base_url,
)


@pytest.fixture(autouse=True)
def _clean_resolution_cache():
    """DNS 结果有 5 分钟进程内缓存，逐用例清空，避免用例间相互污染。"""
    clear_resolution_cache()
    yield
    clear_resolution_cache()


# ---------------------------------------------------------------------------
# ① SSRF：合法目标放行
# ---------------------------------------------------------------------------
def test_allow_whitelisted_https_host():
    """默认白名单内的生产服务商域必须通过，并返回去首尾空白的规范化 URL。"""
    url = "https://api.siliconflow.cn/v1/ocr"
    assert validate_api_base_url(url) == url

    # 首尾空白被裁掉（不作为拒绝条件），返回值是规范化后的 URL
    assert validate_api_base_url(f"  {url}  ") == url


# ---------------------------------------------------------------------------
# ② SSRF：云元数据地址（169.254.0.0/16 link_local）
# ---------------------------------------------------------------------------
def test_reject_cloud_metadata_ip():
    # 明文 http：先被 scheme 闸门（默认未开 ALLOW_HTTP_API_BASE_URL）拦下
    with pytest.raises(UnsafeAPIBaseURLError) as exc_http:
        validate_api_base_url("http://169.254.169.254/latest/meta-data/")
    assert "https" in str(exc_http.value)

    # https：继续走到 IP 段判定，必须点名这个 link_local 元数据地址
    with pytest.raises(UnsafeAPIBaseURLError) as exc_https:
        validate_api_base_url("https://169.254.169.254/latest/meta-data/")
    assert "169.254.169.254" in str(exc_https.value)


# ---------------------------------------------------------------------------
# ③ SSRF：回环地址 + 明文 http（默认未开 http 开发开关）
# ---------------------------------------------------------------------------
def test_reject_loopback_http_target():
    with pytest.raises(UnsafeAPIBaseURLError) as exc:
        validate_api_base_url("http://127.0.0.1:8080/v1")
    assert "https" in str(exc.value)


def test_reject_loopback_https_target():
    """即使走 https，回环/私网地址也不在白名单且非公网，必须拒绝。"""
    with pytest.raises(UnsafeAPIBaseURLError) as exc:
        validate_api_base_url("https://127.0.0.1:8080/v1")
    assert "127.0.0.1" in str(exc.value)


# ---------------------------------------------------------------------------
# ④ SSRF：非 http(s) scheme（file:// 本地文件读取）
# ---------------------------------------------------------------------------
def test_reject_file_scheme():
    with pytest.raises(UnsafeAPIBaseURLError) as exc:
        validate_api_base_url("file:///etc/passwd")
    assert "scheme" in str(exc.value)


# ---------------------------------------------------------------------------
# ⑤ SSRF：不在白名单的外部域名
# ---------------------------------------------------------------------------
def test_reject_host_not_in_whitelist():
    with pytest.raises(UnsafeAPIBaseURLError) as exc:
        validate_api_base_url("https://evil.example.com/v1")
    assert "白名单" in str(exc.value)


# ---------------------------------------------------------------------------
# ⑥ SSRF：ALLOWED_API_BASE_HOSTS 环境变量追加白名单后放行
# ---------------------------------------------------------------------------
def test_allowed_hosts_env_extends_whitelist(monkeypatch):
    monkeypatch.setenv("ALLOWED_API_BASE_HOSTS", "api.siliconflow.cn,llm.internal.example")
    clear_resolution_cache()
    url = "https://llm.internal.example/v1"
    assert validate_api_base_url(url) == url

    # 反向确认：撤销环境变量后同一目标重新被拒（证明放行确实来自环境变量）
    monkeypatch.delenv("ALLOWED_API_BASE_HOSTS", raising=False)
    clear_resolution_cache()
    with pytest.raises(UnsafeAPIBaseURLError):
        validate_api_base_url(url)


# ---------------------------------------------------------------------------
# ⑦ /test-login 调试入口守卫
# ---------------------------------------------------------------------------
@pytest.fixture(scope="module")
def client():
    """不进入 lifespan：这两个用例只验证路由层的 404/200 分支。"""
    from fastapi.testclient import TestClient

    from main import app

    return TestClient(app)


def test_test_login_page_hidden_by_default(client, monkeypatch):
    """缺省（生产）→ 该调试页按「不存在」处理，返回 404。"""
    monkeypatch.delenv("DEBUG", raising=False)
    response = client.get("/test-login")
    assert response.status_code == 404, response.text
    assert "Not Found" in response.text


def test_test_login_page_reachable_in_debug(client, monkeypatch):
    """DEBUG=true（显式开发模式）→ 返回 200 页面。"""
    monkeypatch.setenv("DEBUG", "true")
    response = client.get("/test-login")
    assert response.status_code == 200, response.text
