"""基线安全响应头回归（S-16）。

P4 此前全仓没有任何 ``X-Content-Type-Options`` / ``X-Frame-Options`` /
``Content-Security-Policy`` / ``Referrer-Policy`` 下发点，属 P1 缺陷：

- 无 ``nosniff``：上传 / 回显类接口返回的内容可被浏览器按内容嗅探成 HTML 执行；
- 无 ``X-Frame-Options``：任意站点可 iframe 嵌套本站做点击劫持；
- 无 ``Referrer-Policy``：路由形如 ``/<PASSWORD>/api/...``，访问外链时密码段
  会随 Referer 泄漏出去。

本文件断言 ``main.add_security_headers`` 对**每一条**响应都生效，覆盖三种典型
响应形态：JSON 接口（``/health``）、HTML 首页（``/``）、文档页（``/docs``）。

同时锁住「CSP 不许写死 script-src」这条约束：本仓库 13 个模板大量内联
``<script>``，一旦有人把严格 CSP 抄进来，内联脚本会被浏览器拒绝执行。这里用
``assert "script-src" not in csp`` 把该约束固化下来，防止回归。
"""

import pytest
from fastapi.testclient import TestClient

# 三条覆盖不同响应形态的路径：(路径, 用途说明)
HEADER_PROBES = (
    ("/health", "JSON 探活接口"),
    ("/", "HTML 首页模板"),
    ("/docs", "Swagger UI 文档页"),
)


@pytest.fixture(scope="module")
def client():
    from main import app

    with TestClient(app) as test_client:
        yield test_client


@pytest.mark.parametrize(("path", "label"), HEADER_PROBES)
def test_security_headers_present(client, path, label):
    """每条响应都必须同时带上四个基线头 + 最小化 CSP。"""
    response = client.get(path)
    assert response.status_code == 200, f"{path}（{label}）应可匿名访问，实际 {response.status_code}"

    headers = response.headers
    assert headers.get("x-content-type-options") == "nosniff", f"{path} 缺少 nosniff"
    assert headers.get("x-frame-options") == "DENY", f"{path} 缺少 X-Frame-Options: DENY"
    assert headers.get("referrer-policy") == "no-referrer", f"{path} 缺少 Referrer-Policy: no-referrer"

    permissions_policy = headers.get("permissions-policy")
    assert permissions_policy is not None, f"{path} 缺少 Permissions-Policy"
    for directive in ("camera=()", "microphone=()", "geolocation=()"):
        assert directive in permissions_policy, f"{path} 的 Permissions-Policy 缺少 {directive}"


@pytest.mark.parametrize(("path", "label"), HEADER_PROBES)
def test_csp_is_minimal_and_does_not_break_inline_scripts(client, path, label):
    """CSP 只允许 frame-ancestors / base-uri，绝不允许收窄到 script-src。"""
    csp = client.get(path).headers.get("content-security-policy")
    assert csp is not None, f"{path} 缺少 Content-Security-Policy"

    assert "frame-ancestors 'none'" in csp, f"{path} 的 CSP 缺少 frame-ancestors 'none'"
    assert "base-uri 'self'" in csp, f"{path} 的 CSP 缺少 base-uri 'self'"

    # 关键约束：模板里全是内联 <script>，任何 script-src 都会打断它们。
    assert "script-src" not in csp, f"{path} 的 CSP 出现了 script-src，会阻断模板内联脚本：{csp}"


def test_headers_also_apply_to_error_responses(client):
    """中间件在最外层：404 这类错误响应同样要带安全头。

    缺了这条，未命中的路径就是一个「没有防护的页面」，攻击面比正常页面更宽。
    """
    response = client.get("/api/definitely-not-a-route-9f3c")
    assert response.status_code == 404
    assert response.headers.get("x-content-type-options") == "nosniff"
    assert response.headers.get("x-frame-options") == "DENY"


def test_existing_header_from_route_is_not_overwritten():
    """setdefault 语义：上游已显式设置的同名头不被中间件覆盖。

    用独立 app 承接一条自设 CSP 的路由，验证中间件不会把它改写成最小化 CSP。
    """
    from fastapi import FastAPI
    from fastapi.responses import PlainTextResponse
    from fastapi.testclient import TestClient as LocalTestClient

    from main import add_security_headers

    probe = FastAPI()
    probe.middleware("http")(add_security_headers)

    @probe.get("/strict")
    async def strict():
        return PlainTextResponse(
            "ok",
            headers={"Content-Security-Policy": "default-src 'none'"},
        )

    with LocalTestClient(probe) as local_client:
        headers = local_client.get("/strict").headers

    assert headers.get("content-security-policy") == "default-src 'none'"
    # 其余未被上游设置的基线头依然补齐
    assert headers.get("x-frame-options") == "DENY"
    assert headers.get("x-content-type-options") == "nosniff"
