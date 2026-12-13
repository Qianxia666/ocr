"""第 9 轮安全回归：反向代理模式下客户端 IP 的取值方向。

``X-Forwarded-For`` 的左侧是客户端可伪造的内容，反向代理只会把真实地址
**追加**到末尾。如果取首个地址，攻击者每次换一个值就能拿到全新的限流 key，
登录限速与 IP 滥用检测形同虚设。这里直接断言 ``get_client_ip`` 只采信最右一跳。
"""

from starlette.requests import Request

import main as main_module


def _request(forwarded=None, real_ip=None):
    headers = []
    if forwarded is not None:
        headers.append((b"x-forwarded-for", forwarded.encode()))
    if real_ip is not None:
        headers.append((b"x-real-ip", real_ip.encode()))
    scope = {
        "type": "http",
        "method": "GET",
        "path": "/",
        "query_string": b"",
        "scheme": "http",
        "server": ("testserver", 80),
        "client": ("127.0.0.1", 12345),
        "headers": headers,
    }
    return Request(scope)


def test_proxy_headers_are_ignored_by_default(monkeypatch):
    monkeypatch.delenv("TRUST_PROXY_HEADERS", raising=False)

    request = _request(forwarded="203.0.113.9, 10.0.0.1")

    assert main_module.get_client_ip(request) == "127.0.0.1"


def test_rightmost_forwarded_for_wins(monkeypatch):
    monkeypatch.setenv("TRUST_PROXY_HEADERS", "true")

    request = _request(forwarded="203.0.113.9, 198.51.100.7, 10.0.0.1")

    # 最左两跳均为客户端可伪造；只有代理追加的最右一跳可信。
    assert main_module.get_client_ip(request) == "10.0.0.1"


def test_invalid_trailing_hop_falls_back_to_previous_valid_ip(monkeypatch):
    monkeypatch.setenv("TRUST_PROXY_HEADERS", "true")

    request = _request(forwarded="203.0.113.9, 10.0.0.1, not-an-ip")

    assert main_module.get_client_ip(request) == "10.0.0.1"


def test_x_real_ip_is_used_when_forwarded_for_missing(monkeypatch):
    monkeypatch.setenv("TRUST_PROXY_HEADERS", "true")

    request = _request(real_ip="10.0.0.9")

    assert main_module.get_client_ip(request) == "10.0.0.9"
