"""S2-05：OCR 上游 ``api_base_url`` 白名单校验（SSRF 收敛）。

威胁模型：``api_base_url`` 来自环境变量（``API_BASE_URL``）或管理员运行时配置
（``core/runtime_settings.ApiRuntimeConfig``）。服务端会用该地址发起
``POST {base}/v1/chat/completions``（``core/ocr_client.py``）与 ``GET {base}/v1/models``
（``core/page_processor.py``），并把响应体带回前端。若该值可被指向
``169.254.169.254``（云元数据）、内网服务或 ``file://``，就构成 SSRF / 凭据外泄面。

策略（保守默认，fail-closed）：

1. scheme 只允许 ``https``；``http`` 仅在「显式开发开关 ``ALLOW_HTTP_API_BASE_URL=1``
   + 目标解析到回环地址」时放行（本地 LLM 场景），生产默认关闭；
2. 拒绝带 userinfo（``https://user:pass@host``）、空白/控制字符、空 host 的 URL；
3. IP 字面量必须落在公网地址段（拒绝 private / loopback / link_local / reserved /
   multicast / unspecified，``169.254.0.0/16`` 属 link_local 被拒）；
4. host 必须在白名单内：默认 ``api.openai.com``、``api.siliconflow.cn``，
   可用 ``ALLOWED_API_BASE_HOSTS``（逗号分隔）追加；以 ``.`` 开头的条目表示后缀匹配
   （如 ``.example.com`` 覆盖 ``api.example.com``）；
5. 白名单域名再做一次 DNS 解析，任一地址落在非公网段即拒绝（防 hosts 劫持 /
   内网 DNS 把可信域名指到 ``10.x``）；解析失败时放行（离线开发），真正的失败会由
   上游请求自身报错，不改变安全结论。

该模块不依赖任何项目内其它模块，便于测试直接导入。
"""

from __future__ import annotations

import ipaddress
import logging
import os
import socket
import time
from collections.abc import Iterable, Sequence
from urllib.parse import urlsplit

logger = logging.getLogger(__name__)

# 默认白名单：本项目文档/示例里出现过的服务商域
DEFAULT_ALLOWED_HOSTS: Sequence[str] = (
    "api.openai.com",
    "api.siliconflow.cn",
)

ALLOWED_HOSTS_ENV = "ALLOWED_API_BASE_HOSTS"
ALLOW_HTTP_ENV = "ALLOW_HTTP_API_BASE_URL"

_TRUE_VALUES = frozenset({"1", "true", "yes", "on"})
_LOOPBACK_HOSTS = frozenset({"localhost", "127.0.0.1", "::1", "[::1]"})
_FORBIDDEN_CHARS = ("\n", "\r", "\x00", "\t", " ")


class UnsafeAPIBaseURLError(ValueError):
    """``api_base_url`` 指向了不允许的目标（SSRF 防护触发）。"""


def _env_true(name: str) -> bool:
    return (os.getenv(name) or "").strip().lower() in _TRUE_VALUES


def _normalize_entry(raw: str) -> str | None:
    """把白名单条目归一化为 ``host`` 或 ``.suffix``，非法条目返回 None。"""
    entry = (raw or "").strip().lower()
    if not entry:
        return None
    if "://" in entry:  # 容忍误写成 URL
        try:
            entry = (urlsplit(entry).hostname or "").strip().lower()
        except ValueError:
            return None
    entry = entry.rstrip("/").rstrip(".")
    if not entry or "/" in entry or "@" in entry:
        return None
    if entry.startswith("*."):
        entry = "." + entry[2:]
    return entry or None


def allowed_hosts_env() -> tuple:
    """默认白名单 + ``ALLOWED_API_BASE_HOSTS`` 追加条目（去重、保序）。"""
    entries: list[str] = list(DEFAULT_ALLOWED_HOSTS)
    for raw in (os.getenv(ALLOWED_HOSTS_ENV) or "").split(","):
        entry = _normalize_entry(raw)
        if entry and entry not in entries:
            logger.info("S2-05 追加 OCR base_url 白名单条目: %s", entry)
            entries.append(entry)
    return tuple(entries)


def _is_allowed_host(host: str, entries: Iterable[str]) -> bool:
    for entry in entries:
        if entry == host:
            return True
        if entry.startswith(".") and (host == entry[1:] or host.endswith(entry)):
            return True
    return False


def is_public_ip(ip: ipaddress.IPv4Address | ipaddress.IPv6Address) -> bool:
    """公网地址判定：私有 / 回环 / 链路本地 / 保留 / 组播 / 未指定一律为 False。"""
    if (
        ip.is_private
        or ip.is_loopback
        or ip.is_link_local
        or ip.is_reserved
        or ip.is_multicast
        or ip.is_unspecified
    ):
        return False
    is_global = getattr(ip, "is_global", None)
    return True if is_global is None else bool(is_global)


def _as_ip(host: str):
    try:
        return ipaddress.ip_address(host.strip("[]"))
    except ValueError:
        return None


_RESOLVE_CACHE_TTL_SECONDS = 300.0
# host -> (monotonic_ts, addresses)。校验发生在每个 OCR 任务的热路径上，
# 逐次 getaddrinfo 会阻塞事件循环；同 host 结果缓存 5 分钟。
_RESOLVE_CACHE: dict[str, tuple[float, list]] = {}


def _resolve_uncached(host: str) -> list:
    try:
        infos = socket.getaddrinfo(host, None)
    except (socket.gaierror, UnicodeError, OSError, ValueError):
        return []
    addresses = []
    for info in infos:
        try:
            addresses.append(ipaddress.ip_address(info[4][0]))
        except (IndexError, ValueError):
            continue
    return addresses


def _resolve_host(host: str) -> list:
    """解析 host 的全部 A/AAAA 地址；失败返回空列表（离线开发不阻断）。

    结果按 ``_RESOLVE_CACHE_TTL_SECONDS`` 缓存，避免热路径反复做阻塞式 DNS。
    """
    now = time.monotonic()
    cached = _RESOLVE_CACHE.get(host)
    if cached is not None and (now - cached[0]) < _RESOLVE_CACHE_TTL_SECONDS:
        return cached[1]
    addresses = _resolve_uncached(host)
    _RESOLVE_CACHE[host] = (now, addresses)
    return addresses


def clear_resolution_cache() -> None:
    """清空 DNS 解析缓存（测试与配置热更新后调用）。"""
    _RESOLVE_CACHE.clear()


def validate_api_base_url(
    url: str,
    *,
    allowed_hosts: Sequence[str] | None = None,
    allow_http: bool | None = None,
    resolve: bool = True,
) -> str:
    """校验 ``api_base_url``，通过则原样返回（去首尾空白）。

    失败抛 :class:`UnsafeAPIBaseURLError`（``ValueError`` 子类），
    调用方应把它当成配置错误处理，不要回显完整 URL 给终端用户。
    """
    raw = (url or "").strip()
    if not raw:
        raise UnsafeAPIBaseURLError("OCR API base_url 为空")

    for char in _FORBIDDEN_CHARS:
        if char in raw:
            raise UnsafeAPIBaseURLError("OCR API base_url 含空白或控制字符")

    try:
        parts = urlsplit(raw)
        host = (parts.hostname or "").strip().lower()
        has_userinfo = bool(parts.username or parts.password)
    except ValueError as exc:  # 畸形端口等
        raise UnsafeAPIBaseURLError(f"OCR API base_url 无法解析: {exc}") from None

    entries = tuple(allowed_hosts) if allowed_hosts is not None else allowed_hosts_env()
    http_enabled = _env_true(ALLOW_HTTP_ENV) if allow_http is None else bool(allow_http)

    if has_userinfo:
        raise UnsafeAPIBaseURLError("OCR API base_url 不得内嵌账号口令（userinfo）")

    scheme = (parts.scheme or "").lower()
    if scheme not in {"http", "https"}:
        raise UnsafeAPIBaseURLError(
            f"OCR API base_url 只允许 http(s)，实际 scheme={scheme or '(空)'}"
        )

    if not host:
        raise UnsafeAPIBaseURLError("OCR API base_url 缺少主机名")

    ip = _as_ip(host)
    is_loopback_target = host in _LOOPBACK_HOSTS or (ip is not None and ip.is_loopback)

    if scheme == "http":
        if not http_enabled:
            raise UnsafeAPIBaseURLError(
                "生产默认只允许 https；本地 http 开发需显式设置 ALLOW_HTTP_API_BASE_URL=1"
            )
        if not is_loopback_target:
            raise UnsafeAPIBaseURLError(
                f"即使开启 http，也只允许回环地址（本地开发），拒绝: {host}"
            )

    if ip is not None:
        if not is_public_ip(ip):
            raise UnsafeAPIBaseURLError(f"拒绝访问非公网 IP 目标: {host}")
    elif is_loopback_target:
        raise UnsafeAPIBaseURLError(
            f"拒绝访问回环地址: {host}（本地开发请用 http://127.0.0.1 并开启 ALLOW_HTTP_API_BASE_URL=1）"
        )

    # 回环 + 显式 http 开发开关：跳过白名单（本地 LLM 没有稳定域名）
    if not (scheme == "http" and http_enabled and is_loopback_target):
        if not _is_allowed_host(host, entries):
            raise UnsafeAPIBaseURLError(
                f"host 不在白名单: {host}（如需新增，写入 ALLOWED_API_BASE_HOSTS，逗号分隔）"
            )
        if resolve:
            addresses = _resolve_host(host)
            if addresses:
                unsafe = [str(addr) for addr in addresses if not is_public_ip(addr)]
                if unsafe:
                    raise UnsafeAPIBaseURLError(
                        f"域名 {host} 解析到非公网地址，拒绝: {unsafe[:3]}"
                    )

    return raw
