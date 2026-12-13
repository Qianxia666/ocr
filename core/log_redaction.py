"""日志脱敏工具。

统一约束：任何「配置快照进日志」的场景都必须先过这一层，
避免 api_key / token / password 之类的值以明文落到磁盘或日志采集系统。

只做脱敏，不改动传入的 dict（返回新对象），保证调用方仍然持有真实配置。
"""

from typing import Any

# 命中即视为敏感键；用子串匹配以覆盖 api_key / APIKEY / access_token 等变体
SENSITIVE_KEY_MARKERS = (
    "api_key",
    "apikey",
    "secret",
    "token",
    "password",
)

MASKED_VALUE = "***"
EMPTY_VALUE = "<empty>"


def is_sensitive_key(key: Any) -> bool:
    """判断配置键是否敏感（大小写不敏感的子串匹配）。"""
    lowered = str(key).lower()
    return any(marker in lowered for marker in SENSITIVE_KEY_MARKERS)


def redact_for_log(config: dict[str, Any]) -> dict[str, Any]:
    """返回仅供日志使用的副本：敏感键有值时为 ``***``，空值为 ``<empty>``。"""
    if not isinstance(config, dict):
        return config

    redacted: dict[str, Any] = {}
    for key, value in config.items():
        if is_sensitive_key(key):
            redacted[key] = MASKED_VALUE if value else EMPTY_VALUE
        else:
            redacted[key] = value
    return redacted
