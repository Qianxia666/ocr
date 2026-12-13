"""第二轮代码质量复审回归测试（2026-12-11）。

一个缺陷一条用例，命名前缀 P0/P1 与 findings/P4_code.md「第二轮复审」章节对齐。
每条用例都要求「失败即说明原缺陷回归」。
"""

import logging

SECRET_API_KEY = "sk-round2-CODE-leak-1a2b3c"


# ---------------------------------------------------------------- P0-1 日志脱敏
def test_p0_1_processor_init_log_does_not_leak_api_key(caplog):
    """初始化日志不得出现 api_key 明文，但必须保留可诊断的非敏感字段。"""
    import main

    static_api_config = {
        "api_base_url": "https://api.example.com/v1",
        "api_key": SECRET_API_KEY,
        "model": "ocr-model",
        "concurrency": 3,
    }

    with caplog.at_level(logging.WARNING, logger="main"):
        main._log_processor_init_config(main.RuntimeConfig(), static_api_config)

    assert SECRET_API_KEY not in caplog.text, "api_key 明文进入初始化日志"
    assert "***" in caplog.text, "敏感值应显示为脱敏占位符"
    assert "https://api.example.com/v1" in caplog.text, "非敏感字段应保留以便排障"
