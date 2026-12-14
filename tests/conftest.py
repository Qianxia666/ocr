import os
import sys
import tempfile
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

# 在导入任何项目模块之前隔离数据库，避免测试写入仓库内的 data/tasks.db
os.environ.setdefault(
    "DATABASE_PATH",
    os.path.join(tempfile.mkdtemp(prefix="ocr-tests-"), "tasks.db"),
)
os.environ.setdefault("PASSWORD", "")
os.environ.setdefault("OPENAI_API_KEY", "")
# 生产默认 fail-secure（core/auth.py:14 缺省即 Secure）；但 TestClient 的 base_url 是
# http://testserver，httpx 不会回传 Secure Cookie，所有登录态用例都会 401。
# 测试环境显式降级：真实环境变量仍可覆盖（setdefault）。
os.environ.setdefault("SESSION_COOKIE_SECURE", "false")


@pytest.fixture(autouse=True)
def _fresh_register_limiter():
    """每个用例换一个全新的注册/登录限速器。

    注册与登录限速都按客户端 IP 计数，而所有用例都来自同一个 ``testclient`` IP：
    共用进程内单例会让前序用例的尝试次数累加到后面的用例上（明明只有一两次
    注册/登录却收到 429）。按用例重置后，限速只在单个用例内部生效。
    """
    import main as main_module
    from core.rate_limit import SlidingWindowLimiter

    main_module.register_limiter = SlidingWindowLimiter(max_attempts=5, window_seconds=600)
    main_module.login_limiter = SlidingWindowLimiter(max_attempts=10, window_seconds=60)
    yield
