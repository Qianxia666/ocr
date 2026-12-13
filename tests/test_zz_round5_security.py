"""第 5 轮安全回归：S2-05 / S2-09 / S2-14 的「已不可利用」证据。

本轮补齐的三处：

1. **S2-05**：``core/ocr_client.request_ocr_markdown`` 是**真正发出 HTTP 的位置**
   （``POST {base}/v1/chat/completions``，带 ``Authorization: Bearer <api_key>``）。
   它接受的 ``OCRRequestConfig`` 是公开 dataclass，任何新增调用方都能直接构造，
   从而绕过 ``build_ocr_request_config`` 里已有的白名单校验。现在终点自身也校验：
   恶意目标被拒、记 ERROR，且**一个请求都没发出去**（``session.calls == []``）。
2. **S2-09**：``.github/workflows/*.yml`` 里的 ``uses:`` 必须固定到 40 位 commit
   SHA，不允许 ``@v4`` / ``@main`` 这类浮动 tag —— 上游被劫持或维护者误推时，
   浮动 tag 会在 CI 里静默执行新代码（流水线内可读取仓库 secrets）。
3. **S2-14**：CSRF 同源校验的豁免必须**显式**开环境变量才生效。旧实现里
   ``DATABASE_PATH`` 含 ``ocr-tests-`` 就自动关闭，等于「改一个路径就能静默关掉
   第二层防护」。这里在 conftest 给出的真实测试环境（DATABASE_PATH 正是
   ``ocr-tests-*``）下、**不 monkeypatch 任何实现**，直接跑一次跨站 POST，
   要求拿到 403。
"""

import io
import re
from pathlib import Path

import pytest
from PIL import Image

from core.ocr_client import OCRRequestConfig, request_ocr_markdown
from core.url_security import UnsafeAPIBaseURLError, clear_resolution_cache

REPO_ROOT = Path(__file__).resolve().parents[1]

# 恶意目标：云元数据（link-local）、外部非白名单域名、内网段、非 http(s) scheme
MALICIOUS_BASE_URLS = (
    "http://169.254.169.254/",
    "https://169.254.169.254/latest/meta-data/",
    "http://evil.example.com/",
    "https://evil.example.com/v1",
    "http://10.0.0.5/v1",
    "file:///etc/passwd",
)


@pytest.fixture(autouse=True)
def _clean_resolution_cache():
    clear_resolution_cache()
    yield
    clear_resolution_cache()


def _tiny_png() -> bytes:
    buffer = io.BytesIO()
    Image.new("RGB", (2, 2), "white").save(buffer, format="PNG")
    return buffer.getvalue()


class _FakeResponse:
    status = 200

    def __init__(self, payload):
        self._payload = payload

    async def json(self):
        return {"choices": [{"message": {"content": self._payload}}]}


class _RecordingSession:
    """记录每次出网 URL，用来证明「被拒时一个请求都没发」。"""

    def __init__(self, payload="# 识别结果"):
        self.calls = []
        self._payload = payload

    async def post(self, url, **kwargs):
        self.calls.append(url)
        return _FakeResponse(self._payload)


# ---------------------------------------------------------------------------
# S2-05：出网终点 request_ocr_markdown 自身拒绝恶意 api_base_url
# ---------------------------------------------------------------------------
@pytest.mark.asyncio
@pytest.mark.parametrize("bad_url", MALICIOUS_BASE_URLS)
async def test_ocr_request_sink_rejects_unsafe_base_url(bad_url, caplog):
    """直接构造 OCRRequestConfig（绕过 build_ocr_request_config）也必须被拒。"""
    session = _RecordingSession()
    config = OCRRequestConfig(
        api_base_url=bad_url,
        api_key="sk-test-not-real",
        model="gpt-4o",
        max_retries=1,
    )

    with (
        caplog.at_level("ERROR", logger="core.ocr_client"),
        pytest.raises(UnsafeAPIBaseURLError),
    ):
        await request_ocr_markdown(
            config,
            _tiny_png(),
            system_prompt="sys",
            user_prompt="usr",
            shared_session=session,
            logger=None,
            task_id="t-s2-05-sink",
        )

    assert session.calls == [], f"恶意目标仍被请求: {session.calls}"
    assert any("S2-05" in record.message for record in caplog.records), "拒绝必须留日志"


@pytest.mark.asyncio
async def test_ocr_request_sink_allows_whitelisted_host():
    """反向确认：白名单域名照常出网，证明拒绝不是「请求写坏了」。"""
    session = _RecordingSession(payload="# 识别结果")

    result = await request_ocr_markdown(
        OCRRequestConfig(
            api_base_url="https://api.siliconflow.cn/v1",
            api_key="sk-test-not-real",
            model="gpt-4o",
            max_retries=1,
        ),
        _tiny_png(),
        system_prompt="sys",
        user_prompt="usr",
        shared_session=session,
        logger=None,
        task_id="t-s2-05-sink-ok",
    )

    assert result == "# 识别结果"
    assert session.calls == ["https://api.siliconflow.cn/v1/v1/chat/completions"]


# ---------------------------------------------------------------------------
# S2-09：workflow 里的第三方 action 必须固定到 commit SHA
# ---------------------------------------------------------------------------
_SHA_PINNED = re.compile(r"^[^@\s]+@[0-9a-f]{40}$")


def test_s209_github_actions_are_pinned_to_commit_sha():
    workflows = sorted((REPO_ROOT / ".github" / "workflows").glob("*.yml"))
    assert workflows, "未找到 workflow 文件"

    floating = []
    total = 0
    for workflow in workflows:
        for lineno, line in enumerate(workflow.read_text(encoding="utf-8").splitlines(), 1):
            match = re.search(r"uses:\s*(\S+)", line)
            if not match:
                continue
            ref = match.group(1).strip().strip("'\"")
            if ref.startswith(("./", "docker://")):
                continue  # 本地 action / docker 镜像不走 tag 机制
            total += 1
            if not _SHA_PINNED.match(ref):
                floating.append(f"{workflow.name}:{lineno} {ref}")

    assert total > 0, "workflow 里没有第三方 action？断言失效"
    assert floating == [], f"存在浮动 tag 的第三方 action（必须改成 commit SHA）: {floating}"


def test_s209_dependabot_keeps_actions_pinned_config():
    """固定 SHA 后升级要靠 Dependabot 自动提 PR，否则等于冻结在旧版本。"""
    config = (REPO_ROOT / ".github" / "dependabot.yml").read_text(encoding="utf-8")
    assert "github-actions" in config
    assert "package-ecosystem" in config


# ---------------------------------------------------------------------------
# S2-14：默认环境（DATABASE_PATH 含 ocr-tests-）不再隐式豁免同源校验
# ---------------------------------------------------------------------------
@pytest.fixture()
def client():
    """不进入 lifespan：跨站请求在中间件层就被 403，用不到数据库。"""
    from fastapi.testclient import TestClient

    from main import app

    return TestClient(app)


def test_s214_implicit_database_path_exemption_is_gone(monkeypatch):
    import main as main_module

    # 不走 monkeypatch.setenv(DATABASE_PATH)：这里要的正是 conftest 给的
    # "<tmp>/ocr-tests-*/tasks.db"，旧实现会因此自动关闭校验。
    assert "ocr-tests-" in __import__("os").environ.get("DATABASE_PATH", "")
    monkeypatch.delenv("OCR_ALLOW_ORIGIN_CHECK_DISABLED", raising=False)
    monkeypatch.delenv("DISABLE_ORIGIN_CHECK", raising=False)

    assert main_module._origin_check_disabled() is False


def test_s214_cross_site_post_rejected_by_default_env(client, monkeypatch):
    """端到端：默认环境（无任何豁免开关）+ 测试库路径，跨站 POST 仍然 403。"""
    monkeypatch.delenv("OCR_ALLOW_ORIGIN_CHECK_DISABLED", raising=False)
    monkeypatch.delenv("DISABLE_ORIGIN_CHECK", raising=False)

    response = client.post(
        "/api/auth/login",
        json={"username": "s214_probe", "password": "AdminPass123"},
        headers={"Origin": "https://evil.example"},
    )

    assert response.status_code == 403, response.text
    assert response.json()["detail"] == "跨站请求被拒绝"
