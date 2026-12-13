"""第 7 轮回归：SystemIntegration.execute_with_protection 的重试语义（P1）。

修复前的缺陷（core/system_integration.py:269-273，`except Exception:` 内只判断
`attempt == attempts_allowed - 1` 是否上抛，非末次一律吞掉继续下一轮）：

  1. error_handler 返回 should_retry=False 的异常仍被重试到 attempts_allowed 上限，
     "不可重试"的判定被完全绕过（例如 4xx / 格式错误也白跑三次）；
  2. 最终抛出的异常来自最后一次尝试，而不是首次"决定不重试"的那次，原始
     错误类型与信息可能被后续尝试的无关异常替换；
  3. 准备阶段（create_checkpoint / start_timeout）抛错同样被吞掉重试，末次才上抛，
     与"被保护的操作失败"混在同一条路径里。

本文件用假件（timeout_manager / error_handler / recovery_manager）把修复后的三条
语义钉死：不可重试立刻抛、可重试耗尽总次数、准备阶段失败可重试。
"""

from types import SimpleNamespace

import pytest

from core.system_integration import SystemIntegration


class _FakeTimeoutContext:
    def __init__(self, timeout_id: str) -> None:
        self.timeout_id = timeout_id
        self.elapsed_time = 0.0


class _FakeTimeoutManager:
    """记录 start/stop 调用；fail_start_times 指定前 N 次 start_timeout 抛错。"""

    def __init__(self, fail_start_times: int = 0) -> None:
        self.started: list[str] = []
        self.stopped: list[str] = []
        self._fail_start_times = fail_start_times

    async def start_timeout(self, timeout_id, level=None, task_id=None, metadata=None):
        if self._fail_start_times > 0:
            self._fail_start_times -= 1
            raise RuntimeError("timeout manager unavailable")
        self.started.append(timeout_id)
        return _FakeTimeoutContext(timeout_id)

    async def stop_timeout(self, timeout_id):
        self.stopped.append(timeout_id)
        return True


class _FakeRecoveryManager:
    def __init__(self) -> None:
        self.created = 0
        self.failed: list[tuple[str, str]] = []

    async def create_checkpoint(self, **kwargs):
        self.created += 1
        return f"cp-{kwargs.get('task_id', 'unknown')}"

    async def cleanup_checkpoint(self, checkpoint_id):
        return True

    async def mark_checkpoint_failed(self, checkpoint_id, error_message):
        self.failed.append((checkpoint_id, error_message))
        return True


class _FakeErrorHandler:
    def __init__(self, should_retry: bool) -> None:
        self._should_retry = should_retry
        self.calls = 0

    async def handle_error(self, exception, task_id=None, recovery_strategy="auto"):
        self.calls += 1
        return SimpleNamespace(should_retry=self._should_retry)


def _build(should_retry: bool, fail_start_times: int = 0):
    integration = SystemIntegration()
    integration.timeout_manager = _FakeTimeoutManager(fail_start_times)
    integration.recovery_manager = _FakeRecoveryManager()
    integration.error_handler = _FakeErrorHandler(should_retry)
    return integration


@pytest.mark.asyncio
async def test_non_retryable_error_raises_immediately():
    """should_retry=False：只执行一次，原始异常原样抛出，检查点被标记失败。"""
    integration = _build(should_retry=False)
    attempts: list[int] = []

    async def operation():
        attempts.append(1)
        raise ValueError("invalid document")

    with pytest.raises(ValueError, match="invalid document"):
        await integration.execute_with_protection("task-nr", operation, max_retries=3)

    assert len(attempts) == 1, "不可重试的异常不应被重试"
    assert integration.error_handler.calls == 1
    assert integration.recovery_manager.failed == [("cp-task-nr", "invalid document")]


@pytest.mark.asyncio
async def test_retryable_error_consumes_all_attempts():
    """should_retry=True：跑满 max_retries 次后抛出；末次不再询问 error_handler。"""
    integration = _build(should_retry=True)
    attempts: list[int] = []

    async def operation():
        attempts.append(1)
        raise ConnectionError("upstream reset")

    with pytest.raises(ConnectionError):
        await integration.execute_with_protection("task-rt", operation, max_retries=3)

    assert len(attempts) == 3
    assert integration.error_handler.calls == 2, "末次尝试直接抛，不再调用 error_handler"


@pytest.mark.asyncio
async def test_timeout_still_retried_up_to_max_attempts():
    """超时沿用原语义：按总尝试次数重试，且每次都会 stop_timeout（不泄漏计时器）。"""
    integration = _build(should_retry=False)
    attempts: list[int] = []

    async def operation():
        attempts.append(1)
        raise TimeoutError("ocr api slow")

    with pytest.raises(TimeoutError):
        await integration.execute_with_protection("task-to", operation, max_retries=3)

    assert len(attempts) == 3
    assert len(integration.timeout_manager.started) == 3
    assert len(integration.timeout_manager.stopped) == 3, "每次尝试的计时器都必须被停掉"


@pytest.mark.asyncio
async def test_setup_failure_is_retried_then_succeeds():
    """准备阶段失败不是业务失败：重试后成功，操作只被调用一次。"""
    integration = _build(should_retry=False, fail_start_times=1)
    attempts: list[int] = []

    async def operation():
        attempts.append(1)
        return "ok"

    result = await integration.execute_with_protection("task-su", operation, max_retries=3)

    assert result == "ok"
    assert len(attempts) == 1
    assert integration.error_handler.calls == 0
