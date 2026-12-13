"""服务端接口限速：纯内存滑动窗口计数器（无第三方依赖）。

设计取舍（为什么是 threading.Lock 而不是 asyncio.Lock）：
- 本模块被 FastAPI 的 async 路由调用，但同一进程内可能存在**多个事件循环**：
  uvicorn 主循环、`TestClient` 每次上下文都会新建循环、以及同步线程池里的调用方。
  `asyncio.Lock` 会绑定首次 acquire 时所在的循环，跨循环复用会抛
  "bound to a different event loop"；`threading.Lock` 不绑定循环，跨线程 / 跨循环
  天然安全。
- 临界区只有几次 deque 操作（微秒级），不涉及 IO，不会实质阻塞事件循环。
- 限速器没有 await 点，也不依赖协程调度，因此不存在「同一 key 的读改写被协程切换打断」
  的窗口。

内存边界：
- 每条 key 只保留窗口内的尝试时间戳，窗口外的时间戳在访问/定期清理时被剔除；
- 另有 `max_keys` 硬上限：超过时按插入顺序淘汰最旧的 key，避免被随机用户名刷爆内存。

多进程部署说明：状态在进程内，`gunicorn -w N` 时实际额度约为 `MAX × N`
（每个 worker 各算一份）。需要全局精确额度时应换成 Redis 等共享存储；
当前项目不允许新增依赖，故保持纯标准库实现，并在 .env.example 中注明。
"""

import logging
import math
import os
import threading
import time
from collections import deque

logger = logging.getLogger(__name__)

# 单条 key 的最大长度：超长用户名不应把内存顶到不可控
_MAX_KEY_LEN = 256
# 单个 key 的淘汰时间窗口检查间隔下限（秒），避免每次 allow() 都全表清理
_MIN_CLEANUP_INTERVAL = 30.0


def _env_bool(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw is None or not raw.strip():
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def _env_int(name: str, default: int, *, minimum: int = 1) -> int:
    raw = os.getenv(name)
    if raw is None or not raw.strip():
        return default
    try:
        value = int(raw)
    except (TypeError, ValueError):
        logger.warning("Invalid %s=%r; using default %s", name, raw, default)
        return default
    if value < minimum:
        logger.warning("Invalid %s=%s; using minimum %s", name, value, minimum)
        return minimum
    return value


class SlidingWindowLimiter:
    """滑动窗口限速器：窗口内超过 max_attempts 次尝试即拒绝。

    `allow(key)` 一次调用同时完成「检查 + 记一次尝试」，返回值
    `(是否放行, 建议 Retry-After 秒数)`；被拒时**不**记录本次尝试，
    否则持续重试会让窗口无限续期，变成永久封禁。
    """

    def __init__(
        self,
        max_attempts: int = 10,
        window_seconds: int = 60,
        enabled: bool = True,
        max_keys: int = 10000,
        clock=None,
    ):
        if max_attempts < 1:
            raise ValueError("max_attempts 必须 >= 1")
        if window_seconds < 1:
            raise ValueError("window_seconds 必须 >= 1")
        if max_keys < 1:
            raise ValueError("max_keys 必须 >= 1")

        self.max_attempts = max_attempts
        self.window_seconds = window_seconds
        self.enabled = enabled
        self.max_keys = max_keys
        self._clock = clock or time.monotonic

        self._events: dict[str, deque[float]] = {}
        self._lock = threading.Lock()
        self._cleanup_interval = max(float(window_seconds), _MIN_CLEANUP_INTERVAL)
        self._next_cleanup_at = self._clock() + self._cleanup_interval
        self.evicted_keys = 0
        self.rejected_attempts = 0

    @classmethod
    def from_env(cls, prefix: str = "LOGIN_RATE_LIMIT") -> "SlidingWindowLimiter":
        return cls(
            max_attempts=_env_int(f"{prefix}_MAX", 10, minimum=1),
            window_seconds=_env_int(f"{prefix}_WINDOW", 60, minimum=1),
            enabled=_env_bool(f"{prefix}_ENABLED", True),
        )

    # ------------------------------------------------------------------ 核心
    def allow(self, key: str) -> tuple[bool, int]:
        """检查并记录一次尝试。返回 (是否放行, Retry-After 秒)。"""
        if not self.enabled:
            return True, 0

        key = str(key)[:_MAX_KEY_LEN] or "unknown"
        now = self._clock()
        window = float(self.window_seconds)
        cutoff = now - window

        with self._lock:
            self._maybe_cleanup_locked(now, cutoff)

            events = self._events.get(key)
            if events is None:
                self._enforce_capacity_locked()
                events = deque()
                self._events[key] = events

            while events and events[0] <= cutoff:
                events.popleft()

            if len(events) >= self.max_attempts:
                self.rejected_attempts += 1
                # 最早那条尝试滑出窗口后才会腾出额度
                retry_after = max(1, math.ceil(events[0] + window - now))
                return False, retry_after

            events.append(now)
            return True, 0

    def reset(self, key: str) -> None:
        """清零某 key 的计数（登录成功后调用）。"""
        key = str(key)[:_MAX_KEY_LEN] or "unknown"
        with self._lock:
            self._events.pop(key, None)

    def peek(self, key: str) -> int:
        """只读查询窗口内已记录的尝试次数（不含本次）。"""
        key = str(key)[:_MAX_KEY_LEN] or "unknown"
        now = self._clock()
        cutoff = now - float(self.window_seconds)
        with self._lock:
            events = self._events.get(key)
            if not events:
                return 0
            while events and events[0] <= cutoff:
                events.popleft()
            return len(events)

    def tracked_keys(self) -> int:
        with self._lock:
            return len(self._events)

    # ------------------------------------------------------------------ 内部
    def _maybe_cleanup_locked(self, now: float, cutoff: float) -> None:
        if now < self._next_cleanup_at:
            return
        self._next_cleanup_at = now + self._cleanup_interval
        stale = []
        for key, events in self._events.items():
            while events and events[0] <= cutoff:
                events.popleft()
            if not events:
                stale.append(key)
        for key in stale:
            del self._events[key]

    def _enforce_capacity_locked(self) -> None:
        if len(self._events) < self.max_keys:
            return
        # dict 自 3.7 起保序：丢弃最早插入的 key
        oldest_key = next(iter(self._events))
        del self._events[oldest_key]
        self.evicted_keys += 1
        if self.evicted_keys == 1 or self.evicted_keys % 1000 == 0:
            logger.warning(
                "限速器 key 数达到上限 %s，已淘汰最旧记录（累计 %s 次）",
                self.max_keys,
                self.evicted_keys,
            )


# 登录限速单例：参数由 .env 的 LOGIN_RATE_LIMIT_* 控制
login_limiter = SlidingWindowLimiter.from_env()
