"""第三轮代码质量复审回归测试（2026-12-11）。

一个缺陷一条用例，命名前缀 P1 与 findings 中的「第三轮 · 代码A」章节对齐。
每条用例都要求「失败即说明原缺陷回归」。

覆盖范围（本轮仅三个文件）：
  1. core/progress_tracker.py  _get_task_status 三值语义
  2. core/task_manager.py      pool min/max 区间、shutdown 单 try 吞异常、worker_timeout 魔法字面量
  3. core/task_queue.py        worker 超时保护（inf/None 直通、非法值 normalize）、并发区间构造归一化
"""
import asyncio
import logging
import math

from core.progress_tracker import ProgressTracker
from core.task_manager import TaskManager, resolve_pool_bounds
from core.task_queue import (
    DEFAULT_WORKER_TIMEOUT,
    NO_WORKER_TIMEOUT,
    TaskItem,
    WorkerPool,
    normalize_pool_bounds,
    normalize_worker_timeout,
)
from models.database import TaskStatus, TaskType


# --------------------------------------------------------------- 测试替身
class _FakeTaskQueue:
    """只实现 WorkerPool 需要的最小队列接口，避免测试写库。"""

    def __init__(self):
        self._queue = asyncio.Queue()
        self.done_calls = []

    async def get(self, timeout=None):
        try:
            return await asyncio.wait_for(self._queue.get(), timeout=timeout)
        except TimeoutError:
            return None

    async def task_done(self, task_id, success=True, error_message=None,
                        result_summary=None, final_status=None):
        self.done_calls.append({
            'task_id': task_id,
            'success': success,
            'error_message': error_message,
            'final_status': final_status,
            'result_summary': result_summary,
        })
        return True

    async def put(self, item):
        await self._queue.put(item)


class _FakeWorkerPool:
    """记录 min/max 与 scale 调用的 worker 池替身。"""

    def __init__(self, min_workers=2, max_workers=2, running=True, boom=False):
        self.min_workers = min_workers
        self.max_workers = max_workers
        self._running = running
        self.boom = boom
        self.stop_calls = 0
        self.scale_calls = []

    def set_task_processor(self, processor):
        self.processor = processor

    async def stop(self):
        self.stop_calls += 1
        if self.boom:
            raise RuntimeError("stop failed")

    async def scale_workers(self, target_count):
        self.scale_calls.append(target_count)
        return True


def _make_item(task_id='t1'):
    return TaskItem(
        task_id=task_id,
        task_type=TaskType.IMAGE_OCR,
        file_data=b'x',
        file_name='a.png',
        file_size=1,
    )


def _run_pool_once(worker_timeout, work_seconds):
    """起一个 worker 池跑一个任务，返回 (worker_timeout 归一化结果, task_done 记录)。"""

    async def scenario():
        fake_queue = _FakeTaskQueue()
        pool = WorkerPool(
            fake_queue,
            min_workers=1,
            max_workers=2,
            worker_timeout=worker_timeout,
            name='test',
        )

        async def processor(item):
            await asyncio.sleep(work_seconds)
            return {'ok': True}

        pool.set_task_processor(processor)
        await pool.start()
        try:
            await fake_queue.put(_make_item())
            # 留足处理时间，让正常路径与超时路径都能走完
            await asyncio.sleep(work_seconds + 0.3)
        finally:
            await pool.stop()
        return pool.worker_timeout, list(fake_queue.done_calls)

    return asyncio.run(scenario())


# ------------------------------------------------------- 1) progress_tracker
def test_p1_get_task_status_all_success_is_completed():
    """全成功（进度 100、无失败页）必须是 COMPLETED。"""
    tracker = ProgressTracker()

    assert tracker._get_task_status(100, 0, 10) is TaskStatus.COMPLETED
    assert tracker._get_task_status(120, 0, 10) is TaskStatus.COMPLETED


def test_p1_get_task_status_with_failed_pages_is_not_completed():
    """有失败页（进度 100、failed_pages > 0）绝不能报 COMPLETED。

    TaskStatus 无 PARTIAL 成员，本项目取保守的 FAILED 语义。
    """
    tracker = ProgressTracker()
    status = tracker._get_task_status(100, 3, 10)

    assert status is not TaskStatus.COMPLETED, "有失败页的任务被报成了 COMPLETED"
    assert status is TaskStatus.FAILED


def test_p1_get_task_status_zero_progress_differs_from_in_progress():
    """进度 0（未开始）与中途进度必须是不同状态。"""
    tracker = ProgressTracker()
    pending = tracker._get_task_status(0, 0, 10)
    processing = tracker._get_task_status(40, 0, 10)

    assert pending is TaskStatus.PENDING
    assert processing is TaskStatus.PROCESSING
    assert pending is not processing


# ---------------------------------------------------------- 2) task_manager
def test_p1_apply_worker_pool_target_keeps_real_band():
    """运行时调整并发必须保留真实区间（min < max），且 min 不得大于 max。"""
    pool = _FakeWorkerPool(min_workers=1, max_workers=2, running=True)
    manager = TaskManager(None, None, _FakeWorkerPool(), _FakeWorkerPool(), None, {})

    asyncio.run(manager._apply_worker_pool_target(pool, 6, 'image'))

    assert pool.max_workers == 6
    assert pool.min_workers < pool.max_workers, "min == max 会让缩容/扩容失去余地"
    assert pool.min_workers >= 1
    assert pool.scale_calls == [6]


def test_p1_apply_worker_pool_target_clamps_out_of_range():
    """越界/非法目标并发要被夹取或跳过，且始终满足 min <= max。"""
    manager = TaskManager(None, None, _FakeWorkerPool(), _FakeWorkerPool(), None, {})

    low = _FakeWorkerPool(min_workers=4, max_workers=4, running=True)
    asyncio.run(manager._apply_worker_pool_target(low, -5, 'pdf'))
    assert low.min_workers >= 1
    assert low.min_workers <= low.max_workers
    assert low.scale_calls == [1]

    bad = _FakeWorkerPool(min_workers=2, max_workers=2, running=True)
    asyncio.run(manager._apply_worker_pool_target(bad, 'not-a-number', 'pdf'))
    assert bad.scale_calls == [], "非法并发不应触发缩放"
    assert bad.min_workers <= bad.max_workers

    # create_task_manager 用的区间构造函数也必须给出真实区间
    pool_min, pool_max = resolve_pool_bounds(4)
    assert pool_min <= pool_max
    assert pool_min < pool_max


def test_p1_shutdown_continues_after_component_failure(monkeypatch, caplog):
    """单个组件关闭失败不得阻断其余组件，且失败要带堆栈留痕。"""
    import core.task_manager as task_manager_module

    calls = []
    image_pool = _FakeWorkerPool(running=True, boom=True)
    pdf_pool = _FakeWorkerPool(running=True)

    async def _noop_recorder(name):
        calls.append(name)

    monkeypatch.setattr(task_manager_module, 'shutdown_page_processor',
                        lambda: _noop_recorder('page_processor'))
    monkeypatch.setattr(task_manager_module, 'shutdown_progress_tracker',
                        lambda: _noop_recorder('progress_tracker'))
    monkeypatch.setattr(task_manager_module, 'shutdown_system_integration',
                        lambda: _noop_recorder('system_integration'))
    monkeypatch.setattr(task_manager_module, 'cleanup_database',
                        lambda: _noop_recorder('database'))

    manager = TaskManager(None, None, image_pool, pdf_pool, None, {})
    manager._initialized = True

    with caplog.at_level(logging.ERROR, logger='core.task_manager'):
        asyncio.run(manager.shutdown())

    assert pdf_pool.stop_calls == 1, "image 池失败导致 pdf 池没有被关闭"
    assert calls == ['page_processor', 'progress_tracker', 'system_integration', 'database']
    assert manager._initialized is False

    failure_records = [r for r in caplog.records if r.levelno == logging.ERROR
                       and 'image_worker_pool' in r.getMessage()]
    assert failure_records, "单步失败没有留下 error 日志"
    assert all(r.exc_info for r in failure_records), "关闭失败缺少 exc_info 堆栈"


# ------------------------------------------------------------ 3) task_queue
def test_p1_worker_pool_infinite_timeout_never_times_out():
    """worker_timeout=inf 表示不超时：任务必须跑完并成功回收，不得超时。"""
    normalized, done_calls = _run_pool_once(float('inf'), work_seconds=0.05)

    assert normalized is None, "inf 应被归一化为 None（不设超时）"
    assert len(done_calls) == 1
    assert done_calls[0]['success'] is True, "inf 超时下任务被误判超时"
    assert done_calls[0]['error_message'] is None


def test_p1_worker_pool_tiny_timeout_triggers_timeout_path():
    """极小 timeout 必须真的走超时分支并留下失败记录。"""
    normalized, done_calls = _run_pool_once(0.01, work_seconds=0.5)

    assert normalized == 0.01
    assert len(done_calls) == 1
    assert done_calls[0]['success'] is False
    assert 'timeout' in (done_calls[0]['error_message'] or '')


def test_p1_normalize_worker_timeout_rejects_invalid_config():
    """非法/非正超时配置必须回退默认值，不能静默失去超时保护。"""
    assert normalize_worker_timeout(None) is None
    assert normalize_worker_timeout(float('inf')) is None
    assert normalize_worker_timeout(NO_WORKER_TIMEOUT) is None
    assert normalize_worker_timeout(0) == DEFAULT_WORKER_TIMEOUT
    assert normalize_worker_timeout(-3.5) == DEFAULT_WORKER_TIMEOUT
    assert normalize_worker_timeout(float('nan')) == DEFAULT_WORKER_TIMEOUT
    assert normalize_worker_timeout(float('-inf')) == DEFAULT_WORKER_TIMEOUT
    assert normalize_worker_timeout('abc') == DEFAULT_WORKER_TIMEOUT
    assert normalize_worker_timeout('12.5') == 12.5
    assert normalize_worker_timeout(30) == 30
    assert math.isfinite(normalize_worker_timeout(1e9))


def test_p1_worker_pool_constructor_keeps_min_le_max():
    """构造期就必须保证 min <= max，否则 scale_workers 的 clamp 会顶穿上限。

    改前：WorkerPool(None, min_workers=6, max_workers=2) 原样保存，
    scale_workers(1) 夹取结果是 max(6, min(1, 2)) = 6 > max，缩容永久失效。
    """
    pool = WorkerPool(None, min_workers=6, max_workers=2, name='inverted')

    assert pool.min_workers <= pool.max_workers, "构造后仍存在 min > max 的非法区间"
    assert (pool.min_workers, pool.max_workers) == (2, 6), "颠倒的 min/max 应按真实区间交换"
    assert pool._desired_workers == pool.min_workers


def test_p1_worker_pool_constructor_normalizes_invalid_worker_counts():
    """非整数/非正并发数不得原样进入池：回退默认，且区间始终合法。"""
    cases = [
        (0, 0),
        (-3, 0),
        ('abc', None),
        (True, None),
    ]
    for bad_min, bad_max in cases:
        assert normalize_pool_bounds(bad_min, bad_max) == (1, 5)

    pool = WorkerPool(None, min_workers=0, max_workers='abc', name='invalid')
    assert (pool.min_workers, pool.max_workers) == (1, 5)
    assert pool.min_workers >= 1, "0 个 worker 的池会启动成功但永不消费任务"

    # 合法值必须原样保留，避免归一化把好配置改坏
    assert normalize_pool_bounds(2, 4) == (2, 4)
    assert normalize_pool_bounds('3', 9) == (3, 9)
