import asyncio
import contextlib
import logging
import math
import os
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from models.database import TaskStatus, TaskType, page_batch_model, page_result_model, task_model

logger = logging.getLogger(__name__)

# worker 任务超时的默认值与「不超时」哨兵。
DEFAULT_WORKER_TIMEOUT: float = 300.0
# None 表示不设超时（无限等待）。对外用它替代 float('inf') 作为显式语义。
NO_WORKER_TIMEOUT: float | None = None


def normalize_worker_timeout(
    value: Any, default: float = DEFAULT_WORKER_TIMEOUT, source: str = "worker_timeout"
) -> float | None:
    """把任意来源的 worker 超时配置归一化为 asyncio.wait_for 可用的值。

    返回值语义：
      - None  -> 不设超时（调用方必须直接 await 任务，不得走 wait_for）；
      - float -> 生效的超时秒数（恒为正数）。

    归一化规则（每条都有对应回归用例）：
      - None / +inf  -> None，无限等待。inf 与 None 等价，避免把「无超时」写成
        浮点魔法值再依赖 CPython 对超大 timeout 的内部 clamp 行为；
      - NaN / -inf / 非数值 / <= 0 -> 回退到 default 并留 warning。
        0 与负数会让**所有**任务在拿到手的一瞬间超时，NaN 则会让比较恒为 False
        （静默失去超时保护），都属于危险误配，不能当「无超时」处理。
    """
    if value is None:
        return None

    try:
        timeout = float(value)
    except (TypeError, ValueError):
        logger.warning("%s 非法(%r)，回退默认 %ss", source, value, default)
        return default

    if math.isnan(timeout):
        logger.warning("%s 为 NaN，回退默认 %ss", source, default)
        return default

    if math.isinf(timeout):
        if timeout > 0:
            return None
        logger.warning("%s 为 -inf，回退默认 %ss", source, default)
        return default

    if timeout <= 0:
        logger.warning("%s 非正数(%s)，回退默认 %ss", source, timeout, default)
        return default

    return timeout


# 并发区间的默认值（与 WorkerPool.__init__ 的历史默认保持一致）。
DEFAULT_MIN_WORKERS: int = 1
DEFAULT_MAX_WORKERS: int = 5


def _coerce_worker_count(value: Any, default: int, field: str) -> int:
    """把单个并发数归一化为 >= 1 的整数；非法/非正数回退 default。"""
    if isinstance(value, bool):
        # bool 是 int 的子类，True/False 当并发数属于误配，按默认值处理
        logger.warning("%s 传入布尔值(%r)，回退默认 %s", field, value, default)
        return default
    try:
        count = int(value)
    except (TypeError, ValueError):
        logger.warning("%s 非法(%r)，回退默认 %s", field, value, default)
        return default
    if count < 1:
        logger.warning("%s 非正数(%s)，回退默认 %s", field, count, default)
        return default
    return count


def normalize_pool_bounds(min_workers: Any, max_workers: Any, *, name: str = "worker pool") -> tuple[int, int]:
    """把任意来源的 (min_workers, max_workers) 归一化为合法并发区间。

    背景：构造函数原样保存参数，于是
      - `min_workers > max_workers` 时，`scale_workers()` 里的
        `max(min_workers, min(target, max_workers))` 恒等于 min_workers，
        目标并发永远大于 max_workers，上限彻底失效（缩容永远不生效）；
      - `min_workers <= 0` 时 `start()` 用 `range(min_workers)` 启动 0 个 worker，
        池「启动成功」但没有任何消费者，任务永久滞留；
      - `'4'` / `None` 等非整数值则把错误推迟到运行期比较时才炸。

    归一化规则（每条都有对应回归用例）：
      - 非整数 / 布尔 / < 1 -> 回退默认值（min=1, max=5）并留 warning；
      - min > max -> 判定为 min/max 颠倒，交换后使用并留 warning：
        既保住两个数值量级，又得到一个可缩放的真实区间（而不是压成一个点）。

    返回 (min_workers, max_workers)，恒满足 1 <= min_workers <= max_workers。
    """
    resolved_min = _coerce_worker_count(min_workers, DEFAULT_MIN_WORKERS, f"{name} min_workers")
    resolved_max = _coerce_worker_count(max_workers, DEFAULT_MAX_WORKERS, f"{name} max_workers")

    if resolved_min > resolved_max:
        logger.warning(
            "%s 并发区间颠倒(min=%s > max=%s)，按 (min=%s, max=%s) 处理",
            name,
            resolved_min,
            resolved_max,
            resolved_max,
            resolved_min,
        )
        resolved_min, resolved_max = resolved_max, resolved_min

    return resolved_min, resolved_max


@dataclass
class TaskItem:
    """任务项数据类"""

    task_id: str
    task_type: TaskType
    file_data: bytes
    file_name: str
    file_size: int
    total_pages: int = 1
    metadata: dict[str, Any] | None = None
    priority: int = 0  # 优先级，数字越小优先级越高
    # __post_init__ 会补默认值，允许调用方显式传 None
    created_at: datetime | None = None

    def __post_init__(self):
        if self.created_at is None:
            self.created_at = datetime.now(UTC)


class TaskQueue:
    """基于asyncio.Queue的任务队列系统"""

    def __init__(self, maxsize: int = 0):
        """
        初始化任务队列
        :param maxsize: 队列最大大小，0表示无限制
        """
        self._maxsize = maxsize
        # asyncio.Queue/Lock 首次 await 时会绑定当时的事件循环；模块级队列被
        # 多个事件循环（测试、多轮 asyncio.run）复用时必须重建，否则报
        # "bound to a different event loop"。这里只记录尺寸，真正的原语在
        # 首次使用时按当前运行中的循环懒创建。
        self._loop: asyncio.AbstractEventLoop | None = None
        self._queue_obj: asyncio.PriorityQueue | None = None
        self._lock_obj: asyncio.Lock | None = None
        self._pending_tasks: dict[str, TaskItem] = {}
        self._processing_tasks: dict[str, TaskItem] = {}
        self._completed_tasks: dict[str, TaskItem] = {}
        self._failed_tasks: dict[str, TaskItem] = {}
        self._cancelled_tasks: dict[str, TaskItem] = {}
        self._task_counter = 0

        # 统计信息
        self._stats = {"total_added": 0, "total_processed": 0, "total_failed": 0, "queue_start_time": datetime.now(UTC)}

        # 导入期通常没有运行中的事件循环，此处为 no-op；在循环内构造时立即绑定
        self._ensure_loop_bound()

        logger.info("任务队列初始化完成")

    @property
    def _queue(self) -> asyncio.PriorityQueue:
        """内部优先队列（懒创建；首次访问若尚未绑定则按当前循环建立）"""
        if self._queue_obj is None:
            self._queue_obj = asyncio.PriorityQueue(maxsize=self._maxsize)
        return self._queue_obj

    @property
    def _lock(self) -> asyncio.Lock:
        """队列互斥锁（懒创建，与队列同生命周期）"""
        if self._lock_obj is None:
            self._lock_obj = asyncio.Lock()
        return self._lock_obj

    def _ensure_loop_bound(self) -> None:
        """确保内部原语属于当前运行的事件循环（同步、幂等）。

        无运行中的循环时保持未绑定，推迟到首次真实使用；检测到循环变化时
        重建队列与锁（旧循环的 asyncio 原语无法跨循环 await）。
        """
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return

        if self._loop is loop and self._queue_obj is not None and self._lock_obj is not None:
            return

        self._rebind_loop(loop)

    def _rebind_loop(self, loop: asyncio.AbstractEventLoop | None = None) -> None:
        """在当前事件循环重建队列与锁，并把 pending 任务按原优先级重新入队。

        重建后仍保证「每个队列名只存在一个实例」：旧的原语只被丢弃，
        后续所有访问都走 self._queue / self._lock。
        """
        loop = loop or asyncio.get_running_loop()
        previous_loop = self._loop
        self._loop = loop
        self._queue_obj = asyncio.PriorityQueue(maxsize=self._maxsize)
        self._lock_obj = asyncio.Lock()

        # pending 任务在内存字典中仍有效，按 (优先级, 创建时间) 恢复入队顺序
        pending = sorted(
            self._pending_tasks.items(),
            key=lambda kv: (
                kv[1].priority,
                kv[1].created_at or datetime.min.replace(tzinfo=UTC),
            ),
        )
        for offset, (task_id, item) in enumerate(pending):
            try:
                self._queue_obj.put_nowait((item.priority, offset, item))
            except asyncio.QueueFull:
                logger.error(f"重建队列时重新入队失败（队列已满）: {task_id}")
                break

        if previous_loop is not None and previous_loop is not loop:
            logger.warning(f"任务队列检测到事件循环变更，已重建队列原语并重新入队 {len(pending)} 个 pending 任务")

    async def _get_item(self, timeout: float | None) -> Any:
        """从内部优先队列取出一个元素（保持原有超时语义）。

        取值前先做一次事件循环校验：即使某个调用点忘了先走 _ensure_loop_bound，
        也能在真正 await 之前完成任务队列重建，避免跨循环 RuntimeError 冒泡到
        get() 的异常分支、污染 ERROR 日志（QC-15）。
        """
        self._ensure_loop_bound()
        # 必须用 `is not None` 判空：`if timeout:` 会把 timeout=0 当成假值，
        # 退化为「无限等待」，调用方给出的截止时间被静默忽略（QC-01）。
        if timeout is not None:
            return await asyncio.wait_for(self._queue.get(), timeout=timeout)
        return await self._queue.get()

    async def _dequeue(self, timeout: float | None) -> Any:
        """取任务；若原语仍绑定在旧循环，重建后重试一次，避免污染 ERROR 日志。"""
        try:
            return await self._get_item(timeout)
        except RuntimeError as exc:
            if "bound to a different event loop" not in str(exc):
                raise
            logger.warning("任务队列仍绑定在旧事件循环，已重建队列并重试取任务")
            self._rebind_loop()
            return await self._get_item(timeout)

    def _mark_queue_done(self) -> None:
        """平衡 get()/task_done() 计数；队列重建后未完成计数可能已归零。"""
        try:
            self._queue.task_done()
        except ValueError:
            logger.debug("队列未完成任务计数已重置，忽略多余的 task_done()")

    def _get_log_prefix(self, task_id: str | None = None, task_item: TaskItem = None) -> str:
        """获取日志前缀（包含文件名）"""
        if task_item and task_item.file_name:
            return f"[{task_item.file_name}] "
        if task_id:
            # 从各个任务字典中查找
            for tasks_dict in [
                self._pending_tasks,
                self._processing_tasks,
                self._completed_tasks,
                self._failed_tasks,
                self._cancelled_tasks,
            ]:
                if task_id in tasks_dict and tasks_dict[task_id].file_name:
                    return f"[{tasks_dict[task_id].file_name}] "
        return ""

    def _contains_task_locked(self, task_id: str) -> bool:
        """检查任务是否已存在于任意内存状态（调用方需持有锁）"""
        return (
            task_id in self._pending_tasks
            or task_id in self._processing_tasks
            or task_id in self._completed_tasks
            or task_id in self._failed_tasks
            or task_id in self._cancelled_tasks
        )

    async def put(self, task_item: TaskItem) -> bool:
        """
        添加任务到队列
        :param task_item: 任务项
        :return: 是否添加成功
        """
        self._ensure_loop_bound()
        try:
            async with self._lock:
                if self._contains_task_locked(task_item.task_id):
                    logger.warning(f"任务 {task_item.task_id} 已在队列中")
                    return False

            # 持久化相关操作放到锁外，避免阻塞队列临界区
            user_id = task_item.metadata.get("user_id") if task_item.metadata else None
            client_ip = task_item.metadata.get("client_ip") if task_item.metadata else None

            success = await task_model.create_task(
                task_id=task_item.task_id,
                task_type=task_item.task_type,
                file_name=task_item.file_name,
                file_size=task_item.file_size,
                total_pages=task_item.total_pages,
                user_id=user_id,
                client_ip=client_ip,
                metadata=task_item.metadata,
            )

            if not success:
                logger.error(f"任务 {task_item.task_id} 数据库创建失败")
                return False

            if task_item.task_type == TaskType.PDF_OCR:
                for page_num in range(1, task_item.total_pages + 1):
                    await page_result_model.create_page_result(task_item.task_id, page_num, "pending")

            queue_full = False
            async with self._lock:
                if self._contains_task_locked(task_item.task_id):
                    logger.warning(f"任务 {task_item.task_id} 已存在于内存状态，跳过重复入队")
                    return False

                priority_tuple = (task_item.priority, self._task_counter, task_item)
                try:
                    self._queue.put_nowait(priority_tuple)
                except asyncio.QueueFull:
                    queue_full = True
                else:
                    self._pending_tasks[task_item.task_id] = task_item
                    self._task_counter += 1
                    self._stats["total_added"] += 1

            if queue_full:
                await task_model.update_task_status(
                    task_item.task_id, TaskStatus.FAILED, error_message="任务队列已满，提交失败"
                )
                # 页结果行在入队前就已落库：入队失败时若不收尾，任务虽已失败，
                # 每一页却会永远停在 pending，页统计与批次视图随之失真。
                if task_item.task_type == TaskType.PDF_OCR:
                    await page_result_model.cancel_unfinished_pages(task_item.task_id, "任务队列已满，提交失败")
                logger.error(f"任务队列已满，无法入队 {task_item.task_id}")
                return False

            logger.info(f"任务 {task_item.task_id} 已添加到队列 (优先级: {task_item.priority})")
            return True

        except Exception as e:
            logger.error(f"添加任务到队列失败 {task_item.task_id}: {e}")
            return False

    async def get(self, timeout: float | None = None) -> TaskItem | None:
        """
        从队列获取任务
        :param timeout: 超时时间（秒）
        :return: 任务项或None
        """
        self._ensure_loop_bound()
        try:
            priority_tuple = await self._dequeue(timeout)

            task_item = priority_tuple[2]  # 获取TaskItem

            async with self._lock:
                # 从pending移动到processing
                if task_item.task_id in self._pending_tasks:
                    del self._pending_tasks[task_item.task_id]
                    self._processing_tasks[task_item.task_id] = task_item
                else:
                    self._mark_queue_done()
                    logger.warning(f"任务 {task_item.task_id} 不在pending状态")
                    return None

            # 更新数据库状态（锁外I/O）
            await task_model.update_task_status(task_item.task_id, TaskStatus.PROCESSING)

            logger.info(f"[{task_item.file_name}] 任务 {task_item.task_id} 开始处理")
            return task_item

        except TimeoutError:
            return None
        except Exception as e:
            logger.error(f"从队列获取任务失败: {e}")
            return None

    async def task_done(
        self,
        task_id: str,
        success: bool = True,
        error_message: str | None = None,
        result_summary: dict[str, Any] | None = None,
        final_status: TaskStatus | None = None,
    ) -> bool:
        """
        标记任务完成
        :param task_id: 任务ID
        :param success: 是否成功
        :param error_message: 错误消息
        :param result_summary: 结果摘要
        :return: 是否标记成功
        """
        self._ensure_loop_bound()
        try:
            task_item: TaskItem | None = None
            status: TaskStatus | None = None
            temp_file_path: str | None = None

            async with self._lock:
                # 首先检查任务是否在 processing 队列中
                if task_id not in self._processing_tasks:
                    if (
                        task_id in self._completed_tasks
                        or task_id in self._failed_tasks
                        or task_id in self._cancelled_tasks
                    ):
                        logger.debug(f"任务 {task_id} 已处于最终状态，忽略重复task_done")
                        return True
                    logger.warning(f"任务 {task_id} 不在processing状态")
                    return False

                task_item = self._processing_tasks.pop(task_id)
                temp_file_path = task_item.metadata.get("temp_file_path") if task_item.metadata else None

                status = (
                    final_status
                    if final_status is not None
                    else (TaskStatus.COMPLETED if success else TaskStatus.FAILED)
                )

                if status == TaskStatus.COMPLETED:
                    self._completed_tasks[task_id] = task_item
                    self._stats["total_processed"] += 1
                    logger.info(f"任务 {task_id} 处理完成")
                elif status == TaskStatus.CANCELLED:
                    self._cancelled_tasks[task_id] = task_item
                    logger.info(f"任务 {task_id} 已取消: {error_message or '无详情'}")
                else:
                    self._failed_tasks[task_id] = task_item
                    self._stats["total_failed"] += 1
                    logger.error(f"任务 {task_id} 处理失败: {error_message}")

            await task_model.update_task_status(
                task_id, status, error_message, progress=100.0 if status == TaskStatus.COMPLETED else None
            )

            if status in (TaskStatus.CANCELLED, TaskStatus.FAILED):
                # 处理中被取消/失败的任务没有逐页收尾的入口：不补这一步，页面会
                # 永远停在 processing/pending，任务详情的页统计持续失真。
                # FAILED 同样要收尾：停机中断（final_status=FAILED）、worker 超时
                # 与未捕获异常都会留下 processing 页/批次，而重启恢复只扫
                # pending/processing，不会回头修已结束的任务。
                await page_result_model.cancel_unfinished_pages(task_id, error_message)
                # 批次同理：取消发生在批次 gather 期间时 CancelledError 不会
                # 进入 _process_batch 的 except Exception，批次也会停在 processing。
                await page_batch_model.cancel_unfinished_batches(task_id)

            if result_summary:
                await task_model.update_task_result_summary(task_id, result_summary)

            if temp_file_path:
                try:
                    if await asyncio.to_thread(os.path.exists, temp_file_path):
                        await asyncio.to_thread(os.unlink, temp_file_path)
                        status_label = (
                            "成功"
                            if status == TaskStatus.COMPLETED
                            else ("取消" if status == TaskStatus.CANCELLED else "失败")
                        )
                        logger.info(f"已清理临时文件 {temp_file_path} (任务{status_label})")
                    else:
                        logger.debug(f"临时文件已不存在: {temp_file_path}")
                except Exception as e:
                    logger.warning(f"清理临时文件失败 {temp_file_path}: {e}")

            self._mark_queue_done()
            return True

        except Exception as e:
            logger.error(f"标记任务完成失败 {task_id}: {e}")
            return False

    async def cancel_task(self, task_id: str, reason: str = "任务已取消") -> bool:
        """取消队列中的等待任务"""
        self._ensure_loop_bound()
        task_item = None
        cleanup_file = None
        try:
            async with self._lock:
                if task_id in self._pending_tasks:
                    task_item = self._pending_tasks.pop(task_id)
                    # Leave the priority item in the queue. A worker will pick
                    # it up, notice that it is no longer pending, and call
                    # task_done(). Replacing the queue here strands workers
                    # waiting on the old queue and corrupts join accounting.
                    self._cancelled_tasks[task_id] = task_item
                    if task_item.metadata and "temp_file_path" in task_item.metadata:
                        cleanup_file = task_item.metadata["temp_file_path"]
                elif task_id in self._processing_tasks:
                    logger.info(f"任务 {task_id} 正在处理，等待工作线程取消")
                    return False
                elif task_id in self._cancelled_tasks:
                    return True
                elif task_id in self._failed_tasks or task_id in self._completed_tasks:
                    return False
                else:
                    return False

            if not task_item:
                return False

            await task_model.update_task_status(task_id, TaskStatus.CANCELLED, reason)

            if task_item.task_type == TaskType.PDF_OCR:
                for page_number in range(1, task_item.total_pages + 1):
                    await page_result_model.update_page_result(task_id, page_number, "cancelled", error_message=reason)

            if cleanup_file:
                try:
                    if await asyncio.to_thread(os.path.exists, cleanup_file):
                        await asyncio.to_thread(os.unlink, cleanup_file)
                        logger.info(f"取消pending任务清理临时文件: {cleanup_file} (任务: {task_id})")
                except Exception as e:
                    logger.warning(f"取消任务清理临时文件失败 {cleanup_file}: {e}")

            logger.info(f"任务 {task_id} 已从等待队列取消")
            return True

        except Exception as e:
            logger.error(f"取消任务失败 {task_id}: {e}")
            return False

    async def get_task_status(self, task_id: str) -> str | None:
        """获取任务状态"""
        self._ensure_loop_bound()
        async with self._lock:
            if task_id in self._pending_tasks:
                return "pending"
            if task_id in self._processing_tasks:
                return "processing"
            if task_id in self._completed_tasks:
                return "completed"
            if task_id in self._cancelled_tasks:
                return "cancelled"
            if task_id in self._failed_tasks:
                return "failed"

        # 从数据库查询（锁外）
        task = await task_model.get_task(task_id)
        return task["status"] if task else None

    async def get_queue_stats(self) -> dict[str, Any]:
        """获取队列统计信息"""
        self._ensure_loop_bound()
        async with self._lock:
            current_time = datetime.now(UTC)
            uptime = (current_time - self._stats["queue_start_time"]).total_seconds()

            return {
                "pending_count": len(self._pending_tasks),
                "processing_count": len(self._processing_tasks),
                "completed_count": len(self._completed_tasks),
                "failed_count": len(self._failed_tasks),
                "queue_size": self._queue.qsize(),
                "total_added": self._stats["total_added"],
                "total_processed": self._stats["total_processed"],
                "total_failed": self._stats["total_failed"],
                "uptime_seconds": uptime,
                "processing_rate": self._stats["total_processed"] / uptime if uptime > 0 else 0,
            }

    async def clear_completed_tasks(self, max_age_hours: int = 24) -> int:
        """
        清理已完成的旧任务
        :param max_age_hours: 最大保留时间（小时）
        :return: 清理的任务数量
        """
        self._ensure_loop_bound()
        try:
            async with self._lock:
                current_time = datetime.now(UTC)
                cleared_count = 0

                # 清理completed_tasks
                to_remove = []
                for task_id, task_item in self._completed_tasks.items():
                    age_hours = (current_time - task_item.created_at).total_seconds() / 3600
                    if age_hours > max_age_hours:
                        to_remove.append(task_id)

                for task_id in to_remove:
                    del self._completed_tasks[task_id]
                    cleared_count += 1

                # 清理failed_tasks
                to_remove = []
                for task_id, task_item in self._failed_tasks.items():
                    age_hours = (current_time - task_item.created_at).total_seconds() / 3600
                    if age_hours > max_age_hours:
                        to_remove.append(task_id)

                for task_id in to_remove:
                    del self._failed_tasks[task_id]
                    cleared_count += 1

                # 取消的任务同样不会自动消失：不清理的话长期运行会持续占用内存
                to_remove = []
                for task_id, task_item in self._cancelled_tasks.items():
                    age_hours = (current_time - task_item.created_at).total_seconds() / 3600
                    if age_hours > max_age_hours:
                        to_remove.append(task_id)

                for task_id in to_remove:
                    del self._cancelled_tasks[task_id]
                    cleared_count += 1

                logger.info(f"清理了 {cleared_count} 个旧任务")
                return cleared_count

        except Exception as e:
            logger.error(f"清理旧任务失败: {e}")
            return 0

    async def restore_from_database(self, on_abandoned: Callable[[dict[str, Any]], Any] | None = None) -> int:
        """
        从数据库恢复未完成的任务到队列
        程序异常终止后恢复时，删除临时文件并标记任务为失败
        :param on_abandoned: 任务被放弃时的异步回调（用于返还配额）
        :return: 恢复的任务数量
        """
        try:
            # 获取所有pending状态的任务
            pending_tasks = await task_model.get_tasks_by_status(TaskStatus.PENDING)

            # 获取所有processing状态的任务（可能是程序异常退出时留下的）
            processing_tasks = await task_model.get_tasks_by_status(TaskStatus.PROCESSING)

            restored_count = 0

            for task_data in pending_tasks + processing_tasks:
                task_id = task_data["id"]

                # 检查是否有临时文件需要清理
                metadata = task_data.get("metadata")
                if metadata and isinstance(metadata, str):
                    try:
                        import json

                        metadata = json.loads(metadata)
                    except (TypeError, ValueError, json.JSONDecodeError):
                        metadata = {}
                elif not metadata:
                    metadata = {}

                temp_file_path = metadata.get("temp_file_path")

                # 如果任务处于processing状态（程序异常终止时留下的）
                if task_data["status"] == "processing":
                    # 清理临时文件
                    if temp_file_path and await asyncio.to_thread(os.path.exists, temp_file_path):
                        try:
                            await asyncio.to_thread(os.unlink, temp_file_path)
                            logger.info(f"已清理异常终止任务的临时文件: {temp_file_path} (任务: {task_id})")
                        except Exception as e:
                            logger.warning(f"清理临时文件失败 {temp_file_path}: {e}")

                    # 将任务标记为失败
                    await task_model.update_task_status(
                        task_id, TaskStatus.FAILED, error_message="程序异常终止，任务已取消"
                    )
                    # 与运行期取消一致：进程被杀时页面/批次仍停在 processing，
                    # 已结束任务的详情会一直显示「处理中」。
                    await page_result_model.cancel_unfinished_pages(task_id, "程序异常终止，任务已取消")
                    await page_batch_model.cancel_unfinished_batches(task_id)
                    logger.info(f"标记异常终止任务为失败: {task_id}")
                    restored_count += 1
                    if on_abandoned:
                        await self._notify_abandoned(on_abandoned, task_data)

                # 如果任务处于pending状态
                elif task_data["status"] == "pending":
                    # 也清理pending任务的临时文件，因为文件数据无法恢复
                    if temp_file_path and await asyncio.to_thread(os.path.exists, temp_file_path):
                        try:
                            await asyncio.to_thread(os.unlink, temp_file_path)
                            logger.info(f"已清理pending任务的临时文件: {temp_file_path} (任务: {task_id})")
                        except Exception as e:
                            logger.warning(f"清理临时文件失败 {temp_file_path}: {e}")

                    # 标记为失败（因为文件已丢失）
                    await task_model.update_task_status(
                        task_id, TaskStatus.FAILED, error_message="程序重启后源文件已清理，任务无法继续"
                    )
                    await page_result_model.cancel_unfinished_pages(task_id, "程序重启后源文件已清理，任务无法继续")
                    await page_batch_model.cancel_unfinished_batches(task_id)
                    logger.info(f"标记pending任务为失败: {task_id}")
                    restored_count += 1
                    if on_abandoned:
                        await self._notify_abandoned(on_abandoned, task_data)

            logger.info(f"处理了 {restored_count} 个未完成任务（已清理临时文件并标记为失败）")
            return restored_count

        except Exception as e:
            logger.error(f"从数据库恢复任务失败: {e}")
            return 0

    @staticmethod
    async def _notify_abandoned(on_abandoned, task_data: dict[str, Any]) -> None:
        """调用放弃任务回调，回调失败不影响恢复流程。"""
        try:
            await on_abandoned(task_data)
        except Exception as exc:
            logger.warning(f"处理放弃任务回调失败 {task_data.get('id')}: {exc}")


class WorkerPool:
    """Async worker pool with queue affinity"""

    def __init__(
        self,
        task_queue: TaskQueue,
        min_workers: int = 1,
        max_workers: int = 5,
        worker_timeout: float = 300.0,
        name: str = "default",
    ):
        """Configure worker pool"""
        self.task_queue = task_queue
        # 构造期即归一化并发区间：原实现原样保存，min > max 会让
        # scale_workers() 的 clamp 恒等于 min，上限失效；min <= 0 会启动 0 个 worker。
        self.min_workers, self.max_workers = normalize_pool_bounds(
            min_workers, max_workers, name=f"worker pool '{name}'"
        )
        self.name = name
        self._log_prefix = f"[{self.name}] "

        # 超时配置在入口处归一化：None / +inf -> None（不超时），
        # 非法值与非正数 -> DEFAULT_WORKER_TIMEOUT。原实现原样保存，
        # worker_timeout=0 会让每个任务瞬间超时，worker_timeout='abc'
        # 会让任务在 wait_for 里抛 TypeError 被记成 task error。
        self.worker_timeout = normalize_worker_timeout(worker_timeout, source=f"{self.name} pool worker_timeout")

        self._workers: dict[str, asyncio.Task] = {}
        self._worker_stats: dict[str, dict[str, Any]] = {}
        # worker 编号必须单调递增：缩容会留下编号较大的 worker，若扩容仍按
        # 「当前数量 .. 目标数量」生成 worker-N，就会与存活 worker 重名，
        # _start_worker 静默早退，池永远停在缩容后的并发。
        self._worker_seq = 0
        self._active_tasks: dict[str, asyncio.Task] = {}
        self._cancellation_reasons: dict[str, str] = {}
        self._running = False
        self._lock = asyncio.Lock()
        self._task_processor: Callable | None = None
        self._desired_workers = self.min_workers
        # 池停止（滚动发布/进程退出）时正在处理的任务不是用户主动取消：
        # 需要落 FAILED 并退还未消耗的配额，由 TaskManager 注入回调。
        self._interrupt_handler: Callable | None = None

        self._log("info", f"worker pool ready (min={self.min_workers}, max={self.max_workers})")

    def set_interrupt_handler(self, handler: Callable | None):
        """注册「池停止导致任务中断」时的补偿回调（通常是配额返还）。"""
        self._interrupt_handler = handler

    def _log(self, level: str, message: str):
        getattr(logger, level)(f"{self._log_prefix}{message}")

    def set_task_processor(self, processor: Callable):
        """Bind task processor"""
        self._task_processor = processor
        self._log("info", "task processor registered")

    async def start(self):
        """Start pool"""
        if self._running:
            self._log("warning", "worker pool already running")
            return

        if not self._task_processor:
            raise ValueError("task processor must be set before starting the pool")

        self._running = True
        self._desired_workers = self.min_workers

        for _ in range(self.min_workers):
            await self._start_worker(self._next_worker_id())

        self._log("info", f"started with {self.min_workers} worker(s)")

    async def stop(self):
        """Stop pool"""
        if not self._running:
            return

        self._running = False

        async with self._lock:
            workers_to_stop = list(self._workers.keys())

        for worker_id in workers_to_stop:
            await self._stop_worker(worker_id)

        self._log("info", "worker pool stopped")

    def _next_worker_id(self) -> str:
        """Return an unused worker id, never reusing a retired worker's number."""
        while f"worker-{self._worker_seq}" in self._workers:
            self._worker_seq += 1
        worker_id = f"worker-{self._worker_seq}"
        self._worker_seq += 1
        return worker_id

    async def _start_worker(self, worker_id: str):
        """Spawn worker task"""
        if worker_id in self._workers:
            return

        async with self._lock:
            task = asyncio.create_task(self._worker_loop(worker_id))
            self._workers[worker_id] = task
            self._worker_stats[worker_id] = {
                "started_at": datetime.now(UTC),
                "tasks_processed": 0,
                "last_task_at": None,
                "status": "idle",
            }

        self._log("info", f"worker {worker_id} started")

    async def _stop_worker(self, worker_id: str):
        """Cancel worker task"""
        worker_task: asyncio.Task | None = None
        async with self._lock:
            if worker_id in self._workers:
                worker_task = self._workers[worker_id]

        if not worker_task:
            return

        worker_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await worker_task

        async with self._lock:
            self._workers.pop(worker_id, None)
            self._worker_stats.pop(worker_id, None)

        self._log("info", f"worker {worker_id} stopped")

    async def _should_retire_worker(self, worker_id: str) -> bool:
        async with self._lock:
            if worker_id not in self._workers:
                return False

            excess_workers = len(self._workers) - self._desired_workers
            if excess_workers <= 0:
                return False

            idle_workers = [
                current_worker_id
                for current_worker_id, stats in self._worker_stats.items()
                if stats.get("status") == "idle"
            ]

        return worker_id in idle_workers[:excess_workers]

    async def _worker_loop(self, worker_id: str):
        """Worker loop"""
        self._log("info", f"worker {worker_id} loop started")

        try:
            while self._running:
                try:
                    if await self._should_retire_worker(worker_id):
                        self._log("info", f"worker {worker_id} retired after pool downscale")
                        break

                    task_item = await self.task_queue.get(timeout=5.0)

                    if task_item is None:
                        continue

                    async with self._lock:
                        if worker_id in self._worker_stats:
                            self._worker_stats[worker_id]["status"] = "processing"
                            self._worker_stats[worker_id]["last_task_at"] = datetime.now(UTC)

                    start_time = time.time()
                    processing_task = asyncio.create_task(self._task_processor(task_item))
                    async with self._lock:
                        self._active_tasks[task_item.task_id] = processing_task
                    # 每轮重新归一化：self.worker_timeout 可能在运行期被改配
                    worker_timeout = normalize_worker_timeout(
                        self.worker_timeout, source=f"{self.name} pool worker_timeout"
                    )
                    try:
                        if worker_timeout is None:
                            # None / +inf：显式不设超时，直接 await 任务协程。
                            # 不走 wait_for，避免把 float('inf') 塞进定时器。
                            result = await processing_task
                        else:
                            result = await asyncio.wait_for(processing_task, timeout=worker_timeout)

                        processing_time = time.time() - start_time

                        await self.task_queue.task_done(
                            task_item.task_id,
                            success=True,
                            result_summary=result if isinstance(result, dict) else None,
                        )

                        async with self._lock:
                            if worker_id in self._worker_stats:
                                self._worker_stats[worker_id]["tasks_processed"] += 1
                                self._worker_stats[worker_id]["status"] = "idle"

                        self._log("info", f"worker {worker_id} completed {task_item.task_id} in {processing_time:.2f}s")

                    except asyncio.CancelledError:
                        reason = self._cancellation_reasons.pop(task_item.task_id, None)
                        interrupted = reason is None and not self._running
                        if reason is None:
                            reason = "服务停止，任务中断，请稍后重试" if interrupted else "任务已取消"
                        final_status = TaskStatus.FAILED if interrupted else TaskStatus.CANCELLED
                        await self.task_queue.task_done(
                            task_item.task_id, success=False, error_message=reason, final_status=final_status
                        )
                        if interrupted and self._interrupt_handler:
                            # 非用户取消：按未处理页数退还配额，避免停机吞掉用户额度。
                            try:
                                abandoned_task = await task_model.get_task(task_item.task_id)
                                await self._interrupt_handler(abandoned_task)
                            except Exception as refund_error:
                                self._log(
                                    "warning",
                                    f"worker {worker_id} refund interrupted task "
                                    f"{task_item.task_id} failed: {refund_error}",
                                )
                        self._log("info", f"worker {worker_id} cancelled task {task_item.task_id}: {reason}")
                    except TimeoutError:
                        error_msg = f"task timeout (>{worker_timeout}s)"
                        # 超时后取消并回收任务；CancelledError 属预期结果，
                        # 但其他异常仍需留痕，避免真正的工作协程错误被静默丢弃。
                        processing_task.cancel()
                        try:
                            await processing_task
                        except asyncio.CancelledError:
                            pass
                        except Exception:
                            self._log(
                                "warning",
                                f"worker {worker_id} task {task_item.task_id} raised while being cancelled",
                            )
                        await self.task_queue.task_done(task_item.task_id, success=False, error_message=error_msg)
                        self._log("error", f"worker {worker_id} timeout on {task_item.task_id}")

                    except Exception as e:
                        error_msg = f"task error: {e}"
                        await self.task_queue.task_done(task_item.task_id, success=False, error_message=error_msg)
                        self._log("error", f"worker {worker_id} error on {task_item.task_id}: {e}")

                    finally:
                        async with self._lock:
                            self._active_tasks.pop(task_item.task_id, None)
                            if worker_id in self._worker_stats:
                                self._worker_stats[worker_id]["status"] = "idle"
                        self._cancellation_reasons.pop(task_item.task_id, None)

                except asyncio.CancelledError:
                    self._log("info", f"worker {worker_id} cancelled")
                    break
                except Exception as e:
                    self._log("error", f"worker {worker_id} loop exception: {e}")
                    await asyncio.sleep(1)
        finally:
            async with self._lock:
                self._workers.pop(worker_id, None)
                self._worker_stats.pop(worker_id, None)
            self._log("info", f"worker {worker_id} loop exited")

    async def cancel_task(self, task_id: str, reason: str = "任务已取消") -> bool:
        """取消正在处理的任务。

        只有「确实取消成功」才返回 True。worker 在 ``task_done()`` 之后才把任务
        从 ``_active_tasks`` 移除，因此已经跑完、正在写库的任务仍会命中这里；
        此时 ``cancel()`` 无效、``await`` 正常返回，若仍报 True 会误发
        ``task_cancelled`` 并对一个已完成任务整单退配额。
        """
        async with self._lock:
            processing_task = self._active_tasks.get(task_id)
            if not processing_task:
                return False
            self._cancellation_reasons[task_id] = reason
            if not processing_task.cancel():
                # 协程已结束：清理标记，交给调用方按「未取消」处理
                self._cancellation_reasons.pop(task_id, None)
                return False
        try:
            await processing_task
        except asyncio.CancelledError:
            return True
        except Exception as exc:
            self._log("warning", f"task {task_id} raised while awaiting cancel: {exc}")
            return True
        # cancel() 请求发出后协程仍正常返回：任务在取消生效前已完成
        self._log("info", f"task {task_id} finished before cancel took effect")
        return False

    async def scale_workers(self, target_count: int) -> bool:
        """Scale worker pool"""
        if not self._running:
            self._log("warning", "worker pool not running, skip scaling")
            return False

        target_count = max(self.min_workers, min(target_count, self.max_workers))
        self._desired_workers = target_count

        async with self._lock:
            current_count = len(self._workers)

        if target_count == current_count:
            return True

        try:
            if target_count > current_count:
                for _ in range(target_count - current_count):
                    await self._start_worker(self._next_worker_id())
                async with self._lock:
                    actual_count = len(self._workers)
                if actual_count < target_count:
                    self._log(
                        "warning",
                        f"scaled up only to {actual_count} worker(s), target {target_count}",
                    )
                    return False
                self._log("info", f"scaled up to {target_count} worker(s)")
            else:
                self._log(
                    "info",
                    f"scale down requested to {target_count} worker(s); idle workers will retire gracefully",
                )

            return True

        except Exception as e:
            self._log("error", f"failed to scale workers: {e}")
            return False

    async def get_worker_stats(self) -> dict[str, Any]:
        """Return worker stats"""
        async with self._lock:
            stats = {
                "total_workers": len(self._workers),
                "min_workers": self.min_workers,
                "max_workers": self.max_workers,
                "running": self._running,
                "workers": dict(self._worker_stats),
            }

            total_processed = sum(w.get("tasks_processed", 0) for w in self._worker_stats.values())
            active_workers = sum(1 for w in self._worker_stats.values() if w.get("status") == "processing")

            stats["summary"] = {
                "total_tasks_processed": total_processed,
                "active_workers": active_workers,
                "idle_workers": len(self._workers) - active_workers,
            }

            return stats


# 全局实例 - 双队列系统：图片队列和PDF队列分别处理
image_task_queue = TaskQueue(maxsize=1000)  # 图片任务队列
pdf_task_queue = TaskQueue(maxsize=1000)  # PDF任务队列

# 工作者池将在初始化时根据环境变量配置创建
image_worker_pool = None
pdf_worker_pool = None

# 保留旧的变量名以兼容现有代码（将根据任务类型路由）
task_queue = None  # 将在运行时根据任务类型选择对应队列
worker_pool = None  # 将在运行时根据任务类型选择对应工作者池
