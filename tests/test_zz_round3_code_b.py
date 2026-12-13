"""第三轮代码质量回归测试（2026-12-11，代码B）。

覆盖：
- core/recovery_manager.py：task_id 传 dict 的归一化与类型防御、error_handler
  关键字传参、检查点写盘不再阻塞事件循环（asyncio.to_thread）。
- core/system_integration.py：后台任务句柄持有/回收、shutdown 取消并收集、
  四组件按 stop() 真正关闭。

每条用例「失败即说明对应缺陷回归」。
"""

import asyncio
import threading
from datetime import UTC, datetime

import pytest

import core.recovery_manager as recovery_module
from core.recovery_manager import CheckpointType, RecoveryManager, TaskCheckpoint
from core.system_integration import SystemIntegration


# ------------------------------------------------------------------ 工具
def _make_manager(tmp_path, error_handler=None) -> RecoveryManager:
    return RecoveryManager(
        checkpoint_dir=str(tmp_path / "checkpoints"),
        recovery_db_path=str(tmp_path / "recovery.db"),
        websocket_manager=None,
        error_handler=error_handler,
    )


class _RecordingErrorHandler:
    """记录 handle_error 的调用参数，用于断言不再把 dict 塞进 task_id。"""

    def __init__(self):
        self.calls = []

    async def handle_error(
        self, exception, task_id=None, page_number=None, operation=None, custom_config=None, metadata=None
    ):
        self.calls.append(
            {
                "task_id": task_id,
                "operation": operation,
                "metadata": metadata,
            }
        )


# ------------------------------------------------- R1：dict 当 task_id 传入
@pytest.mark.asyncio
async def test_r1_create_checkpoint_unwraps_task_dict(tmp_path):
    """调用方把任务 dict 当 task_id 传进来时，应取真实 id 字段。"""
    manager = _make_manager(tmp_path)

    checkpoint_id = await manager.create_checkpoint(
        task_id={"task_id": "job-1001", "status": "running"},
        checkpoint_type=CheckpointType.TASK_START,
        progress=0.0,
        state_data={"page": 1},
    )

    assert checkpoint_id.startswith("job-1001_"), checkpoint_id
    assert (tmp_path / "checkpoints" / "job-1001").is_dir(), "checkpoint 目录应落在真实 id 下"
    assert "{" not in checkpoint_id and "'" not in checkpoint_id


@pytest.mark.asyncio
async def test_r2_invalid_task_id_raises_type_error(tmp_path):
    """无法解包的 task_id（dict 缺字段 / None）必须抛 TypeError，不能写出脏数据。"""
    manager = _make_manager(tmp_path)

    with pytest.raises(TypeError):
        await manager.create_checkpoint(
            task_id={"status": "running"},  # 没有 task_id / id
            checkpoint_type=CheckpointType.TASK_START,
            progress=0.0,
            state_data={},
        )

    with pytest.raises(TypeError):
        await manager.restore_from_checkpoint(task_id=None)  # type: ignore[arg-type]

    assert not list((tmp_path / "checkpoints").glob("*")), "非法输入不应留下目录"


# ------------------------------------- R3：error_handler 收到 str 而非 dict
@pytest.mark.asyncio
async def test_r3_error_handler_receives_scalar_task_id(tmp_path, monkeypatch):
    """失败路径下 handle_error 必须按关键字收到字符串 task_id 与 operation。"""
    recorder = _RecordingErrorHandler()
    manager = _make_manager(tmp_path, error_handler=recorder)

    async def _boom(self, checkpoint):
        raise RuntimeError("disk full")

    monkeypatch.setattr(RecoveryManager, "_save_checkpoint_to_file", _boom)

    with pytest.raises(RuntimeError):
        await manager.create_checkpoint(
            task_id={"task_id": "job-2002"},
            checkpoint_type=CheckpointType.TASK_START,
            progress=0.0,
            state_data={},
        )

    assert len(recorder.calls) == 1
    call = recorder.calls[0]
    assert isinstance(call["task_id"], str), f"task_id 仍是 {type(call['task_id'])}"
    assert call["task_id"] == "job-2002"
    assert call["operation"] == "create_checkpoint"
    assert call["metadata"] == {"checkpoint_type": "task_start"}


# --------------------------------------- R4：写盘不再占用事件循环线程
@pytest.mark.asyncio
async def test_r4_checkpoint_write_runs_off_the_event_loop_thread(tmp_path, monkeypatch):
    """_write_json_file 必须在线程池线程执行，且内容确实落盘。"""
    manager = _make_manager(tmp_path)
    seen = {}
    real_write = recovery_module._write_json_file

    def _spy(path, payload):
        seen["thread"] = threading.current_thread()
        return real_write(path, payload)

    monkeypatch.setattr(recovery_module, "_write_json_file", _spy)

    checkpoint = TaskCheckpoint(
        task_id="job-3003",
        checkpoint_id="job-3003_1_task_start",
        checkpoint_type=CheckpointType.TASK_START,
        timestamp=datetime.now(UTC),
        progress=0.0,
        state_data={"page": 3},
        metadata={},
        file_paths=[],
        hash_value="0" * 64,
    )
    await manager._save_checkpoint_to_file(checkpoint)

    assert seen, "_write_json_file 未被调用"
    assert seen["thread"] is not threading.main_thread(), "写盘仍在事件循环线程执行"
    written = tmp_path / "checkpoints" / "job-3003" / "job-3003_1_task_start.json"
    assert written.is_file() and '"page": 3' in written.read_text(encoding="utf-8")


# -------------------------------- S1：后台任务句柄被持有并在完成后回收
@pytest.mark.asyncio
async def test_s1_background_task_handle_held_then_discarded(tmp_path, monkeypatch):
    monkeypatch.setenv("CHECKPOINT_DIR", str(tmp_path / "cp"))
    monkeypatch.setenv("RECOVERY_DB_PATH", str(tmp_path / "recovery.db"))
    integration = SystemIntegration()

    task = integration._spawn_background_task("probe", asyncio.sleep(0.01))

    assert task in integration._background_tasks, "create_task 句柄未被持有"
    await asyncio.sleep(0.05)
    assert task.done()
    assert integration._background_tasks == set(), "任务完成后句柄未从集合移除"


# ---------------- S2：shutdown 取消后台任务并真正关闭三个有 stop() 的组件
@pytest.mark.asyncio
async def test_s2_shutdown_cancels_tasks_and_stops_components(tmp_path, monkeypatch):
    monkeypatch.setenv("CHECKPOINT_DIR", str(tmp_path / "cp"))
    monkeypatch.setenv("RECOVERY_DB_PATH", str(tmp_path / "recovery.db"))
    integration = SystemIntegration()

    stopped = []

    def _make_stop(name):
        async def _stop(*args, **kwargs):
            stopped.append(name)

        return _stop

    for name in ("timeout_manager", "system_monitor", "recovery_manager"):
        monkeypatch.setattr(getattr(integration, name), "stop", _make_stop(name), raising=False)

    task = integration._spawn_background_task("monitoring", asyncio.sleep(60))
    await asyncio.sleep(0)
    assert not task.done()

    await integration.shutdown()

    assert task.cancelled(), "shutdown 未取消后台任务"
    assert stopped == ["timeout_manager", "system_monitor", "recovery_manager"], stopped
    assert integration._background_tasks == set()

    # 幂等：重复 shutdown 不应再次调用组件的 stop()
    await integration.shutdown()
    assert stopped == ["timeout_manager", "system_monitor", "recovery_manager"]
