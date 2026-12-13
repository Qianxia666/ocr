"""第二轮安全复查（文件系统子域）回归测试：检查点目录的路径穿越护栏。

覆盖 core/recovery_manager.py 中所有把 ``task_id`` / ``checkpoint_id`` 拼进
文件系统路径的点（``checkpoint_dir / task_id``）：

- ``_save_checkpoint_to_file``（mkdir + 写 JSON + 复制关联文件）
- ``_verify_checkpoint_integrity``（读关联文件目录）
- ``_restore_checkpoint_files``（把备份写回原路径）
- ``_delete_checkpoint``（unlink JSON + rmtree 关联文件目录）
- ``_cleanup_task_data``（rmtree 任务目录 + 删 DB 行）

修复前：``task_id="../../../../tmp/pwned"`` 会让上述写/删作用到 ``checkpoint_dir``
之外（``_coerce_task_id`` 只校验「非空字符串」）。修复后：越界一律抛
``ValueError``，由调用方已有的 ``except`` 记录并中止，绝不降级继续写/删。

每条用例都是「失败即说明护栏回归（又可穿越）」。
"""

import os
from pathlib import Path

import pytest

import core.recovery_manager as recovery_module
from core.recovery_manager import CheckpointType, RecoveryManager


def _make_manager(tmp_path) -> RecoveryManager:
    return RecoveryManager(
        checkpoint_dir=str(tmp_path / "checkpoints"),
        recovery_db_path=str(tmp_path / "recovery.db"),
        websocket_manager=None,
        error_handler=None,
    )


# --------------------------------------------------- R1：拼接护栏单元级
@pytest.mark.parametrize(
    "evil",
    [
        "../escape",
        "../../../../tmp/pwned",
        "/etc/passwd",
        "a/b",
        "..",
        ".",
        "nul\x00byte",
    ],
)
def test_r1_safe_task_dir_rejects_traversal(tmp_path, evil):
    """任何带分隔符 / 相对段 / 绝对路径的 task_id 都必须被拒绝。"""
    base = tmp_path / "checkpoints"
    base.mkdir()

    with pytest.raises(ValueError):
        recovery_module._safe_task_dir(base, evil, "unit_test")

    # 被拒的输入不能留下任何越界产物
    assert not (tmp_path.parent / "pwned").exists()


def test_r2_safe_task_dir_allows_uuid(tmp_path):
    """正常 UUID 必须照旧通过，证明护栏没有过度拦截。"""
    base = tmp_path / "checkpoints"
    base.mkdir()

    got = recovery_module._safe_task_dir(base, "4c1f0f0e-9a11-4c73-9d33-0f1e2a3b4c5d", "unit_test")

    assert got == (base / "4c1f0f0e-9a11-4c73-9d33-0f1e2a3b4c5d").resolve()


def test_r3_safe_task_dir_rejects_symlink_escape(tmp_path):
    """``checkpoints/evil`` 若是指向外部的符号链接，必须按越界拒绝。"""
    base = tmp_path / "checkpoints"
    base.mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()
    os.symlink(outside, base / "evil")

    with pytest.raises(ValueError):
        recovery_module._safe_task_dir(base, "evil", "unit_test")


# ------------------------------------------- R4：create_checkpoint 端到端
@pytest.mark.asyncio
async def test_r4_create_checkpoint_does_not_write_outside(tmp_path):
    """带 ``../`` 的 task_id 不得让检查点写到 checkpoint_dir 之外。"""
    manager = _make_manager(tmp_path)
    sentinel = tmp_path / "sentinel"
    sentinel.mkdir()

    evil_id = "../sentinel/task"

    with pytest.raises(ValueError):
        await manager.create_checkpoint(
            task_id=evil_id,
            checkpoint_type=CheckpointType.TASK_START,
            progress=0.0,
            state_data={"page": 1},
        )

    # 目标目录外没有任何新文件/目录落地
    assert list(sentinel.iterdir()) == []
    assert not (tmp_path / "sentinel" / f"{evil_id}_0_task_start.json").exists()


# --------------------------------------------- R5：_cleanup_task_data 删除
@pytest.mark.asyncio
async def test_r5_cleanup_task_data_refuses_to_rmtree_outside(tmp_path):
    """``_cleanup_task_data(task_id="../victim")`` 绝不能删到目录树之外。

    ``checkpoints/../victim`` 正好落在 tmp_path/victim —— 修复前这行 rmtree
    会把受害目录整个删掉，是本次修复要挡住的真实越界删除。
    """
    manager = _make_manager(tmp_path)
    victim = tmp_path / "victim"
    victim.mkdir()
    (victim / "keep.txt").write_text("important", encoding="utf-8")

    await manager._cleanup_task_data("../victim")

    # 删除被拒绝：受害目录与其内容必须完好
    assert victim.exists()
    assert (victim / "keep.txt").read_text(encoding="utf-8") == "important"


@pytest.mark.asyncio
async def test_r6_cleanup_task_data_still_removes_own_dir(tmp_path):
    """合法 task_id 的清理行为不变（阴性对照）：自己的目录仍被删掉。"""
    manager = _make_manager(tmp_path)
    task_id = "3f0e0b4e-1111-4222-8333-944455556666"
    own_dir = manager.checkpoint_dir / task_id
    own_dir.mkdir(parents=True)
    (own_dir / "x.json").write_text("{}", encoding="utf-8")

    await manager._cleanup_task_data(task_id)

    assert not own_dir.exists()


# ------------------------------------------ R7：_delete_checkpoint 越界删除
@pytest.mark.asyncio
async def test_r7_delete_checkpoint_refuses_path_like_checkpoint_id(tmp_path):
    """DB 行里的 checkpoint_id 若含 ``../``，unlink 不得落到 task_dir 之外。"""
    manager = _make_manager(tmp_path)
    victim = tmp_path / "victim.json"
    victim.write_text("important", encoding="utf-8")

    task_id = "aa11"
    (manager.checkpoint_dir / task_id).mkdir(parents=True, exist_ok=True)

    # 直接注入一条「恶意 checkpoint_id」的 DB 行，模拟脏数据/前置写入
    with manager._get_db_connection() as conn:
        cursor = conn.cursor()
        cursor.execute(
            "INSERT OR REPLACE INTO checkpoints "
            "(task_id, checkpoint_id, checkpoint_type, timestamp, progress, "
            "state_data, metadata, file_paths, hash_value) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (task_id, "../../victim", "task_start", "2026-12-12T00:00:00+00:00", 0.0, "{}", "{}", "[]", "x"),
        )
        conn.commit()

    await manager._delete_checkpoint("../../victim")

    # 越界目标未被 unlink
    assert victim.exists()
    assert victim.read_text(encoding="utf-8") == "important"


# --------------------------------------- R8：正常流程闭环不被护栏破坏
@pytest.mark.asyncio
async def test_r8_normal_checkpoint_roundtrip_still_works(tmp_path):
    """常规创建 + 完整性校验 + 删除仍走通，证明护栏只拦越界输入。"""
    manager = _make_manager(tmp_path)
    task_id = "6a7b8c9d-2222-4333-8444-955566667777"

    checkpoint_id = await manager.create_checkpoint(
        task_id=task_id,
        checkpoint_type=CheckpointType.TASK_START,
        progress=0.0,
        state_data={"page": 1},
    )

    checkpoint = manager._active_checkpoints[checkpoint_id]
    assert await manager._verify_checkpoint_integrity(checkpoint) is True
    assert (manager.checkpoint_dir / task_id / f"{checkpoint_id}.json").is_file()

    await manager.cleanup_checkpoint(checkpoint_id)
    assert not (manager.checkpoint_dir / task_id / f"{checkpoint_id}.json").exists()


def test_r9_safe_dir_under_rejects_empty(tmp_path):
    """空名字同样拒绝（否则 base_dir / '' 就是 base_dir 自身，rmtree 会删根）。"""
    base = tmp_path / "checkpoints"
    base.mkdir()

    with pytest.raises(ValueError):
        recovery_module._safe_dir_under(base, "", "unit_test")
    assert base.exists()
    assert Path(base).is_dir()
