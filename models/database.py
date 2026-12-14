import json
import logging
import sqlite3
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from enum import Enum
from typing import Any

from core import aiosqlite_compat as aiosqlite

logger = logging.getLogger(__name__)


class TaskStatus(Enum):
    """任务状态枚举"""

    PENDING = "pending"  # 等待处理
    PROCESSING = "processing"  # 正在处理
    COMPLETED = "completed"  # 已完成
    FAILED = "failed"  # 失败
    CANCELLED = "cancelled"  # 已取消


class TaskType(Enum):
    """任务类型枚举"""

    IMAGE_OCR = "image_ocr"  # 图片OCR
    PDF_OCR = "pdf_ocr"  # PDF OCR


class DatabaseManager:
    """数据库管理器，负责SQLite数据库的初始化和连接管理"""

    def __init__(self, db_path: str | None = None):
        import os

        # 优先使用环境变量，其次使用 /app/data 目录（Docker），最后使用当前目录
        if db_path is None:
            db_path = os.getenv("DATABASE_PATH", "data/tasks.db")
            # 确保数据目录存在
            db_dir = os.path.dirname(db_path)
            if db_dir and not os.path.exists(db_dir):
                os.makedirs(db_dir, exist_ok=True)
        self.db_path = db_path

    async def _configure_connection(self, connection: aiosqlite.Connection):
        """Apply per-connection PRAGMA settings used by this service."""
        await connection.execute("PRAGMA foreign_keys = ON")
        await connection.execute("PRAGMA busy_timeout = 5000")

    async def initialize(self):
        """初始化数据库表结构"""
        async with aiosqlite.connect(self.db_path) as db:
            await self._configure_connection(db)
            await db.execute("PRAGMA journal_mode = WAL")

            # 创建用户表
            await db.execute("""
                CREATE TABLE IF NOT EXISTS users (
                    id TEXT PRIMARY KEY,
                    username TEXT UNIQUE NOT NULL,
                    password_hash TEXT NOT NULL,
                    is_admin BOOLEAN DEFAULT 0,
                    is_disabled BOOLEAN DEFAULT 0,
                    total_pages INTEGER DEFAULT 0,
                    used_pages INTEGER DEFAULT 0,
                    created_at TEXT NOT NULL,
                    last_login TEXT,
                    session_token TEXT,
                    session_expires_at TEXT DEFAULT (datetime('now','+7 days'))
                )
            """)

            # 创建兑换码表
            await db.execute("""
                CREATE TABLE IF NOT EXISTS redemption_codes (
                    code TEXT PRIMARY KEY,
                    pages INTEGER NOT NULL,
                    max_uses INTEGER DEFAULT 1,
                    used_count INTEGER DEFAULT 0,
                    created_by TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    expires_at TEXT,
                    is_active BOOLEAN DEFAULT 1,
                    description TEXT,
                    FOREIGN KEY (created_by) REFERENCES users (id)
                )
            """)

            # 创建兑换记录表
            await db.execute("""
                CREATE TABLE IF NOT EXISTS redemption_history (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    user_id TEXT NOT NULL,
                    code TEXT NOT NULL,
                    pages_granted INTEGER NOT NULL,
                    redeemed_at TEXT NOT NULL,
                    FOREIGN KEY (user_id) REFERENCES users (id),
                    FOREIGN KEY (code) REFERENCES redemption_codes (code)
                )
            """)

            # 创建系统设置表
            await db.execute("""
                CREATE TABLE IF NOT EXISTS system_settings (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL,
                    description TEXT,
                    updated_at TEXT NOT NULL
                )
            """)

            # 创建注册令牌表
            await db.execute("""
                CREATE TABLE IF NOT EXISTS registration_tokens (
                    token TEXT PRIMARY KEY,
                    max_uses INTEGER NOT NULL,
                    used_count INTEGER DEFAULT 0,
                    created_by TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    expires_at TEXT,
                    is_active BOOLEAN DEFAULT 1,
                    description TEXT,
                    FOREIGN KEY (created_by) REFERENCES users (id)
                )
            """)

            # 创建注册令牌使用记录表
            await db.execute("""
                CREATE TABLE IF NOT EXISTS registration_token_history (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    user_id TEXT NOT NULL,
                    token TEXT NOT NULL,
                    username TEXT NOT NULL,
                    user_uuid TEXT NOT NULL,
                    registered_at TEXT NOT NULL,
                    FOREIGN KEY (user_id) REFERENCES users (id),
                    FOREIGN KEY (token) REFERENCES registration_tokens (token)
                )
            """)

            # 创建OCR IP跟踪表
            await db.execute("""
                CREATE TABLE IF NOT EXISTS ocr_ip_tracking (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    user_id TEXT NOT NULL,
                    client_ip TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    FOREIGN KEY (user_id) REFERENCES users (id)
                )
            """)

            # 创建用户协议表
            await db.execute("""
                CREATE TABLE IF NOT EXISTS user_agreements (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    content TEXT NOT NULL,
                    version INTEGER NOT NULL,
                    is_active BOOLEAN DEFAULT 1,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                )
            """)

            # 创建用户协议接受记录表
            await db.execute("""
                CREATE TABLE IF NOT EXISTS user_agreement_acceptance (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    user_id TEXT NOT NULL,
                    agreement_id INTEGER NOT NULL,
                    accepted_at TEXT NOT NULL,
                    FOREIGN KEY (user_id) REFERENCES users (id),
                    FOREIGN KEY (agreement_id) REFERENCES user_agreements (id)
                )
            """)

            # 初始化系统设置（如果不存在）
            await db.execute(
                """
                INSERT OR IGNORE INTO system_settings (key, value, description, updated_at)
                VALUES ('registration_enabled', 'true', '是否允许新用户注册', ?)
            """,
                (datetime.now(UTC).isoformat(),),
            )

            # 初始化IP滥用检测设置（从环境变量读取默认值）
            # 默认关闭：该检测按 client_ip 聚合账户数，NAT/共享出口下容易误伤，
            # 需要时由管理员在设置页或 IP_ABUSE_DETECTION_ENABLED=true 显式开启。
            import os

            ip_abuse_enabled = os.getenv("IP_ABUSE_DETECTION_ENABLED", "false")
            ip_abuse_threshold = os.getenv("IP_ABUSE_ACCOUNTS_THRESHOLD", "3")
            ip_abuse_days = os.getenv("IP_ABUSE_DAYS_WINDOW", "7")

            await db.execute(
                """
                INSERT OR IGNORE INTO system_settings (key, value, description, updated_at)
                VALUES ('ip_abuse_detection_enabled', ?, 'IP滥用检测开关', ?)
            """,
                (ip_abuse_enabled, datetime.now(UTC).isoformat()),
            )

            await db.execute(
                """
                INSERT OR IGNORE INTO system_settings (key, value, description, updated_at)
                VALUES ('ip_abuse_accounts_threshold', ?, '同一IP账户数阈值', ?)
            """,
                (ip_abuse_threshold, datetime.now(UTC).isoformat()),
            )

            await db.execute(
                """
                INSERT OR IGNORE INTO system_settings (key, value, description, updated_at)
                VALUES ('ip_abuse_days_window', ?, 'IP滥用检测天数窗口', ?)
            """,
                (ip_abuse_days, datetime.now(UTC).isoformat()),
            )

            # 初始化 Turnstile 验证开关设置（从环境变量读取默认值）
            turnstile_enabled_env = os.getenv("TURNSTILE_ENABLED", "")
            turnstile_enabled_default = "false" if not turnstile_enabled_env else turnstile_enabled_env.lower()

            await db.execute(
                """
                INSERT OR IGNORE INTO system_settings (key, value, description, updated_at)
                VALUES ('turnstile_enabled', ?, 'Cloudflare Turnstile 人机验证开关', ?)
            """,
                (turnstile_enabled_default, datetime.now(UTC).isoformat()),
            )

            # 初始化广播系统配置
            now = datetime.now(UTC).isoformat()
            await db.execute(
                """
                INSERT OR IGNORE INTO system_settings (key, value, description, updated_at)
                VALUES ('broadcast_enabled', 'false', '广播条开关', ?)
            """,
                (now,),
            )

            await db.execute(
                """
                INSERT OR IGNORE INTO system_settings (key, value, description, updated_at)
                VALUES ('broadcast_message', '欢迎使用OCR系统!', '广播内容', ?)
            """,
                (now,),
            )

            await db.execute(
                """
                INSERT OR IGNORE INTO system_settings (key, value, description, updated_at)
                VALUES ('broadcast_link', '', '广播链接(可选)', ?)
            """,
                (now,),
            )

            await db.execute(
                """
                INSERT OR IGNORE INTO system_settings (key, value, description, updated_at)
                VALUES ('broadcast_type', 'info', '广播样式类型(info/warning/success)', ?)
            """,
                (now,),
            )

            await db.execute(
                """
                INSERT OR IGNORE INTO system_settings (key, value, description, updated_at)
                VALUES ('broadcast_closable', 'true', '是否可关闭', ?)
            """,
                (now,),
            )

            # 初始化公告系统配置
            await db.execute(
                """
                INSERT OR IGNORE INTO system_settings (key, value, description, updated_at)
                VALUES ('announcement_enabled', 'false', '公告功能开关', ?)
            """,
                (now,),
            )

            await db.execute(
                """
                INSERT OR IGNORE INTO system_settings (key, value, description, updated_at)
                VALUES ('announcement_content', '# 欢迎使用本系统！\n\n请注意及时保存您的工作。',
                        '公告内容(Markdown格式)', ?)
            """,
                (now,),
            )

            await db.execute(
                """
                INSERT OR IGNORE INTO system_settings (key, value, description, updated_at)
                VALUES ('announcement_type', 'info', '公告样式类型(info/warning/success/error)', ?)
            """,
                (now,),
            )

            await db.execute(
                """
                INSERT OR IGNORE INTO system_settings (key, value, description, updated_at)
                VALUES ('announcement_closable', 'true', '是否可关闭', ?)
            """,
                (now,),
            )

            # 初始化默认用户协议
            await db.execute(
                """
                INSERT OR IGNORE INTO user_agreements (id, content, version, is_active, created_at, updated_at)
                VALUES (1, ?, 1, 1, ?, ?)
            """,
                (
                    """# 用户服务协议

欢迎使用本OCR服务平台!

## 1. 服务说明
本平台提供基于AI的光学字符识别(OCR)服务,支持图片和PDF文件的文字提取。

## 2. 用户责任
- 用户应保证上传的文件内容合法合规
- 禁止上传包含违法、暴力、色情等不良信息的文件
- 禁止滥用服务进行恶意攻击或其他违法行为

## 3. 隐私保护
- 我们重视您的隐私保护
- 上传的文件仅用于OCR处理,不会用于其他用途
- 处理完成后文件将被安全删除

## 4. 服务限制
- 平台可能会对单个用户的使用量进行限制
- 管理员有权暂停或终止违规用户的服务

## 5. 免责声明
- 本服务按"现状"提供,不保证100%的识别准确率
- 因服务使用产生的任何后果由用户自行承担

## 6. 协议修改
本协议可能会不定期更新,请定期查看最新版本。

感谢您的使用!""",
                    now,
                    now,
                ),
            )

            # 创建任务表
            await db.execute("""
                CREATE TABLE IF NOT EXISTS tasks (
                    id TEXT PRIMARY KEY,
                    user_id TEXT,  -- 所属用户ID
                    task_type TEXT NOT NULL,
                    status TEXT NOT NULL DEFAULT 'pending',
                    file_name TEXT,
                    file_size INTEGER,
                    total_pages INTEGER DEFAULT 1,
                    processed_pages INTEGER DEFAULT 0,
                    failed_pages INTEGER DEFAULT 0,
                    progress REAL DEFAULT 0.0,
                    processing_rate REAL DEFAULT 0.0,  -- 处理速度 (页/秒)
                    estimated_time_remaining INTEGER DEFAULT 0,  -- 预估剩余时间 (秒)
                    created_at TEXT NOT NULL,
                    started_at TEXT,
                    completed_at TEXT,
                    last_updated_at TEXT,
                    error_message TEXT,
                    client_ip TEXT,  -- 客户端IP地址
                    metadata TEXT,  -- JSON格式存储额外信息
                    result_summary TEXT,  -- JSON格式存储处理结果摘要
                    page_strategy TEXT DEFAULT 'auto',  -- 分页策略: auto/fixed/adaptive
                    batch_size INTEGER DEFAULT 4,  -- 批处理大小
                    retry_count INTEGER DEFAULT 0,  -- 重试次数
                    max_retries INTEGER DEFAULT 3,  -- 最大重试次数
                    FOREIGN KEY (user_id) REFERENCES users (id)
                )
            """)

            # 创建页面结果表
            await db.execute("""
                CREATE TABLE IF NOT EXISTS page_results (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    task_id TEXT NOT NULL,
                    page_number INTEGER NOT NULL,
                    status TEXT NOT NULL DEFAULT 'pending',
                    content TEXT,
                    content_length INTEGER DEFAULT 0,
                    error_message TEXT,
                    processing_time REAL,
                    retry_count INTEGER DEFAULT 0,
                    max_retries INTEGER DEFAULT 3,
                    batch_id TEXT,  -- 批次ID，用于批量处理跟踪
                    priority INTEGER DEFAULT 0,  -- 页面优先级
                    created_at TEXT NOT NULL,
                    updated_at TEXT,
                    started_at TEXT,  -- 页面开始处理时间
                    completed_at TEXT,  -- 页面完成时间
                    FOREIGN KEY (task_id) REFERENCES tasks (id) ON DELETE CASCADE,
                    UNIQUE(task_id, page_number)
                )
            """)

            # 创建进度跟踪表
            await db.execute("""
                CREATE TABLE IF NOT EXISTS task_progress (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    task_id TEXT NOT NULL,
                    timestamp TEXT NOT NULL,
                    progress REAL NOT NULL,
                    processed_pages INTEGER NOT NULL,
                    failed_pages INTEGER NOT NULL,
                    processing_rate REAL,
                    estimated_time_remaining INTEGER,
                    current_batch_id TEXT,
                    message TEXT,
                    FOREIGN KEY (task_id) REFERENCES tasks (id) ON DELETE CASCADE
                )
            """)

            # 创建批次处理表
            await db.execute("""
                CREATE TABLE IF NOT EXISTS page_batches (
                    id TEXT PRIMARY KEY,
                    task_id TEXT NOT NULL,
                    batch_number INTEGER NOT NULL,
                    status TEXT NOT NULL DEFAULT 'pending',
                    page_start INTEGER NOT NULL,
                    page_end INTEGER NOT NULL,
                    pages_count INTEGER NOT NULL,
                    processed_pages INTEGER DEFAULT 0,
                    failed_pages INTEGER DEFAULT 0,
                    created_at TEXT NOT NULL,
                    started_at TEXT,
                    completed_at TEXT,
                    processing_time REAL,
                    FOREIGN KEY (task_id) REFERENCES tasks (id) ON DELETE CASCADE,
                    UNIQUE(task_id, batch_number)
                )
            """)

            # 创建内容审查日志表
            await db.execute("""
                CREATE TABLE IF NOT EXISTS moderation_logs (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    task_id TEXT NOT NULL,
                    page_number INTEGER,
                    action TEXT NOT NULL,
                    risk_level TEXT,
                    violation_types TEXT,
                    reason TEXT,
                    original_content TEXT,
                    created_at TEXT NOT NULL,
                    FOREIGN KEY (task_id) REFERENCES tasks (id) ON DELETE CASCADE
                )
            """)

            # 创建索引以提高查询性能
            # 用户表索引
            await db.execute("CREATE INDEX IF NOT EXISTS idx_users_username ON users (username)")
            await db.execute("CREATE INDEX IF NOT EXISTS idx_users_session_token ON users (session_token)")
            await db.execute("CREATE INDEX IF NOT EXISTS idx_users_is_admin ON users (is_admin)")

            # 检查并迁移 users 表：老库缺少 session_expires_at 列则补齐（S-05 会话过期）
            try:
                async with db.execute("PRAGMA table_info(users)") as cursor:
                    user_columns = await cursor.fetchall()
                    user_column_names = [col[1] for col in user_columns]

                if "session_expires_at" not in user_column_names and len(user_column_names) > 0:
                    logger.warning("检测到旧的users表结构，正在添加session_expires_at列...")
                    try:
                        await db.execute(
                            "ALTER TABLE users ADD COLUMN session_expires_at TEXT DEFAULT (datetime('now','+7 days'))"
                        )
                    except sqlite3.OperationalError as alter_error:
                        # 低版本 SQLite 不允许 ADD COLUMN 使用非恒定默认值，退化为「加列 + 回填」
                        logger.warning("直接添加带默认值的列失败(%s)，改用回填方式迁移", alter_error)
                        await db.execute("ALTER TABLE users ADD COLUMN session_expires_at TEXT")
                        await db.execute("""
                            UPDATE users SET session_expires_at = datetime('now','+7 days')
                            WHERE session_expires_at IS NULL
                        """)
                    logger.info("users表迁移完成，已添加session_expires_at列")
            except Exception as e:
                logger.error(f"users表迁移检查失败: {e}")

            # 审查日志表索引
            await db.execute("CREATE INDEX IF NOT EXISTS idx_moderation_logs_task_id ON moderation_logs (task_id)")
            await db.execute("CREATE INDEX IF NOT EXISTS idx_moderation_logs_action ON moderation_logs (action)")
            await db.execute(
                "CREATE INDEX IF NOT EXISTS idx_moderation_logs_created_at ON moderation_logs (created_at)"
            )

            # 兑换码表索引
            await db.execute(
                "CREATE INDEX IF NOT EXISTS idx_redemption_codes_is_active ON redemption_codes (is_active)"
            )
            await db.execute(
                "CREATE INDEX IF NOT EXISTS idx_redemption_codes_created_by ON redemption_codes (created_by)"
            )
            await db.execute(
                "CREATE INDEX IF NOT EXISTS idx_redemption_codes_expires_at ON redemption_codes (expires_at)"
            )

            # 兑换记录表索引
            await db.execute(
                "CREATE INDEX IF NOT EXISTS idx_redemption_history_user_id ON redemption_history (user_id)"
            )
            await db.execute("CREATE INDEX IF NOT EXISTS idx_redemption_history_code ON redemption_history (code)")
            try:
                # 同一用户同一兑换码只能入账一次（防止并发重复兑换）
                await db.execute(
                    "CREATE UNIQUE INDEX IF NOT EXISTS idx_redemption_history_user_code "
                    "ON redemption_history (user_id, code)"
                )
            except Exception as e:
                logger.warning(f"创建兑换记录唯一索引失败（可能存在历史重复数据）: {e}")

            # 注册令牌表索引
            await db.execute(
                "CREATE INDEX IF NOT EXISTS idx_registration_tokens_is_active ON registration_tokens (is_active)"
            )
            await db.execute(
                "CREATE INDEX IF NOT EXISTS idx_registration_tokens_created_by ON registration_tokens (created_by)"
            )
            await db.execute(
                "CREATE INDEX IF NOT EXISTS idx_registration_tokens_expires_at ON registration_tokens (expires_at)"
            )

            # 注册令牌使用记录表索引
            await db.execute(
                "CREATE INDEX IF NOT EXISTS idx_registration_token_history_user_id "
                "ON registration_token_history (user_id)"
            )
            await db.execute(
                "CREATE INDEX IF NOT EXISTS idx_registration_token_history_token ON registration_token_history (token)"
            )

            # OCR IP跟踪表索引
            await db.execute("CREATE INDEX IF NOT EXISTS idx_ocr_ip_tracking_user_id ON ocr_ip_tracking (user_id)")
            await db.execute("CREATE INDEX IF NOT EXISTS idx_ocr_ip_tracking_client_ip ON ocr_ip_tracking (client_ip)")
            await db.execute(
                "CREATE INDEX IF NOT EXISTS idx_ocr_ip_tracking_created_at ON ocr_ip_tracking (created_at)"
            )

            # 用户协议表索引
            await db.execute("CREATE INDEX IF NOT EXISTS idx_user_agreements_is_active ON user_agreements (is_active)")
            await db.execute("CREATE INDEX IF NOT EXISTS idx_user_agreements_version ON user_agreements (version)")
            await db.execute(
                "CREATE INDEX IF NOT EXISTS idx_user_agreement_acceptance_user_id "
                "ON user_agreement_acceptance (user_id)"
            )
            await db.execute(
                "CREATE INDEX IF NOT EXISTS idx_user_agreement_acceptance_agreement_id "
                "ON user_agreement_acceptance (agreement_id)"
            )

            # 检查并迁移旧数据：如果tasks表存在但没有user_id列，则添加
            try:
                # 检查user_id列是否存在
                async with db.execute("PRAGMA table_info(tasks)") as cursor:
                    columns = await cursor.fetchall()
                    column_names = [col[1] for col in columns]

                    if "user_id" not in column_names and len(column_names) > 0:
                        # 旧表存在但没有user_id列，需要迁移
                        logger.warning("检测到旧的tasks表结构，正在添加user_id列...")
                        await db.execute("ALTER TABLE tasks ADD COLUMN user_id TEXT")
                        logger.info("tasks表迁移完成，已添加user_id列")

                    # 检查client_ip列是否存在，如果不存在则添加
                    if "client_ip" not in column_names and len(column_names) > 0:
                        logger.warning("检测到tasks表缺少client_ip列，正在添加...")
                        await db.execute("ALTER TABLE tasks ADD COLUMN client_ip TEXT")
                        logger.info("tasks表迁移完成，已添加client_ip列")
            except Exception as e:
                logger.error(f"tasks表迁移检查失败: {e}")

            # 任务表索引（在迁移后创建）
            await db.execute("CREATE INDEX IF NOT EXISTS idx_tasks_user_id ON tasks (user_id)")
            await db.execute("CREATE INDEX IF NOT EXISTS idx_tasks_status ON tasks (status)")
            await db.execute("CREATE INDEX IF NOT EXISTS idx_tasks_created_at ON tasks (created_at)")
            await db.execute("CREATE INDEX IF NOT EXISTS idx_tasks_progress ON tasks (progress)")
            await db.execute("CREATE INDEX IF NOT EXISTS idx_page_results_task_id ON page_results (task_id)")
            await db.execute("CREATE INDEX IF NOT EXISTS idx_page_results_status ON page_results (status)")

            # 检查 batch_id 列是否存在，如果存在则创建索引
            try:
                await db.execute("CREATE INDEX IF NOT EXISTS idx_page_results_batch ON page_results (batch_id)")
            except sqlite3.OperationalError as e:
                if "no such column" in str(e):
                    logger.warning("batch_id 列不存在，跳过创建索引")
                else:
                    raise

            await db.execute("CREATE INDEX IF NOT EXISTS idx_task_progress_task_id ON task_progress (task_id)")
            await db.execute("CREATE INDEX IF NOT EXISTS idx_task_progress_timestamp ON task_progress (timestamp)")
            await db.execute("CREATE INDEX IF NOT EXISTS idx_page_batches_task_id ON page_batches (task_id)")
            await db.execute("CREATE INDEX IF NOT EXISTS idx_page_batches_status ON page_batches (status)")

            await db.commit()
            logger.info("数据库表结构初始化完成")

    @asynccontextmanager
    async def get_connection(self):
        """获取数据库连接的上下文管理器。

        连接必须在所有失败路径上关闭：``_configure_connection`` 一旦抛错
        （数据库被锁、文件损坏、PRAGMA 权限受限），原实现会直接跳出生成器，
        已打开的 sqlite3 句柄既没有 ``yield`` 也没有 ``finally`` 可走，
        每次调用都会泄漏一个文件描述符。
        """
        connection = await aiosqlite.connect(self.db_path)
        try:
            await self._configure_connection(connection)
            yield connection
        finally:
            await connection.close()


class TaskModel:
    """任务模型，提供任务相关的数据库操作"""

    def __init__(self, db_manager: DatabaseManager):
        self.db_manager = db_manager

    async def create_task(
        self,
        task_id: str,
        task_type: TaskType,
        file_name: str,
        file_size: int,
        total_pages: int = 1,
        user_id: str | None = None,
        client_ip: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> bool:
        """创建新任务"""
        try:
            async with self.db_manager.get_connection() as db:
                await db.execute(
                    """
                    INSERT INTO tasks (
                        id, user_id, task_type, status, file_name, file_size,
                        total_pages, client_ip, created_at, metadata
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                    (
                        task_id,
                        user_id,
                        task_type.value,
                        TaskStatus.PENDING.value,
                        file_name,
                        file_size,
                        total_pages,
                        client_ip,
                        datetime.now(UTC).isoformat(),
                        json.dumps(metadata) if metadata else None,
                    ),
                )
                await db.commit()
                logger.info(f"任务 {task_id} 创建成功 (用户: {user_id}, IP: {client_ip})")
                return True
        except Exception as e:
            logger.error(f"创建任务失败 {task_id}: {e}")
            return False

    async def get_task(self, task_id: str) -> dict[str, Any] | None:
        """获取任务信息"""
        try:
            async with self.db_manager.get_connection() as db:
                db.row_factory = aiosqlite.Row
                async with db.execute(
                    """
                    SELECT * FROM tasks WHERE id = ?
                """,
                    (task_id,),
                ) as cursor:
                    row = await cursor.fetchone()
                    if row:
                        task = dict(row)
                        # 解析JSON字段
                        if task.get("metadata"):
                            task["metadata"] = json.loads(task["metadata"])
                        if task.get("result_summary"):
                            task["result_summary"] = json.loads(task["result_summary"])
                        return task
                    return None
        except Exception as e:
            logger.error(f"获取任务失败 {task_id}: {e}")
            return None

    async def update_task_status(
        self,
        task_id: str,
        status: TaskStatus,
        error_message: str | None = None,
        progress: float | None = None,
        processed_pages: int | None = None,
        failed_pages: int | None = None,
        processing_rate: float | None = None,
        estimated_time_remaining: int | None = None,
    ) -> bool:
        """更新任务状态"""
        try:
            async with self.db_manager.get_connection() as db:
                # 构建更新字段
                fields = ["status = ?", "last_updated_at = ?"]
                values = [status.value, datetime.now(UTC).isoformat()]

                if error_message is not None:
                    fields.append("error_message = ?")
                    values.append(error_message)

                if progress is not None:
                    fields.append("progress = ?")
                    values.append(progress)

                if processed_pages is not None:
                    fields.append("processed_pages = ?")
                    values.append(processed_pages)

                if failed_pages is not None:
                    fields.append("failed_pages = ?")
                    values.append(failed_pages)

                if processing_rate is not None:
                    fields.append("processing_rate = ?")
                    values.append(processing_rate)

                if estimated_time_remaining is not None:
                    fields.append("estimated_time_remaining = ?")
                    values.append(estimated_time_remaining)

                # 根据状态设置时间戳
                if status == TaskStatus.PROCESSING:
                    # 只记录首次开始时间：备用 PDF 路径会按批次反复刷新进度，
                    # 无条件覆盖会让 started_at 漂移到最后一个批次，
                    # 管理端「开始时间」与处理耗时统计随之失真。
                    fields.append("started_at = COALESCE(started_at, ?)")
                    values.append(datetime.now(UTC).isoformat())
                    # 主路径先落 FAILED、再由备用路径改回 PROCESSING 时，
                    # 上一轮终态写入的 completed_at 必须清空，否则「处理中」
                    # 的任务会带着早于实际完成的完成时间，耗时统计随之失真。
                    fields.append("completed_at = NULL")
                elif status in [TaskStatus.COMPLETED, TaskStatus.FAILED, TaskStatus.CANCELLED]:
                    fields.append("completed_at = ?")
                    values.append(datetime.now(UTC).isoformat())

                values.append(task_id)

                await db.execute(
                    f"""
                    UPDATE tasks SET {", ".join(fields)} WHERE id = ?
                """,
                    values,
                )
                await db.commit()
                return True
        except Exception as e:
            logger.error(f"更新任务状态失败 {task_id}: {e}")
            return False

    async def update_task_result_summary(self, task_id: str, result_summary: dict[str, Any]) -> bool:
        """更新任务结果摘要"""
        try:
            async with self.db_manager.get_connection() as db:
                await db.execute(
                    """
                    UPDATE tasks SET result_summary = ? WHERE id = ?
                """,
                    (json.dumps(result_summary), task_id),
                )
                await db.commit()
                return True
        except Exception as e:
            logger.error(f"更新任务结果摘要失败 {task_id}: {e}")
            return False

    async def get_tasks_by_status(self, status: TaskStatus, limit: int = 100) -> list[dict[str, Any]]:
        """根据状态获取任务列表"""
        try:
            async with self.db_manager.get_connection() as db:
                db.row_factory = aiosqlite.Row
                async with db.execute(
                    """
                    SELECT * FROM tasks WHERE status = ?
                    ORDER BY created_at ASC LIMIT ?
                """,
                    (status.value, limit),
                ) as cursor:
                    rows = await cursor.fetchall()
                    tasks = []
                    for row in rows:
                        task = dict(row)
                        if task.get("metadata"):
                            task["metadata"] = json.loads(task["metadata"])
                        if task.get("result_summary"):
                            task["result_summary"] = json.loads(task["result_summary"])
                        tasks.append(task)
                    return tasks
        except Exception as e:
            logger.error(f"获取任务列表失败 {status.value}: {e}")
            return []

    async def get_recent_tasks(
        self,
        limit: int = 50,
        user_id: str | None = None,
        status: str | None = None,
        offset: int = 0,
    ) -> list[dict[str, Any]]:
        """获取最近的任务列表，可选按用户筛选"""
        try:
            async with self.db_manager.get_connection() as db:
                db.row_factory = aiosqlite.Row

                conditions = []
                params = []
                if user_id:
                    conditions.append("user_id = ?")
                    params.append(user_id)
                if status:
                    conditions.append("status = ?")
                    params.append(status)

                where_clause = f"WHERE {' AND '.join(conditions)}" if conditions else ""
                query = f"""
                    SELECT * FROM tasks
                    {where_clause}
                    ORDER BY created_at DESC LIMIT ? OFFSET ?
                """
                params.extend([max(limit, 1), max(offset, 0)])

                async with db.execute(query, params) as cursor:
                    rows = await cursor.fetchall()
                    tasks = []
                    for row in rows:
                        task = dict(row)
                        if task.get("metadata"):
                            task["metadata"] = json.loads(task["metadata"])
                        if task.get("result_summary"):
                            task["result_summary"] = json.loads(task["result_summary"])
                        tasks.append(task)
                    return tasks
        except Exception as e:
            logger.error(f"获取最近任务列表失败: {e}")
            return []

    async def get_all_tasks_with_users(
        self,
        limit: int = 100,
        offset: int = 0,
        user_id_filter: str | None = None,
        search_query: str | None = None,
        status: str | None = None,
    ) -> list[dict[str, Any]]:
        """获取所有任务列表（包含用户信息），供管理员使用"""
        try:
            async with self.db_manager.get_connection() as db:
                db.row_factory = aiosqlite.Row

                where_clause, params = self._build_task_filter(user_id_filter, search_query, status)

                # 完整查询
                query = f"""
                    SELECT
                        t.id, t.user_id, t.task_type, t.status, t.file_name, t.file_size,
                        t.total_pages, t.processed_pages, t.failed_pages, t.progress,
                        t.created_at, t.started_at, t.completed_at, t.error_message, t.client_ip,
                        u.username, u.id as user_uuid
                    FROM tasks t
                    LEFT JOIN users u ON t.user_id = u.id
                    {where_clause}
                    ORDER BY t.created_at DESC
                    LIMIT ? OFFSET ?
                """
                params.extend([limit, offset])

                async with db.execute(query, params) as cursor:
                    rows = await cursor.fetchall()
                    return [dict(row) for row in rows]
        except Exception as e:
            logger.error(f"获取任务列表（含用户信息）失败: {e}")
            return []

    @staticmethod
    def _build_task_filter(
        user_id_filter: str | None = None,
        search_query: str | None = None,
        status: str | None = None,
    ) -> tuple[str, list[Any]]:
        """构建管理员任务列表的 WHERE 子句。

        所有条件都用 AND 组合；内容搜索作为子查询参与组合，
        避免 ``base_conditions OR content_condition`` 造成的越权查询。
        ``status`` 进入 SQL 而不是前端过滤，否则只能筛到当前这一页。
        """
        query_parts = []
        params: list[Any] = []

        if user_id_filter:
            query_parts.append("t.user_id = ?")
            params.append(user_id_filter)

        if status:
            query_parts.append("t.status = ?")
            params.append(status)

        if search_query:
            search_pattern = f"%{search_query}%"
            query_parts.append(
                "("
                "t.file_name LIKE ? OR u.username LIKE ? OR t.id LIKE ? OR t.user_id LIKE ? "
                "OR t.id IN (SELECT task_id FROM page_results WHERE content LIKE ?)"
                ")"
            )
            params.extend([search_pattern] * 5)

        where_clause = "WHERE " + " AND ".join(query_parts) if query_parts else ""
        return where_clause, params

    async def count_tasks(
        self,
        user_id_filter: str | None = None,
        search_query: str | None = None,
        status: str | None = None,
    ) -> int:
        """统计任务总数（支持筛选），筛选逻辑与列表查询保持一致"""
        try:
            async with self.db_manager.get_connection() as db:
                where_clause, params = self._build_task_filter(user_id_filter, search_query, status)

                query = f"""
                    SELECT COUNT(*) FROM tasks t
                    LEFT JOIN users u ON t.user_id = u.id
                    {where_clause}
                """

                async with db.execute(query, params) as cursor:
                    row = await cursor.fetchone()
                    return row[0] if row else 0
        except Exception as e:
            logger.error(f"统计任务数失败: {e}")
            return 0

    async def get_task_stats_by_user(self, user_id: str | None = None) -> dict[str, Any]:
        """获取任务统计信息，可选按用户筛选"""
        try:
            async with self.db_manager.get_connection() as db:
                if user_id:
                    # 特定用户的统计
                    query = """
                        SELECT
                            COUNT(*) as total_tasks,
                            SUM(CASE WHEN status = 'completed' THEN 1 ELSE 0 END) as completed_tasks,
                            SUM(CASE WHEN status = 'failed' THEN 1 ELSE 0 END) as failed_tasks,
                            SUM(CASE WHEN status = 'processing' THEN 1 ELSE 0 END) as processing_tasks,
                            SUM(CASE WHEN status = 'pending' THEN 1 ELSE 0 END) as pending_tasks,
                            SUM(total_pages) as total_pages,
                            SUM(processed_pages) as processed_pages
                        FROM tasks
                        WHERE user_id = ?
                    """
                    params = (user_id,)
                else:
                    # 全局统计
                    query = """
                        SELECT
                            COUNT(*) as total_tasks,
                            SUM(CASE WHEN status = 'completed' THEN 1 ELSE 0 END) as completed_tasks,
                            SUM(CASE WHEN status = 'failed' THEN 1 ELSE 0 END) as failed_tasks,
                            SUM(CASE WHEN status = 'processing' THEN 1 ELSE 0 END) as processing_tasks,
                            SUM(CASE WHEN status = 'pending' THEN 1 ELSE 0 END) as pending_tasks,
                            SUM(total_pages) as total_pages,
                            SUM(processed_pages) as processed_pages
                        FROM tasks
                    """
                    params = ()

                async with db.execute(query, params) as cursor:
                    row = await cursor.fetchone()
                    if row:
                        return {
                            "total_tasks": row[0] or 0,
                            "completed_tasks": row[1] or 0,
                            "failed_tasks": row[2] or 0,
                            "processing_tasks": row[3] or 0,
                            "pending_tasks": row[4] or 0,
                            "total_pages": row[5] or 0,
                            "processed_pages": row[6] or 0,
                        }
                    return {}
        except Exception as e:
            logger.error(f"获取任务统计失败: {e}")
            return {}


class PageResultModel:
    """页面结果模型，提供页面处理结果相关的数据库操作"""

    def __init__(self, db_manager: DatabaseManager):
        self.db_manager = db_manager

    async def create_page_result(self, task_id: str, page_number: int, status: str = "pending") -> bool:
        """创建页面处理结果记录（幂等）。

        语义是「确保该页存在一条记录」，不是「覆盖」。原实现用
        ``INSERT OR REPLACE``，在 ``UNIQUE(task_id, page_number)`` 冲突时会
        **删除整行再插入**：已落库的 ``content``/``content_length``/
        ``retry_count``/``batch_id``/``priority``/``started_at`` 全部被打回默认值，
        行 ``id`` 也会被重新分配。重试路径（task_manager.py:1101/1158/1645/1665、
        task_queue.py:322）再次调用本方法时，重试计数会被清零，存在无限重试与
        结果丢失风险，故改为 ``INSERT OR IGNORE``：冲突时保持原行不动。
        注：SQLite 的冲突消解不影响 FOREIGN KEY，task_id 不存在时仍会抛错。
        """
        try:
            async with self.db_manager.get_connection() as db:
                await db.execute(
                    """
                    INSERT OR IGNORE INTO page_results (
                        task_id, page_number, status, created_at
                    ) VALUES (?, ?, ?, ?)
                """,
                    (task_id, page_number, status, datetime.now(UTC).isoformat()),
                )
                await db.commit()
                return True
        except Exception as e:
            logger.error(f"创建页面结果失败 {task_id}-{page_number}: {e}")
            return False

    async def update_page_result(
        self,
        task_id: str,
        page_number: int,
        status: str,
        content: str | None = None,
        error_message: str | None = None,
        processing_time: float | None = None,
        batch_id: str | None = None,
        retry_count: int | None = None,
    ) -> bool:
        """更新页面处理结果"""
        try:
            async with self.db_manager.get_connection() as db:
                # 构建更新字段
                fields = ["status = ?", "updated_at = ?"]
                values = [status, datetime.now(UTC).isoformat()]

                if content is not None:
                    fields.append("content = ?")
                    fields.append("content_length = ?")
                    values.append(content)
                    values.append(len(content) if content else 0)

                if error_message is not None:
                    fields.append("error_message = ?")
                    values.append(error_message)

                if processing_time is not None:
                    fields.append("processing_time = ?")
                    values.append(processing_time)

                if batch_id is not None:
                    fields.append("batch_id = ?")
                    values.append(batch_id)

                if retry_count is not None:
                    fields.append("retry_count = ?")
                    values.append(retry_count)

                # 根据状态设置时间戳：整单重试会把同一页改回 processing，
                # 必须像 tasks 表一样只记首次开始时间并清空上一轮的完成时间，
                # 否则「处理中」的页面会带着上一轮的 completed_at。
                if status == "processing":
                    fields.append("started_at = COALESCE(started_at, ?)")
                    values.append(datetime.now(UTC).isoformat())
                    fields.append("completed_at = NULL")
                    # 上一轮的正文/错误信息同样属于上一轮结果：整单重试把页面改回
                    # processing 时必须清掉，否则「处理中」页面会展示旧内容。
                    if content is None:
                        fields.append("content = NULL")
                        fields.append("content_length = 0")
                    if error_message is None:
                        fields.append("error_message = NULL")
                elif status in ["completed", "failed", "cancelled"]:
                    fields.append("completed_at = ?")
                    values.append(datetime.now(UTC).isoformat())

                values.extend([task_id, page_number])

                await db.execute(
                    f"""
                    UPDATE page_results SET {", ".join(fields)}
                    WHERE task_id = ? AND page_number = ?
                """,
                    values,
                )
                await db.commit()
                return True
        except Exception as e:
            logger.error(f"更新页面结果失败 {task_id}-{page_number}: {e}")
            return False

    async def cancel_unfinished_pages(self, task_id: str, error_message: str | None = None) -> bool:
        """把任务里尚未落终态的页面一次性置为 cancelled。

        处理中的任务被取消时不会走 ``cancel_task`` 的逐页分支，页结果会一直
        停在 processing/pending，后台详情的页统计（处理中/等待中）对已结束
        任务持续失真。这里用单条 UPDATE 收尾，已完成/失败/已取消的行不动。
        """
        try:
            now = datetime.now(UTC).isoformat()
            async with self.db_manager.get_connection() as db:
                await db.execute(
                    """
                    UPDATE page_results
                    SET status = 'cancelled',
                        error_message = ?,
                        updated_at = ?,
                        completed_at = ?
                    WHERE task_id = ? AND status NOT IN ('completed', 'failed', 'cancelled')
                    """,
                    (error_message, now, now, task_id),
                )
                await db.commit()
                return True
        except Exception as e:
            logger.error(f"取消任务未完成页面失败 {task_id}: {e}")
            return False

    async def get_task_page_results(self, task_id: str) -> list[dict[str, Any]]:
        """获取任务的所有页面结果"""
        try:
            async with self.db_manager.get_connection() as db:
                db.row_factory = aiosqlite.Row
                async with db.execute(
                    """
                    SELECT * FROM page_results
                    WHERE task_id = ?
                    ORDER BY page_number ASC
                """,
                    (task_id,),
                ) as cursor:
                    rows = await cursor.fetchall()
                    return [dict(row) for row in rows]
        except Exception as e:
            logger.error(f"获取页面结果失败 {task_id}: {e}")
            return []

    async def get_page_result(self, task_id: str, page_number: int) -> dict[str, Any] | None:
        """获取特定页面的处理结果"""
        try:
            async with self.db_manager.get_connection() as db:
                db.row_factory = aiosqlite.Row
                async with db.execute(
                    """
                    SELECT * FROM page_results
                    WHERE task_id = ? AND page_number = ?
                """,
                    (task_id, page_number),
                ) as cursor:
                    row = await cursor.fetchone()
                    return dict(row) if row else None
        except Exception as e:
            logger.error(f"获取页面结果失败 {task_id}-{page_number}: {e}")
            return None


class TaskProgressModel:
    """任务进度模型，提供进度跟踪相关的数据库操作"""

    def __init__(self, db_manager: DatabaseManager):
        self.db_manager = db_manager

    async def record_progress(
        self,
        task_id: str,
        progress: float,
        processed_pages: int,
        failed_pages: int,
        processing_rate: float | None = None,
        estimated_time_remaining: int | None = None,
        current_batch_id: str | None = None,
        message: str | None = None,
    ) -> bool:
        """记录任务进度"""
        try:
            async with self.db_manager.get_connection() as db:
                await db.execute(
                    """
                    INSERT INTO task_progress (
                        task_id, timestamp, progress, processed_pages, failed_pages,
                        processing_rate, estimated_time_remaining, current_batch_id, message
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                    (
                        task_id,
                        datetime.now(UTC).isoformat(),
                        progress,
                        processed_pages,
                        failed_pages,
                        processing_rate,
                        estimated_time_remaining,
                        current_batch_id,
                        message,
                    ),
                )
                await db.commit()
                return True
        except Exception as e:
            logger.error(f"记录任务进度失败 {task_id}: {e}")
            return False

    async def get_task_progress_history(self, task_id: str, limit: int = 100) -> list[dict[str, Any]]:
        """获取任务进度历史"""
        try:
            async with self.db_manager.get_connection() as db:
                db.row_factory = aiosqlite.Row
                async with db.execute(
                    """
                    SELECT * FROM task_progress
                    WHERE task_id = ?
                    ORDER BY timestamp DESC LIMIT ?
                """,
                    (task_id, limit),
                ) as cursor:
                    rows = await cursor.fetchall()
                    return [dict(row) for row in rows]
        except Exception as e:
            logger.error(f"获取任务进度历史失败 {task_id}: {e}")
            return []

    async def get_latest_progress(self, task_id: str) -> dict[str, Any] | None:
        """获取任务最新进度"""
        try:
            async with self.db_manager.get_connection() as db:
                db.row_factory = aiosqlite.Row
                async with db.execute(
                    """
                    SELECT * FROM task_progress
                    WHERE task_id = ?
                    ORDER BY timestamp DESC LIMIT 1
                """,
                    (task_id,),
                ) as cursor:
                    row = await cursor.fetchone()
                    return dict(row) if row else None
        except Exception as e:
            logger.error(f"获取任务最新进度失败 {task_id}: {e}")
            return None


class PageBatchModel:
    """页面批次模型，提供批次处理相关的数据库操作"""

    def __init__(self, db_manager: DatabaseManager):
        self.db_manager = db_manager

    async def create_batch(
        self, batch_id: str, task_id: str, batch_number: int, page_start: int, page_end: int, pages_count: int
    ) -> bool:
        """创建页面批次。

        批次 ID 由 task_id + 序号确定，任务重试时会用同一组 ID 再次写入；
        这里必须幂等（与 create_page_result 的 INSERT OR IGNORE 保持一致），
        否则重试必然因主键冲突导致「创建页面批次失败」。
        """
        try:
            async with self.db_manager.get_connection() as db:
                await db.execute(
                    """
                    INSERT OR IGNORE INTO page_batches (
                        id, task_id, batch_number, page_start, page_end,
                        pages_count, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                    (batch_id, task_id, batch_number, page_start, page_end, pages_count, datetime.now(UTC).isoformat()),
                )
                await db.commit()
                return True
        except Exception as e:
            logger.error(f"创建批次失败 {batch_id}: {e}")
            return False

    async def cancel_unfinished_batches(self, task_id: str) -> bool:
        """把任务里尚未落终态的批次一次性置为 cancelled。

        取消发生在批次 ``asyncio.gather`` 期间时，``CancelledError`` 是
        ``BaseException``，不会进入 ``_process_batch`` 的 ``except Exception``，
        批次行会永久停在 processing；重启恢复把任务标为 FAILED 时同样如此。
        这里与 ``cancel_unfinished_pages`` 对称收尾，已完成/部分失败/失败/已取消的
        批次不动（partial 同样是终态，带着已处理页与失败页统计）。
        """
        try:
            now = datetime.now(UTC).isoformat()
            async with self.db_manager.get_connection() as db:
                await db.execute(
                    """
                    UPDATE page_batches
                    SET status = 'cancelled',
                        completed_at = ?
                    WHERE task_id = ? AND status NOT IN ('completed', 'partial', 'failed', 'cancelled')
                    """,
                    (now, task_id),
                )
                await db.commit()
                return True
        except Exception as e:
            logger.error(f"取消任务未完成批次失败 {task_id}: {e}")
            return False

    async def update_batch_status(
        self,
        batch_id: str,
        status: str,
        processed_pages: int | None = None,
        failed_pages: int | None = None,
        processing_time: float | None = None,
    ) -> bool:
        """更新批次状态"""
        try:
            async with self.db_manager.get_connection() as db:
                fields = ["status = ?"]
                values = [status]

                if processed_pages is not None:
                    fields.append("processed_pages = ?")
                    values.append(processed_pages)

                if failed_pages is not None:
                    fields.append("failed_pages = ?")
                    values.append(failed_pages)

                if processing_time is not None:
                    fields.append("processing_time = ?")
                    values.append(processing_time)

                # 根据状态设置时间戳（partial 也是终态，与 cancel_unfinished_batches
                # 的白名单保持一致，否则该批次永远没有完成时间）
                if status == "processing":
                    fields.append("started_at = COALESCE(started_at, ?)")
                    values.append(datetime.now(UTC).isoformat())
                    fields.append("completed_at = NULL")
                elif status in ["completed", "failed", "partial"]:
                    fields.append("completed_at = ?")
                    values.append(datetime.now(UTC).isoformat())

                values.append(batch_id)

                await db.execute(
                    f"""
                    UPDATE page_batches SET {", ".join(fields)} WHERE id = ?
                """,
                    values,
                )
                await db.commit()
                return True
        except Exception as e:
            logger.error(f"更新批次状态失败 {batch_id}: {e}")
            return False

    async def get_task_batches(self, task_id: str) -> list[dict[str, Any]]:
        """获取任务的所有批次"""
        try:
            async with self.db_manager.get_connection() as db:
                db.row_factory = aiosqlite.Row
                async with db.execute(
                    """
                    SELECT * FROM page_batches
                    WHERE task_id = ?
                    ORDER BY batch_number ASC
                """,
                    (task_id,),
                ) as cursor:
                    rows = await cursor.fetchall()
                    return [dict(row) for row in rows]
        except Exception as e:
            logger.error(f"获取任务批次失败 {task_id}: {e}")
            return []

    async def get_batch(self, batch_id: str) -> dict[str, Any] | None:
        """获取特定批次信息"""
        try:
            async with self.db_manager.get_connection() as db:
                db.row_factory = aiosqlite.Row
                async with db.execute(
                    """
                    SELECT * FROM page_batches WHERE id = ?
                """,
                    (batch_id,),
                ) as cursor:
                    row = await cursor.fetchone()
                    return dict(row) if row else None
        except Exception as e:
            logger.error(f"获取批次信息失败 {batch_id}: {e}")
            return None


class IPTrackingModel:
    """IP跟踪模型，提供OCR IP滥用检测相关的数据库操作"""

    def __init__(self, db_manager: DatabaseManager):
        self.db_manager = db_manager

    async def record_ocr_activity(self, user_id: str, client_ip: str) -> bool:
        """记录用户OCR活动的IP地址

        空值 / ``unknown`` 不是可归属的客户端地址（例如取不到 ``request.client``
        或代理头缺失），写入后会把大量无关账户聚到同一个「IP」上，造成 IP 滥用
        误判，因此直接跳过、不参与统计。
        """
        client_ip = str(client_ip or "").strip()
        if not client_ip or client_ip.lower() == "unknown":
            logger.debug("客户端 IP 缺失，跳过 OCR 活动记录: 用户 %s", user_id)
            return False
        try:
            async with self.db_manager.get_connection() as db:
                await db.execute(
                    """
                    INSERT INTO ocr_ip_tracking (user_id, client_ip, created_at)
                    VALUES (?, ?, ?)
                """,
                    (user_id, client_ip, datetime.now(UTC).isoformat()),
                )
                await db.commit()
                logger.debug(f"记录OCR活动: 用户 {user_id}, IP {client_ip}")
                return True
        except Exception as e:
            logger.error(f"记录OCR活动失败 {user_id}, {client_ip}: {e}")
            return False

    async def get_settings(self) -> dict[str, Any]:
        """获取IP滥用检测配置"""
        try:
            async with self.db_manager.get_connection() as db:
                db.row_factory = aiosqlite.Row
                async with db.execute("""
                    SELECT key, value FROM system_settings
                    WHERE key IN ('ip_abuse_detection_enabled', 'ip_abuse_accounts_threshold', 'ip_abuse_days_window')
                """) as cursor:
                    rows = await cursor.fetchall()
                    settings = {}
                    for row in rows:
                        key = row[0]
                        value = row[1]
                        # 逐项解析：单个配置项被写坏（如 threshold='abc'）时只跳过该项，
                        # 不能因为一个 ValueError 让 enabled/threshold/days 全部回落到默认值，
                        # 那会静默重置管理员保存的检测策略。
                        try:
                            if key == "ip_abuse_detection_enabled":
                                settings["enabled"] = str(value).strip().lower() == "true"
                            elif key == "ip_abuse_accounts_threshold":
                                settings["threshold"] = int(value)
                            elif key == "ip_abuse_days_window":
                                settings["days"] = int(value)
                        except (TypeError, ValueError):
                            logger.warning("IP滥用检测配置项取值非法，已忽略: %s=%r", key, value)
                    return settings
        except Exception as e:
            logger.error(f"获取IP滥用检测配置失败: {e}")
            # 与默认配置保持一致：读不到配置时按「未启用」处理。若回落到
            # enabled=True + 默认阈值，一次瞬时读失败就可能批量封停共享出口 IP
            # 下的账号。
            return {"enabled": False, "threshold": 3, "days": 7}

    async def update_settings(
        self, enabled: bool | None = None, threshold: int | None = None, days: int | None = None
    ) -> bool:
        """更新IP滥用检测配置"""
        try:
            async with self.db_manager.get_connection() as db:
                now = datetime.now(UTC).isoformat()

                if enabled is not None:
                    await db.execute(
                        """
                        UPDATE system_settings
                        SET value = ?, updated_at = ?
                        WHERE key = 'ip_abuse_detection_enabled'
                    """,
                        ("true" if enabled else "false", now),
                    )

                if threshold is not None:
                    await db.execute(
                        """
                        UPDATE system_settings
                        SET value = ?, updated_at = ?
                        WHERE key = 'ip_abuse_accounts_threshold'
                    """,
                        (str(threshold), now),
                    )

                if days is not None:
                    await db.execute(
                        """
                        UPDATE system_settings
                        SET value = ?, updated_at = ?
                        WHERE key = 'ip_abuse_days_window'
                    """,
                        (str(days), now),
                    )

                await db.commit()
                logger.info(f"更新IP滥用检测配置: enabled={enabled}, threshold={threshold}, days={days}")
                return True
        except Exception as e:
            logger.error(f"更新IP滥用检测配置失败: {e}")
            return False

    async def check_and_suspend_abuse(self, user_model) -> dict[str, Any]:
        """检测IP滥用并自动封停账户"""
        try:
            settings = await self.get_settings()

            # 如果检测未启用，直接返回；缺键/读失败同样按未启用处理（与默认关闭一致）
            if not settings.get("enabled", False):
                logger.debug("IP滥用检测已禁用，跳过检查")
                return {"status": "disabled", "suspended_count": 0}

            threshold = settings.get("threshold", 3)
            days = settings.get("days", 7)

            # 计算时间窗口
            from datetime import timedelta

            time_window = (datetime.now(UTC) - timedelta(days=days)).isoformat()

            async with self.db_manager.get_connection() as db:
                db.row_factory = aiosqlite.Row

                # 查询在时间窗口内，同一IP使用的不同用户数量（仅统计未被禁用的用户）
                async with db.execute(
                    """
                    SELECT t.client_ip,
                           COUNT(DISTINCT t.user_id) as user_count,
                           GROUP_CONCAT(DISTINCT t.user_id) as user_ids
                    FROM ocr_ip_tracking t
                    INNER JOIN users u ON t.user_id = u.id
                    WHERE t.created_at >= ?
                      AND u.is_disabled = 0
                    GROUP BY t.client_ip
                    HAVING user_count >= ?
                """,
                    (time_window, threshold),
                ) as cursor:
                    abuse_ips = await cursor.fetchall()

                suspended_users = []

                for row in abuse_ips:
                    client_ip = row[0]
                    user_count = row[1]
                    user_ids_str = row[2]
                    user_ids = user_ids_str.split(",") if user_ids_str else []

                    logger.warning(f"检测到IP滥用: IP {client_ip} 在 {days} 天内被 {user_count} 个账户使用")

                    # 先检查该IP是否有管理员账户（直接查询，避免调用user_model）
                    has_admin = False
                    for user_id in user_ids:
                        try:
                            async with db.execute("SELECT is_admin FROM users WHERE id = ?", (user_id,)) as cursor:
                                user_row = await cursor.fetchone()
                                if user_row and user_row[0]:
                                    has_admin = True
                                    logger.info(f"IP {client_ip} 包含管理员账户 {user_id}，跳过该IP的所有检测")
                                    break
                        except Exception as e:
                            logger.error(f"检查用户是否为管理员失败 {user_id}: {e}")

                    # 如果该IP有管理员，跳过该IP的所有账户
                    if has_admin:
                        continue

                    # 封停所有相关账户（直接操作数据库，避免调用user_model）
                    for user_id in user_ids:
                        try:
                            # 检查用户是否存在且未被禁用
                            async with db.execute(
                                "SELECT username, is_disabled FROM users WHERE id = ?", (user_id,)
                            ) as cursor:
                                user_row = await cursor.fetchone()

                                if not user_row:
                                    continue

                                username = user_row[0]
                                is_disabled = user_row[1]

                                # 跳过已禁用的账户
                                if is_disabled:
                                    continue

                            # 封停账户
                            await db.execute("UPDATE users SET is_disabled = 1 WHERE id = ?", (user_id,))

                            suspended_users.append(
                                {
                                    "user_id": user_id,
                                    "username": username,
                                    "ip": client_ip,
                                    "reason": f"IP滥用检测: 同IP {user_count} 个账户",
                                }
                            )
                            logger.info(f"自动封停用户 {username} ({user_id}) (IP: {client_ip})")

                        except Exception as e:
                            logger.error(f"封停用户失败 {user_id}: {e}")

                # 提交所有更改
                await db.commit()

                return {
                    "status": "success",
                    "suspended_count": len(suspended_users),
                    "suspended_users": suspended_users,
                    "abuse_ips_count": len(abuse_ips),
                }

        except Exception as e:
            logger.error(f"IP滥用检测失败: {e}")
            return {"status": "error", "message": str(e), "suspended_count": 0}

    async def get_suspicious_ips(self, days: int = 7, threshold: int = 3) -> list[dict[str, Any]]:
        """获取可疑IP列表"""
        try:
            from datetime import timedelta

            time_window = (datetime.now(UTC) - timedelta(days=days)).isoformat()

            async with self.db_manager.get_connection() as db:
                db.row_factory = aiosqlite.Row
                async with db.execute(
                    """
                    SELECT
                        client_ip,
                        COUNT(DISTINCT user_id) as user_count,
                        COUNT(*) as activity_count,
                        MIN(created_at) as first_seen,
                        MAX(created_at) as last_seen
                    FROM ocr_ip_tracking
                    WHERE created_at >= ?
                    GROUP BY client_ip
                    HAVING user_count >= ?
                    ORDER BY user_count DESC, activity_count DESC
                """,
                    (time_window, threshold),
                ) as cursor:
                    rows = await cursor.fetchall()
                    return [dict(row) for row in rows]
        except Exception as e:
            logger.error(f"获取可疑IP列表失败: {e}")
            return []

    async def reset_to_env_defaults(self) -> bool:
        """使用环境变量作为默认值初始化配置。

        只在数据库缺少对应配置项时写入，避免每次启动覆盖管理员在界面中
        保存的持久化设置。
        """
        try:
            import os

            ip_abuse_enabled = os.getenv("IP_ABUSE_DETECTION_ENABLED", "false")
            ip_abuse_threshold = os.getenv("IP_ABUSE_ACCOUNTS_THRESHOLD", "3")
            ip_abuse_days = os.getenv("IP_ABUSE_DAYS_WINDOW", "7")

            async with self.db_manager.get_connection() as db:
                now = datetime.now(UTC).isoformat()
                defaults = (
                    ("ip_abuse_detection_enabled", ip_abuse_enabled, "IP滥用检测开关"),
                    ("ip_abuse_accounts_threshold", ip_abuse_threshold, "IP滥用账户阈值"),
                    ("ip_abuse_days_window", ip_abuse_days, "IP滥用检测时间窗口(天)"),
                )

                for key, value, description in defaults:
                    await db.execute(
                        """
                        INSERT OR IGNORE INTO system_settings (key, value, description, updated_at)
                        VALUES (?, ?, ?, ?)
                    """,
                        (key, value, description, now),
                    )

                await db.commit()
                logger.info(
                    "IP滥用检测配置已就绪（仅补齐缺失项）: enabled=%s, threshold=%s, days=%s",
                    ip_abuse_enabled,
                    ip_abuse_threshold,
                    ip_abuse_days,
                )
                return True
        except Exception as e:
            logger.error(f"初始化IP滥用检测配置失败: {e}")
            return False


class UserAgreementModel:
    """用户协议模型,提供用户协议相关的数据库操作"""

    def __init__(self, db_manager):
        self.db_manager = db_manager

    async def get_active_agreement(self) -> dict[str, Any] | None:
        """获取当前激活的用户协议"""
        try:
            async with self.db_manager.get_connection() as db:
                db.row_factory = aiosqlite.Row
                async with db.execute("""
                    SELECT * FROM user_agreements
                    WHERE is_active = 1
                    ORDER BY version DESC
                    LIMIT 1
                """) as cursor:
                    row = await cursor.fetchone()
                    if row:
                        agreement = dict(row)
                        agreement["is_active"] = bool(agreement["is_active"])
                        return agreement
                    return None
        except Exception as e:
            logger.error(f"获取当前用户协议失败: {e}")
            return None

    async def get_agreement_by_id(self, agreement_id: int) -> dict[str, Any] | None:
        """根据ID获取用户协议"""
        try:
            async with self.db_manager.get_connection() as db:
                db.row_factory = aiosqlite.Row
                async with db.execute(
                    """
                    SELECT * FROM user_agreements WHERE id = ?
                """,
                    (agreement_id,),
                ) as cursor:
                    row = await cursor.fetchone()
                    if row:
                        agreement = dict(row)
                        agreement["is_active"] = bool(agreement["is_active"])
                        return agreement
                    return None
        except Exception as e:
            logger.error(f"获取用户协议失败 {agreement_id}: {e}")
            return None

    async def create_agreement(self, content: str) -> int | None:
        """创建新的用户协议并将其设为激活状态"""
        try:
            async with self.db_manager.get_connection() as db:
                # 1. 获取当前最大版本号
                async with db.execute("""
                    SELECT MAX(version) FROM user_agreements
                """) as cursor:
                    row = await cursor.fetchone()
                    max_version = row[0] or 0
                    new_version = max_version + 1

                # 2. 停用所有旧协议
                await db.execute("""
                    UPDATE user_agreements SET is_active = 0
                """)

                # 3. 插入新协议
                now = datetime.now(UTC).isoformat()
                cursor = await db.execute(
                    """
                    INSERT INTO user_agreements (content, version, is_active, created_at, updated_at)
                    VALUES (?, ?, 1, ?, ?)
                """,
                    (content, new_version, now, now),
                )

                await db.commit()
                logger.info(f"创建新用户协议成功,版本: {new_version}, ID: {cursor.lastrowid}")
                return cursor.lastrowid
        except Exception as e:
            logger.error(f"创建用户协议失败: {e}")
            return None

    async def update_agreement(self, content: str) -> bool:
        """更新当前激活的用户协议内容"""
        try:
            # 第一步: 先获取当前激活的协议(独立连接)
            active_agreement = await self.get_active_agreement()
            if not active_agreement:
                # 如果没有激活协议,创建新的
                return await self.create_agreement(content) is not None

            # 第二步: 使用独立连接更新协议(避免死锁)
            async with self.db_manager.get_connection() as db:
                now = datetime.now(UTC).isoformat()
                await db.execute(
                    """
                    UPDATE user_agreements
                    SET content = ?, updated_at = ?
                    WHERE id = ?
                """,
                    (content, now, active_agreement["id"]),
                )

                await db.commit()
                logger.info(f"更新用户协议成功,ID: {active_agreement['id']}")
                return True
        except Exception as e:
            logger.error(f"更新用户协议失败: {e}")
            import traceback

            logger.error(f"错误堆栈: {traceback.format_exc()}")
            return False

    async def record_acceptance(self, user_id: str, agreement_id: int) -> bool:
        """记录用户接受协议"""
        try:
            async with self.db_manager.get_connection() as db:
                # 检查是否已经接受过该版本
                async with db.execute(
                    """
                    SELECT COUNT(*) FROM user_agreement_acceptance
                    WHERE user_id = ? AND agreement_id = ?
                """,
                    (user_id, agreement_id),
                ) as cursor:
                    row = await cursor.fetchone()
                    if row and row[0] > 0:
                        # 已经接受过,不重复记录
                        return True

                # 插入接受记录
                now = datetime.now(UTC).isoformat()
                await db.execute(
                    """
                    INSERT INTO user_agreement_acceptance (user_id, agreement_id, accepted_at)
                    VALUES (?, ?, ?)
                """,
                    (user_id, agreement_id, now),
                )

                await db.commit()
                logger.info(f"用户 {user_id} 接受协议 {agreement_id}")
                return True
        except Exception as e:
            logger.error(f"记录用户接受协议失败 {user_id}, {agreement_id}: {e}")
            return False

    async def has_user_accepted_current(self, user_id: str) -> bool:
        """检查用户是否已接受当前激活的协议"""
        try:
            active_agreement = await self.get_active_agreement()
            if not active_agreement:
                return True  # 如果没有激活协议,默认通过

            async with (
                self.db_manager.get_connection() as db,
                db.execute(
                    """
                    SELECT COUNT(*) FROM user_agreement_acceptance
                    WHERE user_id = ? AND agreement_id = ?
                    """,
                    (user_id, active_agreement["id"]),
                ) as cursor,
            ):
                row = await cursor.fetchone()
                return bool(row and row[0] > 0)
        except Exception as e:
            logger.error(f"检查用户接受状态失败 {user_id}: {e}")
            return False

    async def get_all_agreements(self) -> list[dict[str, Any]]:
        """获取所有协议版本(用于管理)"""
        try:
            async with self.db_manager.get_connection() as db:
                db.row_factory = aiosqlite.Row
                async with db.execute("""
                    SELECT * FROM user_agreements
                    ORDER BY version DESC
                """) as cursor:
                    rows = await cursor.fetchall()
                    agreements = []
                    for row in rows:
                        agreement = dict(row)
                        agreement["is_active"] = bool(agreement["is_active"])
                        agreements.append(agreement)
                    return agreements
        except Exception as e:
            logger.error(f"获取所有协议失败: {e}")
            return []


# 全局数据库管理器实例
db_manager = DatabaseManager()
task_model = TaskModel(db_manager)
page_result_model = PageResultModel(db_manager)
task_progress_model = TaskProgressModel(db_manager)
page_batch_model = PageBatchModel(db_manager)
ip_tracking_model = IPTrackingModel(db_manager)
user_agreement_model = UserAgreementModel(db_manager)


async def init_database():
    """初始化数据库"""
    await db_manager.initialize()
    logger.info("数据库初始化完成")


async def cleanup_database():
    """清理数据库连接"""
    # 这里可以添加清理逻辑，比如关闭连接池
    logger.info("数据库清理完成")
