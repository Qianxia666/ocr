import asyncio
import contextlib
import json
import logging
import os
import uuid
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any

from fastapi import WebSocket, WebSocketDisconnect

from core.public_errors import sanitize_task_info

logger = logging.getLogger(__name__)

class WebSocketConnection:
    """WebSocket连接包装类"""

    def __init__(
        self,
        websocket: WebSocket,
        client_id: str,
        user_id: str | None = None,
        is_admin: bool = False,
    ):
        self.websocket = websocket
        self.client_id = client_id
        self.user_id = user_id
        self.is_admin = is_admin
        self.connected_at = datetime.now(UTC)
        self.last_heartbeat = datetime.now(UTC)
        self.subscribed_tasks: set[str] = set()
        self.is_active = True

    async def send_message(self, message: dict[str, Any]) -> bool:
        """发送消息给客户端"""
        try:
            if self.is_active:
                await self.websocket.send_text(json.dumps(message))
                return True
            return False
        except (ConnectionResetError, ConnectionError, RuntimeError,
                WebSocketDisconnect) as e:
            logger.debug(f"客户端连接已断开 {self.client_id}: {e}")
            self.is_active = False
            return False
        except Exception as e:
            logger.error(f"发送消息失败 {self.client_id}: {e}")
            self.is_active = False
            return False

    async def close(self, code: int = 1000, reason: str = "Normal closure"):
        """关闭WebSocket连接"""
        try:
            if (
                self.is_active
                # 检查连接是否仍然有效
                and hasattr(self.websocket, 'client_state')
                and self.websocket.client_state.name in ['CONNECTED', 'CONNECTING']
            ):
                await self.websocket.close(code=code, reason=reason)
        except (ConnectionResetError, ConnectionError, RuntimeError) as e:
            # Windows: ConnectionResetError (WinError 10054)
            # Linux: BrokenPipeError
            # asyncio: RuntimeError (连接已关闭)
            logger.debug(f"连接已断开,忽略关闭错误 {self.client_id}: {e}")
        except Exception as e:
            logger.error(f"关闭连接失败 {self.client_id}: {e}")
        finally:
            self.is_active = False

    def update_heartbeat(self):
        """更新心跳时间"""
        self.last_heartbeat = datetime.now(UTC)

    def subscribe_task(self, task_id: str):
        """订阅任务更新"""
        self.subscribed_tasks.add(task_id)

    def unsubscribe_task(self, task_id: str):
        """取消订阅任务更新"""
        self.subscribed_tasks.discard(task_id)

class WebSocketManager:
    """WebSocket连接管理器"""

    def __init__(self, heartbeat_interval: int = 30, connection_timeout: int = 300):
        """
        初始化WebSocket管理器
        :param heartbeat_interval: 心跳间隔（秒）
        :param connection_timeout: 连接超时时间（秒）
        """
        self.connections: dict[str, WebSocketConnection] = {}
        self.task_subscribers: dict[str, set[str]] = {}  # task_id -> client_ids
        self.message_handlers: dict[str, Callable] = {}
        self.heartbeat_interval = heartbeat_interval
        self.connection_timeout = connection_timeout
        # 连接数上限，防止匿名/恶意客户端无限建连导致内存与文件句柄耗尽
        try:
            self.max_connections = max(1, int(os.getenv("WS_MAX_CONNECTIONS", "500")))
        except ValueError:
            self.max_connections = 500
        self._lock = asyncio.Lock()
        self._heartbeat_task: asyncio.Task | None = None
        self._running = False

        # 注册默认消息处理器
        self._register_default_handlers()

        logger.info("WebSocket管理器初始化完成")

    def is_at_capacity(self) -> bool:
        """当前连接数是否已达上限"""
        return len(self.connections) >= self.max_connections

    def _detach_connection_locked(self, client_id: str) -> WebSocketConnection | None:
        """Remove a connection and its task subscriptions while holding lock."""
        connection = self.connections.pop(client_id, None)
        if not connection:
            return None

        for task_id in list(connection.subscribed_tasks):
            subscribers = self.task_subscribers.get(task_id)
            if not subscribers:
                continue
            subscribers.discard(client_id)
            if not subscribers:
                del self.task_subscribers[task_id]

        return connection

    def _register_default_handlers(self):
        """注册默认消息处理器"""
        self.message_handlers.update({
            'ping': self._handle_ping,
            'subscribe_task': self._handle_subscribe_task,
            'unsubscribe_task': self._handle_unsubscribe_task,
            'get_task_status': self._handle_get_task_status
        })

    async def start(self):
        """启动WebSocket管理器"""
        if self._running:
            return

        self._running = True
        # 启动心跳检测任务
        self._heartbeat_task = asyncio.create_task(self._heartbeat_loop())
        logger.info("WebSocket管理器已启动")

    async def stop(self):
        """停止WebSocket管理器"""
        if not self._running:
            return

        self._running = False

        # 停止心跳检测
        if self._heartbeat_task:
            self._heartbeat_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._heartbeat_task

        # 关闭所有连接
        await self.disconnect_all()
        logger.info("WebSocket管理器已停止")

    async def connect(
        self,
        websocket: WebSocket,
        client_id: str | None = None,
        user_id: str | None = None,
        is_admin: bool = False,
    ) -> str:
        """
        建立WebSocket连接
        :param websocket: WebSocket实例
        :param client_id: 客户端ID，如果不提供则自动生成
        :param user_id: 已认证用户ID，未认证连接不允许入表
        :return: 客户端ID
        :raises RuntimeError: 连接数已达上限
        :raises PermissionError: 未提供已认证的 user_id（S-09 兜底）
        """
        if len(self.connections) >= self.max_connections:
            raise RuntimeError(
                f"websocket capacity exceeded (max {self.max_connections})"
            )
        # S-09: 路由层已拒绝匿名握手，这里再兜一层，防止其它调用方绕过路由
        # 直接把匿名连接塞进连接表（入表后即可收到 broadcast）。
        if not user_id:
            raise PermissionError("websocket connection requires an authenticated user")
        client_id = client_id or str(uuid.uuid4())
        async with self._lock:
            if client_id in self.connections:
                client_id = f"{client_id}_{uuid.uuid4().hex[:8]}"
            connection = WebSocketConnection(
                websocket,
                client_id,
                user_id=user_id,
                is_admin=is_admin,
            )
            self.connections[client_id] = connection

        logger.info(f"WebSocket连接已建立: {client_id}")

        # 发送连接成功消息
        await self.send_to_client(client_id, {
            'type': 'connection_established',
            'client_id': client_id,
            'timestamp': datetime.now(UTC).isoformat()
        })

        return client_id

    async def disconnect(self, client_id: str):
        """断开指定客户端连接"""
        await self._disconnect_client(client_id)

    async def _disconnect_client(self, client_id: str):
        """内部断开客户端连接方法"""
        async with self._lock:
            connection = self._detach_connection_locked(client_id)

        if connection:
            await connection.close()
            logger.info(f"WebSocket连接已断开: {client_id}")

    async def disconnect_all(self):
        """断开所有客户端连接"""
        async with self._lock:
            connections = list(self.connections.items())
            self.connections.clear()
            self.task_subscribers.clear()

        for client_id, connection in connections:
            await connection.close()
            logger.info(f"WebSocket连接已断开: {client_id}")

    async def send_to_client(self, client_id: str, message: dict[str, Any]) -> bool:
        """发送消息给指定客户端"""
        async with self._lock:
            connection = self.connections.get(client_id)

        if not connection:
            return False

        success = await connection.send_message(message)
        if success:
            return True

        should_close = False
        async with self._lock:
            current_connection = self.connections.get(client_id)
            if current_connection is connection:
                self._detach_connection_locked(client_id)
                should_close = True

        if should_close:
            await connection.close()
            logger.info(f"WebSocket连接已断开: {client_id}")

        return False

    async def broadcast(
        self,
        message: dict[str, Any],
        exclude_clients: set[str] | None = None,
        *,
        require_authenticated: bool = False,
        require_admin: bool = False,
    ) -> int:
        """
        广播消息给所有连接的客户端
        :param message: 要发送的消息
        :param exclude_clients: 排除的客户端ID集合
        :param require_authenticated: 仅发送给已认证连接（user_id 非空）
        :param require_admin: 仅发送给管理员连接（is_admin=True）
        :return: 成功发送的客户端数量

        S-10: 含管理员数据（监控指标、系统告警、检查点、恢复任务等）的消息，
        调用时必须显式传 require_admin=True，由服务端过滤而不是靠前端隐藏。
        """
        exclude_clients = exclude_clients or set()
        sent_count = 0

        async with self._lock:
            client_ids = [
                client_id
                for client_id, connection in self.connections.items()
                if (not require_authenticated or connection.user_id)
                and (not require_admin or connection.is_admin)
            ]

        for client_id in client_ids:
            if client_id not in exclude_clients and await self.send_to_client(
                client_id, message
            ):
                sent_count += 1

        return sent_count

    async def _load_task(self, task_id: str) -> dict[str, Any] | None:
        """读取任务记录，用于发送前的归属校验（一次广播只读一次，避免 N+1）。"""
        try:
            from models.database import task_model

            return await task_model.get_task(task_id)
        except Exception as exc:
            logger.error("任务订阅权限检查失败 %s: %s", task_id, exc)
            return None

    async def _can_access_task(self, client_id: str, task_id: str) -> bool:
        """Allow task messages only for the owner or an administrator."""
        async with self._lock:
            connection = self.connections.get(client_id)
            if not connection or not connection.user_id:
                return False
            user_id = connection.user_id
            is_admin = connection.is_admin

        task = await self._load_task(task_id)
        return bool(task and (is_admin or task.get("user_id") == user_id))

    async def _send_task_access_denied(self, client_id: str, task_id: str) -> None:
        await self.send_to_client(client_id, {
            'type': 'error',
            'task_id': task_id,
            'message': '无权访问任务',
            'timestamp': datetime.now(UTC).isoformat()
        })

    async def send_to_task_subscribers(
        self,
        task_id: str,
        message: dict[str, Any],
        *,
        require_admin: bool = False,
    ) -> int:
        """
        发送消息给订阅了特定任务的客户端
        :param task_id: 任务ID
        :param message: 要发送的消息
        :param require_admin: 消息仅管理员可见时置 True，非管理员订阅者直接跳过
        :return: 成功发送的客户端数量

        S-10: 订阅时的鉴权会随时间失效（任务归属变更、账号被禁用等），
        因此发送前对每个订阅者复核一次归属/管理员身份，不再只依赖订阅那一刻
        的检查结果。任务记录整条广播只读一次，订阅者数量不影响 DB 查询次数。

        两条通道严格分离，互不放行：
        - require_admin=False：任务流属于用户私有数据，只投递给任务属主；
          管理员不会因为 is_admin=True 就自动收到他人任务流。
        - require_admin=True：只投递给 is_admin=True 的连接，属主同样收不到。
        管理员专属数据必须走显式管理员通道，避免"管理员身份顺手放大"造成越权面。
        """
        async with self._lock:
            subscriber_ids = list(self.task_subscribers.get(task_id, ()))

        if not subscriber_ids:
            return 0

        task = None if require_admin else await self._load_task(task_id)
        if not require_admin and task is None:
            logger.warning("任务 %s 不存在或读取失败，跳过订阅广播", task_id)
            return 0
        task_owner = task.get("user_id") if task else None

        sent_count = 0
        for client_id in subscriber_ids:
            async with self._lock:
                connection = self.connections.get(client_id)
                user_id = connection.user_id if connection else None
                is_admin = bool(connection and connection.is_admin)

            if not (connection and user_id):
                logger.warning("跳过未认证订阅者 %s（任务 %s）", client_id, task_id)
                continue

            allowed = is_admin if require_admin else (task_owner == user_id)
            if not allowed:
                # 管理员被普通任务流跳过属于预期行为，不刷 warn 日志
                if not is_admin:
                    logger.warning(
                        "跳过无权订阅者 %s（任务 %s，require_admin=%s）",
                        client_id,
                        task_id,
                        require_admin,
                    )
                continue

            if await self.send_to_client(client_id, message):
                sent_count += 1

        return sent_count

    async def handle_client_message(self, client_id: str, message: str):
        """处理客户端消息"""
        try:
            data = json.loads(message)
            message_type = data.get('type')

            if message_type in self.message_handlers:
                handler = self.message_handlers[message_type]
                await handler(client_id, data)
            else:
                logger.warning(f"未知消息类型: {str(message_type)[:100]} from {client_id}")
                await self.send_to_client(client_id, {
                    'type': 'error',
                    'message': f'未知消息类型: {message_type}',
                    'timestamp': datetime.now(UTC).isoformat()
                })

        except json.JSONDecodeError:
            # 只落前 200 字符 + 总长度：原样落整条 payload 会让认证客户端
            # 按需刷出与消息同尺寸的 ERROR 日志行（日志盘放大）。
            logger.error(
                f"JSON解析失败: {message[:200]} from {client_id} (len={len(message)})"
            )
            await self.send_to_client(client_id, {
                'type': 'error',
                'message': 'JSON格式错误',
                'timestamp': datetime.now(UTC).isoformat()
            })
        except Exception as e:
            logger.error(f"处理客户端消息失败 {client_id}: {e}")
            await self.send_to_client(client_id, {
                'type': 'error',
                'message': '服务器内部错误',
                'timestamp': datetime.now(UTC).isoformat()
            })

    async def _handle_ping(self, client_id: str, data: dict[str, Any]):
        """处理ping消息"""
        async with self._lock:
            if client_id in self.connections:
                self.connections[client_id].update_heartbeat()

        await self.send_to_client(client_id, {
            'type': 'pong',
            'timestamp': datetime.now(UTC).isoformat()
        })

    async def _handle_subscribe_task(self, client_id: str, data: dict[str, Any]):
        """处理任务订阅消息"""
        task_id = data.get('task_id')
        if not task_id:
            await self.send_to_client(client_id, {
                'type': 'error',
                'message': '缺少task_id参数',
                'timestamp': datetime.now(UTC).isoformat()
            })
            return

        if not await self._can_access_task(client_id, task_id):
            await self._send_task_access_denied(client_id, task_id)
            return

        async with self._lock:
            if client_id in self.connections:
                connection = self.connections[client_id]
                connection.subscribe_task(task_id)

                if task_id not in self.task_subscribers:
                    self.task_subscribers[task_id] = set()
                self.task_subscribers[task_id].add(client_id)

        await self.send_to_client(client_id, {
            'type': 'task_subscribed',
            'task_id': task_id,
            'timestamp': datetime.now(UTC).isoformat()
        })

        logger.info(f"客户端 {client_id} 订阅任务 {task_id}")

    async def _handle_unsubscribe_task(self, client_id: str, data: dict[str, Any]):
        """处理取消任务订阅消息"""
        task_id = data.get('task_id')
        if not task_id:
            await self.send_to_client(client_id, {
                'type': 'error',
                'message': '缺少task_id参数',
                'timestamp': datetime.now(UTC).isoformat()
            })
            return

        async with self._lock:
            if client_id in self.connections:
                connection = self.connections[client_id]
                connection.unsubscribe_task(task_id)

                if task_id in self.task_subscribers:
                    self.task_subscribers[task_id].discard(client_id)
                    if not self.task_subscribers[task_id]:
                        del self.task_subscribers[task_id]

        await self.send_to_client(client_id, {
            'type': 'task_unsubscribed',
            'task_id': task_id,
            'timestamp': datetime.now(UTC).isoformat()
        })

        logger.info(f"客户端 {client_id} 取消订阅任务 {task_id}")

    async def _handle_get_task_status(self, client_id: str, data: dict[str, Any]):
        """处理获取任务状态请求"""
        task_id = data.get('task_id')
        if not task_id:
            await self.send_to_client(client_id, {
                'type': 'error',
                'message': '缺少task_id参数',
                'timestamp': datetime.now(UTC).isoformat()
            })
            return

        if not await self._can_access_task(client_id, task_id):
            await self._send_task_access_denied(client_id, task_id)
            return

        try:
            # 集成任务管理器获取实际任务状态
            from core.task_manager import task_manager
            if task_manager:
                task_info = await task_manager.get_task_info(task_id)
                # S-12：推送体不带内部异常文本
                safe_task_info = sanitize_task_info(
                    task_info, logger, route="ws_task_status_request", task_id=task_id
                )
                await self.send_to_client(client_id, {
                    'type': 'task_status_response',
                    'task_id': task_id,
                    'task_info': safe_task_info,
                    'timestamp': datetime.now(UTC).isoformat()
                })
            else:
                await self.send_to_client(client_id, {
                    'type': 'error',
                    'message': '任务管理器未初始化',
                    'timestamp': datetime.now(UTC).isoformat()
                })
        except Exception as e:
            logger.error("获取任务状态失败 %s: %s", task_id, e)
            await self.send_to_client(client_id, {
                'type': 'error',
                'message': '获取任务状态失败',
                'timestamp': datetime.now(UTC).isoformat()
            })

    async def _heartbeat_loop(self):
        """心跳检测循环"""
        logger.info("心跳检测循环已启动")

        while self._running:
            try:
                await asyncio.sleep(self.heartbeat_interval)
                await self._check_connections()
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"心跳检测异常: {e}")

    async def _check_connections(self):
        """检查连接状态并清理超时连接"""
        current_time = datetime.now(UTC)
        to_disconnect = []

        async with self._lock:
            for client_id, connection in self.connections.items():
                if not connection.is_active:
                    to_disconnect.append(client_id)
                    continue

                # 检查连接超时
                time_since_heartbeat = (current_time - connection.last_heartbeat).total_seconds()
                if time_since_heartbeat > self.connection_timeout:
                    logger.warning(f"客户端 {client_id} 连接超时")
                    to_disconnect.append(client_id)

        # 断开超时连接
        for client_id in to_disconnect:
            await self.disconnect(client_id)

    def register_message_handler(self, message_type: str, handler: Callable):
        """注册自定义消息处理器"""
        self.message_handlers[message_type] = handler
        logger.info(f"注册消息处理器: {message_type}")

    def get_connection_stats(self) -> dict[str, Any]:
        """获取连接统计信息"""
        current_time = datetime.now(UTC)

        active_connections = len(self.connections)
        total_subscriptions = sum(len(subscribers) for subscribers in self.task_subscribers.values())

        return {
            'active_connections': active_connections,
            'total_task_subscriptions': total_subscriptions,
            'unique_subscribed_tasks': len(self.task_subscribers),
            'heartbeat_interval': self.heartbeat_interval,
            'connection_timeout': self.connection_timeout,
            'running': self._running,
            'timestamp': current_time.isoformat()
        }

    def get_client_info(self, client_id: str) -> dict[str, Any] | None:
        """获取客户端信息"""
        if client_id in self.connections:
            connection = self.connections[client_id]
            return {
                'client_id': client_id,
                'user_id': connection.user_id,
                'is_admin': connection.is_admin,
                'connected_at': connection.connected_at.isoformat(),
                'last_heartbeat': connection.last_heartbeat.isoformat(),
                'subscribed_tasks': list(connection.subscribed_tasks),
                'is_active': connection.is_active
            }
        return None

# 全局WebSocket管理器实例
websocket_manager = WebSocketManager()

async def init_websocket_manager():
    """初始化WebSocket管理器"""
    await websocket_manager.start()
    logger.info("全局WebSocket管理器初始化完成")

async def shutdown_websocket_manager():
    """关闭WebSocket管理器"""
    await websocket_manager.stop()
    logger.info("全局WebSocket管理器已关闭")
