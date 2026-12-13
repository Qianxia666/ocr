"""
内容道德审查模块 - 严格遵循中国法律法规的AI审查系统
"""

import json
import logging
import os
from enum import Enum
from typing import Any

import aiohttp

# 日志脱敏：实现在 core/log_redaction.py，供多处复用，避免各模块各写一份
from .log_redaction import redact_for_log as _redact_for_log

# S2-05：审查请求同样带 Bearer 凭据出网（MODERATION_API_BASE_URL 可来自环境变量），
# 因此复用同一套 base_url 白名单，避免这里成为绕过 SSRF 防护的第二条出口。
from .url_security import UnsafeAPIBaseURLError, validate_api_base_url

logger = logging.getLogger(__name__)


def _normalize_multiline_prompt(prompt: str) -> str:
    """
    规范化多行提示词，确保格式正确

    Args:
        prompt: 原始提示词（可能来自环境变量或配置）

    Returns:
        规范化后的提示词
    """
    if not prompt:
        return DEFAULT_MODERATION_SYSTEM_PROMPT

    # 移除开头和结尾的空白，但保留中间的换行
    prompt = prompt.strip()

    # 确保提示词不为空
    if not prompt:
        return DEFAULT_MODERATION_SYSTEM_PROMPT

    # 如果提示词没有以标点符号结尾，添加句号
    if not prompt.endswith(('.', '。', '!', '！', '?', '？')):
        prompt += '。'

    logger.debug(f"多行提示词已规范化，长度: {len(prompt)} 字符")
    return prompt

# 默认的审查提示词（可通过环境变量覆盖）
DEFAULT_MODERATION_SYSTEM_PROMPT = """
你是一个严格遵循中国法律法规的内容审查专家，请审查以下OCR识别的文本内容，判断是否违规内容。

1.你认为违规的内容
2.成段或整篇出现政治内容

**返回格式（JSON）：**
{
    "is_safe": false,
    "violation_types": ["政治内容", "违法内容"],
    "risk_level": "high",
    "reason": "检测到政治相关内容：[具体内容片段]",
    "evidence": "具体违规文本片段（引用原文前50字）"
}

**注意事项：**
- is_safe: true表示内容安全，false表示包含禁止内容
- violation_types: 违规类型列表（可多个）
- risk_level: 固定为 "high"（所有违规内容都是高风险）
- reason: 详细说明违规原因
- evidence: 引用具体违规片段（不超过50字）

请严格按照上述标准审查内容，确保符合中国法律法规要求。
"""

class ModerationAction(Enum):
    """审查动作枚举"""
    ALLOW = "allow"          # 允许
    BLOCK = "block"          # 完全拦截


class ModerationFailedException(Exception):
    """审查失败异常 - 包含原始OCR内容"""
    def __init__(self, message: str, original_content: str, details: dict[str, Any]):
        super().__init__(message)
        self.original_content = original_content
        self.details = details


class ModerationConfig:
    """审查配置管理器 - ENV优先 > 运行时配置"""

    def __init__(self):
        # 从环境变量加载默认配置（持久化）
        raw_system_prompt = os.getenv('MODERATION_SYSTEM_PROMPT', DEFAULT_MODERATION_SYSTEM_PROMPT)

        self.env_config = {
            'enabled': os.getenv('MODERATION_ENABLED', 'true').lower() == 'true',
            'api_base_url': os.getenv('MODERATION_API_BASE_URL', os.getenv('API_BASE_URL', 'https://api.openai.com')),
            'api_key': os.getenv('MODERATION_API_KEY', os.getenv('OPENAI_API_KEY', '')),
            'model': os.getenv('MODERATION_MODEL', 'gpt-4o-mini'),
            'system_prompt': raw_system_prompt
        }

        # 运行时配置（临时，重启失效）
        self.runtime_config = {}

        # 记录多行提示词加载情况
        prompt_length = len(raw_system_prompt)
        line_count = len(raw_system_prompt.split('\n'))
        logger.info(f"审查配置初始化 - ENV配置: enabled={self.env_config['enabled']}, model={self.env_config['model']}")
        logger.debug(f"系统提示词加载完成: {prompt_length} 字符, {line_count} 行")

    def get_config(self, key: str) -> Any:
        """获取配置值 - 优先使用运行时配置"""
        # 运行时配置优先，缺省回落到环境配置
        value = (
            self.runtime_config[key]
            if key in self.runtime_config
            else self.env_config.get(key)
        )

        if key == 'system_prompt':
            # 对多行提示词进行规范化处理
            return _normalize_multiline_prompt(value or DEFAULT_MODERATION_SYSTEM_PROMPT)

        return value

    def update_runtime(self, config: dict[str, Any]):
        """更新运行时配置（仅存内存，重启失效）"""
        self.runtime_config.update(config)
        # 只脱敏日志，不脱敏 self.runtime_config：请求仍要用真实 key
        logger.info(f"运行时审查配置已更新: {_redact_for_log(config)}")

    def reset_runtime(self):
        """重置运行时配置，恢复ENV默认值"""
        self.runtime_config = {}
        logger.info("运行时审查配置已重置为ENV默认值")

    def get_all_config(self) -> dict[str, Any]:
        """获取当前生效的所有配置"""
        config = self.env_config.copy()
        config.update(self.runtime_config)
        return config



class ContentModerator:
    """内容道德审查器 - 核心审查逻辑"""

    def __init__(self, config: ModerationConfig):
        self.config = config
        logger.info("内容审查器初始化完成")

    async def moderate_content(
        self,
        content: str,
        task_id: str | None = None,
        user_is_admin: bool = False
    ) -> tuple[ModerationAction, str, dict[str, Any]]:
        """
        审查内容

        Args:
            content: 待审查的OCR内容
            task_id: 任务ID（用于日志）
            user_is_admin: 用户是否为管理员

        Returns:
            (审查动作, 处理后内容, 审查详情)

        Raises:
            ModerationFailedException: 审查未通过时抛出异常
        """
        # 1. 检查审查是否启用
        if not self.config.get_config('enabled'):
            logger.info(f"任务 {task_id} - 审查功能已禁用，直接通过")
            return ModerationAction.ALLOW, content, {"skipped": True, "reason": "审查功能已禁用"}

        # 2. 管理员豁免检查
        if user_is_admin:
            logger.info(f"任务 {task_id} - 管理员用户，跳过审查")
            return ModerationAction.ALLOW, content, {"skipped": True, "reason": "管理员豁免"}

        # 3. 执行AI审查
        try:
            logger.info(f"任务 {task_id} - 开始AI道德审查，内容长度: {len(content)}")
            ai_result = await self._ai_moderation(content, task_id)

            # 4. 判断审查结果
            if ai_result.get('is_safe', True):
                logger.info(f"任务 {task_id} - 审查通过")
                return ModerationAction.ALLOW, content, ai_result
            # 审查未通过 - 抛出异常
            violation_types = ai_result.get('violation_types', [])
            reason = ai_result.get('reason', '内容包含违规信息')
            evidence = ai_result.get('evidence', '')

            logger.warning(
                f"任务 {task_id} - 审查未通过 | "
                f"违规类型: {violation_types} | "
                f"原因: {reason} | "
                f"证据: {evidence[:50]}"
            )

            # 抛出异常，包含原始内容和详情
            raise ModerationFailedException(
                message="内容道德审查未通过",
                original_content=content,
                details=ai_result
            )

        except ModerationFailedException:
            # 直接向上抛出审查失败异常
            raise

        except Exception as e:
            # AI审查API调用失败 - 降级策略
            logger.error(f"任务 {task_id} - AI审查失败: {e}", exc_info=True)

            # 降级策略：审查失败时直接拦截（安全优先）
            logger.warning(f"任务 {task_id} - 审查服务异常，按违规处理（安全优先）")
            raise ModerationFailedException(
                message="内容道德审查服务异常，按违规处理",
                original_content=content,
                details={
                    "error": str(e),
                    "is_safe": False,
                    "violation_types": ["审查服务异常"],
                    "risk_level": "high",
                    "reason": f"审查服务调用失败: {e!s}"
                }
            ) from e

    async def _ai_moderation(self, content: str, task_id: str) -> dict[str, Any]:
        """调用AI审查API"""
        api_base_url = self.config.get_config('api_base_url')
        api_key = self.config.get_config('api_key')
        model = self.config.get_config('model')
        system_prompt = self.config.get_config('system_prompt')

        # S2-05：出网前先过白名单。非法目标在这里 fail-closed 抛错（不降级、不回落默认域名），
        # 由 moderate_content 的「审查服务异常 → 按违规拦截」分支处理；日志留全量细节，
        # 对外抛出的异常文案不含具体 host，避免把配置/内网信息回显给内容作者。
        try:
            api_base_url = validate_api_base_url(str(api_base_url or '').strip())
        except UnsafeAPIBaseURLError as exc:
            logger.error("S2-05 拒绝出网：审查服务 api_base_url 未通过安全校验: %s", exc)
            raise UnsafeAPIBaseURLError("审查服务 api_base_url 未通过安全校验") from None

        # 限制审查内容长度（降低成本）
        max_length = 4000
        truncated_content = content[:max_length]
        if len(content) > max_length:
            logger.info(f"任务 {task_id} - 审查内容已截断至 {max_length} 字符")

        # 构造审查请求
        user_prompt = f"请审查以下内容:\n\n{truncated_content}"

        timeout = aiohttp.ClientTimeout(total=30)

        try:
            async with aiohttp.ClientSession(timeout=timeout) as session, session.post(
                f"{api_base_url}/v1/chat/completions",
                headers={
                    "Authorization": f"Bearer {api_key}",
                    "Content-Type": "application/json"
                },
                json={
                    "model": model,
                    "messages": [
                        {"role": "system", "content": system_prompt},
                        {"role": "user", "content": user_prompt}
                    ],
                    "temperature": 0.0,
                    "max_tokens": 500
                }
            ) as response:
                if response.status == 200:
                    result = await response.json()
                    ai_response = result['choices'][0]['message']['content']

                    # 解析AI返回的JSON
                    return self._parse_ai_response(ai_response, task_id)
                error_text = await response.text()
                raise Exception(f"审查API返回错误 {response.status}: {error_text}")

        except TimeoutError as exc:
            raise Exception("å®¡æ¥APIè°ç¨è¶æ¶") from exc
        except Exception as e:
            raise Exception(f"å®¡æ¥APIè°ç¨å¤±è´¥: {e}") from e

    def _parse_ai_response(self, ai_response: str, task_id: str) -> dict[str, Any]:
        """解析AI审查响应"""
        try:
            # 尝试直接解析JSON
            result = json.loads(ai_response.strip())

            # 验证必需字段
            if 'is_safe' not in result:
                logger.warning(f"任务 {task_id} - AI响应缺少 is_safe 字段，默认为不安全")
                result['is_safe'] = False

            return result

        except json.JSONDecodeError:
            # 如果AI返回不是标准JSON，尝试提取
            logger.warning(f"任务 {task_id} - AI响应不是有效JSON，尝试提取")

            # 尝试从markdown代码块中提取JSON
            if '```json' in ai_response:
                try:
                    json_start = ai_response.find('```json') + 7
                    json_end = ai_response.find('```', json_start)
                    json_str = ai_response[json_start:json_end].strip()
                    return json.loads(json_str)
                except (TypeError, ValueError, json.JSONDecodeError):
                    pass

            # 无法解析 - 保守处理
            logger.error(f"任务 {task_id} - 无法解析AI审查响应，默认拦截: {ai_response[:200]}")
            return {
                "is_safe": False,
                "violation_types": ["AI响应解析失败"],
                "risk_level": "high",
                "reason": "AI审查响应格式错误，保守拦截",
                "evidence": ai_response[:100]
            }


# 全局审查配置实例
moderation_config = ModerationConfig()


def get_moderation_config() -> ModerationConfig:
    """获取全局审查配置实例"""
    return moderation_config
