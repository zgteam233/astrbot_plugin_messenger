"""Messenger 消息事件：把 AstrBot 的回复发回对应的 Messenger 会话。"""

from __future__ import annotations

from astrbot import logger
from astrbot.api.event import AstrMessageEvent, MessageChain


class MessengerEvent(AstrMessageEvent):
    def __init__(
        self,
        message_str: str,
        message_obj,
        platform_meta,
        session_id: str,
        adapter=None,
    ) -> None:
        super().__init__(message_str, message_obj, platform_meta, session_id)
        self.adapter = adapter

    async def send(self, message: MessageChain) -> None:
        if self.adapter is None:
            logger.error("Messenger 消息发送失败: 缺少 adapter")
            return
        await self.adapter.send_chain_to_thread(self.session_id, message)
        await super().send(message)
