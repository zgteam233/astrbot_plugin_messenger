"""Facebook Messenger 渠道适配器插件。

插件类本身不做业务，只负责在加载时 import 适配器模块，
让 @register_platform_adapter 装饰器把 messenger 平台注册进 AstrBot。
"""

from astrbot import logger
from astrbot.api.star import Context, Star


class MessengerPlugin(Star):
    """Facebook Messenger 渠道适配器。

    安装后在 WebUI「消息平台」里新增 Messenger 平台实例并填写 cookies、群 ID 等配置。
    """

    def __init__(self, context: Context):
        super().__init__(context)
        from . import messenger_adapter  # noqa: F401

        logger.info("Messenger 平台适配器已注册，请在 WebUI 消息平台中添加 messenger")
