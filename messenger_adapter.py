"""Facebook Messenger 平台适配器（基于 fbchat-muqit 的非官方个人账号接入）。

主要能力：
  - cookies 登录 + aiohttp 代理 + MQTT 隧道代理（mqtt_proxy + PySocks）
  - 忽略机器人账号自己发的消息，防回环
  - SQLite 持久化去重，重启后不重复投递
  - 断线退避重登 + MQTT 健康检查 + 断线期间出站消息进待发队列
  - 入站/出站媒体（图片、动图、贴纸、视频、语音、文件）
"""

from __future__ import annotations

import asyncio
import base64
import os
import secrets
import sys
import time
from collections import deque
from pathlib import Path
from typing import cast
from urllib.parse import unquote, urlparse

import aiohttp

from astrbot import logger
from astrbot.api.event import MessageChain
from astrbot.api.message_components import At, File, Image, Plain, Record, Video
from astrbot.api.platform import (
    AstrBotMessage,
    Group,
    MessageMember,
    MessageSession,
    MessageType,
    Platform,
    PlatformMetadata,
    register_platform_adapter,
)
from astrbot.core.platform.register import platform_cls_map, platform_registry
from astrbot.core.utils.astrbot_path import (
    get_astrbot_data_path,
    get_astrbot_plugin_data_path,
)

from fbchat_muqit import (
    AudioAttachment,
    Client,
    EventType,
    FileAttachment,
    GifAttachment,
    ImageAttachment,
    Message,
    ReelAttachment,
    StickerAttachment,
    ThreadType,
    VideoAttachment,
)

from .messenger_event import MessengerEvent
from .store import MessageStore

PLATFORM_NAME = "messenger"
MAX_BACKOFF = 120
MAX_PENDING = 100
HEALTH_CHECK_INTERVAL = 30
HEALTH_CHECK_MAX_DOWN = 4
# 入站媒体落盘缓存：转发插件要本地文件，FB 的 CDN 链接还会过期
MEDIA_TTL_SECONDS = 24 * 3600
MAX_MEDIA_FILES = 300
MEDIA_KIND_LABELS = {"image": "图片", "video": "视频", "audio": "语音", "file": "文件"}
DEFAULT_SUFFIX = {"image": ".jpg", "video": ".mp4", "audio": ".mp3", "file": ".bin"}

# 热重载兜底：同名适配器已注册时先移除旧注册，避免 ValueError
if PLATFORM_NAME in platform_cls_map:
    platform_cls_map.pop(PLATFORM_NAME, None)
    platform_registry[:] = [pm for pm in platform_registry if pm.name != PLATFORM_NAME]


def _apply_mqtt_proxy(proxy: str | None) -> None:
    """让 paho 的 MQTT(WebSocket) 长连接也走代理。

    fbchat-muqit 只把 proxy 传给 aiohttp（登录/发消息），MQTT 是 paho 直连的。
    paho 会读 mqtt_proxy 环境变量并用 PySocks 建隧道。
    """
    if not proxy:
        return
    u = urlparse(proxy)
    if not u.hostname:
        logger.warning("Messenger: 无法解析代理地址 %s，MQTT 将直连", _mask_proxy(proxy))
        return
    if u.scheme in ("http", "https"):
        value = f"http://{u.hostname}:{u.port or 80}"
    elif u.scheme in ("socks5", "socks5h", "socks"):
        # paho 只认 scheme == "socks"
        value = f"socks://{u.hostname}:{u.port or 1080}"
    else:
        logger.warning("Messenger: 不支持的代理协议 %s，MQTT 将直连", u.scheme)
        return
    if u.username or u.password:
        logger.warning("Messenger: MQTT 代理暂不支持账号密码认证，仅使用地址部分")
    os.environ["mqtt_proxy"] = value


def _mask_proxy(proxy: str) -> str:
    if "@" not in proxy:
        return proxy
    scheme, rest = proxy.split("://", 1) if "://" in proxy else ("", proxy)
    _, host = rest.rsplit("@", 1)
    return f"{scheme}://***@{host}" if scheme else f"***@{host}"


def _is_mqtt_connected(client: Client) -> bool:
    try:
        mqtt = client._mqtt  # type: ignore[attr-defined]
        if mqtt is None:
            return False
        inner = getattr(mqtt, "_mqttClient", None)
        paho = getattr(inner, "_client", None) if inner is not None else None
        return bool(paho is not None and paho.is_connected())
    except Exception:
        return False


@register_platform_adapter(
    PLATFORM_NAME,
    "Facebook Messenger 个人账号适配器（fbchat-muqit）",
    adapter_display_name="Facebook Messenger",
    logo_path="logo.png",
    default_config_tmpl={
        "cookies_file": "messenger/cookies.json",
        "thread_ids": "",
        "allow_private_chat": False,
        "proxy": "",
        "user_agent": "",
        "rate_limit_per_minute": 20,
        "db_path": "",
    },
    support_streaming_message=False,
)
class MessengerPlatformAdapter(Platform):
    def __init__(
        self,
        platform_config: dict,
        platform_settings: dict,
        event_queue: asyncio.Queue,
    ) -> None:
        super().__init__(platform_config, event_queue)
        self.settings = platform_settings

        self.cookies_file = self._resolve_path(
            str(platform_config.get("cookies_file") or "messenger/cookies.json").strip()
        )
        self.thread_ids: set[str] = self._parse_thread_ids(
            str(platform_config.get("thread_ids") or "")
        )
        self.allow_private_chat = bool(platform_config.get("allow_private_chat", False))
        self.proxy = str(platform_config.get("proxy") or "").strip() or None
        self.user_agent = str(platform_config.get("user_agent") or "").strip() or None
        try:
            self.rate_limit_per_minute = max(
                1, int(platform_config.get("rate_limit_per_minute", 20) or 20)
            )
        except (TypeError, ValueError):
            self.rate_limit_per_minute = 20
        db_raw = str(platform_config.get("db_path") or "").strip()
        self.db_path = (
            self._resolve_path(db_raw)
            if db_raw
            else Path(get_astrbot_plugin_data_path())
            / "astrbot_plugin_messenger"
            / "seen.db"
        )

        self._store = MessageStore(self.db_path)
        self._media_dir = (
            Path(get_astrbot_plugin_data_path()) / "astrbot_plugin_messenger" / "media"
        )
        self._last_prune = 0.0
        self._client: Client | None = None
        # (thread_id, text) 待发队列，Messenger 断线期间暂存 AstrBot 的回复
        self._pending: deque[tuple[str, str]] = deque()
        self._send_hits: deque[float] = deque()
        self._name_cache: dict[str, str] = {}
        self._thread_name_cache: dict[str, str] = {}
        self._noted_threads: set[str] = set()

    # ------------------------------------------------------------------ 配置工具

    @staticmethod
    def _resolve_path(raw: str) -> Path:
        p = Path(raw).expanduser()
        if not p.is_absolute():
            p = Path(get_astrbot_data_path()) / p
        return p

    @staticmethod
    def _parse_thread_ids(raw: str) -> set[str]:
        for sep in (",", "，", ";", "；", "\n", "\r", "\t", " "):
            raw = raw.replace(sep, " ")
        return {tok.strip() for tok in raw.split(" ") if tok.strip()}

    def meta(self) -> PlatformMetadata:
        return PlatformMetadata(
            name=PLATFORM_NAME,
            description="Facebook Messenger 个人账号适配器（fbchat-muqit）",
            id=cast(str, self.config.get("id") or PLATFORM_NAME),
            support_streaming_message=False,
            support_proactive_message=True,
        )

    # ------------------------------------------------------------------ 生命周期

    async def run(self) -> None:
        if sys.platform == "win32" and isinstance(
            asyncio.get_running_loop(), asyncio.ProactorEventLoop
        ):
            logger.warning(
                "Messenger: 检测到 Windows ProactorEventLoop，aiomqtt 需要 add_reader，"
                "MQTT 可能连接失败。建议在 Docker/Linux 上运行 AstrBot，"
                "或用 WindowsSelectorEventLoopPolicy 启动。"
            )
        if not self.cookies_file.exists():
            logger.error("Messenger: 找不到 cookies 文件 %s，请先导出 fbstate JSON", self.cookies_file)
            raise FileNotFoundError(str(self.cookies_file))

        await self._store.init()
        if self.proxy:
            logger.info("Messenger: 使用代理 %s", _mask_proxy(self.proxy))
            _apply_mqtt_proxy(self.proxy)
        if not self.thread_ids:
            logger.warning(
                "Messenger: thread_ids 为空，将接收所有群聊%s；"
                "建议在平台配置里填上要接入的群 thread_id",
                "和私聊" if self.allow_private_chat else "",
            )

        backoff = 5
        while True:
            client = Client(
                cookies_file_path=str(self.cookies_file),
                userAgent=self.user_agent,
                proxy=self.proxy,
                log_level="INFO",
            )
            try:
                async with client:
                    self._client = client
                    self.client_self_id = str(client.uid)
                    client.add_listener(EventType.MESSAGE, self._on_message)
                    logger.info(
                        "Messenger: 已登录为 %s (%s)，监听会话 %s",
                        client.name,
                        client.uid,
                        ", ".join(sorted(self.thread_ids)) or "全部群聊",
                    )
                    await client.start_listening()
                    backoff = 5
                    await self._flush_pending()
                    down_checks = 0
                    while True:
                        await asyncio.sleep(HEALTH_CHECK_INTERVAL)
                        if self._pending:
                            await self._flush_pending()
                        if _is_mqtt_connected(client):
                            down_checks = 0
                        else:
                            down_checks += 1
                            logger.warning("Messenger: MQTT 未连接（第 %d 次检查）", down_checks)
                            if down_checks >= HEALTH_CHECK_MAX_DOWN:
                                raise ConnectionError("Messenger MQTT 持续断开")
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.error("Messenger: 连接异常 %s；%d 秒后重试", exc, backoff)
                logger.debug("Messenger: 详细堆栈", exc_info=True)
            finally:
                self._client = None
                try:
                    await client.stop_listening()
                except Exception:
                    pass
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, MAX_BACKOFF)

    async def terminate(self) -> None:
        self._client = None
        try:
            await self._store.close()
        except Exception:
            logger.debug("Messenger: 关闭数据库失败", exc_info=True)

    # ------------------------------------------------------------------ 入站消息

    def _accept_thread(self, thread_id: str, is_group: bool) -> bool:
        if self.thread_ids:
            if thread_id in self.thread_ids:
                return True
            if thread_id not in self._noted_threads:
                self._noted_threads.add(thread_id)
                logger.info(
                    "Messenger: 收到未在 thread_ids 中的会话 thread_id=%s（群聊=%s），"
                    "需要接入就把它加到平台配置",
                    thread_id,
                    is_group,
                )
            return False
        if is_group:
            return True
        if self.allow_private_chat:
            return True
        if thread_id not in self._noted_threads:
            self._noted_threads.add(thread_id)
            logger.info(
                "Messenger: 收到私聊 thread_id=%s，但 allow_private_chat 未开启，已忽略",
                thread_id,
            )
        return False

    async def _resolve_name(self, sender_id: str) -> str:
        if sender_id in self._name_cache:
            return self._name_cache[sender_id]
        cached = await self._store.get_user_name(sender_id)
        if cached:
            self._name_cache[sender_id] = cached
            return cached
        if self._client is None:
            return sender_id
        try:
            users = await self._client.fetch_user_info(sender_id)
            user = users.get(sender_id) or next(iter(users.values()), None)
            name = getattr(user, "name", "") if user else ""
            if name:
                self._name_cache[sender_id] = name
                await self._store.set_user_name(sender_id, name)
                return name
        except Exception:
            logger.warning("Messenger: 获取用户 %s 昵称失败，暂用 ID", sender_id, exc_info=True)
        return sender_id

    async def _resolve_thread_name(self, thread_id: str) -> str:
        """群名。AstrBot 靠它给会话自动命名（转发插件面板的会话选择器也读这个），拿不到就退回 thread_id。"""
        if thread_id in self._thread_name_cache:
            return self._thread_name_cache[thread_id]
        cached = await self._store.get_thread_name(thread_id)
        if cached:
            self._thread_name_cache[thread_id] = cached
            return cached
        if self._client is not None:
            try:
                threads = await self._client.fetch_thread_info([thread_id])
                name = next(
                    (getattr(t, "name", "") for t in threads if str(getattr(t, "thread_id", "")) == thread_id),
                    "",
                ) or next((getattr(t, "name", "") for t in threads), "")
                if name:
                    self._thread_name_cache[thread_id] = name
                    await self._store.set_thread_name(thread_id, name)
                    return name
            except Exception:
                logger.warning("Messenger: 获取会话 %s 群名失败，暂用 ID", thread_id, exc_info=True)
        return thread_id

    async def _on_message(self, message: Message) -> None:
        try:
            if self._client is None:
                return
            # 1) 忽略桥接账号自己发的消息（包括 AstrBot 回复回显），防回环
            if str(message.sender_id) == str(self._client.uid):
                return
            thread_id = str(message.thread_id)
            is_group = getattr(message, "thread_type", None) == ThreadType.GROUP
            if not self._accept_thread(thread_id, is_group):
                return
            if getattr(message, "unsent", False):
                return
            text = (message.text or "").strip()
            attachments = _flatten_attachments(getattr(message, "attachments", None))
            if not text and not attachments:
                logger.debug(
                    "Messenger: 跳过空消息/非媒体消息 id=%s type=%s",
                    message.id,
                    getattr(message, "message_type", None),
                )
                return
            # 2) 持久化去重：同一消息 ID 只投递一次（放在下载媒体之前，避免重复下载）
            if not await self._store.mark_seen(str(message.id)):
                logger.debug("Messenger: 跳过重复消息 %s", message.id)
                return

            components: list = []
            labels: list[str] = []
            if attachments:
                components, labels = await self._build_inbound_chain(attachments)
                if not components:
                    logger.warning(
                        "Messenger: 消息 %s 带 %d 个附件但没能解析出可转发内容（类型：%s）",
                        message.id,
                        len(attachments),
                        ", ".join(type(a).__name__ for a in attachments),
                    )
                    return
            if text:
                components.insert(0, Plain(text))

            sender_name = await self._resolve_name(str(message.sender_id))
            abm = AstrBotMessage()
            abm.type = MessageType.GROUP_MESSAGE if is_group else MessageType.FRIEND_MESSAGE
            abm.self_id = str(self._client.uid)
            abm.session_id = thread_id
            abm.message_id = str(message.id)
            abm.message_str = text
            abm.message = components
            abm.sender = MessageMember(user_id=str(message.sender_id), nickname=sender_name)
            if is_group:
                group_name = await self._resolve_thread_name(thread_id)
                abm.group = Group(group_id=thread_id, group_name=group_name)
            abm.raw_message = message
            ts = getattr(message, "timestamp", None)
            if isinstance(ts, (int, float)) and ts > 0:
                abm.timestamp = int(ts / 1000) if ts > 1e12 else int(ts)

            event = MessengerEvent(
                message_str=text,
                message_obj=abm,
                platform_meta=self.meta(),
                session_id=thread_id,
                adapter=self,
            )
            self.commit_event(event)
            preview = _preview(text) if text else ""
            if labels:
                preview = (preview + " " if preview else "") + " ".join(
                    f"[{label}]" for label in labels
                )
            logger.info(
                "Messenger: 收到消息 thread=%s sender=%s | %s",
                thread_id,
                sender_name,
                preview,
            )
        except Exception:
            logger.exception("Messenger: 处理入站消息出错")

    # ------------------------------------------------------------------ 入站媒体

    @staticmethod
    def _attachment_spec(att) -> tuple[str, str, str] | None:
        """把 fbchat 的附件对象映射成 (kind, url, filename)。解析不了返回 None。"""
        if isinstance(att, ImageAttachment):
            url = _first_http_url(att.large_preview, att.preview, att.thumbnail)
            return ("image", url, getattr(att, "filename", "") or "") if url else None
        if isinstance(att, GifAttachment):
            url = _first_http_url(att.animated_image, att.preview_image)
            return ("image", url, getattr(att, "filename", "") or "") if url else None
        if isinstance(att, StickerAttachment):
            url = _first_http_url(att)
            return ("image", url, "") if url else None
        if isinstance(att, VideoAttachment):
            url = getattr(att, "playable_url", "") or ""
            return ("video", url, getattr(att, "filename", "") or "") if url else None
        if isinstance(att, AudioAttachment):
            url = getattr(att, "playable_url", "") or ""
            return ("audio", url, getattr(att, "filename", "") or "") if url else None
        if isinstance(att, FileAttachment):
            url = getattr(att, "download_url", "") or ""
            name = getattr(att, "filename", "") or ""
            if not url:
                return None
            if not name:
                name = unquote(Path(urlparse(url).path).name) or "file"
            return ("file", url, name)
        if isinstance(att, ReelAttachment):
            media = getattr(att, "media", None)
            url = getattr(media, "playable_url", None) if media is not None else None
            return ("video", url or "", "") if url else None
        return None

    async def _build_inbound_chain(self, attachments: list) -> tuple[list, list[str]]:
        components: list = []
        labels: list[str] = []
        for att in attachments:
            spec = self._attachment_spec(att)
            if spec is None:
                logger.debug("Messenger: 忽略不支持的附件类型 %s", type(att).__name__)
                continue
            kind, url, filename = spec
            local = await self._download_media(url, filename, kind)
            if local:
                comp = _make_media_component(kind, local, filename, remote=False)
            else:
                logger.warning(
                    "Messenger: %s下载失败，回退为远程 URL 交给下游处理: %s",
                    MEDIA_KIND_LABELS.get(kind, kind),
                    _short_url(url),
                )
                comp = _make_media_component(kind, url, filename, remote=True)
            if comp is not None:
                components.append(comp)
                labels.append(MEDIA_KIND_LABELS.get(kind, kind))
        return components, labels

    async def _download_media(self, url: str, filename: str, kind: str) -> str | None:
        """用带代理/带 cookies 的会话把媒体下载到插件数据目录，返回本地路径。"""
        if not url:
            return None
        data = await self._http_get_bytes(url, use_state=True)
        if not data:
            return None
        suffix = _guess_suffix(url, filename, kind)
        self._prune_media()
        self._media_dir.mkdir(parents=True, exist_ok=True)
        dest = self._media_dir / f"in_{int(time.time() * 1000)}_{secrets.token_hex(4)}{suffix}"
        try:
            await asyncio.to_thread(dest.write_bytes, data)
        except Exception:
            logger.warning("Messenger: 写入媒体文件失败 %s", dest, exc_info=True)
            return None
        return str(dest)

    async def _http_get_bytes(
        self, url: str, timeout: float = 90.0, use_state: bool = False
    ) -> bytes | None:
        """下载 URL 内容。use_state=True 时优先复用 fbchat 的已登录会话（带代理和 cookies）。"""
        if use_state:
            state = getattr(self._client, "_state", None) if self._client is not None else None
            session = getattr(state, "_session", None) if state is not None else None
            if session is not None and not session.closed:
                try:
                    async with session.get(
                        url, timeout=aiohttp.ClientTimeout(total=timeout)
                    ) as resp:
                        resp.raise_for_status()
                        return await resp.read()
                except Exception:
                    logger.debug(
                        "Messenger: 已登录会话下载失败，改用代理会话重试 %s",
                        _short_url(url),
                        exc_info=True,
                    )
        last_exc: Exception | None = None
        for proxy in ([self.proxy, None] if self.proxy else [None]):
            try:
                async with aiohttp.ClientSession() as session:
                    async with session.get(
                        url,
                        proxy=proxy or None,
                        timeout=aiohttp.ClientTimeout(total=timeout),
                    ) as resp:
                        resp.raise_for_status()
                        return await resp.read()
            except Exception as exc:
                last_exc = exc
        logger.warning("Messenger: 下载失败 %s: %s", _short_url(url), last_exc)
        return None

    def _prune_media(self) -> None:
        """清理过期的媒体缓存（最多每 10 分钟跑一次）。"""
        now = time.time()
        if now - self._last_prune < 600:
            return
        self._last_prune = now
        try:
            if not self._media_dir.exists():
                return
            files = []
            for p in self._media_dir.iterdir():
                try:
                    if p.is_file():
                        files.append((p.stat().st_mtime, p))
                except OSError:
                    continue
            files.sort(reverse=True)
            for idx, (mtime, p) in enumerate(files):
                if idx >= MAX_MEDIA_FILES or now - mtime > MEDIA_TTL_SECONDS:
                    try:
                        p.unlink()
                    except OSError:
                        pass
        except Exception:
            logger.debug("Messenger: 清理媒体缓存失败", exc_info=True)

    # ------------------------------------------------------------------ 出站消息

    async def send_by_session(self, session: MessageSession, message_chain: MessageChain) -> None:
        await self.send_chain_to_thread(str(session.session_id), message_chain)
        await super().send_by_session(session, message_chain)

    async def send_chain_to_thread(self, thread_id: str, message_chain: MessageChain) -> None:
        texts: list[str] = []
        file_paths: list[str] = []
        temp_files: list[str] = []
        for comp in getattr(message_chain, "chain", []) or []:
            if isinstance(comp, Plain):
                texts.append(comp.text)
            elif isinstance(comp, At):
                if comp.name:
                    texts.append(f"@{comp.name}")
            elif isinstance(comp, (Image, Record, Video, File)):
                path = await self._component_to_local_path(comp)
                if path:
                    file_paths.append(path)
                    if _is_temp_out(path, self._media_dir):
                        temp_files.append(path)
            else:
                logger.debug("Messenger: 暂不支持发送组件 %s，已跳过", type(comp).__name__)

        text = "\n".join(t for t in texts if t).strip()
        if not text and not file_paths:
            return

        if not self._allow_send():
            logger.warning(
                "Messenger: 触发限速（%d 条/分钟），丢弃发往 %s 的消息",
                self.rate_limit_per_minute,
                thread_id,
            )
            self._cleanup_temp(temp_files)
            return

        if self._client is None:
            if file_paths:
                logger.warning("Messenger: 未连接，带附件消息无法入队，已丢弃")
                self._cleanup_temp(temp_files)
                return
            if len(self._pending) >= MAX_PENDING:
                self._pending.popleft()
                logger.warning("Messenger: 待发队列已满，丢弃最早一条")
            self._pending.append((thread_id, text))
            logger.warning(
                "Messenger: 未连接，消息已入队（待发 %d 条），连上后自动补发", len(self._pending)
            )
            return

        try:
            sent_id = await self._client.send_message(
                text or None,
                thread_id=thread_id,
                file_path=file_paths or None,
            )
        except Exception:
            logger.exception("Messenger: 发送到 %s 失败", thread_id)
            raise
        finally:
            self._cleanup_temp(temp_files)
        if sent_id:
            await self._store.mark_seen(str(sent_id))
        logger.info("Messenger: 已回复 thread=%s | %s", thread_id, _preview(text or "[附件]"))

    async def _component_to_local_path(self, comp) -> str | None:
        """把 Image/Record/Video/File 组件统一落成可上传的本地文件。

        fbchat 的 file_url 路径内部用的是无代理的新会话（而且 send_message 里还有变量名
        写错的 bug），所以远程 URL 一律自己带代理下载后再走 file_path。
        """
        if isinstance(comp, File):
            ref = comp.url or comp.file_ or ""
            name = comp.name or ""
            if not ref:
                return None
            path = await self._materialize_media(ref, name, default_suffix=".bin")
            raw_ref = ref
        else:
            ref = comp.url or comp.file or getattr(comp, "path", "") or ""
            raw_ref = ref
            if not ref:
                return None
            if _is_http_url(ref):
                path = await self._materialize_media(ref)
            else:
                # 本地路径 / file:// / base64:// / data: 交给 AstrBot 组件自己解析
                try:
                    path = await comp.convert_to_file_path()
                except Exception:
                    path = await self._materialize_media(ref)
        if not path:
            logger.warning(
                "Messenger: 无法读取待发送的 %s（引用：%s），已跳过",
                type(comp).__name__,
                _short_url(str(raw_ref)),
            )
        return path

    async def _materialize_media(
        self, ref: str, filename_hint: str = "", default_suffix: str = ".bin"
    ) -> str | None:
        """把媒体引用（本地路径 / file:// / base64:// / data: / http(s)）变成可上传的本地文件。"""
        ref = (ref or "").strip()
        if not ref:
            return None
        if ref.startswith("file://"):
            path = unquote(urlparse(ref).path)
            if os.name == "nt" and len(path) > 2 and path[0] == "/" and path[2] == ":":
                path = path[1:]
            return path if os.path.isfile(path) else None
        if ref.startswith("base64://"):
            try:
                data = base64.b64decode(ref[len("base64://"):])
            except Exception:
                logger.warning("Messenger: base64 解码失败，跳过附件", exc_info=True)
                return None
            return await self._write_temp(data, filename_hint, default_suffix)
        if ref.startswith("data:"):
            try:
                header, b64 = ref.split(",", 1)
                data = base64.b64decode(b64)
            except Exception:
                logger.warning("Messenger: data URI 解码失败，跳过附件", exc_info=True)
                return None
            suffix = ".png" if "image/png" in header else default_suffix
            return await self._write_temp(data, filename_hint, suffix)
        if _is_http_url(ref):
            data = await self._http_get_bytes(ref, use_state=False)
            if not data:
                return None
            suffix = _guess_suffix(ref, filename_hint, "")
            return await self._write_temp(data, filename_hint, suffix)
        if os.path.isfile(ref):
            return ref
        return None

    async def _write_temp(self, data: bytes, filename_hint: str = "", suffix: str = ".bin") -> str:
        self._prune_media()
        self._media_dir.mkdir(parents=True, exist_ok=True)
        ext = Path(filename_hint).suffix.lower() if filename_hint else ""
        if not ext or len(ext) > 8 or not ext[1:].isalnum():
            ext = suffix or ".bin"
        dest = self._media_dir / f"out_{int(time.time() * 1000)}_{secrets.token_hex(4)}{ext}"
        await asyncio.to_thread(dest.write_bytes, data)
        return str(dest)

    @staticmethod
    def _cleanup_temp(paths: list[str]) -> None:
        for path in paths:
            try:
                os.remove(path)
            except OSError:
                pass

    def _allow_send(self) -> bool:
        now = time.monotonic()
        while self._send_hits and now - self._send_hits[0] > 60:
            self._send_hits.popleft()
        if len(self._send_hits) >= self.rate_limit_per_minute:
            return False
        self._send_hits.append(now)
        return True

    async def _flush_pending(self) -> None:
        while self._pending and self._client is not None:
            thread_id, text = self._pending[0]
            try:
                sent_id = await self._client.send_message(text, thread_id=thread_id)
            except Exception as exc:
                logger.warning("Messenger: 补发积压消息失败，稍后重试（剩 %d 条）: %s", len(self._pending), exc)
                return
            self._pending.popleft()
            if sent_id:
                await self._store.mark_seen(str(sent_id))
            logger.info("Messenger: 补发积压消息成功（剩 %d 条）", len(self._pending))


def _preview(text: str, limit: int = 40) -> str:
    flat = " ".join(text.split())
    return flat if len(flat) <= limit else flat[:limit] + "…"


def _is_http_url(ref: str) -> bool:
    return isinstance(ref, str) and ref.startswith(("http://", "https://"))


def _flatten_attachments(raw) -> list:
    """fbchat 的 attachments 有时是扁平列表，有时（历史消息解析）是嵌套列表，统一拍平。"""
    out: list = []

    def walk(item) -> None:
        if item is None:
            return
        if isinstance(item, (list, tuple)):
            for sub in item:
                walk(sub)
        else:
            out.append(item)

    walk(raw)
    return out


def _first_http_url(*objs) -> str:
    """从若干带 url 属性的对象里取第一个 http(s) 地址。"""
    for obj in objs:
        url = getattr(obj, "url", "") if obj is not None else ""
        if _is_http_url(url):
            return url
    return ""


def _short_url(url: str, limit: int = 80) -> str:
    if not url:
        return ""
    base = url.split("?", 1)[0]
    return base if len(base) <= limit else base[:limit] + "…"


def _guess_suffix(url: str = "", filename: str = "", kind: str = "") -> str:
    for candidate in (filename, urlparse(url).path if url else ""):
        ext = Path(candidate).suffix.lower() if candidate else ""
        if ext and 2 <= len(ext) <= 7 and ext[1:].isalnum():
            return ext
    return DEFAULT_SUFFIX.get(kind, ".bin")


def _make_media_component(kind: str, ref: str, filename: str, remote: bool):
    """按类型构造 AstrBot 媒体组件。本地文件走 fromFileSystem，远程回退用 URL。"""
    if kind == "image":
        if remote:
            return Image(file=ref, url=ref)
        return Image.fromFileSystem(ref)
    if kind == "video":
        if remote:
            return Video(file=ref, url=ref)
        return Video.fromFileSystem(ref)
    if kind == "audio":
        if remote:
            return Record(file=ref, url=ref)
        return Record.fromFileSystem(ref)
    if kind == "file":
        name = filename or (Path(urlparse(ref).path).name if remote else Path(ref).name) or "file"
        if remote:
            return File(name=name, url=ref)
        return File(name=name, file=ref)
    return None


def _is_temp_out(path: str, media_dir: Path) -> bool:
    try:
        p = Path(path)
        return p.name.startswith("out_") and p.parent == media_dir
    except Exception:
        return False
