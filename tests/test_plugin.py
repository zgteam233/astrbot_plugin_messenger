"""离线自测：用最小 astrbot 桩模块验证适配器核心逻辑（不联网、不需要真实凭证）。

运行（在仓库根目录，先装好依赖）：
  pip install -r requirements.txt
  python tests/test_plugin.py
"""

from __future__ import annotations

import asyncio
import os
import sys
import tempfile
import types
from dataclasses import dataclass
from enum import Enum
from pathlib import Path

PLUGIN_DIR = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PLUGIN_DIR.parent))

_TMP_DATA = tempfile.mkdtemp(prefix="astrbot_data_")


# --------------------------------------------------------------------------- astrbot 桩
def _pkg(name: str):
    m = types.ModuleType(name)
    m.__path__ = []  # type: ignore[attr-defined]
    sys.modules[name] = m
    return m


def _mod(name: str, **attrs):
    m = types.ModuleType(name)
    for k, v in attrs.items():
        setattr(m, k, v)
    sys.modules[name] = m
    return m


class MessageType(Enum):
    GROUP_MESSAGE = "GroupMessage"
    FRIEND_MESSAGE = "FriendMessage"
    OTHER_MESSAGE = "OtherMessage"


@dataclass
class MessageMember:
    user_id: str
    nickname: str | None = None


@dataclass
class Group:
    group_id: str
    group_name: str | None = None


@dataclass
class PlatformMetadata:
    name: str
    description: str
    id: str
    default_config_tmpl: dict | None = None
    adapter_display_name: str | None = None
    support_streaming_message: bool = True
    support_proactive_message: bool = True


class AstrBotMessage:
    def __init__(self):
        self.type = None
        self.self_id = ""
        self.session_id = ""
        self.message_id = ""
        self.group = None
        self.sender = None
        self.message = []
        self.message_str = ""
        self.raw_message = None
        self.timestamp = 0

    @property
    def group_id(self):
        return self.group.group_id if self.group else ""

    @group_id.setter
    def group_id(self, value):
        self.group = Group(group_id=value) if value else None


class MessageChain:
    def __init__(self, chain=None):
        self.chain = chain or []

    def get_plain_text(self):
        return " ".join(c.text for c in self.chain if isinstance(c, Plain))


class Plain:
    def __init__(self, text: str):
        self.text = text


class At:
    def __init__(self, qq="", name=""):
        self.qq = qq
        self.name = name


class Image:
    def __init__(self, file="", url="", path=""):
        self.file = file
        self.url = url
        self.path = path

    @classmethod
    def fromFileSystem(cls, path):
        uri = "file://" + path
        return cls(file=uri, url=uri, path=path)

    async def convert_to_file_path(self):
        ref = self.url or self.file
        if ref.startswith(("http://", "https://")):
            raise RuntimeError("no network in test")
        return ref.replace("file://", "")


class Record(Image):
    pass


class Video(Image):
    pass


class File:
    def __init__(self, name, file="", url=""):
        self.name = name
        self.file_ = file
        self.url = url

    async def get_file(self):
        return self.file_.replace("file://", "")


class AstrMessageEvent:
    def __init__(self, message_str, message_obj, platform_meta, session_id):
        self.message_str = message_str
        self.message_obj = message_obj
        self.platform_meta = platform_meta
        self.session_id = session_id
        self.sent = []

    async def send(self, message: MessageChain):
        self.sent.append(message)

    def get_sender_id(self):
        return self.message_obj.sender.user_id


class Platform:
    def __init__(self, config, event_queue):
        self.config = config
        self._event_queue = event_queue
        self.client_self_id = ""

    def commit_event(self, event):
        self._event_queue.put_nowait(event)

    async def send_by_session(self, session, message_chain):
        pass


platform_cls_map: dict = {}
platform_registry: list = []


def register_platform_adapter(name, desc, default_config_tmpl=None, **kwargs):
    def deco(cls):
        platform_cls_map[name] = cls
        platform_registry.append(types.SimpleNamespace(name=name, **kwargs))
        return cls

    return deco


class Star:
    def __init__(self, context=None):
        self.context = context


astrbot_mod = _pkg("astrbot")
astrbot_mod.logger = __import__("logging").getLogger("astrbot")
_pkg("astrbot.api")
_pkg("astrbot.core")
_pkg("astrbot.core.platform")
_pkg("astrbot.core.utils")
_mod("astrbot.api.event", AstrMessageEvent=AstrMessageEvent, MessageChain=MessageChain)
_mod("astrbot.api.message_components", Plain=Plain, At=At, Image=Image, Record=Record, Video=Video, File=File)
_mod(
    "astrbot.api.platform",
    AstrBotMessage=AstrBotMessage,
    Group=Group,
    MessageMember=MessageMember,
    MessageSession=object,
    MessageType=MessageType,
    Platform=Platform,
    PlatformMetadata=PlatformMetadata,
    register_platform_adapter=register_platform_adapter,
)
_mod("astrbot.api.star", Context=object, Star=Star)
_mod("astrbot.core.platform.register", platform_cls_map=platform_cls_map, platform_registry=platform_registry)
_mod(
    "astrbot.core.utils.astrbot_path",
    get_astrbot_data_path=lambda: _TMP_DATA,
    get_astrbot_plugin_data_path=lambda: os.path.join(_TMP_DATA, "plugin_data"),
)

# --------------------------------------------------------------------------- 被测模块
from fbchat_muqit import ThreadType  # noqa: E402

from astrbot_plugin_messenger import messenger_adapter as ma  # noqa: E402


class FakeUser:
    def __init__(self, name):
        self.name = name


class FakeThread:
    def __init__(self, thread_id, name):
        self.thread_id = thread_id
        self.name = name


class FakeClient:
    def __init__(self, uid="self_uid"):
        self.uid = uid
        self.sent: list[dict] = []

    async def fetch_user_info(self, *ids):
        return {i: FakeUser("小明") for i in ids}

    async def fetch_thread_info(self, thread_ids):
        return [FakeThread(tid, "HELLO") for tid in thread_ids]

    async def send_message(self, text=None, thread_id=None, file_path=None, file_url=None):
        self.sent.append(
            {"text": text, "thread_id": thread_id, "file_path": file_path, "file_url": file_url}
        )
        return f"fb_sent_{len(self.sent)}"


class FakeMessage:
    def __init__(self, msg_id, text, sender_id, thread_id, group=True, unsent=False, attachments=None):
        self.id = msg_id
        self.text = text
        self.sender_id = sender_id
        self.thread_id = thread_id
        self.thread_type = ThreadType.GROUP if group else ThreadType.USER
        self.unsent = unsent
        self.timestamp = 1766880000000
        self.message_type = "text"
        self.attachments = attachments


def make_adapter(**cfg):
    base = {
        "id": "messenger_test",
        "cookies_file": "cookies.json",
        "thread_ids": "1000000000000001",
        "allow_private_chat": False,
        "proxy": "",
        "rate_limit_per_minute": 20,
    }
    base.update(cfg)
    return ma.MessengerPlatformAdapter(base, {}, asyncio.Queue())


async def test_inbound_and_send():
    adapter = make_adapter()
    await adapter._store.init()
    adapter._client = FakeClient()

    await adapter._on_message(FakeMessage("m1", "晚上一起玩游戏吗？", "u1", "1000000000000001"))
    assert adapter._event_queue.qsize() == 1
    event = adapter._event_queue.get_nowait()
    assert event.session_id == "1000000000000001"
    assert event.message_obj.session_id == "1000000000000001"
    assert event.message_obj.type == MessageType.GROUP_MESSAGE
    assert event.message_obj.group_id == "1000000000000001"
    assert event.message_obj.group.group_name == "HELLO"
    assert event.message_obj.sender.user_id == "u1"
    assert event.message_obj.sender.nickname == "小明"
    assert event.message_obj.message_str == "晚上一起玩游戏吗？"
    assert event.message_obj.self_id == "self_uid"

    # 重复消息、自己发的消息、非目标群、空文本都应被忽略
    await adapter._on_message(FakeMessage("m1", "晚上一起玩游戏吗？", "u1", "1000000000000001"))
    await adapter._on_message(FakeMessage("m2", "回显", "self_uid", "1000000000000001"))
    await adapter._on_message(FakeMessage("m3", "别的群", "u1", "999"))
    await adapter._on_message(FakeMessage("m4", "   ", "u1", "1000000000000001"))
    await adapter._on_message(FakeMessage("m5", "撤回", "u1", "1000000000000001", unsent=True))
    assert adapter._event_queue.qsize() == 0

    # AstrBot 回复走 event.send → adapter.send_chain_to_thread → client.send_message
    await event.send(MessageChain([Plain("可以，几点？")]))
    assert adapter._client.sent == [
        {"text": "可以，几点？", "thread_id": "1000000000000001", "file_path": None, "file_url": None}
    ]
    assert len(event.sent) == 1

    # 带图片的回复：远程 URL 自己下载后走 file_path（fbchat 的 file_url 路径不可用），本地文件直接走 file_path
    async def fake_get(url, timeout=90.0, use_state=False):
        return b"FAKEIMAGE"

    adapter._http_get_bytes = fake_get
    await event.send(
        MessageChain(
            [
                Plain("看图"),
                Image(url="https://example.com/a.jpg"),
                Image(file="file:///tmp/b.jpg"),
            ]
        )
    )
    last = adapter._client.sent[-1]
    assert last["file_url"] is None, last
    assert len(last["file_path"]) == 2, last
    assert last["file_path"][0].endswith(".jpg"), last
    assert last["file_path"][1] == "/tmp/b.jpg", last

    # 发出的消息 ID 被记为已见
    assert not await adapter._store.mark_seen("fb_sent_1")
    await adapter._store.close()


async def test_inbound_media():
    from fbchat_muqit import (
        AudioAttachment,
        Dimension,
        FileAttachment,
        ImageAttachment,
        VideoAttachment,
    )
    from fbchat_muqit import Image as FBImage

    adapter = make_adapter()
    await adapter._store.init()
    adapter._client = FakeClient()
    calls: list[tuple[str, bool]] = []

    async def fake_get(url, timeout=90.0, use_state=False):
        calls.append((url, use_state))
        return b"MEDIA"

    adapter._http_get_bytes = fake_get

    dim = Dimension(height=10, width=20)
    img = ImageAttachment(
        id="att_img",
        filename="cat.jpg",
        preview=FBImage(url="https://cdn.example.com/preview.jpg"),
        large_preview=FBImage(url="https://cdn.example.com/large.jpg"),
        thumbnail=FBImage(url="https://cdn.example.com/thumb.jpg"),
        original_dimensions=dim,
        original_extension="jpg",
        render_as_sticker=False,
    )
    # 纯图片（无文字）也要投递
    await adapter._on_message(
        FakeMessage("media1", "", "u1", "1000000000000001", attachments=[img, None])
    )
    assert adapter._event_queue.qsize() == 1
    ev = adapter._event_queue.get_nowait()
    assert ev.message_str == ""
    assert len(ev.message_obj.message) == 1
    comp = ev.message_obj.message[0]
    assert isinstance(comp, Image)
    assert comp.path and os.path.isfile(comp.path), comp.path
    assert calls and calls[0] == ("https://cdn.example.com/large.jpg", True), calls

    # 文字 + 视频 + 语音 + 文件
    video = VideoAttachment(
        id="att_vid",
        filename="clip.mp4",
        playable_url="https://cdn.example.com/video.mp4",
        preview=FBImage(url="https://cdn.example.com/v.jpg"),
        large_preview=FBImage(url="https://cdn.example.com/vl.jpg"),
        playable_duration=3000,
        original_dimensions=dim,
    )
    audio = AudioAttachment(
        filename="voice.mp3",
        playable_url="https://cdn.example.com/voice.mp3",
        playable_duration=1200,
    )
    file_att = FileAttachment(
        download_url="https://cdn.example.com/report.pdf?x=1",
        mimetype="application/pdf",
    )
    await adapter._on_message(
        FakeMessage(
            "media2",
            "看这个",
            "u1",
            "1000000000000001",
            # 真实历史消息解析出来是嵌套列表，这里覆盖拍平逻辑
            attachments=[[video], [audio, file_att]],
        )
    )
    ev = adapter._event_queue.get_nowait()
    assert ev.message_str == "看这个"
    comps = ev.message_obj.message
    assert isinstance(comps[0], Plain) and comps[0].text == "看这个"
    assert isinstance(comps[1], Video) and comps[1].path.endswith(".mp4")
    assert isinstance(comps[2], Record) and comps[2].path.endswith(".mp3")
    assert isinstance(comps[3], File) and comps[3].name == "report.pdf"
    assert comps[3].file_.endswith(".pdf")
    for c in comps[1:]:
        assert os.path.isfile(c.path if hasattr(c, "path") else c.file_), c

    # 下载失败时回退成远程 URL 组件，不丢消息
    async def fail_get(url, timeout=90.0, use_state=False):
        return None

    adapter._http_get_bytes = fail_get
    await adapter._on_message(
        FakeMessage("media3", "", "u1", "1000000000000001", attachments=[img])
    )
    ev = adapter._event_queue.get_nowait()
    comp = ev.message_obj.message[0]
    assert isinstance(comp, Image) and comp.url == "https://cdn.example.com/large.jpg"

    # 出站：语音 / 视频 / 文件组件都走 file_path
    tmp = Path(tempfile.mkdtemp(prefix="media_out_"))
    files = {}
    for name in ("a.mp3", "v.mp4", "doc.pdf"):
        p = tmp / name
        p.write_bytes(b"X")
        files[name] = str(p)
    adapter._client = FakeClient()
    await adapter.send_chain_to_thread(
        "1000000000000001",
        MessageChain(
            [
                Plain("发你"),
                Record(file=files["a.mp3"]),
                Video(file=files["v.mp4"]),
                File(name="doc.pdf", file=files["doc.pdf"]),
            ]
        ),
    )
    sent = adapter._client.sent[-1]
    assert sent["text"] == "发你", sent
    assert sent["file_path"] == [files["a.mp3"], files["v.mp4"], files["doc.pdf"]], sent
    assert sent["file_url"] is None
    await adapter._store.close()


async def test_private_chat_filter():
    adapter = make_adapter(thread_ids="")
    await adapter._store.init()
    adapter._client = FakeClient()
    await adapter._on_message(FakeMessage("p1", "私聊", "u2", "u2", group=False))
    assert adapter._event_queue.qsize() == 0
    await adapter._on_message(FakeMessage("g1", "群聊", "u2", "555", group=True))
    assert adapter._event_queue.qsize() == 1

    adapter2 = make_adapter(thread_ids="", allow_private_chat=True)
    await adapter2._store.init()
    adapter2._client = FakeClient()
    await adapter2._on_message(FakeMessage("p2", "私聊", "u2", "u2", group=False))
    assert adapter2._event_queue.qsize() == 1
    ev = adapter2._event_queue.get_nowait()
    assert ev.message_obj.type == MessageType.FRIEND_MESSAGE
    await adapter._store.close()
    await adapter2._store.close()


async def test_pending_queue_and_rate_limit():
    adapter = make_adapter()
    await adapter._store.init()
    adapter._client = None
    await adapter.send_chain_to_thread("1000000000000001", MessageChain([Plain("离线回复")]))
    assert list(adapter._pending) == [("1000000000000001", "离线回复")]

    adapter._client = FakeClient()
    await adapter._flush_pending()
    assert not adapter._pending and adapter._client.sent[0]["text"] == "离线回复"
    await adapter._store.close()

    limited = make_adapter(rate_limit_per_minute=1)
    await limited._store.init()
    limited._client = FakeClient()
    await limited.send_chain_to_thread("t", MessageChain([Plain("第一条")]))
    await limited.send_chain_to_thread("t", MessageChain([Plain("第二条")]))
    assert len(limited._client.sent) == 1, limited._client.sent
    await limited._store.close()


def test_mqtt_proxy_translation():
    os.environ.pop("mqtt_proxy", None)
    ma._apply_mqtt_proxy("http://127.0.0.1:15732")
    assert os.environ["mqtt_proxy"] == "http://127.0.0.1:15732"
    ma._apply_mqtt_proxy("socks5://127.0.0.1:15732")
    assert os.environ["mqtt_proxy"] == "socks://127.0.0.1:15732"
    os.environ.pop("mqtt_proxy", None)


def test_registration_and_config():
    assert platform_cls_map.get("messenger") is ma.MessengerPlatformAdapter
    a = make_adapter(thread_ids="111, 222\n333", cookies_file="messenger/cookies.json")
    assert a.thread_ids == {"111", "222", "333"}
    assert str(a.cookies_file).endswith(os.path.join("messenger", "cookies.json"))
    assert a.meta().name == "messenger" and a.meta().id == "messenger_test"


async def main() -> None:
    await test_inbound_and_send()
    await test_inbound_media()
    await test_private_chat_filter()
    await test_pending_queue_and_rate_limit()
    test_mqtt_proxy_translation()
    test_registration_and_config()
    print("ALL PLUGIN TESTS PASSED")


if __name__ == "__main__":
    asyncio.run(main())
