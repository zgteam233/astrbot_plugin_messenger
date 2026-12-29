# Changelog

## 1.0.0 - 2026-12-29

首个公开版本。

- 以 AstrBot 平台适配器插件形式接入 Facebook Messenger 个人账号（基于 fbchat-muqit），在 WebUI「消息平台」中配置。
- 入站：文字、图片、动图、贴纸、视频、语音、文件；媒体用已登录会话下载到本地缓存后交给下游，下载失败回退远程 URL。
- 出站：`Plain`、`At`、`Image`、`Record`、`Video`、`File`，媒体统一落本地文件后上传。
- 防回环：忽略机器人账号自己发出的消息。
- 去重：SQLite 持久化消息 ID，重启不重复投递；发出的消息 ID 同样记入。
- 断线：登录/会话异常退避重登（5s→120s），MQTT 连续 2 分钟断开触发重登；断线期间纯文字回复进待发队列（上限 100 条）连上补发。
- 代理：`proxy` 同时作用于 aiohttp 与 paho MQTT WebSocket（`mqtt_proxy` + PySocks），支持 `http://`、`socks5://`。
- 出站限速（默认 20 条/分钟）；用户昵称、群名缓存，群名写入 `Group` 以便 AstrBot 自动命名会话。
