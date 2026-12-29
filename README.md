# astrbot_plugin_messenger

把 **Facebook Messenger 个人账号**的群聊和私聊接入 [AstrBot](https://github.com/AstrBotDevs/AstrBot) 的平台适配器插件。基于 [`fbchat-muqit`](https://pypi.org/project/fbchat-muqit/) 的非官方协议实现，在 AstrBot WebUI 的「消息平台」里新增一个 **Facebook Messenger** 平台即可使用，和 Telegram、QQ 等渠道一样参与消息转发、AI 回复等流程。

> ⚠️ 非官方协议接入，存在账号被限制的风险，建议使用专门的小号。cookies 等同于登录凭证，**不要提交到仓库、不要发给别人**。

## 功能

- **双向消息**：群聊与私聊的文字、图片、动图、贴纸、视频、语音、文件。
- **代理支持**：`proxy` 同时作用于 HTTP 请求（登录、发消息、下载媒体）和 paho 的 MQTT WebSocket 长连接（`mqtt_proxy` + PySocks），支持 `http://` 与 `socks5://`。
- **稳定连接**：登录/会话异常退避重登（5s → 120s），MQTT 连续 2 分钟断开自动重登。
- **防回环**：忽略机器人账号自己发出的消息（包括 AstrBot 自己回复的回显）。
- **持久化去重**：SQLite 记录已处理消息 ID，重启后不重复投递；自己发出的消息 ID 也记入。
- **断线补发**：Messenger 断线期间 AstrBot 的纯文字回复进待发队列（上限 100 条），连上后自动补发。
- **出站限速**：默认 20 条/分钟，防止触发风控。
- **会话信息**：自动拉取并缓存用户昵称与群名，群聊会话 `session_id`/`group_id` 为 thread_id，群名写入 `Group`，AstrBot 与转发类插件可直接按会话选择。

## 安装

### 方式一：插件市场 / WebUI

在 AstrBot WebUI →「插件」→ 安装插件，填入本仓库地址；或在插件市场搜索「Facebook Messenger」。

### 方式二：手动安装

```bash
cd AstrBot/data/plugins
git clone https://github.com/wsnzg/astrbot_plugin_messenger
pip install -r astrbot_plugin_messenger/requirements.txt
```

依赖：`fbchat-muqit`、`PySocks`、`aiosqlite`、`brotli`。AstrBot 通常会自动安装 `requirements.txt`，没自动装就手动执行上面那条 `pip install`。

> 安装或升级 `brotli` 后**必须重启 AstrBot 进程**。aiohttp 在 import 时就固定了 `HAS_BROTLI`，只装包不重启仍会报 `Can not decode content-encoding: brotli (br)`。

### 准备 cookies

1. 浏览器登录要当机器人的 Facebook 账号。
2. 用 [c3c-fbstate](https://github.com/c3cbot/c3c-fbstate) 之类的扩展导出 fbstate cookies（JSON 数组，元素含 `key`/`value`）。
3. 保存为 `AstrBot/data/messenger/cookies.json`（路径可在平台配置的 `cookies_file` 里改，相对路径按 `AstrBot/data/` 解析）。

### 在 WebUI 添加平台

「消息平台」→ 新增适配器 → 选 **Facebook Messenger**，填好配置后启用。日志出现 `Messenger: 已登录为 xxx (uid)，监听会话 ...` 即接入成功。

## 获取 thread_id

`thread_ids` 填的是 Messenger 会话的数字 ID（不是群名、不是链接）。用仓库自带的脚本列出最近会话：

```bash
python tools/list_threads.py --cookies /path/to/cookies.json --limit 20
python tools/list_threads.py --cookies cookies.json --proxy http://127.0.0.1:7890
```

输出里的第一列数字就是 `thread_id`，群聊填进 `thread_ids`（多个用逗号、空格或换行分隔）。也可以先留空启动插件，在日志里看 `thread_id=...` 再补上。

## 配置项

| 字段 | 说明 |
| --- | --- |
| `cookies_file` | cookies 文件路径。相对路径按 `AstrBot/data/` 解析，默认 `messenger/cookies.json` |
| `thread_ids` | 要接入的会话 thread_id，逗号/空格/换行分隔。留空 = 接收所有群聊（日志会提示未配置的群 ID） |
| `allow_private_chat` | 是否接收私聊，默认 `false`；`thread_ids` 里显式写了的私聊不受此限制 |
| `proxy` | 代理地址，如 `http://127.0.0.1:7890` 或 `socks5://127.0.0.1:7890`；同时作用于 aiohttp 与 MQTT 长连接 |
| `user_agent` | 可选，自定义 User-Agent |
| `rate_limit_per_minute` | 出站限速，默认 20 条/分钟，超出丢弃并告警 |
| `db_path` | 去重/昵称/群名缓存 SQLite 路径，留空用 `AstrBot/data/plugin_data/astrbot_plugin_messenger/seen.db` |

## 行为说明

- **入站**：文字 + 图片/动图/贴纸/视频/语音/文件。媒体用已登录的 fbchat 会话（带 cookies 和代理）下载到 `AstrBot/data/plugin_data/astrbot_plugin_messenger/media/`（保留 24 小时、最多 300 个），再以本地文件交给下游；下载失败时回退成远程 URL 组件。同一消息 ID 只投递一次（SQLite 持久化）。群聊 `type` 为 `GroupMessage`，私聊为 `FriendMessage`。
- **出站**：支持 `Plain`、`At`（转成 `@昵称`）、`Image`、`Record`、`Video`、`File`；媒体统一先落成本地文件（远程 URL 带代理下载、`base64://`/`data:` 解码），再走 `file_path` 上传——fbchat 的 `file_url` 分支内部不带代理且有变量名写错的 bug，不使用。其他组件跳过。AstrBot 的回复通过 `event.send` 回到对应 thread。
- **断线**：登录失败/会话过期退避重登（5s→120s）；MQTT 连续 2 分钟断开触发重登；断线期间纯文字回复进待发队列，连上自动补发，带附件的不入队。
- **代理**：`socks5://` 会自动翻译成 paho 认的 `socks://`；带账号密码的代理目前只用于 HTTP 部分，MQTT 只取地址部分并告警。

## 常见问题

- **`Can not decode content-encoding: brotli (br)`**：缺 `brotli`，或装了但没重启 AstrBot（见上文）。
- **`Cannot connect to host www.facebook.com`**：本机直连不通，填 `proxy`（Clash 的 mixed-port 同时支持 HTTP/SOCKS5）。
- **MQTT 连不上 / `add_reader` 相关报错**：Windows 上 AstrBot 默认是 ProactorEventLoop，aiomqtt 需要 `add_reader`。推荐 Docker/Linux 部署；插件检测到会打警告日志。
- **会话过期**：重新导出 cookies 覆盖文件，重启 AstrBot（或重载插件）。
- **同一个 Facebook 账号不要同时跑两个客户端**（例如另一个桥接程序），两个 MQTT 会话会互相抢占。

## 开发与测试

离线自测不需要真实 AstrBot 和凭证，用桩模块验证入站转换、去重、防回环、出站发送、媒体解析、待发队列、限速、代理翻译：

```bash
pip install -r requirements.txt
python tests/test_plugin.py
```

适配器 API 对齐 AstrBot 4.30.x（`astrbot.api.platform.register_platform_adapter` / `Platform` / `AstrMessageEvent`）。

## 许可

MIT。见 [LICENSE](LICENSE)。

## 致谢

- [fbchat-muqit](https://pypi.org/project/fbchat-muqit/)：Messenger 个人账号协议封装。
- [AstrBot](https://github.com/AstrBotDevs/AstrBot)：插件框架与平台适配器 API。
