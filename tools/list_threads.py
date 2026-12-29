"""列出 Messenger 最近会话及其 thread_id，用来填插件平台配置里的 thread_ids。

用法（在仓库根目录，先 pip install -r requirements.txt）：
  python tools/list_threads.py --cookies D:/AstrBot/data/messenger/cookies.json
  python tools/list_threads.py --cookies cookies.json --proxy http://127.0.0.1:7890 --limit 30

参数也可以用环境变量提供：FB_COOKIES_FILE、FB_PROXY、FB_USER_AGENT。
"""

from __future__ import annotations

import argparse
import asyncio
import os
import sys
from pathlib import Path

from fbchat_muqit import Client


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="列出 Messenger 会话与 thread_id")
    parser.add_argument(
        "--cookies",
        default=os.getenv("FB_COOKIES_FILE", "cookies.json"),
        help="fbstate cookies JSON 文件路径（默认 cookies.json，或环境变量 FB_COOKIES_FILE）",
    )
    parser.add_argument(
        "--proxy",
        default=os.getenv("FB_PROXY", ""),
        help="代理地址，如 http://127.0.0.1:7890 或 socks5://127.0.0.1:7890",
    )
    parser.add_argument(
        "--user-agent",
        default=os.getenv("FB_USER_AGENT", ""),
        help="可选，自定义 User-Agent",
    )
    parser.add_argument("--limit", type=int, default=20, help="列出最近多少个会话（默认 20）")
    return parser.parse_args()


async def main() -> None:
    args = parse_args()
    cookies = Path(args.cookies).expanduser()
    if not cookies.is_file():
        sys.exit(f"找不到 cookies 文件: {cookies}")

    async with Client(
        cookies_file_path=str(cookies),
        userAgent=args.user_agent.strip() or None,
        proxy=args.proxy.strip() or None,
    ) as client:
        threads = await client.fetch_thread_list(limit=args.limit)
        print(f"登录为 {client.name} ({client.uid})，最近 {len(threads)} 个会话：\n")
        for t in threads:
            kind = getattr(t.thread_type, "name", str(t.thread_type))
            print(f"{t.thread_id:<20} {kind:<6} {t.name}")
        print("\n把群聊对应的数字 thread_id 填进插件平台配置的 thread_ids（多个用逗号分隔）。")


if __name__ == "__main__":
    asyncio.run(main())
