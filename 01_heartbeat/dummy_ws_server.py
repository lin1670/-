"""三态版测试桩：接受 WebSocket 连接，永远不回 ACK。

用途：验证客户端的三态判定（心跳每 30 秒一拍，2 秒收不到回执就记超时）。
时间线预期（启动 dummy_ws_server + client_async）：
  2s  → 在线 → 不稳定（首拍心跳 2 秒没回执）
  32s → 第 2 次超时（仍不稳定）
  62s → 不稳定 → 离线
"""

import asyncio
import json

from websockets.asyncio.server import serve
from websockets.exceptions import ConnectionClosed

from config import HOST, PORT


async def handler(ws):
    print(f"[哑巴服务端] 客户端已连接：{ws.remote_address}")

    try:
        async for raw in ws:
            try:
                msg = json.loads(raw)
                seq = msg.get("seq", "?")
                print(f"[哑巴服务端] 收到心跳 seq={seq}（不回 ACK）")
            except (json.JSONDecodeError, TypeError):
                print(f"[哑巴服务端] 收到非 JSON：{raw}（不回 ACK）")
    except ConnectionClosed:
        pass

    print(f"[哑巴服务端] 客户端已断开：{ws.remote_address}")


async def main():
    async with serve(handler, HOST, PORT, ping_interval=None):
        print(f"[哑巴服务端] 启动 ws://{HOST}:{PORT}，只收不回")
        await asyncio.Event().wait()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n[哑巴服务端] 已停止")
