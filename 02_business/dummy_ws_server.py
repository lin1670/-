"""第二阶段测试桩：接受 WebSocket 连接，但永远不回 ACK。

用途：验证客户端在 JSON 协议 + 三态判定下的"服务端不可达"。
先停掉 ws_server.py，再启动它，然后运行 client_async.py。

注意：客户端会同时发心跳和 telemetry，这里只解析、打印，故意都不回复。
业务报文同样进待确认表，所以"业务照发但没回执"也会被三态识别为异常，
而且业务比心跳密，连续 3 条没回执就会走完 在线→不稳定→离线。
"""

import asyncio
import json

from websockets.asyncio.server import serve
from websockets.exceptions import ConnectionClosed

from config import HOST, PORT


async def handler(ws):
    """每个连接都进入这里。"""
    # 打印连接地址，方便确认客户端确实连上了
    print(f"[哑巴服务端] 客户端已连接：{ws.remote_address}")

    # 只收不回的循环；同样吞掉"无 close 帧断开"的异常
    try:
        async for raw in ws:
            # 尝试解析但故意不 send；解析失败也不影响"只收不回"的定位
            try:
                msg = json.loads(raw)
                print(f"[哑巴服务端] 收到 {msg.get('type')} seq={msg.get('seq')}"
                      f"（不回 ACK）")
            except (json.JSONDecodeError, TypeError):
                print(f"[哑巴服务端] 收到非法 JSON：{raw!r}（不回 ACK）")
    except ConnectionClosed:
        pass

    # 连接关闭
    print(f"[哑巴服务端] 客户端已断开：{ws.remote_address}")


async def main():
    # 同样关闭库自带的 ping，避免它替客户端"保活"
    async with serve(handler, HOST, PORT, ping_interval=None):
        print(f"[哑巴服务端] 启动 ws://{HOST}:{PORT}，只收不回")

        # 保持运行
        await asyncio.Event().wait()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n[哑巴服务端] 已停止")
