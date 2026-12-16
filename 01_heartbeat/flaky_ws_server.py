"""时好时坏的服务端测试桩：验证客户端 离线→不稳定→在线 恢复路径。

模式（循环）：
  正常 ACK 3 拍 → 完全沉默 100 秒 → 正常 ACK 3 拍 → 沉默 100 秒 → ...

客户端预期（默认策略：心跳 30 秒一拍、2 秒回执窗口）：
  静默期第 1 拍心跳超时 → 在线→不稳定
  静默期第 3 拍心跳超时 → 不稳定→离线
  恢复后第 1 个 ACK → 离线→不稳定，连续 3 个 → 在线
"""

import asyncio
import json

from websockets.asyncio.server import serve
from websockets.exceptions import ConnectionClosed

from config import HOST, PORT

# 正常回 ACK 的拍数 + 沉默秒数，组成一个完整循环
GOOD_BEATS = 3
# 100 秒 > 客户端判离线的时间点（3 拍心跳 + 3 次回执超时约 62 秒），留足余量
BAD_SECONDS = 100


async def handler(ws):
    peer = ws.remote_address
    print(f"[flaky] 客户端已连接：{peer}")

    try:
        while True:
            # ── 阶段 A：正常回 GOOD_BEATS 拍 ──────────────
            for _ in range(GOOD_BEATS):
                raw = await ws.recv()
                try:
                    msg = json.loads(raw)
                    hb_seq = msg.get("seq", "?")
                    ack = json.dumps({"type": "heartbeat_ack", "ack_seq": hb_seq})
                    await ws.send(ack)
                    print(f"[flaky] ✓ 回 ACK seq={hb_seq}")
                except (json.JSONDecodeError, TypeError):
                    pass

            # ── 阶段 B：沉默 BAD_SECONDS 秒，期间收到心跳也不回 ──
            print(f"[flaky] 进入沉默 {BAD_SECONDS}s（丢弃所有心跳）")
            end_at = asyncio.get_event_loop().time() + BAD_SECONDS
            while asyncio.get_event_loop().time() < end_at:
                try:
                    # 用超时轮询：每秒试一次 recv，有心跳就吃掉但不回
                    raw = await asyncio.wait_for(
                        ws.recv(), timeout=1.0
                    )
                    try:
                        msg = json.loads(raw)
                        print(f"[flaky] 沉默中丢弃 seq={msg.get('seq')}")
                    except (json.JSONDecodeError, TypeError):
                        pass
                except asyncio.TimeoutError:
                    pass  # 这一秒没心跳，继续等
                except ConnectionClosed:
                    raise

    except ConnectionClosed:
        pass

    print(f"[flaky] 客户端已断开：{peer}")


async def main():
    async with serve(handler, HOST, PORT, ping_interval=None):
        print(f"[flaky] 启动 ws://{HOST}:{PORT}，模式："
              f"正常 {GOOD_BEATS} 拍 → 沉默 {BAD_SECONDS}s 循环")
        await asyncio.Event().wait()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n[flaky] 已停止")
