"""时好时坏的服务端测试桩（业务版）：验证客户端 离线→不稳定→在线 恢复路径。

模式（循环）：
  正常 ACK 3 条 → 完全沉默 100 秒 → 正常 ACK 3 条 → 沉默 100 秒 → ...

和①的 flaky 唯一区别：这里对 heartbeat 和 telemetry 都回对应类型的 ACK。
客户端会同时发心跳和业务，任何一条回执都能销账并推进恢复链。

客户端预期（默认策略）：
  静默后连续 3 条报文超时 → 在线→不稳定→离线
  恢复后连续 3 个 ACK → 离线→不稳定→在线
"""

import asyncio
import json

from websockets.asyncio.server import serve
from websockets.exceptions import ConnectionClosed

from config import HOST, PORT

# 正常回 ACK 的条数 + 沉默秒数，组成一个完整循环
GOOD_BEATS = 3
# 100 秒远大于客户端判离线所需的时间（连续 3 条报文超时即可）
BAD_SECONDS = 100


def build_ack(msg):
    """按入站类型回对应 ACK；未知类型回心跳 ACK，保证客户端仍能销账。"""
    seq = msg.get("seq")
    if msg.get("type") == "telemetry":
        return json.dumps({"type": "telemetry_ack", "ack_seq": seq})
    return json.dumps({"type": "heartbeat_ack", "ack_seq": seq})


async def handler(ws):
    peer = ws.remote_address
    print(f"[flaky] 客户端已连接：{peer}")

    try:
        while True:
            # ── 阶段 A：正常回 GOOD_BEATS 条（心跳 / 业务都算）──
            for _ in range(GOOD_BEATS):
                raw = await ws.recv()
                try:
                    msg = json.loads(raw)
                    await ws.send(build_ack(msg))
                    print(f"[flaky] ✓ 回 ACK type={msg.get('type')} "
                          f"seq={msg.get('seq')}")
                except (json.JSONDecodeError, TypeError):
                    pass

            # ── 阶段 B：沉默 BAD_SECONDS 秒，期间收到报文也不回 ──
            print(f"[flaky] 进入沉默 {BAD_SECONDS}s（丢弃所有报文）")
            end_at = asyncio.get_event_loop().time() + BAD_SECONDS
            while asyncio.get_event_loop().time() < end_at:
                try:
                    # 用超时轮询：每秒试一次 recv，有报文就吃掉但不回
                    raw = await asyncio.wait_for(ws.recv(), timeout=1.0)
                    try:
                        msg = json.loads(raw)
                        print(f"[flaky] 沉默中丢弃 type={msg.get('type')} "
                              f"seq={msg.get('seq')}")
                    except (json.JSONDecodeError, TypeError):
                        pass
                except asyncio.TimeoutError:
                    pass  # 这一秒没报文，继续等
                except ConnectionClosed:
                    raise

    except ConnectionClosed:
        pass

    print(f"[flaky] 客户端已断开：{peer}")


async def main():
    async with serve(handler, HOST, PORT, ping_interval=None):
        print(f"[flaky] 启动 ws://{HOST}:{PORT}，模式："
              f"正常 {GOOD_BEATS} 条 → 沉默 {BAD_SECONDS}s 循环")
        await asyncio.Event().wait()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n[flaky] 已停止")
