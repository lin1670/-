"""三态版 dummy_client（业务版）：验证"服务端判客户端 在线→不稳定→离线→恢复"。

时间线（默认策略：30s 一拍 / 2s 回执窗口 / 32s 首窗）：
  1. 正常发 2 次 JSON 心跳
  2. 沉默 100 秒（保持连接）
  3. 恢复阶段只发 3 条 business、不发心跳
     → 证明业务报文同样能让服务端走完恢复链

服务端预期（以最后一次正常心跳为起点）：
  +32s → 在线→不稳定
  +62s → 第 2 次 miss（仍不稳定）
  +92s → 不稳定→离线
  恢复后 → 离线→不稳定，累计 3 次 ack → 在线
"""

import asyncio
import json
import time

from websockets.asyncio.client import connect

from config import CONNECT_URI, URI
from device_policy import DEFAULT_POLICY

SILENCE_SECONDS = 100


def heartbeat(seq):
    return json.dumps({"type": "heartbeat", "seq": seq, "ts": time.time()})


def business(seq, data):
    return json.dumps(
        {"type": "business", "seq": seq, "ts": time.time(), "data": data}
    )


async def main():
    beat = DEFAULT_POLICY.heartbeat_interval_seconds

    async with connect(CONNECT_URI, ping_interval=None, proxy=None) as ws:
        print(f"[dummy_client] 已连接 {URI}")

        # 阶段 A：正常发 2 次 JSON 心跳
        for i in range(2):
            seq = i + 1
            await ws.send(heartbeat(seq))
            print(f"[dummy_client] 正常发送第 {i + 1} 次心跳 seq={seq}")

            if i < 1:
                await asyncio.sleep(beat)

        # 阶段 B：沉默 SILENCE_SECONDS 秒，连接不断
        print(f"[dummy_client] 停止发送 {SILENCE_SECONDS} 秒（连接保持）")
        await asyncio.sleep(SILENCE_SECONDS)

        # 阶段 C：恢复，发够连续 ack 次数（只发业务数据，不发心跳）
        for i in range(DEFAULT_POLICY.acks_to_online):
            seq = 100 + i
            data = {"temp": 36.5, "speed": 0}
            await ws.send(business(seq, data))
            print(f"[dummy_client] 恢复发送业务 seq={seq}（不发心跳）")

            if i < DEFAULT_POLICY.acks_to_online - 1:
                await asyncio.sleep(beat)

        print("[dummy_client] 测试结束，主动断开")


if __name__ == "__main__":
    asyncio.run(main())
