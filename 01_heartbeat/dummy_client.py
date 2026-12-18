"""三态版 dummy_client：验证"服务端判客户端 在线→不稳定→离线→恢复"。

时间线（默认策略：30s 一拍 / 2s 回执窗口 / 32s 首窗）：
  1. 正常发 2 次 JSON 心跳
  2. 沉默 100 秒（保持连接）
  3. 恢复发 3 次心跳（凑够连续 acks_to_online 次）

服务端预期（以最后一次正常心跳为起点）：
  +32s → 在线→不稳定
  +62s → 第 2 次 miss（仍不稳定）
  +92s → 不稳定→离线
  恢复后 → 离线→不稳定，累计 3 次 ack → 在线

为什么不能直接 Ctrl+C 杀客户端？
杀进程会让 TCP 连接断开，服务端走的是"连接断开"分支，
根本轮不到"静默超时"判定。所以必须用这个"沉默但不断连"的测试桩。
"""

import asyncio
import json

from websockets.asyncio.client import connect

from config import CONNECT_URI, URI
from device_policy import DEFAULT_POLICY

# 静默时长要跨过服务端判离线的时间点（约 92 秒），取 100 秒留余量
SILENCE_SECONDS = 100


def heartbeat(seq):
    return json.dumps({"type": "heartbeat", "seq": seq})


async def main():
    beat = DEFAULT_POLICY.heartbeat_interval_seconds

    async with connect(CONNECT_URI, ping_interval=None, proxy=None) as ws:
        print(f"[dummy_client] 已连接 {URI}")

        # 阶段 A：正常发 2 次 JSON 心跳
        for i in range(2):
            seq = i + 1
            await ws.send(heartbeat(seq))
            print(f"[dummy_client] 正常发送第 {i + 1} 次心跳 seq={seq}")

            # 只在两拍之间等待；最后一拍后立刻进入沉默
            if i < 1:
                await asyncio.sleep(beat)

        # 阶段 B：沉默 SILENCE_SECONDS 秒，连接不断
        print(f"[dummy_client] 停止发送 {SILENCE_SECONDS} 秒（连接保持）")
        await asyncio.sleep(SILENCE_SECONDS)

        # 阶段 C：恢复，发够连续 ack 次数
        for i in range(DEFAULT_POLICY.acks_to_online):
            seq = 100 + i
            await ws.send(heartbeat(seq))
            print(f"[dummy_client] 恢复发送第 {i + 1} 次心跳 seq={seq}")

            if i < DEFAULT_POLICY.acks_to_online - 1:
                await asyncio.sleep(beat)

        print("[dummy_client] 测试结束，主动断开")


if __name__ == "__main__":
    asyncio.run(main())
