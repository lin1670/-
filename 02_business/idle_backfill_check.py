"""补充验证脚本：业务发送停止后，心跳在出站空闲满一个周期时自动补位。

设计意图：
    02 的客户端里周期业务每 5 秒一条，出站几乎不空闲，心跳始终被抑制，
    因此"业务停止后由心跳补位"这条设计在常规运行里观察不到。
    本脚本按原模块的公开函数重新编排一次运行，用于补上这段验证：

        0~20 秒：每 5 秒发送一条业务报文（与 02 的周期业务一致）
        20 秒后：停止业务，只保留心跳、收包与检查三条协程

预期：业务停止后出站空闲满一个心跳周期（默认 30 秒）时补发一拍心跳。
本脚本不修改任何原模块，只导入其函数重新组合。
"""

import asyncio
import itertools

from websockets.asyncio.client import connect

from client_async import (
    OutboundClock,
    _send_business,
    check_message_timeouts,
    receive_acks,
    send_heartbeat,
)
from config import CONNECT_URI, URI
from device_policy import DEFAULT_POLICY
from link_status import AwaitingAck, LinkStatusMachine

BUSINESS_SECONDS = 20
BUSINESS_GAP = 5


async def send_business_for_duration(ws, seq_counter, out_clock, awaiting_ack):
    """在限定时间内按固定间隔发送业务报文，时间到即停止。"""
    rounds = BUSINESS_SECONDS // BUSINESS_GAP
    for index in range(rounds):
        await asyncio.sleep(BUSINESS_GAP)
        data = {"temp": 36.5, "speed": 0}
        if not await _send_business(ws, seq_counter, out_clock, awaiting_ack, data):
            return
    print(f"[补位验证] 业务已发送 {rounds} 条，停止业务，"
          f"开始观察心跳何时补位")


async def main():
    policy = DEFAULT_POLICY

    status = LinkStatusMachine("服务端", policy)
    awaiting_ack = AwaitingAck(policy)
    out_clock = OutboundClock()
    seq_counter = itertools.count(1)

    print(f"[补位验证] 心跳周期 {policy.heartbeat_interval_seconds}s，"
          f"业务间隔 {BUSINESS_GAP}s，业务持续时间 {BUSINESS_SECONDS}s")

    async with connect(CONNECT_URI, ping_interval=None, proxy=None) as ws:
        print(f"[补位验证] 已连接 {URI}")

        tasks = [
            asyncio.create_task(
                send_heartbeat(ws, seq_counter, out_clock, awaiting_ack, policy)),
            asyncio.create_task(
                send_business_for_duration(
                    ws, seq_counter, out_clock, awaiting_ack)),
            asyncio.create_task(
                check_message_timeouts(awaiting_ack, status, policy)),
            asyncio.create_task(
                receive_acks(ws, awaiting_ack, status)),
        ]

        # 业务协程结束不代表本次运行结束，因此只在收包协程结束时收尾
        receiver = tasks[3]
        await asyncio.wait([receiver], return_when=asyncio.FIRST_COMPLETED)

        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n[补位验证] 已退出")
