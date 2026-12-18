"""客户端 V3：asyncio 三协程 + JSON 协议 + 三态判定。

三个协程各管一件事，名字直接说明"什么时候做什么"：
    send_heartbeat              ：出站空闲够久就补一拍心跳
    check_message_timeouts     ：扫出等回执超时的报文，逐条记 miss
    receive_acks               ：收心跳回执，推进 ack 链并销账

为什么心跳不是"每 30 秒无条件发"：
    ②会叠加业务报文，业务本身就在保活。若心跳无条件按周期发，
    就是一份重复流量。这里把"最近一次出站成功"记下来，
    只要 30 秒内出过任何报文，这一拍心跳就省掉；真空闲了再补。
    ①虽然没有业务，但保留同一套规则，②才好直接复用。

三态判定（阈值全部来自 policy）：
    一条报文发出后 ack_timeout_seconds 内没回执 → 记 1 次 miss
    1 次 miss → 不稳定；连续 misses_to_offline 次 → 离线
    收到任何合法回执 → 记 1 次 ack（迟到/重复的回执也算）
    1 次 ack → 不稳定；连续 acks_to_online 次 → 在线
"""

import asyncio
import itertools
import json
import time

from websockets.asyncio.client import connect
from websockets.exceptions import ConnectionClosed

from config import CHECK_INTERVAL, CONNECT_URI, URI
from device_policy import DEFAULT_POLICY
from link_status import LinkStatusMachine, AwaitingAck

# 全局自增 seq：本阶段只有心跳，②会再让业务共用同一条序列
seq_counter = itertools.count(1)


class OutboundClock:
    """记录"最近一次出站成功"的时刻，供心跳协程判断要不要补发。

    None 表示本次连接还没发过任何报文；用 None 而不是 0，
    是为了让"启动立即发首拍"这个语义清晰可见。
    """

    def __init__(self):
        self._last_outbound = None

    def mark(self):
        """任何报文发送成功后调用。"""
        self._last_outbound = time.monotonic()

    def idle_seconds(self):
        """距上次出站过去了多少秒；从未发过时返回无穷大。"""
        if self._last_outbound is None:
            return float("inf")
        return time.monotonic() - self._last_outbound


async def send_heartbeat(
    ws, awaiting_ack, out_clock, policy
):
    """协程一：每 CHECK_INTERVAL 醒一次，出站空闲达到心跳周期就补一拍。

    连接建立后 idle 为无穷大，所以第一轮就会发出首拍，不需要额外的启动分支。
    """
    while True:
        idle = out_clock.idle_seconds()

        if idle >= policy.heartbeat_interval_seconds:
            seq = next(seq_counter)

            try:
                await ws.send(
                    json.dumps({"type": "heartbeat", "seq": seq, "ts": time.time()})
                )
            except ConnectionClosed:
                print("[async] 连接已断开，停止发送心跳")
                return

            # 发送成功后再登记，避免"没发出去却记了一笔待确认"
            awaiting_ack.mark_sent(seq)
            out_clock.mark()

            if idle == float("inf"):
                print(f"[async] 发送首拍心跳 seq={seq}")
            else:
                print(f"[async] 出站已空闲 {idle:.1f} 秒，发送心跳 seq={seq}")

        await asyncio.sleep(CHECK_INTERVAL)


async def check_message_timeouts(awaiting_ack, status, policy):
    """协程二：每 CHECK_INTERVAL 扫一次待确认表，每条过期报文记 1 次 miss。"""
    while True:
        await asyncio.sleep(CHECK_INTERVAL)

        expired = awaiting_ack.take_expired()
        for seq in expired:
            print(f"[async] 心跳 seq={seq} 超过 "
                  f"{policy.ack_timeout_seconds} 秒未确认")
            status.record_miss()
            print(f"[async] 记 1 次 miss  ✓ {status.describe_status()}")


async def receive_acks(ws, awaiting_ack, status):
    """协程三：收心跳回执。任何合法回执都算 ack，能对上 seq 就销账。"""
    async for raw in ws:
        try:
            msg = json.loads(raw)
        except (json.JSONDecodeError, TypeError):
            print(f"[async] 收到非法 JSON：{raw!r}")
            continue

        if msg.get("type") != "heartbeat_ack":
            print(f"[async] 收到未知类型：{msg.get('type')}")
            continue

        ack_seq = msg.get("ack_seq")

        # 先记 ack 再做销账判断：
        # 迟到/重复的回执虽然对不上账，但它同样证明对端还活着。
        status.record_ack()

        if awaiting_ack.mark_acked(ack_seq):
            print(f"[async] 收到心跳回执 ack_seq={ack_seq}  "
                  f"✓ {status.describe_status()}")
        else:
            print(f"[async] 收到心跳回执 ack_seq={ack_seq}"
                  f"（迟到或重复，已计入 ack）")

    print("[async] 连接已关闭，接收协程退出")


async def main():
    # 本阶段两端都用默认参数；后期改由注册结果下发
    policy = DEFAULT_POLICY

    status = LinkStatusMachine("服务端", policy)
    awaiting_ack = AwaitingAck(policy)
    out_clock = OutboundClock()

    async with connect(CONNECT_URI, ping_interval=None, proxy=None) as ws:
        print(f"[async] 已连接 {URI}")
        print(f"[async] 策略 device_id={policy.device_id} "
              f"heartbeat={policy.heartbeat_interval_seconds}s "
              f"ack_timeout={policy.ack_timeout_seconds}s")

        tasks = [
            asyncio.create_task(send_heartbeat(ws, awaiting_ack, out_clock, policy)),
            asyncio.create_task(check_message_timeouts(awaiting_ack, status, policy)),
            asyncio.create_task(receive_acks(ws, awaiting_ack, status)),
        ]

        done, pending_tasks = await asyncio.wait(
            tasks,
            return_when=asyncio.FIRST_COMPLETED,
        )

        for task in pending_tasks:
            task.cancel()
        await asyncio.gather(*pending_tasks, return_exceptions=True)

        for task in done:
            task.result()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except (ConnectionClosed, KeyboardInterrupt):
        print("\n[async] 已退出")
