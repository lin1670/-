"""客户端：asyncio 五协程版 + 三态判定（业务为主、心跳兜底）。

五个协程各管一件事，名字直接说明"什么时候做什么"：
    send_heartbeat               ：出站空闲满 30 秒才补一拍心跳
    send_periodic_business       ：周期业务，约每 5 秒一条 business
    send_burst_business          ：非周期业务，随机 2~120 秒一条 business
    check_message_timeouts       ：扫出等回执超时的报文，逐条记 miss
    receive_acks                 ：收回执，推进 ack 链并销账

为什么心跳会被"抑制"：
    业务报文本身就在保活。一次业务发送成功后，出站空闲计时清零，
    心跳协程醒来发现"30 秒内出过报文"，这一拍就不用发。
    业务一停，空闲满 30 秒，心跳自动补位——不需要人工规定
    "心跳周期必须小于业务周期"，两个周期各由各自的需求决定。

三态判定（阈值全部来自 policy）：
    一条报文发出后 ack_timeout_seconds 内没回执 → 记 1 次 miss
    1 次 miss → 不稳定；连续 misses_to_offline 次 → 离线
    收到任何合法回执 → 记 1 次 ack（迟到/重复的回执也算）
    1 次 ack → 不稳定；连续 acks_to_online 次 → 在线

业务报文同样进 AwaitingAck：
    如果只有心跳进账本，心跳被抑制期间账本是空的，
    遇到"连得上但不回包"的服务端就一条 miss 都记不出来，三态会一直停在在线。
"""

import asyncio
import itertools
import json
import random
import time

from websockets.asyncio.client import connect
from websockets.exceptions import ConnectionClosed

from config import BUSINESS_INTERVAL, CHECK_INTERVAL, CONNECT_URI, URI
from device_policy import DEFAULT_POLICY
from link_status import LinkStatusMachine, AwaitingAck

BURST_MIN_INTERVAL = 2
BURST_MAX_INTERVAL = 120


class OutboundClock:
    """记录"最近一次出站成功"的时刻，心跳协程据此判断要不要补发。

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


def _build_business(seq, data):
    return json.dumps(
        {"type": "business", "seq": seq, "ts": time.time(), "data": data}
    )


async def _send_business(
    ws, seq_counter, out_clock, awaiting_ack, data
):
    """唯一的业务发送出口：取号 → 发送 → 刷新出站时钟 + 登记待确认。

    返回 True 表示发送成功，False 表示连接已断开（调用方应结束自己的循环）。
    """
    seq = next(seq_counter)

    try:
        await ws.send(_build_business(seq, data))
    except ConnectionClosed:
        print("[async] 连接已断开，停止发送业务数据")
        return False

    # 发送成功后才刷新：心跳协程醒来看到空闲不足 30 秒，就会跳过这一拍
    out_clock.mark()
    # 业务报文也要进账本，否则抑制期间客户端收不到 ack 也无从记账
    awaiting_ack.mark_sent(seq)
    print(f"[async] 发送业务 seq={seq} data={data}")
    return True


async def send_heartbeat(
    ws, seq_counter, out_clock, awaiting_ack, policy
):
    """协程一：兜底心跳。出站空闲满 heartbeat_interval_seconds 才发一拍。

    每 CHECK_INTERVAL 醒一次检查空闲时长；连接建立后 idle 为无穷大，
    所以第一轮就会发出首拍，不需要额外的启动分支。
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

            awaiting_ack.mark_sent(seq)
            out_clock.mark()

            if idle == float("inf"):
                print(f"[async] 发送首拍心跳 seq={seq}")
            else:
                print(f"[async] 出站已空闲 {idle:.1f} 秒，发送心跳 seq={seq}")

        await asyncio.sleep(CHECK_INTERVAL)


async def send_periodic_business(
    ws, seq_counter, out_clock, awaiting_ack
):
    """协程二：周期业务，约每 BUSINESS_INTERVAL 上报一条 business。"""
    while True:
        await asyncio.sleep(BUSINESS_INTERVAL)

        data = {
            "temp": round(random.uniform(35.0, 37.5), 1),
            "speed": random.randint(0, 120),
        }

        if not await _send_business(ws, seq_counter, out_clock, awaiting_ack, data):
            return


async def send_burst_business(
    ws, seq_counter, out_clock, awaiting_ack
):
    """协程三：非周期业务，随机间隔上报 business（模拟告警、状态突变等）。"""
    while True:
        await asyncio.sleep(
            random.uniform(BURST_MIN_INTERVAL, BURST_MAX_INTERVAL)
        )

        data = {
            "temp": round(random.uniform(35.0, 39.0), 1),
            "speed": random.randint(0, 180),
        }

        if not await _send_business(ws, seq_counter, out_clock, awaiting_ack, data):
            return


async def check_message_timeouts(awaiting_ack, status, policy):
    """协程四：每 CHECK_INTERVAL 扫一次待确认表，每条过期报文记 1 次 miss。"""
    while True:
        await asyncio.sleep(CHECK_INTERVAL)

        expired = awaiting_ack.take_expired()
        for seq in expired:
            print(f"[async] 报文 seq={seq} 超过 "
                  f"{policy.ack_timeout_seconds} 秒未确认")
            status.record_miss()
            print(f"[async] 记 1 次 miss  ✓ {status.describe_status()}")


async def receive_acks(ws, awaiting_ack, status):
    """协程五：收回执。任何合法回执都算 ack，能对上 seq 就销账。"""
    async for raw in ws:
        try:
            msg = json.loads(raw)
        except (json.JSONDecodeError, TypeError):
            print(f"[async] 收到非法 JSON：{raw!r}")
            continue

        msg_type = msg.get("type")

        if msg_type not in ("heartbeat_ack", "business_ack"):
            print(f"[async] 收到未知类型：{msg_type}")
            continue

        ack_seq = msg.get("ack_seq")

        # 先记 ack 再做销账判断：
        # 迟到/重复的回执虽然对不上账，但它同样证明对端还活着。
        status.record_ack()

        if awaiting_ack.mark_acked(ack_seq):
            print(f"[async] 收到 {msg_type} ack_seq={ack_seq}  "
                  f"✓ {status.describe_status()}")
        else:
            print(f"[async] 收到 {msg_type} ack_seq={ack_seq}"
                  f"（迟到或重复，已计入 ack）")

    print("[async] 连接已关闭，接收协程退出")


async def main():
    policy = DEFAULT_POLICY

    status = LinkStatusMachine("服务端", policy)
    awaiting_ack = AwaitingAck(policy)
    out_clock = OutboundClock()
    seq_counter = itertools.count(1)

    print(f"[async] 策略 device_id={policy.device_id} "
          f"heartbeat={policy.heartbeat_interval_seconds}s "
          f"ack_timeout={policy.ack_timeout_seconds}s")
    print(f"[async] 业务节奏：周期 {BUSINESS_INTERVAL}s、"
          f"突发 {BURST_MIN_INTERVAL}~{BURST_MAX_INTERVAL}s；"
          f"出站空闲满 {policy.heartbeat_interval_seconds}s 才补心跳")

    async with connect(CONNECT_URI, ping_interval=None, proxy=None) as ws:
        print(f"[async] 已连接 {URI}")

        tasks = [
            asyncio.create_task(
                send_heartbeat(ws, seq_counter, out_clock, awaiting_ack, policy)),
            asyncio.create_task(
                send_periodic_business(ws, seq_counter, out_clock, awaiting_ack)),
            asyncio.create_task(
                send_burst_business(ws, seq_counter, out_clock, awaiting_ack)),
            asyncio.create_task(
                check_message_timeouts(awaiting_ack, status, policy)),
            asyncio.create_task(
                receive_acks(ws, awaiting_ack, status)),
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
