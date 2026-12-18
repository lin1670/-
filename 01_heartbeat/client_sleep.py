"""客户端 V1：三线程结构 + JSON 协议 + 三态判定。

线程分工与 V3 的协程一一对应：
    sender_loop     ：出站空闲够久就补一拍心跳
    receiver_loop   ：收心跳回执，推进 ack 链并销账
    checker_loop    ：扫出等回执超时的报文，逐条记 miss

三个线程共享同一套判定对象；对象内部有锁，跨线程调用是安全的。
"""

import itertools
import json
import threading
import time

from websockets.exceptions import ConnectionClosed
from websockets.sync.client import connect

from config import CHECK_INTERVAL, CONNECT_URI, URI
from device_policy import DEFAULT_POLICY
from link_status import LinkStatusMachine, AwaitingAck

seq_counter = itertools.count(1)


class OutboundClock:
    """记录"最近一次出站成功"的时刻，供发送线程判断要不要补心跳。"""

    def __init__(self):
        self._last_outbound = None
        self.lock = threading.Lock()

    def mark(self):
        """任何报文发送成功后调用。"""
        with self.lock:
            self._last_outbound = time.monotonic()

    def idle_seconds(self):
        """距上次出站过去了多少秒；从未发过时返回无穷大。"""
        with self.lock:
            if self._last_outbound is None:
                return float("inf")
            return time.monotonic() - self._last_outbound


def sender_loop(ws, awaiting_ack, out_clock, policy, stop_event):
    """发送线程：每 CHECK_INTERVAL 看一次，出站空闲达到心跳周期就补一拍。"""
    while not stop_event.is_set():
        idle = out_clock.idle_seconds()

        if idle >= policy.heartbeat_interval_seconds:
            seq = next(seq_counter)

            try:
                ws.send(json.dumps(
                    {"type": "heartbeat", "seq": seq, "ts": time.time()}
                ))
            except ConnectionClosed:
                print("[sleep] 连接已断开，发送线程退出")
                stop_event.set()
                return

            awaiting_ack.mark_sent(seq)
            out_clock.mark()

            if idle == float("inf"):
                print(f"[sleep] 发送首拍心跳 seq={seq}")
            else:
                print(f"[sleep] 出站已空闲 {idle:.1f} 秒，发送心跳 seq={seq}")

        # 用 Event.wait 代替 sleep：主线程一置位就能立刻退出
        stop_event.wait(CHECK_INTERVAL)


def receiver_loop(ws, awaiting_ack, status, stop_event):
    """接收线程：收心跳回执。任何合法回执都算 ack，能对上 seq 就销账。"""
    while not stop_event.is_set():
        try:
            # 带超时的 recv：这一秒没消息就回头检查 stop_event
            raw = ws.recv(timeout=CHECK_INTERVAL)
        except TimeoutError:
            continue
        except ConnectionClosed:
            print("[sleep] 连接已关闭，接收线程退出")
            stop_event.set()
            return

        try:
            msg = json.loads(raw)
        except (json.JSONDecodeError, TypeError):
            print(f"[sleep] 收到非法 JSON：{raw!r}")
            continue

        if msg.get("type") != "heartbeat_ack":
            print(f"[sleep] 收到未知类型：{msg.get('type')}")
            continue

        ack_seq = msg.get("ack_seq")

        # 迟到/重复的回执对不上账，但同样证明对端还活着，所以先记 ack
        status.record_ack()

        if awaiting_ack.mark_acked(ack_seq):
            print(f"[sleep] 收到心跳回执 ack_seq={ack_seq}  "
                  f"✓ {status.describe_status()}")
        else:
            print(f"[sleep] 收到心跳回执 ack_seq={ack_seq}"
                  f"（迟到或重复，已计入 ack）")


def checker_loop(awaiting_ack, status, policy, stop_event):
    """检查线程：每 CHECK_INTERVAL 扫一次待确认表，每条过期报文记 1 次 miss。"""
    while not stop_event.is_set():
        stop_event.wait(CHECK_INTERVAL)

        expired = awaiting_ack.take_expired()
        for seq in expired:
            print(f"[sleep] 心跳 seq={seq} 超过 "
                  f"{policy.ack_timeout_seconds} 秒未确认")
            status.record_miss()
            print(f"[sleep] 记 1 次 miss  ✓ {status.describe_status()}")


def main():
    # 本阶段两端都用默认参数；后期改由注册结果下发
    policy = DEFAULT_POLICY

    status = LinkStatusMachine("服务端", policy)
    awaiting_ack = AwaitingAck(policy)
    out_clock = OutboundClock()
    stop_event = threading.Event()

    with connect(CONNECT_URI, ping_interval=None, proxy=None) as ws:
        print(f"[sleep] 已连接 {URI}")
        print(f"[sleep] 策略 device_id={policy.device_id} "
              f"heartbeat={policy.heartbeat_interval_seconds}s "
              f"ack_timeout={policy.ack_timeout_seconds}s")

        sender = threading.Thread(
            target=sender_loop,
            args=(ws, awaiting_ack, out_clock, policy, stop_event),
            name="sender",
            daemon=False,
        )

        receiver = threading.Thread(
            target=receiver_loop,
            args=(ws, awaiting_ack, status, stop_event),
            name="receiver",
            daemon=False,
        )

        checker = threading.Thread(
            target=checker_loop,
            args=(awaiting_ack, status, policy, stop_event),
            name="checker",
            daemon=False,
        )

        sender.start()
        receiver.start()
        checker.start()
        print("[sleep] 发送、接收、检查线程已启动；Ctrl+C 退出")

        try:
            stop_event.wait()
        except KeyboardInterrupt:
            print("\n[sleep] 手动退出")
        finally:
            stop_event.set()
            awaiting_ack.clear()
            sender.join(timeout=2)
            receiver.join(timeout=2)
            checker.join(timeout=2)
            print("[sleep] 所有线程已结束")


if __name__ == "__main__":
    main()
