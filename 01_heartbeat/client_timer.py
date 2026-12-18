"""客户端 V2：Timer 驱动发送 + JSON 协议 + 三态判定。

和 V1 的差别只在发送侧：V1 用"睡一会儿再看"，V2 用一次性 Timer 反复重挂。
    HeartbeatTimer ：每次触发先看空闲时长，需要就补心跳，再挂下一个 Timer
    receiver_loop  ：收心跳回执，推进 ack 链并销账
    checker_loop    ：扫出等回执超时的报文，逐条记 miss

Timer 是一次性的，回调末尾必须重挂，否则只发一次就停了。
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
    """记录"最近一次出站成功"的时刻，供 Timer 回调判断要不要补心跳。"""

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


class HeartbeatTimer:
    """Timer 驱动的"空闲补拍"发送器。

    为什么不是固定 30 秒的 Timer：
        Timer 一旦按心跳周期挂上，就没法在业务报文发出后"跳过这一拍"。
        所以这里让 Timer 每 CHECK_INTERVAL 触发一次，触发时再看空闲时长。
    """

    def __init__(self, ws, awaiting_ack, out_clock, policy, stop_event):
        self.ws = ws
        self.awaiting_ack = awaiting_ack
        self.out_clock = out_clock
        self.policy = policy
        self.stop_event = stop_event
        self._timer = None
        self._lock = threading.Lock()

    def start(self):
        # delay=0：连接建立后立刻检查一次，保证首拍不延迟
        self._arm(delay=0)

    def _arm(self, delay):
        timer = threading.Timer(delay, self._tick)
        timer.daemon = True
        with self._lock:
            self._timer = timer
        timer.start()

    def _tick(self):
        if self.stop_event.is_set():
            return

        idle = self.out_clock.idle_seconds()

        if idle >= self.policy.heartbeat_interval_seconds:
            seq = next(seq_counter)

            try:
                self.ws.send(json.dumps(
                    {"type": "heartbeat", "seq": seq, "ts": time.time()}
                ))
            except ConnectionClosed:
                print("[timer] 连接已断开，停止发送")
                self.stop_event.set()
                return

            self.awaiting_ack.mark_sent(seq)
            self.out_clock.mark()

            if idle == float("inf"):
                print(f"[timer] 发送首拍心跳 seq={seq}")
            else:
                print(f"[timer] 出站已空闲 {idle:.1f} 秒，发送心跳 seq={seq}")

        if not self.stop_event.is_set():
            self._arm(CHECK_INTERVAL)

    def cancel(self):
        with self._lock:
            if self._timer is not None:
                self._timer.cancel()
                self._timer = None


def receiver_loop(ws, awaiting_ack, status, stop_event):
    """接收线程：收心跳回执。任何合法回执都算 ack，能对上 seq 就销账。"""
    while not stop_event.is_set():
        try:
            raw = ws.recv(timeout=CHECK_INTERVAL)
        except TimeoutError:
            continue
        except ConnectionClosed:
            print("[timer] 连接已关闭，接收线程退出")
            stop_event.set()
            return

        try:
            msg = json.loads(raw)
        except (json.JSONDecodeError, TypeError):
            print(f"[timer] 收到非法 JSON：{raw!r}")
            continue

        if msg.get("type") != "heartbeat_ack":
            print(f"[timer] 收到未知类型：{msg.get('type')}")
            continue

        ack_seq = msg.get("ack_seq")
        status.record_ack()

        if awaiting_ack.mark_acked(ack_seq):
            print(f"[timer] 收到心跳回执 ack_seq={ack_seq}  "
                  f"✓ {status.describe_status()}")
        else:
            print(f"[timer] 收到心跳回执 ack_seq={ack_seq}"
                  f"（迟到或重复，已计入 ack）")


def checker_loop(awaiting_ack, status, policy, stop_event):
    """检查线程：每 CHECK_INTERVAL 扫一次待确认表，每条过期报文记 1 次 miss。"""
    while not stop_event.is_set():
        stop_event.wait(CHECK_INTERVAL)

        expired = awaiting_ack.take_expired()
        for seq in expired:
            print(f"[timer] 心跳 seq={seq} 超过 "
                  f"{policy.ack_timeout_seconds} 秒未确认")
            status.record_miss()
            print(f"[timer] 记 1 次 miss  ✓ {status.describe_status()}")


def main():
    # 本阶段两端都用默认参数；后期改由注册结果下发
    policy = DEFAULT_POLICY

    status = LinkStatusMachine("服务端", policy)
    awaiting_ack = AwaitingAck(policy)
    out_clock = OutboundClock()
    stop_event = threading.Event()

    with connect(CONNECT_URI, ping_interval=None, proxy=None) as ws:
        print(f"[timer] 已连接 {URI}")
        print(f"[timer] 策略 device_id={policy.device_id} "
              f"heartbeat={policy.heartbeat_interval_seconds}s "
              f"ack_timeout={policy.ack_timeout_seconds}s")

        sender = HeartbeatTimer(ws, awaiting_ack, out_clock, policy, stop_event)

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
        print("[timer] Timer、接收、检查线程已启动；Ctrl+C 退出")

        try:
            stop_event.wait()
        except KeyboardInterrupt:
            print("\n[timer] 手动退出")
        finally:
            stop_event.set()
            awaiting_ack.clear()
            sender.cancel()
            receiver.join(timeout=2)
            checker.join(timeout=2)
            print("[timer] 所有组件已结束")


if __name__ == "__main__":
    main()
