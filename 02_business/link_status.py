"""链路状态：三态状态机 + 待确认报文表 + 服务端入站静默监控。

所有阈值来自注入的 DevicePolicy，本文件不读 config、不碰数据获取。

三态迁移（客户端、服务端共用同一个 LinkStatusMachine）：
  在线   ──(1 次 miss)──→ 不稳定
  不稳定 ──(连续 misses_to_offline 次 miss)──→ 离线
  离线   ──(1 次 ack)──→ 不稳定
  不稳定 ──(连续 acks_to_online 次 ack)──→ 在线

miss / ack 的方向：
  miss = 我方发出的报文等回执超时（"我发出去的，对方没给回"）
  ack  = 对端给了回执 / 服务端看到任何入站（"对方还活着"）

不稳定/离线只改状态和打印，不改变任何发送行为。
"""

import threading
import time


# ──────────────────────────────────────────────────────────────
# LinkStatusMachine：三态状态机
# ──────────────────────────────────────────────────────────────

class LinkStatusMachine:
    """在线 / 不稳定 / 离线 三态状态机。

    miss 和 ack 各自维护一条"连续计数"，任何一条到达阈值就推进状态；
    反向事件会把对方计数清零，保证"连续"二字的语义。
    """

    ONLINE = "在线"
    UNSTABLE = "不稳定"
    OFFLINE = "离线"

    def __init__(self, peer, policy):
        self.peer = peer              # 对端 / 远端（WebSocket 连接的另一端）
        self.policy = policy
        self.state = self.ONLINE
        self.miss_count = 0           # 连续 miss 计数
        self.ack_count = 0            # 连续 ack 计数
        self.lock = threading.Lock()

    def record_miss(self):
        """我方一条报文等回执超时 → 推进 miss 链。"""
        with self.lock:
            self.miss_count += 1
            # 出现了 miss，"连续 ack"就断了
            self.ack_count = 0

            if self.state == self.ONLINE:
                self.state = self.UNSTABLE
                print(f"[三态] {self.peer}: 在线 → 不稳定")
            elif (self.state == self.UNSTABLE
                  and self.miss_count >= self.policy.misses_to_offline):
                self.state = self.OFFLINE
                print(f"[三态] {self.peer}: 不稳定 → 离线 "
                      f"(连续 {self.miss_count} 次 miss)")

    def record_ack(self):
        """收到对端一次 ack → 推进 ack 链。"""
        with self.lock:
            self.ack_count += 1
            # 收到了 ack，"连续 miss"就断了
            self.miss_count = 0

            if self.state == self.OFFLINE:
                self.state = self.UNSTABLE
                print(f"[三态] {self.peer}: 离线 → 不稳定")
            elif (self.state == self.UNSTABLE
                  and self.ack_count >= self.policy.acks_to_online):
                self.state = self.ONLINE
                print(f"[三态] {self.peer}: 不稳定 → 在线 "
                      f"(连续 {self.ack_count} 次 ack)")

    @property
    def is_available(self):
        """对外二值可达性：在线/不稳定 = True，离线 = False。"""
        return self.state != self.OFFLINE

    def describe_status(self):
        """日志用的状态摘要。"""
        with self.lock:
            return (f"[{self.peer}] 状态={self.state} "
                    f"连续 miss={self.miss_count} "
                    f"连续 ack={self.ack_count}")


# ──────────────────────────────────────────────────────────────
# AwaitingAck：客户端侧待确认报文表
# ──────────────────────────────────────────────────────────────

class AwaitingAck:
    """等待 ack 的报文集合：记录"已发出、还没收到回执"的报文，按 seq 精确销账。

    客户端发出任何报文（心跳或业务）都 mark_sent(seq)；收到 ack 就 mark_acked(seq)。
    超过 ack_timeout_seconds 还没销账的，由 take_expired() 取出。
    """

    def __init__(self, policy):
        self.policy = policy
        # seq → 发送时刻（monotonic，不受系统对时跳变影响）
        self._sent_at = {}
        self.lock = threading.Lock()

    def mark_sent(self, seq):
        """报文发出后登记一条待确认。"""
        with self.lock:
            self._sent_at[seq] = time.monotonic()

    def mark_acked(self, seq):
        """收到 ack：能对上就销账并返回 True，对不上（迟到/重复）返回 False。"""
        with self.lock:
            if seq in self._sent_at:
                del self._sent_at[seq]
                return True
            return False

    def take_expired(self):
        """取出并删除所有已超过 ack_timeout_seconds 的 seq，返回列表。"""
        now = time.monotonic()
        expired = []

        with self.lock:
            for seq, sent_at in list(self._sent_at.items()):
                if now - sent_at > self.policy.ack_timeout_seconds:
                    expired.append(seq)
                    del self._sent_at[seq]

        return expired

    def clear(self):
        """连接断开时清空，避免残留的旧账在重连后误判。"""
        with self.lock:
            self._sent_at.clear()


# ──────────────────────────────────────────────────────────────
# InboundSilenceMonitor：服务端侧入站静默监控
# ──────────────────────────────────────────────────────────────

class InboundSilenceMonitor:
    """服务端不发心跳，靠"距上次 mark_seen 多久"来近似判断。

    首窗 = heartbeat + ack（默认 32 秒），覆盖"一个心跳周期 + 一次回执在途"；
    正常心跳卡在周期边界时不会被提前误判。
    之后按心跳周期（30 秒）继续推进，每次触发一次 record_miss()。

    默认策略下的服务端判死时间线（连接建立后一直无入站）：
        32s  → 在线 → 不稳定
        62s  → 第 2 次 miss（仍不稳定）
        92s  → 第 3 次 miss → 离线
    """

    def __init__(self, status, policy):
        self.status = status
        self.policy = policy
        now = time.monotonic()
        self._next_miss_at = now + (
            policy.heartbeat_interval_seconds + policy.ack_timeout_seconds
        )
        self.lock = threading.Lock()

    def mark_seen(self):
        """看到任何入站消息：重新开始计算静默窗口。"""
        with self.lock:
            now = time.monotonic()
            self._next_miss_at = now + (
                self.policy.heartbeat_interval_seconds
                + self.policy.ack_timeout_seconds
            )

    def check_silence_duration(self):
        """每秒调用一次；到了该记 miss 的时刻就触发一次，返回是否触发了。"""
        with self.lock:
            now = time.monotonic()
            if now < self._next_miss_at:
                return False

            self._next_miss_at = now + self.policy.heartbeat_interval_seconds
            self.status.record_miss()
            return True
