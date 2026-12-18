"""第一阶段服务端：Sanic + JSON 协议 + 在线/不稳定/离线三态。

协议：
  客户端 → 服务端：{"type":"heartbeat","seq":<int>}
  服务端 → 客户端：{"type":"heartbeat_ack","ack_seq":<int>}

服务端侧三态判定（阈值全部来自注入的 DevicePolicy）：
  - 收到任何入站消息 → mark_seen() 重置静默窗口；同时 record_ack()
  - 静默超过 heartbeat + ack（默认 32 秒）→ 记第 1 次 miss（在线→不稳定）
  - 之后每 heartbeat（默认 30 秒）→ 追加 1 次 miss
  - 累计 misses_to_offline 次 → 离线
  - 再次收到入站消息 → ack 链推进（离线→不稳定，连续 acks_to_online 次→在线）

本期不做注册：设备标识随连接地址传入，resolve_policy(device_id) 统一返回默认策略，
期末换成按 device_id 查设备档案即可。

关键坑（和旧版相同）：
  1. app.config.WEBSOCKET_PING_INTERVAL = None  ← 关底层 ping
  2. 断开日志写在 finally 的 await 之前         ← 避免 CancelledError 跳过
"""

import asyncio
import json

from sanic import Sanic
from sanic.exceptions import WebsocketClosed
from websockets.exceptions import ConnectionClosed

from config import CHECK_INTERVAL, HOST, PORT
from device_policy import DEFAULT_POLICY
from link_status import InboundSilenceMonitor, LinkStatusMachine

app = Sanic("heartbeat_server")

# 关闭底层自动 ping（默认 20 秒）；否则自建判定失去意义
app.config.WEBSOCKET_PING_INTERVAL = None


async def check_client_silence(monitor):
    """后台检查协程：每秒让 InboundSilenceMonitor 检查静默时长。"""
    while True:
        await asyncio.sleep(CHECK_INTERVAL)
        monitor.check_silence_duration()


def resolve_policy(device_id):
    """本期统一返回默认策略；期末按 device_id 查设备档案。"""
    return DEFAULT_POLICY


@app.websocket("/ws")
async def handler(request, ws):
    """每个客户端连接都会进入这个协程。"""
    peer = request.ip
    print(f"[sanic] 客户端已连接：{peer}")

    # 设备标识随连接地址传入；本期所有设备共用默认策略
    policy = resolve_policy(request.args.get("device_id"))

    # 每个连接一套独立的判定对象
    status = LinkStatusMachine(f"客户端{peer}", policy)
    monitor = InboundSilenceMonitor(status, policy)

    # 每连接一个检查协程
    checker = asyncio.create_task(check_client_silence(monitor))

    try:
        while True:
            # 阻塞等下一条完整消息
            raw = await ws.recv()

            # 入站任何消息都说明对端还活着：
            # 先重置静默窗口、记一次 ack，再去解析内容。
            monitor.mark_seen()
            status.record_ack()

            # 尝试解析 JSON；解析失败只记日志，不影响上面的可达性判定
            try:
                msg = json.loads(raw)
            except (json.JSONDecodeError, TypeError):
                print(f"[sanic] 收到非法 JSON：{raw!r}")
                continue

            msg_type = msg.get("type")

            if msg_type == "heartbeat":
                seq = msg.get("seq")
                print(f"[sanic] 收到心跳 seq={seq}")
                # 回精确匹配的 ack
                ack = json.dumps({"type": "heartbeat_ack", "ack_seq": seq})
                await ws.send(ack)
            else:
                print(f"[sanic] 收到未知类型：{msg_type}")

    except (ConnectionClosed, WebsocketClosed):
        pass
    finally:
        checker.cancel()
        # 断开日志必须在 await 之前（原因见旧版注释）
        print(f"[sanic] 客户端已断开：{peer}  "
              f"最终状态={status.state}")
        await asyncio.gather(checker, return_exceptions=True)


if __name__ == "__main__":
    print(f"[sanic] 启动 ws://{HOST}:{PORT}/ws  (三态版)")

    try:
        app.run(
            host=HOST,
            port=PORT,
            single_process=True,
            access_log=False,
            motd=False,
        )
    except KeyboardInterrupt:
        print("\n[sanic] 已停止")
