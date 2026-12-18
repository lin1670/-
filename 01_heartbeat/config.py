"""第一阶段公共配置：只保留传输 / 循环常量。

判定策略（heartbeat_interval_seconds / ack_timeout_seconds / 两个连续次数阈值）
不放在这里，统一由 device_policy.DevicePolicy 注入（见 device_policy.py），
避免"配置里还藏着一份判定参数"这类第二个真相源。
"""

# ── 网络层 ──────────────────────────────────────────────────────
HOST = "127.0.0.1"
PORT = 8888
URI = f"ws://{HOST}:{PORT}/ws"

# 连接时带上设备标识，服务端据此取这台设备的判定参数。
# URI 只用于日志展示，因此日志里看到的仍是 /ws，不带查询串。
DEVICE_ID = "demo-device"
CONNECT_URI = f"{URI}?device_id={DEVICE_ID}"

# ── 本地检查节奏 ───────────────────────────────────────────────
# 发送协程按它决定"多久看一次要不要补心跳"，
# 检查协程按它决定"多久扫一次过期报文"。
# 它只是循环节奏，不是链路判定阈值。
CHECK_INTERVAL = 1
