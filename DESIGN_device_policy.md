# 设备策略与握手设计（周期性心跳三态）

> 本文件记录"按设备策略判定链路三态"的设计结论。
> **当前里程碑只做周期性心跳**；策略参数视为"已经取到"，心跳代码不掺数据库获取逻辑。

---

## 1. 目标与边界

### 1.1 目标
- 服务端对不同 ECU 使用**同一套判定逻辑**，但允许**不同的参数**（按设备）。
- 周期性心跳的发送节奏、判死阈值，都由设备策略提供，应用层"套参数"即可。

### 1.2 强制边界（重要）
- **心跳模块只接收"已解析好的策略对象"**，不 import 任何数据库客户端、不写 SQL。
- 策略从哪里来（MySQL / 配置 / 硬编码默认值）是**注入点**，放在心跳模块之外。
- 好处：心跳逻辑可单测、可复用到 04 业务阶段，不受数据来源变化影响。

```
     ┌─────────────┐   注入 DevicePolicy   ┌──────────────────┐
     │  策略来源    │ ───────────────────▶ │  心跳模块(客户端/  │
     │ DB/配置/默认 │                      │  服务端) 只用策略  │
     └─────────────┘                      └──────────────────┘
```

---

## 2. 握手报文

连接建立后，客户端第一条消息必须是注册；服务端查表拿到策略后下发。

### 2.1 客户端 → 服务端：注册
```json
{"type": "register", "device_id": "ecu-brake-001"}
```

### 2.2 服务端 → 客户端：注册成功（携带策略）
```json
{
  "type": "register_ack",
  "device_id": "ecu-brake-001",
  "heartbeat_interval_seconds": 2,
  "ack_timeout_seconds": 1,
  "misses_to_offline": 5,
  "acks_to_online": 3
}
```

### 2.3 服务端 → 客户端：注册失败
```json
{"type": "register_nack", "reason": "unknown_device"}
```
`reason` 仅三个值：`unknown_device` / `disabled` / `bad_request`。

### 2.4 周期心跳（沿用现有，不新增字段）
```json
{"type": "heartbeat", "seq": 1}
{"type": "heartbeat_ack", "ack_seq": 1}
```

> 客户端必须**收到 `register_ack` 之后**才开始按 `heartbeat_interval_seconds` 发心跳。

---

## 3. 设备表结构（单表，4 个策略字段）

一张 `ecu_device`，策略挂在行上，不做"类型表 + 设备表"两级关联。

| 字段 | 类型 | 含义 | 谁用 |
|---|---|---|---|
| `device_id` | VARCHAR(64) PK | 设备唯一标识，客户端注册时报这个 | 两端 |
| `device_type` | VARCHAR(32) | 仅用于分组/展示，**不参与判定** | 管理 |
| `heartbeat_interval_seconds` | SMALLINT UNSIGNED | 设备多久发一拍（秒），也是服务端后续补记超时的节奏 | 两端 |
| `ack_timeout_seconds` | SMALLINT UNSIGNED | 单条报文等回执的窗口（秒）；服务端首窗另加一个心跳周期 | 两端 |
| `misses_to_offline` | TINYINT UNSIGNED | 连续超时几次 → 离线 | 两端 |
| `acks_to_online` | TINYINT UNSIGNED | 连续收到几次响应 → 在线 | 两端 |
| `enabled` | TINYINT(1) | 禁用设备不接注册 | 管理 |
| `created_at` | DATETIME | 管理字段 | 管理 |
| `updated_at` | DATETIME | 管理字段 | 管理 |

### 3.1 判死时间（派生，不单独存）
```
客户端：ack_timeout_seconds + (misses_to_offline - 1) × heartbeat_interval_seconds
服务端：(heartbeat_interval_seconds + ack_timeout_seconds)
        + (misses_to_offline - 1) × heartbeat_interval_seconds
```
服务端多一个 `heartbeat_interval_seconds`：首窗要覆盖"一个心跳周期 + 一次回执在途"。

### 3.2 示例行
| device_id | device_type | heartbeat | ack_timeout | 超时次数 | 响应次数 | 服务端判死 |
|---|---|---|---|---|---|---|
| ecu-brake-001 | brake | 2 | 1 | 5 | 3 | 3 + 4×2 = 11s |
| ecu-battery-007 | battery | 30 | 2 | 3 | 2 | 32 + 2×30 = 92s |
| ecu-camera-013 | camera | 5 | 1 | 4 | 3 | 6 + 3×5 = 21s |
| demo-device | demo | 30 | 2 | 3 | 3 | 32 + 2×30 = 92s |

### 3.3 刻意不加的字段
- **不存"判死秒数"**：由上面的公式派生，避免两个真相源。
- **不存 `suspect_misses`**：三态"不稳定"入口固定为"第 1 次超时"；真要放开再加列，默认 1。
- **不存 jitter**：抖动容忍在代码里做一个小常数，不进表。

### 3.4 命名统一
把现有代码里的常量与表字段对齐，避免同一含义两个名字：

| 现代码常量 | 策略字段 | 含义 |
|---|---|---|
| `HEARTBEAT_INTERVAL` | `heartbeat_interval_seconds` | 多久发一拍 |
| `TIMEOUT` | `ack_timeout_seconds` | 单条报文等回执的窗口 |
| `MISSES_TO_OFFLINE` | `misses_to_offline` | 达到离线所需连续 miss 次数 |
| `ACKS_TO_ONLINE` | `acks_to_online` | 达到在线所需连续 ack 次数 |

### 3.5 参数约束
`0 < ack_timeout_seconds < heartbeat_interval_seconds`。
上一拍必须在下一拍发出之前就能得出结论，否则待确认会永远堆积。
建表默认值与 `DevicePolicy.__post_init__` 都校验这一条。

---

## 4. 参数注入接口（纯数据结构，不含 DB）

心跳模块只依赖下面这个结构，来源它不关心。

```python
# device_policy.py —— 只定义数据结构，不做任何数据获取
from dataclasses import dataclass

@dataclass(frozen=True)
class DevicePolicy:
    device_id: str
    heartbeat_interval_seconds: int      # 多久发一拍（秒）
    ack_timeout_seconds: int             # 单条报文等回执的窗口（秒）
    misses_to_offline: int      # 达到离线所需连续 miss 次数
    acks_to_online: int         # 达到在线所需连续 ack 次数

DEFAULT_POLICY = DevicePolicy(
    device_id="demo-device",
    heartbeat_interval_seconds=30,
    ack_timeout_seconds=2,
    misses_to_offline=3,
    acks_to_online=3,
)   # → 客户端 2s/62s，服务端 32s/62s/92s
```

- 心跳模块的函数签名接收 `policy: DevicePolicy`，**不接收 device_id 去查库**。
- 真实取数逻辑（DB / 配置中心）以后放在 `resolve_policy(device_id)` 里，由外层调用后注入；
  本阶段直接用 `DEFAULT_POLICY` 或写死的字面量。

---

## 5. 服务端设计模式（三段式）

**每个连接一条独立上下文，策略在注册时解析一次，之后全程复用。** 不做全局单例，也不每拍查库。

```
async def handler(ws):
    # ① 注册阶段：还没有策略，用固定 REGISTER_TIMEOUT 兜底
    device_id = await wait_register(ws, timeout=REGISTER_TIMEOUT)

    # ② 取策略（唯一一次；本阶段可直接给 DEFAULT_POLICY / 字面量）
    policy = resolve_policy(device_id)          # 注入点，不含在心跳模块内
    if policy is None:
        await ws.send(register_nack("unknown_device")); return

    # ③ 下发策略
    await ws.send(register_ack(policy))

    # ④ 从"发完 ack 的这一刻"开始判活
    link_status = LinkStatusMachine(policy.device_id, policy)
    monitor = InboundSilenceMonitor(link_status, policy)
    checker = create_task(check_client_silence(monitor))   # 每秒 check_silence_duration()

    # ⑤ 收消息循环
    while True:
        msg = await ws.recv()
        monitor.mark_seen()              # 任何入站都算"还活着"
        link_status.record_ack()
        if msg.type == "heartbeat":
            await ws.send(ack(msg.seq))
    # ⑥ finally：取消 checker；断开日志写在 await 之前
```

四个必须守住的设计点：

1. **策略是 per-connection 的**：每个 ECU 一条独立 `LinkStatusMachine` + 独立 `InboundSilenceMonitor`。
2. **锚点 = 发完 `register_ack` 的时刻**，不是 TCP accept，避免"连上但首拍未到"就被记静默。
3. **注册前有独立超时** `REGISTER_TIMEOUT`（如 10s），到点未注册即关连接。
4. **`config.py` 只留传输/循环常量**（HOST/PORT/URI/CHECK_INTERVAL），判定策略一律走 `policy`。

---

## 6. 判定逻辑（三态，两段式）

统一模型：**窗口定义"多久算一次超时"，次数定义"超几次升级"。**

- 客户端：`ack_timeout_seconds` 是单条报文等回执的窗口；每条报文登记一条待确认，超窗未销账记 1 次超时。
- 服务端：首窗 = `heartbeat_interval_seconds + ack_timeout_seconds`；超过后每 `heartbeat_interval_seconds` 补记 1 次。

|---|客户端（判服务端）|服务端（判客户端）|
|---|---|---|
|发/判节奏|出站空闲满 `heartbeat_interval_seconds` 补一拍|被动，观测到达间隔|
|一次超时|某条报文满 `ack_timeout_seconds` 没等到 `ack_seq`|静默超过首窗记第 1 次|
|后续超时|之后每条报文都按同一窗口判|之后每 `heartbeat_interval_seconds` 再记 1 次|
|离线|连续 `misses_to_offline` 次|连续 `misses_to_offline` 次|
|恢复|连续 `acks_to_online` 个回执|连续 `acks_to_online` 条入站|

状态迁移（两端同一套 `LinkStatusMachine`）：

```
在线 ──(1 次超时)──→ 不稳定 ──(连续 N 次超时)──→ 离线
离线 ──(1 次响应)──→ 不稳定 ──(连续 M 次响应)──→ 在线
```

---

## 7. resolve_policy 实现要点（接入 DB 时）

定位：**数据获取层**，单独放 `policy_store.py`，心跳模块不 import 它。

契约：`device_id → 查一行 → DevicePolicy`；查不到 / 已禁用 → 返回 `None`。

```python
def resolve_policy(device_id: str) -> DevicePolicy | None:
    row = query_one("SELECT ... FROM ecu_device WHERE device_id=%s", device_id)
    if row is None or not row["enabled"]:
        return None
    return DevicePolicy(
        device_id=row["device_id"],
        heartbeat_interval_seconds=row["heartbeat_interval_seconds"],
        ack_timeout_seconds=row["ack_timeout_seconds"],
        misses_to_offline=row["misses_to_offline"],
        acks_to_online=row["acks_to_online"],
    )
```

关键点：

| 要点 | 处理 |
|---|---|
| 连接管理 | 用连接池，别每次新建连接 |
| 阻塞调用 | 服务端 `await asyncio.to_thread(resolve_policy, device_id)`，避免卡住 Sanic 事件循环 |
| 未知 / 禁用 | 返回 `None`，调用方回 `register_nack` |
| 脏数据 | `DevicePolicy.__post_init__` 会抛 `ValueError`，在 resolve 层捕获并映射为 `bad_request` |
| 缓存（可选） | 按 `device_id` 加短 TTL 缓存，管理端改策略时失效；本阶段不需要 |

调用点：
- **服务端**：注册拿到 `device_id` 后 `resolve_policy` → 成功则下发 `register_ack`。
- **客户端**：不查库，用 `register_ack` 的字段重建 `DevicePolicy`。

本阶段等价物：`policy = DEFAULT_POLICY`（即 resolve 永远返回默认策略）。

---

## 8. 本阶段范围

- **做**：周期性心跳 + 三态判定，参数由注入的 `DevicePolicy` 提供。
- **不做**：数据库读写、握手报文的真实收发实现、协商/版本号、按类型二级策略表、per-device 抖动参数。
- 后续接入 DB 时，实现第 7 节的 `resolve_policy()` 即可，心跳模块不改。
