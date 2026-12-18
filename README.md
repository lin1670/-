# 云边端协同心跳保活教学 Demo

> 本文件是项目的"记忆卡"。
> 本文件随项目演进持续更新，尤其是"当前进度"和"下一步任务"两节。

## 0. 当前进度

- ✅ `01_heartbeat/`：Sanic 服务端（路由 `/ws`）+ 在线/不稳定/离线三态 + 设备策略注入（`device_policy.py` + `link_status.py`）；客户端含 sleep / timer / async 三版，三组场景验证通过。
- ✅ `02_business/`：在 `01` 的基础上叠加业务报文；业务报文同样进入三态判定，业务流量抑制心跳，四组场景验证通过（正常 / 哑巴服务端 / dummy_client / flaky）。
- ✅ 设计文档：`DESIGN_device_policy.md`（设备策略、设备标识、表结构、`resolve_policy` 要点）。
- ⬜ 后续可选：北向 HTTP API（Sanic 同进程挂 HTTP 路由）→ MySQL 持久化（落地 `resolve_policy`）→ Docker 部署，见第 7 节。

## 1. 项目定位

- **教学项目**：从最简单版本逐步演进，注释写清楚明白，不追求高性能、不引入高级技术栈。
- 本 demo 的一个教学任务核心是手搓 WebSocket 长连接心跳保活机制。
- 完整项目蓝图（无要求，但可扩展）：
  - 服务端北向暴露 HTTP RESTful API 给设备管理员
  - 服务端南向通过 WebSocket 长连接接入设备（本 demo）
  - MySQL 持久化存储设备信息
  - 编写 Dockerfile，部署到云端服务器

## 2. 产出结构：两份留底

每份产出**自包含、可独立运行**。`config.py` / `device_policy.py` / `link_status.py` 在两份中重复是**故意的**，不要抽跨目录公共模块，否则各份不能独立运行、改动会串味。

**端口统一 8888，同一时间只跑一份产出**，不要同时起多份。

| 目录            | 内容                                                                        | 状态   |
|-----------------|-----------------------------------------------------------------------------|--------|
| `01_heartbeat/` | Sanic 服务端 + 三态判定 + 设备策略注入；客户端含 sleep / timer / async 三版 | 已完成 |
| `02_business/`  | 在 `01` 之上叠加业务报文：业务报文进三态判定，业务流量抑制心跳              | 已完成 |

两份的客户端结构一致，`02` 只比 `01` 多两个业务发送协程（周期业务、突发业务），便于对照阅读。

连接地址形如 `ws://host:8888/ws?device_id=ecu-brake-001`：设备标识随查询参数传入，服务端据此取策略；链路上没有注册报文，注册与分组走设备管理服务的 HTTP 接口。

设备策略 / 设备标识 / 表结构 / `resolve_policy` 的设计见根目录 `DESIGN_device_policy.md`。

关键事实：**sanic 是服务端框架，没有 WebSocket 客户端**，所以服务端与客户端是两套独立代码，互不依赖。

## 3. 核心设计决策（后续产出必须沿用）

1. **协议库**：`websockets 17.4`（已装入 `.venv`）。客户端连接参数 `ping_interval=None, proxy=None`；服务端 `serve(..., ping_interval=None)`。**关闭库自动 ping 是硬性要求**，否则库会在后台替双方保活，自建的超时判定被掩盖。
2. **三态判定**：`LinkStatusMachine` 在线 / 不稳定 / 离线，**不能跳步**。1 次 miss→不稳定；连续 `misses_to_offline` 次 miss→离线；1 次 ack→不稳定；连续 `acks_to_online` 次 ack→在线。miss/ack 各有一条连续计数，反向事件清零。不稳定/离线**只改状态和打印**，不改变发送行为。
3. **设备策略注入**：判定参数全部来自注入的 `DevicePolicy`（`device_policy.py`）：`heartbeat_interval_seconds` / `ack_timeout_seconds` / `misses_to_offline` / `acks_to_online`，默认 30s / 2s / 3 / 3；校验 `0 < ack_timeout < heartbeat_interval`（上一拍必须能在下一拍之前出结论）。`config.py` 只留传输/循环常量。服务端连接时用 `resolve_policy(device_id)` 取策略，本期恒返回 `DEFAULT_POLICY`；接库时只改这个函数的内部实现，判定代码不动。
4. **客户端三条职责**：`send_heartbeat` 空闲满一个心跳周期才补一拍（连接后立即发首拍）；`check_message_timeouts` 每 1 秒扫表，**每条**过期报文记 1 次 miss；`receive_acks` 任何合法回执都记 ack，能对上 seq 才销账（迟到/重复回执也算 ack）。**没有节流、没有欠账队列**。
5. **业务进账本并抑制心跳**（`02`）：业务发送成功即 `OutboundClock.mark()` + `AwaitingAck.mark_sent(seq)`，两个业务协程共用一个发送出口 `_send_business()`。业务周期（5s）与心跳周期（30s）**各自独立**，不规定"心跳必须比业务快"；业务停止后出站空闲满 30 秒，心跳自动补位，因此"没有业务数据"时链路照样有保活流量。
6. **服务端入站静默首窗**：`InboundSilenceMonitor` 的首窗 = `heartbeat + ack` = 32 秒，覆盖"一个心跳周期 + 一次回执在途"，正常心跳卡在周期边界也不会被误判；此后每 30 秒补记 1 次超时，默认 32/62/92 秒走完 在线→不稳定→离线。
7. **阻塞客户端三线程模型**：`client_sleep.py` / `client_timer.py` 都是"发送 / 接收 / 检查"三个线程，互不阻塞。sleep 版用 `Event.wait(CHECK_INTERVAL)` 轮询发送条件；timer 版用**一次性**的 `HeartbeatTimer`，回调末尾必须重挂下一个 Timer。
8. **异步客户端**：`client_async.py` 用 `asyncio` 三条协程（`send_heartbeat` / `receive_acks` / `check_message_timeouts`），`asyncio.wait(FIRST_COMPLETED)` 后取消剩余任务并 `gather` 收尾；`02` 在此基础上扩为五协程（多出 `send_periodic_business` / `send_burst_business`）。
9. **服务端每连接两个任务**：一个收包循环 + 一个 `check_client_silence` 定时任务；超时**只打印不主动 close**（便于观察"恢复可达"）；连接断开在 `finally` 里 cancel checker。
10. **Sanic 服务端**：`sanic 25.12.1`（已装入 `.venv`）。路由写成 `@app.websocket("/ws")`，处理函数 `(request, ws)`；用 `while True: await ws.recv()` 替代 `async for`，断开时捕获 `ConnectionClosed | WebsocketClosed`；`app.config.WEBSOCKET_PING_INTERVAL = None` 关闭底层 20 秒自动 ping；`app.run(single_process=True, access_log=False, motd=False)`。客户端不受影响。
11. **Sanic 断开日志顺序**：客户端正常发 close 帧时，Sanic 会**取消处理协程**（`recv()` 抛 `asyncio.CancelledError`），此时 `finally` 里的 `await` 会立刻再抛一次取消异常。因此**断开日志必须写在 `finally` 的 `await` 之前**，否则"客户端中止了但服务端毫无提示"。强杀（RST）走 `ConnectionClosed`，日志正常；沉默不断连走 checker 的 32 秒首窗判定，互不影响。
12. **测试方法**：杀进程只能测"连接断开"，测不出"空闲超时"；验服务端超时必须用 `dummy_client.py` 这种沉默但不断连的桩。
13. **双向保活**：判定只看入站消息，所以"业务为主、心跳兜底"下，业务报文也必须回执（`business_ack`）。否则抑制心跳期间本端收不到任何入站消息，会误判对端离线。

## 4. 运行方式（在项目根目录执行，用路径区分产出）

```powershell
# 正常链路
.venv\Scripts\python.exe 01_heartbeat\ws_server.py
.venv\Scripts\python.exe 01_heartbeat\client_async.py
# 01 另有 client_sleep.py / client_timer.py 两版阻塞客户端

.venv\Scripts\python.exe 02_business\ws_server.py
.venv\Scripts\python.exe 02_business\client_async.py

# 验证客户端判服务端不可达：改起 dummy_ws_server.py，再跑客户端
#   （01 首拍 2s 不稳定、62s 离线；02 业务也进账本，连续 3 条没回执约 7 秒内离线）
# 验证服务端判客户端不可达：起 ws_server.py，再跑 dummy_client.py
#   （静默 100 秒后恢复；服务端 32/62/92 秒走完 在线→不稳定→离线，恢复后再走回在线）
# 验证客户端三态恢复：起 flaky_ws_server.py（正常 3 条 → 沉默 100s 循环），再跑 client_async.py
```

## 5. 01_heartbeat 完成情况（三态 + 设备策略）

1. **服务端**：`@app.websocket("/ws")` + `while True: await ws.recv()`；`WEBSOCKET_PING_INTERVAL=None`；断开日志在 `finally` 的 `await` 之前（见第 3 节决策 11）。每连接一个 `LinkStatusMachine` + `InboundSilenceMonitor` + `check_client_silence` 任务；入站任何消息**先** `monitor.mark_seen()` + `status.record_ack()`，**再**解析 JSON。
2. **`device_policy.py`**：`DevicePolicy`（`heartbeat_interval_seconds` / `ack_timeout_seconds` / `misses_to_offline` / `acks_to_online`），默认 30s / 2s / 3 / 3；校验 `0 < ack_timeout < heartbeat_interval`。纯数据，不碰 DB。
3. **`link_status.py` 三个类**：
   - `LinkStatusMachine`：三态迁移 + `record_miss()` / `record_ack()` / `is_available` / `describe_status()`；
   - `AwaitingAck`：`seq → 发送时刻`，精确销账，`take_expired()` 批量取出并删除过期项；
   - `InboundSilenceMonitor`：`mark_seen()` / `check_silence_duration()`，首窗 `heartbeat + ack` = 32s，之后每 30s 补记 1 次 miss。
4. **`config.py` 精简**：只留 `HOST/PORT/URI/CHECK_INTERVAL`，判定参数全部移入 policy。
5. **三个客户端**：都是"发送 / 收包 / 检查"三条并行线，函数名 `send_heartbeat` / `receive_acks` / `check_message_timeouts`；发送侧按"出站空闲满 30 秒"补拍，连接后立即发首拍。
   - `client_sleep.py`：三线程 `sender_loop` / `receiver_loop` / `checker_loop`，`Event.wait(CHECK_INTERVAL)` 轮询发送条件；
   - `client_timer.py`：一次性 `HeartbeatTimer` 每 1 秒触发一次，触发时才判断发不发，回调末尾重挂；
   - `client_async.py`：三协程。
6. **测试桩**：`dummy_client` 2 拍正常 → 沉默 100s → 恢复 3 拍；`dummy_ws_server` 只收不回；`flaky_ws_server` 正常 3 条 ↔ 沉默 100s。
7. **实测**：
   - 正常链路 → 首拍在 0s、第二拍在 30s，持续 `在线`；
   - 哑巴服务端 → 2s `在线→不稳定`（首拍 2s 没回执）、32s 第 2 次 miss、62s `不稳定→离线`；
   - `dummy_client` → 服务端以最后一次入站为起点 +32/+62/+92 秒走完 `在线→不稳定→离线`，恢复后 `离线→不稳定→在线`，断开日志正常。
8. **启动参数**：`single_process=True`（单进程、单事件循环，连接状态全部在内存里，适合教学）、`access_log=False`、`motd=False`。

## 6. 02_business 完成情况（三态 + 业务抑制心跳）

1. **服务端**：`01` 的 Sanic 三态接入 + 业务报文分发；每连接一个 `LinkStatusMachine` + `InboundSilenceMonitor` + `check_client_silence` 任务。**入站即确认**：先 `monitor.mark_seen()` + `status.record_ack()`（放在 JSON 解析之前），heartbeat / business / 未知类型 / 非法 JSON 都能推进恢复链。
2. **客户端五协程**：`send_heartbeat` / `send_periodic_business` / `send_burst_business` / `check_message_timeouts` / `receive_acks`。
3. **业务抑制心跳**：唯一业务出口 `_send_business()`，发送成功即 `OutboundClock.mark()` + `AwaitingAck.mark_sent(seq)`。周期业务 5 秒、突发 2~8 秒，出站几乎不空闲，心跳自然被抑制；业务一停，空闲满 30 秒心跳自动补位。
4. **业务进账本**：`heartbeat_ack` / `business_ack` 都按 `ack_seq` 销账；业务报文超时同样记 1 次 miss，所以"业务照发但不回包"也能判死。
5. **`config.py`**：只留 `HOST/PORT/URI/CHECK_INTERVAL` + `BUSINESS_INTERVAL=5`，不出现"心跳必须比业务快"之类的约束。
6. **测试桩**：`dummy_client` 静默 100s 后用 **3 条 business** 恢复（不发心跳，证明业务报文参与判定）；`dummy_ws_server` 只收不回；`flaky_ws_server` 心跳/业务都回对应 ACK，正常 3 条 ↔ 沉默 100s。
7. **实测**：
   - 正常链路：22 秒内只发 1 拍心跳，其余全是业务回执，持续 `在线`；
   - 哑巴服务端：连续 3 条报文没回执，约 7 秒走完 `在线→不稳定→离线`；
   - `dummy_client`：服务端 在线→不稳定→离线→不稳定→在线，恢复阶段只靠 business；
   - `flaky_ws_server`：客户端反复走 在线→不稳定→离线→不稳定→在线；
   - 强杀客户端：服务端立即打印断开与最终状态。

## 7. 更后面的扩展路线

- 两份留底（`01` / `02`）已完成，均为三态 + 策略注入；`01` 只跑心跳，`02` 叠加业务报文并用业务流量抑制心跳。
- 后续可叠加：北向 HTTP RESTful API（Sanic 同进程挂 HTTP 路由）→ MySQL 持久化（落地 `resolve_policy`）→ Dockerfile 云端部署。
