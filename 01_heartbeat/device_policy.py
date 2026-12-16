"""设备策略数据结构（纯数据，不做任何数据获取）。

心跳/判定逻辑只依赖这里的 DevicePolicy；它从哪里来（MySQL / 配置 / 默认值）
由外层注入，本文件不关心。真实接入时，只要在调用方把
`policy = DEFAULT_POLICY` 换成查表结果即可，判定代码不用改。

四个判定参数（全部带单位名，避免歧义）：
    heartbeat_interval_seconds  设备多久发一拍心跳
    ack_timeout_seconds         单条报文等回执的窗口
    misses_to_offline           达到离线所需连续 miss 次数
    acks_to_online              达到在线所需连续 ack 次数
"""

from dataclasses import dataclass


@dataclass(frozen=True)
class DevicePolicy:
    device_id: str

    # 设备多久发一拍心跳（秒）
    heartbeat_interval_seconds: int

    # 一条报文发出后，等回执的窗口（秒）
    ack_timeout_seconds: int

    # 达到离线所需连续 miss 次数
    misses_to_offline: int

    # 达到在线所需连续 ack 次数
    acks_to_online: int

    def __post_init__(self):
        if self.heartbeat_interval_seconds <= 0:
            raise ValueError("heartbeat_interval_seconds 必须为正数（秒）")
        if self.ack_timeout_seconds <= 0:
            raise ValueError("ack_timeout_seconds 必须为正数（秒）")

        # 回执窗口必须小于心跳周期：
        # 否则上一拍还没等出结论，下一拍就该发了，待确认会永远堆积。
        if self.ack_timeout_seconds >= self.heartbeat_interval_seconds:
            raise ValueError(
                "ack_timeout_seconds 必须小于 heartbeat_interval_seconds"
            )

        if self.misses_to_offline < 1:
            raise ValueError("misses_to_offline 至少为 1")
        if self.acks_to_online < 1:
            raise ValueError("acks_to_online 至少为 1")


# 本阶段直接用它代替"从库里取到的那一行"。
# 30 秒一拍、2 秒等回执、连续 3 次 miss 判离线、连续 3 次 ack 判在线。
DEFAULT_POLICY = DevicePolicy(
    device_id="demo-device",
    heartbeat_interval_seconds=30,
    ack_timeout_seconds=2,
    misses_to_offline=3,
    acks_to_online=3,
)
