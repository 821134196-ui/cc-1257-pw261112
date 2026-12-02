"""故障剧本与注入点。

原型不依赖真实网络，而是在存储事务的**提交边界**注入两类超时，
恰好对应跨库超时最需要区分的两种语义：

1. ``abort_before_commit``：提交钩子抛 ``RpcTimeout``，事务随后 rollback
   —— 对端其实**没写**；探测稳定 ID 无痕迹，可安全重试。
2. ``drop_reply_after_commit``：``COMMIT`` 已成功、提交点日志已落盘，
   之后才抛 ``RpcTimeout`` —— **写了但回包未回**；探测能找到提交痕迹，
   只能幂等补齐后续提交点，绝不能把业务再执行一遍。

通知通道另有 ``bus_reply_lost_after_dispatch``：消息已进接收端去重台账，
但投递回包丢失，泵会保留 pending 并补送，接收端按 ``ntf_id`` 去重。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Optional

from .errors import RpcTimeout


class FaultMode:
    ABORT_BEFORE_COMMIT = "abort_before_commit"
    DROP_REPLY_AFTER_COMMIT = "drop_reply_after_commit"
    BUS_REPLY_LOST_AFTER_DISPATCH = "bus_reply_lost_after_dispatch"


@dataclass
class FaultRule:
    target: str                       # "old-row" / "new-kv" / "bus"
    mode: str
    op_id: Optional[str] = None      # 仅匹配该业务操作
    point: Optional[str] = None       # 仅匹配该提交点 db/dedup/outbox/deliver
    times: int = 1                    # 最多触发次数
    note: str = ""
    fired: int = 0

    def matches(self, target: str, op_id: Optional[str], point: Optional[str]) -> bool:
        if self.fired >= self.times:
            return False
        if self.target != target:
            return False
        if self.op_id is not None and self.op_id != op_id:
            return False
        if self.point is not None and self.point != point:
            return False
        return True


@dataclass
class FaultEvent:
    seq: int
    target: str
    op_id: Optional[str]
    point: Optional[str]
    mode: str
    note: str


class FaultPlan:
    """一组有序故障规则 + 事件记录。默认空计划 = 无故障（CLI 手工命令用）。"""

    def __init__(self, rules: Optional[list[FaultRule]] = None, enabled: bool = True):
        self.rules: list[FaultRule] = list(rules or [])
        self.enabled = enabled
        self.events: list[FaultEvent] = []
        self._seq = 0

    def add(self, rule: FaultRule) -> "FaultPlan":
        self.rules.append(rule)
        return self

    def _emit(self, rule: FaultRule, target: str, op_id: Optional[str],
              point: Optional[str]) -> None:
        rule.fired += 1
        self._seq += 1
        self.events.append(
            FaultEvent(self._seq, target, op_id, point, rule.mode, rule.note)
        )

    def _pick(self, target: str, op_id: Optional[str], point: Optional[str]) -> Optional[FaultRule]:
        if not self.enabled:
            return None
        for rule in self.rules:
            if rule.matches(target, op_id, point):
                return rule
        return None

    # -- 存储事务提交边界钩子 ----------------------------------------------

    def before_commit(self, target: str, op_id: Optional[str], point: str) -> None:
        """在真正 COMMIT 之前调用；可能抛 RpcTimeout（调用方负责 rollback）。"""
        rule = self._pick(target, op_id, point)
        if rule is None:
            return
        if rule.mode == FaultMode.ABORT_BEFORE_COMMIT:
            self._emit(rule, target, op_id, point)
            raise RpcTimeout(
                f"{target}/{point}/{op_id or '-'}",
                "故障注入：提交前超时，服务端事务中止回滚（疑似没写）",
                committed_on_server=False,
            )
        # 其它模式不在提交前触发

    def after_commit(self, target: str, op_id: Optional[str], point: str) -> None:
        """在 COMMIT 成功之后调用；可能抛 RpcTimeout（数据已 durable）。"""
        rule = self._pick(target, op_id, point)
        if rule is None:
            return
        if rule.mode == FaultMode.DROP_REPLY_AFTER_COMMIT:
            self._emit(rule, target, op_id, point)
            raise RpcTimeout(
                f"{target}/{point}/{op_id or '-'}",
                "故障注入：已提交但响应丢失（写了未回）",
                committed_on_server=True,
            )

    # -- 通知总线投递边界 ---------------------------------------------------

    def after_dispatch(self, target: str, op_id: Optional[str], point: str) -> None:
        rule = self._pick(target, op_id, point)
        if rule is None:
            return
        if rule.mode == FaultMode.BUS_REPLY_LOST_AFTER_DISPATCH:
            self._emit(rule, target, op_id, point)
            raise RpcTimeout(
                f"{target}/{point}/{op_id or '-'}",
                "故障注入：通知已送达接收端去重台账，但投递回包丢失",
                committed_on_server=True,
            )

    def summary(self) -> list[dict[str, Any]]:
        return [
            {
                "seq": e.seq,
                "target": e.target,
                "op_id": e.op_id,
                "point": e.point,
                "mode": e.mode,
                "note": e.note,
            }
            for e in self.events
        ]


class NullFaults(FaultPlan):
    """无故障单例语义：直接用 FaultPlan() 即可，这里保留类型别名方便阅读。"""
