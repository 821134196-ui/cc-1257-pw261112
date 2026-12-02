"""延迟通知：outbox + 投递泵 + 接收端去重台账。

语义：
- 写入服务的第三个提交点把通知写进 outbox（``pending`` + ``due_at``），
  这是“需要补送的通知”的持久凭据；
- ``NotifierPump`` 扫描到期 pending 行并通过 :class:`NotificationBus` 投递，
  只有拿到成功回包才把 outbox 标 ``sent``；回包丢失（可能对方已收到）时
  保留 pending，下一轮补送；
- :class:`NotifyLedger` 是接收端的**去重提交点**（``ntf_id`` 主键），
  同一通知无论被补送多少次、从旧库还是新库的 outbox 副本发出，
  全局只算一次送达；每次发送尝试另记 ``attempt_log`` 供对账核对。
"""

from __future__ import annotations

import sqlite3
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional

from .errors import RpcTimeout
from .faults import FaultPlan
from .model import Clock, Notification

NOTIFY_SCHEMA = """
CREATE TABLE IF NOT EXISTS delivery (
    ntf_id TEXT PRIMARY KEY,
    op_id TEXT NOT NULL,
    first_at INTEGER NOT NULL,
    last_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS attempt_log (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    ntf_id TEXT NOT NULL,
    attempt INTEGER NOT NULL,
    at INTEGER NOT NULL,
    outcome TEXT NOT NULL,
    detail TEXT
);
CREATE INDEX IF NOT EXISTS idx_attempt_ntf ON attempt_log(ntf_id);
"""


class NotifyLedger:
    """接收端通知去重台账（持久化，独立于两个业务库）。"""

    def __init__(self, path: str | Path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        conn = self._connect()
        try:
            conn.executescript(NOTIFY_SCHEMA)
        finally:
            conn.close()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.path), isolation_level=None, timeout=10)
        conn.row_factory = sqlite3.Row
        return conn

    def accept(self, ntf_id: str, op_id: str, now_ms: int) -> bool:
        """直白实现的去重接受：事务内先查再插，返回是否首次。"""
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute(
                "SELECT ntf_id FROM delivery WHERE ntf_id=?", (ntf_id,)
            ).fetchone()
            if row is None:
                conn.execute(
                    "INSERT INTO delivery(ntf_id,op_id,first_at,last_at) VALUES(?,?,?,?)",
                    (ntf_id, op_id, now_ms, now_ms),
                )
                conn.execute("COMMIT")
                return True
            conn.execute(
                "UPDATE delivery SET last_at=? WHERE ntf_id=?", (now_ms, ntf_id)
            )
            conn.execute("COMMIT")
            return False
        except BaseException:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()

    def log_attempt(self, ntf_id: str, attempt: int, now_ms: int, outcome: str,
                    detail: str = "") -> None:
        conn = self._connect()
        try:
            conn.execute(
                "INSERT INTO attempt_log(ntf_id,attempt,at,outcome,detail) "
                "VALUES(?,?,?,?,?)",
                (ntf_id, attempt, now_ms, outcome, detail),
            )
        finally:
            conn.close()

    def delivered_ids(self) -> set[str]:
        conn = self._connect()
        try:
            rows = conn.execute("SELECT ntf_id FROM delivery").fetchall()
            return {r["ntf_id"] for r in rows}
        finally:
            conn.close()

    def delivery_count(self) -> int:
        conn = self._connect()
        try:
            return int(conn.execute("SELECT COUNT(*) AS c FROM delivery").fetchone()["c"])
        finally:
            conn.close()

    def attempt_rows(self) -> list[dict]:
        conn = self._connect()
        try:
            rows = conn.execute(
                "SELECT seq,ntf_id,attempt,at,outcome,detail FROM attempt_log ORDER BY seq"
            ).fetchall()
            return [dict(r) for r in rows]
        finally:
            conn.close()

    def attempts_for(self, ntf_id: str) -> int:
        conn = self._connect()
        try:
            return int(
                conn.execute(
                    "SELECT COUNT(*) AS c FROM attempt_log WHERE ntf_id=?", (ntf_id,)
                ).fetchone()["c"]
            )
        finally:
            conn.close()

    def close(self) -> None:
        return None


@dataclass
class InboxMessage:
    ntf_id: str
    op_id: str
    account_id: str
    body: str
    received_at: int
    first_copy: bool


class RecipientInbox:
    """接收端收件箱的内存视图（演练输出用）；权威去重在 NotifyLedger。"""

    def __init__(self) -> None:
        self.messages: list[InboxMessage] = []
        self.duplicate_copies = 0

    def receive(self, n: Notification, now_ms: int, is_new: bool) -> InboxMessage:
        msg = InboxMessage(
            ntf_id=n.ntf_id, op_id=n.op_id, account_id=n.account_id,
            body=n.body, received_at=now_ms, first_copy=is_new,
        )
        self.messages.append(msg)
        if not is_new:
            self.duplicate_copies += 1
        return msg

    def distinct_ids(self) -> set[str]:
        return {m.ntf_id for m in self.messages}


@dataclass
class SendReceipt:
    ntf_id: str
    attempt: int
    is_new_delivery: bool


class NotificationBus:
    """模拟延迟通知通道（至少一次投递 + 可注入回包丢失）。"""

    target = "bus"

    def __init__(self, ledger: NotifyLedger, inbox: RecipientInbox,
                 faults: Optional[FaultPlan] = None):
        self.ledger = ledger
        self.inbox = inbox
        self.faults = faults or FaultPlan()

    def send(self, n: Notification, attempt: int, now_ms: int) -> SendReceipt:
        # 1) 接收端去重提交（即使随后回包丢失，投递事实已成立）
        is_new = self.ledger.accept(n.ntf_id, n.op_id, now_ms)
        self.inbox.receive(n, now_ms, is_new)
        # 2) 通道回包边界故障：已投递但 ack 丢失
        try:
            self.faults.after_dispatch(self.target, n.op_id, "deliver")
        except RpcTimeout:
            self.ledger.log_attempt(
                n.ntf_id, attempt, now_ms, "ack_lost",
                "接收端已去重入账，但投递回包超时；outbox 保持 pending 待补送",
            )
            raise
        outcome = "delivered_new" if is_new else "delivered_dup"
        self.ledger.log_attempt(
            n.ntf_id, attempt, now_ms, outcome,
            "首次送达" if is_new else "重复补送已被接收端去重",
        )
        return SendReceipt(n.ntf_id, attempt, is_new)


@dataclass
class PumpStats:
    scanned: int = 0
    sent: int = 0
    first_delivered: int = 0
    duplicate_deliveries: int = 0
    ambiguous: int = 0

    def merge(self, other: "PumpStats") -> None:
        self.scanned += other.scanned
        self.sent += other.sent
        self.first_delivered += other.first_delivered
        self.duplicate_deliveries += other.duplicate_deliveries
        self.ambiguous += other.ambiguous


class NotifierPump:
    """扫描某一个库的 outbox 并补送到期通知。"""

    def __init__(self, store: Any, bus: NotificationBus, clock: Clock):
        self.store = store
        self.bus = bus
        self.clock = clock

    def pump_once(self, now_ms: Optional[int] = None, limit: int = 200) -> PumpStats:
        now = self.clock.now_ms() if now_ms is None else now_ms
        stats = PumpStats()
        pending = self.store.list_outbox(state="pending", due_at=now)[:limit]
        stats.scanned = len(pending)
        for n in pending:
            attempt = self.store.bump_outbox_attempt(n.ntf_id)
            try:
                receipt = self.bus.send(n, attempt, now)
            except RpcTimeout:
                # 回包不明：不动 outbox 状态，下一轮继续补送（接收端去重兜底）
                stats.ambiguous += 1
                continue
            self.store.mark_outbox_sent(n.ntf_id, now)
            stats.sent += 1
            if receipt.is_new_delivery:
                stats.first_delivered += 1
            else:
                stats.duplicate_deliveries += 1
        return stats

    def drain(self, rounds: int = 10, now_ms: Optional[int] = None) -> PumpStats:
        total = PumpStats()
        for _ in range(rounds):
            s = self.pump_once(now_ms=now_ms)
            total.merge(s)
            if s.scanned == 0 or (s.sent == 0 and s.ambiguous == 0):
                break
        return total
