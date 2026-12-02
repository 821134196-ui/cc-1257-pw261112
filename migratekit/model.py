"""领域模型、稳定标识、时钟与分片路由。

所有跨库复制 / 幂等去重都依赖**确定性稳定 ID**：
- 业务操作 ``op_id``（如 ``TX-2001``）
- 账本行条目 ``LE-<op_id>``（同一笔业务在任何库都生成同一条账本行）
- 去重凭据键 ``idem_key``（默认 ``IDEM-<op_id>``，也可由客户端显式指定）
- 通知 ``NTF-<op_id>``

这样“同一笔写入在两个库各落一次”在对账时是**复制**而不是**两笔业务**，
配合按稳定 ID 的幂等 apply，重复投递 / 超时重试都不会让账本多算。
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import asdict, dataclass, field
from enum import Enum
from typing import Any, Optional

# ---- 三个各自独立的提交点 -------------------------------------------------

CP_DB = "db"            # 提交点 1：数据库内变更（业务行 + 账本行 + 余额，单事务）
CP_DEDUP = "dedup"      # 提交点 2：去重凭据（idem_key -> op_id/fingerprint）
CP_OUTBOX = "outbox"    # 提交点 3：需要补送的通知（outbox 行，pending）

CP_POINTS = (CP_DB, CP_DEDUP, CP_OUTBOX)

# 提交点中文说明（演练输出 / 对账报告用）
CP_LABELS = {
    CP_DB: "数据库变更(业务行+账本行)",
    CP_DEDUP: "去重凭据",
    CP_OUTBOX: "待补送通知",
}


class RoutePhase(str, Enum):
    """迁移路由阶段：不同代客户端在不同阶段被路由到不同库。"""

    BASELINE = "baseline"    # 只做全量回填，尚未接流量
    DUAL = "dual"            # 双库同接：g1 代 -> 旧行表库，g2 代 -> 新分片 KV
    ROLLBACK = "rollback"    # 切流回退：所有客户端重新指向旧库
    CUTOVER = "cutover"      # 正式切新：所有客户端指向新库


class OutcomeClass(str, Enum):
    """超时后的落库判定。"""

    NOT_WRITTEN = "not_written"                  # 没写：提交前中止 / 探测无痕迹
    WRITTEN_LOST_REPLY = "written_lost_reply"    # 写了未回：提交标记/稳定行存在
    COMMITTED = "committed"                       # 正常返回
    UNKNOWN = "unknown"                           # 探测本身失败，交对账幂等恢复


def entry_id_of(op_id: str) -> str:
    return f"LE-{op_id}"


def ntf_id_of(op_id: str) -> str:
    return f"NTF-{op_id}"


def idem_key_of(op_id: str) -> str:
    return f"IDEM-{op_id}"


def stable_hash64(text: str) -> int:
    """跨进程稳定的 64 位哈希（不能用内置 hash，PYTHONHASHSEED 会变）。"""
    digest = hashlib.blake2b(text.encode("utf-8"), digest_size=8).digest()
    return int.from_bytes(digest, "big")


def shard_of_partition(partition: str, shard_count: int) -> int:
    """按聚合分区（账本行归属账户）路由分片，保证同一操作的全部键落在同一分片，
    从而数据库内变更可以在单个分片事务内原子提交。"""
    return stable_hash64(f"partition:{partition}") % shard_count


def canonical_fingerprint(*, op_id: str, account_id: str, delta: int,
                          idem_key: str, reason: str) -> str:
    raw = json.dumps(
        {
            "op_id": op_id,
            "account_id": account_id,
            "delta": delta,
            "idem_key": idem_key,
            "reason": reason,
        },
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    )
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:16]


class Clock:
    """确定性虚拟时钟（演练用）；CLI 手工命令用 WallClock。"""

    def __init__(self, start_ms: int = 1_760_000_000_000):
        self._t = start_ms

    def now_ms(self) -> int:
        return self._t

    def advance(self, delta_ms: int) -> int:
        self._t += int(delta_ms)
        return self._t

    def set(self, t_ms: int) -> int:
        self._t = int(t_ms)
        return self._t


class WallClock(Clock):
    def __init__(self):  # noqa: D401
        import time

        super().__init__(start_ms=int(time.time() * 1000))

    def now_ms(self) -> int:
        import time

        return int(time.time() * 1000)


@dataclass
class WriteRequest:
    """一笔客户端写入。``delta`` 为账本行带符号变动（整数最小单位，分）。"""

    op_id: str
    account_id: str
    delta: int
    idem_key: Optional[str] = None
    amount: Optional[int] = None
    reason: str = ""
    notify: bool = True
    notify_delay_ms: int = 0
    expected_version: Optional[int] = None
    client_gen: str = "g1"
    created_at_ms: Optional[int] = None
    fingerprint: str = field(default="", init=False)

    def __post_init__(self) -> None:
        if self.idem_key is None:
            self.idem_key = idem_key_of(self.op_id)
        if self.amount is None:
            self.amount = abs(self.delta)
        self.fingerprint = canonical_fingerprint(
            op_id=self.op_id,
            account_id=self.account_id,
            delta=self.delta,
            idem_key=self.idem_key,
            reason=self.reason,
        )

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> "WriteRequest":
        known = {f for f in cls.__dataclass_fields__ if f != "fingerprint"}
        return cls(**{k: v for k, v in d.items() if k in known})


@dataclass
class Account:
    id: str
    name: str
    balance: int
    version: int


@dataclass
class LedgerEntry:
    """账本行（分录）。同一 ``id`` 在所有库中语义唯一。"""

    id: str
    account_id: str
    op_id: str
    delta: int
    reason: str = ""
    created_at: int = 0
    seq: Optional[int] = None
    reversal_of: Optional[str] = None  # 非空表示这是一笔补偿回退分录
    origin: str = "native"


@dataclass
class Credential:
    """去重凭据：一个 idem_key 只能绑定一个 op_id + 请求指纹。"""

    idem_key: str
    op_id: str
    fingerprint: str
    account_id: str
    status: str = "committed"  # committed | superseded
    created_at: int = 0
    superseded_by: Optional[str] = None
    origin: str = "native"

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> "Credential":
        known = {f for f in cls.__dataclass_fields__}
        return cls(**{k: v for k, v in d.items() if k in known})


@dataclass
class Notification:
    """延迟通知（outbox 一行）。``ntf_id`` 稳定，投递端据此去重。"""

    ntf_id: str
    op_id: str
    account_id: str
    title: str
    body: str
    due_at: int
    state: str = "pending"  # pending | sent | cancelled
    attempts: int = 0
    created_at: int = 0
    sent_at: Optional[int] = None
    origin: str = "native"

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> "Notification":
        known = {f for f in cls.__dataclass_fields__}
        return cls(**{k: v for k, v in d.items() if k in known})


@dataclass
class MutationResult:
    op_id: str
    applied: bool                 # 本次是否真正产生了账本行变动
    duplicate: bool               # 是否命中已提交的同一 op（幂等重放）
    account: Account
    entry: Optional[LedgerEntry]


@dataclass
class OpProbe:
    """超时后对某个 op 在某个库上的提交痕迹探测结果。"""

    store: str
    op_id: str
    db_present: bool
    dedup_present: bool
    outbox_present: bool
    markers: list[dict[str, Any]] = field(default_factory=list)

    @property
    def classification(self) -> OutcomeClass:
        if self.db_present:
            return OutcomeClass.WRITTEN_LOST_REPLY
        return OutcomeClass.NOT_WRITTEN


@dataclass
class OpBundle:
    """一个业务操作在某一库上的全部提交点产物，用于跨库复制。"""

    op_id: str
    request: dict[str, Any]
    entry: Optional[dict[str, Any]]
    biz: Optional[dict[str, Any]]
    credential: Optional[dict[str, Any]]
    notification: Optional[dict[str, Any]]
