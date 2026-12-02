"""写入服务：把一笔客户端写入拆成三个**各自独立提交**的提交点。

顺序与职责：

1. ``CP_DB`` 数据库内变更：业务行 + 账本行分录 + 账户余额在**同一个存储事务**
   内原子提交；账本行按稳定分录 ID ``LE-<op_id>`` 幂等 apply，重复执行只命中
   已有分录，不会再次加余额；
2. ``CP_DEDUP`` 去重凭据：``idem_key -> (op_id, fingerprint)`` 独立事务提交；
   同键同体重放返回已有凭据，同键异体抛 :class:`DedupConflict`；
3. ``CP_OUTBOX`` 待补送通知：``NTF-<op_id>`` 独立事务写入 outbox。

任意两个提交点之间崩溃 / 超时，都可以用同一个 ``WriteRequest`` 幂等续跑
（每个 CP 都是“存在即跳过 / 同值即返回”），这正是“各有提交点”的意义。
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Optional

from .errors import RpcTimeout
from .model import (
    Clock,
    Credential,
    Notification,
    OpProbe,
    OutcomeClass,
    WriteRequest,
    ntf_id_of,
)


@dataclass
class SubmitOutcome:
    req: WriteRequest
    mutation: object
    credential: Credential
    credential_duplicate: bool
    notification: Optional[Notification]
    outbox_duplicate: bool
    completed_points: tuple[str, ...]


class WriteService:
    """绑定一个库（旧行表库或新分片 KV）的写入流水线。"""

    def __init__(self, store: object, clock: Clock):
        self.store = store
        self.clock = clock

    def build_notification(self, req: WriteRequest, now_ms: int) -> Notification:
        return Notification(
            ntf_id=ntf_id_of(req.op_id),
            op_id=req.op_id,
            account_id=req.account_id,
            title=f"账本行变更通知 {req.op_id}",
            body=(
                f"账户 {req.account_id} 发生业务 {req.op_id}，"
                f"账本行变动 {req.delta:+d}（{req.reason or '业务写入'}）"
            ),
            due_at=now_ms + max(0, req.notify_delay_ms),
            state="pending",
            attempts=0,
            created_at=now_ms,
            origin="native",
        )

    def submit(self, req: WriteRequest, *, origin: str = "native") -> SubmitOutcome:
        now = self.clock.now_ms()

        # 提交点 1：数据库内变更（原子）
        mutation = self.store.commit_mutation(req, now, origin=origin)

        # 提交点 2：去重凭据（独立事务）
        cred = Credential(
            idem_key=req.idem_key,
            op_id=req.op_id,
            fingerprint=req.fingerprint,
            account_id=req.account_id,
            status="committed",
            created_at=now,
            origin=origin,
        )
        saved_cred, cred_dup = self.store.commit_credential(cred, now, origin=origin)

        # 提交点 3：需要补送的通知（独立事务）
        notification: Optional[Notification] = None
        outbox_dup = False
        if req.notify:
            note = self.build_notification(req, now)
            notification, outbox_dup = self.store.commit_outbox(
                note, now, origin=origin
            )

        points = ("db", "dedup", "outbox") if req.notify else ("db", "dedup")
        return SubmitOutcome(
            req=req,
            mutation=mutation,
            credential=saved_cred,
            credential_duplicate=cred_dup,
            notification=notification,
            outbox_duplicate=outbox_dup,
            completed_points=tuple(points),
        )


@dataclass
class CallResult:
    """一次客户端调用（含超时判定与幂等续跑）的结果。"""

    req: WriteRequest
    ok: bool
    classification: OutcomeClass
    attempts: int
    outcome: Optional[SubmitOutcome]
    probe: Optional[OpProbe]
    timeout: Optional[RpcTimeout] = None
    resumed: bool = False
    note: str = ""


class TimeoutResolver:
    """跨库超时判定器：探测提交痕迹，区分“没写”与“写了未回”。"""

    @staticmethod
    def classify(store: object, op_id: str) -> tuple[OutcomeClass, OpProbe]:
        probe = store.probe_op(op_id)
        return probe.classification, probe

    @staticmethod
    def resolve_and_resume(service: WriteService, req: WriteRequest) -> CallResult:
        """超时后的标准处理：

        1. 探测目标库的稳定提交痕迹；
        2. ``NOT_WRITTEN``   -> 安全重试同一请求（三个 CP 幂等）；
        3. ``WRITTEN_LOST_REPLY`` -> 不重复执行业务，只幂等补齐未完成的提交点；
           （两种情况在实现上都是再跑一次幂等流水线，但判定与审计含义不同，
            且演练会断言分支与痕迹。）
        """
        store = service.store
        try:
            cls, probe = TimeoutResolver.classify(store, req.op_id)
        except Exception as exc:  # 探测本身失败：交对账幂等恢复
            return CallResult(
                req=req, ok=False, classification=OutcomeClass.UNKNOWN,
                attempts=1, outcome=None, probe=None, note=f"探测失败: {exc}",
            )

        timeout: Optional[RpcTimeout] = None
        # 调用方通常在捕获 RpcTimeout 后调用本方法；这里再跑一次幂等流水线。
        outcome = service.submit(req)
        note = (
            "探测无任何提交痕迹 => 没写，已用同一去重凭据重试"
            if cls == OutcomeClass.NOT_WRITTEN
            else "探测到账本行/提交标记 => 写了未回，已幂等补齐后续提交点"
        )
        return CallResult(
            req=req, ok=True, classification=cls, attempts=2,
            outcome=outcome, probe=probe, resumed=True, note=note,
        )


class ClientCaller:
    """模拟一代客户端：同步调用写入服务，超时后做落库判定与幂等续跑。"""

    def __init__(self, clock: Clock):
        self.clock = clock

    def call(self, store: object, req: WriteRequest) -> CallResult:
        service = WriteService(store, self.clock)
        try:
            outcome = service.submit(req)
            return CallResult(
                req=req, ok=True, classification=OutcomeClass.COMMITTED,
                attempts=1, outcome=outcome, probe=None,
                note="一次成功，三个提交点均已提交",
            )
        except RpcTimeout as exc:
            result = TimeoutResolver.resolve_and_resume(service, req)
            result.timeout = exc
            return result
