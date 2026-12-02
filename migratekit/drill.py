"""迁移演练剧本：``same-window-conflict-rollback``。

一个确定性的“故障窗口”，把任务要求验证的危险交错全部演一遍：

时间线（虚拟时钟，单位 ms，展示用相对秒 T+）：

- T+0.0s  代1客户端 → 旧行表库写 TX-2001(+10000)：旧库三个提交点完成后
           回包丢失（写了未回分支）；客户端探测到提交痕迹，幂等续跑。
- T+0.5s  代2客户端 G2 从新库读到回填后的账户视图 version=1（陈旧快照）。
- T+1.0s  迁移 CDC 把 TX-2001 复制进新分片 KV：提交前超时（没写分支）；
           探测无痕迹 → 安全重试，幂等落库（新库余额 10000→20000, v2）。
- T+2.0s  G2 用陈旧 expected_version=1 写 TX-2002(+20000)：CAS 版本冲突，
           事务回滚（无任何痕迹）；刷新到 v2 后重试成功（新库 40000, v3）。
- T+3.0s  CDC 把 TX-2002 复制回旧库：CP-DB 提交后回包丢失（写了未回）；
           探测确认后幂等补齐 dedup/outbox（旧库收敛到 40000, v3）。
- T+3.9s  回退决策前，代2在途请求 TX-2003(+30000) 发往新库：CP-DB 已提交
           （新库 70000, v4）但回包丢失，dedup/outbox 尚未提交。
- T+4.0s  迁移切流**回退到旧库**；代理按当前路由用**同一去重凭据**
           IDEM-TX-2003 把 TX-2003 重发到旧库并走完三个提交点（旧库 70000, v4）。
           → 同一逻辑写入在两库各有一份提交，靠稳定 ID + 双向同步收敛为一次。
- T+5.0s  同凭据 IDEM-DUP-X 被两代代客户端以**不同请求体**分别提交：
           旧库 TX-4001(+4000, fpA, T+5000)；新库 TX-4002(+9999, fpB, T+5100)。
           对账检出跨库同键异体冲突；裁决“先提交者胜”=TX-4001，
           对新库负方 TX-4002 做**补偿回退**（反向分录 LE-REV-TX-4002 -9999）、
           取消 NTF-TX-4002、凭据映射改判赢家；随后双向 drain 追平。
- T+20s   通知泵在两库 outbox 上补送：注入 NTF-TX-2003 投递回包丢失
           （接收端已去重入账）→ 下一轮补送被 ntf_id 去重；
           新库 outbox 副本再整体投递一轮，接收端全部去重。

最终硬断言（由 :func:`run_drill` 校验并写入 drill-report.json）：

- 两库账户余额都等于 canonical 去重业务和 = 74000；
- canonical op 恰为 TX-SEED/TX-2001/TX-2002/TX-2003/TX-4001，TX-4002 已回退；
- 全局不同通知送达恰为 4 个（NTF-TX-2001/2002/2003/4001），NTF-TX-4002 已取消未送达；
- 发送尝试 9 次、收件箱去重副本 5 份，但每个通知只算一次；
- 最终只读对账 0 FAIL。
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Optional

from .errors import RpcTimeout, VersionConflict
from .faults import FaultPlan, FaultRule, FaultMode
from .lab import open_lab
from .migration import RoutingTable
from .model import (
    Clock,
    OutcomeClass,
    RoutePhase,
    Account,
    WriteRequest,
    entry_id_of,
    ntf_id_of,
)
from .notify import NotifierPump
from .reconcile import ConflictResolver, Reconciler
from .service import ClientCaller, WriteService

SCENARIO_ID = "same-window-conflict-rollback"
BASE_TS = 1_760_000_000_000  # 虚拟时钟起点

EXPECTED_FINAL_BALANCE = 74_000
EXPECTED_CANONICAL_OPS = [
    "TX-SEED", "TX-2001", "TX-2002", "TX-2003", "TX-4001",
]
EXPECTED_NOTIFICATIONS = [
    "NTF-TX-2001", "NTF-TX-2002", "NTF-TX-2003", "NTF-TX-4001",
]
EXPECTED_SEND_ATTEMPTS = 9
EXPECTED_INBOX_DUPLICATES = 5


@dataclass
class DrillReport:
    scenario: str
    workdir: str
    passed: bool
    lines: list[str] = field(default_factory=list)
    assertions: list[dict[str, Any]] = field(default_factory=list)
    fault_events: list[dict[str, Any]] = field(default_factory=list)
    rollbacks: list[dict[str, Any]] = field(default_factory=list)
    resolutions: list[dict[str, Any]] = field(default_factory=list)
    pump_stats: dict[str, Any] = field(default_factory=dict)
    reconcile: Optional[dict[str, Any]] = None
    counts: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "scenario": self.scenario,
            "workdir": self.workdir,
            "passed": self.passed,
            "assertions": self.assertions,
            "fault_events": self.fault_events,
            "rollbacks": self.rollbacks,
            "resolutions": self.resolutions,
            "pump_stats": self.pump_stats,
            "reconcile": self.reconcile,
            "counts": self.counts,
            "transcript": self.lines,
        }

    def write_json(self, path: str | Path) -> None:
        Path(path).write_text(
            json.dumps(self.to_dict(), ensure_ascii=False, indent=2), encoding="utf-8"
        )


def build_fault_plan() -> FaultPlan:
    return FaultPlan(rules=[
        FaultRule(
            target="old-row", op_id="TX-2001", point="db",
            mode=FaultMode.DROP_REPLY_AFTER_COMMIT, times=1,
            note="E1 代1客户端写旧库：CP-DB 已提交，响应丢失（写了未回）",
        ),
        FaultRule(
            target="new-kv", op_id="TX-2001", point="db",
            mode=FaultMode.ABORT_BEFORE_COMMIT, times=1,
            note="E2 CDC 写入新库：提交前超时，事务回滚（没写）",
        ),
        FaultRule(
            target="old-row", op_id="TX-2002", point="db",
            mode=FaultMode.DROP_REPLY_AFTER_COMMIT, times=1,
            note="E4 CDC 回复制 TX-2002 到旧库：CP-DB 已提交，响应丢失",
        ),
        FaultRule(
            target="new-kv", op_id="TX-2003", point="db",
            mode=FaultMode.DROP_REPLY_AFTER_COMMIT, times=1,
            note="E5 回退前在途请求 TX-2003 写新库：CP-DB 已提交，响应丢失",
        ),
        FaultRule(
            target="bus", op_id="TX-2003", point="deliver",
            mode=FaultMode.BUS_REPLY_LOST_AFTER_DISPATCH, times=1,
            note="E7 NTF-TX-2003 已投递接收端，但投递回包丢失",
        ),
    ])


def run_drill(
    workdir: str | Path = ".migrate-lab",
    *,
    reset: bool = True,
    emit: Optional[Callable[[str], None]] = print,
) -> DrillReport:
    out_lines: list[str] = []

    def log(msg: str = "") -> None:
        out_lines.append(msg)
        if emit is not None:
            emit(msg)

    assertions: list[dict[str, Any]] = []

    def check(name: str, cond: bool, detail: str = "") -> bool:
        assertions.append({"name": name, "ok": bool(cond), "detail": detail})
        log(f"      {'✔ PASS' if cond else '✘ FAIL'} 断言｜{name}｜{detail}")
        if not cond:
            raise DrillAssertionError(f"演练断言失败: {name} ({detail})")
        return bool(cond)

    report = DrillReport(SCENARIO_ID, str(Path(workdir)), False)
    plan = build_fault_plan()
    clk = Clock(start_ms=BASE_TS)
    lab = open_lab(workdir, reset=reset, faults=plan, clock=clk)
    rollbacks: list[dict[str, Any]] = []

    def t_label(rel_ms: int) -> str:
        return f"T+{rel_ms / 1000:.1f}s"

    def step(rel_ms: int, title: str) -> None:
        clk.set(BASE_TS + rel_ms)
        log("")
        log(f"── [{t_label(rel_ms)}] {title}")
        log(f"   虚拟时钟={clk.now_ms()}")

    try:
        log("=" * 78)
        log("迁移演练：行表库 → 分片键值库 ｜ 场景：同窗口两边写入冲突 + 回退")
        log("=" * 78)
        log(f"工作目录: {lab.workdir}")
        log(f"分片数: {lab.shard_count}（按账户分区路由）")
        log("故障剧本: 5 条规则（2 个提交前/后超时分支 + 2 个跨库写后回包丢失 "
            "+ 1 个通知回包丢失）")

        # -- 0. 旧库种子：期初账户 + 一笔历史已完成写入（无通知） ---------------
        step(0, "准备：旧行表库播种账户 acct-merchant（期初 0）与历史 op TX-SEED +10000")
        lab.old.seed_account(Account("acct-merchant", "商户结算账户", 0, 0))
        seed_req = WriteRequest(
            op_id="TX-SEED", account_id="acct-merchant", delta=10_000,
            idem_key="IDEM-SEED", reason="期初入账", notify=False, client_gen="seed",
        )
        WriteService(lab.old, clk).submit(seed_req)
        check("种子后旧库余额=10000/version=1",
              lab.old.get_account("acct-merchant").balance == 10_000
              and lab.old.get_account("acct-merchant").version == 1)

        # -- 1. 全量回填 + 进入双库同接窗口 -----------------------------------
        step(0, "迁移阶段 baseline：全量快照回填旧库 → 新分片 KV，建立 CDC 水位")
        bf = lab.mig.backfill()
        log(f"   回填统计: 账户={bf.accounts} 分录={bf.entries} 业务行={bf.biz} "
            f"凭据={bf.credentials} outbox={bf.outbox} 旧库CP序号={bf.old_cp_seq}")
        check("回填后新库账户余额=10000/version=1",
              lab.new.get_account("acct-merchant").balance == 10_000
              and lab.new.get_account("acct-merchant").version == 1)
        routing = RoutingTable(RoutePhase.DUAL)
        lab.mig.set_phase(RoutePhase.DUAL)
        log("   路由表进入 DUAL：g1 代客户端 → old-row；g2 代客户端 → new-kv")

        # -- E1. 代1 → 旧库，写后回包丢失，判定“写了未回”并幂等续跑 ----------
        step(0, "E1 代1客户端(g1) → 旧行表库：TX-2001 +10000，提交后回包丢失")
        req1 = WriteRequest(
            op_id="TX-2001", account_id="acct-merchant", delta=10_000,
            reason="代1: 商户收款 ¥100.00", notify=True,
            notify_delay_ms=1_500, client_gen="g1",
        )
        call1 = ClientCaller(clk).call(lab.old, req1)
        log(f"   客户端结果: classification={call1.classification.value} attempts={call1.attempts}")
        log(f"   判定说明: {call1.note}")
        if call1.probe is not None:
            log(f"   探测旧库 TX-2001: db={call1.probe.db_present} "
                f"dedup={call1.probe.dedup_present} outbox={call1.probe.outbox_present} "
                f"markers={len(call1.probe.markers)}")
        check("E1 超时被判定为 写了未回(written_lost_reply)",
              call1.classification == OutcomeClass.WRITTEN_LOST_REPLY)
        check("E1 续跑后旧库余额=20000/version=2",
              lab.old.get_account("acct-merchant").balance == 20_000
              and lab.old.get_account("acct-merchant").version == 2)
        check("E1 去重凭据 IDEM-TX-2001 唯一绑定 TX-2001",
              (c := lab.old.get_credential("IDEM-TX-2001")) is not None
              and c.op_id == "TX-2001")
        check("E1 通知 NTF-TX-2001 仅一条且 pending",
              (n := lab.old.get_outbox("NTF-TX-2001")) is not None and n.state == "pending")
        check("E1 账本行 LE-TX-2001 仅一条（未因超时重试多算）",
              len([e for e in lab.old.list_entries() if e.op_id == "TX-2001"
                   and e.reversal_of is None]) == 1)

        # -- E2. G2 陈旧读视图（回填版本 v1） ----------------------------------
        step(500, "E2-pre 代2客户端(g2) 从新库读取账户视图（此刻新库仍为回填态 v1）")
        g2_view = lab.new.get_account("acct-merchant")
        log(f"   G2 本地视图: balance={g2_view.balance} version={g2_view.version}")
        check("G2 持有陈旧视图 version=1", g2_view.version == 1 and g2_view.balance == 10_000)

        # -- E2. CDC old→new，提交前超时（没写），探测后安全重试 --------------
        step(1_000, "E2 迁移同步 old→new：复制 TX-2001 到新库，提交前超时（没写分支）")
        try:
            stats_o2n_first = lab.mig.sync_old_to_new_once()
            log(f"   首轮同步未触发故障？ops={stats_o2n_first.ops}")
        except RpcTimeout as exc:
            ev = plan.events[-1]
            probe = lab.new.probe_op("TX-2001")
            log(f"   捕获超时: scope={exc.scope} mode={ev.mode} committed_on_server={exc.committed_on_server}")
            log(f"   探测新库 TX-2001: db={probe.db_present} dedup={probe.dedup_present} "
                f"outbox={probe.outbox_present}")
            log(f"   => 判定: {probe.classification.value}（{exc}）")
            check("E2 超时判定为 没写(not_written)",
                  probe.classification.value == "not_written")
            check("E2 新库无任何 TX-2001 提交痕迹",
                  not probe.db_present and not probe.dedup_present
                  and not probe.outbox_present)
            rollbacks.append({
                "window": "E2", "store": "new-kv", "op_id": "TX-2001",
                "kind": "abort_before_commit_rollback",
                "detail": "提交钩子超时，事务 ROLLBACK，确认未写后重试",
            })
            stats_o2n = lab.mig.sync_old_to_new_once()
            log(f"   按“没写”判定用同一 bundle 安全重试: ops={stats_o2n.ops} "
                f"points_applied={stats_o2n.points_applied} "
                f"points_duplicate={stats_o2n.points_duplicate}")
        check("E2 重试后新库余额=20000/version=2",
              lab.new.get_account("acct-merchant").balance == 20_000
              and lab.new.get_account("acct-merchant").version == 2)
        p2 = lab.new.probe_op("TX-2001")
        check("E2 新库三个提交点齐备", p2.db_present and p2.dedup_present and p2.outbox_present)
        check("E2 新库账本行仅一条",
              len([e for e in lab.new.list_entries() if e.op_id == "TX-2001"
                   and e.reversal_of is None]) == 1)

        # -- E3. G2 陈旧 CAS 冲突 → 事务回滚 → 刷新重试成功 --------------------
        step(2_000, "E3 代2客户端 → 新库：TX-2002 +20000 携带陈旧 expected_version=1")
        req2 = WriteRequest(
            op_id="TX-2002", account_id="acct-merchant", delta=20_000,
            reason="代2: 商户收款 ¥200.00（基于旧版本视图）", notify=True,
            expected_version=g2_view.version, client_gen="g2",
        )
        conflict_seen: Optional[VersionConflict] = None
        try:
            WriteService(lab.new, clk).submit(req2)
        except VersionConflict as exc:
            conflict_seen = exc
            log(f"   预期冲突: {exc}")
            probe_bad = lab.new.probe_op("TX-2002")
            log(f"   冲突回滚后探测 TX-2002: db={probe_bad.db_present} "
                f"dedup={probe_bad.dedup_present} outbox={probe_bad.outbox_present}")
            check("E3 CAS 版本冲突被识别(expected=1 actual=2)",
                  exc.expected == 1 and exc.actual == 2)
            check("E3 冲突事务回滚：新库无 TX-2002 任何痕迹",
                  not probe_bad.db_present and not probe_bad.dedup_present)
            rollbacks.append({
                "window": "E3", "store": "new-kv", "op_id": "TX-2002",
                "kind": "cas_version_conflict_rollback",
                "detail": f"expected_version=1 vs actual={exc.actual}，CP-DB 事务回滚",
            })
        check("E3 确实发生了版本冲突并回滚", conflict_seen is not None)

        refreshed = lab.new.get_account("acct-merchant")
        log(f"   G2 刷新视图: balance={refreshed.balance} version={refreshed.version}")
        req2_retry = WriteRequest(
            op_id="TX-2002", account_id="acct-merchant", delta=20_000,
            reason="代2: 商户收款 ¥200.00（刷新版本后重试）", notify=True,
            expected_version=refreshed.version, client_gen="g2",
        )
        out2 = WriteService(lab.new, clk).submit(req2_retry)
        log(f"   刷新后重试成功: 新库余额={out2.mutation.account.balance} "
            f"version={out2.mutation.account.version}")
        check("E3 重试后新库余额=40000/version=3",
              lab.new.get_account("acct-merchant").balance == 40_000
              and lab.new.get_account("acct-merchant").version == 3)
        check("E3 TX-2002 凭据/通知各一条",
              lab.new.get_credential("IDEM-TX-2002") is not None
              and lab.new.get_outbox("NTF-TX-2002") is not None)

        # -- E4. CDC new→old，写后回包丢失（写了未回），幂等补齐 --------------
        step(3_000, "E4 迁移同步 new→old：复制 TX-2002 回旧库，CP-DB 提交后回包丢失")
        try:
            lab.mig.sync_new_to_old_once()
        except RpcTimeout as exc:
            ev = plan.events[-1]
            probe = lab.old.probe_op("TX-2002")
            log(f"   捕获超时: scope={exc.scope} mode={ev.mode} committed_on_server={exc.committed_on_server}")
            log(f"   探测旧库 TX-2002: db={probe.db_present} dedup={probe.dedup_present} "
                f"outbox={probe.outbox_present} markers={len(probe.markers)}")
            check("E4 超时判定为 写了未回", probe.classification.value == "written_lost_reply")
            check("E4 旧库 CP-DB 已 durable（余额已含 +20000）",
                  lab.old.get_account("acct-merchant").balance == 40_000)
            stats_n2o = lab.mig.sync_new_to_old_once()
            log(f"   探测确认已写，重跑同步幂等补齐 dedup/outbox: ops={stats_n2o.ops} "
                f"dup={stats_n2o.points_duplicate} applied={stats_n2o.points_applied}")
        check("E4 收敛后旧库余额=40000/version=3",
              lab.old.get_account("acct-merchant").balance == 40_000
              and lab.old.get_account("acct-merchant").version == 3)
        p4 = lab.old.probe_op("TX-2002")
        check("E4 旧库三个提交点齐备且账本行唯一",
              p4.db_present and p4.dedup_present and p4.outbox_present
              and len([e for e in lab.old.list_entries() if e.op_id == "TX-2002"
                       and e.reversal_of is None]) == 1)

        # -- E5. 回退窗口 + 同一凭据跨库碰撞 TX-2003 ---------------------------
        step(3_900, "E5a 回退决策前：代2在途请求 TX-2003 +30000 发往新库，提交后超时")
        clk.set(BASE_TS + 3_900)
        req3 = WriteRequest(
            op_id="TX-2003", account_id="acct-merchant", delta=30_000,
            reason="代2: 在途支付 ¥300.00", notify=True, notify_delay_ms=3_000,
            client_gen="g2",
        )
        try:
            WriteService(lab.new, clk).submit(req3)
        except RpcTimeout as exc:
            ev = plan.events[-1]
            probe3n = lab.new.probe_op("TX-2003")
            log(f"   捕获超时: mode={ev.mode} committed_on_server={exc.committed_on_server}")
            log(f"   探测新库 TX-2003: db={probe3n.db_present} dedup={probe3n.dedup_present} "
                f"outbox={probe3n.outbox_present}")
            check("E5a 新库判定为 写了未回（CP-DB 已提交）",
                  probe3n.classification.value == "written_lost_reply")
            check("E5a 新库余额=70000/version=4（账本行已生效）",
                  lab.new.get_account("acct-merchant").balance == 70_000
                  and lab.new.get_account("acct-merchant").version == 4)
            check("E5a 超时停在 CP-DB 之后：dedup/outbox 尚未提交",
                  not probe3n.dedup_present and not probe3n.outbox_present)

        step(4_000, "E5b 迁移切流回退 → old-row；代理用同一去重凭据 IDEM-TX-2003 重发到旧库")
        routing.set_phase(RoutePhase.ROLLBACK)
        lab.mig.set_phase(RoutePhase.ROLLBACK)
        log(f"   路由表阶段=ROLLBACK：g2 当前路由 -> {routing.route('g2')}")
        check("回退后 g2 客户端被路由到旧库", routing.route("g2") == "old-row")
        out3_old = WriteService(lab.old, clk).submit(req3)
        log(f"   旧库重发完成: 旧库余额={out3_old.mutation.account.balance} "
            f"version={out3_old.mutation.account.version} "
            f"凭据重复={out3_old.credential_duplicate} outbox重复={out3_old.outbox_duplicate}")
        check("E5b 旧库余额=70000/version=4（同一笔 TX-2003 在旧库独立提交）",
              lab.old.get_account("acct-merchant").balance == 70_000
              and lab.old.get_account("acct-merchant").version == 4)
        check("E5b 旧库 IDEM-TX-2003 绑定同一 op 与同一指纹",
              (c3 := lab.old.get_credential("IDEM-TX-2003")) is not None
              and c3.op_id == "TX-2003" and c3.fingerprint == req3.fingerprint)
        check("E5b 旧库 NTF-TX-2003 已入 outbox（due=T+7.0s）",
              (n3 := lab.old.get_outbox("NTF-TX-2003")) is not None
              and n3.due_at == BASE_TS + 7_000 and n3.state == "pending")
        rollbacks.append({
            "window": "E5", "store": "old-row+new-kv", "op_id": "TX-2003",
            "kind": "rollback_reroute_same_credential",
            "detail": "切流回退窗口内同一 idem 跨库各提交一次；靠稳定 ID/幂等复制收敛为一笔",
        })

        # -- E6. 同凭据不同体跨库冲突 + 对账检出 + 补偿回退 ---------------------
        step(5_000, "E6a 冲突窗口：代1用 IDEM-DUP-X 提交 TX-4001 +4000（指纹A）到旧库")
        clk.set(BASE_TS + 5_000)
        req4a = WriteRequest(
            op_id="TX-4001", account_id="acct-merchant", delta=4_000,
            idem_key="IDEM-DUP-X", reason="代1: 同凭据冲突体A ¥40.00",
            notify=True, client_gen="g1",
        )
        WriteService(lab.old, clk).submit(req4a)
        check("E6a 旧库 TX-4001 提交后余额=74000/version=5",
              lab.old.get_account("acct-merchant").balance == 74_000
              and lab.old.get_account("acct-merchant").version == 5)

        step(5_100, "E6b 同一窗口：代2用同一 IDEM-DUP-X 但不同请求体 TX-4002 +9999（指纹B）到新库")
        clk.set(BASE_TS + 5_100)
        req4b = WriteRequest(
            op_id="TX-4002", account_id="acct-merchant", delta=9_999,
            idem_key="IDEM-DUP-X", reason="代2: 同凭据冲突体B ¥99.99",
            notify=True, client_gen="g2",
        )
        WriteService(lab.new, clk).submit(req4b)
        check("E6b 新库 TX-4002 本地提交后余额=79999/version=5",
              lab.new.get_account("acct-merchant").balance == 79_999
              and lab.new.get_account("acct-merchant").version == 5)
        log("   两库此刻各自认为 IDEM-DUP-X 绑定自己的 op —— 跨库去重冲突成立")

        reconciler = Reconciler(str(lab.workdir), lab.old, lab.new, lab.ledger, clk)
        conflicts = reconciler.detect_conflicts()
        log(f"   对账检出跨库凭据冲突 {len(conflicts)} 个: "
            f"{[c.idem_key for c in conflicts]}")
        for c in conflicts:
            for m in c.mappings:
                log(f"     - {c.idem_key} @ {m.store}: {m.credential.op_id} "
                    f"fp={m.credential.fingerprint} created_at={m.credential.created_at}")
        check("对账检出恰好 1 个同键异体冲突 IDEM-DUP-X",
              len(conflicts) == 1 and conflicts[0].idem_key == "IDEM-DUP-X")

        rep_before = reconciler.run()
        fail_ids = [c.cid for c in rep_before.failures]
        log(f"   修复前只读对账: FAIL={rep_before.counts()['FAIL']} 项 -> {fail_ids}")
        check("修复前对账确实报出冲突/收敛类 FAIL",
              "cross-idem" in fail_ids and "canonical-ledger" in fail_ids)

        step(5_200, "E6c 对账裁决：先提交者胜（TX-4001@T+5000），负方 TX-4002 补偿回退")
        resolver = ConflictResolver(lab.old, lab.new, clk)
        actions = resolver.resolve(conflicts)
        for a in actions:
            d = a.__dict__
            report.resolutions.append(d)
            log(f"   裁决动作: idem={a.idem_key} winner={a.winner_op} "
                f"loser={a.loser_store}:{a.loser_op} 补偿分录={a.compensation_entry} "
                f"取消通知={a.notification_cancelled} 凭据改判={a.redirected}")
        check("裁决产生 1 个动作且赢家=TX-4001",
              len(actions) == 1 and actions[0].winner_op == "TX-4001")
        act = actions[0]
        check("负方新库追加补偿分录 LE-REV-TX-4002=-9999",
              act.compensation_entry == "LE-REV-TX-4002"
              and (rev := lab.new.get_entry("LE-REV-TX-4002")) is not None
              and rev.delta == -9_999 and rev.reversal_of == "TX-4002")
        check("负方通知 NTF-TX-4002 被取消（不进入补送）",
              act.notification_cancelled == "NTF-TX-4002"
              and lab.new.get_outbox("NTF-TX-4002").state == "cancelled")
        check("新库凭据映射已改判赢家 TX-4001",
              lab.new.get_credential("IDEM-DUP-X").op_id == "TX-4001"
              and lab.new.get_credential("IDEM-DUP-X").fingerprint == req4a.fingerprint)
        check("新库业务行 TX-4002 标记 rolled_back",
              lab.new.get_biz("TX-4002")["status"] == "rolled_back")
        rollbacks.append({
            "window": "E6", "store": "new-kv", "op_id": "TX-4002",
            "kind": "compensation_rollback",
            "detail": "同键异体冲突判负，追加反向分录 -9999、取消 NTF-TX-4002、凭据改判",
        })

        # -- 双向 drain 追平 ---------------------------------------------------
        step(5_300, "迁移同步 drain：双向追平 E5/E6 产生的全部原生 op")
        o2n, n2o = lab.mig.drain(rounds=8)
        log(f"   drain old->new: ops={o2n.ops} applied={o2n.points_applied} "
            f"dup={o2n.points_duplicate} skip_rolled_back={o2n.skipped_rolled_back}")
        log(f"   drain new->old: ops={n2o.ops} applied={n2o.points_applied} "
            f"dup={n2o.points_duplicate} skip_rolled_back={n2o.skipped_rolled_back}")

        check("drain 后旧库余额=74000", lab.old.get_account("acct-merchant").balance == EXPECTED_FINAL_BALANCE)
        check("drain 后新库余额=74000（补偿+赢家复制后收敛）",
              lab.new.get_account("acct-merchant").balance == EXPECTED_FINAL_BALANCE)
        conflicts_after = Reconciler(str(lab.workdir), lab.old, lab.new, lab.ledger, clk).detect_conflicts()
        check("drain 后跨库凭据冲突清零", conflicts_after == [])

        # -- E7. 通知补送风暴：时钟推进到全部到期，两库泵各跑一轮 --------------
        step(20_000, "E7 延迟通知补送：时钟推进到 T+20s（全部到期），两库 outbox 分别泵送")
        clk.set(BASE_TS + 20_000)
        pump_old = NotifierPump(lab.old, lab.bus, clk)
        s_old_1 = pump_old.pump_once()
        log(f"   旧库泵第1轮: scanned={s_old_1.scanned} sent={s_old_1.sent} "
            f"first={s_old_1.first_delivered} dup={s_old_1.duplicate_deliveries} "
            f"ambiguous={s_old_1.ambiguous}")
        check("旧库首轮 3 条送达、NTF-TX-2003 回包丢失导致 1 次 ambiguous",
              s_old_1.sent == 3 and s_old_1.ambiguous == 1
              and s_old_1.first_delivered == 3)
        check("NTF-TX-2003 仍保持 pending 等待补送",
              lab.old.get_outbox("NTF-TX-2003").state == "pending")

        s_old_2 = pump_old.pump_once()
        log(f"   旧库泵第2轮（补送 NTF-TX-2003）: scanned={s_old_2.scanned} sent={s_old_2.sent} "
            f"dup={s_old_2.duplicate_deliveries}")
        check("旧库补送 NTF-TX-2003 被接收端去重后标记 sent",
              s_old_2.sent == 1 and s_old_2.duplicate_deliveries == 1
              and lab.old.get_outbox("NTF-TX-2003").state == "sent")

        pump_new = NotifierPump(lab.new, lab.bus, clk)
        s_new = pump_new.drain(rounds=3)
        log(f"   新库 outbox 副本泵: scanned={s_new.scanned} sent={s_new.sent} "
            f"dup={s_new.duplicate_deliveries} ambiguous={s_new.ambiguous}")
        check("新库 4 条通知副本全部投递，但接收端全部去重",
              s_new.sent == 4 and s_new.duplicate_deliveries == 4
              and s_new.first_delivered == 0)

        pump_stats = {
            "old_round1": s_old_1.__dict__,
            "old_round2": s_old_2.__dict__,
            "new_drain": s_new.__dict__,
        }
        report.pump_stats = pump_stats

        # -- 最终硬不变量 ------------------------------------------------------
        step(20_100, "最终校验：账本 canonical 求和 + 通知去重计数 + 只读对账")
        delivered = lab.ledger.delivered_ids()
        attempts = lab.ledger.attempt_rows()
        log(f"   接收端去重台账: 不同 ntf 送达={len(delivered)} 个: {sorted(delivered)}")
        log(f"   投递尝试日志: {len(attempts)} 次；结果分布="
            f"{ {o: sum(1 for a in attempts if a['outcome'] == o) for o in {a['outcome'] for a in attempts}} }")
        log(f"   内存收件箱: 收件 {len(lab.inbox.messages)} 份，其中重复副本 "
            f"{lab.inbox.duplicate_copies} 份，不同通知 {len(lab.inbox.distinct_ids())} 个")

        check("通知：全局不同送达恰为 4 个期望通知",
              delivered == set(EXPECTED_NOTIFICATIONS),
              f"delivered={sorted(delivered)}")
        check("通知：NTF-TX-4002 已取消且从未送达",
              "NTF-TX-4002" not in delivered)
        check(f"通知：发送尝试 {EXPECTED_SEND_ATTEMPTS} 次（含补送/双库副本）但不重算",
              len(attempts) == EXPECTED_SEND_ATTEMPTS,
              f"actual={len(attempts)}")
        check(f"通知：收件箱重复副本 {EXPECTED_INBOX_DUPLICATES} 份，不同通知仍为 4",
              lab.inbox.duplicate_copies == EXPECTED_INBOX_DUPLICATES
              and lab.inbox.distinct_ids() == set(EXPECTED_NOTIFICATIONS))

        # canonical op 集合（两库并集中 status=committed）
        canonical_ops = sorted({
            b["op_id"] for store in (lab.old, lab.new) for b in store.list_biz()
            if b.get("status") == "committed"
        })
        check("账本：canonical 业务 op 集合恰为 5 笔（TX-4002 已回退排除）",
              set(canonical_ops) == set(EXPECTED_CANONICAL_OPS), str(canonical_ops))
        check("账本：旧库余额 == 74000（无多算）",
              lab.old.get_account("acct-merchant").balance == EXPECTED_FINAL_BALANCE)
        check("账本：新库余额 == 74000（无多算）",
              lab.new.get_account("acct-merchant").balance == EXPECTED_FINAL_BALANCE)

        final_rep = reconciler.run()
        report.reconcile = final_rep.to_dict()
        log("")
        log(final_rep.to_text())
        check("最终只读对账 0 FAIL", final_rep.passed,
              f"failures={[c.cid for c in final_rep.failures]}")
        for c in final_rep.checks:
            if c.status == "FAIL":
                check(f"对账项 {c.cid}", False, c.detail)

        report.fault_events = plan.summary()
        report.rollbacks = rollbacks
        report.counts = {
            "final_balance_old": lab.old.get_account("acct-merchant").balance,
            "final_balance_new": lab.new.get_account("acct-merchant").balance,
            "canonical_ops": canonical_ops,
            "distinct_notifications_delivered": sorted(delivered),
            "send_attempts": len(attempts),
            "inbox_copies": len(lab.inbox.messages),
            "inbox_duplicate_copies": lab.inbox.duplicate_copies,
            "fault_events": len(plan.events),
            "rollback_events": len(rollbacks),
            "resolution_actions": len(actions),
            "reconcile_counts": final_rep.counts(),
        }
        report.passed = all(a["ok"] for a in assertions) and final_rep.passed
        log("")
        if report.passed:
            log("=" * 78)
            log("🎉 演练通过：同窗口冲突与回退后，账本余额 74000 与 canonical 完全一致，")
            log("   4 条通知各送达一次（9 次发送尝试全部被幂等/去重吸收），对账全部 PASS。")
            log("=" * 78)
        else:
            log("❌ 演练存在失败断言，见上。")
        return report

    finally:
        report.lines = out_lines
        report.fault_events = plan.summary() if not report.fault_events else report.fault_events
        lab.close()


class DrillAssertionError(RuntimeError):
    pass


def run_and_save(workdir: str | Path, *, reset: bool = True,
                emit: Optional[Callable[[str], None]] = print) -> DrillReport:
    report = run_drill(workdir, reset=reset, emit=emit)
    report.write_json(Path(workdir) / "drill-report.json")
    return report
