"""对账与冲突修复。

对账命令对两个库做只读审计（``reconcile``），并可用 ``--fix`` 执行
幂等修复 / 冲突裁决。核心 invariant：

1. **账实一致**：每个账户余额 == 其全部账本行（含补偿反向分录）代数和；
   每个 op 在每个库恰好有一条正常分录（重复 apply 不会产生第二条）。
2. **凭据一致**：每条 committed 去重凭据都绑定到真实业务行、相同指纹与
   相同账本行金额；同一 idem_key 在两库只能映射同一个 op。
3. **跨库收敛**：两库账户余额相等；已提交的原生 op 双向复制齐备；
   同键不同体的跨库冲突必须被检测到并裁决（先提交者胜，负方补偿回退）。
4. **通知不重算**：全局不同 ``ntf_id`` 的送达集合 == 应发通知集合；
   被取消的通知不得送达；补送尝试次数可以大于 1，但接收端去重后
   每个通知只算一次。
"""

from __future__ import annotations

import json
from collections import defaultdict
from dataclasses import dataclass, field
from typing import Any, Optional

from .model import (
    Credential,
    LedgerEntry,
    Notification,
    WriteRequest,
    entry_id_of,
    ntf_id_of,
)
from .notify import NotifyLedger
from .service import WriteService


@dataclass
class Check:
    cid: str
    title: str
    status: str                      # PASS | FAIL | WARN | INFO
    detail: str = ""
    metrics: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {"id": self.cid, "title": self.title, "status": self.status,
                "detail": self.detail, "metrics": self.metrics}


@dataclass
class ReconcileReport:
    checks: list[Check] = field(default_factory=list)
    workdir: str = ""

    def add(self, cid: str, title: str, status: str, detail: str = "",
            **metrics: Any) -> Check:
        c = Check(cid, title, status, detail, metrics)
        self.checks.append(c)
        return c

    @property
    def failures(self) -> list[Check]:
        return [c for c in self.checks if c.status == "FAIL"]

    @property
    def warnings(self) -> list[Check]:
        return [c for c in self.checks if c.status == "WARN"]

    @property
    def passed(self) -> bool:
        return not self.failures

    def counts(self) -> dict[str, int]:
        return {s: sum(1 for c in self.checks if c.status == s)
                for s in ("PASS", "FAIL", "WARN", "INFO")}

    def to_text(self) -> str:
        icon = {"PASS": "✅ PASS", "FAIL": "❌ FAIL",
                "WARN": "⚠️  WARN", "INFO": "ℹ️  INFO"}
        lines = [f"对账报告  workdir={self.workdir}", "=" * 72]
        for c in self.checks:
            lines.append(f"[{icon[c.status]}] {c.cid}  {c.title}")
            if c.detail:
                for dl in c.detail.splitlines():
                    lines.append(f"        {dl}")
        counts = self.counts()
        lines.append("=" * 72)
        lines.append(
            f"汇总: PASS={counts['PASS']} FAIL={counts['FAIL']} "
            f"WARN={counts['WARN']} INFO={counts['INFO']}"
        )
        if self.passed:
            lines.append("结论: 对账通过 —— 冲突/回退窗口内账本与通知均未多算。")
        else:
            lines.append("结论: 发现未收敛差异，见上方 FAIL；可运行 `reconcile --fix` 修复。")
        return "\n".join(lines)

    def to_dict(self) -> dict[str, Any]:
        return {
            "workdir": self.workdir,
            "passed": self.passed,
            "counts": self.counts(),
            "checks": [c.to_dict() for c in self.checks],
        }


@dataclass
class CredentialMapping:
    store: str
    credential: Credential


@dataclass
class ConflictRecord:
    idem_key: str
    mappings: list[CredentialMapping]

    @property
    def is_conflict(self) -> bool:
        sigs = {(m.credential.op_id, m.credential.fingerprint) for m in self.mappings}
        return len(sigs) > 1


@dataclass
class ResolutionAction:
    idem_key: str
    winner_op: str
    loser_store: str
    loser_op: str
    compensation_entry: Optional[str]
    notification_cancelled: Optional[str]
    redirected: bool


class ConflictResolver:
    """同凭据跨库冲突裁决：最早提交的凭据获胜，负方补偿回退。"""

    def __init__(self, old: Any, new: Any, clock: Any):
        self.stores = {"old-row": old, "new-kv": new}
        self.clock = clock

    def detect(self) -> list[ConflictRecord]:
        by_idem: dict[str, list[CredentialMapping]] = defaultdict(list)
        for cred in self.stores["old-row"].list_credentials():
            by_idem[cred.idem_key].append(CredentialMapping("old-row", cred))
        for cred in self.stores["new-kv"].list_credentials():
            by_idem[cred.idem_key].append(CredentialMapping("new-kv", cred))
        records = [ConflictRecord(k, v) for k, v in sorted(by_idem.items())]
        return [r for r in records if r.is_conflict]

    def resolve(self, records: list[ConflictRecord]) -> list[ResolutionAction]:
        actions: list[ResolutionAction] = []
        now = self.clock.now_ms()
        for rec in records:
            ranked = sorted(
                rec.mappings,
                key=lambda m: (m.credential.created_at, m.credential.op_id, m.store),
            )
            winner = ranked[0]
            wcred = winner.credential
            for loser in ranked[1:]:
                lstore = self.stores[loser.store]
                lcred = loser.credential

                comp_id: Optional[str] = None
                entry = lstore.get_entry(entry_id_of(lcred.op_id))
                if entry is not None and entry.reversal_of is None:
                    rev = lstore.apply_compensation(
                        loser_op_id=lcred.op_id,
                        account_id=lcred.account_id,
                        reversal_delta=-entry.delta,
                        reason=(
                            f"同去重凭据 {rec.idem_key} 跨库冲突判负；"
                            f"赢家={wcred.op_id}（先提交），补偿回退 {entry.delta:+d}"
                        ),
                        now_ms=now,
                    )
                    comp_id = rev.id

                cancelled: Optional[str] = None
                ntf = lstore.get_outbox(ntf_id_of(lcred.op_id))
                if ntf is not None and ntf.state == "pending":
                    lstore.cancel_outbox(ntf.ntf_id, now)
                    cancelled = ntf.ntf_id

                redirected = False
                if lcred.op_id != wcred.op_id:
                    winner_map = Credential(
                        idem_key=rec.idem_key,
                        op_id=wcred.op_id,
                        fingerprint=wcred.fingerprint,
                        account_id=wcred.account_id,
                        status="committed",
                        created_at=now,
                        origin="reconcile",
                    )
                    lstore.resolve_credential_winner(rec.idem_key, winner_map, now)
                    redirected = True

                actions.append(ResolutionAction(
                    idem_key=rec.idem_key,
                    winner_op=wcred.op_id,
                    loser_store=loser.store,
                    loser_op=lcred.op_id,
                    compensation_entry=comp_id,
                    notification_cancelled=cancelled,
                    redirected=redirected,
                ))
        return actions


class Reconciler:
    def __init__(
        self,
        workdir: str,
        old: Any,
        new: Any,
        notify_ledger: Optional[NotifyLedger] = None,
        clock: Any = None,
    ):
        self.workdir = workdir
        self.old = old
        self.new = new
        self.ledger = notify_ledger
        self.clock = clock

    # -- 快照 ---------------------------------------------------------------

    def _snapshot(self, store: Any) -> dict[str, Any]:
        return {
            "store": store,
            "accounts": store.list_accounts(),
            "entries": store.list_entries(),
            "biz": store.list_biz(),
            "creds": store.list_credentials(),
            "outbox": store.list_outbox(),
        }

    def detect_conflicts(self) -> list[ConflictRecord]:
        return ConflictResolver(self.old, self.new, self.clock).detect()

    # -- 只读审计 -----------------------------------------------------------

    def run(self) -> ReconcileReport:
        rep = ReconcileReport(workdir=self.workdir)
        so = self._snapshot(self.old)
        sn = self._snapshot(self.new)

        self._check_ledger_integrity(rep, "old", so)
        self._check_ledger_integrity(rep, "new", sn)
        self._check_single_effect_per_op(rep, "old", so)
        self._check_single_effect_per_op(rep, "new", sn)
        self._check_credential_bindings(rep, "old", so)
        self._check_credential_bindings(rep, "new", sn)
        self._check_cross_store_balance(rep, so, sn)
        self._check_cross_idem_mapping(rep)
        self._check_cross_op_convergence(rep, so, sn)
        self._check_global_canonical_sum(rep, so, sn)
        self._check_notifications(rep, so, sn)
        self._check_phase_info(rep)
        return rep

    def _check_ledger_integrity(self, rep: ReconcileReport, tag: str, s: dict) -> None:
        store_name = s["store"].name
        bad: list[str] = []
        details: list[str] = []
        for a in s["accounts"]:
            total = sum(e.delta for e in s["entries"] if e.account_id == a.id)
            ok = total == a.balance
            details.append(
                f"账户 {a.id}({a.name}): 余额={a.balance} 分录代数和={total} "
                f"分录数={len([e for e in s['entries'] if e.account_id == a.id])} "
                f"{'一致' if ok else '不一致'}"
            )
            if not ok:
                bad.append(a.id)
        missing_acct = {e.account_id for e in s["entries"]} - {a.id for a in s["accounts"]}
        if missing_acct:
            bad.append(f"missing-account:{sorted(missing_acct)}")
        status = "PASS" if not bad else "FAIL"
        rep.add(
            f"ledger-integrity-{tag}",
            f"{'旧行表库' if tag == 'old' else '新分片KV库'}账实一致（余额=分录代数和）",
            status,
            "\n".join(details) + (f"\n异常账户: {bad}" if bad else ""),
            accounts=len(s["accounts"]), entries=len(s["entries"]),
            bad=bad,
        )

    def _check_single_effect_per_op(self, rep: ReconcileReport, tag: str, s: dict) -> None:
        """同一 op 在一个库里只能有一条正常（非补偿）账本行。"""
        by_op: dict[str, list[LedgerEntry]] = defaultdict(list)
        for e in s["entries"]:
            if e.reversal_of is None:
                by_op[e.op_id].append(e)
        dupes = {op: es for op, es in by_op.items() if len(es) > 1}
        status = "PASS" if not dupes else "FAIL"
        detail = (
            "每个 op 恰好一条正常分录（幂等 apply 未产生重复账本行）"
            if not dupes
            else f"发现重复账本行: { {k: [e.id for e in v] for k, v in dupes.items()} }"
        )
        rep.add(
            f"single-effect-{tag}",
            f"{'旧库' if tag == 'old' else '新库'}单操作账本行唯一性",
            status, detail,
            ops=len(by_op), duplicate_ops=list(dupes.keys()),
        )

    def _check_credential_bindings(self, rep: ReconcileReport, tag: str, s: dict) -> None:
        biz_by_op = {b["op_id"]: b for b in s["biz"]}
        entry_by_op = {e.op_id: e for e in s["entries"] if e.reversal_of is None}
        problems: list[str] = []
        checked = 0
        for c in s["creds"]:
            if c.status != "committed":
                continue
            checked += 1
            b = biz_by_op.get(c.op_id)
            if b is None:
                problems.append(f"凭据 {c.idem_key} -> {c.op_id} 但业务行不存在")
                continue
            if b.get("idem_key") != c.idem_key:
                problems.append(f"凭据 {c.idem_key} 与业务行 idem={b.get('idem_key')} 不一致")
            try:
                req_fp = json.loads(b.get("request_json", "{}")).get("fingerprint")
            except json.JSONDecodeError:
                req_fp = None
            if req_fp != c.fingerprint:
                problems.append(f"凭据指纹与请求指纹不一致 idem={c.idem_key}")
            e = entry_by_op.get(c.op_id)
            if e is None:
                problems.append(f"凭据 {c.idem_key} -> {c.op_id} 但账本行缺失")
        status = "PASS" if not problems else "FAIL"
        rep.add(
            f"credential-binding-{tag}",
            f"{'旧库' if tag == 'old' else '新库'}去重凭据绑定完整且指纹一致",
            status,
            f"校验 committed 凭据 {checked} 条"
            + ("" if not problems else "\n" + "\n".join(problems)),
            credentials=len(s["creds"]), problems=problems,
        )

    def _check_cross_store_balance(self, rep: ReconcileReport, so: dict, sn: dict) -> None:
        bo = {a.id: a for a in so["accounts"]}
        bn = {a.id: a for a in sn["accounts"]}
        ids = sorted(set(bo) | set(bn))
        diffs = []
        lines = []
        for aid in ids:
            ao, an = bo.get(aid), bn.get(aid)
            if ao is None or an is None:
                diffs.append(f"{aid}: 仅存在于 {'old' if ao else 'new'}")
                lines.append(f"账户 {aid}: old={ao.balance if ao else '-'} new={an.balance if an else '-'} 单边存在")
            elif ao.balance != an.balance:
                diffs.append(f"{aid}: old={ao.balance} new={an.balance}")
                lines.append(f"账户 {aid}: old={ao.balance} new={an.balance} 余额不一致")
            else:
                lines.append(f"账户 {aid}: 两库余额均为 {ao.balance}（version old={ao.version} new={an.version}）")
        rep.add(
            "cross-balance", "跨库账户余额收敛（旧行表库 == 新分片 KV）",
            "PASS" if not diffs else "FAIL",
            "\n".join(lines), diffs=diffs,
        )

    def _check_cross_idem_mapping(self, rep: ReconcileReport) -> None:
        conflicts = self.detect_conflicts()
        if not conflicts:
            # 统计映射一致的凭据键
            old_map = {c.idem_key: c for c in self.old.list_credentials()}
            new_map = {c.idem_key: c for c in self.new.list_credentials()}
            shared = sorted(set(old_map) & set(new_map))
            rep.add(
                "cross-idem", "跨库去重凭据映射一致（同 idem_key 绑定同 op/指纹）",
                "PASS",
                f"两库共有凭据键 {len(shared)} 个，映射全部一致；无同键不同体冲突。",
                shared_keys=len(shared),
            )
        else:
            detail = []
            for r in conflicts:
                maps = " | ".join(
                    f"{m.store}:{m.credential.op_id}(fp={m.credential.fingerprint},"
                    f"created_at={m.credential.created_at})" for m in r.mappings
                )
                detail.append(f"idem={r.idem_key} 冲突 -> {maps}")
            rep.add(
                "cross-idem", "跨库去重凭据映射一致（发现同键不同体冲突）",
                "FAIL", "\n".join(detail) + "\n处理: `reconcile --fix` 将按先提交者胜做补偿回退。",
                conflicts=[r.idem_key for r in conflicts],
            )

    def _check_cross_op_convergence(self, rep: ReconcileReport, so: dict, sn: dict) -> None:
        bo = {b["op_id"]: b for b in so["biz"]}
        bn = {b["op_id"]: b for b in sn["biz"]}
        eo = {e.op_id: e for e in so["entries"] if e.reversal_of is None}
        en = {e.op_id: e for e in sn["entries"] if e.reversal_of is None}
        only_old, only_new, mismatch = [], [], []
        for op in sorted(set(bo) | set(bn)):
            b_o, b_n = bo.get(op), bn.get(op)
            if b_o and b_n:
                d_o = eo.get(op).delta if eo.get(op) else None
                d_n = en.get(op).delta if en.get(op) else None
                if d_o != d_n:
                    mismatch.append(f"{op}: delta old={d_o} new={d_n}")
                if b_o.get("idem_key") != b_n.get("idem_key"):
                    mismatch.append(f"{op}: idem 不一致 {b_o.get('idem_key')} vs {b_n.get('idem_key')}")
            elif b_o and b_o.get("status") == "committed":
                only_old.append(op)
            elif b_n and b_n.get("status") == "committed":
                only_new.append(op)
        # 已提交 op 单边存在 = 同步滞后/缺失；rolled_back 单边是补偿场景的正常终态
        status = "PASS" if not (mismatch or only_old or only_new) else "FAIL"
        detail = [
            f"两库共有业务 op {len(set(bo) & set(bn))} 个，产物一致。",
        ]
        if only_old:
            detail.append(f"仅旧库有已提交 op（未复制到新库）: {only_old}")
        if only_new:
            detail.append(f"仅新库有已提交 op（未复制到旧库）: {only_new}")
        if mismatch:
            detail.append("产物不一致: " + "; ".join(mismatch))
        rolled_back_new = [op for op, b in bn.items() if b.get("status") == "rolled_back"]
        rolled_back_old = [op for op, b in bo.items() if b.get("status") == "rolled_back"]
        if rolled_back_new or rolled_back_old:
            detail.append(
                f"已裁决回退的 op（保留补偿分录，不计入 canonical）: "
                f"old={rolled_back_old} new={rolled_back_new}"
            )
        rep.add(
            "cross-op", "跨库业务操作收敛（已提交 op 双向齐备且金额一致）",
            status, "\n".join(detail),
            only_old=only_old, only_new=only_new, mismatch=mismatch,
            rolled_back_old=rolled_back_old, rolled_back_new=rolled_back_new,
        )

    def _check_global_canonical_sum(self, rep: ReconcileReport, so: dict, sn: dict) -> None:
        """全局 canonical 账本：只统计两库并集中 status=committed 的 op，
        每个 op 只算一次（按 op_id 去重），再与两库余额比对。"""
        canonical_delta: dict[str, int] = defaultdict(int)
        canonical_ops: set[str] = set()
        for s in (so, sn):
            for b in s["biz"]:
                if b.get("status") != "committed":
                    continue
                op = b["op_id"]
                if op in canonical_ops:
                    continue
                canonical_ops.add(op)
                try:
                    req = json.loads(b.get("request_json", "{}"))
                    canonical_delta[b["account_id"]] += int(req.get("delta", 0))
                except (json.JSONDecodeError, ValueError):
                    canonical_delta[b["account_id"]] += 0
        problems = []
        lines = []
        for aid in sorted(set(canonical_delta) | {a.id for a in so["accounts"]} | {a.id for a in sn["accounts"]}):
            canon = canonical_delta.get(aid, 0)
            bo = next((a.balance for a in so["accounts"] if a.id == aid), None)
            bn = next((a.balance for a in sn["accounts"] if a.id == aid), None)
            ok = canon == bo == bn
            lines.append(
                f"账户 {aid}: canonical(去重后业务 op 代数和)={canon}；"
                f"旧库余额={bo}；新库余额={bn} -> {'相等' if ok else '多算/少算!'}"
            )
            if not ok:
                problems.append(aid)
        rep.add(
            "canonical-ledger", "全局账本不重算（canonical op 去重求和 == 两库余额）",
            "PASS" if not problems else "FAIL",
            "\n".join(lines),
            canonical_ops=sorted(canonical_ops), canonical_total=dict(canonical_delta),
            problems=problems,
        )

    def _check_notifications(self, rep: ReconcileReport, so: dict, sn: dict) -> None:
        if self.ledger is None:
            rep.add("notify-delivery", "通知投递去重台账", "INFO", "未提供 NotifyLedger，跳过投递核对。")
            return

        # 应发集合：committed 业务 op 中 notify=True 的稳定 NTF id
        expected: set[str] = set()
        for s in (so, sn):
            for b in s["biz"]:
                if b.get("status") != "committed":
                    continue
                try:
                    req = json.loads(b.get("request_json", "{}"))
                except json.JSONDecodeError:
                    continue
                if req.get("notify", True):
                    expected.add(ntf_id_of(b["op_id"]))

        outbox_by_ntf: dict[str, list[Notification]] = defaultdict(list)
        cancelled: set[str] = set()
        for s in (so, sn):
            for n in s["outbox"]:
                outbox_by_ntf[n.ntf_id].append(n)
                if n.state == "cancelled":
                    cancelled.add(n.ntf_id)

        delivered = self.ledger.delivered_ids()
        attempts = self.ledger.attempt_rows()
        total_attempts = len(attempts)
        dup_attempts = [a for a in attempts if a["outcome"] in ("delivered_dup", "ack_lost")]

        problems: list[str] = []
        extra_delivered = delivered - expected
        missing_delivered = expected - delivered
        cancelled_delivered = cancelled & delivered
        if extra_delivered:
            problems.append(f"出现不应送达的通知: {sorted(extra_delivered)}")
        if missing_delivered:
            problems.append(f"应发但投递台账缺失（待补送）: {sorted(missing_delivered)}")
        if cancelled_delivered:
            problems.append(f"已取消通知仍被送达: {sorted(cancelled_delivered)}")

        # outbox 跨库 payload 一致性
        for ntf, ns in outbox_by_ntf.items():
            bodies = {(n.op_id, n.body, n.title) for n in ns}
            if len(bodies) > 1:
                problems.append(f"通知 {ntf} 两库副本内容不一致")

        lines = [
            f"应发不同通知 {len(expected)} 个: {sorted(expected)}",
            f"接收端去重后实际送达 {len(delivered)} 个；发送尝试共 {total_attempts} 次"
            f"（补送/重复投递相关尝试 {len(dup_attempts)} 次，均被 ntf_id 去重）",
            f"已取消通知 {len(cancelled)} 个: {sorted(cancelled) or '无'}",
        ]
        for ntf in sorted(expected):
            states = []
            for store_tag, s in (("old", so), ("new", sn)):
                n = next((x for x in s["outbox"] if x.ntf_id == ntf), None)
                if n is not None:
                    states.append(f"{store_tag}:{n.state}/attempts={n.attempts}")
            outcomes: dict[str, int] = defaultdict(int)
            for a in attempts:
                if a["ntf_id"] == ntf:
                    outcomes[a["outcome"]] += 1
            delivery_row = "yes" if ntf in delivered else "NO"
            lines.append(
                f"  {ntf}: 接收端去重入账={delivery_row} "
                f"outbox[{', '.join(states)}] 尝试结果={dict(outcomes)}"
            )
        status = "PASS" if not problems else "FAIL"
        rep.add(
            "notify-no-double", "延迟通知不重算（稳定 ntf_id + 接收端去重 + 补送台账）",
            status, "\n".join(lines) + ("\n问题: " + "; ".join(problems) if problems else ""),
            expected=sorted(expected), delivered=sorted(delivered),
            total_attempts=total_attempts, resend_attempts=len(dup_attempts),
            cancelled=sorted(cancelled), problems=problems,
        )

    def _check_phase_info(self, rep: ReconcileReport) -> None:
        phase = self.old.get_meta("mig:phase", "?")
        o2n = self.old.get_meta("ckpt:old->new", "{}")
        n2o = self.old.get_meta("ckpt:new->old", "{}")
        rep.add(
            "migration-state", "迁移阶段与 CDC 水位（信息项）",
            "INFO", f"phase={phase}\nckpt old->new: {o2n}\nckpt new->old: {n2o}",
            phase=phase,
        )

    # -- 修复 ---------------------------------------------------------------

    def fix(self, mig: Optional[Any] = None) -> list[ResolutionAction]:
        """执行对账修复：裁决跨库凭据冲突（补偿回退）-> 双向追平 ->
        补齐缺失的凭据 / outbox 提交点。返回冲突裁决动作。"""
        resolver = ConflictResolver(self.old, self.new, self.clock)
        conflicts = resolver.detect()
        actions = resolver.resolve(conflicts)

        if mig is not None:
            mig.drain(rounds=8)

        self._repair_missing_points(self.old)
        self._repair_missing_points(self.new)
        if mig is not None:
            mig.drain(rounds=4)
        return actions

    def _repair_missing_points(self, store: Any) -> None:
        now = self.clock.now_ms() if self.clock is not None else 0
        for b in store.list_biz():
            try:
                req = WriteRequest.from_dict(json.loads(b.get("request_json", "{}")))
            except (json.JSONDecodeError, TypeError):
                continue
            if store.get_credential(req.idem_key) is None:
                store.commit_credential(
                    Credential(
                        idem_key=req.idem_key, op_id=req.op_id,
                        fingerprint=req.fingerprint, account_id=req.account_id,
                        status="committed", created_at=now, origin="reconcile",
                    ),
                    now, origin="reconcile",
                )
            if req.notify and store.get_outbox(ntf_id_of(req.op_id)) is None:
                note = WriteService(store, self.clock).build_notification(req, now)
                store.commit_outbox(note, now, origin="reconcile")
