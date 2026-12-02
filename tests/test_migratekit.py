"""migratekit 原型测试：三提交点幂等、超时二分、CAS 回滚、通知去重、
跨库冲突裁决、端到端演练与 CLI 命令。

运行：``python3 -m unittest discover -s tests -v``（仓库根目录）。
"""

from __future__ import annotations

import contextlib
import io
import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from migratekit.cli import main as cli_main
from migratekit.drill import run_drill
from migratekit.errors import DedupConflict, RpcTimeout, VersionConflict
from migratekit.faults import FaultPlan, FaultRule, FaultMode
from migratekit.lab import open_lab
from migratekit.model import (
    Clock,
    Account,
    Notification,
    WriteRequest,
    entry_id_of,
    ntf_id_of,
)
from migratekit.notify import NotificationBus, NotifyLedger, RecipientInbox
from migratekit.reconcile import Reconciler
from migratekit.service import ClientCaller, WriteService


def make_req(op="TX-1", delta=1000, account="acct-a", **kw):
    return WriteRequest(
        op_id=op, account_id=account, delta=delta,
        reason=kw.pop("reason", "test"), **kw
    )


class StoreIdempotencyTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.wd = Path(self.tmp.name)
        self.lab = open_lab(self.wd / "lab", clock=Clock())
        self.lab.old.seed_account(Account("acct-a", "测试账户", 0, 0))
        self.lab.new.seed_account(Account("acct-a", "测试账户", 0, 0))
        self.clk = self.lab.clock

    def tearDown(self):
        self.lab.close()
        self.tmp.cleanup()

    def test_mutation_apply_is_idempotent_on_both_stores(self):
        req = make_req(delta=1000, notify=False)
        for store in (self.lab.old, self.lab.new):
            svc = WriteService(store, self.clk)
            r1 = svc.submit(req)
            self.assertTrue(r1.mutation.applied)
            self.assertEqual(r1.mutation.account.balance, 1000)
            # 同一请求（含同一 op/稳定分录 ID）再跑一遍：不重复加账
            r2 = svc.submit(req)
            self.assertTrue(r2.mutation.duplicate)
            self.assertFalse(r2.mutation.applied)
            self.assertEqual(store.get_account("acct-a").balance, 1000)
            entries = [e for e in store.list_entries() if e.op_id == "TX-1"]
            self.assertEqual(len(entries), 1)
            self.assertEqual(entries[0].delta, 1000)

    def test_three_commit_points_each_committed_separately(self):
        req = make_req(notify=True, notify_delay_ms=10)
        out = WriteService(self.lab.old, self.clk).submit(req)
        self.assertEqual(out.completed_points, ("db", "dedup", "outbox"))
        probe = self.lab.old.probe_op("TX-1")
        self.assertTrue(probe.db_present and probe.dedup_present and probe.outbox_present)
        points = {m["point"] for m in probe.markers}
        self.assertEqual(points, {"db", "dedup", "outbox"})
        # 三个提交点在 cp_journal 中是三条独立日志（独立事务）
        self.assertEqual(len(probe.markers), 3)

    def test_cas_conflict_rolls_back_everything(self):
        svc_old = WriteService(self.lab.old, self.clk)
        # 第一笔把账户推到 version=1
        svc_old.submit(make_req(op="TX-A", delta=1000, notify=False))
        acct_v1 = self.lab.old.get_account("acct-a")
        self.assertEqual((acct_v1.balance, acct_v1.version), (1000, 1))

        # 陈旧版本 v0（种子版本是 0）的写入必须被 CAS 拒绝并回滚
        stale = make_req(op="TX-B", delta=500, expected_version=0, notify=False)
        with self.assertRaises(VersionConflict) as cm:
            svc_old.submit(stale)
        self.assertEqual(cm.exception.expected, 0)
        self.assertEqual(cm.exception.actual, 1)
        self.assertIsNone(self.lab.old.get_entry(entry_id_of("TX-B")))
        self.assertIsNone(self.lab.old.get_biz("TX-B"))
        self.assertEqual(self.lab.old.get_account("acct-a").balance, 1000)

        # 用当前版本重试成功
        ok = make_req(op="TX-B", delta=500, expected_version=1, notify=False)
        svc_old.submit(ok)
        self.assertEqual(self.lab.old.get_account("acct-a").balance, 1500)
        self.assertEqual(self.lab.old.get_account("acct-a").version, 2)

    def test_same_idem_different_body_rejected_on_row_store(self):
        svc = WriteService(self.lab.old, self.clk)
        svc.submit(make_req(op="TX-A", delta=1000, idem_key="K1", notify=False))
        bad = make_req(op="TX-B", delta=9999, idem_key="K1", notify=False)
        with self.assertRaises(DedupConflict):
            svc.submit(bad)
        # 被拒绝的第二笔不得留下账本行
        self.assertIsNone(self.lab.old.get_entry(entry_id_of("TX-B")))
        self.assertEqual(self.lab.old.get_account("acct-a").balance, 1000)


class TimeoutClassificationTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.wd = Path(self.tmp.name)

    def tearDown(self):
        self.tmp.cleanup()

    def _lab_with_plan(self, rules):
        plan = FaultPlan(rules=rules)
        return open_lab(self.wd / "lab", faults=plan, clock=Clock()), plan

    def test_abort_before_commit_classified_not_written_and_retry_succeeds(self):
        lab, plan = self._lab_with_plan([
            FaultRule(target="old-row", mode=FaultMode.ABORT_BEFORE_COMMIT,
                      op_id="TX-1", point="db", times=1)
        ])
        try:
            lab.old.seed_account(Account("acct-a", "a", 0, 0))
            req = make_req(notify=False)
            svc = WriteService(lab.old, lab.clock)
            with self.assertRaises(RpcTimeout) as cm:
                svc.submit(req)
            self.assertFalse(cm.exception.committed_on_server)
            probe = lab.old.probe_op("TX-1")
            self.assertEqual(probe.classification.value, "not_written")
            self.assertFalse(probe.db_present)
            # 安全重试（规则只触发一次）
            out = svc.submit(req)
            self.assertTrue(out.mutation.applied)
            self.assertEqual(lab.old.get_account("acct-a").balance, 1000)
            self.assertEqual(len(plan.events), 1)
        finally:
            lab.close()

    def test_drop_reply_after_commit_classified_written_lost_and_resume(self):
        lab, plan = self._lab_with_plan([
            FaultRule(target="old-row", mode=FaultMode.DROP_REPLY_AFTER_COMMIT,
                      op_id="TX-1", point="db", times=1)
        ])
        try:
            lab.old.seed_account(Account("acct-a", "a", 0, 0))
            req = make_req(notify=True)
            caller = ClientCaller(lab.clock)
            result = caller.call(lab.old, req)
            self.assertEqual(result.classification.value, "written_lost_reply")
            self.assertTrue(result.resumed)
            # 账本行只一条，余额只加一次；三个提交点最终齐备
            self.assertEqual(lab.old.get_account("acct-a").balance, 1000)
            self.assertEqual(
                len([e for e in lab.old.list_entries() if e.op_id == "TX-1"]), 1)
            p = lab.old.probe_op("TX-1")
            self.assertTrue(p.db_present and p.dedup_present and p.outbox_present)
            self.assertEqual(plan.events[-1].mode,
                             FaultMode.DROP_REPLY_AFTER_COMMIT)
        finally:
            lab.close()


class NotificationDedupTests(unittest.TestCase):
    def test_ack_lost_then_resend_is_deduped(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        wd = Path(tmp.name)
        ledger = NotifyLedger(wd / "notify.db")
        inbox = RecipientInbox()
        plan = FaultPlan(rules=[
            FaultRule(target="bus", mode=FaultMode.BUS_REPLY_LOST_AFTER_DISPATCH,
                      op_id="TX-1", point="deliver", times=1)
        ])
        bus = NotificationBus(ledger, inbox, plan)
        clk = Clock()

        n = Notification(
            ntf_id=ntf_id_of("TX-1"), op_id="TX-1", account_id="acct-a",
            title="t", body="b", due_at=clk.now_ms(), created_at=clk.now_ms(),
        )
        # 第一次投递：接收端入账，但回包丢失
        with self.assertRaises(RpcTimeout):
            bus.send(n, attempt=1, now_ms=clk.now_ms())
        self.assertEqual(ledger.delivery_count(), 1)
        # 泵视角：outbox 仍 pending；第二次补送成功且被去重
        receipt = bus.send(n, attempt=2, now_ms=clk.now_ms() + 1000)
        self.assertFalse(receipt.is_new_delivery)
        self.assertEqual(ledger.delivery_count(), 1)
        rows = ledger.attempt_rows()
        self.assertEqual(len(rows), 2)
        self.assertEqual({r["outcome"] for r in rows}, {"ack_lost", "delivered_dup"})
        self.assertEqual(inbox.distinct_ids(), {ntf_id_of("TX-1")})
        self.assertEqual(inbox.duplicate_copies, 1)
        ledger.close()


class MigrationConvergenceTests(unittest.TestCase):
    def test_backfill_then_bidirectional_sync_converges(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        lab = open_lab(Path(tmp.name) / "lab", clock=Clock())
        try:
            lab.old.seed_account(Account("acct-a", "a", 0, 0))
            WriteService(lab.old, lab.clock).submit(
                make_req(op="TX-SEED", delta=10000, idem_key="IDEM-SEED",
                         notify=False))
            bf = lab.mig.backfill()
            self.assertEqual(bf.accounts, 1)
            self.assertEqual(lab.new.get_account("acct-a").balance, 10000)

            # 新库原生写入一笔
            WriteService(lab.new, lab.clock).submit(
                make_req(op="TX-NEW", delta=2000, client_gen="g2"))
            # 旧库原生写入一笔
            WriteService(lab.old, lab.clock).submit(
                make_req(op="TX-OLD", delta=3000, client_gen="g1"))

            o2n, n2o = lab.mig.drain()
            self.assertGreaterEqual(o2n.ops, 1)
            self.assertGreaterEqual(n2o.ops, 1)
            self.assertEqual(lab.old.get_account("acct-a").balance, 15000)
            self.assertEqual(lab.new.get_account("acct-a").balance, 15000)
            for op in ("TX-SEED", "TX-NEW", "TX-OLD"):
                po = lab.old.probe_op(op)
                pn = lab.new.probe_op(op)
                self.assertTrue(po.db_present and pn.db_present, op)
        finally:
            lab.close()

    def test_cross_store_same_idem_conflict_fix_compensates_loser(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        clk = Clock(start_ms=1_700_000_000_000)
        lab = open_lab(Path(tmp.name) / "lab", clock=clk)
        try:
            lab.old.seed_account(Account("acct-a", "a", 0, 0))
            WriteService(lab.old, clk).submit(
                make_req(op="TX-SEED", delta=10000, idem_key="IDEM-SEED", notify=False))
            lab.mig.backfill()

            # 同凭据 K：旧库先提交赢家 +4000（t0）
            clk.set(1_700_000_005_000)
            WriteService(lab.old, clk).submit(
                make_req(op="TX-WIN", delta=4000, idem_key="K-CONFLICT",
                         notify=False, reason="winner"))
            # 新库后提交异体输家 +9999（t1）
            clk.set(1_700_000_005_100)
            WriteService(lab.new, clk).submit(
                make_req(op="TX-LOSE", delta=9999, idem_key="K-CONFLICT",
                         notify=False, reason="loser"))

            rec = Reconciler(str(lab.workdir), lab.old, lab.new, lab.ledger, clk)
            conflicts = rec.detect_conflicts()
            self.assertEqual(len(conflicts), 1)
            report_before = rec.run()
            self.assertIn("cross-idem", [c.cid for c in report_before.failures])

            actions = rec.fix(mig=lab.mig)
            self.assertEqual(len(actions), 1)
            self.assertEqual(actions[0].winner_op, "TX-WIN")
            self.assertEqual(actions[0].loser_op, "TX-LOSE")

            # 负方被补偿：新库余额 = 种子 10000 - 9999 + 9999(补偿抵消) + 4000(赢家复制)
            self.assertEqual(lab.new.get_account("acct-a").balance, 14000)
            self.assertEqual(lab.old.get_account("acct-a").balance, 14000)
            rev = lab.new.get_entry("LE-REV-TX-LOSE")
            self.assertIsNotNone(rev)
            self.assertEqual(rev.delta, -9999)
            self.assertEqual(lab.new.get_biz("TX-LOSE")["status"], "rolled_back")
            self.assertEqual(lab.new.get_credential("K-CONFLICT").op_id, "TX-WIN")

            report_after = rec.run()
            self.assertTrue(report_after.passed,
                            msg="\n".join(c.detail for c in report_after.failures))
        finally:
            lab.close()


class DrillEndToEndTests(unittest.TestCase):
    def test_scripted_drill_passes_and_standalone_reconcile_passes(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        wd = Path(tmp.name) / "drill-lab"
        # 直接跑演练库 API（静默 transcript）
        report = run_drill(wd, reset=True, emit=lambda _msg="": None)
        self.assertTrue(report.passed,
                        msg=json.dumps([a for a in report.assertions if not a["ok"]],
                                       ensure_ascii=False, indent=2))
        self.assertEqual(report.counts["final_balance_old"], 74000)
        self.assertEqual(report.counts["final_balance_new"], 74000)
        self.assertEqual(report.counts["distinct_notifications_delivered"],
                         ["NTF-TX-2001", "NTF-TX-2002", "NTF-TX-2003", "NTF-TX-4001"])
        self.assertEqual(report.counts["send_attempts"], 9)
        self.assertEqual(report.counts["fault_events"], 5)
        self.assertEqual(report.reconcile["counts"]["FAIL"], 0)
        self.assertTrue((wd / "drill-report.json").exists() is False)  # run_drill 不写盘报告

        # 模拟独立进程：重新打开同一工作目录跑只读对账
        lab = open_lab(wd, reset=False, clock=Clock())
        try:
            rep = Reconciler(str(wd), lab.old, lab.new, lab.ledger, lab.clock).run()
            self.assertTrue(rep.passed, msg=rep.to_text())
        finally:
            lab.close()

    def test_cli_drill_and_reconcile_commands(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        wd = str(Path(tmp.name) / "cli-lab")
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            rc_drill = cli_main(["drill", "--workdir", wd])
            rc_rec = cli_main(["reconcile", "--workdir", wd])
            rc_status = cli_main(["status", "--workdir", wd])
        self.assertEqual(rc_drill, 0, msg=buf.getvalue()[-4000:])
        self.assertEqual(rc_rec, 0, msg=buf.getvalue()[-4000:])
        self.assertEqual(rc_status, 0)
        # drill 命令会落盘 drill-report.json
        self.assertTrue((Path(wd) / "drill-report.json").exists())


if __name__ == "__main__":
    unittest.main(verbosity=2)
