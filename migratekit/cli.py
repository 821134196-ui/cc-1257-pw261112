"""migratekit 命令行入口。

常用命令（在仓库根目录执行）::

    python -m migratekit.cli drill     --workdir .migrate-lab --reset
    python -m migratekit.cli reconcile --workdir .migrate-lab
    python -m migratekit.cli reconcile --workdir .migrate-lab --fix
    python -m migratekit.cli migrate backfill --workdir demo-lab
    python -m migratekit.cli migrate sync     --workdir demo-lab
    python -m migratekit.cli write --workdir demo-lab --to old \
        --op TX-9001 --account acct-demo --delta 5000
    python -m migratekit.cli notify pump --workdir demo-lab
    python -m migratekit.cli status --workdir demo-lab
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Optional

from .drill import run_and_save
from .lab import open_lab
from .model import WallClock, WriteRequest
from .notify import NotifierPump
from .reconcile import Reconciler
from .service import WriteService

DEFAULT_WORKDIR = ".migrate-lab"


def _add_workdir(p: argparse.ArgumentParser) -> None:
    p.add_argument("--workdir", default=DEFAULT_WORKDIR, help="实验室工作目录（默认 ./.migrate-lab）")


def cmd_drill(args: argparse.Namespace) -> int:
    report = run_and_save(args.workdir, reset=not args.no_reset, emit=print)
    print(f"\n演练报告已写入: {Path(args.workdir) / 'drill-report.json'}")
    if args.json:
        print(json.dumps(report.to_dict(), ensure_ascii=False, indent=2))
    return 0 if report.passed else 1


def cmd_reconcile(args: argparse.Namespace) -> int:
    lab = open_lab(args.workdir, reset=False, clock=WallClock())
    try:
        rec = Reconciler(args.workdir, lab.old, lab.new, lab.ledger, lab.clock)
        actions = []
        if args.fix:
            print("== reconcile --fix：检测并裁决跨库冲突、追平 CDC、补齐提交点 ==")
            actions = rec.fix(mig=lab.mig)
            for a in actions:
                print(f"  修复: idem={a.idem_key} winner={a.winner_op} "
                      f"loser={a.loser_store}:{a.loser_op} "
                      f"补偿={a.compensation_entry} 取消通知={a.notification_cancelled}")
            if not actions:
                print("  未发现需要裁决的跨库凭据冲突。")
        report = rec.run()
        if args.json:
            print(json.dumps(report.to_dict(), ensure_ascii=False, indent=2))
        else:
            print(report.to_text())
        return 0 if report.passed else 1
    finally:
        lab.close()


def cmd_backfill(args: argparse.Namespace) -> int:
    lab = open_lab(args.workdir, reset=False, clock=WallClock())
    try:
        stats = lab.mig.backfill()
        print("全量回填完成（旧行表库 -> 新分片 KV）:")
        print(json.dumps(stats.__dict__, ensure_ascii=False, indent=2))
        print(f"迁移阶段: {lab.mig.get_phase().value}；CDC 水位已初始化。")
        return 0
    finally:
        lab.close()


def cmd_sync(args: argparse.Namespace) -> int:
    lab = open_lab(args.workdir, reset=False, clock=WallClock())
    try:
        if args.once:
            a = lab.mig.sync_old_to_new_once()
            b = lab.mig.sync_new_to_old_once()
        else:
            a, b = lab.mig.drain(rounds=args.rounds)
        for s in (a, b):
            print(f"[{s.direction}] ops={s.ops} applied_points={s.points_applied} "
                  f"duplicate_points={s.points_duplicate} "
                  f"skipped_rolled_back={s.skipped_rolled_back}")
            for d in s.ops_detail:
                print(f"    {d}")
        return 0
    finally:
        lab.close()


def cmd_notify_pump(args: argparse.Namespace) -> int:
    lab = open_lab(args.workdir, reset=False, clock=WallClock())
    try:
        targets = []
        if args.store in ("old", "both"):
            targets.append(("old-row outbox", lab.old))
        if args.store in ("new", "both"):
            targets.append(("new-kv outbox", lab.new))
        total = None
        for label, store in targets:
            pump = NotifierPump(store, lab.bus, lab.clock)
            stats = pump.drain(rounds=args.rounds)
            print(f"[{label}] scanned={stats.scanned} sent={stats.sent} "
                  f"first={stats.first_delivered} dup_dedup={stats.duplicate_deliveries} "
                  f"ambiguous={stats.ambiguous}")
        print(f"接收端去重台账: 不同通知 {lab.ledger.delivery_count()} 个；"
              f"尝试日志 {len(lab.ledger.attempt_rows())} 条。")
        return 0
    finally:
        lab.close()


def cmd_write(args: argparse.Namespace) -> int:
    lab = open_lab(args.workdir, reset=False, clock=WallClock())
    try:
        store = lab.old if args.to == "old" else lab.new
        req = WriteRequest(
            op_id=args.op,
            account_id=args.account,
            delta=args.delta,
            idem_key=args.idem,
            reason=args.reason or f"CLI 写入 {args.op}",
            notify=not args.no_notify,
            notify_delay_ms=args.delay_ms,
            expected_version=args.expected_version,
            client_gen=args.gen,
        )
        outcome = WriteService(store, lab.clock).submit(req)
        acct = outcome.mutation.account
        print(f"写入成功 -> {store.name} op={req.op_id} idem={req.idem_key} fp={req.fingerprint}")
        print(f"  CP-DB  mutation applied={outcome.mutation.applied} "
              f"duplicate={outcome.mutation.duplicate} "
              f"account balance={acct.balance} version={acct.version}")
        print(f"  CP-DEDUP credential duplicate={outcome.credential_duplicate}")
        if outcome.notification is not None:
            print(f"  CP-OUTBOX {outcome.notification.ntf_id} state=pending "
                  f"due_at={outcome.notification.due_at} duplicate={outcome.outbox_duplicate}")
        return 0
    finally:
        lab.close()


def cmd_status(args: argparse.Namespace) -> int:
    lab = open_lab(args.workdir, reset=False, clock=WallClock())
    try:
        print(f"工作目录: {lab.workdir}")
        print(f"迁移阶段: {lab.mig.get_phase().value}")
        print(f"水位 old->new: {lab.old.get_meta('ckpt:old->new', '{}')}")
        print(f"水位 new->old: {lab.old.get_meta('ckpt:new->old', '{}')}")
        for tag, store in (("旧行表库 old-row", lab.old), ("新分片KV new-kv", lab.new)):
            accts = store.list_accounts()
            print(f"\n[{tag}] kind={store.kind}")
            for a in accts:
                print(f"  账户 {a.id} ({a.name}): balance={a.balance} version={a.version}")
            print(f"  biz={len(store.list_biz())} 凭据={len(store.list_credentials())} "
                  f"outbox={len(store.list_outbox())} "
                  f"pending={len(store.list_outbox(state='pending'))} "
                  f"sent={len(store.list_outbox(state='sent'))} "
                  f"cancelled={len(store.list_outbox(state='cancelled'))}")
        print(f"\n通知投递台账: 送达不同 ntf={lab.ledger.delivery_count()}；"
              f"尝试记录={len(lab.ledger.attempt_rows())}")
        return 0
    finally:
        lab.close()


def cmd_init_demo(args: argparse.Namespace) -> int:
    lab = open_lab(args.workdir, reset=False, clock=WallClock())
    try:
        from .model import Account

        if lab.old.get_account("acct-demo") is None:
            lab.old.seed_account(Account("acct-demo", "演示账户", 0, 0))
            req = WriteRequest(
                op_id="TX-OPEN", account_id="acct-demo", delta=10_000,
                idem_key="IDEM-OPEN", reason="演示期初入账", notify=False, client_gen="seed",
            )
            WriteService(lab.old, lab.clock).submit(req)
            print("已在旧库播种演示账户 acct-demo（期初 +10000，TX-OPEN）。")
        else:
            print("演示账户 acct-demo 已存在，跳过播种。")
        print("下一步: python -m migratekit.cli migrate backfill --workdir " + args.workdir)
        return 0
    finally:
        lab.close()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="migratekit",
        description="行表库 → 分片键值库迁移原型：三提交点、超时二分、冲突回退与对账演练",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_drill = sub.add_parser("drill", help="运行同窗口冲突+回退迁移演练（含故障注入与硬断言）")
    _add_workdir(p_drill)
    p_drill.add_argument("--no-reset", action="store_true", help="不清理已有工作目录（默认重置）")
    p_drill.add_argument("--json", action="store_true", help="额外打印完整 JSON 报告")
    p_drill.set_defaults(func=cmd_drill)

    p_rec = sub.add_parser("reconcile", help="对账：账实/凭据/跨库收敛/通知去重；--fix 修复冲突")
    _add_workdir(p_rec)
    p_rec.add_argument("--fix", action="store_true", help="裁决跨库冲突、补偿回退、追平 CDC、补齐提交点")
    p_rec.add_argument("--json", action="store_true", help="输出 JSON 报告")
    p_rec.set_defaults(func=cmd_reconcile)

    p_mig = sub.add_parser("migrate", help="迁移操作：backfill 全量回填 / sync 增量同步")
    mig_sub = p_mig.add_subparsers(dest="mig_command", required=True)

    p_bf = mig_sub.add_parser("backfill", help="旧行表库全量快照回填新分片 KV")
    _add_workdir(p_bf)
    p_bf.set_defaults(func=cmd_backfill)

    p_sync = mig_sub.add_parser("sync", help="双向 CDC 增量同步（默认 drain 到无积压）")
    _add_workdir(p_sync)
    p_sync.add_argument("--once", action="store_true", help="每方向只跑一轮")
    p_sync.add_argument("--rounds", type=int, default=6, help="drain 最大轮数")
    p_sync.set_defaults(func=cmd_sync)

    p_notify = sub.add_parser("notify", help="通知补送泵")
    n_sub = p_notify.add_subparsers(dest="notify_command", required=True)
    p_pump = n_sub.add_parser("pump", help="扫描 outbox 投递到期通知（至少一次+接收端去重）")
    _add_workdir(p_pump)
    p_pump.add_argument("--store", choices=["old", "new", "both"], default="both")
    p_pump.add_argument("--rounds", type=int, default=10)
    p_pump.set_defaults(func=cmd_notify_pump)

    p_write = sub.add_parser("write", help="向指定库提交一笔写入（三个提交点）")
    _add_workdir(p_write)
    p_write.add_argument("--to", choices=["old", "new"], required=True)
    p_write.add_argument("--op", required=True, help="业务操作 ID，如 TX-9001")
    p_write.add_argument("--account", required=True, help="账本行账户/分区 ID")
    p_write.add_argument("--delta", type=int, required=True, help="账本行带符号变动（分）")
    p_write.add_argument("--idem", default=None, help="去重凭据键（默认 IDEM-<op>）")
    p_write.add_argument("--reason", default="")
    p_write.add_argument("--delay-ms", type=int, default=0)
    p_write.add_argument("--expected-version", type=int, default=None)
    p_write.add_argument("--gen", choices=["g1", "g2"], default="g1")
    p_write.add_argument("--no-notify", action="store_true")
    p_write.set_defaults(func=cmd_write)

    p_status = sub.add_parser("status", help="查看阶段、水位与两库计数")
    _add_workdir(p_status)
    p_status.set_defaults(func=cmd_status)

    p_init = sub.add_parser("init-demo", help="在旧库播种演示账户 acct-demo")
    _add_workdir(p_init)
    p_init.set_defaults(func=cmd_init_demo)

    return parser


def main(argv: Optional[list[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        return args.func(args)
    except KeyboardInterrupt:
        print("\n中断。", file=sys.stderr)
        return 130
    except Exception as exc:  # noqa: BLE001 - CLI 顶层兜底，便于演练定位
        import traceback

        print(f"命令失败: {type(exc).__name__}: {exc}", file=sys.stderr)
        traceback.print_exc()
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
