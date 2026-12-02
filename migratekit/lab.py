"""演练/命令共用的实验室装配：工作目录布局与组件接线。

目录布局（全部是本地文件，可被独立的 ``reconcile`` 命令进程读取）::

    <workdir>/
      old/rowstore.db        旧行表库（SQLite 关系表）
      new/shard-0.db ...     新分片 KV 库（每分片一个 SQLite KV）
      notify/notify.db       通知接收端去重台账 + 尝试日志
      drill-report.json      演练报告（drill 命令写出）
"""

from __future__ import annotations

import shutil
from dataclasses import dataclass
from pathlib import Path
from typing import Optional

from .faults import FaultPlan
from .migration import MigrationManager
from .notify import NotificationBus, NotifyLedger, RecipientInbox
from .model import Clock
from .stores.kvstore import ShardKVStore
from .stores.rowstore import RowTableStore


@dataclass
class Lab:
    workdir: Path
    clock: Clock
    faults: FaultPlan
    old: RowTableStore
    new: ShardKVStore
    ledger: NotifyLedger
    inbox: RecipientInbox
    bus: NotificationBus
    mig: MigrationManager
    shard_count: int = 4

    def close(self) -> None:
        self.old.close()
        self.new.close()
        self.ledger.close()


def open_lab(
    workdir: str | Path,
    *,
    reset: bool = False,
    faults: Optional[FaultPlan] = None,
    clock: Optional[Clock] = None,
    shard_count: int = 4,
) -> Lab:
    wd = Path(workdir)
    if reset and wd.exists():
        shutil.rmtree(wd)
    wd.mkdir(parents=True, exist_ok=True)

    faults = faults or FaultPlan()
    clock = clock or Clock()

    old = RowTableStore(wd / "old" / "rowstore.db", faults=faults)
    new = ShardKVStore(wd / "new", shard_count=shard_count, faults=faults)
    ledger = NotifyLedger(wd / "notify" / "notify.db")
    inbox = RecipientInbox()
    bus = NotificationBus(ledger, inbox, faults)
    mig = MigrationManager(wd, old, new, clock)

    return Lab(
        workdir=wd, clock=clock, faults=faults, old=old, new=new,
        ledger=ledger, inbox=inbox, bus=bus, mig=mig, shard_count=shard_count,
    )
