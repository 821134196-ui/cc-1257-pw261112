"""迁移编排：基线回填、双库同接窗口的双向 CDC、检查点与代次路由。

迁移阶段（:class:`RoutePhase`）：

- ``baseline``：旧行表库 -> 新分片 KV 全量快照回填，并记录各方向 CDC 水位；
- ``dual``：g1 代客户端走旧库、g2 代客户端走新库；双向增量复制把两边的
  原生写入按稳定 ID 幂等搬到对端；
- ``rollback``：切流回退，客户端（含超时重试）重新指向旧库；
- ``cutover``：正式切新。

复制单位是 :class:`~migratekit.model.OpBundle`（一个 op 的三个提交点产物）。
``apply_bundle`` 对目标库依次执行三个幂等提交；任一跳超时都可安全重跑
整个同步轮次——已提交的点会命中“存在即跳过”。
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Optional

from .model import (
    CP_POINTS,
    Clock,
    Credential,
    Notification,
    OpBundle,
    RoutePhase,
    WriteRequest,
    entry_id_of,
    ntf_id_of,
)
from .stores.kvstore import ShardKVStore
from .stores.rowstore import RowTableStore

KEY_PHASE = "mig:phase"
KEY_CKPT_OLD2NEW = "ckpt:old->new"
KEY_CKPT_NEW2OLD = "ckpt:new->old"


@dataclass
class BackfillStats:
    accounts: int = 0
    entries: int = 0
    biz: int = 0
    credentials: int = 0
    outbox: int = 0
    old_cp_seq: int = 0


@dataclass
class SyncStats:
    direction: str
    ops: int = 0
    points_applied: int = 0
    points_duplicate: int = 0
    skipped_rolled_back: int = 0
    ops_detail: list[dict[str, Any]] = field(default_factory=list)

    def merge(self, other: "SyncStats") -> None:
        self.ops += other.ops
        self.points_applied += other.points_applied
        self.points_duplicate += other.points_duplicate
        self.skipped_rolled_back += other.skipped_rolled_back
        self.ops_detail.extend(other.ops_detail)


class RoutingTable:
    """不同代客户端在迁移各阶段的路由表。"""

    def __init__(self, phase: RoutePhase = RoutePhase.BASELINE):
        self.phase = phase

    def route(self, client_gen: str) -> str:
        """返回该代客户端当前应写入的库：``old-row`` 或 ``new-kv``。"""
        if self.phase == RoutePhase.DUAL:
            return "old-row" if client_gen == "g1" else "new-kv"
        if self.phase in (RoutePhase.ROLLBACK, RoutePhase.BASELINE):
            return "old-row"
        # CUTOVER：全部走新库
        return "new-kv"

    def set_phase(self, phase: RoutePhase) -> None:
        self.phase = phase


class MigrationManager:
    def __init__(
        self,
        workdir: str | Path,
        old: RowTableStore,
        new: ShardKVStore,
        clock: Clock,
    ):
        self.workdir = Path(workdir)
        self.old = old
        self.new = new
        self.clock = clock

    # -- 阶段 / 水位 --------------------------------------------------------

    def get_phase(self) -> RoutePhase:
        raw = self.old.get_meta(KEY_PHASE, RoutePhase.BASELINE.value)
        try:
            return RoutePhase(raw)
        except ValueError:
            return RoutePhase.BASELINE

    def set_phase(self, phase: RoutePhase) -> None:
        self.old.set_meta(KEY_PHASE, phase.value)

    def _ckpt_old2new(self) -> int:
        raw = self.old.get_meta(KEY_CKPT_OLD2NEW, '{"last_seq": 0}')
        return int(json.loads(raw or "{}").get("last_seq", 0))

    def _set_ckpt_old2new(self, seq: int) -> None:
        self.old.set_meta(KEY_CKPT_OLD2NEW, json.dumps({"last_seq": seq}))

    def _ckpt_new2old(self) -> dict[int, int]:
        raw = self.old.get_meta(
            KEY_CKPT_NEW2OLD,
            json.dumps({"shards": {str(i): 0 for i in range(self.new.shard_count)}}),
        )
        data = json.loads(raw or "{}")
        return {int(k): int(v) for k, v in data.get("shards", {}).items()}

    def _set_ckpt_new2old(self, watermarks: dict[int, int]) -> None:
        self.old.set_meta(
            KEY_CKPT_NEW2OLD,
            json.dumps({"shards": {str(k): v for k, v in sorted(watermarks.items())}}),
        )

    # -- 全量回填 -----------------------------------------------------------

    def backfill(self) -> BackfillStats:
        """旧库全量快照 -> 新分片 KV；回填后把双向 CDC 水位设到当前位置。"""
        accounts = self.old.list_accounts()
        entries = self.old.list_entries()
        bizs = self.old.list_biz()
        creds = self.old.list_credentials()
        outboxes = self.old.list_outbox()

        self.new.snapshot_load(accounts, entries, bizs, creds, outboxes)

        old_seq = self.old.cp_max_seq()
        self._set_ckpt_old2new(old_seq)
        self._set_ckpt_new2old({i: 0 for i in range(self.new.shard_count)})
        self.set_phase(RoutePhase.BASELINE)
        return BackfillStats(
            accounts=len(accounts),
            entries=len(entries),
            biz=len(bizs),
            credentials=len(creds),
            outbox=len(outboxes),
            old_cp_seq=old_seq,
        )

    # -- bundle 组装 / 应用 -------------------------------------------------

    def build_bundle(self, source: object, op_id: str) -> OpBundle:
        biz = source.get_biz(op_id)
        request: dict[str, Any] = {}
        if biz and biz.get("request_json"):
            request = json.loads(biz["request_json"])
        entry = source.get_entry(entry_id_of(op_id))
        cred = source.get_credential_by_op(op_id)
        note = source.get_outbox(ntf_id_of(op_id))
        return OpBundle(
            op_id=op_id,
            request=request,
            entry=vars(entry) if entry is not None else None,
            biz=biz,
            credential=cred.to_dict() if cred is not None else None,
            notification=note.to_dict() if note is not None else None,
        )

    def apply_bundle(
        self, target: object, bundle: OpBundle, direction: str
    ) -> dict[str, bool]:
        """把一个 op 的三个提交点幂等应用到目标库。返回各点是否为重复命中。"""
        now = self.clock.now_ms()
        origin = f"sync:{direction}"
        dup_flags: dict[str, bool] = {}

        req = WriteRequest.from_dict(bundle.request)
        # 复制的是“已提交的既成事实”，不带客户端当时的乐观锁版本
        req.expected_version = None
        m = target.commit_mutation(req, now, origin=origin)
        dup_flags[CP_POINTS[0]] = bool(m.duplicate)

        if bundle.credential is not None:
            cred = Credential.from_dict(bundle.credential)
            _, cred_dup = target.commit_credential(cred, now, origin=origin)
            dup_flags[CP_POINTS[1]] = bool(cred_dup)
        else:
            dup_flags[CP_POINTS[1]] = False

        if bundle.notification is not None:
            note = Notification.from_dict(bundle.notification)
            _, out_dup = target.commit_outbox(note, now, origin=origin)
            dup_flags[CP_POINTS[2]] = bool(out_dup)
        else:
            dup_flags[CP_POINTS[2]] = False
        return dup_flags

    # -- 增量同步（单向一轮） -----------------------------------------------

    def sync_old_to_new_once(self) -> SyncStats:
        stats = SyncStats(direction="old->new")
        last_seq = self._ckpt_old2new()
        ops = self.old.native_ops_since(last_seq)
        max_seq = last_seq
        for op_id, maxseq in ops:
            bundle = self.build_bundle(self.old, op_id)
            if bundle.biz and bundle.biz.get("status") == "rolled_back":
                stats.skipped_rolled_back += 1
                max_seq = max(max_seq, maxseq)
                self._set_ckpt_old2new(max_seq)
                stats.ops_detail.append({"op_id": op_id, "action": "skip_rolled_back"})
                continue
            dup = self.apply_bundle(self.new, bundle, "old->new")
            applied = sum(1 for v in dup.values() if not v)
            dups = sum(1 for v in dup.values() if v)
            stats.ops += 1
            stats.points_applied += applied
            stats.points_duplicate += dups
            stats.ops_detail.append({"op_id": op_id, "dup": dup})
            max_seq = max(max_seq, maxseq)
            # 每个 op 成功后推进水位：中途超时重跑只会幂等重放
            self._set_ckpt_old2new(max_seq)
        return stats

    def sync_new_to_old_once(self) -> SyncStats:
        stats = SyncStats(direction="new->old")
        watermarks = self._ckpt_new2old()
        ops = self.new.native_ops_since_watermarks(watermarks)
        # 以分片为单位推进水位
        advanced: dict[int, int] = dict(watermarks)
        for op_id, maxseq, shard in ops:
            bundle = self.build_bundle(self.new, op_id)
            if bundle.biz and bundle.biz.get("status") == "rolled_back":
                stats.skipped_rolled_back += 1
                advanced[shard] = max(advanced.get(shard, 0), maxseq)
                self._set_ckpt_new2old(advanced)
                stats.ops_detail.append({"op_id": op_id, "action": "skip_rolled_back"})
                continue
            dup = self.apply_bundle(self.old, bundle, "new->old")
            stats.ops += 1
            stats.points_applied += sum(1 for v in dup.values() if not v)
            stats.points_duplicate += sum(1 for v in dup.values() if v)
            stats.ops_detail.append({"op_id": op_id, "dup": dup})
            advanced[shard] = max(advanced.get(shard, 0), maxseq)
            self._set_ckpt_new2old(advanced)
        return stats

    def sync_once_both(self) -> tuple[SyncStats, SyncStats]:
        a = self.sync_old_to_new_once()
        b = self.sync_new_to_old_once()
        return a, b

    def drain(self, rounds: int = 6) -> tuple[SyncStats, SyncStats]:
        """反复双向同步直到一轮没有任何 op 被处理（或达到 rounds）。"""
        total_o2n = SyncStats(direction="old->new")
        total_n2o = SyncStats(direction="new->old")
        for _ in range(rounds):
            a = self.sync_old_to_new_once()
            b = self.sync_new_to_old_once()
            total_o2n.merge(a)
            total_n2o.merge(b)
            if a.ops == 0 and b.ops == 0:
                break
        return total_o2n, total_n2o
