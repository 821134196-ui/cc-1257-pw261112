"""新库：分片键值存储（Sharded Key-Value Store）。

原型用“每个分片一个 SQLite 文件 + 统一 KV 表”模拟分片 KV：
- 键是逻辑字符串（``acct:<账户>`` / ``entry:<分录ID>`` / ``biz:<op>`` /
  ``dedup:<凭据键>`` / ``outbox:<通知ID>``），值是 JSON；
- 同一业务操作的全部键都按**聚合分区**（账本行归属账户）路由到同一分片，
  因此“业务行 + 账本行 + 余额”的数据库内变更仍是单分片事务（一个提交点）；
- 每个分片有自己的 ``cp_journal``，提交标记与 KV 写入同事务；
- 跨分片没有分布式事务——这正是迁移时需要靠稳定 ID 幂等 + 对账收敛的原因。
"""

from __future__ import annotations

import json
import sqlite3
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Optional

from ..errors import AccountNotFound, DedupConflict, VersionConflict
from ..faults import FaultPlan
from ..model import (
    CP_DB,
    CP_DEDUP,
    CP_OUTBOX,
    Account,
    Credential,
    LedgerEntry,
    MutationResult,
    Notification,
    OpProbe,
    WriteRequest,
    entry_id_of,
    ntf_id_of,
    shard_of_partition,
)

SHARD_SCHEMA = """
CREATE TABLE IF NOT EXISTS kv (
    k TEXT PRIMARY KEY,
    v TEXT NOT NULL,
    ver INTEGER NOT NULL DEFAULT 1
);
CREATE TABLE IF NOT EXISTS cp_journal (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    op_id TEXT NOT NULL,
    point TEXT NOT NULL,
    origin TEXT NOT NULL DEFAULT 'native',
    marker TEXT,
    created_at INTEGER NOT NULL,
    detail TEXT
);
CREATE INDEX IF NOT EXISTS idx_cp_op ON cp_journal(op_id);
"""


def k_account(account_id: str) -> str:
    return f"acct:{account_id}"


def k_entry(entry_id: str) -> str:
    return f"entry:{entry_id}"


def k_biz(op_id: str) -> str:
    return f"biz:{op_id}"


def k_dedup(idem_key: str) -> str:
    return f"dedup:{idem_key}"


def k_outbox(ntf_id: str) -> str:
    return f"outbox:{ntf_id}"


class ShardKVStore:
    """分片 KV 库。``name`` 为故障规则目标名 ``new-kv``。"""

    name = "new-kv"
    kind = "kv"

    def __init__(
        self,
        dir_path: str | Path,
        shard_count: int = 4,
        faults: Optional[FaultPlan] = None,
    ):
        self.dir = Path(dir_path)
        self.dir.mkdir(parents=True, exist_ok=True)
        self.shard_count = shard_count
        self.faults: FaultPlan = faults or FaultPlan()
        for i in range(shard_count):
            conn = self._connect(i)
            try:
                conn.executescript(SHARD_SCHEMA)
            finally:
                conn.close()

    # -- 连接 / 路由 / 事务 -------------------------------------------------

    def shard_for(self, partition: str) -> int:
        return shard_of_partition(partition, self.shard_count)

    def _shard_path(self, shard: int) -> Path:
        return self.dir / f"shard-{shard}.db"

    def _connect(self, shard: int) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self._shard_path(shard)), isolation_level=None, timeout=10)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA busy_timeout=5000")
        return conn

    @contextmanager
    def _txn(self, partition: str, op_id: Optional[str], point: str):
        shard = self.shard_for(partition)
        conn = self._connect(shard)
        committed = False
        try:
            conn.execute("BEGIN IMMEDIATE")
            yield conn
            self.faults.before_commit(self.name, op_id, point)
            conn.execute("COMMIT")
            committed = True
            self.faults.after_commit(self.name, op_id, point)
        except BaseException:
            if not committed:
                try:
                    conn.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
            raise
        finally:
            conn.close()

    def close(self) -> None:
        return None

    # -- 低层 KV 辅助 -------------------------------------------------------

    @staticmethod
    def _json_loads(raw: Optional[str]) -> Optional[dict[str, Any]]:
        return json.loads(raw) if raw else None

    def _kv_get(self, conn: sqlite3.Connection, key: str) -> Optional[dict[str, Any]]:
        row = conn.execute("SELECT v FROM kv WHERE k=?", (key,)).fetchone()
        return self._json_loads(row["v"]) if row else None

    @staticmethod
    def _kv_put(conn: sqlite3.Connection, key: str, obj: dict[str, Any]) -> None:
        conn.execute(
            "INSERT INTO kv(k,v,ver) VALUES(?,?,1) "
            "ON CONFLICT(k) DO UPDATE SET v=excluded.v, ver=kv.ver+1",
            (key, json.dumps(obj, ensure_ascii=False, sort_keys=True)),
        )

    def _raw_put(self, partition: str, key: str, obj: dict[str, Any]) -> None:
        """快照装载用：直接写 KV，不写提交日志、不接故障。"""
        shard = self.shard_for(partition)
        conn = self._connect(shard)
        try:
            conn.execute(
                "INSERT INTO kv(k,v,ver) VALUES(?,?,1) "
                "ON CONFLICT(k) DO UPDATE SET v=excluded.v",
                (key, json.dumps(obj, ensure_ascii=False, sort_keys=True)),
            )
        finally:
            conn.close()

    def _find_shard_for_key(self, key: str) -> Optional[int]:
        for i in range(self.shard_count):
            conn = self._connect(i)
            try:
                row = conn.execute("SELECT 1 FROM kv WHERE k=?", (key,)).fetchone()
                if row:
                    return i
            finally:
                conn.close()
        return None

    def _scan_prefix(self, prefix: str) -> list[tuple[int, str, dict[str, Any]]]:
        out: list[tuple[int, str, dict[str, Any]]] = []
        for i in range(self.shard_count):
            conn = self._connect(i)
            try:
                rows = conn.execute(
                    "SELECT k,v FROM kv WHERE k LIKE ? ORDER BY k", (prefix + "%",)
                ).fetchall()
                for r in rows:
                    out.append((i, r["k"], json.loads(r["v"])))
            finally:
                conn.close()
        return out

    # -- meta（KV 库自身不放迁移水位；水位统一记在旧库 meta） ---------------

    def set_meta(self, key: str, value: str) -> None:
        self._raw_put("__meta__", f"__meta__:{key}", {"v": value})

    def get_meta(self, key: str, default: Optional[str] = None) -> Optional[str]:
        shard = self.shard_for("__meta__")
        conn = self._connect(shard)
        try:
            row = conn.execute(
                "SELECT v FROM kv WHERE k=?", (f"__meta__:{key}",)
            ).fetchone()
            return json.loads(row["v"])["v"] if row else default
        finally:
            conn.close()

    # -- 快照装载（全量回填） ----------------------------------------------

    def snapshot_load(
        self,
        accounts: list[Account],
        entries: list[LedgerEntry],
        bizs: list[dict[str, Any]],
        creds: list[Credential],
        outboxes: list[Notification],
    ) -> None:
        for a in accounts:
            self._raw_put(a.id, k_account(a.id), asdict_safe(a))
        for e in entries:
            self._raw_put(e.account_id, k_entry(e.id), asdict_safe(e))
        for b in bizs:
            self._raw_put(b["account_id"], k_biz(b["op_id"]), b)
        for c in creds:
            self._raw_put(c.account_id, k_dedup(c.idem_key), c.to_dict())
        for n in outboxes:
            self._raw_put(n.account_id, k_outbox(n.ntf_id), n.to_dict())

    # -- 账户 ---------------------------------------------------------------

    def seed_account(self, account: Account) -> None:
        self._raw_put(account.id, k_account(account.id), asdict_safe(account))

    def get_account(self, account_id: str) -> Optional[Account]:
        shard = self.shard_for(account_id)
        conn = self._connect(shard)
        try:
            obj = self._kv_get(conn, k_account(account_id))
            return Account(**obj) if obj else None
        finally:
            conn.close()

    def list_accounts(self) -> list[Account]:
        rows = self._scan_prefix("acct:")
        return [Account(**obj) for _, _, obj in rows]

    # -- 提交点 1：数据库内变更 ---------------------------------------------

    def commit_mutation(
        self,
        req: WriteRequest,
        now_ms: int,
        *,
        origin: str = "native",
    ) -> MutationResult:
        entry_key = k_entry(entry_id_of(req.op_id))
        with self._txn(req.account_id, req.op_id, CP_DB) as conn:
            acct_obj = self._kv_get(conn, k_account(req.account_id))
            if acct_obj is None:
                raise AccountNotFound(req.account_id)
            account = Account(**acct_obj)

            existing = self._kv_get(conn, entry_key)
            if existing is not None:
                e = LedgerEntry(**existing)
                if e.account_id != req.account_id or e.delta != req.delta:
                    raise DedupConflict(
                        f"entry:{e.id}", e.op_id, req.op_id, where=self.name
                    )
                return MutationResult(
                    op_id=req.op_id, applied=False, duplicate=True,
                    account=account, entry=e,
                )

            if req.expected_version is not None and account.version != req.expected_version:
                raise VersionConflict(req.account_id, req.expected_version, account.version)

            cur = conn.execute(
                "INSERT INTO cp_journal(op_id,point,origin,marker,created_at,detail)"
                " VALUES(?,?,?,?,?,?)",
                (req.op_id, CP_DB, origin, f"entry:{entry_id_of(req.op_id)}",
                 now_ms, json.dumps({"delta": req.delta}, ensure_ascii=False)),
            )
            cp_seq = int(cur.lastrowid)

            entry = LedgerEntry(
                id=entry_id_of(req.op_id), account_id=req.account_id,
                op_id=req.op_id, delta=req.delta, reason=req.reason,
                created_at=now_ms, seq=cp_seq, origin=origin,
            )
            self._kv_put(conn, entry_key, asdict_safe(entry))

            account.balance += req.delta
            account.version += 1
            self._kv_put(conn, k_account(req.account_id), asdict_safe(account))

            biz = {
                "op_id": req.op_id,
                "idem_key": req.idem_key,
                "account_id": req.account_id,
                "amount": req.amount,
                "request_json": json.dumps(req.to_dict(), ensure_ascii=False),
                "status": "committed",
                "origin": origin,
                "created_at": now_ms,
            }
            self._kv_put(conn, k_biz(req.op_id), biz)

            return MutationResult(
                op_id=req.op_id, applied=True, duplicate=False,
                account=account, entry=entry,
            )

    def apply_compensation(
        self,
        *,
        loser_op_id: str,
        account_id: str,
        reversal_delta: int,
        reason: str,
        now_ms: int,
        origin: str = "compensation",
    ) -> LedgerEntry:
        rev_id = f"LE-REV-{loser_op_id}"
        with self._txn(account_id, loser_op_id, CP_DB) as conn:
            rev_key = k_entry(rev_id)
            existing = self._kv_get(conn, rev_key)
            if existing is not None:
                return LedgerEntry(**existing)
            cur = conn.execute(
                "INSERT INTO cp_journal(op_id,point,origin,marker,created_at,detail)"
                " VALUES(?,?,?,?,?,?)",
                (loser_op_id, CP_DB, origin, f"reversal:{rev_id}", now_ms,
                 json.dumps({"reversal_delta": reversal_delta}, ensure_ascii=False)),
            )
            cp_seq = int(cur.lastrowid)
            entry = LedgerEntry(
                id=rev_id, account_id=account_id, op_id=loser_op_id,
                delta=reversal_delta, reason=reason, created_at=now_ms, seq=cp_seq,
                reversal_of=loser_op_id, origin=origin,
            )
            self._kv_put(conn, rev_key, asdict_safe(entry))

            acct_obj = self._kv_get(conn, k_account(account_id))
            if acct_obj is not None:
                acct_obj["balance"] += reversal_delta
                self._kv_put(conn, k_account(account_id), acct_obj)

            biz_obj = self._kv_get(conn, k_biz(loser_op_id))
            if biz_obj is not None:
                biz_obj["status"] = "rolled_back"
                self._kv_put(conn, k_biz(loser_op_id), biz_obj)
            return entry

    def mark_biz_status(self, op_id: str, status: str) -> None:
        shard = self._find_shard_for_key(k_biz(op_id))
        if shard is None:
            return
        conn = self._connect(shard)
        try:
            obj = self._kv_get(conn, k_biz(op_id))
            if obj is not None:
                obj["status"] = status
                self._kv_put(conn, k_biz(op_id), obj)
        finally:
            conn.close()

    # -- 提交点 2：去重凭据 -------------------------------------------------

    def commit_credential(
        self, cred: Credential, now_ms: int, *, origin: Optional[str] = None
    ) -> tuple[Credential, bool]:
        origin = origin or cred.origin
        with self._txn(cred.account_id, cred.op_id, CP_DEDUP) as conn:
            existing = self._kv_get(conn, k_dedup(cred.idem_key))
            if existing is not None:
                old = Credential(**existing)
                if old.op_id == cred.op_id and old.fingerprint == cred.fingerprint:
                    return old, True
                raise DedupConflict(
                    cred.idem_key, old.op_id, cred.op_id, where=self.name
                )
            self._kv_put(conn, k_dedup(cred.idem_key), cred.to_dict())
            conn.execute(
                "INSERT INTO cp_journal(op_id,point,origin,marker,created_at,detail)"
                " VALUES(?,?,?,?,?,?)",
                (cred.op_id, CP_DEDUP, origin, f"cred:{cred.idem_key}", now_ms,
                 json.dumps({"bound_op": cred.op_id}, ensure_ascii=False)),
            )
            return cred, False

    def resolve_credential_winner(
        self, idem_key: str, winner: Credential, now_ms: int
    ) -> None:
        with self._txn(winner.account_id, winner.op_id, CP_DEDUP) as conn:
            mapped = Credential(
                idem_key=idem_key, op_id=winner.op_id,
                fingerprint=winner.fingerprint, account_id=winner.account_id,
                status="committed", created_at=now_ms, origin="reconcile",
            )
            self._kv_put(conn, k_dedup(idem_key), mapped.to_dict())
            conn.execute(
                "INSERT INTO cp_journal(op_id,point,origin,marker,created_at,detail)"
                " VALUES(?,?,?,?,?,?)",
                (winner.op_id, CP_DEDUP, "reconcile", f"resolve:{idem_key}", now_ms,
                 json.dumps({"idem": idem_key, "winner": winner.op_id},
                            ensure_ascii=False)),
            )

    def get_credential(self, idem_key: str) -> Optional[Credential]:
        shard = self._find_shard_for_key(k_dedup(idem_key))
        if shard is None:
            return None
        conn = self._connect(shard)
        try:
            obj = self._kv_get(conn, k_dedup(idem_key))
            return Credential(**obj) if obj else None
        finally:
            conn.close()

    def get_credential_by_op(self, op_id: str) -> Optional[Credential]:
        for _, _, obj in self._scan_prefix("dedup:"):
            if obj.get("op_id") == op_id and obj.get("status") == "committed":
                return Credential(**obj)
        # 含 superseded 的也要能探测到（冲突现场证据）
        for _, _, obj in self._scan_prefix("dedup:"):
            if obj.get("op_id") == op_id:
                return Credential(**obj)
        return None

    def list_credentials(self) -> list[Credential]:
        rows = self._scan_prefix("dedup:")
        return [Credential(**obj) for _, _, obj in rows]

    # -- 提交点 3：通知 outbox ----------------------------------------------

    def commit_outbox(
        self, n: Notification, now_ms: int, *, origin: Optional[str] = None
    ) -> tuple[Notification, bool]:
        origin = origin or n.origin
        with self._txn(n.account_id, n.op_id, CP_OUTBOX) as conn:
            existing = self._kv_get(conn, k_outbox(n.ntf_id))
            if existing is not None:
                return Notification(**existing), True
            self._kv_put(conn, k_outbox(n.ntf_id), n.to_dict())
            conn.execute(
                "INSERT INTO cp_journal(op_id,point,origin,marker,created_at,detail)"
                " VALUES(?,?,?,?,?,?)",
                (n.op_id, CP_OUTBOX, origin, f"ntf:{n.ntf_id}", now_ms,
                 json.dumps({"due_at": n.due_at}, ensure_ascii=False)),
            )
            return n, False

    def _update_outbox_json(self, ntf_id: str, mutator) -> Optional[Notification]:
        shard = self._find_shard_for_key(k_outbox(ntf_id))
        if shard is None:
            return None
        conn = self._connect(shard)
        try:
            obj = self._kv_get(conn, k_outbox(ntf_id))
            if obj is None:
                return None
            mutator(obj)
            self._kv_put(conn, k_outbox(ntf_id), obj)
            return Notification(**obj)
        finally:
            conn.close()

    def bump_outbox_attempt(self, ntf_id: str) -> int:
        updated = self._update_outbox_json(
            ntf_id, lambda o: o.__setitem__("attempts", int(o.get("attempts", 0)) + 1)
        )
        return updated.attempts if updated else 0

    def mark_outbox_sent(self, ntf_id: str, now_ms: int) -> None:
        self._update_outbox_json(
            ntf_id,
            lambda o: (o.__setitem__("state", "sent"), o.__setitem__("sent_at", now_ms)),
        )

    def cancel_outbox(self, ntf_id: str, now_ms: int) -> None:
        self._update_outbox_json(ntf_id, lambda o: o.__setitem__("state", "cancelled"))

    def get_outbox(self, ntf_id: str) -> Optional[Notification]:
        shard = self._find_shard_for_key(k_outbox(ntf_id))
        if shard is None:
            return None
        conn = self._connect(shard)
        try:
            obj = self._kv_get(conn, k_outbox(ntf_id))
            return Notification(**obj) if obj else None
        finally:
            conn.close()

    def list_outbox(
        self, *, state: Optional[str] = None, due_at: Optional[int] = None
    ) -> list[Notification]:
        rows = [Notification(**obj) for _, _, obj in self._scan_prefix("outbox:")]
        if state is not None:
            rows = [n for n in rows if n.state == state]
        if due_at is not None:
            rows = [n for n in rows if n.due_at <= due_at]
        rows.sort(key=lambda n: (n.due_at, n.ntf_id))
        return rows

    # -- 业务行 / 账本行读取 ------------------------------------------------

    def get_biz(self, op_id: str) -> Optional[dict[str, Any]]:
        shard = self._find_shard_for_key(k_biz(op_id))
        if shard is None:
            return None
        conn = self._connect(shard)
        try:
            return self._kv_get(conn, k_biz(op_id))
        finally:
            conn.close()

    def list_biz(self) -> list[dict[str, Any]]:
        return [obj for _, _, obj in self._scan_prefix("biz:")]

    def get_entry(self, entry_id: str) -> Optional[LedgerEntry]:
        shard = self._find_shard_for_key(k_entry(entry_id))
        if shard is None:
            return None
        conn = self._connect(shard)
        try:
            obj = self._kv_get(conn, k_entry(entry_id))
            return LedgerEntry(**obj) if obj else None
        finally:
            conn.close()

    def list_entries(self, account_id: Optional[str] = None) -> list[LedgerEntry]:
        rows = [LedgerEntry(**obj) for _, _, obj in self._scan_prefix("entry:")]
        if account_id is not None:
            rows = [e for e in rows if e.account_id == account_id]
        rows.sort(key=lambda e: (e.seq or 0, e.id))
        return rows

    # -- 提交日志 / CDC 水位（每分片独立） ---------------------------------

    def cp_max_seq(self) -> int:
        m = 0
        for i in range(self.shard_count):
            conn = self._connect(i)
            try:
                row = conn.execute("SELECT COALESCE(MAX(seq),0) AS m FROM cp_journal").fetchone()
                m = max(m, int(row["m"]))
            finally:
                conn.close()
        return m

    def native_ops_since_watermarks(
        self, watermarks: dict[int, int]
    ) -> list[tuple[str, int, int]]:
        """返回各分片水位之后的原生 op：(op_id, max_seq_in_shard, shard)。"""
        out: list[tuple[str, int, int]] = []
        for i in range(self.shard_count):
            last = int(watermarks.get(i, 0))
            conn = self._connect(i)
            try:
                rows = conn.execute(
                    "SELECT op_id, MAX(seq) AS m FROM cp_journal "
                    "WHERE seq>? AND origin='native' GROUP BY op_id ORDER BY m",
                    (last,),
                ).fetchall()
                for r in rows:
                    out.append((r["op_id"], int(r["m"]), i))
            finally:
                conn.close()
        out.sort(key=lambda t: (t[2], t[1]))
        return out

    def cp_points_for(self, op_id: str) -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = []
        for i in range(self.shard_count):
            conn = self._connect(i)
            try:
                rows = conn.execute(
                    "SELECT seq,point,origin,marker,created_at,detail FROM cp_journal "
                    "WHERE op_id=? ORDER BY seq",
                    (op_id,),
                ).fetchall()
                for r in rows:
                    d = dict(r)
                    d["shard"] = i
                    out.append(d)
            finally:
                conn.close()
        return out

    def probe_op(self, op_id: str) -> OpProbe:
        entry = self.get_entry(entry_id_of(op_id))
        biz = self.get_biz(op_id)
        cred = self.get_credential_by_op(op_id)
        ntf = self.get_outbox(ntf_id_of(op_id))
        markers = self.cp_points_for(op_id)
        return OpProbe(
            store=self.name,
            op_id=op_id,
            db_present=entry is not None or biz is not None
            or any(m["point"] == CP_DB for m in markers),
            dedup_present=cred is not None
            or any(m["point"] == CP_DEDUP for m in markers),
            outbox_present=ntf is not None
            or any(m["point"] == CP_OUTBOX for m in markers),
            markers=markers,
        )


def asdict_safe(obj: Any) -> dict[str, Any]:
    """dataclass -> dict（避免在模块顶部引入 asdict 循环感）。"""
    from dataclasses import asdict

    return asdict(obj)
