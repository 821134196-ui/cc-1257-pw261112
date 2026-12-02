"""旧库：行表存储（Row Table Store）。

对应迁移起点的“行表库”：业务行、账本行（账户余额 + 分录）、去重凭据、
通知 outbox 都是关系表；每个提交点是一个独立 SQLite 事务，
并在同一事务内向 ``cp_journal`` 追加一条提交标记 —— 提交标记与数据
同生共死，超时探测时可以据此判定“没写 / 写了未回”。
"""

from __future__ import annotations

import json
import sqlite3
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Optional

from ..errors import DedupConflict, VersionConflict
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
)

SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (
    k TEXT PRIMARY KEY,
    v TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS ledger_account (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    balance INTEGER NOT NULL DEFAULT 0,
    version INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS ledger_entry (
    id TEXT PRIMARY KEY,
    account_id TEXT NOT NULL,
    op_id TEXT NOT NULL,
    delta INTEGER NOT NULL,
    reason TEXT NOT NULL DEFAULT '',
    reversal_of TEXT,
    origin TEXT NOT NULL DEFAULT 'native',
    seq INTEGER NOT NULL,
    created_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_entry_account_seq ON ledger_entry(account_id, seq);
CREATE TABLE IF NOT EXISTS biz_record (
    op_id TEXT PRIMARY KEY,
    idem_key TEXT NOT NULL UNIQUE,
    account_id TEXT NOT NULL,
    amount INTEGER NOT NULL,
    request_json TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'committed',
    origin TEXT NOT NULL DEFAULT 'native',
    created_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS dedup_credential (
    idem_key TEXT PRIMARY KEY,
    op_id TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    account_id TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'committed',
    superseded_by TEXT,
    origin TEXT NOT NULL DEFAULT 'native',
    created_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS notify_outbox (
    ntf_id TEXT PRIMARY KEY,
    op_id TEXT NOT NULL,
    account_id TEXT NOT NULL,
    title TEXT NOT NULL,
    body TEXT NOT NULL,
    due_at INTEGER NOT NULL,
    state TEXT NOT NULL DEFAULT 'pending',
    attempts INTEGER NOT NULL DEFAULT 0,
    origin TEXT NOT NULL DEFAULT 'native',
    created_at INTEGER NOT NULL,
    sent_at INTEGER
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


class RowTableStore:
    """旧代行表库。``name`` 是故障规则里使用的目标名。"""

    name = "old-row"
    kind = "row"

    def __init__(self, path: str | Path, faults: Optional[FaultPlan] = None):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.faults: FaultPlan = faults or FaultPlan()
        self._init_schema()

    # -- 连接 / 事务 --------------------------------------------------------

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(str(self.path), isolation_level=None, timeout=10)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA busy_timeout=5000")
        return conn

    def _init_schema(self) -> None:
        conn = self._connect()
        try:
            conn.executescript(SCHEMA)
        finally:
            conn.close()

    @contextmanager
    def _txn(self, op_id: Optional[str], point: str):
        """开一个立即写事务；提交边界接入故障注入。

        故障语义见 :mod:`migratekit.faults`：
        - before_commit 抛错 -> 尚未 COMMIT，退出时 ROLLBACK（没写）；
        - after_commit 抛错 -> 已 durable，不回滚（写了未回）。
        """
        conn = self._connect()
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

    def close(self) -> None:  # 连接均为短连接，这里仅为接口对称
        return None

    # -- meta ---------------------------------------------------------------

    def set_meta(self, key: str, value: str) -> None:
        conn = self._connect()
        try:
            conn.execute(
                "INSERT INTO meta(k,v) VALUES(?,?) "
                "ON CONFLICT(k) DO UPDATE SET v=excluded.v",
                (key, value),
            )
        finally:
            conn.close()

    def get_meta(self, key: str, default: Optional[str] = None) -> Optional[str]:
        conn = self._connect()
        try:
            row = conn.execute("SELECT v FROM meta WHERE k=?", (key,)).fetchone()
            return row["v"] if row else default
        finally:
            conn.close()

    # -- 种子 / 账户 ---------------------------------------------------------

    def seed_account(self, account: Account) -> None:
        conn = self._connect()
        try:
            conn.execute(
                "INSERT INTO ledger_account(id,name,balance,version) VALUES(?,?,?,?) "
                "ON CONFLICT(id) DO UPDATE SET name=excluded.name,"
                "balance=excluded.balance, version=excluded.version",
                (account.id, account.name, account.balance, account.version),
            )
        finally:
            conn.close()

    def get_account(self, account_id: str) -> Optional[Account]:
        conn = self._connect()
        try:
            row = conn.execute(
                "SELECT id,name,balance,version FROM ledger_account WHERE id=?",
                (account_id,),
            ).fetchone()
            return Account(**dict(row)) if row else None
        finally:
            conn.close()

    def list_accounts(self) -> list[Account]:
        conn = self._connect()
        try:
            rows = conn.execute(
                "SELECT id,name,balance,version FROM ledger_account ORDER BY id"
            ).fetchall()
            return [Account(**dict(r)) for r in rows]
        finally:
            conn.close()

    # -- 提交点 1：数据库内变更（业务行 + 账本行，单事务） ------------------

    def commit_mutation(
        self,
        req: WriteRequest,
        now_ms: int,
        *,
        origin: str = "native",
    ) -> MutationResult:
        entry_id = entry_id_of(req.op_id)
        with self._txn(req.op_id, CP_DB) as conn:
            acct_row = conn.execute(
                "SELECT id,name,balance,version FROM ledger_account WHERE id=?",
                (req.account_id,),
            ).fetchone()
            if acct_row is None:
                from ..errors import AccountNotFound

                raise AccountNotFound(req.account_id)
            account = Account(**dict(acct_row))

            existing_entry = conn.execute(
                "SELECT id,account_id,op_id,delta,reason,created_at,seq,"
                "reversal_of,origin FROM ledger_entry WHERE id=?",
                (entry_id,),
            ).fetchone()
            if existing_entry is not None:
                e = LedgerEntry(**dict(existing_entry))
                if e.account_id != req.account_id or e.delta != req.delta:
                    raise DedupConflict(
                        f"entry:{entry_id}", e.op_id, req.op_id, where=self.name
                    )
                return MutationResult(
                    op_id=req.op_id,
                    applied=False,
                    duplicate=True,
                    account=account,
                    entry=e,
                )

            # 乐观锁 CAS：仅原生客户端写入带 expected_version；复制回放不带。
            if req.expected_version is not None and account.version != req.expected_version:
                raise VersionConflict(req.account_id, req.expected_version, account.version)

            cur = conn.execute(
                "INSERT INTO cp_journal(op_id,point,origin,marker,created_at,detail)"
                " VALUES(?,?,?,?,?,?)",
                (req.op_id, CP_DB, origin, f"entry:{entry_id}", now_ms,
                 json.dumps({"delta": req.delta}, ensure_ascii=False)),
            )
            cp_seq = int(cur.lastrowid)
            conn.execute(
                "INSERT INTO ledger_entry(id,account_id,op_id,delta,reason,"
                "reversal_of,origin,seq,created_at) VALUES(?,?,?,?,?,?,?,?,?)",
                (entry_id, req.account_id, req.op_id, req.delta, req.reason,
                 None, origin, cp_seq, now_ms),
            )
            conn.execute(
                "UPDATE ledger_account SET balance=balance+?, version=version+1 WHERE id=?",
                (req.delta, req.account_id),
            )
            try:
                conn.execute(
                    "INSERT INTO biz_record(op_id,idem_key,account_id,amount,"
                    "request_json,status,origin,created_at) VALUES(?,?,?,?,?,?,?,?)",
                    (req.op_id, req.idem_key, req.account_id, req.amount,
                     json.dumps(req.to_dict(), ensure_ascii=False),
                     "committed", origin, now_ms),
                )
            except sqlite3.IntegrityError as exc:
                winner = conn.execute(
                    "SELECT op_id FROM biz_record WHERE idem_key=?", (req.idem_key,)
                ).fetchone()
                raise DedupConflict(
                    req.idem_key,
                    winner["op_id"] if winner else "?",
                    req.op_id,
                    where=self.name,
                ) from exc

            new_acct = conn.execute(
                "SELECT id,name,balance,version FROM ledger_account WHERE id=?",
                (req.account_id,),
            ).fetchone()
            return MutationResult(
                op_id=req.op_id,
                applied=True,
                duplicate=False,
                account=Account(**dict(new_acct)),
                entry=LedgerEntry(
                    id=entry_id, account_id=req.account_id, op_id=req.op_id,
                    delta=req.delta, reason=req.reason, created_at=now_ms,
                    seq=cp_seq, origin=origin,
                ),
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
        """对已提交但被判负的操作做**补偿回退**：追加一笔反向分录并把
        业务行标记 rolled_back。账本只追加、不删改历史。"""
        rev_id = f"LE-REV-{loser_op_id}"
        with self._txn(loser_op_id, CP_DB) as conn:
            exists = conn.execute(
                "SELECT id FROM ledger_entry WHERE id=?", (rev_id,)
            ).fetchone()
            if exists is not None:
                return LedgerEntry(
                    id=rev_id, account_id=account_id, op_id=loser_op_id,
                    delta=reversal_delta, reason=reason, created_at=now_ms,
                    reversal_of=loser_op_id, origin=origin,
                )
            cur = conn.execute(
                "INSERT INTO cp_journal(op_id,point,origin,marker,created_at,detail)"
                " VALUES(?,?,?,?,?,?)",
                (loser_op_id, CP_DB, origin, f"reversal:{rev_id}", now_ms,
                 json.dumps({"reversal_delta": reversal_delta}, ensure_ascii=False)),
            )
            cp_seq = int(cur.lastrowid)
            conn.execute(
                "INSERT INTO ledger_entry(id,account_id,op_id,delta,reason,"
                "reversal_of,origin,seq,created_at) VALUES(?,?,?,?,?,?,?,?,?)",
                (rev_id, account_id, loser_op_id, reversal_delta, reason,
                 loser_op_id, origin, cp_seq, now_ms),
            )
            conn.execute(
                "UPDATE ledger_account SET balance=balance+? WHERE id=?",
                (reversal_delta, account_id),
            )
            conn.execute(
                "UPDATE biz_record SET status='rolled_back' WHERE op_id=?",
                (loser_op_id,),
            )
            return LedgerEntry(
                id=rev_id, account_id=account_id, op_id=loser_op_id,
                delta=reversal_delta, reason=reason, created_at=now_ms, seq=cp_seq,
                reversal_of=loser_op_id, origin=origin,
            )

    def mark_biz_status(self, op_id: str, status: str) -> None:
        conn = self._connect()
        try:
            conn.execute("UPDATE biz_record SET status=? WHERE op_id=?", (status, op_id))
        finally:
            conn.close()

    # -- 提交点 2：去重凭据 -------------------------------------------------

    def commit_credential(
        self, cred: Credential, now_ms: int, *, origin: Optional[str] = None
    ) -> tuple[Credential, bool]:
        origin = origin or cred.origin
        with self._txn(cred.op_id, CP_DEDUP) as conn:
            row = conn.execute(
                "SELECT idem_key,op_id,fingerprint,account_id,status,"
                "superseded_by,origin,created_at FROM dedup_credential WHERE idem_key=?",
                (cred.idem_key,),
            ).fetchone()
            if row is not None:
                old = Credential(**dict(row))
                if old.op_id == cred.op_id and old.fingerprint == cred.fingerprint:
                    return old, True
                raise DedupConflict(
                    cred.idem_key, old.op_id, cred.op_id, where=self.name
                )
            conn.execute(
                "INSERT INTO dedup_credential(idem_key,op_id,fingerprint,account_id,"
                "status,superseded_by,origin,created_at) VALUES(?,?,?,?,?,?,?,?)",
                (cred.idem_key, cred.op_id, cred.fingerprint, cred.account_id,
                 cred.status, cred.superseded_by, origin, now_ms),
            )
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
        """对账修复：把同键冲突的凭据映射改判到先提交的赢家，并留提交日志。"""
        with self._txn(winner.op_id, CP_DEDUP) as conn:
            conn.execute(
                "INSERT INTO dedup_credential(idem_key,op_id,fingerprint,account_id,"
                "status,superseded_by,origin,created_at) VALUES(?,?,?,?,?,?,?,?) "
                "ON CONFLICT(idem_key) DO UPDATE SET op_id=excluded.op_id,"
                "fingerprint=excluded.fingerprint,account_id=excluded.account_id,"
                "status='committed',superseded_by=NULL",
                (idem_key, winner.op_id, winner.fingerprint, winner.account_id,
                 "committed", None, "reconcile", now_ms),
            )
            conn.execute(
                "INSERT INTO cp_journal(op_id,point,origin,marker,created_at,detail)"
                " VALUES(?,?,?,?,?,?)",
                (winner.op_id, CP_DEDUP, "reconcile", f"resolve:{idem_key}", now_ms,
                 json.dumps({"idem": idem_key, "winner": winner.op_id},
                            ensure_ascii=False)),
            )

    def get_credential(self, idem_key: str) -> Optional[Credential]:
        conn = self._connect()
        try:
            row = conn.execute(
                "SELECT idem_key,op_id,fingerprint,account_id,status,"
                "superseded_by,origin,created_at FROM dedup_credential WHERE idem_key=?",
                (idem_key,),
            ).fetchone()
            return Credential(**dict(row)) if row else None
        finally:
            conn.close()

    def get_credential_by_op(self, op_id: str) -> Optional[Credential]:
        conn = self._connect()
        try:
            row = conn.execute(
                "SELECT idem_key,op_id,fingerprint,account_id,status,"
                "superseded_by,origin,created_at FROM dedup_credential WHERE op_id=?",
                (op_id,),
            ).fetchone()
            return Credential(**dict(row)) if row else None
        finally:
            conn.close()

    def list_credentials(self) -> list[Credential]:
        conn = self._connect()
        try:
            rows = conn.execute(
                "SELECT idem_key,op_id,fingerprint,account_id,status,"
                "superseded_by,origin,created_at FROM dedup_credential ORDER BY idem_key"
            ).fetchall()
            return [Credential(**dict(r)) for r in rows]
        finally:
            conn.close()

    # -- 提交点 3：通知 outbox ----------------------------------------------

    def commit_outbox(
        self, n: Notification, now_ms: int, *, origin: Optional[str] = None
    ) -> tuple[Notification, bool]:
        origin = origin or n.origin
        with self._txn(n.op_id, CP_OUTBOX) as conn:
            row = conn.execute(
                "SELECT ntf_id,op_id,account_id,title,body,due_at,state,attempts,"
                "origin,created_at,sent_at FROM notify_outbox WHERE ntf_id=?",
                (n.ntf_id,),
            ).fetchone()
            if row is not None:
                return Notification(**dict(row)), True
            conn.execute(
                "INSERT INTO notify_outbox(ntf_id,op_id,account_id,title,body,due_at,"
                "state,attempts,origin,created_at,sent_at) VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                (n.ntf_id, n.op_id, n.account_id, n.title, n.body, n.due_at,
                 n.state, n.attempts, origin, now_ms, None),
            )
            conn.execute(
                "INSERT INTO cp_journal(op_id,point,origin,marker,created_at,detail)"
                " VALUES(?,?,?,?,?,?)",
                (n.op_id, CP_OUTBOX, origin, f"ntf:{n.ntf_id}", now_ms,
                 json.dumps({"due_at": n.due_at}, ensure_ascii=False)),
            )
            return n, False

    def bump_outbox_attempt(self, ntf_id: str) -> int:
        conn = self._connect()
        try:
            conn.execute(
                "UPDATE notify_outbox SET attempts=attempts+1 WHERE ntf_id=?",
                (ntf_id,),
            )
            row = conn.execute(
                "SELECT attempts FROM notify_outbox WHERE ntf_id=?", (ntf_id,)
            ).fetchone()
            return int(row["attempts"]) if row else 0
        finally:
            conn.close()

    def mark_outbox_sent(self, ntf_id: str, now_ms: int) -> None:
        conn = self._connect()
        try:
            conn.execute(
                "UPDATE notify_outbox SET state='sent', sent_at=? WHERE ntf_id=?",
                (now_ms, ntf_id),
            )
        finally:
            conn.close()

    def cancel_outbox(self, ntf_id: str, now_ms: int) -> None:
        conn = self._connect()
        try:
            conn.execute(
                "UPDATE notify_outbox SET state='cancelled' WHERE ntf_id=?",
                (ntf_id,),
            )
        finally:
            conn.close()

    def get_outbox(self, ntf_id: str) -> Optional[Notification]:
        conn = self._connect()
        try:
            row = conn.execute(
                "SELECT ntf_id,op_id,account_id,title,body,due_at,state,attempts,"
                "origin,created_at,sent_at FROM notify_outbox WHERE ntf_id=?",
                (ntf_id,),
            ).fetchone()
            return Notification(**dict(row)) if row else None
        finally:
            conn.close()

    def list_outbox(
        self, *, state: Optional[str] = None, due_at: Optional[int] = None
    ) -> list[Notification]:
        sql = (
            "SELECT ntf_id,op_id,account_id,title,body,due_at,state,attempts,"
            "origin,created_at,sent_at FROM notify_outbox"
        )
        clauses, args = [], []
        if state is not None:
            clauses.append("state=?")
            args.append(state)
        if due_at is not None:
            clauses.append("due_at<=?")
            args.append(due_at)
        if clauses:
            sql += " WHERE " + " AND ".join(clauses)
        sql += " ORDER BY due_at, ntf_id"
        conn = self._connect()
        try:
            rows = conn.execute(sql, args).fetchall()
            return [Notification(**dict(r)) for r in rows]
        finally:
            conn.close()

    # -- 业务行 / 账本行读取 ------------------------------------------------

    def get_biz(self, op_id: str) -> Optional[dict[str, Any]]:
        conn = self._connect()
        try:
            row = conn.execute(
                "SELECT op_id,idem_key,account_id,amount,request_json,status,origin,"
                "created_at FROM biz_record WHERE op_id=?",
                (op_id,),
            ).fetchone()
            return dict(row) if row else None
        finally:
            conn.close()

    def list_biz(self) -> list[dict[str, Any]]:
        conn = self._connect()
        try:
            rows = conn.execute(
                "SELECT op_id,idem_key,account_id,amount,request_json,status,origin,"
                "created_at FROM biz_record ORDER BY op_id"
            ).fetchall()
            return [dict(r) for r in rows]
        finally:
            conn.close()

    def get_entry(self, entry_id: str) -> Optional[LedgerEntry]:
        conn = self._connect()
        try:
            row = conn.execute(
                "SELECT id,account_id,op_id,delta,reason,created_at,seq,"
                "reversal_of,origin FROM ledger_entry WHERE id=?",
                (entry_id,),
            ).fetchone()
            return LedgerEntry(**dict(row)) if row else None
        finally:
            conn.close()

    def list_entries(self, account_id: Optional[str] = None) -> list[LedgerEntry]:
        conn = self._connect()
        try:
            if account_id is None:
                rows = conn.execute(
                    "SELECT id,account_id,op_id,delta,reason,created_at,seq,"
                    "reversal_of,origin FROM ledger_entry ORDER BY seq, id"
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT id,account_id,op_id,delta,reason,created_at,seq,"
                    "reversal_of,origin FROM ledger_entry WHERE account_id=? "
                    "ORDER BY seq, id",
                    (account_id,),
                ).fetchall()
            return [LedgerEntry(**dict(r)) for r in rows]
        finally:
            conn.close()

    # -- 提交日志 / CDC 水位 -----------------------------------------------

    def cp_max_seq(self) -> int:
        conn = self._connect()
        try:
            row = conn.execute("SELECT COALESCE(MAX(seq),0) AS m FROM cp_journal").fetchone()
            return int(row["m"])
        finally:
            conn.close()

    def native_ops_since(self, last_seq: int) -> list[tuple[str, int]]:
        """返回水位之后**原生**提交涉及的 (op_id, 该 op 最大日志序号)。

        复制回放写入的日志 origin='sync:*'，不会被反向 CDC 再推回去，
        避免两库之间来回乒乓。
        """
        conn = self._connect()
        try:
            rows = conn.execute(
                "SELECT op_id, MAX(seq) AS m FROM cp_journal "
                "WHERE seq>? AND origin='native' GROUP BY op_id ORDER BY m",
                (last_seq,),
            ).fetchall()
            return [(r["op_id"], int(r["m"])) for r in rows]
        finally:
            conn.close()

    def cp_points_for(self, op_id: str) -> list[dict[str, Any]]:
        conn = self._connect()
        try:
            rows = conn.execute(
                "SELECT seq,point,origin,marker,created_at,detail FROM cp_journal "
                "WHERE op_id=? ORDER BY seq",
                (op_id,),
            ).fetchall()
            return [dict(r) for r in rows]
        finally:
            conn.close()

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
