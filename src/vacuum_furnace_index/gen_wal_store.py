"""SQLite WAL optimistic-lock generation store for vacuum furnace schedules."""

from __future__ import annotations

import json
import sqlite3
import threading
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


@dataclass(frozen=True)
class WalGenerationState:
    version_seq: int
    gen_label: str
    policy_digest: str
    active_slots: tuple[str, ...]
    revoked_slots: tuple[str, ...]
    updated_utc: str
    degraded: bool = False
    degrade_code: str = "OK"


@dataclass(frozen=True)
class WalCommitResult:
    accepted: bool
    status_code: str
    state: WalGenerationState
    message: str = ""


class FurnaceWalStore:
    """Thread-safe SQLite WAL store using BEGIN IMMEDIATE optimistic locking."""

    def __init__(self, db_path: str | Path) -> None:
        self._lock = threading.RLock()
        self._requested_path = Path(db_path)
        self.degraded_mode = False
        self.degrade_code = "OK"
        self.degrade_reason = ""
        self._conn = self._open_connection(self._requested_path)
        self._initialize_tables()

    def _open_connection(self, target: Path) -> sqlite3.Connection:
        if str(target) == ":memory:":
            return sqlite3.connect(":memory:", check_same_thread=False, isolation_level=None)
        try:
            parent = target.parent
            if parent.exists() and not parent.is_dir():
                raise NotADirectoryError(f"parent path is a regular file: {parent}")
            for ancestor in parent.parents:
                if ancestor.exists() and not ancestor.is_dir():
                    raise NotADirectoryError(f"ancestor path is a regular file: {ancestor}")
            parent.mkdir(parents=True, exist_ok=True)
            conn = sqlite3.connect(
                str(target),
                timeout=5.0,
                check_same_thread=False,
                isolation_level=None,
            )
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA synchronous=NORMAL")
            return conn
        except (OSError, sqlite3.Error) as exc:
            self.degraded_mode = True
            self.degrade_code = "DEGRADED_MEMORY_WAL"
            self.degrade_reason = f"{type(exc).__name__}: {exc}"
            return sqlite3.connect(":memory:", check_same_thread=False, isolation_level=None)

    def _initialize_tables(self) -> None:
        with self._lock:
            cur = self._conn.cursor()
            cur.execute("BEGIN IMMEDIATE")
            try:
                cur.execute(
                    """
                    CREATE TABLE IF NOT EXISTS furnace_gen_lock (
                        lock_slot INTEGER PRIMARY KEY CHECK (lock_slot = 1),
                        version_seq INTEGER NOT NULL,
                        gen_label TEXT NOT NULL,
                        policy_digest TEXT NOT NULL,
                        active_slot_json TEXT NOT NULL,
                        revoked_slot_json TEXT NOT NULL,
                        updated_utc TEXT NOT NULL
                    )
                    """
                )
                cur.execute(
                    """
                    CREATE TABLE IF NOT EXISTS furnace_gen_history (
                        version_seq INTEGER PRIMARY KEY,
                        gen_label TEXT NOT NULL,
                        policy_digest TEXT NOT NULL,
                        snapshot_json TEXT NOT NULL,
                        created_utc TEXT NOT NULL
                    )
                    """
                )
                row = cur.execute(
                    "SELECT version_seq FROM furnace_gen_lock WHERE lock_slot = 1"
                ).fetchone()
                if row is None:
                    now = utc_now_iso()
                    seed_digest = "0" * 64
                    cur.execute(
                        """
                        INSERT INTO furnace_gen_lock (
                            lock_slot, version_seq, gen_label, policy_digest,
                            active_slot_json, revoked_slot_json, updated_utc
                        ) VALUES (1, 0, 'GEN-0000', ?, '[]', '[]', ?)
                        """,
                        (seed_digest, now),
                    )
                    cur.execute(
                        """
                        INSERT INTO furnace_gen_history (
                            version_seq, gen_label, policy_digest, snapshot_json, created_utc
                        ) VALUES (0, 'GEN-0000', ?, ?, ?)
                        """,
                        (
                            seed_digest,
                            json.dumps({"active_slots": [], "revoked_slots": [], "metadata": {}}, sort_keys=True),
                            now,
                        ),
                    )
                cur.execute("COMMIT")
            except Exception:
                cur.execute("ROLLBACK")
                raise

    def read_active_generation(self) -> WalGenerationState:
        with self._lock:
            row = self._conn.execute(
                """
                SELECT version_seq, gen_label, policy_digest, active_slot_json, revoked_slot_json, updated_utc
                FROM furnace_gen_lock WHERE lock_slot = 1
                """
            ).fetchone()
            assert row is not None
            return WalGenerationState(
                version_seq=int(row[0]),
                gen_label=str(row[1]),
                policy_digest=str(row[2]),
                active_slots=tuple(json.loads(row[3])),
                revoked_slots=tuple(json.loads(row[4])),
                updated_utc=str(row[5]),
                degraded=self.degraded_mode,
                degrade_code=self.degrade_code,
            )

    def commit_generation_atomic(
        self,
        expected_version: int,
        next_gen_label: str,
        policy_digest: str,
        active_slots: list[str] | tuple[str, ...],
        revoked_slots: list[str] | tuple[str, ...],
        metadata: dict[str, Any] | None = None,
    ) -> WalCommitResult:
        sorted_active = sorted(set(active_slots))
        sorted_revoked = sorted(set(revoked_slots))
        now = utc_now_iso()
        with self._lock:
            cur = self._conn.cursor()
            cur.execute("BEGIN IMMEDIATE")
            try:
                current = cur.execute(
                    """
                    SELECT version_seq, gen_label, policy_digest, active_slot_json, revoked_slot_json, updated_utc
                    FROM furnace_gen_lock WHERE lock_slot = 1
                    """
                ).fetchone()
                assert current is not None
                cur_ver = int(current[0])
                if cur_ver != expected_version:
                    cur.execute("ROLLBACK")
                    cur_state = WalGenerationState(
                        version_seq=cur_ver,
                        gen_label=str(current[1]),
                        policy_digest=str(current[2]),
                        active_slots=tuple(json.loads(current[3])),
                        revoked_slots=tuple(json.loads(current[4])),
                        updated_utc=str(current[5]),
                        degraded=self.degraded_mode,
                        degrade_code=self.degrade_code,
                    )
                    return WalCommitResult(
                        accepted=False,
                        status_code="STALE_GENERATION_CONFLICT",
                        state=cur_state,
                        message=f"expected version {expected_version} != current {cur_ver}",
                    )
                next_ver = cur_ver + 1
                active_json = json.dumps(sorted_active)
                revoked_json = json.dumps(sorted_revoked)
                cur.execute(
                    """
                    UPDATE furnace_gen_lock
                    SET version_seq = ?, gen_label = ?, policy_digest = ?,
                        active_slot_json = ?, revoked_slot_json = ?, updated_utc = ?
                    WHERE lock_slot = 1 AND version_seq = ?
                    """,
                    (next_ver, next_gen_label, policy_digest, active_json, revoked_json, now, expected_version),
                )
                if cur.rowcount != 1:
                    cur.execute("ROLLBACK")
                    raise sqlite3.IntegrityError("optimistic lock update affected 0 rows")
                snap_payload = {
                    "active_slots": sorted_active,
                    "revoked_slots": sorted_revoked,
                    "metadata": metadata or {},
                }
                cur.execute(
                    """
                    INSERT INTO furnace_gen_history (
                        version_seq, gen_label, policy_digest, snapshot_json, created_utc
                    ) VALUES (?, ?, ?, ?, ?)
                    """,
                    (next_ver, next_gen_label, policy_digest, json.dumps(snap_payload, sort_keys=True), now),
                )
                cur.execute("COMMIT")
                next_state = WalGenerationState(
                    version_seq=next_ver,
                    gen_label=next_gen_label,
                    policy_digest=policy_digest,
                    active_slots=tuple(sorted_active),
                    revoked_slots=tuple(sorted_revoked),
                    updated_utc=now,
                    degraded=self.degraded_mode,
                    degrade_code=self.degrade_code,
                )
                return WalCommitResult(
                    accepted=True,
                    status_code="COMMITTED",
                    state=next_state,
                    message=f"advanced to version {next_ver}",
                )
            except Exception:
                try:
                    cur.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
                raise

    def load_snapshot(self, version_seq: int) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                """
                SELECT version_seq, gen_label, policy_digest, snapshot_json, created_utc
                FROM furnace_gen_history WHERE version_seq = ?
                """,
                (version_seq,),
            ).fetchone()
            if row is None:
                return None
            snap = json.loads(row[3])
            return {
                "version_seq": int(row[0]),
                "gen_label": str(row[1]),
                "policy_digest": str(row[2]),
                "active_slots": snap.get("active_slots", []),
                "revoked_slots": snap.get("revoked_slots", []),
                "metadata": snap.get("metadata", {}),
                "created_utc": str(row[4]),
            }

    def list_history(self, limit: int = 20) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT version_seq, gen_label, policy_digest, created_utc
                FROM furnace_gen_history ORDER BY version_seq DESC LIMIT ?
                """,
                (max(1, limit),),
            ).fetchall()
            return [
                {
                    "version_seq": int(r[0]),
                    "gen_label": str(r[1]),
                    "policy_digest": str(r[2]),
                    "created_utc": str(r[3]),
                }
                for r in rows
            ]

    def close(self) -> None:
        with self._lock:
            self._conn.close()
