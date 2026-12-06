"""SQLite persistence for the cross-generation correspondence.

One row per client request stores the full mapping
``client_id  <->  old_id (first confirmation)  <->  new_id (one-shot)``
plus the state machine position, the conversion decision and the final
answer.  An append-only ``events`` table records every state transition and
every backend terminal / timeout / disconnect / reconciliation so that the
three classes of outcome stay distinguishable after a proxy restart.

The database file (plus WAL sidecars) is covered by the repository
``.gitignore`` (``*.db`` / ``*.db-wal`` ...).
"""
from __future__ import annotations

import json
import os
import sqlite3
import time
from typing import Any, Iterable

# ---------------------------------------------------------------- states

ST_RECEIVED = "RECEIVED"
ST_OLD_SUBMITTING = "OLD_SUBMITTING"
ST_OLD_ACCEPTED = "OLD_ACCEPTED"          # first confirmation in hand
ST_OLD_TERMINAL = "OLD_TERMINAL"         # second confirmation received
ST_OLD_TIMEOUT = "OLD_TIMEOUT"
ST_OLD_DISCONNECTED = "OLD_DISCONNECTED"
ST_HANDOFFING = "HANDOFFING"
ST_NEW_SUBMITTING = "NEW_SUBMITTING"
ST_NEW_DONE = "NEW_DONE"
ST_ANSWERED = "ANSWERED"                 # definitive answer delivered & persisted
ST_IN_DOUBT = "IN_DOUBT"                 # explicit unknown-outcome answer delivered

# Reconciliation (out-of-band old-status lookup after detach / fault) states.
RC_NONE = "none"
RC_PENDING = "pending"
RC_DONE = "done"
RC_LOST = "lost"

# Event kinds
EV_RECEIVED = "RECEIVED"
EV_RETRY = "REQUEST_RETRY"
EV_OLD_SUBMIT = "OLD_SUBMIT"
EV_OLD_ACCEPT = "OLD_ACCEPT"
EV_OLD_TERMINAL = "OLD_TERMINAL"
EV_OLD_TIMEOUT = "OLD_TIMEOUT"
EV_OLD_DISCONNECT = "OLD_DISCONNECT"
EV_CUTOVER = "CUTOVER"
EV_HANDOFF_DECISION = "HANDOFF_DECISION"
EV_HANDOFF_DETACH = "HANDOFF_DETACH_OLD"
EV_HANDOFF_CALL = "HANDOFF_NEW_CALL"
EV_NEW_FINAL = "NEW_FINAL"
EV_ANSWER = "ANSWERED"
EV_IN_DOUBT = "IN_DOUBT"
EV_RECONCILE_QUERY = "RECONCILE_QUERY"
EV_LATE_TERMINAL = "OLD_LATE_TERMINAL"
EV_OLD_LOST = "OLD_LOST"
EV_RECOVERY = "RECOVERY"

_COLUMNS = {
    "client_id", "client_addr", "op", "idempotency_key", "args_json", "state",
    "strategy", "decision_kind", "decision_reasons", "old_id", "new_id",
    "old_terminal_json", "new_terminal_json", "answer_json",
    "reconcile_state", "reconcile_json", "created_at", "updated_at",
    "accepted_at", "cutover_at", "settled_at", "attempts",
}

# Columns whose value is stored as JSON text (accept dicts/lists directly).
_JSON_COLUMNS = {
    "args_json", "decision_reasons", "old_terminal_json",
    "new_terminal_json", "answer_json", "reconcile_json",
}


class Store:
    def __init__(self, path: str = ":memory:") -> None:
        self.path = path
        if path != ":memory:":
            os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
        self.db = sqlite3.connect(path, check_same_thread=False)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=NORMAL")
        self.db.execute("PRAGMA foreign_keys=ON")
        self._init_schema()

    def close(self) -> None:
        try:
            self.db.commit()
            self.db.close()
        except sqlite3.Error:
            pass

    def _init_schema(self) -> None:
        self.db.executescript(
            """
            CREATE TABLE IF NOT EXISTS correlations (
                client_id          TEXT PRIMARY KEY,
                client_addr        TEXT NOT NULL DEFAULT '',
                op                 TEXT NOT NULL,
                idempotency_key    TEXT,
                args_json          TEXT NOT NULL,
                state              TEXT NOT NULL,
                strategy           TEXT,
                decision_kind      TEXT,
                decision_reasons   TEXT,
                old_id             TEXT,
                new_id             TEXT,
                old_terminal_json  TEXT,
                new_terminal_json  TEXT,
                answer_json        TEXT,
                reconcile_state    TEXT NOT NULL DEFAULT 'none',
                reconcile_json     TEXT,
                created_at         REAL NOT NULL,
                updated_at         REAL NOT NULL,
                accepted_at        REAL,
                cutover_at         REAL,
                settled_at         REAL,
                attempts           INTEGER NOT NULL DEFAULT 0
            );
            CREATE INDEX IF NOT EXISTS idx_corr_state ON correlations(state);
            CREATE INDEX IF NOT EXISTS idx_corr_old ON correlations(old_id);
            CREATE INDEX IF NOT EXISTS idx_corr_idem ON correlations(idempotency_key);

            CREATE TABLE IF NOT EXISTS events (
                seq        INTEGER PRIMARY KEY AUTOINCREMENT,
                client_id  TEXT NOT NULL,
                ts         REAL NOT NULL,
                kind       TEXT NOT NULL,
                detail_json TEXT
            );
            CREATE INDEX IF NOT EXISTS idx_events_client ON events(client_id, seq);

            CREATE TABLE IF NOT EXISTS meta (
                key    TEXT PRIMARY KEY,
                value  TEXT NOT NULL
            );
            """
        )
        self.db.commit()

    # ------------------------------------------------------------ meta

    def set_meta(self, key: str, value: str) -> None:
        self.db.execute(
            "INSERT INTO meta(key, value) VALUES(?, ?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (key, value),
        )
        self.db.commit()

    def get_meta(self, key: str, default: str | None = None) -> str | None:
        row = self.db.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
        return row["value"] if row else default

    # ------------------------------------------------------------ rows

    @staticmethod
    def _row_to_dict(row: sqlite3.Row | None) -> dict[str, Any] | None:
        if row is None:
            return None
        d = dict(row)
        for col in ("args_json", "decision_reasons", "old_terminal_json",
                    "new_terminal_json", "answer_json", "reconcile_json"):
            raw = d.get(col)
            target = col[:-5] if col.endswith("_json") else col
            if raw is not None:
                try:
                    d[target] = json.loads(raw)
                except json.JSONDecodeError:
                    d[target] = raw
            else:
                d[target] = None
        return d

    def insert_request(
        self,
        client_id: str,
        *,
        op: str,
        args: dict[str, Any],
        idempotency_key: str | None,
        client_addr: str = "",
    ) -> dict[str, Any]:
        now = time.time()
        self.db.execute(
            """
            INSERT INTO correlations
              (client_id, client_addr, op, idempotency_key, args_json, state,
               created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(client_id) DO NOTHING
            """,
            (client_id, client_addr, op, idempotency_key,
             json.dumps(args, ensure_ascii=False), ST_RECEIVED, now, now),
        )
        self.db.commit()
        return self.get(client_id)  # type: ignore[return-value]

    def get(self, client_id: str) -> dict[str, Any] | None:
        return self._row_to_dict(
            self.db.execute(
                "SELECT * FROM correlations WHERE client_id=?", (client_id,)
            ).fetchone()
        )

    def update(self, client_id: str, state: str | None = None, **fields: Any) -> None:
        sets: list[str] = ["updated_at=?"]
        params: list[Any] = [time.time()]
        if state is not None:
            sets.append("state=?")
            params.append(state)
        for key, value in fields.items():
            if key not in _COLUMNS:
                raise ValueError(f"unknown column {key!r}")
            if key in _JSON_COLUMNS and value is not None and not isinstance(value, str):
                value = json.dumps(value, ensure_ascii=False)
            sets.append(f"{key}=?")
            params.append(value)
        params.append(client_id)
        self.db.execute(
            f"UPDATE correlations SET {', '.join(sets)} WHERE client_id=?", params
        )
        self.db.commit()

    def set_old_accept(self, client_id: str, old_id: str) -> None:
        self.update(
            client_id, ST_OLD_ACCEPTED,
            old_id=old_id, accepted_at=time.time(), attempts=1,
        )

    def set_answer(self, client_id: str, answer: dict[str, Any]) -> bool:
        """Persist the terminal answer exactly once (CAS on answer_json IS NULL).

        Returns True if this call won the settlement.
        """
        state = ST_IN_DOUBT if answer.get("outcome") == "in_doubt" else ST_ANSWERED
        now = time.time()
        cursor = self.db.execute(
            "UPDATE correlations SET answer_json=?, state=?, settled_at=?, "
            "updated_at=? WHERE client_id=? AND answer_json IS NULL",
            (json.dumps(answer, ensure_ascii=False), state, now, now, client_id),
        )
        self.db.commit()
        return cursor.rowcount == 1

    def set_reconcile(self, client_id: str, reconcile_state: str,
                      result: dict[str, Any] | None = None) -> None:
        self.update(
            client_id,
            reconcile_state=reconcile_state,
            reconcile_json=result,
        )

    def list_by_state(self, *states: str) -> list[dict[str, Any]]:
        if not states:
            return []
        placeholders = ",".join("?" for _ in states)
        rows = self.db.execute(
            f"SELECT * FROM correlations WHERE state IN ({placeholders}) "
            "ORDER BY created_at", states
        ).fetchall()
        return [self._row_to_dict(r) for r in rows]  # type: ignore[misc]

    def list_for_recovery(self) -> list[dict[str, Any]]:
        """Rows that still need a driver after a proxy restart.

        Either the answer was never persisted (crash mid-flight), or an explicit
        ``in_doubt`` answer was given but background reconciliation is still
        pending/lost-unconfirmed.
        """
        rows = self.db.execute(
            """
            SELECT * FROM correlations
            WHERE answer_json IS NULL
               OR (state = ? AND reconcile_state IN (?, ?))
            ORDER BY created_at
            """,
            (ST_IN_DOUBT, RC_PENDING, RC_NONE),
        ).fetchall()
        return [self._row_to_dict(r) for r in rows]  # type: ignore[misc]

    def count_state(self, state: str) -> int:
        return self.db.execute(
            "SELECT COUNT(*) FROM correlations WHERE state=?", (state,)
        ).fetchone()[0]

    def counts_by_state(self) -> dict[str, int]:
        rows = self.db.execute(
            "SELECT state, COUNT(*) AS n FROM correlations GROUP BY state"
        ).fetchall()
        return {r["state"]: r["n"] for r in rows}

    # ------------------------------------------------------------ events

    def add_event(self, client_id: str, kind: str, detail: dict[str, Any] | None = None) -> int:
        cur = self.db.execute(
            "INSERT INTO events(client_id, ts, kind, detail_json) VALUES (?, ?, ?, ?)",
            (client_id, time.time(), kind,
             json.dumps(detail, ensure_ascii=False) if detail is not None else None),
        )
        self.db.commit()
        return int(cur.lastrowid)

    def events(self, client_id: str) -> list[dict[str, Any]]:
        rows = self.db.execute(
            "SELECT seq, client_id, ts, kind, detail_json FROM events "
            "WHERE client_id=? ORDER BY seq", (client_id,)
        ).fetchall()
        out = []
        for r in rows:
            d = dict(r)
            if d.get("detail_json"):
                d["detail"] = json.loads(d.pop("detail_json"))
            else:
                d.pop("detail_json", None)
                d["detail"] = None
            out.append(d)
        return out

    def all_events(self) -> list[dict[str, Any]]:
        rows = self.db.execute(
            "SELECT seq, client_id, ts, kind, detail_json FROM events ORDER BY seq"
        ).fetchall()
        out = []
        for r in rows:
            d = dict(r)
            if d.get("detail_json"):
                d["detail"] = json.loads(d.pop("detail_json"))
            else:
                d.pop("detail_json", None)
                d["detail"] = None
            out.append(d)
        return out
