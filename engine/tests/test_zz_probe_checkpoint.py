"""Temporary probe: where does the exit checkpoint spend its time on this OS."""
from __future__ import annotations

import sqlite3
import sys
import time

from app.db.store import FlowStore
from tests.test_store import make_record


def _t(fn):
    started = time.monotonic()
    result = fn()
    return round((time.monotonic() - started) * 1000, 1), result


def _store_with_reader(path, timeout_ms, mode):
    store = FlowStore(path)
    store.upsert_many([make_record(f"held-{i}") for i in range(20)])
    reader = sqlite3.connect(path)
    reader.execute("BEGIN")
    reader.execute("SELECT count(*) FROM flows").fetchone()
    store.upsert(make_record("newer"))

    def run():
        store._conn.execute(f"PRAGMA busy_timeout = {timeout_ms}")
        return store._conn.execute(f"PRAGMA wal_checkpoint({mode})").fetchone()

    ms, result = _t(run)
    reader.close()
    store.close()
    return ms, tuple(result)


def test_probe(tmp_path) -> None:
    out = {"platform": sys.platform, "sqlite": sqlite3.sqlite_version}
    conn = sqlite3.connect(tmp_path / "info.sqlite")
    out["fullfsync"] = conn.execute("PRAGMA fullfsync").fetchone()[0]
    out["ckpt_fullfsync"] = conn.execute("PRAGMA checkpoint_fullfsync").fetchone()[0]
    out["opts"] = [r[0] for r in conn.execute("PRAGMA compile_options") if any(k in r[0] for k in ("USLEEP", "SETLK", "FSYNC", "SYNC", "THREAD"))]
    conn.close()

    # Busy handler granularity alone: wait for a held write lock with a 250 ms timeout.
    path = tmp_path / "busy.sqlite"
    a = sqlite3.connect(path, isolation_level=None)
    a.execute("PRAGMA journal_mode=WAL")
    a.execute("CREATE TABLE t(x)")
    a.execute("BEGIN IMMEDIATE")
    b = sqlite3.connect(path, isolation_level=None, timeout=0.25)
    def contend():
        try:
            b.execute("BEGIN IMMEDIATE")
        except sqlite3.OperationalError as exc:
            return str(exc)
    out["busy_wait_250"] = _t(contend)
    a.rollback() if a.in_transaction else None
    a.close(); b.close()

    # Full checkpoint, no reader.
    for n in range(2):
        store = FlowStore(tmp_path / f"full{n}.sqlite")
        store.upsert_many([make_record(f"r-{i}") for i in range(200)])
        out[f"exit_ckpt_no_reader_{n}"] = _t(store.checkpoint_for_exit)
        store.close()

    for n in range(3):
        out[f"truncate_reader_250_{n}"] = _store_with_reader(tmp_path / f"r250_{n}.sqlite", 250, "TRUNCATE")
    out["truncate_reader_0"] = _store_with_reader(tmp_path / "r0.sqlite", 0, "TRUNCATE")
    out["passive_reader_0"] = _store_with_reader(tmp_path / "p0.sqlite", 0, "PASSIVE")

    # A plain commit (one WAL sync at synchronous=NORMAL is skipped; FULL syncs).
    store = FlowStore(tmp_path / "commit.sqlite")
    store._conn.execute("PRAGMA synchronous=FULL")
    out["commit_full_sync"] = _t(lambda: store.upsert(make_record("x")))
    store.close()

    raise AssertionError("PROBE " + repr(out))
