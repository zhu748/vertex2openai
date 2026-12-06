"""The Console's history version tracks the newest physical row it actually read."""

import json
import sqlite3

import pytest

from metrics_store import MetricsStore
from routes import console_metrics


def insert(store, *payloads):
    with store._conn:
        store._conn.executemany("INSERT INTO call_records(created_at, payload_json) VALUES(0,?)",
                                [(payload,) for payload in payloads])


@pytest.mark.parametrize("head", ["{", "null", "[]", '"not an object"', b"\xff"])
def test_records_version_includes_skipped_head(tmp_path, monkeypatch, head):
    store = MetricsStore(str(tmp_path / "history.db"))
    monkeypatch.setattr(console_metrics.history, "store", store)
    try:
        insert(store, '{"group":"err","id":82}', '{"group":"ok","ttft":1}', head)
        assert store.recent_records_snapshot(1) == (3, [])
        assert store.load_recent_records(1) == []
        response = console_metrics.records()
        data = json.loads(response.body)
        assert response.headers["Cache-Control"] == "no-store"
        assert data == {"version": 3, "records": [{"id": 2, "group": "ok", "ttft": 1},
                                                 {"id": 1, "group": "err"}],
                        "total": 2, "ok_count": 1, "err_count": 1,
                        "avg_ttft": 1, "avg_tps": None, "avg_cache_pct": None}
        assert data["version"] == store.records_version()
        store.clear_call_records()
        assert store.recent_records_snapshot() == (0, [])
        insert(store, head)
        assert store.recent_records_snapshot() == (4, [])
    finally:
        store.close()


def test_records_version_not_a_later_max_during_decode(tmp_path, monkeypatch):
    path = str(tmp_path / "history.db")
    store = MetricsStore(path)
    other = sqlite3.connect(path, timeout=0)
    reads, checkpoints = [], []
    try:
        insert(store, '{"group":"ok"}', "null")
        store._conn.set_trace_callback(reads.append)
        loads = json.loads

        def replace_while_decoding(payload):
            if not checkpoints:
                with other:
                    other.execute("DELETE FROM call_records")
                    other.execute("""INSERT INTO call_records(created_at,payload_json) VALUES(0,'{"group":"err"}')""")
                checkpoints.append(other.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()[0])
            return loads(payload)

        monkeypatch.setattr(json, "loads", replace_while_decoding)
        assert store.recent_records_snapshot() == (2, [{"id": 1, "group": "ok"}])
        assert checkpoints == [0]
        assert len(reads) == 1 and reads[0].startswith("SELECT id, payload_json")
        assert store.recent_records_snapshot() == (3, [{"id": 3, "group": "err"}])
    finally:
        other.close()
        store.close()


def test_failure_reading_sqlite_rows_does_not_acknowledge_any_version(tmp_path):
    store = MetricsStore(str(tmp_path / "history.db"))
    try:
        with store._conn:
            store._conn.execute("INSERT INTO call_records(created_at,payload_json) VALUES(0,CAST(x'80' AS TEXT))")
        insert(store, '{"group":"ok"}')
        assert store.records_version() == 2
        assert store.recent_records_snapshot() == (0, [])
        assert store.recent_records_snapshot(1) == (2, [{"id": 2, "group": "ok"}])
    finally:
        store.close()
    assert store.recent_records_snapshot() == (0, [])
