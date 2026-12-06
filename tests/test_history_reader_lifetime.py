"""The history reader releases encoded rows, without extending SQLite's read snapshot."""

import json
import sqlite3
import weakref

from metrics_store import MetricsStore


def test_consumed_encoded_summaries_are_released_in_newest_first_order(tmp_path, monkeypatch):
    store = MetricsStore(str(tmp_path / "metrics.db"))
    try:
        conn = store._conn
        with conn:
            conn.executemany("INSERT INTO call_records(created_at,payload_json) VALUES(0,?)",
                             [('{"n":1,"id":90}',), ("malformed",), ("null",), ('{"n":4,"id":20}',)])
        refs, counts = [], []

        class Source(str):
            pass

        def track(_cursor, raw):
            source = Source(raw[1])
            refs.append(weakref.ref(source))
            return {"id": raw[0], "payload_json": source}

        conn.row_factory = track
        original_loads = json.loads

        def observe(source):
            counts.append(sum(ref() is not None for ref in refs))
            return original_loads(source)

        monkeypatch.setattr(json, "loads", observe)
        assert store.load_recent_records() == [{"n": 4, "id": 4}, {"n": 1, "id": 1}]
        assert counts == [4, 3, 2, 1]
    finally:
        store.close()


def test_history_reads_the_whole_sqlite_snapshot_before_json_decode(tmp_path, monkeypatch):
    path = str(tmp_path / "metrics.db")
    store = MetricsStore(path)
    other = sqlite3.connect(path, timeout=0)
    try:
        with store._conn:
            store._conn.executemany("INSERT INTO call_records(created_at,payload_json) VALUES(0,?)",
                                    [('{"n":1}',), ('{"n":2}',), ('{"n":3}',)])
        busy = []
        original_loads = json.loads

        def replace(source):
            if not busy:
                with other:
                    other.execute("DELETE FROM call_records")
                    other.execute("""INSERT INTO call_records(created_at,payload_json) VALUES(0,'{"n":4}')""")
                busy.append(other.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()[0])
            return original_loads(source)

        monkeypatch.setattr(json, "loads", replace)
        assert store.load_recent_records() == [{"n": 3, "id": 3}, {"n": 2, "id": 2}, {"n": 1, "id": 1}]
        assert busy == [0]
        assert store.load_recent_records() == [{"n": 4, "id": 4}]
    finally:
        other.close()
        store.close()
