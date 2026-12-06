"""Older persisted call records may omit the group field."""

import json

from metrics_store import MetricsStore
from routes import console_metrics


def test_missing_group_uses_writer_default_without_overwriting_stored_groups(tmp_path, monkeypatch):
    store = MetricsStore(str(tmp_path / "history.db"))
    monkeypatch.setattr(console_metrics.history, "store", store)
    try:
        entry = {"model": "fixture", "ttft": 2, "tps": 0}
        for group in (None, "ok", "err", "cancel", "", "unknown"):
            assert store.record_call({**entry, "group": group})
        assert store.record_call(entry)
        assert "group" not in entry
        response = console_metrics.records()
        data = json.loads(response.body)
        assert response.status_code == 200 and response.headers["Cache-Control"] == "no-store"
        assert [row["group"] for row in data["records"]] == ["ok", "unknown", "", "cancel", "err", "ok", None]
        assert [row["id"] for row in data["records"]] == list(range(7, 0, -1))
        assert (data["total"], data["ok_count"], data["err_count"], data["version"]) == (7, 2, 1, 7)
        assert (data["avg_ttft"], data["avg_tps"], data["avg_cache_pct"]) == (2, 0, None)
        assert "group" not in store.load_recent_records(1)[0]  # Read projection only; not a migration.
    finally:
        store.close()
