"""The recorded-label ingestion must not scan every snapshot for every opportunity."""

from bybit_flow.forward_evidence import RECORDED_LABELS, ingest_recorded_labels
from bybit_flow.ml.store import migrate
from bybit_flow.storage import Store


def test_recorded_label_query_starts_from_opportunities_and_looks_snapshots_up_by_signal(tmp_path):
    store = Store(tmp_path)
    migrate(store.db)
    plan = [row[3] for row in store.db.execute("EXPLAIN QUERY PLAN " + RECORDED_LABELS, (0, 200)).fetchall()]
    tables = [step for step in plan if step.startswith(("SCAN", "SEARCH")) and " r " not in step + " "]
    assert tables[0].startswith("SCAN o")
    assert tables[1].startswith("SEARCH s USING") and "signal_id=?" in tables[1]
    assert tables[2].startswith("SEARCH l USING") and "snapshot_id=?" in tables[2]
    assert ingest_recorded_labels(store, 1) == 0  # Runs on an empty store.
