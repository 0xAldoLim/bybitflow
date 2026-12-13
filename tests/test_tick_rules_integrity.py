"""The tick rule analysis refuses a dataset part whose bytes differ from its recorded hash."""

import hashlib
import importlib.util
import json
from pathlib import Path

import numpy as np
import pytest

from bybit_flow.tick_features import PartChecksumMismatch

REPO = Path(__file__).resolve().parents[1]


def rules():
    spec = importlib.util.spec_from_file_location(
        "tick_rules", REPO / "analysis" / "insilico" / "tick_rules.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def part(directory, name):
    path = directory / name
    np.savez_compressed(
        path,
        **{"tr|binance|BTCUSDT|t": np.array([5], dtype=np.int64), "tr|binance|BTCUSDT|p": np.array([1.0])},
    )
    return path


def record(directory, path, sha=None):
    data = path.read_bytes()
    entry = dict(sha256=sha or hashlib.sha256(data).hexdigest(), bytes=len(data))
    (directory / "state.json").write_text(json.dumps(dict(part_sha256={path.name: entry})))


def test_matching_and_unrecorded_parts_are_read(tmp_path):
    verified = part(tmp_path, "part-0000001-0000002.npz")
    part(tmp_path, "part-0000003-0000004.npz")
    record(tmp_path, verified)
    store = rules().Store(str(tmp_path))
    assert len(store.parts) == 2 and store.symbols() == ["BTCUSDT"]
    assert store.unverified == ["part-0000003-0000004.npz"]


def test_a_part_that_fails_its_recorded_hash_stops_the_run(tmp_path):
    path = part(tmp_path, "part-0000001-0000002.npz")
    record(tmp_path, path, sha="0" * 64)
    with pytest.raises(PartChecksumMismatch):
        rules().Store(str(tmp_path))
