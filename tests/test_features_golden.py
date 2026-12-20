"""The package's features must equal MAIC's, column for column.

tests/data/features_golden was made by MAIC itself (tools/make_features_golden.py,
commit in SOURCE.json): a 6-hour crypto-lob-stream capture, and the features MAIC
builds from it. Here the same capture goes through this package's export and
features, and every column must match exactly (nulls and NaN in the same places)."""
import json
import shutil
from datetime import date
from pathlib import Path

import pytest

pl = pytest.importorskip("polars")
pytest.importorskip("numba")

from crypto_lob_stream.export import run_export  # noqa: E402
from crypto_lob_stream.features import PAPER_EVENTS, build_features, read_features, stress_events  # noqa: E402

GOLD = Path(__file__).parent / "data" / "features_golden"


def assert_same(got, want):
    """The same table. Floats may differ in the last digits: the order of a sum depends on the computer."""
    assert got.columns == want.columns and got.height == want.height
    for c in want.columns:
        a, b = got[c], want[c]
        assert a.dtype == b.dtype, c
        assert (a.is_null() == b.is_null()).all(), c          # null and NaN are different things
        a, b = a.drop_nulls(), b.drop_nulls()
        if a.dtype.is_float():
            assert (a.is_nan() == b.is_nan()).all(), c
            a, b = a.filter(~a.is_nan()), b.filter(~b.is_nan())
            inf = a.is_infinite() | b.is_infinite()
            assert (a.filter(inf) == b.filter(inf)).all(), c   # same infinities, with the same sign
            a, b = a.filter(~inf), b.filter(~inf)
            assert ((a - b).abs() <= 1e-12 * b.abs().clip(1.0)).all(), c
        else:
            assert a.equals(b), c


def test_features_equal_maic(tmp_path):
    src = json.loads((GOLD / "SOURCE.json").read_text())
    run_export(GOLD / "capture", tmp_path, [src["series"]], date(2025, 6, 30), date(2025, 7, 1))
    res = build_features(str(tmp_path), str(tmp_path), [src["series"]], date(2025, 7, 1), date(2025, 7, 1),
                         log=None, extra=False)
    assert [r["status"] for r in res] == ["ok"]
    got = read_features(str(tmp_path), src["series"])
    want = pl.read_parquet(GOLD / "expected_features.parquet")
    assert want.height == src["bars"]
    assert_same(got, want)


def test_rerun_skips_finished_months(tmp_path):
    src = json.loads((GOLD / "SOURCE.json").read_text())
    run_export(GOLD / "capture", tmp_path, [src["series"]], date(2025, 6, 30), date(2025, 7, 1))
    args = (str(tmp_path), str(tmp_path), [src["series"]], date(2025, 7, 1), date(2025, 7, 1))
    assert len(build_features(*args, log=None)) == 1
    assert build_features(*args, log=None) == []


def test_stress_events_on_a_synthetic_dip():
    import numpy as np
    from datetime import datetime, timedelta, timezone
    n = 5 * 1440
    t0 = datetime(2025, 7, 1, tzinfo=timezone.utc)
    depth = np.full(n, 100.0) + np.random.default_rng(0).normal(0, 1, n)
    depth[4 * 1440 + 600: 4 * 1440 + 610] = 1.0          # a 10-minute collapse on day 5
    feats = pl.DataFrame({"time": [t0 + timedelta(minutes=i + 1) for i in range(n)],
                          "book_depth_2bps_min": depth, "qc_book_valid_frac": np.ones(n)})
    labels, events = stress_events(feats, PAPER_EVENTS, asset="x")
    assert events.height >= 1
    hit = events.filter(pl.col("start") >= t0 + timedelta(minutes=4 * 1440 + 600))
    assert hit.height >= 1
