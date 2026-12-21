"""check_books(): rebuilt books compared with the recorder's checkpoints."""
import sys

import pytest

from crypto_lob_stream import check_books, cli, reconstruct
from crypto_lob_stream.check_books import summarize
from crypto_lob_stream.schemas import DEPTH_SCHEMA, SNAPSHOT_SCHEMA
from test_reconstruct_audit import T0, _diff, _snap, _write


def _book(rows, ask=101.0):
    """Snapshot-like rows: the given bids and one ask."""
    return rows + [dict(rows[0], side="ask", price=ask, quantity=1.0)]


def _binance(tmp_path):
    ex, a = "binance", "BTCUSDT"
    _write(tmp_path, "snapshots", ex, a, "2026-06-01-000000", _book(_snap(T0, 100, [(100.0, 1.0)], ex, a)),
           SNAPSHOT_SCHEMA)
    _write(tmp_path, "depth", ex, a, "2026-06-01-000500", [
        _diff(T0 + 1_000, 101, 99.0, 2.0, ex, a),
        _diff(T0 + 2_000, 102, 98.0, 3.0, ex, a),
        _diff(T0 + 3_000, 103, 99.0, 0.0, ex, a),
    ], DEPTH_SCHEMA)
    return ex, a


def test_a_rebuilt_book_that_agrees_with_its_checkpoint_matches(tmp_path):
    ex, a = _binance(tmp_path)
    # REST checkpoint with id 102, answered at T0+1500 (102 arrived later on the stream)
    _write(tmp_path, "checkpoints", ex, a, "2026-06-01-000002",
           _book(_snap(T0 + 1_500, 102, [(100.0, 1.0), (99.0, 2.0), (98.0, 3.0)], ex, a)), SNAPSHOT_SCHEMA)
    [row] = check_books(str(tmp_path), ex, a)
    assert row["status"] == "match" and row["share_matching"] == 1.0 and not row["crossed"]


def test_a_book_that_drifted_is_reported(tmp_path):
    ex, a = _binance(tmp_path)
    _write(tmp_path, "checkpoints", ex, a, "2026-06-01-000004",
           _book(_snap(T0 + 4_000, 103, [(100.0, 1.0), (97.0, 5.0)], ex, a)), SNAPSHOT_SCHEMA)
    [row] = check_books(str(tmp_path), ex, a)
    assert row["status"] == "differs"
    assert row["best_bid_match"] and row["levels_matching"] == 2      # 100 and the ask agree; 98 vs 97 don't


def test_a_checkpoint_before_any_snapshot_has_no_book(tmp_path):
    ex, a = _binance(tmp_path)
    _write(tmp_path, "checkpoints", ex, a, "2026-05-31-235800",
           _book(_snap(T0 - 120_000, 90, [(100.0, 1.0)], ex, a)), SNAPSHOT_SCHEMA)
    [row] = check_books(str(tmp_path), ex, a)
    assert row["status"] == "no book" and "snapshot" in row["detail"]


def test_chained_exchanges_are_rebuilt_to_the_checkpoints_time(tmp_path):
    ex, a = "bybit", "BTCUSDT"
    _write(tmp_path, "snapshots", ex, a, "2026-06-01-000000", _book(_snap(T0, 10, [(100.0, 1.0)], ex, a)),
           SNAPSHOT_SCHEMA)
    _write(tmp_path, "depth", ex, a, "2026-06-01-000500", [
        _diff(T0 + 1_000, 11, 99.0, 2.0, ex, a),
        _diff(T0 + 9_000, 12, 99.0, 0.0, ex, a),                 # after the checkpoint
    ], DEPTH_SCHEMA)
    _write(tmp_path, "checkpoints", ex, a, "2026-06-01-000005",
           _book(_snap(T0 + 5_000, 555, [(100.0, 1.0), (99.0, 2.0)], ex, a)), SNAPSHOT_SCHEMA)
    rows = check_books(str(tmp_path), ex, a)
    assert rows[0]["status"] == "match"
    assert summarize(rows)["match"] == 1


def test_reconstruct_can_stop_at_a_time(tmp_path):
    ex, a = _binance(tmp_path)
    _write(tmp_path, "snapshots", ex, a, "2026-06-01-010000",
           _book(_snap(T0 + 3_600_000, 900, [(50.0, 1.0)], ex, a)), SNAPSHOT_SCHEMA)
    book = reconstruct(str(tmp_path), ex, a, until_ms=T0 + 2_500)
    assert book.bids == {100.0: 1.0, 99.0: 2.0, 98.0: 3.0} and book.snapshot_ms == T0
    assert reconstruct(str(tmp_path), ex, a).bids == {50.0: 1.0}


def test_the_command_line_reports_and_writes_a_file(tmp_path, monkeypatch, capsys):
    ex, a = _binance(tmp_path)
    _write(tmp_path, "checkpoints", ex, a, "2026-06-01-000002",
           _book(_snap(T0 + 1_500, 102, [(100.0, 1.0), (99.0, 2.0), (98.0, 3.0)], ex, a)), SNAPSHOT_SCHEMA)
    monkeypatch.setattr(sys, "argv", ["crypto-lob-stream", "check-books", "--src", str(tmp_path), "--exchange", ex,
                                      "--asset", a, "--start", "2026-06-01", "--out", str(tmp_path / "r.csv")])
    cli.main()
    assert "1 checkpoints, 1 match" in capsys.readouterr().out
    assert (tmp_path / "r.csv").read_text().count("\n") == 2


def test_no_checkpoints_is_an_error(tmp_path):
    ex, a = _binance(tmp_path)
    with pytest.raises(FileNotFoundError, match="checkpoints"):
        check_books(str(tmp_path), ex, a)
