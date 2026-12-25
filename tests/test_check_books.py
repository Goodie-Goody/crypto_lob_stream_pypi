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


# ── CodeRabbit on #64 ───────────────────────────────────────────────────────

def test_a_locked_book_is_not_called_crossed(tmp_path):
    ex, a = "bybit", "BTCUSDT"
    _write(tmp_path, "snapshots", ex, a, "2026-06-01-000000", _book(_snap(T0, 10, [(100.0, 1.0)], ex, a), ask=100.0),
           SNAPSHOT_SCHEMA)
    _write(tmp_path, "checkpoints", ex, a, "2026-06-01-000005",
           _book(_snap(T0 + 5_000, 555, [(100.0, 1.0)], ex, a), ask=100.0), SNAPSHOT_SCHEMA)
    [row] = check_books(str(tmp_path), ex, a)
    assert row["crossed"] is False


def test_the_command_line_counts_the_levels_really_compared(tmp_path, monkeypatch, capsys):
    ex, a = _binance(tmp_path)
    _write(tmp_path, "checkpoints", ex, a, "2026-06-01-000004",
           _book(_snap(T0 + 4_000, 103, [(100.0, 1.0), (97.0, 5.0)], ex, a)), SNAPSHOT_SCHEMA)
    monkeypatch.setattr(sys, "argv", ["crypto-lob-stream", "check-books", "--src", str(tmp_path), "--exchange", ex,
                                      "--asset", a])
    cli.main()
    assert "differs, 2/3 levels" in capsys.readouterr().out


def test_a_binance_snapshot_newer_than_the_checkpoints_id_is_not_used(tmp_path):
    ex, a = _binance(tmp_path)
    _write(tmp_path, "snapshots", ex, a, "2026-06-01-000020",            # a reconnect 20 s after the checkpoint
           _book(_snap(T0 + 21_500, 200, [(50.0, 1.0)], ex, a)), SNAPSHOT_SCHEMA)
    _write(tmp_path, "checkpoints", ex, a, "2026-06-01-000002",
           _book(_snap(T0 + 1_500, 102, [(100.0, 1.0), (99.0, 2.0), (98.0, 3.0)], ex, a)), SNAPSHOT_SCHEMA)
    [row] = check_books(str(tmp_path), ex, a)
    assert row["status"] == "match" and row["snapshot_ms"] == T0


def test_the_latest_snapshot_before_the_time_is_found_in_any_file(tmp_path):
    ex, a = "bybit", "BTCUSDT"
    _write(tmp_path, "snapshots", ex, a, "2026-06-01",                  # compacted: 00:00 and 02:00
           _book(_snap(T0, 10, [(100.0, 1.0)], ex, a)) + _book(_snap(T0 + 7_200_000, 900, [(300.0, 1.0)], ex, a)),
           SNAPSHOT_SCHEMA)
    _write(tmp_path, "snapshots", ex, a, "2026-06-01-010000",
           _book(_snap(T0 + 3_600_000, 1, [(200.0, 1.0)], ex, a), ask=201.0), SNAPSHOT_SCHEMA)
    book = reconstruct(str(tmp_path), ex, a, until_ms=T0 + 5_400_000)
    assert book.snapshot_ms == T0 + 3_600_000 and book.bids == {200.0: 1.0}


def test_rows_in_a_later_named_file_are_still_read_after_a_clock_step(tmp_path):
    ex, a = "bybit", "BTCUSDT"
    _write(tmp_path, "snapshots", ex, a, "2026-06-01-000000", _book(_snap(T0, 10, [(100.0, 1.0)], ex, a)),
           SNAPSHOT_SCHEMA)
    _write(tmp_path, "depth", ex, a, "2026-06-01-000500", [_diff(T0 + 1_000, 11, 99.0, 2.0, ex, a)], DEPTH_SCHEMA)
    _write(tmp_path, "depth", ex, a, "2026-06-01-003000", [_diff(T0 + 2_000, 12, 98.0, 3.0, ex, a)], DEPTH_SCHEMA)
    book = reconstruct(str(tmp_path), ex, a, until_ms=T0 + 3_000)
    assert book.bids == {100.0: 1.0, 99.0: 2.0, 98.0: 3.0}


@pytest.mark.parametrize("ex", ["binance", "binance_futures"])
def test_an_id_limit_alone_also_picks_an_older_snapshot(tmp_path, ex):
    a = "BTCUSDT"
    _write(tmp_path, "snapshots", ex, a, "2026-06-01-000000", _book(_snap(T0, 100, [(100.0, 1.0)], ex, a)),
           SNAPSHOT_SCHEMA)
    _write(tmp_path, "snapshots", ex, a, "2026-06-01-000100", _book(_snap(T0 + 60_000, 200, [(50.0, 1.0)], ex, a)),
           SNAPSHOT_SCHEMA)
    _write(tmp_path, "depth", ex, a, "2026-06-01-000500", [_diff(T0 + 1_000, 101, 99.0, 2.0, ex, a)], DEPTH_SCHEMA)
    book = reconstruct(str(tmp_path), ex, a, until_id=150)
    assert book.snapshot_ms == T0 and book.bids == {100.0: 1.0, 99.0: 2.0}
    with pytest.raises(FileNotFoundError, match="id 50"):
        reconstruct(str(tmp_path), ex, a, until_id=50)


# ── Gemini on #64 ───────────────────────────────────────────────────────────

def test_updates_from_before_a_reset_do_not_leak_in_when_the_time_falls_before_the_link(tmp_path):
    ex, a = "bybit", "BTCUSDT"
    snap_ts = T0 + 35_000
    _write(tmp_path, "snapshots", ex, a, "2026-06-01-000035",
           _book(_snap(snap_ts, 1, [(60000.0, 1.0)], ex, a), ask=60001.0), SNAPSHOT_SCHEMA)
    _write(tmp_path, "depth", ex, a, "2026-06-01-000500", [
        _diff(T0 + 10_100, 2, 70000.0, 7.0, ex, a),              # after an earlier reset
        _diff(T0 + 10_200, 3, 50000.0, 9.0, ex, a),
        _diff(snap_ts + 2_000, 2, 60000.0, 3.0, ex, a),          # the real link, after the checkpoint
    ], DEPTH_SCHEMA)
    _write(tmp_path, "checkpoints", ex, a, "2026-06-01-000036",
           _book(_snap(snap_ts + 1_000, 99, [(60000.0, 1.0)], ex, a), ask=60001.0), SNAPSHOT_SCHEMA)
    assert reconstruct(str(tmp_path), ex, a, until_ms=snap_ts + 1_000).bids == {60000.0: 1.0}
    [row] = check_books(str(tmp_path), ex, a)
    assert row["status"] == "match" and not row["crossed"]


def test_binance_snapshots_are_ordered_by_id_when_the_clock_went_back(tmp_path):
    ex, a = "binance", "BTCUSDT"
    _write(tmp_path, "snapshots", ex, a, "2026-06", _book(_snap(T0 + 10_000, 100, [(100.0, 1.0)], ex, a))
           + _book(_snap(T0 - 10_000, 200, [(200.0, 1.0)], ex, a), ask=201.0), SNAPSHOT_SCHEMA)
    assert reconstruct(str(tmp_path), ex, a).bids == {200.0: 1.0}
    assert reconstruct(str(tmp_path), ex, a, until_id=250).bids == {200.0: 1.0}


def test_a_binance_checkpoint_is_rebuilt_by_id_whatever_the_clock_did(tmp_path):
    ex, a = "binance", "BTCUSDT"
    snap_ts = T0 + 600_000
    _write(tmp_path, "snapshots", ex, a, "2026-06-01-001000", _book(_snap(snap_ts, 100, [(100.0, 1.0)], ex, a)),
           SNAPSHOT_SCHEMA)
    _write(tmp_path, "depth", ex, a, "2026-06-01-001500", [_diff(snap_ts - 120_000, 101, 100.0, 7.0, ex, a)],
           DEPTH_SCHEMA)                                          # the clock went back two minutes
    _write(tmp_path, "checkpoints", ex, a, "2026-06-01-000820",
           _book(_snap(snap_ts - 110_000, 101, [(100.0, 7.0)], ex, a)), SNAPSHOT_SCHEMA)
    [row] = check_books(str(tmp_path), ex, a)
    assert row["status"] == "match"


def test_an_update_after_the_time_stays_out_even_if_the_clock_went_back(tmp_path):
    ex, a = "kraken", "BTC/USD"
    _write(tmp_path, "snapshots", ex, a, "2026-06-01-000000", _book(_snap(T0, T0, [(100.0, 1.0)], ex, a)),
           SNAPSHOT_SCHEMA)
    _write(tmp_path, "depth", ex, a, "2026-06-01-000500", [
        _diff(T0 + 1_000, T0 + 1_000, 99.0, 2.0, ex, a),
        _diff(T0 + 6_000, T0 + 6_000, 98.0, 3.0, ex, a),           # after the time asked for
        _diff(T0 + 3_000, T0 + 7_000, 100.0, 0.0, ex, a),          # later still, stamped earlier by our clock
    ], DEPTH_SCHEMA)
    for r in pq_rows(tmp_path, "depth", ex, a):
        assert "exchange_ts" in r
    assert reconstruct(str(tmp_path), ex, a, until_ms=T0 + 5_000).bids == {100.0: 1.0, 99.0: 2.0}


def pq_rows(root, table, ex, a):
    import pyarrow.parquet as pq
    return [r for f in (root / table / ex / a).glob("*.parquet") for r in pq.read_table(f).to_pylist()]


def test_a_side_empty_in_both_books_agrees(tmp_path):
    ex, a = "bybit", "BTCUSDT"
    _write(tmp_path, "snapshots", ex, a, "2026-06-01-000000", _snap(T0, 10, [(100.0, 1.0)], ex, a), SNAPSHOT_SCHEMA)
    _write(tmp_path, "checkpoints", ex, a, "2026-06-01-000005", _snap(T0 + 5_000, 555, [(100.0, 1.0)], ex, a),
           SNAPSHOT_SCHEMA)
    [row] = check_books(str(tmp_path), ex, a)
    assert row["status"] == "match" and row["best_ask_match"]


@pytest.mark.parametrize("levels", [0, -1, 1.5])
def test_levels_must_be_at_least_one(tmp_path, levels):
    ex, a = _binance(tmp_path)
    with pytest.raises(ValueError, match="levels"):
        check_books(str(tmp_path), ex, a, levels=levels)


def _deep(tmp_path, ck_bids, ck_asks, snap_bids=None, snap_asks=None):
    ex, a = "bybit", "BTCUSDT"
    snap = _snap(T0, 10, snap_bids or ck_bids, ex, a)
    snap += [dict(snap[0], side="ask", price=p, quantity=q) for p, q in (snap_asks or ck_asks)]
    ck = _snap(T0 + 5_000, 555, ck_bids, ex, a)
    ck += [dict(ck[0], side="ask", price=p, quantity=q) for p, q in ck_asks]
    _write(tmp_path, "snapshots", ex, a, "2026-06-01-000000", snap, SNAPSHOT_SCHEMA)
    _write(tmp_path, "checkpoints", ex, a, "2026-06-01-000005", ck, SNAPSHOT_SCHEMA)
    return ex, a


def test_only_the_best_levels_are_compared_from_the_right_end(tmp_path):
    bids = [(100.0, 1.0), (99.0, 1.0), (98.0, 1.0)]
    asks = [(101.0, 1.0), (102.0, 1.0), (103.0, 1.0)]
    ex, a = _deep(tmp_path, bids, asks, snap_bids=bids[:2] + [(98.0, 5.0)], snap_asks=asks[:2] + [(103.0, 5.0)])
    [row] = check_books(str(tmp_path), ex, a, levels=2)              # the deepest level differs: not compared
    assert row["status"] == "match" and row["levels_compared"] == 4
    [row] = check_books(str(tmp_path), ex, a, levels=3)
    assert row["status"] == "differs" and row["levels_matching"] == 4


def test_a_crossed_rebuilt_book_and_different_best_prices_are_reported(tmp_path):
    ex, a = _deep(tmp_path, [(100.0, 1.0)], [(101.0, 1.0)], snap_bids=[(102.0, 1.0)], snap_asks=[(101.0, 1.0)])
    [row] = check_books(str(tmp_path), ex, a)
    assert row["crossed"] and not row["best_bid_match"] and row["best_ask_match"] and row["status"] == "differs"
    s = summarize([row])
    assert s["crossed"] == 1 and s["best_prices_agree"] == 0


def test_warnings_from_the_rebuild_are_kept_in_the_detail(tmp_path):
    ex, a = "bybit", "BTCUSDT"
    _write(tmp_path, "snapshots", ex, a, "2026-06-01-000000", _book(_snap(T0, 1, [(100.0, 1.0)], ex, a)),
           SNAPSHOT_SCHEMA)
    _write(tmp_path, "depth", ex, a, "2026-06-01-000500", [_diff(T0 + 1_000, 5, 99.0, 1.0, ex, a)], DEPTH_SCHEMA)
    _write(tmp_path, "checkpoints", ex, a, "2026-06-01-000005",
           _book(_snap(T0 + 5_000, 555, [(100.0, 1.0)], ex, a)), SNAPSHOT_SCHEMA)
    [row] = check_books(str(tmp_path), ex, a)
    assert row["detail"] and "snapshot alone" in row["detail"]


def test_the_command_line_keeps_to_its_days(tmp_path, monkeypatch, capsys):
    ex, a = _binance(tmp_path)
    for name, t in (("2026-06-01-000002", T0 + 1_500), ("2026-06-02-000002", T0 + 86_400_000 + 1_500)):
        _write(tmp_path, "checkpoints", ex, a, name,
               _book(_snap(t, 102, [(100.0, 1.0), (99.0, 2.0), (98.0, 3.0)], ex, a)), SNAPSHOT_SCHEMA)
    monkeypatch.setattr(sys, "argv", ["crypto-lob-stream", "check-books", "--src", str(tmp_path), "--exchange", ex,
                                      "--asset", a, "--start", "2026-06-01", "--end", "2026-06-01"])
    cli.main()
    assert "1 checkpoints" in capsys.readouterr().out
    monkeypatch.setattr(sys, "argv", ["crypto-lob-stream", "check-books", "--src", str(tmp_path), "--exchange", ex,
                                      "--asset", a, "--levels", "0"])
    with pytest.raises(SystemExit):
        cli.main()


def test_files_entirely_after_the_time_are_not_read(tmp_path, monkeypatch):
    import pyarrow.parquet as pq
    ex, a = _binance(tmp_path)
    for d in range(2, 6):
        t = T0 + (d - 1) * 86_400_000
        _write(tmp_path, "snapshots", ex, a, f"2026-06-0{d}-000000", _book(_snap(t, 1000 * d, [(100.0, 1.0)], ex, a)),
               SNAPSHOT_SCHEMA)
        _write(tmp_path, "depth", ex, a, f"2026-06-0{d}-000500", [_diff(t + 1_000, 1000 * d + 1, 99.0, 2.0, ex, a)],
               DEPTH_SCHEMA)
    read, real = [], pq.read_table
    monkeypatch.setattr(pq, "read_table", lambda p, *k, **kw: (read.append(str(p)), real(p, *k, **kw))[1])
    reconstruct(str(tmp_path), ex, a, until_ms=T0 + 5_000)
    assert not [p for p in read if "2026-06-0" in p and "2026-06-01" not in p]
    read.clear()
    reconstruct(str(tmp_path), ex, a, until_id=150)
    assert not [p for p in read if "2026-06-0" in p and "2026-06-01" not in p]


# A downloaded day can have no snapshot before its checkpoints: the recorder takes one only
# when it connects. Each checkpoint after the day's first then starts from the one before (#79).

def test_without_a_snapshot_a_binance_checkpoint_starts_from_the_one_before(tmp_path):
    ex, a = "binance", "BTCUSDT"
    _write(tmp_path, "checkpoints", ex, a, "2026-06-01", [
        *_book(_snap(T0 + 1_000, 100, [(100.0, 1.0)], ex, a)),
        *_book(_snap(T0 + 9_000, 102, [(100.0, 1.0), (99.0, 2.0), (98.0, 3.0)], ex, a))], SNAPSHOT_SCHEMA)
    _write(tmp_path, "depth", ex, a, "2026-06-01", [
        _diff(T0 + 2_000, 101, 99.0, 2.0, ex, a), _diff(T0 + 3_000, 102, 98.0, 3.0, ex, a)], DEPTH_SCHEMA)
    first, second = check_books(str(tmp_path), ex, a)
    assert first["status"] == "no book" and "day before" in first["detail"]
    assert second["status"] == "match" and second["started_from"] == "checkpoint"
    assert second["snapshot_ms"] == T0 + 1_000


@pytest.mark.parametrize("ex,a", [("kraken", "BTC/USD"), ("bybit", "BTCUSDT"), ("okx", "BTC-USDT"),
                                   ("coinbase", "BTC-USD")])
def test_without_a_snapshot_other_exchanges_are_not_started_from_a_checkpoint(tmp_path, ex, a):
    # docs/ORDER_BOOKS.md: their checkpoints check a book, a snapshot starts it (Kraken, Bybit and
    # OKX can keep a level that has gone; Coinbase's comes over a second connection)
    _write(tmp_path, "checkpoints", ex, a, "2026-06-01", [
        *_book(_snap(T0 + 1_000, T0 + 1_000, [(100.0, 1.0)], ex, a)),
        *_book(_snap(T0 + 9_000, T0 + 9_000, [(100.0, 1.0)], ex, a))], SNAPSHOT_SCHEMA)
    _write(tmp_path, "depth", ex, a, "2026-06-01", [_diff(T0 + 2_000, T0 + 2_000, 99.0, 2.0, ex, a)], DEPTH_SCHEMA)
    rows = check_books(str(tmp_path), ex, a)
    assert [r["status"] for r in rows] == ["no book", "no book"]
    assert "from a snapshot" in rows[1]["detail"] and "day before" in rows[1]["detail"]


def test_a_snapshot_before_it_is_still_where_a_checkpoint_starts(tmp_path):
    ex, a = _binance(tmp_path)
    _write(tmp_path, "checkpoints", ex, a, "2026-06-01-000002", [
        *_book(_snap(T0 + 1_000, 101, [(100.0, 1.0)], ex, a)),
        *_book(_snap(T0 + 1_500, 102, [(100.0, 1.0), (99.0, 2.0), (98.0, 3.0)], ex, a))], SNAPSHOT_SCHEMA)
    _, row = check_books(str(tmp_path), ex, a)                 # a checkpoint before it, and the snapshot wins
    assert row["started_from"] == "snapshot" and row["snapshot_ms"] == T0


def test_no_checkpoints_says_how_to_download_them(tmp_path):
    ex, a = _binance(tmp_path)
    with pytest.raises(FileNotFoundError, match="checkpoints"):
        check_books(str(tmp_path), ex, a)
    with pytest.raises(FileNotFoundError, match="--tables"):
        check_books(str(tmp_path), ex, a)


def test_a_binance_checkpoint_starts_from_the_one_before_it_by_id_when_the_clock_went_back(tmp_path):
    ex, a = "binance", "BTCUSDT"
    # id 100 received at T0+2000, then the clock stepped back: id 200 received at T0+1000
    _write(tmp_path, "checkpoints", ex, a, "2026-06-01", [
        *_book(_snap(T0 + 2_000, 100, [(100.0, 1.0)], ex, a)),
        *_book(_snap(T0 + 1_000, 200, [(100.0, 1.0), (99.0, 2.0)], ex, a))], SNAPSHOT_SCHEMA)
    _write(tmp_path, "depth", ex, a, "2026-06-01", [_diff(T0 + 900, 150, 99.0, 2.0, ex, a)], DEPTH_SCHEMA)
    rows = {r["checkpoint_id"]: r for r in check_books(str(tmp_path), ex, a)}
    assert rows[100]["status"] == "no book"                    # the lowest id: nothing before it
    assert rows[200]["status"] == "match" and rows[200]["started_from"] == "checkpoint"


def test_the_checkpoint_before_a_window_still_starts_its_first(tmp_path):
    ex, a = "binance", "BTCUSDT"
    _write(tmp_path, "checkpoints", ex, a, "2026-06-01", [
        *_book(_snap(T0 + 1_000, 100, [(100.0, 1.0)], ex, a)),
        *_book(_snap(T0 + 9_000, 102, [(100.0, 1.0), (99.0, 2.0), (98.0, 3.0)], ex, a))], SNAPSHOT_SCHEMA)
    _write(tmp_path, "depth", ex, a, "2026-06-01", [
        _diff(T0 + 2_000, 101, 99.0, 2.0, ex, a), _diff(T0 + 3_000, 102, 98.0, 3.0, ex, a)], DEPTH_SCHEMA)
    [row] = check_books(str(tmp_path), ex, a, start_ms=T0 + 5_000)          # only the second is asked for
    assert row["status"] == "match" and row["started_from"] == "checkpoint"


def test_the_command_line_says_how_many_started_from_a_checkpoint(tmp_path, monkeypatch, capsys):
    ex, a = "binance", "BTCUSDT"
    _write(tmp_path, "checkpoints", ex, a, "2026-06-01", [
        *_book(_snap(T0 + 1_000, 100, [(100.0, 1.0)], ex, a)),
        *_book(_snap(T0 + 9_000, 102, [(100.0, 1.0), (99.0, 2.0), (98.0, 3.0)], ex, a))], SNAPSHOT_SCHEMA)
    _write(tmp_path, "depth", ex, a, "2026-06-01", [
        _diff(T0 + 2_000, 101, 99.0, 2.0, ex, a), _diff(T0 + 3_000, 102, 98.0, 3.0, ex, a)], DEPTH_SCHEMA)
    monkeypatch.setattr(sys, "argv", ["crypto-lob-stream", "check-books", "--src", str(tmp_path),
                                      "--exchange", ex, "--asset", a])
    cli.main()
    assert "1 started from the checkpoint before" in capsys.readouterr().out
