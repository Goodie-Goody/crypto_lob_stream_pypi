"""Downloader for CryptoHFTData (https://www.cryptohftdata.com).

Files are one symbol, one UTC hour each:

    https://api.cryptohftdata.com/download?file={exchange_id}/{YYYY-MM-DD}/{HH}/{SYMBOL}_{kind}.parquet

kind = "trades" or "orderbook". Without an API key the service allows about
60 files a minute, so we pause ~1 s between requests. With a free key
(read from the environment variable CRYPTOHFTDATA_API_KEY, never from code)
there is no rate limit and downloads can run in parallel.

Downloaded hours are written unchanged (re-encoded as parquet) to

    {root}/raw/{exchange_id}/{kind}/{SYMBOL}/{YYYY-MM-DD}/{HH}.parquet

Re-running skips hours already on disk, so a crashed download can just be
restarted. Hours the server does not have are recorded in a manifest so the
quality report can list them.
"""

from __future__ import annotations

import io as _io
import logging
import os
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone

import polars as pl

from crypto_lob_stream.features._maic import io

log = logging.getLogger(__name__)

BASE_URL = "https://api.cryptohftdata.com/download"
KINDS = ("trades", "orderbook")
ENV_KEY = "CRYPTOHFTDATA_API_KEY"

# Our short venue names -> CryptoHFTData spot exchange IDs.
VENUES = {"binance": "binance_spot", "bybit": "bybit_spot", "okx": "okx_spot"}

PARQUET_MAGIC = b"PAR1"
ZSTD_MAGIC = b"\x28\xb5\x2f\xfd"


def venue_symbol(exchange_id: str, symbol: str) -> str:
    """Canonical 'BTCUSDT' -> the venue's own symbol.

    OKX writes spot pairs as 'BTC-USDT'. This is an ASSUMPTION based on OKX's
    API naming; check it against the first downloaded file and override with
    --symbol-override if it differs.
    """
    if exchange_id.startswith("okx"):
        for quote in ("USDT", "USDC", "USD"):
            if symbol.endswith(quote) and "-" not in symbol:
                return f"{symbol[:-len(quote)]}-{quote}"
    return symbol


def remote_path(exchange_id: str, kind: str, symbol: str, day: date, hour: int) -> str:
    if kind not in KINDS:
        raise ValueError(f"kind must be one of {KINDS}")
    return f"{exchange_id}/{day.isoformat()}/{hour:02d}/{symbol}_{kind}.parquet"


def local_path(root: str, exchange_id: str, kind: str, symbol: str, day: date, hour: int) -> str:
    return io.join(root, "raw", exchange_id, kind, symbol, day.isoformat(), f"{hour:02d}.parquet")


def decode(payload: bytes) -> pl.DataFrame:
    """Parquet bytes, or a zstd-wrapped parquet file, -> DataFrame."""
    if payload[:4] == ZSTD_MAGIC:
        import zstandard  # optional dependency
        payload = zstandard.ZstdDecompressor().stream_reader(_io.BytesIO(payload)).read()
    if payload[:4] != PARQUET_MAGIC:
        raise ValueError(f"not a parquet file (starts with {payload[:8]!r})")
    return pl.read_parquet(_io.BytesIO(payload))


def unwrap(payload: bytes) -> tuple[bytes, int]:
    """Parquet bytes ready to store as-is, plus the row count.

    Only the file footer is read (schema + row count), never the whole table,
    so memory stays small even for 4-million-row order-book hours.
    """
    if payload[:4] == ZSTD_MAGIC:
        import zstandard
        payload = zstandard.ZstdDecompressor().stream_reader(_io.BytesIO(payload)).read()
    if payload[:4] != PARQUET_MAGIC or payload[-4:] != PARQUET_MAGIC:
        raise ValueError(f"not a complete parquet file (starts with {payload[:8]!r})")
    pl.read_parquet_schema(_io.BytesIO(payload))  # footer must parse
    try:
        rows = pl.scan_parquet(_io.BytesIO(payload)).select(pl.len()).collect().item()
    except Exception:  # very old polars: fall back to a full read
        rows = pl.read_parquet(_io.BytesIO(payload)).height
    return payload, int(rows)


def hours_between(start: date, end: date):
    """Every (day, hour) from start 00:00 to end 23:00 inclusive (UTC)."""
    d = start
    while d <= end:
        for h in range(24):
            yield d, h
        d += timedelta(days=1)


@dataclass
class DownloadResult:
    path: str
    status: str          # "ok" | "exists" | "missing" | "error"
    rows: int = 0
    detail: str = ""
    mb: float = 0.0
    seconds: float = 0.0


class Client:
    def __init__(self, api_key: str | None = None, session=None, min_interval_s: float | None = None,
                 max_retries: int = 5, timeout_s: float = 120):
        import requests
        self.api_key = api_key if api_key is not None else os.environ.get(ENV_KEY)
        self.session = session or requests.Session()
        self.min_interval_s = (0.0 if self.api_key else 1.05) if min_interval_s is None else min_interval_s
        self.max_retries = max_retries
        self.timeout_s = timeout_s
        self._last = 0.0

    def _wait(self):
        gap = time.monotonic() - self._last
        if gap < self.min_interval_s:
            time.sleep(self.min_interval_s - gap)
        self._last = time.monotonic()

    def fetch(self, path: str) -> bytes | None:
        """Bytes of one file, or None if the server has no such file (404)."""
        params = {"file": path}
        if self.api_key:
            params["api_key"] = self.api_key
        delay = 2.0
        for attempt in range(self.max_retries):
            self._wait()
            try:
                r = self.session.get(BASE_URL, params=params, timeout=self.timeout_s)
            except Exception as e:  # network error: retry
                log.warning("network error on %s (%s), retry %d", path, e, attempt + 1)
                time.sleep(delay); delay *= 2
                continue
            if r.status_code == 200:
                return r.content
            if r.status_code == 404:
                return None
            if r.status_code in (429, 500, 502, 503, 504):
                time.sleep(delay); delay *= 2
                continue
            raise RuntimeError(f"HTTP {r.status_code} for {path}")
        raise RuntimeError(f"gave up on {path} after {self.max_retries} attempts")

    def download_hour(self, root: str, exchange_id: str, kind: str, symbol: str,
                      day: date, hour: int, known: set | None = None) -> DownloadResult:
        dest = local_path(root, exchange_id, kind, symbol, day, hour)
        if (dest in known) if known is not None else io.exists(dest):
            return DownloadResult(dest, "exists")
        remote = remote_path(exchange_id, kind, symbol, day, hour)
        t0 = time.monotonic()
        try:
            payload = self.fetch(remote)
            if payload is None:
                return DownloadResult(dest, "missing", detail=remote, seconds=time.monotonic() - t0)
            data, rows = unwrap(payload)
            io.write_bytes(data, dest)
            return DownloadResult(dest, "ok", rows=rows, mb=len(payload) / 1e6,
                                  seconds=time.monotonic() - t0)
        except Exception as e:  # keep going; record the failure
            return DownloadResult(dest, "error", detail=f"{remote}: {e}", seconds=time.monotonic() - t0)


def download_range(root: str, venues, symbols, kinds, start: date, end: date,
                   workers: int = 1, client: Client | None = None,
                   symbol_override: dict | None = None, hours=None, on_progress=None) -> pl.DataFrame:
    """Download every hour in [start, end] for each venue x symbol x kind.

    Returns a manifest table (one row per file) and writes it to
    {root}/raw/_manifests/{timestamp}.parquet.
    on_progress(dict) is called every 100 files and at the end (for the
    status file the watchdog reads).
    """
    client = client or Client()
    if workers > 1 and not client.api_key:
        log.warning("no API key: forcing workers=1 to respect the rate limit")
        workers = 1
    jobs = []
    for v in venues:
        ex = VENUES.get(v, v)
        for s in symbols:
            sym = (symbol_override or {}).get((v, s)) or venue_symbol(ex, s)
            for k in kinds:
                for d, h in hours_between(start, end):
                    if hours is None or h in hours:
                        jobs.append((v, ex, s, sym, k, d, h))

    log.info("%d files to check (%s x %s x %s, %s to %s)", len(jobs), venues, symbols, kinds, start, end)
    # One listing of what is already stored, instead of one lookup per file.
    log.info("connecting to storage and listing files already stored ...")
    t_list = time.monotonic()
    known = io.list_all(io.join(root, "raw"))
    log.info("listing took %.1fs", time.monotonic() - t_list)
    done_before = sum(local_path(root, ex, k, sym, d, h) in known for _, ex, _, sym, k, d, h in jobs)
    log.info("%d already stored, %d to download", done_before, len(jobs) - done_before)
    # Let every worker keep its own connection open (default pool is 10).
    if workers > 1 and hasattr(client.session, "mount"):
        from requests.adapters import HTTPAdapter
        adapter = HTTPAdapter(pool_connections=workers, pool_maxsize=workers)
        client.session.mount("https://", adapter)
    rows = []
    t_start = time.monotonic()
    counts = {"ok": 0, "exists": 0, "missing": 0, "error": 0}
    recent_errors: list[str] = []
    series: dict[str, dict] = {}            # "binance BTCUSDT trades" -> {"expected", "ok", ...}
    for v, _, s, _, k, _, _ in jobs:
        series.setdefault(f"{v} {s} {k}", {"expected": 0, "ok": 0, "exists": 0, "missing": 0, "error": 0})
        series[f"{v} {s} {k}"]["expected"] += 1

    def report(i, finished=False):
        if on_progress is None:
            return
        fetched = i - counts.get("exists", 0)          # skipped files are instant; don't count them
        rate = fetched / max(time.monotonic() - t_start, 1e-9)
        left = len(jobs) - done_before - fetched
        on_progress({"done": i, "total": len(jobs), "already_stored": done_before, **counts,
                     "files_per_s": round(rate, 2),
                     "eta_h": round(left / rate / 3600, 2) if rate > 0 else None,
                     "recent_errors": recent_errors[-5:], "finished": finished, "series": series})

    def tally(row):
        counts[row["status"]] = counts.get(row["status"], 0) + 1
        key = f"{row['venue']} {row['symbol']} {row['kind']}"
        if key in series:
            series[key][row["status"]] = series[key].get(row["status"], 0) + 1
        if row["status"] == "error":
            recent_errors.append(row["detail"][:300])

    report(0)

    def run(job):
        v, ex, s, sym, k, d, h = job
        r = client.download_hour(root, ex, k, sym, d, h, known=known)
        if r.status != "exists":
            log.info("%-8s %-8s %-9s %s %02d:00  %-7s %9s rows %7.1f MB %5.1fs %s", v, s, k, d, h, r.status,
                     f"{r.rows:,}", r.mb, r.seconds, r.detail if r.status == "error" else "")
        return {"venue": v, "exchange_id": ex, "symbol": s, "venue_symbol": sym, "kind": k,
                "date": d, "hour": h, "status": r.status, "rows": r.rows, "mb": r.mb,
                "seconds": r.seconds, "detail": r.detail}

    if workers <= 1:
        for i, job in enumerate(jobs, 1):
            rows.append(run(job)); tally(rows[-1])
            if i % 20 == 0:
                log.info("---- %d / %d files done", i, len(jobs))
                report(i)
    else:
        with ThreadPoolExecutor(max_workers=workers) as pool:
            futures = [pool.submit(run, j) for j in jobs]
            for i, f in enumerate(as_completed(futures), 1):
                rows.append(f.result()); tally(rows[-1])
                if i % 100 == 0:
                    report(i)
                    fetched = i - counts.get("exists", 0)
                    rate = fetched / max(time.monotonic() - t_start, 1e-9)
                    eta_h = (len(jobs) - done_before - fetched) / max(rate, 1e-9) / 3600
                    log.info("---- %d / %d files done  (%.1f files/s, about %.1f h left)", i, len(jobs), rate, eta_h)

    report(len(jobs), finished=True)
    manifest = pl.DataFrame(rows).sort("venue", "symbol", "kind", "date", "hour") if rows else pl.DataFrame()
    if rows:
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
        io.write_parquet(manifest, io.join(root, "raw", "_manifests", f"{stamp}.parquet"))
    return manifest


def raw_hours(root: str, exchange_id: str, kind: str, symbol: str, start: date, end: date,
              known: set | None = None):
    """(day, hour, path) for every downloaded hour in range, in time order.

    known: optional set of stored paths (from one io.list_all); saves one
    storage lookup per hour on long ranges.
    """
    for d, h in hours_between(start, end):
        p = local_path(root, exchange_id, kind, symbol, d, h)
        if (p in known) if known is not None else io.exists(p):
            yield d, h, p
