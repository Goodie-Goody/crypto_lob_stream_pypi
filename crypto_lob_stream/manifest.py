"""
Coverage manifests: a per-file inventory of captured Parquet data, with
row counts, sizes, SHA-256 checksums and the time span each file covers,
plus a per-day summary.

Answers the questions a dataset user asks before downloading anything:
what exists, for which exchange/asset/table, over which dates, how big it
is, and whether the copy they got is intact.

    from crypto_lob_stream import build_manifest, summarize_by_day, write_manifest
    rows = build_manifest("./lob_data")
    write_manifest(rows, "./lob_data/MANIFEST.csv")
    write_manifest(summarize_by_day(rows), "./lob_data/MANIFEST_by_day.csv")

Works on any tree laid out as {root}/{table}/{exchange}/{asset}/*.parquet
(the package's own output layout, raw or compacted).
"""

import csv
import hashlib
import json
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Optional

import pyarrow.parquet as pq

MANIFEST_FIELDS = [
    "path", "table", "exchange", "asset", "bytes", "rows",
    "sha256", "min_timestamp_ms", "max_timestamp_ms",
]
DAY_FIELDS = [
    "day", "table", "exchange", "asset", "files", "rows", "bytes",
    "min_timestamp_ms", "max_timestamp_ms",
]


def _sha256(path: Path, chunk: int = 1 << 20) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for block in iter(lambda: fh.read(chunk), b""):
            h.update(block)
    return h.hexdigest()


def _ts_range(meta) -> tuple:
    """Min/max of timestamp_ms from Parquet row-group statistics, without
    reading the data. (None, None) if the column or stats are absent."""
    names = meta.schema.names
    if "timestamp_ms" not in names:
        return None, None
    col = names.index("timestamp_ms")
    lo, hi = None, None
    for rg in range(meta.num_row_groups):
        st = meta.row_group(rg).column(col).statistics
        if st is None or not st.has_min_max:
            return None, None
        lo = st.min if lo is None else min(lo, st.min)
        hi = st.max if hi is None else max(hi, st.max)
    return lo, hi


def build_manifest(root: str) -> List[Dict]:
    """One row per Parquet file under root, sorted by path."""
    root_path = Path(root)
    if not root_path.is_dir():
        raise FileNotFoundError(f"root does not exist: {root}")
    rows = []
    for f in sorted(root_path.rglob("*.parquet")):
        rel = f.relative_to(root_path)
        parts = rel.parts
        table, exchange = (list(parts[:2]) + [None, None])[:2]
        # the asset is every folder after the exchange: Kraken's BTC/USD is two
        asset = "/".join(parts[2:-1]) or None
        meta = pq.ParquetFile(f).metadata
        lo, hi = _ts_range(meta)
        rows.append({
            "path":             rel.as_posix(),
            "table":            table,
            "exchange":         exchange,
            "asset":            asset,
            "bytes":            f.stat().st_size,
            "rows":             meta.num_rows,
            "sha256":           _sha256(f),
            "min_timestamp_ms": lo,
            "max_timestamp_ms": hi,
        })
    return rows


def _day(ts_ms: Optional[int]) -> Optional[str]:
    if ts_ms is None:
        return None
    return datetime.fromtimestamp(ts_ms / 1000, tz=timezone.utc).strftime("%Y-%m-%d")


def summarize_by_day(rows: List[Dict]) -> List[Dict]:
    """Aggregate manifest rows per (UTC day, table, exchange, asset). A
    file is assigned to the day of its first timestamp; files spanning
    midnight are counted once, on their start day."""
    groups: Dict[tuple, Dict] = defaultdict(lambda: {
        "files": 0, "rows": 0, "bytes": 0,
        "min_timestamp_ms": None, "max_timestamp_ms": None,
    })
    for r in rows:
        key = (_day(r["min_timestamp_ms"]), r["table"], r["exchange"], r["asset"])
        g = groups[key]
        g["files"] += 1
        g["rows"] += r["rows"]
        g["bytes"] += r["bytes"]
        for k, fn in (("min_timestamp_ms", min), ("max_timestamp_ms", max)):
            v = r[k]
            if v is not None:
                g[k] = v if g[k] is None else fn(g[k], v)
    out = []
    for (day, table, exchange, asset), g in sorted(
        groups.items(), key=lambda kv: tuple("" if x is None else str(x) for x in kv[0])
    ):
        out.append({"day": day, "table": table, "exchange": exchange,
                    "asset": asset, **g})
    return out


def write_manifest(rows: List[Dict], out_path: str, fields: Optional[List[str]] = None) -> None:
    """Write rows as CSV (.csv) or JSON (.json), chosen by extension. fields: the CSV
    header to use when there are no rows (MANIFEST_FIELDS by default)."""
    out = Path(out_path)
    out.parent.mkdir(parents=True, exist_ok=True)
    if out.suffix.lower() == ".json":
        out.write_text(json.dumps(rows, indent=2))
        return
    fields = list(rows[0].keys()) if rows else (fields or MANIFEST_FIELDS)
    with open(out, "w", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=fields)
        w.writeheader()
        w.writerows(rows)
