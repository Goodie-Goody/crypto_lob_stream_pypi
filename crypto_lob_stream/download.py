"""
Download days of the published dataset (Hugging Face, ``Goooddy/crypto-lob-stream``)
into a local folder laid out like the recorder's own output, so every tool in the
package (``reconstruct``, ``export``, ``features``, ``manifest``) works on it as is.

    from crypto_lob_stream import download, load

    root = download("binance", "BTCUSDT", "2026-12-01", "2026-12-03",
                    tables=("depth", "snapshots", "trades"))
    book = reconstruct(root, "binance", "BTCUSDT")

    trades = load("trades", "binance", "BTCUSDT", "2026-12-01")      # a pyarrow Table

Every file is checked against the SHA-256 in that day's published manifest; a file
already on disk with the right checksum is not downloaded again. Needs
``pip install crypto-lob-stream[hub]``.

The dataset is CC BY-NC-SA 4.0: see its card before using it.
"""

import csv
import hashlib
import io
import os
import shutil
import tempfile
from datetime import date, timedelta
from pathlib import Path
from typing import Dict, Iterable, List, Optional, Union

import pyarrow as pa
import pyarrow.parquet as pq

REPO = "Goooddy/crypto-lob-stream"
PREFIX = "v2"
TABLES = ("depth", "snapshots", "trades", "checkpoints", "gaps", "connections",
          "funding", "funding_settlements", "open_interest", "liquidations")
DEFAULT_DIR = Path(os.environ.get("CRYPTO_LOB_STREAM_DATA", Path.home() / ".cache" / "crypto-lob-stream"))

Day = Union[str, date]


def _day(d: Day) -> date:
    return d if isinstance(d, date) else date.fromisoformat(d)


def _days(start: Day, end: Optional[Day]) -> List[date]:
    a, b = _day(start), _day(end if end is not None else start)
    if b < a:
        raise ValueError(f"end ({b}) is before start ({a})")
    return [a + timedelta(days=i) for i in range((b - a).days + 1)]


def _fetch(repo: str, path: str, revision: str, staging: Path) -> Path:
    """One file of the dataset, downloaded into ``staging`` (not into huggingface_hub's own
    cache as well, so a big file isn't kept twice). Returns where it is."""
    try:
        from huggingface_hub import hf_hub_download
    except ImportError as e:            # pragma: no cover - depends on the install
        raise ImportError("download() needs huggingface_hub: pip install crypto-lob-stream[hub]") from e
    return Path(hf_hub_download(repo, path, repo_type="dataset", revision=revision, local_dir=staging))


def _manifest(repo: str, day: date, revision: str, staging: Path) -> Optional[Dict[str, str]]:
    """{path: sha256} for one day, or None if the day was not published."""
    try:
        text = _fetch(repo, f"{PREFIX}/manifests/{day.isoformat()}.csv", revision, staging).read_text()
    except Exception as e:  # noqa: BLE001 - huggingface_hub raises its own "not found" types
        if type(e).__name__ in ("EntryNotFoundError", "RemoteEntryNotFoundError", "FileNotFoundError"):
            return None
        raise
    return {r["path"]: r["sha256"] for r in csv.DictReader(io.StringIO(text))}


def _sha(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


def download(
    exchange: str,
    asset: str,
    start: Day,
    end: Optional[Day] = None,
    tables: Iterable[str] = ("depth", "snapshots", "trades"),
    dest: Union[str, Path, None] = None,
    repo: str = REPO,
    revision: str = "main",
    overwrite: bool = False,
) -> Path:
    """Download the days ``start`` to ``end`` (UTC, both included) of one series.

    Files go to ``dest/{table}/{exchange}/{asset}/{day}.parquet`` (``dest`` defaults to
    ``~/.cache/crypto-lob-stream``, or ``$CRYPTO_LOB_STREAM_DATA``) and the folder is
    returned. ``asset`` is written as the recorder writes it: ``BTCUSDT`` on Binance,
    Bybit and OKX spot, ``BTC-USDT-SWAP`` on OKX perpetuals, ``BTC/USD`` on Kraken,
    ``BTC-USD`` on Coinbase.

    Days that weren't published, and tables a day doesn't have, are skipped and listed
    in a warning. A downloaded file whose checksum doesn't match its manifest raises
    ValueError, and nothing is left at its place. A file already at the place with a
    different checksum (your own recording, compacted there, or an older revision) is
    never replaced unless ``overwrite=True``: FileExistsError names it.
    """
    root, _ = _download(exchange, asset, start, end, tables, dest, repo, revision, overwrite)
    return root


def _download(exchange, asset, start, end, tables, dest, repo, revision, overwrite):
    """download(), also returning the files checked against the manifest in this call."""
    import warnings

    tables = list(tables)
    bad = [t for t in tables if t not in TABLES]
    if bad:
        raise ValueError(f"unknown table(s) {bad}; choose from {list(TABLES)}")
    root = Path(dest) if dest is not None else DEFAULT_DIR
    root.mkdir(parents=True, exist_ok=True)
    staging = Path(tempfile.mkdtemp(prefix=".download-", dir=root))   # this call's own
    missing_days, missing_files, checked = [], [], []
    try:
        _download_days(exchange, asset, _days(start, end), tables, root, staging, repo, revision,
                       missing_days, missing_files, checked, overwrite)
    finally:
        shutil.rmtree(staging, ignore_errors=True)
    if missing_days:
        warnings.warn(f"not published: {', '.join(missing_days)}", UserWarning, stacklevel=3)
    if missing_files:
        warnings.warn(f"not in the dataset: {', '.join(missing_files)}", UserWarning, stacklevel=3)
    return root, checked


def _download_days(exchange, asset, days, tables, root, staging, repo, revision, missing_days, missing_files,
                   checked, overwrite):
    for day in days:
        sums = _manifest(repo, day, revision, staging)
        if sums is None:
            missing_days.append(day.isoformat())
            continue
        for table in tables:
            rel = f"{table}/{exchange}/{asset}/{day.isoformat()}.parquet"
            want = sums.get(f"{PREFIX}/{rel}")
            if want is None:
                missing_files.append(rel)
                continue
            out = root / rel
            if out.exists():
                if _sha(out) == want:
                    checked.append(out)
                    continue
                if not overwrite:
                    raise FileExistsError(f"{out} is already there and differs from the published file "
                                          f"(your own recording, or an older revision?). Move it away, "
                                          f"or pass overwrite=True to replace it.")
            got_path = _fetch(repo, f"{PREFIX}/{rel}", revision, staging)
            got = _sha(got_path)
            if got != want:
                got_path.unlink(missing_ok=True)
                raise ValueError(f"{rel}: checksum {got} does not match the manifest's {want}")
            out.parent.mkdir(parents=True, exist_ok=True)
            if overwrite:
                os.replace(got_path, out)
            else:
                _place_new(got_path, out, want)
            checked.append(out)


def _place_new(src: Path, out: Path, want: str) -> None:
    """Put a checked file at ``out`` without replacing anything that appeared there since
    it was looked at (a hard link fails if the name exists; it is atomic)."""
    try:
        os.link(src, out)
    except FileExistsError:
        if _sha(out) != want:
            raise FileExistsError(f"{out} appeared while downloading and differs from the published file. "
                                  f"Move it away, or pass overwrite=True to replace it.") from None
    except OSError:                         # no hard links here (some network drives): create, never replace
        with open(src, "rb") as fin, open(out, "xb") as fout:
            shutil.copyfileobj(fin, fout)
    finally:
        src.unlink(missing_ok=True)


def load(
    table: str,
    exchange: str,
    asset: str,
    start: Day,
    end: Optional[Day] = None,
    dest: Union[str, Path, None] = None,
    repo: str = REPO,
    revision: str = "main",
) -> pa.Table:
    """One table of one series over ``start`` to ``end``, as a pyarrow Table (downloaded
    first if needed). ``.to_pandas()`` or ``polars.from_arrow()`` turn it into a frame.
    Days written by older recorders may lack newer columns; those are filled with nulls.

    Only published files, checked against the manifest, are read: a day that wasn't
    published is left out (with a warning) even if a file of yours is at its place. To
    read your own recordings, read their files directly."""
    if table not in TABLES:
        raise ValueError(f"unknown table {table!r}; choose from {list(TABLES)}")
    _, files = _download(exchange, asset, start, end, (table,), dest, repo, revision, False)
    if not files:
        raise FileNotFoundError(f"no published {table} for {exchange} {asset} from {start} to {end or start}")
    parts = [pq.read_table(f) for f in files]
    return pa.concat_tables(parts, promote_options="default")


def clear_cache(dest: Union[str, Path, None] = None) -> None:
    """Delete the default download folder (or ``dest``)."""
    shutil.rmtree(Path(dest) if dest is not None else DEFAULT_DIR, ignore_errors=True)
