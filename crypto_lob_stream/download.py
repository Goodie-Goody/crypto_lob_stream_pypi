"""
Download days of the published dataset (Hugging Face, ``Goooddy/crypto-lob-stream``)
into a local folder laid out like the recorder's own output, so every tool in the
package (``reconstruct``, ``export``, ``features``, ``manifest``) works on it as is.

    from crypto_lob_stream import download, load, reconstruct

    root = download("binance", "BTCUSDT", "2026-12-01", "2026-12-03", dest="./dec1-3")
    book = reconstruct(root, "binance", "BTCUSDT")

    trades = load("trades", "binance", "BTCUSDT", "2026-12-01")      # a pyarrow Table

Every file is checked against the SHA-256 in that day's published manifest; a file
already on disk with the right checksum is not downloaded again, and one that differs
is never replaced unless you ask. Needs ``pip install crypto-lob-stream[hub]``.

``reconstruct``, ``export`` and the others read everything in the folder they are
given, so download into a folder of its own for each piece of work (``dest=``): the
shared default folder may also hold other days.

The dataset is CC BY-NC-SA 4.0: see its card before using it.
"""

import csv
import hashlib
import io
import os
import shutil
import tempfile
import time
from contextlib import contextmanager
import warnings
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Dict, Iterable, List, Optional, Tuple, Union

import pyarrow as pa
import pyarrow.parquet as pq

REPO = "Goooddy/crypto-lob-stream"
PREFIX = "v2"
TABLES = ("depth", "snapshots", "trades", "checkpoints", "gaps", "connections",
          "funding", "funding_settlements", "open_interest", "liquidations")
PER_EXCHANGE = {"connections"}          # stored under asset "ALL", not per coin
MARKS = ".lob-downloads"                # in dest: one small file per downloaded file, holding its checksum
LOCK = ".lock"                          # in each staging folder, locked while its download runs
FOLDER_LOCK = ".lob-downloads.lock"     # in dest: downloads and clear_cache() take turns on it

Day = Union[str, date]


def default_dir() -> Path:
    """Where downloads go when no ``dest`` is given: ``$CRYPTO_LOB_STREAM_DATA`` if set
    (``~`` expanded), else ``~/.cache/crypto-lob-stream``. Read at each call."""
    env = os.environ.get("CRYPTO_LOB_STREAM_DATA", "").strip()
    return Path(env).expanduser() if env else Path.home() / ".cache" / "crypto-lob-stream"


def _root(dest) -> Path:
    if dest is None:
        return default_dir()
    if str(dest).strip() == "":
        raise ValueError("dest is empty: give a folder, or leave it out for the default")
    return Path(dest).expanduser()


def _day(d: Day) -> date:
    if isinstance(d, datetime):         # a datetime is also a date: keep only its UTC day
        if d.utcoffset() is not None:
            d = d.astimezone(timezone.utc)
        return d.date()
    if isinstance(d, date):
        return d
    return date.fromisoformat(str(d))


def _days(start: Day, end: Optional[Day]) -> List[date]:
    a, b = _day(start), _day(end if end is not None else start)
    if b < a:
        raise ValueError(f"end ({b}) is before start ({a})")
    return [a + timedelta(days=i) for i in range((b - a).days + 1)]


def _series(exchange: str, asset: str) -> Tuple[str, str]:
    """The asset as the recorder writes it (``BTCUSDT`` on OKX becomes ``BTC-USDT``, on
    Kraken ``BTC/USD``). Refuses an unknown exchange, and any name that could reach
    outside the folder."""
    from .exchanges import get_exchange
    try:
        ex = get_exchange(exchange)
    except Exception as e:  # noqa: BLE001 - its own error type for an unknown exchange
        raise ValueError(f"unknown exchange {exchange!r}") from e
    name = asset if asset == "ALL" else ex.normalize_symbol(asset)
    if not name or "\\" in name or any(p in ("", ".", "..") for p in name.split("/")):
        raise ValueError(f"not an asset name: {asset!r}")
    return exchange.lower(), name                       # folders are lower case, as the recorder writes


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
    name = f"{PREFIX}/manifests/{day.isoformat()}.csv"
    try:
        local = _fetch(repo, name, revision, staging)
    except Exception as e:  # noqa: BLE001 - huggingface_hub raises its own "not found" types
        if type(e).__name__ in ("EntryNotFoundError", "RemoteEntryNotFoundError"):
            return None
        raise
    reader = csv.DictReader(io.StringIO(local.read_text(encoding="utf-8-sig")))
    if reader.fieldnames is None:
        raise ValueError(f"{name} is empty")
    if not {"path", "sha256"} <= set(reader.fieldnames):
        raise ValueError(f"{name} is not a manifest (no path and sha256 columns)")
    rows = list(reader)
    sums = {}
    for i, r in enumerate(rows, 2):
        sha = (r.get("sha256") or "").strip().lower()
        if not r.get("path") or len(sha) != 64 or any(c not in "0123456789abcdef" for c in sha):
            raise ValueError(f"{name} line {i} is incomplete")
        if sums.get(r["path"], sha) != sha:
            raise ValueError(f"{name} names {r['path']} twice, with different checksums")
        sums[r["path"]] = sha
    return sums


def _sha(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


def _tables(tables) -> List[str]:
    tables = [tables] if isinstance(tables, str) else list(tables)
    if not tables:
        raise ValueError(f"no tables asked for; choose from {list(TABLES)}")
    bad = [t for t in tables if t not in TABLES]
    if bad:
        raise ValueError(f"unknown table(s) {bad}; choose from {list(TABLES)}")
    return list(dict.fromkeys(tables))                     # each once, in the order asked


def download(
    exchange: str,
    asset: str,
    start: Day,
    end: Optional[Day] = None,
    tables: Union[str, Iterable[str]] = ("depth", "snapshots", "trades"),
    dest: Union[str, Path, None] = None,
    repo: str = REPO,
    revision: str = "main",
    overwrite: bool = False,
) -> Path:
    """Download the days ``start`` to ``end`` (UTC, both included) of one series.

    Files go to ``dest/{table}/{exchange}/{asset}/{day}.parquet`` and the folder is
    returned. ``dest`` defaults to :func:`default_dir`; use a folder of its own for each
    piece of work, as ``reconstruct`` reads everything in the folder. ``asset`` may be
    written either way (``BTCUSDT`` or ``BTC-USDT`` on OKX, ``BTCUSD`` or ``BTC/USD`` on
    Kraken); ``connections`` is per exchange and is fetched whatever the asset.

    Days that weren't published, and tables a day doesn't have, are skipped and listed
    in a warning. A downloaded file whose checksum doesn't match its manifest raises
    ValueError, and nothing is left at its place. A file already at the place with a
    different checksum (your own recording, compacted there, or an older revision) is
    never replaced unless ``overwrite=True``: FileExistsError names it.
    """
    root, _, _ = _download(exchange, asset, start, end, tables, dest, repo, revision, overwrite)
    return root


def _download(exchange, asset, start, end, tables, dest, repo, revision, overwrite):
    """download(), also returning the files checked against the manifest in this call, and
    which of them were already there (the right file, so not downloaded again)."""
    tables = _tables(tables)
    exchange, asset = _series(exchange, asset)
    days = _days(start, end)
    root = _root(dest)
    root.mkdir(parents=True, exist_ok=True)
    with _folder_lock(root):                                    # cleanup never sees it unlocked
        staging = Path(tempfile.mkdtemp(prefix=".download-", dir=root))   # this call's own
        try:
            lock = open(staging / LOCK, "a+b")
            if not _try_lock(lock):                             # pragma: no cover - just made it
                raise OSError(f"could not lock {staging}")
        except BaseException:
            shutil.rmtree(staging, ignore_errors=True)
            raise
    missing_days, missing_files, checked, kept = [], [], [], []
    try:
        _download_days(exchange, asset, days, tables, root, staging, repo, revision,
                       missing_days, missing_files, checked, kept, overwrite)
    finally:
        lock.close()                                            # always: this download no longer holds it
        try:
            with _folder_lock(root):                            # so cleanup never meets it half removed
                shutil.rmtree(staging, ignore_errors=True)
        except OSError:                                         # folder lock timed out: clear_cache() removes
            pass                                                # it later; the download's own result stands
    if missing_days:
        warnings.warn(f"not published: {', '.join(missing_days)}", UserWarning, stacklevel=3)
    if missing_files:
        warnings.warn(f"not in the dataset: {', '.join(missing_files)}", UserWarning, stacklevel=3)
    return root, checked, kept


def _download_days(exchange, asset, days, tables, root, staging, repo, revision, missing_days, missing_files,
                   checked, kept, overwrite):
    for day in days:
        sums = _manifest(repo, day, revision, staging)
        if sums is None:
            missing_days.append(day.isoformat())
            continue
        for table in tables:
            who = "ALL" if table in PER_EXCHANGE else asset
            rel = f"{table}/{exchange}/{who}/{day.isoformat()}.parquet"
            want = sums.get(f"{PREFIX}/{rel}")
            if want is None:
                missing_files.append(rel)
                continue
            out = root / rel
            if out.exists():
                if _sha(out) == want:
                    checked.append(out)
                    kept.append(out)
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
            with _folder_lock(root):                            # mark and place as one step for clear_cache()
                mark = _mark(root, rel, want)                   # before placing: no untracked file
                try:
                    if overwrite:
                        os.replace(got_path, out)
                        placed = True
                    else:
                        placed = _place_new(got_path, out, want)
                except BaseException:
                    mark.unlink(missing_ok=True)
                    raise
                if not placed:                                  # an identical file got there first: not ours
                    mark.unlink(missing_ok=True)
            checked.append(out)


@contextmanager
def _folder_lock(root: Path, wait_s: float = 600):
    """Hold the folder's lock: downloads take it only while they make staging or mark and
    place a file, clear_cache() for its whole run, so neither sees the other half done."""
    f = open(root / FOLDER_LOCK, "a+b")
    try:
        if os.name == "nt":
            import msvcrt
            deadline = time.monotonic() + wait_s
            while True:
                try:
                    f.seek(0)
                    msvcrt.locking(f.fileno(), msvcrt.LK_NBLCK, 1)
                    break
                except OSError:
                    if time.monotonic() > deadline:
                        raise TimeoutError(f"{root} is locked by another download or clear_cache()") from None
                    time.sleep(0.05)
        else:
            import fcntl
            fcntl.flock(f.fileno(), fcntl.LOCK_EX)
        yield
    finally:
        f.close()                                               # unlocks it too


def _mark(root: Path, rel: str, sha: str) -> Path:
    """Note a file download() is about to place: one small file per download, holding its
    checksum, so clear_cache() deletes it only while it is still that file. Written
    before the file is placed, so a failure here leaves nothing untracked."""
    mark = root / MARKS / (rel + ".sha256")
    mark.parent.mkdir(parents=True, exist_ok=True)
    mark.write_text(sha + "\n", encoding="ascii")
    return mark


def _try_lock(f) -> bool:
    """Lock an open file without waiting; False if someone else holds it. The lock goes
    when the file is closed, or when its process ends, killed or not."""
    try:
        if os.name == "nt":
            import msvcrt
            f.seek(0)
            msvcrt.locking(f.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl
            fcntl.flock(f.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        return True
    except OSError:
        return False


def _running(staging: Path) -> bool:
    """Whether a download is still using this staging folder (it holds the lock)."""
    lock = staging / LOCK
    if not lock.exists():
        return False
    try:
        f = open(lock, "a+b")
    except OSError:                                             # can't open it: leave it be
        return True
    with f:
        return not _try_lock(f)


def _place_new(src: Path, out: Path, want: str) -> bool:
    """Put a checked file at ``out`` without replacing anything that appeared there since
    it was looked at. Returns False if an identical file got there first (not ours). A hard link does that in one step (it fails if the name exists).
    Where there are none (some network drives), the file is copied next to ``out`` under
    a hidden name first and only then given its name, so a reader never sees half of it."""
    def appeared():
        if _sha(out) != want:
            raise FileExistsError(f"{out} appeared while downloading and differs from the published file. "
                                  f"Move it away, or pass overwrite=True to replace it.") from None
    try:
        try:
            os.link(src, out)
            return True
        except FileExistsError:
            appeared()
            return False
        except OSError:
            return _place_by_copy(src, out, appeared)
    finally:
        src.unlink(missing_ok=True)


def _place_by_copy(src: Path, out: Path, appeared) -> bool:
    fd, tmp = tempfile.mkstemp(prefix=f".{out.name}.", suffix=".part", dir=out.parent)
    tmp = Path(tmp)
    try:
        with open(src, "rb") as fin, os.fdopen(fd, "wb") as fout:
            shutil.copyfileobj(fin, fout)
        try:
            _rename_no_replace(tmp, out)
            return True
        except FileExistsError:
            appeared()
            return False
    finally:
        tmp.unlink(missing_ok=True)


def _rename_no_replace(tmp: Path, out: Path) -> None:
    """Rename in one step, failing (FileExistsError) if ``out`` exists. Windows' rename
    does that; Linux and macOS have their own calls. Where none works (some network or
    USB drives), refuse rather than risk replacing a file made in the meantime."""
    if os.name == "nt":
        os.rename(tmp, out)
        return
    import ctypes
    import errno
    import sys
    libc = ctypes.CDLL(None, use_errno=True)
    if sys.platform.startswith("linux") and hasattr(libc, "renameat2"):
        at_fdcwd, rename_noreplace = -100, 1
        ok = libc.renameat2(at_fdcwd, os.fsencode(tmp), at_fdcwd, os.fsencode(out), rename_noreplace)
        err = ctypes.get_errno()
    elif sys.platform == "darwin" and hasattr(libc, "renamex_np"):
        rename_excl = 0x4
        ok = libc.renamex_np(os.fsencode(tmp), os.fsencode(out), rename_excl)
        err = ctypes.get_errno()
    else:
        ok, err = -1, errno.ENOSYS
    if ok == 0:
        return
    if err == errno.EEXIST:
        raise FileExistsError(errno.EEXIST, "exists", str(out))
    raise OSError(err, f"this drive can't place {out.name} without risking replacing another file "
                       f"(no hard links, no safe rename). Download to another folder, or pass "
                       f"overwrite=True if replacing is fine.")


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
    _, files, _ = _download(exchange, asset, start, end, (table,), dest, repo, revision, False)
    if not files:
        raise FileNotFoundError(f"no published {table} for {exchange} {asset} from {start} to {end or start}")
    parts = [pq.read_table(f) for f in files]
    return pa.concat_tables(parts, promote_options="default")


def clear_cache(dest: Union[str, Path, None] = None) -> List[Path]:
    """Delete what download() put in the default folder (or ``dest``): each file it placed
    there, as long as it is still the file it placed (same checksum), and staging left
    by an interrupted download. Anything else, your own recordings in the same table
    folders included, is never touched; neither is anything reached through a symbolic
    link, nor the staging of a download still running. Downloads into the folder wait
    while it runs. Returns what was deleted; a folder that can't be removed raises."""
    root = _root(dest)
    if not root.is_dir():
        return []
    with _folder_lock(root):
        return _clear(root)


def _clear(root: Path) -> List[Path]:
    gone: List[Path] = []
    marks = root / MARKS
    if marks.is_dir() and not marks.is_symlink():
        for mark in _marks_now(marks):
            if _through_link(marks, mark):
                continue
            rel = mark.relative_to(marks).as_posix()[: -len(".sha256")]
            parts = rel.split("/")
            if parts[0] not in TABLES or any(x in ("", ".", "..") for x in parts):
                continue                                        # not a mark download() wrote
            p = root.joinpath(*parts)
            if _through_link(root, p):
                mark.unlink()                                   # never follow it, and stop tracking it
                continue
            if p.is_file() and _sha(p) == mark.read_text(encoding="ascii").strip():
                p.unlink()
                gone.append(p)
                _prune(p.parent, root)
            mark.unlink()                    # deleted, gone already, or no longer the file we placed
            _prune(mark.parent, root)
    for p in sorted(root.glob(".download-*")):
        if p.is_dir() and not p.is_symlink() and not _running(p):
            try:
                shutil.rmtree(p)                                # any other error is raised, not hidden
            except FileNotFoundError:
                continue                                        # removed meanwhile: nothing left to do
            gone.append(p)
    return gone


def _marks_now(marks: Path) -> List[Path]:
    return sorted(marks.rglob("*.sha256"))


def _through_link(root: Path, p: Path) -> bool:
    """Whether ``p`` or any folder between ``root`` and it is a symbolic link."""
    cur = root
    for part in p.relative_to(root).parts:
        cur = cur / part
        if cur.is_symlink():
            return True
    return False


def _prune(folder: Path, root: Path) -> None:
    """Remove folders left empty, up to (not including) ``root``."""
    while folder != root and root in folder.parents:
        try:
            folder.rmdir()                                  # only if empty
        except OSError:
            return
        folder = folder.parent
