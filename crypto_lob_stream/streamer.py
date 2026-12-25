import asyncio
from concurrent.futures import ThreadPoolExecutor
import functools
import signal
import json
import logging
import logging.handlers
import time
import warnings
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable, List, Literal, Optional

import aiohttp
import websockets
import pyarrow.compute as pc
import pyarrow.parquet as pq

from .exchanges import Exchange, get_exchange
from .schemas import (
    BOOK_TICKER_SCHEMA,
    CHECKSUM_SCHEMA,
    CONNECTION_SCHEMA,
    FUNDING_SETTLEMENT_SCHEMA,
    MAINTENANCE_SCHEMA,
    RAW_SCHEMA,
    DEPTH_SCHEMA,
    FUNDING_SCHEMA,
    GAP_SCHEMA,
    LIQUIDATION_SCHEMA,
    OPEN_INTEREST_SCHEMA,
    SNAPSHOT_SCHEMA,
    TRADE_SCHEMA,
)
from .writers import write_local_rows, GCS_RETIRING, retry_gcs_fallbacks, write_gcs, write_local


def _run_loop(coro):
    """Run on uvloop when it is installed (pip install "crypto-lob-stream[fast]"),
    else on the standard asyncio loop. uvloop is not available on Windows."""
    try:
        import uvloop
    except ImportError:
        return asyncio.run(coro)
    return uvloop.run(coro)

logger = logging.getLogger(__name__)

OutputType = Literal["local", "gcs"]


PONG_WAIT_S = 5        # how long an exchange gets to answer a ping
SNAPSHOT_RETRIES = 4   # a REST snapshot too old to bridge a gap is asked for again this often
STABLE_S = 60          # a connection that lasted this long is replaced at once


@dataclass
class _Feed:
    """One exchange + its asset list, run as an independent task inside the
    same asyncio loop and process as every other feed."""
    exchange: Exchange
    assets: List[str]


class LOBStreamer:
    """Stream order book and trade data from one or more crypto exchanges to
    local disk or GCS, all within a single process and asyncio event loop.

    Parameters
    ----------
    assets : list of str, optional
        Trading pair symbols for a single exchange. Format is normalised
        per exchange, so you can pass "BTCUSDT" or "BTC-USD" and the
        adapter converts as needed. Ignored if `exchanges` is given.
    exchange : str
        Exchange to stream from when using the single-exchange form.
        Default "binance". Ignored if `exchanges` is given.
    exchanges : list of dict, optional
        Run multiple exchanges concurrently in this one process/event loop.
        Each entry: {"exchange": "binance", "assets": ["BTCUSDT", ...]}.
        Symbol formats differ per exchange, so each entry carries its own
        asset list rather than sharing one across exchanges. When given,
        `assets`/`exchange` above are ignored. Output paths and buffers are
        always keyed by (exchange, asset), so running 5 exchanges in one
        process produces the same on-disk layout as running 5 separate
        single-exchange processes -- this is purely about process count,
        not data shape.
    output : "local" or "gcs"
        Where to write Parquet files. "gcs" will be removed in 1.0.
    output_dir : str, optional
        Base directory for local output. Defaults to "./lob_data".
    bucket : str, optional
        GCS bucket name. Required when output="gcs".
    fallback_dir : str, optional
        Local fallback directory used when GCS uploads fail.
    flush_interval : int
        Seconds between buffer flushes. Default 300 (5 minutes).
    book_ticker : bool
        Default False. Also capture the exchange's native best-bid/offer
        stream into a book_ticker table (Binance spot and Binance Futures).
        High volume: it fires on every top-of-book change.
    keep_raw : bool
        Default False. Also store every WebSocket message exactly as
        received (with local receive time and receive order) in a raw
        table, so the data can be re-parsed later. Storage-heavy.
    funding_history_poll_interval : int
        Seconds between REST polls of settled funding history (default
        3600), for exchanges that expose it (currently binance_futures).
    open_interest_poll_interval : int
        Seconds between open-interest polls, for exchanges with no
        WebSocket push for it (currently only binance_futures -- OKX
        swap and Bybit linear deliver open interest over their existing
        WebSocket channels, no polling involved). Default 30. Has no
        effect at all for exchanges that don't need REST polling for this.
    on_trade : callable, optional
        Optional callback invoked for every normalised trade record.
    on_depth : callable, optional
        Optional callback invoked for every normalised depth record.
    on_gap : callable, optional
        Optional callback invoked when a sequence gap is detected (see
        `detect_gaps`). Receives the same dict that's written to the gaps
        Parquet table.
    on_checksum_fail : callable, optional
        Optional callback invoked when a live book checksum mismatch is
        detected (see `verify_checksums`).
    detect_gaps : bool
        Default True. For exchanges with real sequence numbers (currently
        Binance, Bybit, OKX -- see Exchange.has_sequence_ids), checks that
        each depth message's first_update_id chains from the previous
        message's last_update_id, including the gap between the initial
        snapshot and the first live update. Gaps are logged and written to
        a "gaps" Parquet table. No-op for exchanges without real sequence
        numbers (Coinbase, Kraken).
    resync_on_gap : bool
        Default True. When a gap is detected on an exchange with a REST
        snapshot endpoint (currently Binance/Binance Futures), automatically
        re-fetches a fresh snapshot for the affected asset so downstream
        consumers have a known-good resync point. For socket-snapshot
        exchanges (OKX, Bybit) there's no independent re-fetch available
        without a full reconnect, so this currently only logs/records the
        gap for those -- see README for the caveat.
    verify_checksums : bool
        Default False. For exchanges that implement it (currently only
        Kraken -- see Exchange.supports_checksum), maintains a live
        top-of-book mirror and verifies it against the exchange-supplied
        CRC32 checksum on every book message. Mismatches are logged and
        written to a "checksums" Parquet table. This never blocks or drops
        data; it's purely an integrity signal layered on top.
    silence_timeout : float
        Default 10. After this many seconds without a message, ask the
        exchange for a sign of life (a WebSocket ping); no answer within 5
        seconds means the connection is dead, and it is dropped and reopened.
        A quiet market answers and is left alone. 0 turns the check off.
    max_silence : float, optional
        Default None (off). Reconnect after this many seconds without a
        message even if the exchange still answers pings. Only for
        connections that always carry a busy asset.
    checkpoint_interval : int
        Default 0 (off). Every this many seconds (3600: on the hour), also
        save each full order book to a "checkpoints" table. They are fetched
        separately, so the recording itself is not interrupted.
    maintenance_interval : int
        Default 0 (off). Every this many seconds, read the maintenance the
        exchange has announced (Kraken, OKX) and save what is new or
        changed to a "maintenance" table.
    log_dir : str
        Directory for rotating log files. Default "./logs".
    """

    def __init__(
        self,
        assets: Optional[List[str]] = None,
        exchange: str = "binance",
        exchanges: Optional[List[dict]] = None,
        output: OutputType = "local",
        output_dir: str = "./lob_data",
        bucket: Optional[str] = None,
        fallback_dir: str = "./lob_fallback",
        flush_interval: int = 300,
        open_interest_poll_interval: int = 30,
        book_ticker: bool = False,
        keep_raw: bool = False,
        funding_history_poll_interval: int = 3600,
        on_trade: Optional[Callable] = None,
        on_depth: Optional[Callable] = None,
        on_gap: Optional[Callable] = None,
        on_checksum_fail: Optional[Callable] = None,
        detect_gaps: bool = True,
        resync_on_gap: bool = True,
        verify_checksums: bool = False,
        log_dir: str = "./logs",
        silence_timeout: float = 10,
        max_silence: Optional[float] = None,
        checkpoint_interval: int = 0,
        maintenance_interval: int = 0,
        max_buffer_rows: Optional[int] = None,
    ):
        if maintenance_interval and maintenance_interval < 60:
            raise ValueError("maintenance_interval must be 0 (off) or at least 60 seconds.")
        if checkpoint_interval and checkpoint_interval < 60:
            raise ValueError("checkpoint_interval must be 0 (off) or at least 60 seconds.")
        if output == "gcs" and not bucket:
            raise ValueError("bucket is required when output='gcs'.")
        if output not in ("local", "gcs"):
            raise ValueError("output must be 'local' or 'gcs'.")
        if output == "gcs":
            warnings.warn(GCS_RETIRING, FutureWarning, stacklevel=2)

        self.feeds: List[_Feed] = []
        if exchanges:
            for spec in exchanges:
                exch_name = spec["exchange"]
                spec_assets = spec.get("assets") or []
                if not spec_assets:
                    raise ValueError(
                        f"exchanges entry for '{exch_name}' has no assets."
                    )
                exch = get_exchange(exch_name)
                self.feeds.append(_Feed(
                    exchange=exch,
                    assets=[exch.normalize_symbol(a) for a in spec_assets],
                ))
            if not self.feeds:
                raise ValueError("exchanges must contain at least one entry.")
        else:
            if not assets:
                raise ValueError("At least one asset must be specified.")
            exch = get_exchange(exchange)
            self.feeds.append(_Feed(
                exchange=exch,
                assets=[exch.normalize_symbol(a) for a in assets],
            ))

        # Backward-compatible single-exchange attributes (always reflect the
        # first/only feed; meaningful whenever there's exactly one).
        self.exchange = self.feeds[0].exchange
        self.assets = self.feeds[0].assets

        self._exchanges_by_name = {f.exchange.name: f.exchange for f in self.feeds}

        self.output = output
        self.output_dir = output_dir
        self.bucket = bucket
        self.fallback_dir = fallback_dir
        self.flush_interval = flush_interval
        self.open_interest_poll_interval = open_interest_poll_interval
        self.book_ticker = book_ticker
        self.keep_raw = keep_raw
        self.funding_history_poll_interval = funding_history_poll_interval
        self.silence_timeout = silence_timeout
        self.max_silence = max_silence
        self.max_buffer_rows = max_buffer_rows
        self.checkpoint_interval = checkpoint_interval
        self.maintenance_interval = maintenance_interval
        for f in self.feeds:
            f.exchange.book_ticker = book_ticker
        self.on_trade = on_trade
        self.on_depth = on_depth
        self.on_gap = on_gap
        self.on_checksum_fail = on_checksum_fail
        self.detect_gaps = detect_gaps
        self.resync_on_gap = resync_on_gap
        self.verify_checksums = verify_checksums

        # Buffers are keyed by "{exchange}:{asset}" so the same symbol on
        # two different exchanges (e.g. BTCUSDT on both Binance and Bybit)
        # never collides.
        self._trade_buffer: dict = defaultdict(list)
        self._depth_buffer: dict = defaultdict(list)
        self._checkpoint_buffer: dict = defaultdict(list)
        self._maintenance_buffer: dict = defaultdict(list)
        self._notices: dict = {}      # {exchange: {notice_id: notice}}, as last read
        self._gap_buffer: dict = defaultdict(list)
        self._checksum_buffer: dict = defaultdict(list)
        self._funding_buffer: dict = defaultdict(list)
        self._liquidation_buffer: dict = defaultdict(list)
        self._open_interest_buffer: dict = defaultdict(list)
        self._book_ticker_buffer: dict = defaultdict(list)
        self._funding_settlement_buffer: dict = defaultdict(list)
        self._connection_buffer: dict = defaultdict(list)
        self._raw_buffer: dict = defaultdict(list)
        self._raw_seq: int = 0
        # Last settled funding time seen per key, so repeated REST polls
        # don't write the same settlement twice.
        self._funding_settled_seen: dict = {}
        self._last_flush: float = time.monotonic()   # not wall-clock: a clock step must not stop flushing

        # Gap detection state, keyed the same way.
        self._last_update_id: dict = {}
        self._last_batch_seen: dict = {}
        # Keys whose last event was a snapshot: messages already covered by
        # that snapshot (last_update_id <= its anchor) are expected right
        # after it and are not a counter reset.
        self._after_snapshot: set = set()

        # Tracks which (exchange, asset) keys have had their initial
        # snapshot captured, for exchanges that deliver it over the socket.
        self._snapshot_taken: set = set()
        self._resyncing: set = set()            # keys with a gap resync snapshot under way
        self._need_from: dict = {}              # key -> oldest update id a REST snapshot must reach
        self._reconnected: set = set()          # keys of a new connection, before its first update or snapshot
        self._gen: dict = {}                    # exchange -> connection number; old fetches are ignored
        self._pending_writes: set = set()       # socket snapshots being written
        self._tasks: dict = {}                  # exchange -> resync fetches running in the background
        # one thread for every snapshot write: off the event loop, and in the order received
        self._snapshot_writer = ThreadPoolExecutor(max_workers=1, thread_name_prefix="snapshots")
        self._parse_warned: dict = {}           # exchange -> when bad input was last logged

        self._setup_logging(log_dir)

    # ── Key helper ───────────────────────────────────────────────────────────

    @staticmethod
    def _key(exchange_name: str, asset: str) -> str:
        return f"{exchange_name}:{asset}"

    # ── Logging ───────────────────────────────────────────────────────────────

    def _setup_logging(self, log_dir: str):
        log_path = Path(log_dir)
        log_path.mkdir(exist_ok=True)

        pkg = logging.getLogger("crypto_lob_stream")      # covers streamer, writers and exchanges
        if not pkg.handlers:
            formatter = logging.Formatter(
                "%(asctime)s %(levelname)s %(message)s",
                datefmt="%Y-%m-%d %H:%M:%S",
            )
            fh = logging.handlers.RotatingFileHandler(
                log_path / "streamer.log", maxBytes=10 * 1024 * 1024, backupCount=5
            )
            fh.setFormatter(formatter)
            ch = logging.StreamHandler()
            ch.setFormatter(formatter)
            pkg.addHandler(fh)
            pkg.addHandler(ch)
            pkg.setLevel(logging.INFO)

    # ── Snapshot fetch (REST-based exchanges, e.g. Binance) ─────────────────────

    @staticmethod
    async def _get_snapshot(exch: Exchange, asset: str) -> List[dict]:
        """The full book over REST, or [] if that failed (it is logged) or the
        exchange only delivers it over the socket."""
        url = exch.snapshot_url(asset)
        if not url:
            return []
        try:
            async with aiohttp.ClientSession() as session:
                async with session.get(url, timeout=aiohttp.ClientTimeout(total=10)) as resp:
                    if resp.status != 200:
                        logger.error(f"Snapshot HTTP {resp.status} for {exch.name}/{asset}")
                        return []
                    raw = await resp.json()
        except Exception as e:
            logger.error(f"Snapshot fetch failed for {exch.name}/{asset}: {e}")
            return []
        try:
            records = exch.parse_snapshot(asset, raw) or []
        except Exception as e:          # one bad reply must not stop the caller (e.g. every checkpoint)
            logger.error(f"Snapshot for {exch.name}/{asset} could not be read: {type(e).__name__}: {e}")
            return []
        for r in records:
            r["exchange"] = exch.name
        return records

    async def _fetch_snapshot(self, exch: Exchange, asset: str, attempt: int = 0, gen=None):
        key = self._key(exch.name, asset)
        gen = self._gen.get(exch.name, 0) if gen is None else gen
        handed_on = False
        try:
            need = self._need_from.get(key)
            records = await self._get_snapshot(exch, asset)
            last_uid = records[0].get("last_update_id", 0) if records else None
            problem = None
            if not records:
                problem = "could not be fetched or read"
            elif need is not None and last_uid < need:
                # Older than the first update we have: the updates in between are in neither,
                # so a book rebuilt from it would silently miss them. Don't save it; ask again.
                problem = f"is too old ({last_uid} < {need})"
            if problem:
                again = attempt < SNAPSHOT_RETRIES
                logger.warning(f"Snapshot for {exch.name}/{asset.upper()} {problem}: "
                               + (f"asking again in {2 ** attempt}s" if again else "giving up until the next gap"))
                if again:
                    await asyncio.sleep(2 ** attempt)
                    if self._gen.get(exch.name, 0) == gen:      # not if the connection has changed
                        self._background(exch.name, self._fetch_snapshot(exch, asset, attempt + 1, gen))
                        handed_on = True                        # the retry keeps the resync marker
                return
            if self._gen.get(exch.name, 0) != gen:
                return          # fetched for a connection that has since ended: not this one's business
            ts_str = datetime.now(timezone.utc).strftime("%Y-%m-%d-%H%M%S")
            # in the snapshot writer thread: never pauses the feeds, and keeps snapshots in order
            ok = await asyncio.get_running_loop().run_in_executor(
                self._snapshot_writer,
                functools.partial(self._write, records, SNAPSHOT_SCHEMA, "snapshots", exch.name, asset, ts_str))
            if not ok:
                logger.error(f"Snapshot for {exch.name}/{asset.upper()} could NOT be saved | lastUpdateId={last_uid}")
                return
            logger.info(
                f"Snapshot stored for {exch.name}/{asset.upper()} | "
                f"lastUpdateId={last_uid} | levels={len(records)}"
            )
            if self._gen.get(exch.name, 0) != gen:
                return
            if self._need_from.get(key) == need:
                self._need_from.pop(key, None)  # answered; a newer gap's requirement stays
            fresh = key in self._reconnected     # a new connection, no live position yet: anchor on it
            self._reconnected.discard(key)
            live = self._last_update_id.get(key)
            if live is not None and last_uid < live and key not in self._after_snapshot and not fresh:
                # The live stream moved on while the snapshot was being fetched. Rewinding to it
                # would make the next live update look like a gap, fetch another snapshot, and so
                # on for ever. The stream since the snapshot is all saved, so a rebuild still works.
                logger.info(f"Snapshot for {exch.name}/{asset.upper()} is older than the live stream "
                            f"({last_uid} < {live}); keeping the live position")
                return
            # Seed gap detection from the snapshot's own update id, so the very
            # first live message after the snapshot is checked for continuity
            # too -- that boundary is the single most likely place to miss
            # updates (REST fetch races the live stream).
            if self.detect_gaps and exch.has_sequence_ids:
                self._last_update_id[key] = last_uid
                self._last_batch_seen.pop(key, None)
                self._after_snapshot.add(key)
        finally:
            if not handed_on:           # held until the snapshot's state update is done
                self._resyncing.discard(key)

    def _store_socket_snapshot(self, exch: Exchange, asset: str, raw: dict):
        """Store a snapshot delivered over the WebSocket (e.g. Coinbase)."""
        records = exch.parse_snapshot(asset, raw)
        if not records:
            return
        for r in records:
            r["exchange"] = exch.name
        ts_str = datetime.now(timezone.utc).strftime("%Y-%m-%d-%H%M%S")
        # Written in a worker thread so a big book (Coinbase's run to megabytes) or a slow
        # disk doesn't pause every feed. The live sequence is re-anchored right away either
        # way: this snapshot is the book's new starting point whether or not it was saved.
        write = asyncio.get_running_loop().run_in_executor(
            self._snapshot_writer,
            functools.partial(self._write, records, SNAPSHOT_SCHEMA, "snapshots", exch.name, asset, ts_str))
        self._pending_writes.add(write)

        name, n = f"{exch.name}/{asset.upper()}", len(records)

        def done(f):
            self._pending_writes.discard(f)
            if f.cancelled() or f.exception() is not None or not f.result():
                logger.error(f"Snapshot for {name} could NOT be saved")
            else:
                logger.info(f"Snapshot stored for {name} | levels={n}")
        write.add_done_callback(done)
        if self.detect_gaps and exch.has_sequence_ids:
            last_uid = records[0].get("last_update_id", 0)
            key = self._key(exch.name, asset)
            self._last_update_id[key] = last_uid
            self._last_batch_seen.pop(key, None)
            self._after_snapshot.add(key)

    # ── Checkpoints: full books at a regular interval ────────────────────────

    async def _socket_books(self, feed: _Feed, books: dict):
        """Fill books with {asset: snapshot rows}, over a second connection."""
        exch = feed.exchange
        async with websockets.connect(exch.ws_url(feed.assets), max_size=exch.ws_max_size) as ws:
            for msg in exch.subscribe_messages(feed.assets):
                await ws.send(json.dumps(msg))
            async for message in ws:
                try:
                    raw = json.loads(message, parse_float=str)
                except (ValueError, TypeError):
                    continue
                if not isinstance(raw, dict) or not exch.is_socket_snapshot(raw):
                    continue
                asset = exch.socket_snapshot_asset(raw)
                if asset in feed.assets and asset not in books:
                    books[asset] = [r | {"exchange": exch.name} for r in exch.parse_snapshot(asset, raw)]
                    if len(books) == len(set(feed.assets)):
                        return

    async def _take_checkpoint(self, feed: _Feed, timeout: float = 30):
        """Save every full book of this feed. Never touches the live stream, its
        gap detection or the snapshots table. A failure is logged, not raised."""
        exch, books = feed.exchange, {}
        try:
            if exch.snapshot_url(feed.assets[0]):
                books.update(zip(feed.assets, await asyncio.gather(
                    *[self._get_snapshot(exch, a) for a in feed.assets]), strict=False))
            else:
                await asyncio.wait_for(self._socket_books(feed, books), timeout)
        except Exception as e:
            logger.error(f"[{exch.name}] Checkpoint: {type(e).__name__}: {e}")
        for asset, records in books.items():
            self._checkpoint_buffer[self._key(exch.name, asset)].extend(records)
        missing = [a for a in feed.assets if not books.get(a)]
        if missing:
            logger.warning(f"[{exch.name}] No checkpoint this time for {missing}")

    async def _checkpoint_loop(self, feed: _Feed):
        every, last = self.checkpoint_interval, None
        while True:
            # Ask 10 seconds past each whole interval. Every update that could be missing from the
            # book was then received after the whole interval, which is where a replay starts.
            now = time.time() - 10
            due = now // every + 1
            if last is not None and due > last + 1:
                logger.warning(f"[{feed.exchange.name}] Running late: {due - last - 1:.0f} checkpoint(s) skipped")
            await asyncio.sleep(due * every - now)
            await self._take_checkpoint(feed)
            last = due

    # ── Announced maintenance ────────────────────────────────────────────────

    def _store_notices(self, name: str, notices: List[dict]):
        """Save the notices that are new, changed, or no longer listed."""
        now = int(time.time() * 1000)
        new, old = {n["notice_id"]: n for n in notices}, self._notices.get(name, {})
        rows = [n for i, n in new.items() if n != old.get(i)]
        rows += [n | {"state": "removed"} for i, n in old.items() if i not in new]
        self._notices[name] = new
        for n in rows:
            self._maintenance_buffer[self._key(name, "ALL")].append(
                n | {"timestamp_ms": now, "exchange": name, "asset": "ALL"})
            logger.info(f"[{name}] Maintenance {n['state']}: {n['title']}")

    async def _poll_maintenance(self, exchanges: List[Exchange]):
        """Read one feed, for every exchange that uses it. If it fails, what is known stays as it was."""
        try:
            async with aiohttp.ClientSession() as session:
                async with session.get(exchanges[0].maintenance_url, timeout=aiohttp.ClientTimeout(total=10)) as resp:
                    resp.raise_for_status()
                    notices = exchanges[0].parse_maintenance(await resp.json())
            for exch in exchanges:
                self._store_notices(exch.name, notices)
        except Exception as e:
            logger.warning(f"[{exchanges[0].name}] Maintenance feed: {type(e).__name__}: {e}")

    async def _maintenance_loop(self):
        by_url = defaultdict(list)        # spot and perpetuals share a feed: ask once (OKX allows one request per 5 s)
        for f in self.feeds:
            if f.exchange.maintenance_url:
                by_url[f.exchange.maintenance_url].append(f.exchange)
        while by_url:
            await asyncio.gather(*[self._poll_maintenance(e) for e in by_url.values()])
            await asyncio.sleep(self.maintenance_interval)

    # ── Gap detection ────────────────────────────────────────────────────────

    def _check_gap(self, exch: Exchange, asset: str, first_update_id: int, last_update_id: int):
        key = self._key(exch.name, asset)
        batch = (first_update_id, last_update_id)
        if self._last_batch_seen.get(key) == batch:
            # Same message's other side of the book -- already checked.
            return
        self._last_batch_seen[key] = batch

        last_seen = self._last_update_id.get(key)

        if key in self._reconnected:
            # The first update of a new connection. A jump since the last connection is what
            # was missed while disconnected (recorded; the connection's own snapshot covers
            # it). A step back means the exchange restarted its counter meanwhile. Either
            # way, this connection's snapshot must reach this update.
            self._reconnected.discard(key)
            self._after_snapshot.discard(key)
            if last_seen is not None and first_update_id > last_seen + exch.sequence_link_offset:
                record = {
                    "timestamp_ms":        int(time.time() * 1000),
                    "exchange":            exch.name,
                    "asset":               asset,
                    "expected_update_id":  last_seen + exch.sequence_link_offset,
                    "received_update_id":  first_update_id,
                    "gap_size":            first_update_id - last_seen - exch.sequence_link_offset,
                }
                self._gap_buffer[key].append(record)
                if self.on_gap:
                    self.on_gap(record)
                logger.warning(f"GAP {exch.name}/{asset} across a reconnect: missed {record['gap_size']}")
            self._need_from[key] = first_update_id - exch.sequence_link_offset
            self._last_update_id[key] = last_update_id
            return

        if last_seen is not None and last_update_id <= last_seen:
            if key in self._after_snapshot:
                # Message already covered by the snapshot just taken
                # (normal for REST snapshots, which race the live stream).
                # Keep the row; don't move the anchor backwards.
                return
            # The exchange's counter went backwards without a new snapshot:
            # its sequence was reset (e.g. exchange-side restart). Record it
            # as a gap row with a negative gap_size, so it can't pass
            # silently, and re-anchor on the new counter.
            record = {
                "timestamp_ms":        int(time.time() * 1000),
                "exchange":            exch.name,
                "asset":               asset,
                "expected_update_id":  last_seen + exch.sequence_link_offset,
                "received_update_id":  first_update_id,
                "gap_size":            first_update_id - last_seen - exch.sequence_link_offset,
            }
            self._gap_buffer[key].append(record)
            if self.on_gap:
                self.on_gap(record)
            logger.warning(
                f"SEQUENCE RESET {exch.name}/{asset}: update id went back from "
                f"{last_seen} to {last_update_id} with no new snapshot"
            )
            self._last_update_id[key] = last_update_id
            return

        self._after_snapshot.discard(key)
        expected = (last_seen + exch.sequence_link_offset) if last_seen is not None else None
        if last_seen is None:
            # a REST snapshot for this connection must cover everything before this message
            self._need_from.setdefault(key, first_update_id - exch.sequence_link_offset)
        if expected is not None and first_update_id > expected:
            self._need_from[key] = first_update_id - exch.sequence_link_offset
            gap_size = first_update_id - expected
            ts = int(time.time() * 1000)
            record = {
                "timestamp_ms":        ts,
                "exchange":            exch.name,
                "asset":               asset,
                "expected_update_id":  expected,
                "received_update_id":  first_update_id,
                "gap_size":            gap_size,
            }
            self._gap_buffer[key].append(record)
            if self.on_gap:
                self.on_gap(record)
            logger.warning(
                f"GAP {exch.name}/{asset}: expected update_id "
                f"{expected}, got {first_update_id} (missed {gap_size})"
            )
            if self.resync_on_gap and exch.snapshot_url(asset):
                if key not in self._resyncing:      # one snapshot request at a time per asset
                    self._resyncing.add(key)
                    logger.info(f"Resyncing {exch.name}/{asset} via fresh snapshot after gap...")
                    self._background(exch.name, self._fetch_snapshot(exch, asset))
            elif self.resync_on_gap:
                logger.info(
                    f"{exch.name}/{asset} has no REST snapshot endpoint; "
                    f"gap recorded but not auto-resynced. A reconnect "
                    f"(automatic on the next stream error, or manual) is "
                    f"the way to get a fresh socket-delivered snapshot."
                )

        self._last_update_id[key] = last_update_id

    # ── Normalised record dispatch ──────────────────────────────────────────────

    def _ingest(self, exchange_name: str, exch: Exchange, record: dict):
        rtype = record.get("type")
        asset = record["asset"]
        key = self._key(exchange_name, asset)

        if rtype == "trade":
            clean = {
                "timestamp_ms": record["timestamp_ms"],
                "exchange_ts":  record.get("exchange_ts"),
                "exchange":     exchange_name,
                "asset":        asset,
                "trade_id":     record["trade_id"],
                "price":        record["price"],
                "quantity":     record["quantity"],
                "buyer_maker":  record["buyer_maker"],
                "fill_count":   record.get("fill_count"),
            }
            if self.on_trade:
                self.on_trade(clean)
            self._trade_buffer[key].append(clean)

        elif rtype == "depth":
            clean = {
                "timestamp_ms":    record["timestamp_ms"],
                "exchange_ts":     record.get("exchange_ts"),
                "exchange":        exchange_name,
                "asset":           asset,
                "side":            record["side"],
                "price":           record["price"],
                "quantity":        record["quantity"],
                "first_update_id": record["first_update_id"],
                "last_update_id":  record["last_update_id"],
            }
            if self.detect_gaps and exch.has_sequence_ids:
                self._check_gap(exch, asset, record["first_update_id"], record["last_update_id"])
            if self.on_depth:
                self.on_depth(clean)
            self._depth_buffer[key].append(clean)

        elif rtype == "funding":
            clean = {
                "timestamp_ms":     record["timestamp_ms"],
                "exchange_ts":      record.get("exchange_ts"),
                "exchange":         exchange_name,
                "asset":            asset,
                "mark_price":       record["mark_price"],
                "funding_rate":     record["funding_rate"],
                "next_funding_ms":  record["next_funding_ms"],
            }
            self._funding_buffer[key].append(clean)

        elif rtype == "liquidation":
            clean = {
                "timestamp_ms": record["timestamp_ms"],
                "exchange_ts":  record.get("exchange_ts"),
                "exchange":     exchange_name,
                "asset":        asset,
                "side":         record["side"],
                "price":        record["price"],
                "quantity":     record["quantity"],
                "order_type":      record.get("order_type"),
                "time_in_force":   record.get("time_in_force"),
                "order_status":    record.get("order_status"),
                "avg_price":       record.get("avg_price"),
                "last_filled_qty": record.get("last_filled_qty"),
                "filled_qty_cum":  record.get("filled_qty_cum"),
            }
            self._liquidation_buffer[key].append(clean)

        elif rtype == "open_interest":
            clean = {
                "timestamp_ms":         record["timestamp_ms"],
                "exchange_ts":          record.get("exchange_ts"),
                "exchange":             exchange_name,
                "asset":                asset,
                "open_interest":        record["open_interest"],
                "open_interest_value":  record["open_interest_value"],
            }
            self._open_interest_buffer[key].append(clean)

        elif rtype == "book_ticker":
            clean = {
                "timestamp_ms": record["timestamp_ms"],
                "exchange_ts":  record.get("exchange_ts"),
                "exchange":     exchange_name,
                "asset":        asset,
                "update_id":    record["update_id"],
                "bid_price":    record["bid_price"],
                "bid_qty":      record["bid_qty"],
                "ask_price":    record["ask_price"],
                "ask_qty":      record["ask_qty"],
            }
            self._book_ticker_buffer[key].append(clean)

        elif rtype == "funding_settlement":
            if key not in self._funding_settled_seen:
                # after a restart: the poll returns the last 10 settlements, already saved
                self._funding_settled_seen[key] = self._last_settlement_saved(exchange_name, asset)
            seen = self._funding_settled_seen.get(key)
            if seen is not None and record["exchange_ts"] <= seen:
                return
            self._funding_settled_seen[key] = record["exchange_ts"]
            self._funding_settlement_buffer[key].append({
                "timestamp_ms": record["timestamp_ms"],
                "exchange_ts":  record["exchange_ts"],
                "exchange":     exchange_name,
                "asset":        asset,
                "funding_rate": record["funding_rate"],
                "mark_price":   record.get("mark_price"),
            })

    def _last_settlement_saved(self, exchange_name: str, asset: str):
        """The newest settlement time already in the output folder, or None."""
        if self.output != "local":
            return None
        folder = Path(self.output_dir) / "funding_settlements" / exchange_name / asset
        newest = None
        for f in sorted(folder.glob("*.parquet"))[-5:]:        # a few days of settlements at most
            try:
                col = pq.read_table(f, columns=["exchange_ts"]).column("exchange_ts")
                top = pc.max(col).as_py()
            except Exception as e:
                logger.warning(f"Could not read {f} to skip settlements already saved: {e}")
                continue
            if top is not None and (newest is None or top > newest):
                newest = top
        return newest

    # ── Checksum verification (Kraken-style live book mirror) ───────────────

    def _maybe_verify_checksum(self, exch: Exchange, raw: dict, msg_type: str):
        if not (self.verify_checksums and getattr(exch, "supports_checksum", False)):
            return
        if not hasattr(exch, "update_book_and_checksum"):
            return
        for book in raw.get("data", []):
            asset, match, expected, received = exch.update_book_and_checksum(
                book, is_snapshot=(msg_type == "snapshot")
            )
            if match is None or asset is None:
                continue
            if match:
                logger.debug(f"Checksum OK {exch.name}/{asset} ({expected})")
                continue
            ts = int(time.time() * 1000)
            record = {
                "timestamp_ms": ts,
                "exchange":     exch.name,
                "asset":        asset,
                "expected":     expected,
                "received":     received,
            }
            key = self._key(exch.name, asset)
            self._checksum_buffer[key].append(record)
            if self.on_checksum_fail:
                self.on_checksum_fail(record)
            logger.warning(
                f"CHECKSUM MISMATCH {exch.name}/{asset}: "
                f"computed {expected}, exchange sent {received}"
            )

    # ── Write dispatch ────────────────────────────────────────────────────────

    def _background(self, exchange_name: str, coro):
        """Run a resync fetch in the background, kept so a disconnect or shutdown can stop it."""
        task = asyncio.create_task(coro)
        tasks = self._tasks.setdefault(exchange_name, set())
        tasks.add(task)
        task.add_done_callback(tasks.discard)
        return task

    def _parse(self, exch: Exchange, parse, raw) -> list:
        """Parse one message or reply. A message the parser can't read is skipped and logged
        (at most once a minute per exchange), never allowed to drop the connection or stop
        every feed in the process."""
        try:
            return parse(raw) or []
        except Exception as e:
            now = time.monotonic()
            if now - self._parse_warned.get(exch.name, -60.0) >= 60:
                self._parse_warned[exch.name] = now
                logger.warning(f"[{exch.name}] Skipped a message that could not be read: "
                               f"{type(e).__name__}: {e} | {str(raw)[:300]}")
            return []

    def _write(self, records, schema, prefix, exchange_name, asset, ts_str) -> bool:
        """Write one file now. True when it was saved."""
        if self.output == "local":
            return write_local(records, schema, self.output_dir, prefix, exchange_name, asset, ts_str)
        else:
            return write_gcs(
                records, schema, self.bucket, prefix, exchange_name, asset, ts_str,
                fallback_dir=self.fallback_dir,
            )

    # ── Flush ─────────────────────────────────────────────────────────────────

    # ── Provenance: connection log and raw capture (0.10.0) ─────────────

    def _log_connection(self, exchange_name: str, feed: str, event: str, detail: str):
        self._connection_buffer[self._key(exchange_name, "ALL")].append({
            "timestamp_ms": int(time.time() * 1000),
            "exchange":     exchange_name,
            "asset":        "ALL",
            "feed":         feed,
            "event":        event,
            "detail":       detail,
        })

    def _capture_raw(self, exchange_name: str, feed: str, message):
        if not self.keep_raw:
            return
        if isinstance(message, (bytes, bytearray)):
            message = message.decode("utf-8", errors="replace")
        self._raw_seq += 1
        self._raw_buffer[self._key(exchange_name, "ALL")].append({
            "timestamp_ms": int(time.time() * 1000),
            "seq":          self._raw_seq,
            "exchange":     exchange_name,
            "asset":        "ALL",
            "feed":         feed,
            "payload":      message,
        })

    # (buffer, schema, prefix) -- iterated generically so adding a new
    # record type (as happened with gaps/checksums/funding) doesn't require
    # repeating the same flush block again.
    def _flush_targets(self):
        return [
            (self._trade_buffer,    TRADE_SCHEMA,    "trades"),
            (self._depth_buffer,    DEPTH_SCHEMA,    "depth"),
            (self._checkpoint_buffer, SNAPSHOT_SCHEMA, "checkpoints"),
            (self._maintenance_buffer, MAINTENANCE_SCHEMA, "maintenance"),
            (self._gap_buffer,      GAP_SCHEMA,      "gaps"),
            (self._checksum_buffer, CHECKSUM_SCHEMA, "checksums"),
            (self._funding_buffer,  FUNDING_SCHEMA,  "funding"),
            (self._liquidation_buffer,   LIQUIDATION_SCHEMA,   "liquidations"),
            (self._open_interest_buffer, OPEN_INTEREST_SCHEMA, "open_interest"),
            (self._book_ticker_buffer,   BOOK_TICKER_SCHEMA,   "book_ticker"),
            (self._funding_settlement_buffer, FUNDING_SETTLEMENT_SCHEMA, "funding_settlements"),
            (self._connection_buffer,    CONNECTION_SCHEMA,    "connections"),
            (self._raw_buffer,           RAW_SCHEMA,           "raw"),
        ]

    def _take_batches(self):
        """Detach every non-empty buffer and hand back its records.

        Runs on the event-loop thread, so swapping each buffer for a fresh
        list is atomic with respect to _ingest(): no record can be appended
        between the copy and the reset and then lost (the race a plain
        copy-then-clear would have once writes move to a worker thread).
        """
        batches = []
        for buffer, schema, prefix in self._flush_targets():
            for key in list(buffer.keys()):
                records = buffer[key]
                if not records:
                    continue
                buffer[key] = []
                batches.append((buffer, key, records, schema, prefix))
        return batches

    def _write_batches(self, batches, ts_str):
        """Write detached batches to disk/GCS. Safe to run in a worker
        thread: it only touches the detached record lists. Returns
        (counts, failed) -- failed batches are handed back to the loop
        thread for requeueing rather than dropped."""
        counts: dict = defaultdict(lambda: defaultdict(int))
        failed = []
        for batch in batches:
            buffer, key, records, schema, prefix = batch
            exchange_name, asset = key.split(":", 1)
            try:
                if self.output == "local":
                    unsaved = write_local_rows(
                        records, schema, self.output_dir, prefix,
                        exchange_name, asset, ts_str,
                    )
                    if unsaved and len(unsaved) < len(records):
                        # the rest was saved: retry only these, never the saved ones again
                        counts[key][prefix] = len(records) - len(unsaved)
                        failed.append((buffer, key, unsaved, schema, prefix))
                        continue
                    success = not unsaved
                else:
                    success = write_gcs(
                        records, schema, self.bucket, prefix,
                        exchange_name, asset, ts_str,
                        fallback_dir=self.fallback_dir,
                    )
            except Exception as e:      # one table that can't be written must not stop the others
                logger.error(f"Writing {prefix} for {key} failed: {type(e).__name__}: {e}")
                success = False
            if success:
                counts[key][prefix] = len(records)
            else:
                failed.append(batch)
        return counts, failed

    def _requeue(self, failed):
        """Put records from failed writes back at the front of their
        buffers (event-loop thread), so the next flush retries them in
        order instead of losing them. With max_buffer_rows set, a buffer that
        keeps failing (e.g. a full disk) drops its oldest rows past that limit,
        loudly, rather than growing until the process runs out of memory."""
        for buffer, key, records, _schema, prefix in failed:
            buffer[key] = records + buffer[key]
            cap = self.max_buffer_rows
            if cap and len(buffer[key]) > cap:
                dropped = len(buffer[key]) - cap
                del buffer[key][:dropped]
                logger.error(f"DROPPED {dropped:,} oldest {prefix} rows for {key}: writes keep failing "
                             f"and the buffer reached max_buffer_rows={cap:,}")

    def _report(self, counts):
        flush_time = datetime.now(timezone.utc).strftime("%H:%M UTC")
        for key, by_prefix in counts.items():
            exchange_name, asset = key.split(":", 1)
            parts = ", ".join(f"{p}: {n:,}" for p, n in by_prefix.items())
            print(f"[{flush_time}] {exchange_name}/{asset.upper():12s} {parts} | saved")

    @staticmethod
    def _flush_ts() -> str:
        # Full timestamp precision, not just the hour -- before 0.9.2 an
        # hour-only ts_str meant every flush within the same hour wrote to
        # the identical path, and since writes overwrite, only the last
        # flush of each hour survived (at flush_interval=300, the last 5
        # minutes of every hour). See the 0.9.2 release notes.
        return datetime.now(timezone.utc).strftime("%Y-%m-%d-%H%M%S")

    def _flush(self, force: bool = False):
        """Synchronous flush: used for the final flush on shutdown and by
        callers outside the event loop. The periodic heartbeat uses
        _flush_async() so slow writes never block the WebSocket readers."""
        now = time.monotonic()
        if not force and (now - self._last_flush) < self.flush_interval:
            return
        batches = self._take_batches()
        counts, failed = self._write_batches(batches, self._flush_ts())
        self._requeue(failed)
        self._report(counts)
        self._last_flush = now

    async def _flush_async(self, force: bool = False):
        """Periodic flush with the Parquet/GCS writes run in a worker
        thread. Before 0.9.3 writes ran on the event loop itself, so a slow
        disk or GCS upload paused every WebSocket reader for its duration --
        long enough, under load, for exchanges to drop the connection."""
        now = time.monotonic()
        if not force and (now - self._last_flush) < self.flush_interval:
            return
        batches = self._take_batches()
        if batches:
            # A plain executor future, not a Task: when every Task is cancelled at once (asyncio.run
            # does that on the way out), cancelling this one would drop the batches it was writing.
            write = asyncio.get_running_loop().run_in_executor(
                None, functools.partial(self._write_batches, batches, self._flush_ts()))
            counts, failed, stopping = await _finish(write, batches)
            self._requeue(failed)
            self._report(counts)
            if stopping:
                # Stopping while a write was under way: it was finished and what failed put
                # back, so the final flush on shutdown retries it rather than losing it.
                raise asyncio.CancelledError
        self._last_flush = now

    # ── Main loop ─────────────────────────────────────────────────────────────

    async def _watch_silence(self, ws, name: str, seen: dict):
        """Drop a connection that has gone silent, so the reconnect loop can
        replace it. A network path can die without either side being told;
        left to itself that takes minutes to notice.

        ``seen["n"]`` counts messages. Silence is counted in this task's own
        one-second sleeps, not by the clock, so a busy event loop (which also
        delays reading) is not mistaken for a silent exchange."""
        last, quiet, next_ping = seen["n"], 0, self.silence_timeout
        while True:
            await asyncio.sleep(1)
            if seen["n"] != last:
                last, quiet, next_ping = seen["n"], 0, self.silence_timeout
                continue
            quiet += 1
            dead = None
            if self.max_silence and quiet >= self.max_silence:
                dead = f"no message for {quiet} s"
            elif self.silence_timeout and quiet >= next_ping:
                try:
                    await asyncio.wait_for(await ws.ping(), PONG_WAIT_S)
                    next_ping = quiet + self.silence_timeout
                except asyncio.TimeoutError:
                    await asyncio.sleep(1)         # after a stall, let what has already arrived be read
                    quiet += PONG_WAIT_S + 1
                    if seen["n"] == last:
                        dead = f"no message for {quiet} s and no answer to a ping"
                except websockets.ConnectionClosed:
                    return
            if dead:
                seen["dead"] = dead
                logger.warning(f"[{name}] {dead}: dropping the connection")
                ws.transport.abort()   # a polite close would wait for an answer that will not come
                return

    @staticmethod
    def _next_delay(delay: float, lasted: float) -> float:
        """Seconds to wait before reconnecting. None if the connection had been
        up for a minute; otherwise 1, 2, 4 ... 60, so an exchange that is down
        or refusing us is not hammered."""
        return 0 if lasted >= STABLE_S else min(max(1, delay * 2), 60)

    async def _stream_feed(self, feed: _Feed):
        """Run one exchange's connection (covering all of that feed's
        assets) with its own independent reconnect loop. Multiple feeds run
        concurrently as sibling tasks inside the same event loop."""
        exch = feed.exchange
        assets = feed.assets
        url = exch.ws_url(assets)
        subscribe_msgs = exch.subscribe_messages(assets)
        reconnect_delay = 0

        while True:
            connected, up_since, watcher = False, 0.0, None
            reason, seen = "closed", {"n": 0}
            try:
                logger.info(f"Connecting to {exch.name} WebSocket...")
                async with websockets.connect(
                    url, ping_interval=180, max_size=exch.ws_max_size
                ) as ws:
                    logger.info(
                        f"[{exch.name}] Connected. Streaming: {[a.upper() for a in assets]}"
                    )
                    connected = True
                    self._log_connection(exch.name, "main", "connect", url)
                    up_since = time.monotonic()

                    for msg in subscribe_msgs:
                        await ws.send(json.dumps(msg))

                    snapshot_urls = [exch.snapshot_url(a) for a in assets]
                    if any(snapshot_urls):
                        logger.info(f"[{exch.name}] Fetching order book snapshots...")
                        await asyncio.gather(
                            *[self._fetch_snapshot(exch, a) for a in assets]
                        )
                        logger.info(f"[{exch.name}] Snapshots done. Processing live stream.")
                    else:
                        logger.info(f"[{exch.name}] Processing live stream (snapshot via socket).")

                    watcher = asyncio.create_task(self._watch_silence(ws, exch.name, seen))
                    async for message in ws:
                        seen["n"] += 1
                        self._capture_raw(exch.name, "main", message)
                        if message == "pong" or message == "ping":
                            continue
                        try:
                            raw = json.loads(message, parse_float=str)
                        except (ValueError, TypeError):
                            continue

                        if not isinstance(raw, dict):
                            continue
                        problem = exch.error_message(raw)
                        if problem:
                            logger.warning(f"[{exch.name}] The exchange reported a problem: {problem}")
                            continue
                        if raw.get("event") in ("subscribe", "error"):
                            continue
                        if "method" in raw and "data" not in raw:
                            continue
                        if raw.get("channel") in ("heartbeat", "status"):
                            continue

                        # Optional checksum verification runs on book
                        # snapshot/update messages regardless of which
                        # branch below ultimately consumes them -- it's a
                        # side observation, not part of the data pipeline.
                        if (
                            self.verify_checksums
                            and isinstance(raw, dict)
                            and raw.get("channel") == "book"
                            and raw.get("type") in ("snapshot", "update")
                        ):
                            self._parse(exch, lambda r: self._maybe_verify_checksum(exch, r, r.get("type")), raw)

                        if self._parse(exch, lambda r: [bool(exch.is_socket_snapshot(r))], raw) == [True]:
                            asset = self._parse(exch, lambda r: [exch.socket_snapshot_asset(r)], raw)
                            asset = asset[0] if asset else None
                            key = self._key(exch.name, asset) if asset else None
                            if asset:
                                if key in self._snapshot_taken:
                                    # A second snapshot on the same
                                    # connection means "reset your book"
                                    # (Bybit and OKX both document this).
                                    # Previously it was dropped, leaving
                                    # later deltas applied to a stale base.
                                    logger.warning(
                                        f"Mid-connection snapshot for "
                                        f"{exch.name}/{asset}: book reset, "
                                        f"storing new snapshot"
                                    )
                                if not self._parse(exch, lambda r, a=asset: [self._store_socket_snapshot(exch, a, r)], raw):
                                    # No usable book to start from: reconnect for a fresh snapshot
                                    # rather than record updates nothing can be rebuilt from.
                                    raise ConnectionError(f"snapshot for {asset} could not be read")
                                self._snapshot_taken.add(key)
                            continue

                        for record in self._parse(exch, exch.parse_message, raw):
                            self._ingest(exch.name, exch, record)

            except asyncio.CancelledError:
                reason = "stopped"
                raise
            except Exception as e:
                reason = seen.get("dead") or f"{type(e).__name__}: {e}"
                logger.error(f"[{exch.name}] Stream error: {reason}")
            finally:
                if watcher:
                    watcher.cancel()
                if connected:
                    self._log_connection(exch.name, "main", "disconnect", reason)
                # Allow snapshots to be re-taken on reconnect, for this feed only.
                self._snapshot_taken = {
                    k for k in self._snapshot_taken if not k.startswith(f"{exch.name}:")
                }
                # A new connection starts afresh: its first update or snapshot sets the position
                # (the exchange may have restarted its counter meanwhile); what the old one was
                # waiting for no longer applies, and its resync fetches are stopped.
                self._gen[exch.name] = self._gen.get(exch.name, 0) + 1
                mine = {k for k in self._last_update_id if k.startswith(f"{exch.name}:")}
                self._reconnected |= mine
                for k in mine:
                    self._need_from.pop(k, None)
                for t in list(self._tasks.get(exch.name, ())):
                    t.cancel()

            reconnect_delay = self._next_delay(
                reconnect_delay, time.monotonic() - up_since if connected else 0)
            logger.info(f"[{exch.name}] Reconnecting in {reconnect_delay}s...")
            await asyncio.sleep(reconnect_delay)

    async def _stream_aux_feed(self, feed: _Feed):
        """Run an exchange's optional second connection (e.g. Binance
        Futures' /market-routed markPrice stream -- see aux_ws_url() on
        Exchange). Same independent reconnect loop as the main feed, but
        simpler: no snapshots, no checksum/gap hooks, just parse-and-ingest."""
        exch = feed.exchange
        assets = feed.assets
        url = exch.aux_ws_url(assets)
        if not url:
            return
        subscribe_msgs = exch.aux_subscribe_messages(assets)
        reconnect_delay = 0

        while True:
            connected, up_since, watcher = False, 0.0, None
            reason, seen = "closed", {"n": 0}
            try:
                logger.info(f"[{exch.name}] Connecting to auxiliary WebSocket...")
                async with websockets.connect(
                    url, ping_interval=180, max_size=exch.ws_max_size
                ) as ws:
                    logger.info(f"[{exch.name}] Auxiliary connection established.")
                    connected = True
                    self._log_connection(exch.name, "aux", "connect", url)
                    up_since = time.monotonic()

                    for msg in subscribe_msgs:
                        await ws.send(json.dumps(msg))

                    watcher = asyncio.create_task(self._watch_silence(ws, exch.name, seen))
                    async for message in ws:
                        seen["n"] += 1
                        self._capture_raw(exch.name, "aux", message)
                        if message == "pong" or message == "ping":
                            continue
                        try:
                            raw = json.loads(message, parse_float=str)
                        except (ValueError, TypeError):
                            continue
                        if not isinstance(raw, dict):
                            continue
                        problem = exch.error_message(raw)
                        if problem:
                            logger.warning(f"[{exch.name}] The exchange reported a problem (aux): {problem}")
                            continue
                        if raw.get("event") in ("subscribe", "error"):
                            continue
                        for record in self._parse(exch, exch.parse_aux_message, raw):
                            self._ingest(exch.name, exch, record)

            except asyncio.CancelledError:
                reason = "stopped"
                raise
            except Exception as e:
                reason = seen.get("dead") or f"{type(e).__name__}: {e}"
                logger.error(f"[{exch.name}] Auxiliary stream error: {reason}")
            finally:
                if watcher:
                    watcher.cancel()
                if connected:
                    self._log_connection(exch.name, "aux", "disconnect", reason)

            reconnect_delay = self._next_delay(
                reconnect_delay, time.monotonic() - up_since if connected else 0)
            logger.info(f"[{exch.name}] Reconnecting in {reconnect_delay}s...")
            await asyncio.sleep(reconnect_delay)

    async def _poll_open_interest(self, exch: Exchange, asset: str):
        """Fetch and ingest one open-interest reading via REST, for
        exchanges with no WebSocket push for it (see Exchange.open_interest_url
        docstring -- currently only binance_futures uses this path)."""
        url = exch.open_interest_url(asset)
        if not url:
            return
        try:
            async with aiohttp.ClientSession() as session:
                async with session.get(url, timeout=aiohttp.ClientTimeout(total=10)) as resp:
                    if resp.status != 200:
                        logger.error(f"Open interest HTTP {resp.status} for {exch.name}/{asset}")
                        return
                    raw = await resp.json()
        except Exception as e:
            logger.error(f"Open interest fetch failed for {exch.name}/{asset}: {e}")
            return

        for record in self._parse(exch, lambda r: exch.parse_open_interest(asset, r), raw):
            self._ingest(exch.name, exch, record)

    async def _poll_open_interest_loop(self, feed: _Feed):
        """Repeatedly poll open interest for every asset in this feed that
        the exchange doesn't push over WebSocket. No-ops entirely (never
        sleeps in a tight loop) for exchanges where open_interest_url()
        returns "" for all assets, since open interest for those arrives
        via parse_message/parse_aux_message instead."""
        exch = feed.exchange
        polled_assets = [a for a in feed.assets if exch.open_interest_url(a)]
        if not polled_assets:
            return
        while True:
            await asyncio.gather(*[self._poll_open_interest(exch, a) for a in polled_assets])
            await asyncio.sleep(self.open_interest_poll_interval)

    async def _poll_funding_history(self, exch: Exchange, asset: str):
        """Fetch settled funding history once via REST and ingest any
        settlements not seen before (deduplicated in _ingest)."""
        url = exch.funding_history_url(asset)
        if not url:
            return
        try:
            async with aiohttp.ClientSession() as session:
                async with session.get(url, timeout=aiohttp.ClientTimeout(total=10)) as resp:
                    if resp.status != 200:
                        logger.error(f"Funding history HTTP {resp.status} for {exch.name}/{asset}")
                        return
                    raw = await resp.json()
        except Exception as e:
            logger.error(f"Funding history fetch failed for {exch.name}/{asset}: {e}")
            return
        records = self._parse(exch, lambda r: exch.parse_funding_history(asset, r), raw)
        for record in sorted(records, key=lambda r: r["exchange_ts"]):
            self._ingest(exch.name, exch, record)

    async def _poll_funding_history_loop(self, feed: _Feed):
        exch = feed.exchange
        polled = [a for a in feed.assets if exch.funding_history_url(a)]
        if not polled:
            return
        while True:
            await asyncio.gather(*[self._poll_funding_history(exch, a) for a in polled])
            await asyncio.sleep(self.funding_history_poll_interval)

    async def _heartbeat(self):
        while True:
            await asyncio.sleep(self.flush_interval)
            await self._flush_async()

    async def _stream(self):
        if self.output == "gcs":
            retry_gcs_fallbacks(self.fallback_dir, self.bucket)

        tasks = [self._stream_feed(f) for f in self.feeds]
        if self.maintenance_interval:
            tasks.append(self._maintenance_loop())
        for f in self.feeds:
            if self.checkpoint_interval:
                tasks.append(self._checkpoint_loop(f))
            if f.exchange.aux_ws_url(f.assets):
                tasks.append(self._stream_aux_feed(f))
            if any(f.exchange.open_interest_url(a) for a in f.assets):
                tasks.append(self._poll_open_interest_loop(f))
            if any(f.exchange.funding_history_url(a) for a in f.assets):
                tasks.append(self._poll_funding_history_loop(f))

        self._stop_on_sigterm()
        heartbeat_task = asyncio.create_task(self._heartbeat())
        try:
            await asyncio.gather(*tasks)
        finally:
            heartbeat_task.cancel()
            # Wait for the heartbeat's last write even if we are cancelled again meanwhile
            # (a second signal), so the final flush below never races it.
            while not heartbeat_task.done():
                try:
                    await asyncio.shield(heartbeat_task)
                except asyncio.CancelledError:
                    pass
            running = [t for ts in self._tasks.values() for t in ts]
            for t in running:                         # resync fetches: not needed any more
                t.cancel()
            if running:
                await asyncio.gather(*running, return_exceptions=True)
            for w in list(self._pending_writes):      # socket snapshots still being written
                while not w.done():
                    try:
                        await asyncio.shield(w)
                    except asyncio.CancelledError:
                        pass
                    except Exception:
                        break
            self._flush(force=True)
            try:
                asyncio.get_running_loop().remove_signal_handler(signal.SIGTERM)
            except (NotImplementedError, RuntimeError, ValueError):
                pass

    def _stop_on_sigterm(self):
        """Treat SIGTERM (systemd stop, docker stop, kill) like Ctrl+C: stop the feeds and
        save what is still buffered. Without this, every stop or restart lost up to
        flush_interval seconds of data."""
        main, fired = asyncio.current_task(), []

        def on_sigterm():
            if fired:           # already stopping: a second SIGTERM must not cut the final save short
                logger.warning("SIGTERM again: still saving the buffer, please wait")
                return
            fired.append(1)
            main.cancel()
        try:
            asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, on_sigterm)
        except (NotImplementedError, RuntimeError, ValueError):
            pass    # Windows, or not the main thread: only Ctrl+C stops cleanly there

    def run(self):
        """Start the streamer. Blocks until interrupted (Ctrl+C or SIGTERM)."""
        logger.info("Starting LOBStreamer")
        for feed in self.feeds:
            logger.info(f"Exchange: {feed.exchange.name} | Assets: {[a.upper() for a in feed.assets]}")
        logger.info(f"Output  : {self.output}")
        if self.output == "local":
            logger.info(f"Dir     : {self.output_dir}")
        else:
            logger.info(f"Bucket  : {self.bucket}")
        logger.info(f"Flush   : {self.flush_interval}s")
        logger.info(f"Gap detection : {self.detect_gaps} (resync_on_gap={self.resync_on_gap})")
        logger.info(f"Checksum verify: {self.verify_checksums}")
        logger.info(f"Book ticker   : {self.book_ticker} | Keep raw: {self.keep_raw}")
        try:
            _run_loop(self._stream())
        except (KeyboardInterrupt, asyncio.CancelledError):
            logger.info("Stopped. Final buffers flushed.")


async def _finish(write, batches):
    """(counts, failed, stopping): wait for a write running in a worker thread to end, even if
    the waiting task is cancelled, any number of times, in the meantime. stopping is True if
    it was. If the write never started, every batch counts as failed (to be retried)."""
    stopping = False
    while True:
        try:
            counts, failed = await asyncio.shield(write)
            return counts, failed, stopping
        except asyncio.CancelledError:
            stopping = True
            if write.cancelled():
                return {}, batches, True
