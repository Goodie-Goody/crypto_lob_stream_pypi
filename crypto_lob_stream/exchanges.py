"""
Exchange abstraction for crypto-lob-stream.

Each exchange differs in five ways, and only these are abstracted here:
  1. WebSocket URL
  2. Subscription messages (for exchanges that subscribe via JSON after connect)
  3. Message parsing (trades and depth diffs)
  4. REST snapshot endpoint and parsing
  5. Symbol normalisation

The LOBStreamer itself stays exchange-agnostic and only consumes the
normalised dicts returned by parse_message and parse_snapshot.

Normalised record shapes (what the streamer expects back):

  trade:
    {"type": "trade", "asset": <UPPER>, "timestamp_ms": int,
     "exchange_ts": int|None, "trade_id": int, "price": float,
     "quantity": float, "buyer_maker": bool}

  depth (one record per price level):
    {"type": "depth", "asset": <UPPER>, "timestamp_ms": int,
     "exchange_ts": int|None, "side": "bid"|"ask", "price": float,
     "quantity": float, "first_update_id": int, "last_update_id": int}

  snapshot level (one record per price level):
    {"timestamp_ms": int, "asset": <UPPER>, "side": "bid"|"ask",
     "price": float, "quantity": float, "last_update_id": int}

  funding / liquidation / open_interest records also carry
  "exchange_ts": int|None alongside "timestamp_ms".

timestamp_ms vs exchange_ts: timestamp_ms is ALWAYS this process's local
receive time (never populated from an exchange field). exchange_ts is the
exchange's own event time where the exchange provides one -- honestly
None when it doesn't, never silently backfilled with local time. See the
comment at the top of schemas.py for the full rationale.
"""

import hashlib
from decimal import Decimal
import re
import time
import zlib
from abc import ABC, abstractmethod
from datetime import datetime, timezone
from typing import List, Optional, Tuple


def _iso_ms(text: Optional[str]) -> Optional[int]:
    """'2026-05-11T09:00:00Z' as milliseconds. Without a time zone it is read as UTC, never as local time."""
    if not text:
        return None
    # Python 3.10 only reads 3 or 6 decimal places ("…:00.12Z" fails there), so pad or cut to 6.
    text = re.sub(r"(\.\d+)", lambda m: (m.group(1) + "000000")[:7], text.replace("Z", "+00:00"), count=1)
    t = datetime.fromisoformat(text)
    return int((t if t.tzinfo else t.replace(tzinfo=timezone.utc)).timestamp() * 1000)


class Exchange(ABC):
    """Abstract base for an exchange adapter."""

    name: str = "exchange"

    # Max WebSocket frame size in bytes. Some exchanges (e.g. Coinbase) send
    # the full order book snapshot as a single frame that exceeds the
    # websockets library default of 1 MB. None means use the library default.
    ws_max_size = None

    # True when first_update_id/last_update_id on depth records are real
    # exchange-assigned sequence numbers that should chain message-to-message
    # (Binance U/u, Bybit seq/u, OKX prevSeqId/seqId). False when they're a
    # message-timestamp placeholder with no real continuity invariant
    # (Coinbase, Kraken currently use the message time for both fields).
    # LOBStreamer's gap detector only runs for exchanges where this is True;
    # running it against a timestamp placeholder would just detect "the
    # clock moved", which isn't a gap.
    has_sequence_ids: bool = True

    # How consecutive messages chain: the next message's first_update_id
    # must equal the previous last_update_id plus this offset. 1 for
    # exchanges whose first_update_id is the first id *in* the message
    # (Binance spot U/u, Bybit u). 0 for exchanges whose first_update_id is
    # the *previous* message's id (OKX prevSeqId/seqId, Binance Futures
    # pu/u), where continuity means an exact match, not "+1".
    sequence_link_offset: int = 1

    # True when this adapter implements live order-book checksum
    # verification (see KrakenExchange below for the only current example).
    supports_checksum: bool = False

    # -- Connection --------------------------------------------------------

    @abstractmethod
    def ws_url(self, assets: List[str]) -> str:
        """Return the WebSocket URL to connect to."""

    def subscribe_messages(self, assets: List[str]) -> List[dict]:
        """
        Return JSON messages to send after connecting, for exchanges that
        subscribe via the socket rather than the URL. Binance returns [].
        """
        return []

    # -- Symbols -----------------------------------------------------------

    @abstractmethod
    def normalize_symbol(self, symbol: str) -> str:
        """Convert a user symbol to the exchange's native format."""

    # -- Live message parsing ---------------------------------------------

    @abstractmethod
    def parse_message(self, raw: dict) -> List[dict]:
        """
        Parse a raw decoded JSON message into a list of normalised records
        (trade and/or depth). Returns [] for control/heartbeat messages.
        """

    # -- Snapshot ----------------------------------------------------------

    @abstractmethod
    def snapshot_url(self, asset: str) -> str:
        """Return the REST URL for a full order book snapshot."""

    @abstractmethod
    def parse_snapshot(self, asset: str, raw: dict) -> List[dict]:
        """Parse a raw REST snapshot response into normalised level records."""

    # -- Errors the exchange sends back -----------------------------------

    @staticmethod
    def error_message(raw: dict):
        """The exchange's own error in this message, as text, or None. Covers each
        exchange's format: a rejected subscription (a mistyped or delisted symbol) must be
        logged, not silently record nothing."""
        if raw.get("event") == "error":                                        # OKX
            return f"{raw.get('code', '')} {raw.get('msg', '')}".strip() or "error"
        if raw.get("type") == "error":                                         # Coinbase
            return " - ".join(str(x) for x in (raw.get("message"), raw.get("reason")) if x) or "error"
        if raw.get("success") is False:                                        # Kraken v2, Bybit
            return str(raw.get("error") or raw.get("ret_msg") or "request rejected")
        err = raw.get("error")
        if isinstance(err, dict):                                              # Binance
            return f"{err.get('code', '')} {err.get('msg', '')}".strip() or "error"
        return None

    # -- Socket-delivered snapshots ---------------------------------------

    def is_socket_snapshot(self, raw: dict) -> bool:
        """
        Return True if this raw message is a full book snapshot delivered
        over the socket (rather than via REST). Default False (REST-based
        exchanges like Binance). Exchanges that push snapshots override this.
        """
        return False

    def socket_snapshot_asset(self, raw: dict) -> str:
        """Return the asset symbol for a socket-delivered snapshot message."""
        return raw.get("product_id", "").upper()

    # -- Optional auxiliary connection --------------------------------------

    # Optional second WebSocket connection, for exchanges where some
    # streams must be routed separately from the main one (currently used
    # by BinanceFuturesExchange -- see its docstring). Returning None
    # (default) means no auxiliary connection is needed.
    def aux_ws_url(self, assets: List[str]) -> Optional[str]:
        return None

    def aux_subscribe_messages(self, assets: List[str]) -> List[dict]:
        return []

    def parse_aux_message(self, raw: dict) -> List[dict]:
        """Parse a message arriving on the auxiliary connection. Defaults
        to the same parser as the main connection; override only if the
        aux connection needs different handling."""
        return self.parse_message(raw)

    # -- Open interest (futures/perps only) ---------------------------------

    # REST endpoint for open interest, for exchanges with no WebSocket push
    # for it at all (currently binance_futures -- confirmed via Binance's
    # own docs and independently by Tardis.dev, a professional data
    # vendor, REST-polling the identical endpoint themselves rather than
    # using a push stream that doesn't exist). Returning "" (default)
    # means open interest is delivered some other way (a WS channel,
    # handled in parse_message/parse_aux_message) or not supported.
    # Opt-in native best-bid/offer stream (set by LOBStreamer from its
    # book_ticker flag before ws_url() is called). Only Binance spot and
    # Binance Futures implement it today.
    book_ticker: bool = False

    def funding_history_url(self, asset: str) -> str:
        """REST endpoint for settled funding history, for exchanges whose
        settlements aren't pushed over WebSocket. "" (default) means not
        supported. Currently only binance_futures."""
        return ""

    def parse_funding_history(self, asset: str, raw) -> List[dict]:
        return []

    # Public REST feed of announced maintenance. "" (default) means none.
    maintenance_url: str = ""

    def parse_maintenance(self, raw: dict) -> List[dict]:
        """Announced maintenance as rows of MAINTENANCE_SCHEMA, without the
        time, exchange and asset. Must raise if the exchange answered with an
        error, so that it is not mistaken for "nothing announced"."""
        return []

    def open_interest_url(self, asset: str) -> str:
        return ""

    def parse_open_interest(self, asset: str, raw: dict) -> List[dict]:
        """Parse a REST open-interest response into a normalised record.
        Only relevant for exchanges where open_interest_url() is non-empty."""
        return []


# ──────────────────────────────────────────────────────────────────────────
# Binance
# ──────────────────────────────────────────────────────────────────────────

class BinanceExchange(Exchange):
    name = "binance"

    def ws_url(self, assets: List[str]) -> str:
        streams = []
        for asset in assets:
            a = asset.lower()
            streams.append(f"{a}@trade")
            streams.append(f"{a}@depth@100ms")
            if self.book_ticker:
                streams.append(f"{a}@bookTicker")
        return f"wss://stream.binance.com:9443/stream?streams={'/'.join(streams)}"

    def normalize_symbol(self, symbol: str) -> str:
        # Binance uses concatenated uppercase, e.g. BTCUSDT
        return symbol.upper().replace("-", "").replace("/", "")

    def parse_message(self, raw: dict) -> List[dict]:
        stream_name = raw.get("stream", "")
        data = raw.get("data", {})
        if not stream_name:
            return []
        asset = stream_name.split("@")[0].upper()
        ts = int(time.time() * 1000)  # local receive time -- always timestamp_ms, never exchange_ts

        if "@bookTicker" in stream_name:
            required = {"u", "b", "B", "a", "A"}
            if not required.issubset(data):
                return []
            return [{
                "type":         "book_ticker",
                "asset":        asset,
                "timestamp_ms": ts,
                # Spot bookTicker carries no event time; futures does ("E").
                "exchange_ts":  int(data["E"]) if "E" in data else None,
                "update_id":    int(data["u"]),
                "bid_price":    float(data["b"]),
                "bid_qty":      float(data["B"]),
                "ask_price":    float(data["a"]),
                "ask_qty":      float(data["A"]),
            }]

        if "@trade" in stream_name:
            required = {"T", "t", "p", "q", "m"}
            if not required.issubset(data):
                return []
            return [{
                "type":         "trade",
                "asset":        asset,
                "timestamp_ms": ts,
                "exchange_ts":  int(data["T"]),
                "trade_id":     int(data["t"]),
                "price":        float(data["p"]),
                "quantity":     float(data["q"]),
                "buyer_maker":  bool(data["m"]),
            }]

        if "@depth" in stream_name:
            required = {"U", "u", "b", "a"}
            if not required.issubset(data):
                return []
            first_uid = int(data["U"])
            last_uid = int(data["u"])
            # "E" (event time) is on Binance's depth payload per their docs
            # but isn't in `required` above -- some historical/replayed
            # payloads may omit it, so this stays defensive.
            exch_ts = int(data["E"]) if "E" in data else None
            out = []
            for price, qty in data["b"]:
                out.append({
                    "type":            "depth",
                    "asset":           asset,
                    "timestamp_ms":    ts,
                    "exchange_ts":     exch_ts,
                    "side":            "bid",
                    "price":           float(price),
                    "quantity":        float(qty),
                    "first_update_id": first_uid,
                    "last_update_id":  last_uid,
                })
            for price, qty in data["a"]:
                out.append({
                    "type":            "depth",
                    "asset":           asset,
                    "timestamp_ms":    ts,
                    "exchange_ts":     exch_ts,
                    "side":            "ask",
                    "price":           float(price),
                    "quantity":        float(qty),
                    "first_update_id": first_uid,
                    "last_update_id":  last_uid,
                })
            return out

        return []

    def snapshot_url(self, asset: str) -> str:
        return f"https://api.binance.com/api/v3/depth?symbol={asset.upper()}&limit=1000"

    def parse_snapshot(self, asset: str, raw: dict) -> List[dict]:
        ts = int(time.time() * 1000)
        last_uid = int(raw["lastUpdateId"])
        records = []
        for price, qty in raw.get("bids", []):
            records.append({
                "timestamp_ms":   ts,
                "asset":          asset.upper(),
                "side":           "bid",
                "price":          float(price),
                "quantity":       float(qty),
                "last_update_id": last_uid,
            })
        for price, qty in raw.get("asks", []):
            records.append({
                "timestamp_ms":   ts,
                "asset":          asset.upper(),
                "side":           "ask",
                "price":          float(price),
                "quantity":       float(qty),
                "last_update_id": last_uid,
            })
        return records


# ──────────────────────────────────────────────────────────────────────────
# Coinbase (Advanced Trade / Exchange WebSocket feed)
# ──────────────────────────────────────────────────────────────────────────

class CoinbaseExchange(Exchange):
    """
    Coinbase Exchange public WebSocket feed (wss://ws-feed.exchange.coinbase.com).

    Coinbase uses a different model from Binance:
      - You connect first, then send a subscribe message.
      - The `level2_batch` channel sends an initial `snapshot` message followed
        by `l2update` messages. There is no separate REST snapshot fetch and no
        Binance-style U/u sequence IDs; ordering is by message arrival, and the
        `time` field on each l2update is used as the sequence reference.
      - The `matches` channel provides trades.

    Because Coinbase delivers its own snapshot over the socket, snapshot_url
    returns "" and each level2 `snapshot` message is stored instead (one per
    connection, or a new one if Coinbase resends it). Snapshots are stamped
    with our receive time; l2update first/last_update_id are Coinbase's message
    time in milliseconds (our receive time if it can't be read), an ordering
    aid only: Coinbase gives no sequence numbers, so it is not guaranteed to
    only increase.
    """

    name = "coinbase"

    # l2update has no real exchange sequence number -- first/last_update_id
    # are both set to the message timestamp (see parse_message). Gap
    # detection against that would be meaningless, so it's disabled here.
    has_sequence_ids = False

    def __init__(self):
        self._last_trade_id: dict = {}      # asset -> newest trade id seen, to tell a missed last_match from a repeat

    # Coinbase level2 snapshots for liquid pairs exceed the 1 MB default.
    # Allow up to 16 MB frames.
    ws_max_size = 16 * 1024 * 1024

    def ws_url(self, assets: List[str]) -> str:
        return "wss://ws-feed.exchange.coinbase.com"

    def subscribe_messages(self, assets: List[str]) -> List[dict]:
        product_ids = [self.normalize_symbol(a) for a in assets]
        return [{
            "type": "subscribe",
            "product_ids": product_ids,
            "channels": ["level2_batch", "matches"],
        }]

    def normalize_symbol(self, symbol: str) -> str:
        # Coinbase uses dash-separated, e.g. BTC-USD
        s = symbol.upper().replace("/", "-")
        if "-" in s:
            return s
        # Best-effort: split common quote currencies for concatenated input
        for quote in ("USDT", "USDC", "USD", "EUR", "GBP", "BTC"):
            if s.endswith(quote) and len(s) > len(quote):
                return f"{s[:-len(quote)]}-{quote}"
        return s

    def _parse_iso_ms(self, iso_time: str) -> Optional[int]:
        """Parse Coinbase's ISO8601 timestamp (e.g.
        "2026-06-12T11:05:57.123456Z") into ms since epoch. Returns None
        on failure -- this is the honest exchange_ts value, never silently
        backfilled with local time."""
        try:
            return _iso_ms(iso_time)
        except Exception:
            return None

    def _ordering_ts(self, iso_time: str, local_ts: int) -> int:
        """Best-effort ordering key for first_update_id/last_update_id --
        always returns a value (falling back to local receive time) since
        Coinbase has no real sequence id and something is needed here for
        the ordering plumbing to work, even though has_sequence_ids=False
        means the gap detector itself never runs for this exchange. This
        is intentionally separate from exchange_ts, which stays None on
        parse failure rather than being backfilled."""
        parsed = self._parse_iso_ms(iso_time)
        return parsed if parsed is not None else local_ts

    def parse_message(self, raw: dict) -> List[dict]:
        msg_type = raw.get("type", "")
        local_ts = int(time.time() * 1000)  # local receive time -- always timestamp_ms

        # Trades
        if msg_type == "match" or msg_type == "last_match":
            asset = raw.get("product_id", "").upper()
            if not asset or "price" not in raw or "size" not in raw:
                return []
            trade_id = int(raw.get("trade_id", 0))
            if msg_type == "last_match":
                # Sent once on every subscribe: the latest trade, which happened before we
                # connected. Saved only if it is newer than the last trade we have (a trade
                # missed while reconnecting); otherwise it would be a duplicate, or a trade
                # from before the recording started.
                seen = self._last_trade_id.get(asset)
                if seen is None or trade_id <= seen:
                    if seen is None:
                        self._last_trade_id[asset] = trade_id
                    return []
            self._last_trade_id[asset] = max(trade_id, self._last_trade_id.get(asset, trade_id))
            # Coinbase "side" is the maker side; buyer_maker is True when the
            # maker was the buyer, i.e. an incoming sell matched a resting buy.
            buyer_maker = (raw.get("side") == "buy")
            return [{
                "type":         "trade",
                "asset":        asset,
                "timestamp_ms": local_ts,
                "exchange_ts":  self._parse_iso_ms(raw.get("time", "")),
                "trade_id":     trade_id,
                "price":        float(raw["price"]),
                "quantity":     float(raw["size"]),
                "buyer_maker":  buyer_maker,
            }]

        # Incremental depth updates
        if msg_type == "l2update":
            asset = raw.get("product_id", "").upper()
            if not asset:
                return []
            exch_ts = self._parse_iso_ms(raw.get("time", ""))
            order_ts = self._ordering_ts(raw.get("time", ""), local_ts)
            out = []
            for change in raw.get("changes", []):
                # change = [side, price, size]; side is "buy"/"sell"
                if len(change) != 3:
                    continue
                side_raw, price, size = change
                if side_raw not in ("buy", "sell"):
                    continue
                side = "bid" if side_raw == "buy" else "ask"
                out.append({
                    "type":            "depth",
                    "asset":           asset,
                    "timestamp_ms":    local_ts,
                    "exchange_ts":     exch_ts,
                    "side":            side,
                    "price":           float(price),
                    "quantity":        float(size),
                    "first_update_id": order_ts,
                    "last_update_id":  order_ts,
                })
            return out

        # Control messages (subscriptions, heartbeats, the initial snapshot)
        return []

    def snapshot_url(self, asset: str) -> str:
        # Coinbase delivers its snapshot over the socket, not via REST.
        return ""

    def is_socket_snapshot(self, raw: dict) -> bool:
        return raw.get("type") == "snapshot"

    def socket_snapshot_asset(self, raw: dict) -> str:
        return raw.get("product_id", "").upper()

    def parse_snapshot(self, asset: str, raw: dict) -> List[dict]:
        # Used when the first level2 message of type "snapshot" arrives.
        ts = int(time.time() * 1000)
        records = []
        for price, size in raw.get("bids", []):
            records.append({
                "timestamp_ms":   ts,
                "asset":          asset.upper(),
                "side":           "bid",
                "price":          float(price),
                "quantity":       float(size),
                "last_update_id": ts,
            })
        for price, size in raw.get("asks", []):
            records.append({
                "timestamp_ms":   ts,
                "asset":          asset.upper(),
                "side":           "ask",
                "price":          float(price),
                "quantity":       float(size),
                "last_update_id": ts,
            })
        return records


# ──────────────────────────────────────────────────────────────────────────
# OKX (v5 public WebSocket)
# ──────────────────────────────────────────────────────────────────────────

class OKXExchange(Exchange):
    """
    OKX v5 public WebSocket feed (wss://ws.okx.com:8443/ws/v5/public).

    Model:
      - Connect, then send a subscribe message listing channels + instId.
      - The `books` channel sends action="snapshot" first (full book, 400
        levels), then action="update" deltas. Quantity 0 removes a level.
      - The `trades` channel sends each execution.
      - Messages are wrapped: {"arg": {...}, "action": ..., "data": [...]}.
      - OKX provides seqId / prevSeqId on book messages for ordering, which
        map to last_update_id / first_update_id.
      - Symbol format is dash-separated, e.g. BTC-USDT.
    """

    name = "okx"
    ws_max_size = 16 * 1024 * 1024  # books snapshots can be large
    sequence_link_offset = 0  # prevSeqId must equal the previous seqId

    maintenance_url = "https://www.okx.com/api/v5/system/status"     # scheduled, ongoing and pre-open
    _SERVICES = {"0": "websocket", "5": "trading", "6": "block trading", "7": "trading bot",
                 "8": "trading (some accounts)", "9": "trading (some products)", "10": "spread trading",
                 "11": "copy trading", "99": "other"}

    def parse_maintenance(self, raw: dict) -> List[dict]:
        if str(raw.get("code")) != "0":
            raise ValueError(f"{raw.get('code')}: {raw.get('msg')}")
        return [{
            # OKX gives no id. A notice moved to another time therefore counts as a new one.
            "notice_id": f"{n['begin']}-{n.get('serviceType')}-{n.get('title')}",
            "state":     n["state"],
            "start_ms":  int(n["begin"]) if n.get("begin") else None,     # "" when not yet known
            "end_ms":    int(n["end"]) if n.get("end") else None,
            "affects":   self._SERVICES.get(str(n.get("serviceType")), str(n.get("serviceType"))),
            "title":     n.get("title"),
            "url":       n.get("href"),
        } for n in raw["data"] if str(n.get("env")) != "2"]          # 2 = demo trading

    def ws_url(self, assets: List[str]) -> str:
        return "wss://ws.okx.com:8443/ws/v5/public"

    def subscribe_messages(self, assets: List[str]) -> List[dict]:
        args = []
        for a in assets:
            inst = self.normalize_symbol(a)
            args.append({"channel": "books", "instId": inst})
            args.append({"channel": "trades", "instId": inst})
        return [{"op": "subscribe", "args": args}]

    def normalize_symbol(self, symbol: str) -> str:
        s = symbol.upper().replace("/", "-")
        if "-" in s:
            return s
        for quote in ("USDT", "USDC", "USD", "EUR", "GBP", "BTC"):
            if s.endswith(quote) and len(s) > len(quote):
                return f"{s[:-len(quote)]}-{quote}"
        return s

    def parse_message(self, raw: dict) -> List[dict]:
        arg = raw.get("arg", {})
        channel = arg.get("channel", "")
        data = raw.get("data", [])
        if not channel or not data:
            return []

        inst = arg.get("instId", "").upper()
        local_ts = int(time.time() * 1000)  # local receive time -- always timestamp_ms

        # Trades
        if channel == "trades":
            out = []
            for t in data:
                try:
                    # OKX side is the taker side: "buy" or "sell".
                    # buyer_maker is True when the taker was a seller
                    # (i.e. the resting buy order — the maker — was hit).
                    buyer_maker = (t.get("side") == "sell")
                    out.append({
                        "type":         "trade",
                        "asset":        inst,
                        "timestamp_ms": local_ts,
                        "exchange_ts":  int(t["ts"]),
                        "trade_id":     int(t["tradeId"]),
                        "price":        float(t["px"]),
                        "quantity":     float(t["sz"]),
                        "buyer_maker":  buyer_maker,
                        # OKX's `trades` channel may merge the fills of one
                        # taker order at one price into a single message;
                        # `count` says how many fills it stands for.
                        "fill_count":   int(t.get("count") or 1),
                    })
                except (ValueError, TypeError, KeyError):
                    continue
            return out

        # Order book updates (snapshots are handled via is_socket_snapshot)
        if channel == "books":
            action = raw.get("action", "")
            if action == "snapshot":
                return []  # handled by the snapshot path
            out = []
            for book in data:
                exch_ts = int(book["ts"]) if book.get("ts") else None    # OKX sends "" for a missing value
                seq = int(book.get("seqId", exch_ts if exch_ts is not None else local_ts))
                prev = int(book.get("prevSeqId", seq))
                for price, qty, *_ in book.get("bids", []):
                    out.append({
                        "type":            "depth",
                        "asset":           inst,
                        "timestamp_ms":    local_ts,
                        "exchange_ts":     exch_ts,
                        "side":            "bid",
                        "price":           float(price),
                        "quantity":        float(qty),
                        "first_update_id": prev,
                        "last_update_id":  seq,
                    })
                for price, qty, *_ in book.get("asks", []):
                    out.append({
                        "type":            "depth",
                        "asset":           inst,
                        "timestamp_ms":    local_ts,
                        "exchange_ts":     exch_ts,
                        "side":            "ask",
                        "price":           float(price),
                        "quantity":        float(qty),
                        "first_update_id": prev,
                        "last_update_id":  seq,
                    })
            return out

        return []

    def snapshot_url(self, asset: str) -> str:
        # OKX delivers the snapshot over the socket on the books channel.
        return ""

    def is_socket_snapshot(self, raw: dict) -> bool:
        return (
            raw.get("arg", {}).get("channel") == "books"
            and raw.get("action") == "snapshot"
        )

    def socket_snapshot_asset(self, raw: dict) -> str:
        return raw.get("arg", {}).get("instId", "").upper()

    def parse_snapshot(self, asset: str, raw: dict) -> List[dict]:
        data = raw.get("data", [])
        if not data:
            return []
        book = data[0]
        ts = int(time.time() * 1000)  # local receive time, consistent with timestamp_ms elsewhere
        exch_ts = int(book["ts"]) if book.get("ts") else None
        seq = int(book.get("seqId", exch_ts if exch_ts is not None else ts))
        records = []
        for price, qty, *_ in book.get("bids", []):
            records.append({
                "timestamp_ms":   ts,
                "asset":          asset.upper(),
                "side":           "bid",
                "price":          float(price),
                "quantity":       float(qty),
                "last_update_id": seq,
            })
        for price, qty, *_ in book.get("asks", []):
            records.append({
                "timestamp_ms":   ts,
                "asset":          asset.upper(),
                "side":           "ask",
                "price":          float(price),
                "quantity":       float(qty),
                "last_update_id": seq,
            })
        return records


# ──────────────────────────────────────────────────────────────────────────
# OKX -- USDT-margined perpetual swaps
# ──────────────────────────────────────────────────────────────────────────

class OKXSwapExchange(OKXExchange):
    """
    OKX v5 public WebSocket feed for USDT-margined perpetual swaps (instId
    suffix "-SWAP", e.g. BTC-USDT-SWAP). Same public endpoint, same
    `books`/`trades` channels and message shapes as spot OKX -- just a
    different instId -- plus `funding-rate`, `open-interest`, and
    `liquidation-orders` channels for "funding"/"open_interest"/
    "liquidation" record types (matching binance_futures' stress-research
    coverage).

    Differences from OKXExchange (spot):
      - normalize_symbol appends "-SWAP" to the spot-style instId.
      - subscribe_messages additionally subscribes to `funding-rate` and
        `open-interest` per instId, and `liquidation-orders` once for the
        whole SWAP instrument type (see below for why that one's different).
      - parse_message handles all three.

    `liquidation-orders` is subscribed differently from every other
    channel here: OKX pushes it per `instType` (e.g. all of SWAP), not per
    instId -- confirmed via a live capture in a ccxt issue thread, where a
    single subscription to instType=SWAP returned liquidations across
    many unrelated symbols (DYDX-USDT-SWAP in that example). So this
    subscribes once for the instrument type, and parse_message filters
    incoming events down to just the assets this feed actually tracks.

    mark_price is NOT populated in funding records (left as None). OKX's
    `funding-rate` channel (fields confirmed via OKX's own SDK source:
    fundingRate, fundingTime, nextFundingRate, nextFundingTime) doesn't
    include a mark price -- getting one would mean also subscribing to
    OKX's separate `mark-price` channel, whose exact push field name
    wasn't confirmed from documentation in the time available (today
    already had two bugs -- Kraken's checksum truncation, Binance's
    routed-path split -- that started as a confident-looking guess from
    docs alone, so this is left as a documented gap rather than a third
    one). funding_rate/next_funding_ms and the open-interest/liquidation
    fields below are solid; mark_price is None until verified.
    Recommend validating against a live connection.
    """

    name = "okx_swap"

    def __init__(self):
        # Populated by subscribe_messages(); used by parse_message to
        # filter the instType-wide liquidation-orders feed down to just
        # the assets this feed actually tracks (see class docstring).
        self._tracked_assets = set()

    def normalize_symbol(self, symbol: str) -> str:
        base = super().normalize_symbol(symbol)
        return base if base.endswith("-SWAP") else f"{base}-SWAP"

    def subscribe_messages(self, assets: List[str]) -> List[dict]:
        args = []
        for a in assets:
            inst = self.normalize_symbol(a)
            self._tracked_assets.add(inst)
            args.append({"channel": "books", "instId": inst})
            args.append({"channel": "trades", "instId": inst})
            args.append({"channel": "funding-rate", "instId": inst})
            args.append({"channel": "open-interest", "instId": inst})
        # Subscribed once for the whole instrument type, not per-asset --
        # see class docstring.
        args.append({"channel": "liquidation-orders", "instType": "SWAP"})
        return [{"op": "subscribe", "args": args}]

    def parse_message(self, raw: dict) -> List[dict]:
        arg = raw.get("arg", {})
        channel = arg.get("channel", "")

        if channel == "funding-rate":
            data = raw.get("data", [])
            local_ts = int(time.time() * 1000)
            out = []
            for d in data:
                try:
                    out.append({
                        "type":            "funding",
                        "asset":           d.get("instId", arg.get("instId", "")).upper(),
                        "timestamp_ms":    local_ts,
                        "exchange_ts":     int(d["ts"]) if d.get("ts") else None,
                        "mark_price":      None,
                        "funding_rate":    float(d["fundingRate"]),
                        # fundingTime is the coming settlement, the one fundingRate is for.
                        # OKX's nextFundingTime is the settlement after that.
                        "next_funding_ms": int(d["fundingTime"]) if d.get("fundingTime") else None,
                    })
                except (ValueError, TypeError, KeyError):
                    continue
            return out

        if channel == "open-interest":
            # REST payload fields confirmed (instId, instType, oi, oiCcy,
            # oiUsd, ts), and live pushes carry the same: open interest in USD
            # has been recorded since August 2026. If oiUsd were ever absent,
            # open_interest_value would be None rather than raising.
            data = raw.get("data", [])
            local_ts = int(time.time() * 1000)
            out = []
            for d in data:
                try:
                    out.append({
                        "type":                "open_interest",
                        "asset":               d.get("instId", "").upper(),
                        "timestamp_ms":        local_ts,
                        "exchange_ts":         int(d["ts"]) if d.get("ts") else None,
                        "open_interest":       float(d["oi"]),
                        "open_interest_value": float(d["oiUsd"]) if d.get("oiUsd") else None,
                    })
                except (ValueError, TypeError, KeyError):
                    continue
            return out

        if channel == "liquidation-orders":
            # Pushed per instType (e.g. all of SWAP), not per instId --
            # filter down to just what this feed tracks.
            data = raw.get("data", [])
            local_ts = int(time.time() * 1000)
            out = []
            for d in data:
                inst_id = d.get("instId", "")
                if inst_id not in self._tracked_assets:
                    continue
                for detail in d.get("details", []):
                    try:
                        out.append({
                            "type":         "liquidation",
                            "asset":        inst_id.upper(),
                            "timestamp_ms": local_ts,
                            "exchange_ts":  int(detail["ts"]),
                            "side":         detail["side"].lower(),
                            "price":        float(detail["bkPx"]),
                            "quantity":     float(detail["sz"]),
                        })
                    except (ValueError, TypeError, KeyError):
                        continue
            return out

        return super().parse_message(raw)


# ──────────────────────────────────────────────────────────────────────────
# Kraken (v2 public WebSocket)
# ──────────────────────────────────────────────────────────────────────────

class KrakenExchange(Exchange):
    """
    Kraken v2 public WebSocket feed (wss://ws.kraken.com/v2).

    Model:
      - Connect, then send subscribe messages for the book and trade channels.
      - The `book` channel sends type="snapshot" first, then type="update".
        Unlike other exchanges, Kraken expresses levels as objects
        {"price": ..., "qty": ...} rather than [price, qty] arrays.
        qty 0 removes a level.
      - The `trade` channel sends executions with side/price/qty/trade_id/timestamp.
      - Symbol format is slash-separated, e.g. BTC/USD.
      - Kraken has no Binance-style sequence IDs on book updates; the message
        timestamp (ms) is used as the ordering key. Kraken's CRC32 book checksum
        is checked when verify_checksums=True (see update_book_and_checksum).
      - Control messages: subscription acks carry a "method" key; heartbeat and
        status arrive on their own channels. All are ignored.
    """

    name = "kraken"
    ws_max_size = 16 * 1024 * 1024

    # Kraken v2 book updates have no Binance-style sequence id -- the
    # message timestamp is used for both first/last_update_id (see
    # parse_message), so there's no real continuity invariant to check.
    # checksum verification (below) is the meaningful integrity check here.
    has_sequence_ids = False
    supports_checksum = True

    maintenance_url = "https://api.kraken.com/0/public/MaintenanceSchedule"     # the next 7 days

    def parse_maintenance(self, raw: dict) -> List[dict]:
        if raw["error"] != []:              # anything but an empty list is not "all fine"
            raise ValueError(f"error field: {raw['error']!r}")
        if raw["result"] == {}:         # what it really sends when nothing is planned
            return []
        return [{
            "notice_id": str(e["event_id"]),
            "state":     "scheduled",
            "start_ms":  _iso_ms(e["expected_start_utc"]),
            "end_ms":    _iso_ms(e.get("expected_end_utc")),
            "affects":   ", ".join(e.get("affected_services") or []),
            "title":     e.get("title"),
            "url":       e.get("source_url"),
        } for e in raw["result"]["events"]]

    def __init__(self):
        # Live top-of-book mirror per asset, maintained only when checksum
        # verification is active: {asset: {"bid": {price: (price_str, qty_str)},
        #                                   "ask": {price: (price_str, qty_str)}}}
        # Keeping the original price/qty strings (not just floats) matters --
        # Kraken's checksum format is sensitive to exact digit formatting
        # (e.g. "65000.10" vs "65000.1" produce different checksums after
        # the decimal point is stripped), which a float round-trip would
        # lose. See update_book_and_checksum() and LOBStreamer's json.loads call.
        self._books = {}
        # Must match the "depth" sent in subscribe_messages() -- Kraken
        # doesn't send explicit qty:0 removals for levels that fall out of
        # your subscribed depth (only for in-scope removals), so the local
        # mirror has to be truncated to the same depth itself.
        self._book_depth = 100   # 25 up to 0.11.0

    def ws_url(self, assets: List[str]) -> str:
        return "wss://ws.kraken.com/v2"

    def subscribe_messages(self, assets: List[str]) -> List[dict]:
        symbols = [self.normalize_symbol(a) for a in assets]
        return [
            {"method": "subscribe",
             "params": {"channel": "book", "symbol": symbols, "depth": self._book_depth}},
            {"method": "subscribe",
             # no snapshot: Kraken's default, said outright so a change of default can't
             # replay the last 50 trades as new ones on every reconnect
             "params": {"channel": "trade", "symbol": symbols, "snapshot": False}},
        ]

    def normalize_symbol(self, symbol: str) -> str:
        s = symbol.upper().replace("-", "/")
        if "/" in s:
            return s
        for quote in ("USDT", "USDC", "USD", "EUR", "GBP", "BTC"):
            if s.endswith(quote) and len(s) > len(quote):
                return f"{s[:-len(quote)]}/{quote}"
        return s

    def _parse_iso_ms(self, iso_time: str) -> Optional[int]:
        """Parse Kraken's ISO8601 message timestamp into ms since epoch.
        Returns None on failure -- this is the honest exchange_ts value,
        never silently backfilled with local time."""
        try:
            return _iso_ms(iso_time)
        except Exception:
            return None

    def _ordering_ts(self, iso_time: str, local_ts: int) -> int:
        """Best-effort ordering key for first_update_id/last_update_id --
        always returns a value (falling back to local receive time) since
        Kraken has no real sequence id and something is needed here for
        the ordering plumbing to work, even though has_sequence_ids=False
        means the gap detector itself never runs for this exchange. This
        is intentionally separate from exchange_ts, which stays None on
        parse failure rather than being backfilled."""
        parsed = self._parse_iso_ms(iso_time)
        return parsed if parsed is not None else local_ts

    def parse_message(self, raw: dict) -> List[dict]:
        channel = raw.get("channel", "")
        msg_type = raw.get("type", "")
        data = raw.get("data", [])
        if not channel or not data:
            return []
        local_ts = int(time.time() * 1000)  # local receive time -- always timestamp_ms

        # Trades
        if channel == "trade":
            out = []
            for t in data:
                try:
                    # Kraken side is the aggressor (taker) side.
                    buyer_maker = (t.get("side") == "sell")
                    out.append({
                        "type":         "trade",
                        "asset":        t.get("symbol", "").upper(),
                        "timestamp_ms": local_ts,
                        "exchange_ts":  self._parse_iso_ms(t.get("timestamp", "")),
                        "trade_id":     int(t.get("trade_id", 0)),
                        "price":        float(t["price"]),
                        "quantity":     float(t["qty"]),
                        "buyer_maker":  buyer_maker,
                    })
                except (ValueError, TypeError, KeyError):
                    continue
            return out

        # Book updates (snapshots handled via is_socket_snapshot)
        if channel == "book":
            if msg_type == "snapshot":
                return []
            out = []
            for book in data:
                asset = book.get("symbol", "").upper()
                exch_ts = self._parse_iso_ms(book.get("timestamp", ""))
                order_ts = self._ordering_ts(book.get("timestamp", ""), local_ts)
                for lvl in book.get("bids", []):
                    out.append({
                        "type":            "depth",
                        "asset":           asset,
                        "timestamp_ms":    local_ts,
                        "exchange_ts":     exch_ts,
                        "side":            "bid",
                        "price":           float(lvl["price"]),
                        "quantity":        float(lvl["qty"]),
                        "first_update_id": order_ts,
                        "last_update_id":  order_ts,
                    })
                for lvl in book.get("asks", []):
                    out.append({
                        "type":            "depth",
                        "asset":           asset,
                        "timestamp_ms":    local_ts,
                        "exchange_ts":     exch_ts,
                        "side":            "ask",
                        "price":           float(lvl["price"]),
                        "quantity":        float(lvl["qty"]),
                        "first_update_id": order_ts,
                        "last_update_id":  order_ts,
                    })
            return out

        return []

    def snapshot_url(self, asset: str) -> str:
        return ""

    def is_socket_snapshot(self, raw: dict) -> bool:
        return raw.get("channel") == "book" and raw.get("type") == "snapshot"

    def socket_snapshot_asset(self, raw: dict) -> str:
        data = raw.get("data", [])
        if data:
            return data[0].get("symbol", "").upper()
        return ""

    def parse_snapshot(self, asset: str, raw: dict) -> List[dict]:
        data = raw.get("data", [])
        if not data:
            return []
        book = data[0]
        ts = int(time.time() * 1000)  # local receive time, consistent with timestamp_ms elsewhere
        # Ordering key stays exchange-time-preferred (falling back to local
        # ts on parse failure), matching parse_message's depth updates --
        # both derive from the same _ordering_ts fallback rule, so the
        # snapshot's baseline chains sensibly with the first update even
        # though has_sequence_ids=False means nothing actually enforces it.
        order_ts = self._ordering_ts(book.get("timestamp", ""), ts)
        records = []
        for lvl in book.get("bids", []):
            records.append({
                "timestamp_ms":   ts,
                "asset":          asset.upper(),
                "side":           "bid",
                "price":          float(lvl["price"]),
                "quantity":       float(lvl["qty"]),
                "last_update_id": order_ts,
            })
        for lvl in book.get("asks", []):
            records.append({
                "timestamp_ms":   ts,
                "asset":          asset.upper(),
                "side":           "ask",
                "price":          float(lvl["price"]),
                "quantity":       float(lvl["qty"]),
                "last_update_id": order_ts,
            })
        return records

    # -- Checksum verification (optional, off by default) ------------------
    #
    # Implements Kraken's documented v2 book-checksum algorithm:
    #   1. Take the best 10 ask levels (ascending price) and best 10 bid
    #      levels (descending price) of the live book.
    #   2. For each level's price and quantity: remove the decimal point,
    #      then strip leading zeros from the resulting digit string.
    #   3. Concatenate price+qty for all 10 asks, then all 10 bids, in that
    #      order, into one string.
    #   4. CRC32 the ASCII bytes of that string; compare to the integer
    #      "checksum" field Kraken sends on each book snapshot/update.
    #
    # This is implemented from Kraken's public docs, not verified against a
    # live connection from inside this environment -- the algorithm's
    # formatting edge cases (e.g. whole-number quantities, very small
    # prices) are exactly the kind of detail that's easy to get subtly
    # wrong from documentation alone. Treat the first live run as the real
    # test: LOBStreamer logs every computed-vs-received pair at DEBUG level
    # and writes mismatches to the checksum log, so a systematic mismatch
    # (rather than an occasional one) will be obvious immediately and
    # almost certainly means the format above needs adjusting, not that
    # the book itself is actually wrong.

    @staticmethod
    def _fmt_num(raw_value) -> str:
        """Kraken checksum number formatting: strip '.', then leading zeros."""
        s = str(raw_value)
        if "e" in s.lower():                # 1e-05: Kraken's checksum needs plain digits
            s = format(Decimal(s), "f")
        if "." in s:
            whole, frac = s.split(".", 1)
        else:
            whole, frac = s, ""
        digits = (whole + frac).lstrip("0")
        return digits or "0"

    def update_book_and_checksum(
        self, book: dict, is_snapshot: bool
    ) -> Tuple[Optional[str], Optional[bool], Optional[int], Optional[int]]:
        """
        Apply a Kraken v2 `book` channel payload (one element of the
        message's "data" list, snapshot or update) to this exchange's live
        per-asset book mirror, and verify the embedded checksum if present.

        Returns (asset, match, expected, received). `match` is None when
        the payload carries no "checksum" field (shouldn't normally happen
        on Kraken's book channel, but defensive).
        """
        asset = book.get("symbol", "").upper()
        if not asset:
            return None, None, None, None

        state = self._books.setdefault(asset, {"bid": {}, "ask": {}})
        if is_snapshot:
            state["bid"] = {}
            state["ask"] = {}

        for side_key, wire_key in (("bid", "bids"), ("ask", "asks")):
            for lvl in book.get(wire_key, []):
                price_str = str(lvl["price"])
                qty_str = str(lvl["qty"])
                price = float(price_str)
                if float(qty_str) == 0:
                    state[side_key].pop(price, None)
                else:
                    state[side_key][price] = (price_str, qty_str)

        # Kraken's docs are explicit that levels falling out of your
        # subscribed depth (not just the top 10 used for the checksum) are
        # NOT announced with an explicit qty:0 -- you're expected to
        # truncate locally. Without this, the mirror accumulates stale
        # deep levels indefinitely. The depth is set in
        # subscribe_messages(); truncate to the same value here.
        for side_key in ("bid", "ask"):
            if len(state[side_key]) > self._book_depth:
                ordered = sorted(
                    state[side_key].items(), reverse=(side_key == "bid")
                )
                state[side_key] = dict(ordered[: self._book_depth])

        received = book.get("checksum")
        if received is None:
            return asset, None, None, None

        asks_top = sorted(state["ask"].items())[:10]            # ascending
        bids_top = sorted(state["bid"].items(), reverse=True)[:10]  # descending

        parts = []
        for _, (price_str, qty_str) in asks_top:
            parts.append(self._fmt_num(price_str))
            parts.append(self._fmt_num(qty_str))
        for _, (price_str, qty_str) in bids_top:
            parts.append(self._fmt_num(price_str))
            parts.append(self._fmt_num(qty_str))

        payload = "".join(parts)
        expected = zlib.crc32(payload.encode("ascii"))
        received_int = int(received)
        return asset, (expected == received_int), expected, received_int


# ──────────────────────────────────────────────────────────────────────────
# Bybit (v5 public spot WebSocket)
# ──────────────────────────────────────────────────────────────────────────

BYBIT_MAX_ARGS = 10  # Bybit spot rejects (silently) a subscribe request with more than 10 topics


def _bybit_batches(args: List[str]) -> List[dict]:
    """Split topics into subscribe requests of at most BYBIT_MAX_ARGS each, so
    any number of assets can share one connection."""
    return [{"op": "subscribe", "args": args[i:i + BYBIT_MAX_ARGS]}
            for i in range(0, len(args), BYBIT_MAX_ARGS)]


class BybitExchange(Exchange):
    """
    Bybit v5 public spot WebSocket feed (wss://stream.bybit.com/v5/public/spot).

    Model:
      - Connect, then send {"op": "subscribe", "args": [...]} listing topics
        like "orderbook.50.BTCUSDT" and "publicTrade.BTCUSDT".
      - The orderbook topic sends type="snapshot" first, then type="delta".
        Bids/asks are [price, qty] arrays; qty "0" removes a level. Bybit
        provides a real per-symbol update id `u`, used as the ordering key
        (NOT `seq`, a different "cross sequence" counter on an unrelated
        scale -- see the comment in parse_message for why that matters).
      - The publicTrade topic sends trade arrays (type snapshot or delta;
        both carry trade data and are treated identically).
      - Symbol format is concatenated, e.g. BTCUSDT.
      - Control messages: subscribe acks carry op/success; pong frames carry
        op="pong". All are ignored.
    """

    name = "bybit"
    ws_max_size = 16 * 1024 * 1024

    def ws_url(self, assets: List[str]) -> str:
        return "wss://stream.bybit.com/v5/public/spot"

    def subscribe_messages(self, assets: List[str]) -> List[dict]:
        args = []
        for a in assets:
            sym = self.normalize_symbol(a)
            args.append(f"orderbook.50.{sym}")
            args.append(f"publicTrade.{sym}")
        return _bybit_batches(args)

    def normalize_symbol(self, symbol: str) -> str:
        return symbol.upper().replace("-", "").replace("/", "")

    def parse_message(self, raw: dict) -> List[dict]:
        topic = raw.get("topic", "")
        if not topic:
            return []

        local_ts = int(time.time() * 1000)  # local receive time -- always timestamp_ms

        # Trades: publicTrade.<SYMBOL>
        if topic.startswith("publicTrade."):
            data = raw.get("data", [])
            out = []
            for t in data:
                try:
                    # Bybit "S" is the taker side (Buy/Sell).
                    buyer_maker = (t.get("S") == "Sell")
                    out.append({
                        "type":         "trade",
                        "asset":        t.get("s", "").upper(),
                        "timestamp_ms": local_ts,
                        "exchange_ts":  int(t["T"]),
                        "trade_id":     self._trade_id(t.get("i", 0)),
                        "price":        float(t["p"]),
                        "quantity":     float(t["v"]),
                        "buyer_maker":  buyer_maker,
                    })
                except (ValueError, TypeError, KeyError):
                    continue
            return out

        # Orderbook: orderbook.<depth>.<SYMBOL>
        if topic.startswith("orderbook."):
            if raw.get("type") == "snapshot":
                return []  # handled by snapshot path
            data = raw.get("data", {})
            asset = data.get("s", "").upper()
            exch_ts = int(raw["ts"]) if "ts" in raw else None
            # "u" is the real per-symbol update counter and the correct
            # continuity id -- it's what parse_snapshot() seeds
            # last_update_id from too. "seq" is a *different* counter
            # ("cross sequence") that Bybit's own docs describe as being
            # for comparing freshness across different data sources (e.g.
            # REST vs WS), not a chainable per-message id -- it's on a
            # completely different numeric scale (tens of billions vs u's
            # hundreds of millions). An earlier version of this method
            # used seq for first_update_id, which meant the gap detector
            # was comparing two unrelated counters and reported a "gap"
            # on essentially every message; caught via a live run showing
            # thousands of gap events in under a minute, each with mismatched
            # orders of magnitude between expected/received -- a real gap
            # looks like a small jump, not 12 orders of magnitude.
            uid = int(data.get("u", exch_ts if exch_ts is not None else local_ts))
            out = []
            for price, qty in data.get("b", []):
                out.append({
                    "type":            "depth",
                    "asset":           asset,
                    "timestamp_ms":    local_ts,
                    "exchange_ts":     exch_ts,
                    "side":            "bid",
                    "price":           float(price),
                    "quantity":        float(qty),
                    "first_update_id": uid,
                    "last_update_id":  uid,
                })
            for price, qty in data.get("a", []):
                out.append({
                    "type":            "depth",
                    "asset":           asset,
                    "timestamp_ms":    local_ts,
                    "exchange_ts":     exch_ts,
                    "side":            "ask",
                    "price":           float(price),
                    "quantity":        float(qty),
                    "first_update_id": uid,
                    "last_update_id":  uid,
                })
            return out

        return []

    @staticmethod
    def _trade_id(raw_id) -> int:
        # Bybit trade IDs may be UUID strings; map them to a stable int.
        # Python's built-in hash() is salted per process (PYTHONHASHSEED),
        # so it gave the same trade a different id after every restart.
        try:
            n = int(raw_id)
            if 0 <= n < 2 ** 63:          # fits the int64 trade_id column
                return n
        except (ValueError, TypeError):
            pass
        digest = hashlib.blake2b(str(raw_id).encode("utf-8"), digest_size=8).digest()
        return int.from_bytes(digest, "big") % (10 ** 18)

    def snapshot_url(self, asset: str) -> str:
        return ""

    def is_socket_snapshot(self, raw: dict) -> bool:
        return (
            str(raw.get("topic", "")).startswith("orderbook.")
            and raw.get("type") == "snapshot"
        )

    def socket_snapshot_asset(self, raw: dict) -> str:
        return raw.get("data", {}).get("s", "").upper()

    def parse_snapshot(self, asset: str, raw: dict) -> List[dict]:
        data = raw.get("data", {})
        ts = int(time.time() * 1000)  # local receive time, consistent with timestamp_ms elsewhere
        exch_ts = int(raw["ts"]) if raw.get("ts") else None
        uid = int(data.get("u", exch_ts if exch_ts is not None else ts))
        records = []
        for price, qty in data.get("b", []):
            records.append({
                "timestamp_ms":   ts,
                "asset":          asset.upper(),
                "side":           "bid",
                "price":          float(price),
                "quantity":       float(qty),
                "last_update_id": uid,
            })
        for price, qty in data.get("a", []):
            records.append({
                "timestamp_ms":   ts,
                "asset":          asset.upper(),
                "side":           "ask",
                "price":          float(price),
                "quantity":       float(qty),
                "last_update_id": uid,
            })
        return records


# ──────────────────────────────────────────────────────────────────────────
# Bybit -- USDT-margined linear perpetuals
# ──────────────────────────────────────────────────────────────────────────

class BybitLinearExchange(BybitExchange):
    """
    Bybit v5 public WebSocket feed for USDT-margined linear perpetuals --
    same orderbook/trade message shapes as Bybit spot, just a different
    host (wss://stream.bybit.com/v5/public/linear vs /spot) -- plus a
    `tickers.<symbol>` topic for "funding" and "open_interest" record
    types, and an `allLiquidation.<symbol>` topic for "liquidation"
    records (matching binance_futures' stress-research coverage).

    Confirmed via docs (and real sample payloads): Bybit's linear tickers
    message bundles markPrice, fundingRate, nextFundingTime, openInterest,
    and openInterestValue all into one push -- unlike OKX, which splits
    funding rate and open interest across two separate channels -- so
    both funding (with mark_price) and open_interest come from this one
    subscription, no extra channel needed.

    The first tickers message per symbol is a full snapshot; subsequent
    "delta" messages carry only the fields that changed. The last known value
    of every field is therefore kept per symbol, and a record is built from
    those. (Up to 0.11.0 a funding record needed all three of its fields in
    one message, which in practice happened only on connecting: about six
    rows a day.) A funding record is emitted when the rate or the next
    funding time changes, and otherwise at most once a second while the mark
    price moves, like Binance's markPrice@1s.

    Book depth: 200 levels per side (100 ms updates). Up to 0.11.0 it was 50
    (20 ms), which on BTC, with a 0.1 price step, can end about 1 bp from the mid.
    """

    name = "bybit_linear"
    book_depth = 200
    _TICKER_FIELDS = ("markPrice", "fundingRate", "nextFundingTime", "openInterest", "openInterestValue")

    def __init__(self):
        self._tickers = {}       # symbol -> last known value of each ticker field
        self._funding_sent = {}  # symbol -> exchange time (ms) of the last funding record

    def ws_url(self, assets: List[str]) -> str:
        return "wss://stream.bybit.com/v5/public/linear"

    def subscribe_messages(self, assets: List[str]) -> List[dict]:
        args = []
        for a in assets:
            sym = self.normalize_symbol(a)
            args.append(f"orderbook.{self.book_depth}.{sym}")
            args.append(f"publicTrade.{sym}")
            args.append(f"tickers.{sym}")
            # Confirmed real channel (replacing the deprecated
            # liquidation.{symbol}, which only pushed 1/sec and missed
            # most actual liquidations per Bybit's own changelog).
            args.append(f"allLiquidation.{sym}")
        return _bybit_batches(args)

    def parse_message(self, raw: dict) -> List[dict]:
        topic = raw.get("topic", "")

        local_ts = int(time.time() * 1000)  # local receive time -- always timestamp_ms

        if topic.startswith("tickers."):
            data = raw.get("data", {})
            asset = data.get("symbol", "").upper()
            exch_ts = int(raw["ts"]) if "ts" in raw else None
            out = []

            if raw.get("type") == "snapshot":
                self._tickers[asset] = {}            # a reconnect: forget the old values
            known = self._tickers.setdefault(asset, {})
            fresh = {k: data[k] for k in self._TICKER_FIELDS if data.get(k) not in (None, "")}
            known.update(fresh)

            now = exch_ts if exch_ts is not None else local_ts
            rate_changed = "fundingRate" in fresh or "nextFundingTime" in fresh
            mark_due = "markPrice" in fresh and now - self._funding_sent.get(asset, 0) >= 1000
            if (rate_changed or mark_due) and {"markPrice", "fundingRate", "nextFundingTime"} <= known.keys():
                try:
                    out.append({
                        "type":            "funding",
                        "asset":           asset,
                        "timestamp_ms":    local_ts,
                        "exchange_ts":     exch_ts,
                        "mark_price":      float(known["markPrice"]),
                        "funding_rate":    float(known["fundingRate"]),
                        "next_funding_ms": int(known["nextFundingTime"]),
                    })
                    self._funding_sent[asset] = now
                except (ValueError, TypeError):
                    pass

            # open interest and its value arrive in this same message -- no
            # separate channel needed, unlike OKX where these are split out.
            # Bybit sends only what changed, so the value can arrive on its own (the price
            # moved) and the quantity on its own. A value from before this quantity is
            # scaled to it, not paired with it as is.
            if "openInterestValue" in fresh:
                known["_oi_for_value"] = known.get("openInterest")
            if "openInterest" in fresh:
                try:
                    value = fresh.get("openInterestValue")
                    base = known.get("_oi_for_value")
                    if value is None and known.get("openInterestValue") and base and float(base):
                        value = float(known["openInterestValue"]) * float(fresh["openInterest"]) / float(base)
                    known["_oi_for_value"] = fresh["openInterest"] if value is not None else base
                    out.append({
                        "type":                "open_interest",
                        "asset":               asset,
                        "timestamp_ms":        local_ts,
                        "exchange_ts":         exch_ts,
                        "open_interest":       float(fresh["openInterest"]),
                        "open_interest_value": float(value) if value is not None else None,
                    })
                except (ValueError, TypeError):
                    pass

            return out

        if topic.startswith("allLiquidation."):
            # {"topic": "allLiquidation.ROSEUSDT", "type": "snapshot",
            #  "ts": ..., "data": [{"T":..., "s":..., "S":..., "v":..., "p":...}]}
            out = []
            for d in raw.get("data", []):
                try:
                    out.append({
                        "type":         "liquidation",
                        "asset":        d["s"].upper(),
                        "timestamp_ms": local_ts,
                        "exchange_ts":  int(d["T"]),
                        "side":         d["S"].lower(),
                        "price":        float(d["p"]),
                        "quantity":     float(d["v"]),
                    })
                except (ValueError, TypeError, KeyError):
                    continue
            return out

        return super().parse_message(raw)


# ──────────────────────────────────────────────────────────────────────────
# Binance USDⓢ-M Futures (perpetuals) -- public WebSocket
# ──────────────────────────────────────────────────────────────────────────

class BinanceFuturesExchange(BinanceExchange):
    """
    Binance USDⓢ-M Futures public WebSocket feed (fstream.binance.com).

    Spot trade/depth message shapes carry over almost unchanged; it has been
    recorded live since 0.10 (funding, liquidations, open interest and book
    ticker were added along the way). Differences from BinanceExchange (spot)
    implemented here:

      - Different hosts: wss://fstream.binance.com for the socket,
        https://fapi.binance.com for REST snapshots (vs stream.binance.com /
        api.binance.com for spot).
      - Futures depth diffs carry an extra "pu" (previous final update id)
        field, which Binance's futures docs specify as the correct
        continuity anchor (each event's pu should equal the prior event's
        u). It's mapped to first_update_id here so it works unchanged
        through the existing gap detector, which already checks
        first_update_id against the previous last_update_id.
      - A markPrice@1s stream provides funding rate / mark price, producing
        a new "funding" record type that no spot exchange in this file
        emits (routed to its own buffer/Parquet table -- FUNDING_SCHEMA in
        schemas.py). Binance recently split its WebSocket infrastructure
        into /public, /market, and /private routed paths; a connection
        without one of those paths in the URL only receives /public stream
        data, and markPrice is a /market stream -- it's silently dropped
        rather than erroring, which makes this easy to miss. trade/depth
        are /public and work fine on the plain, unrouted connection (the
        one ws_url() below builds), so markPrice is fetched over a second,
        /market-routed connection instead (aux_ws_url() below). This was
        caught by an actual live run silently producing zero funding
        records despite the package running with no errors -- worth
        knowing if this Binance behaviour changes again.
      - Contract symbols (e.g. BTCUSDT perpetual vs BTCUSDT spot) happen to
        share the same string for the common perpetual contracts, so
        normalize_symbol is inherited unchanged from BinanceExchange. This
        will NOT hold for dated/quarterly futures contracts (e.g.
        BTCUSDT_250926), which aren't handled by this adapter.

    Only perpetual contracts are covered.
    """

    name = "binance_futures"
    sequence_link_offset = 0  # pu must equal the previous u

    def ws_url(self, assets: List[str]) -> str:
        streams = []
        for asset in assets:
            a = asset.lower()
            streams.append(f"{a}@trade")
            streams.append(f"{a}@depth@100ms")
            if self.book_ticker:
                streams.append(f"{a}@bookTicker")
        return f"wss://fstream.binance.com/stream?streams={'/'.join(streams)}"

    def aux_ws_url(self, assets: List[str]) -> str:
        streams = []
        for a in assets:
            streams.append(f"{a.lower()}@markPrice@1s")
            # Confirmed via Binance's official routed-stream mapping:
            # forceOrder is /market, same category as markPrice -- same
            # connection, no third one needed.
            streams.append(f"{a.lower()}@forceOrder")
        return f"wss://fstream.binance.com/market/stream?streams={'/'.join(streams)}"

    def parse_message(self, raw: dict) -> List[dict]:
        stream_name = raw.get("stream", "")
        data = raw.get("data", {})
        if not stream_name:
            return []
        asset = stream_name.split("@")[0].upper()
        local_ts = int(time.time() * 1000)  # local receive time -- always timestamp_ms

        if "@markPrice" in stream_name:
            required = {"E", "p", "r", "T"}
            if not required.issubset(data):
                return []
            return [{
                "type":            "funding",
                "asset":           asset,
                "timestamp_ms":    local_ts,
                "exchange_ts":     int(data["E"]),
                "mark_price":      float(data["p"]),
                "funding_rate":    float(data["r"]),
                "next_funding_ms": int(data["T"]),
            }]

        if "@forceOrder" in stream_name:
            # Liquidation Order Streams payload:
            # {"e":"forceOrder","E":..., "o":{"s":...,"S":...,"p":...,"q":...,"T":...}}
            order = data.get("o", {})
            required = {"s", "S", "p", "q", "T"}
            if not required.issubset(order):
                return []
            def _f(key):
                return float(order[key]) if order.get(key) not in (None, "") else None
            return [{
                "type":            "liquidation",
                "asset":           order["s"].upper(),
                "timestamp_ms":    local_ts,
                "exchange_ts":     int(order["T"]),
                "side":            order["S"].lower(),
                "price":           float(order["p"]),
                "quantity":        float(order["q"]),
                "order_type":      order.get("o"),
                "time_in_force":   order.get("f"),
                "order_status":    order.get("X"),
                "avg_price":       _f("ap"),
                "last_filled_qty": _f("l"),
                "filled_qty_cum":  _f("z"),
            }]

        if "@depth" in stream_name:
            required = {"U", "u", "b", "a"}
            if not required.issubset(data):
                return []
            # Futures continuity anchor is "pu" (previous final update id),
            # not "U" -- fall back to U if a futures-style message is ever
            # missing it, but pu is what Binance's docs say to chain on.
            # pu is the previous message's u. If it were ever missing, U - 1 is the same
            # number for a continuous stream (U alone would make every message a gap of 1).
            first_uid = int(data["pu"]) if data.get("pu") is not None else int(data["U"]) - 1
            last_uid = int(data["u"])
            # "E" (event time) is on Binance's depth payload per their docs
            # but isn't in `required` above -- some historical/replayed
            # payloads may omit it, so this stays defensive.
            exch_ts = int(data["E"]) if "E" in data else None
            out = []
            for price, qty in data["b"]:
                out.append({
                    "type":            "depth",
                    "asset":           asset,
                    "timestamp_ms":    local_ts,
                    "exchange_ts":     exch_ts,
                    "side":            "bid",
                    "price":           float(price),
                    "quantity":        float(qty),
                    "first_update_id": first_uid,
                    "last_update_id":  last_uid,
                })
            for price, qty in data["a"]:
                out.append({
                    "type":            "depth",
                    "asset":           asset,
                    "timestamp_ms":    local_ts,
                    "exchange_ts":     exch_ts,
                    "side":            "ask",
                    "price":           float(price),
                    "quantity":        float(qty),
                    "first_update_id": first_uid,
                    "last_update_id":  last_uid,
                })
            return out

        # "@trade" and "@bookTicker" fall through to BinanceExchange's handling
        # unchanged -- the spot and futures payload shapes match.
        return super().parse_message(raw)

    def snapshot_url(self, asset: str) -> str:
        return f"https://fapi.binance.com/fapi/v1/depth?symbol={asset.upper()}&limit=1000"

    def funding_history_url(self, asset: str) -> str:
        # Settled funding events. limit=10 covers ~3 days at 8h settlement,
        # so an hourly poll never misses one; duplicates are dropped by the
        # streamer on exchange_ts.
        return f"https://fapi.binance.com/fapi/v1/fundingRate?symbol={asset.upper()}&limit=10"

    def parse_funding_history(self, asset: str, raw) -> List[dict]:
        if isinstance(raw, dict) and "code" in raw:
            raise ValueError(f"Binance error {raw.get('code')}: {raw.get('msg')}")    # logged by the caller
        if not isinstance(raw, list):
            return []
        local_ts = int(time.time() * 1000)
        out = []
        for row in raw:
            if not {"fundingTime", "fundingRate"}.issubset(row):
                continue
            mark = row.get("markPrice")
            out.append({
                "type":         "funding_settlement",
                "asset":        str(row.get("symbol", asset)).upper(),
                "timestamp_ms": local_ts,
                "exchange_ts":  int(row["fundingTime"]),
                "funding_rate": float(row["fundingRate"]),
                "mark_price":   float(mark) if mark not in (None, "") else None,
            })
        return out

    def open_interest_url(self, asset: str) -> str:
        # No WebSocket push for raw open interest exists on Binance
        # Futures -- confirmed via Binance's own docs and independently
        # by Tardis.dev (a professional data vendor) REST-polling this
        # exact endpoint themselves roughly every 6 seconds rather than
        # using a push stream, because there isn't one.
        return f"https://fapi.binance.com/fapi/v1/openInterest?symbol={asset.upper()}"

    def parse_open_interest(self, asset: str, raw: dict) -> List[dict]:
        # {"symbol":"BTCUSDT","openInterest":"10659.509","time":1625184323456}
        if "code" in raw and "openInterest" not in raw:
            raise ValueError(f"Binance error {raw.get('code')}: {raw.get('msg')}")    # logged by the caller
        required = {"openInterest", "time"}
        if not required.issubset(raw):
            return []
        return [{
            "type":                "open_interest",
            "asset":               asset.upper(),
            # This is REST-polled rather than pushed, but the same
            # local-vs-exchange split applies: "time" is Binance's own
            # timestamp for when it computed the figure, not when this
            # process received the response.
            "timestamp_ms":        int(time.time() * 1000),
            "exchange_ts":         int(raw["time"]),
            "open_interest":       float(raw["openInterest"]),
            "open_interest_value": None,  # Binance doesn't provide a USD value here
        }]


# ──────────────────────────────────────────────────────────────────────────
# Registry
# ──────────────────────────────────────────────────────────────────────────

_EXCHANGES = {
    "binance": BinanceExchange,
    "binance_futures": BinanceFuturesExchange,
    "coinbase": CoinbaseExchange,
    "okx": OKXExchange,
    "okx_swap": OKXSwapExchange,
    "kraken": KrakenExchange,
    "bybit": BybitExchange,
    "bybit_linear": BybitLinearExchange,
}


def get_exchange(name: str) -> Exchange:
    """Return an exchange adapter instance by name."""
    key = name.lower()
    if key not in _EXCHANGES:
        available = ", ".join(sorted(_EXCHANGES))
        raise ValueError(
            f"Unknown exchange '{name}'. Available: {available}."
        )
    return _EXCHANGES[key]()


def available_exchanges() -> List[str]:
    return sorted(_EXCHANGES)