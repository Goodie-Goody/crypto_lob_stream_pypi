import pyarrow as pa

# timestamp_ms vs exchange_ts
# ---------------------------
# timestamp_ms is ALWAYS local receive time -- the moment this process saw
# the message (int(time.time() * 1000)) or, for REST-polled records, the
# moment the response was parsed. It is never populated from an
# exchange-supplied field, and it is present on every schema below
# (including gaps and checksums), so it's always safe to sort/join on.
#
# exchange_ts is the exchange's own event timestamp where one exists
# (e.g. Binance trade "T", Coinbase/Kraken's ISO message time, OKX/Bybit
# "ts"), kept as a *separate*, nullable field. It is None when the
# exchange genuinely doesn't supply one for that message (never silently
# backfilled with local time), and it's only added to schemas where an
# exchange-side event time is meaningful: trades, depth, funding,
# liquidations, open interest, book ticker and funding settlements. It is deliberately omitted from
# snapshots (REST/socket snapshots mostly carry no per-level exchange
# time -- Binance's REST snapshot has none at all) and from gaps/
# checksums, which are purely internal detection events with no
# exchange-side timestamp to speak of.
TRADE_SCHEMA = pa.schema([
    ("timestamp_ms", pa.int64()),
    ("exchange_ts",  pa.int64()),
    ("exchange",     pa.string()),
    ("asset",        pa.string()),
    ("trade_id",     pa.int64()),
    ("price",        pa.float64()),
    ("quantity",     pa.float64()),
    ("buyer_maker",  pa.bool_()),
    # Fills the row stands for: OKX merges the fills of one taker order at
    # one price (its `count` field); null for exchanges that send each fill.
    ("fill_count",   pa.int32()),
])

DEPTH_SCHEMA = pa.schema([
    ("timestamp_ms",    pa.int64()),
    ("exchange_ts",     pa.int64()),
    ("exchange",        pa.string()),
    ("asset",           pa.string()),
    ("side",            pa.string()),
    ("price",           pa.float64()),
    ("quantity",        pa.float64()),
    ("first_update_id", pa.int64()),
    ("last_update_id",  pa.int64()),
])

SNAPSHOT_SCHEMA = pa.schema([
    ("timestamp_ms",   pa.int64()),
    ("exchange",       pa.string()),
    ("asset",          pa.string()),
    ("side",           pa.string()),
    ("price",          pa.float64()),
    ("quantity",       pa.float64()),
    ("last_update_id", pa.int64()),
])

# Emitted by LOBStreamer's gap detector (see streamer.py) when a depth
# message's first_update_id doesn't chain from the previous last_update_id.
# Only meaningful for exchanges with real sequence numbers
# (Exchange.has_sequence_ids = True); see README for which exchanges that
# covers today.
GAP_SCHEMA = pa.schema([
    ("timestamp_ms",       pa.int64()),
    ("exchange",           pa.string()),
    ("asset",              pa.string()),
    ("expected_update_id", pa.int64()),
    ("received_update_id", pa.int64()),
    ("gap_size",           pa.int64()),
])

# Emitted when verify_checksums=True and a live-maintained book mirror's
# CRC32 disagrees with the exchange-supplied checksum. Only successful
# *mismatches* are written here (matches are not persisted, to avoid
# writing a row for every single update); see KrakenExchange in
# exchanges.py for the checksum implementation.
CHECKSUM_SCHEMA = pa.schema([
    ("timestamp_ms", pa.int64()),
    ("exchange",     pa.string()),
    ("asset",        pa.string()),
    ("expected",     pa.int64()),
    ("received",     pa.int64()),
])

# Futures/perps only: Binance Futures' markPrice stream, OKX swap's funding-rate
# channel and Bybit linear's tickers.
FUNDING_SCHEMA = pa.schema([
    ("timestamp_ms",     pa.int64()),
    ("exchange_ts",      pa.int64()),
    ("exchange",         pa.string()),
    ("asset",            pa.string()),
    ("mark_price",       pa.float64()),
    ("funding_rate",     pa.float64()),
    ("next_funding_ms",  pa.int64()),
])

# Futures/perps only. Every liquidation = a forced position closure, the
# clearest direct signal of leveraged positions getting stretched.
LIQUIDATION_SCHEMA = pa.schema([
    ("timestamp_ms", pa.int64()),
    ("exchange_ts",  pa.int64()),
    ("exchange",     pa.string()),
    ("asset",        pa.string()),
    ("side",         pa.string()),    # as sent: liquidation ORDER side on Binance/OKX (sell = long liquidated), liquidated POSITION side on Bybit (buy = long liquidated)
    ("price",        pa.float64()),
    ("quantity",     pa.float64()),
    # Added in 0.10.0; null where the exchange doesn't provide them (only
    # binance_futures' forceOrder carries these today). Older files simply
    # lack the columns -- compact() fills them with null.
    ("order_type",        pa.string()),   # e.g. LIMIT
    ("time_in_force",     pa.string()),   # e.g. IOC
    ("order_status",      pa.string()),   # X, e.g. FILLED / PARTIALLY_FILLED
    ("avg_price",         pa.float64()),  # ap, average fill price
    ("last_filled_qty",   pa.float64()),  # l
    ("filled_qty_cum",    pa.float64()),  # z, cumulative filled quantity
])

# Futures/perps only. Total outstanding leveraged exposure -- the other
# half of the stress picture alongside liquidations: open_interest is the
# fuel, liquidations are the fire.
OPEN_INTEREST_SCHEMA = pa.schema([
    ("timestamp_ms",         pa.int64()),
    ("exchange_ts",          pa.int64()),
    ("exchange",             pa.string()),
    ("asset",                pa.string()),
    ("open_interest",        pa.float64()),  # in contracts/base currency
    ("open_interest_value",  pa.float64()),  # in quote currency (e.g. USD), where the exchange provides it
])

# ── Added in 0.10.0 ────────────────────────────────────────────────────────

# Native best bid/offer stream (Binance bookTicker). Opt-in: it fires on
# every top-of-book change, so it is high volume.
BOOK_TICKER_SCHEMA = pa.schema([
    ("timestamp_ms", pa.int64()),    # local receive time
    ("exchange_ts",  pa.int64()),    # event time, where provided (futures)
    ("exchange",     pa.string()),
    ("asset",        pa.string()),
    ("update_id",    pa.int64()),    # u
    ("bid_price",    pa.float64()),
    ("bid_qty",      pa.float64()),
    ("ask_price",    pa.float64()),
    ("ask_qty",      pa.float64()),
])

# Settled funding events (one row per settlement), polled from the
# exchange's REST funding history -- distinct from the per-second
# predicted rate in `funding`.
FUNDING_SETTLEMENT_SCHEMA = pa.schema([
    ("timestamp_ms",  pa.int64()),   # local poll time
    ("exchange_ts",   pa.int64()),   # settlement (funding) time
    ("exchange",      pa.string()),
    ("asset",         pa.string()),
    ("funding_rate",  pa.float64()),
    ("mark_price",    pa.float64()),
])

# Connection lifecycle: one row per connect / disconnect of each WebSocket,
# so coverage and downtime are documented in the data itself.
CONNECTION_SCHEMA = pa.schema([
    ("timestamp_ms", pa.int64()),
    ("exchange",     pa.string()),
    ("asset",        pa.string()),   # always "ALL": one connection serves all assets
    ("feed",         pa.string()),   # "main" or "aux"
    ("event",        pa.string()),   # "connect" or "disconnect"
    ("detail",       pa.string()),   # URL on connect; reason on disconnect
])

# Maintenance announced by the exchange (opt-in, maintenance_interval).
# One row when a notice first appears and one each time it changes.
MAINTENANCE_SCHEMA = pa.schema([
    ("timestamp_ms", pa.int64()),    # when we read it
    ("exchange",     pa.string()),
    ("asset",        pa.string()),   # always "ALL"
    ("notice_id",    pa.string()),
    ("state",        pa.string()),   # as sent, or "scheduled" (Kraken); "removed" = no longer listed
    ("start_ms",     pa.int64()),
    ("end_ms",       pa.int64()),    # expected end; null if not given
    ("affects",      pa.string()),   # services, comma-separated
    ("title",        pa.string()),
    ("url",          pa.string()),
])

# Original exchange messages, exactly as received (opt-in, keep_raw=True).
RAW_SCHEMA = pa.schema([
    ("timestamp_ms", pa.int64()),    # local receive time
    ("seq",          pa.int64()),    # receive order within this process
    ("exchange",     pa.string()),
    ("asset",        pa.string()),   # always "ALL"
    ("feed",         pa.string()),   # "main" or "aux"
    ("payload",      pa.string()),   # the message text, unparsed
])
