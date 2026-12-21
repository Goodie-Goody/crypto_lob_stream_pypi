# Features and stress events

[Back to the README](https://github.com/Goodie-Goody/crypto_lob_stream_pypi#readme)

From 0.11.0 the package builds research-grade features from your captures: one row per minute per series, with order-book depth within 2, 5 and 10 bps, spread, imbalance, realised volatility, order-flow imbalance, trade counts and sizes over 1, 5 and 15 minutes, and quality columns (`qc_*`) saying how far each minute's book can be trusted. It also finds liquidity-stress events: minutes where 2-bp depth falls below its own past-week 1st percentile for at least 2 minutes.

```bash
pip install "crypto-lob-stream[features]"
crypto-lob-stream features --src ./data --out ./work \
    --series binance.BTCUSDT bybit.ETHUSDT okx.SOLUSDT --start 2026-12-01 --end 2026-12-13 --events
```

This writes `work/features/{series}/{YYYY-MM}.parquet`, and with `--events`, `work/events/{series}.parquet` and `work/labels/{series}.parquet`. In Python:

```python
from datetime import date
from crypto_lob_stream.export import run_export
from crypto_lob_stream.features import build_features, read_features, stress_events

run_export("./data", "./work", ["binance.BTCUSDT"], date(2026, 11, 30), date(2026, 12, 13))
build_features("./work", "./work", ["binance.BTCUSDT"], date(2026, 12, 1), date(2026, 12, 13))
feats = read_features("./work", "binance.BTCUSDT")
labels, events = stress_events(feats)
```

Export one day before your first day: rolling windows and the book warm up on it (the CLI does this for you). Books are rebuilt month by month, each month starting from the book the previous one ended with, so a re-run skips finished months. Stress events need at least 3 days of history, and 7 to match the paper's past-week line.

## Every exchange, any coin

From 0.12.0 features work for all eight feeds: `binance`, `bybit`, `okx`, `coinbase`, `kraken`, `binance_futures`, `bybit_linear` and `okx_swap`. Write symbols without separators (`coinbase.BTCUSD`, `kraken.BTCUSD`, `okx_swap.BTCUSDT`), or give an exchange name, or `all`, to build every series found in `--src`:

```bash
crypto-lob-stream features --src ./data --out ./work --series all --start 2026-12-13 --end 2026-12-15
```

The same code computes the same columns everywhere, so a column means the same thing on each exchange. What differs is handled before it:

| Exchange | What is handled |
|---|---|
| `okx_swap` | Quantities are sent in contracts and converted to coins. The contract size is checked against OKX's own open interest (sent in contracts and in USD), and a mismatch is an error. For a coin the package doesn't know, the size is measured from open interest, or given with `--contract-size okx_swap.SYMBOL=SIZE` |
| `binance_futures` | Messages are chained by previous id, allowing for the normal overlap after a REST snapshot. Rows in the trade stream with zero price and size, which are not trades, are dropped |
| `kraken` | Levels pushed out of the recorded depth are removed from the book (Kraken doesn't announce them) |
| `coinbase`, `kraken` | There are no sequence ids, so a disconnect can't be seen in the updates. It is recognised from the silence before a fresh snapshot (3+ s), or any silence of a minute or more |

Every series also has `qc_book_outage_s`, the seconds of the minute lost to such an outage. It is for checking data quality, **not a model input**: an outage is only known afterwards (from how long the silence lasted, or the snapshot after it), so this column uses data from after the minute. Book numbers are blanked only from the moment the outage was known at the time, once the silence had lasted a minute; before that they keep the last book, as a live system would see it. Outside the three study venues those seconds give no book numbers; the study's own columns keep MAIC's rules. Trade columns are not blanked for outages shorter than an hour, so check it before reading a zero-trade minute as calm.

**Some books are shallow.** A depth band is left empty when the recorded levels don't reach it (see `qc_book_depth_2bps_coverage`). On 13 Dec 2026, BTC depth within 2 bps could be measured in 74% of seconds on Kraken (25 levels) and in under 1% on Bybit perpetuals (50 levels, one price tick apart), and in all of them on Binance, OKX and Coinbase. Stress events use 2-bp depth, so they are not usable for `bybit_linear.BTCUSDT`. From 0.12.0 the recorder takes 100 levels on Kraken and 200 on Bybit perpetuals, which should reach 2 bps; older captures stay shallow, and the package tells which is which from each snapshot. The columns built from the best 1, 5 and 10 levels work everywhere.

**Perpetuals** also get, per minute:

| Column | Meaning |
|---|---|
| `funding_rate`, `mark_price`, `mark_dev_bps` | latest predicted funding rate and mark price, and the mark's distance from the last trade (OKX sends no mark price) |
| `oi_base`, `oi_quote`, `oi_chg_{w}s` | open interest in coins and in quote currency, and its log change over each window |
| `liq_long_quote`, `liq_short_quote`, `liq_long_n`, `liq_short_n` | value and number of long and short **positions** liquidated. The exchanges' `side` fields mean different things; this is already resolved |
| `liq_long_quote_{w}s`, `liq_short_quote_{w}s`, `liq_share_{w}s` | the same over each window, and liquidated value as a share of traded value |
| `qc_funding_age_s`, `qc_oi_age_s`, `qc_liq_known` | age of the values used (empty after an hour), and whether the feed was alive, so that zero liquidations means none happened |

Binance sends at most one liquidation per symbol per second, so its liquidation totals are a lower bound.

## More columns (0.12.0)

After MAIC's columns, every exchange gets these. `{w}` is 60, 300 and 900; "quote" is USDT or USD. `--no-extra` (or `extra=False`) leaves them out.

| Columns | Meaning |
|---|---|
| `ofi_book_l1_quote`, `_l5_`, `_l10_`; `ofi_book_l{1,5,10}_{w}s` | **Order-book** order-flow imbalance ([Cont, Kukanov & Stoikov](https://arxiv.org/abs/1011.6402)) over the best 1, 5 and 10 levels: per minute, and per window divided by the average size of those levels |
| `bid_added_quote`, `bid_removed_quote`, `ask_added_quote`, `ask_removed_quote` | size added to and removed from the best 10 levels. Removed means cancelled **or** traded; the feeds don't say which |
| `imb_l{1,5,10}_{mean,last}`, `microprice_dev_bps_{mean,last}` | bid/ask size imbalance, and the size-weighted price against the mid |
| `{bid,ask}_depth_{2,5,10}bps_{mean,min}` | each side of `book_depth_*` |
| `slip_{buy,sell}_{10,100,500}k_bps_{mean,max}` | cost against the mid of a market order of 10k, 100k or 500k. Empty when the recorded book wasn't deep enough (`qc_slip_{n}k_coverage`), which is common for 500k on Bybit spot (50 levels) and on captures from before 0.12.0 of Kraken (25) and Bybit perpetuals (50) |
| `eff_spread_bps`, `eff_spread_bps_{w}s` | what traders paid: twice the distance of each trade from the mid just before it, weighted by value |
| `mid_open`, `mid_high`, `mid_low`, `mid_ret_{w}s` | mid price within the minute, and its log change |
| `jump_share_{300,900}s` | share of price variance that came in jumps (bipower variation on 10-second returns) |
| `trade_gap_cv_{w}s` | burstiness of trading: about 1 when trades arrive at random, higher in bursts |
| `book_age_s` | seconds since the last order-book message before the minute ended. Known at the time, so unlike `qc_book_outage_s` a model may use it to see a feed going quiet |

**Two different OFIs.** MAIC's `OFI_{w}s` is the imbalance of *trades*. `ofi_book_*` is the imbalance of changes in the *order book*, which is what most papers call OFI.

Exchanges send book updates in batches (Binance every 100 ms), so changes that cancel out within a batch can't be seen. Compare `added`, `removed` and `ofi_book_*` across exchanges with that in mind.

The same batching affects `eff_spread_bps`. The mid "just before" a trade can be up to a batch old, so when the quoted spread is a single tick (BTC), most of this column is the price move since the last book update and it comes out far above `book_spread_bps_*` (0.25 against 0.002 bps on Binance BTC on 13 Dec 2026). Read it as how far trades ran from the last known mid, not as a fee-like cost.

Sums over a minute are empty when the book was valid for under 90% of it.

**Checked on real data:** BTC on all eight feeds, 13 Dec 2026. Books were valid and never crossed, the median mid was within 0.011 bps of the last trade, minute returns correlated 0.98 to 0.99 with Binance spot, and OKX's contract size matched its open interest.

`tools/check_all_venues.py` builds every series in a real capture and reports whether each book, price and open-interest figure holds up.

**Where the code comes from.** This is the feature pipeline of the MAIC liquidity-stress study ([github.com/Goodie-Goody/maic](https://github.com/Goodie-Goody/maic)), copied unchanged into `crypto_lob_stream/features/_maic` with only its import paths rewritten. A test (`tests/test_features_golden.py`) checks that the package's features equal, column for column, those MAIC itself builds from the same capture. On 8–13 Dec 2026, features built from our own capture matched those built from an independent archive (CryptoHFTData) for nine series: 2-bp depth rank correlation 0.999, median difference 0, and every stress event matched within two minutes. Trade counts agreed (rank correlation ≥ 0.99) except on OKX ETH and SOL, where OKX's merged fills (see `fill_count`) lower the count.

## Exporting only

`crypto-lob-stream export` (needs `[export]`) stops after the first step: hourly order-book and trade files in the raw layout MAIC and CryptoHFTData use, `DEST/raw/{binance_spot|bybit_spot|okx_spot}/{orderbook|trades}/{SYMBOL}/{YYYY-MM-DD}/{HH}.parquet`; the other exchanges use their own name as the folder, and perpetuals add daily `funding/`, `open_interest/` and `liquidations/` files. It reads flush files (`YYYY-MM-DD-HHMMSS.parquet`) and compacted daily files (`YYYY-MM-DD.parquet`, as in the Hugging Face dataset). Event times are the exchange's own (`exchange_ts`); rows keep receive order, with snapshots first on a tie.
