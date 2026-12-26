# Second recording: pass rules (fixed 25 Dec 2026, before any data is downloaded)

For issues #23 (perpetuals) and #24 (Coinbase and Kraken). These rules are written and committed
before either recording is downloaded for these days; they don't change after the results are seen.
They follow the spot comparison of 8-13 Dec 2026 (maic, `docs/results/FRESH_DAYS_DESIGN.md`, part B),
which used the same depth and trade rules.

## What is compared

| Issue | Markets | Second recording | Window (UTC) |
|---|---|---|---|
| #23 | Binance and Bybit perpetuals, BTC, ETH, SOL | CryptoHFTData | 18 Dec 00:00 to 24 Dec 00:00 2026 (6 days) |
| #23 | OKX perpetuals, BTC, ETH, SOL | Tardis.dev's free first-of-month data | 1 Jan 2027, then the 1st of each month |
| #24 | Kraken, BTC, ETH, SOL | CryptoHFTData | the same 6 days |
| #24 | Coinbase, BTC, ETH, SOL | Tardis.dev's free first-of-month data | 1 Jan 2027, then the 1st of each month |

18 Dec is the first full day after Bybit's depth and funding fix and Kraken's move to 100 levels
(both 17 Dec). Tardis.dev makes the first day of each month free for every exchange and data type, so
OKX perpetuals and Coinbase are compared on 1 January 2027 first, then on the 1st of each month after
it. Each new day is added to that series' result, and the cards say how many days it rests on. Our
recorder isn't updated or restarted on those days. (The trial's own window, 1-10 Nov 2026, falls in a
stretch with no data of ours, 31 Oct to 6 Dec, and can't be moved.)

**Before computing anything:** list every known incident in our recording in the window (restarts,
deploys, outages) from `coverage` and `connections`, and add the list here.

## How

Both recordings go through the same book rebuild and per-minute features (crypto-lob-stream's own),
so only the raw data differs. Checking the feature code itself is #25, with separate code.

A minute is **known** in a source if its book is valid for at least 90% of the minute, the same rule
for both. Every comparison uses the minutes known in both; the share known in only one source is
reported both ways, with the incidents above marked.

Units are made the same before comparing: OKX perpetual sizes from contracts to coins with the
contract value of the day, and liquidation sides to "the side of the position closed".

## Rules (per series, over the minutes known in both)

Each rule has two levels, both fixed here: **close**, which a faithful recording of the same public
messages should meet, and **sound**, the level the spot comparison used or its equivalent. A rule
passes at the highest level it meets.

| | Compared | Close | Sound |
|---|---|---|---|
| R1 | 2-bp depth per minute | Spearman ≥ 0.99 and median absolute relative difference ≤ 1% | Spearman ≥ 0.95 and ≤ 5% (spot B1) |
| R2 | Trades, matched by the exchange's trade id, same price, size and side | ≥ 99.9% of each source's trades are in the other | ≥ 99% |
| R3 | Trade count and traded size per minute, by exchange time | count Spearman ≥ 0.999; size median absolute relative difference ≤ 0.1% | count ≥ 0.99 (spot B2); size ≤ 1% |
| R4 | Median quoted spread per minute | the same on ≥ 95% of minutes, within 1 tick on ≥ 99% | within 1 tick on ≥ 95% |
| R5 | Funding rate (perpetuals) | each published rate within 1e-8 of the other's at the same time, and every settlement in both | the same, allowing one missed settlement per series |
| R6 | Open interest (perpetuals), last value per minute | Spearman ≥ 0.995 and median absolute relative difference ≤ 0.1% | Spearman ≥ 0.99 and ≤ 0.5% |
| R7 | Liquidations (perpetuals), same side, price and size | ≥ 98% of each source's in the other, within ±1 s | ≥ 90%, within ±2 s |

The spot comparison met its depth rule with room to spare (Spearman ≥ 0.999, median difference 0),
which is why "close" asks five times more. Trades are matched one by one where both sources carry the
exchange's trade id; where one doesn't, R2 is skipped and the cards say so. R3 counts by the exchange's
own time, not by when each source received a trade: OKX spot's trade counts per minute agreed with a
Spearman of only 0.93 to 0.99, and a likely cause is trades near a minute boundary that each source
received at slightly different times, which the exchange's time doesn't depend on. R4 is in ticks because spreads sit on one tick most of the time, where a rank correlation says
little. R6 allows more than R3 because open interest is polled, so the two sources sample it at slightly
different times. R7 allows misses because exchanges send liquidations in batches and can drop some under
load, for both sources alike. A rule whose data one source doesn't have is skipped, and the cards say so.

## Verdict

Each series gets one of four verdicts, from the rules that apply to it:

* **agrees closely**: every rule passes at "close"
* **agrees**: every rule passes, at "sound" or better
* **partly**: at least one rule passes, but not all
* **disagrees**: no rule passes

Every measured value is published next to its verdict, so a near miss can be seen as near and a wide one
as wide. A rule that fails on timing rather than on missing or wrong data still counts as failed.

The result goes on both dataset cards, whatever it is, with this page, the window and the incidents. Nothing is tuned to make them agree. A disagreement is investigated and
explained on the cards; if it shows a bug, the bug gets its own issue and fix.

Only the comparison numbers are published. Neither CryptoHFTData's nor Tardis.dev's data is shared,
and the downloads and runs happen on Goody's laptop.
