"""What each exchange's data needs before features can be built from it.

A series is named ``{exchange}.{SYMBOL}`` with the symbol written without
separators: ``binance.BTCUSDT``, ``okx_swap.BTCUSDT``, ``coinbase.BTCUSD``,
``kraken.BTCUSD``. ``canonical_series`` accepts the exchange's own spelling too
(``kraken.BTC/USD``, ``okx_swap.BTC-USDT-SWAP``).

How the exchanges differ:

  exchange         update ids            quantity    book depth
  binance          first/last            base        every level
  binance_futures  previous last/last    base        every level
  bybit(_linear)   +1 per message        base        50 per side
  okx              previous last/last    base        400 per side
  okx_swap         previous last/last    CONTRACTS   400 per side
  coinbase         none                  base        every level
  kraken           none                  base        25 per side, and levels that
                                                     fall out of the 25 are NOT announced
"""

from __future__ import annotations

from pathlib import Path

SPOT_PAPER = ("binance", "bybit", "okx")            # the MAIC study's venues: output must not change
PERPS = ("binance_futures", "bybit_linear", "okx_swap")
NO_IDS = ("coinbase", "kraken")                     # no sequence ids: a lost message can't be seen in the data
FEATURE_VENUES = SPOT_PAPER + PERPS + NO_IDS
KRAKEN_DEPTH = 25                                   # depth the recorder subscribes to

# OKX perpetuals: coins per contract (the instrument's ctVal). Checked against
# the captured open interest (which OKX sends in contracts and in USD) on export.
OKX_CONTRACT_SIZE = {"BTCUSDT": 0.01, "ETHUSDT": 0.1, "SOLUSDT": 1.0, "XRPUSDT": 100.0, "DOGEUSDT": 1000.0}


def raw_id(venue: str) -> str:
    """Folder name under raw/: the study's spot venues keep their '_spot' names."""
    return f"{venue}_spot" if venue in SPOT_PAPER else venue


def split_series(series: str) -> tuple[str, str]:
    venue, _, symbol = series.partition(".")
    venue = venue.lower()
    if venue not in FEATURE_VENUES or not symbol:
        raise ValueError(f"{series!r}: expected EXCHANGE.SYMBOL with one of {', '.join(FEATURE_VENUES)}")
    return venue, symbol.upper()


def canonical_series(series: str) -> str:
    """'kraken.BTC/USD' -> 'kraken.BTCUSD'; 'okx_swap.BTC-USDT-SWAP' -> 'okx_swap.BTCUSDT'.
    The study's spot venues are returned as given."""
    venue, symbol = split_series(series)
    if venue in SPOT_PAPER:
        return f"{venue}.{symbol}"
    if venue == "okx_swap" and symbol.endswith("-SWAP"):
        symbol = symbol[:-len("-SWAP")]
    return f"{venue}.{symbol.replace('-', '').replace('/', '')}"


def native_symbol(venue: str, symbol: str) -> str:
    """The exchange's own symbol, which is also its folder name in a capture
    (Kraken's 'BTC/USD' is two nested folders)."""
    from .exchanges import get_exchange
    return get_exchange(venue).normalize_symbol(symbol)


def find_series(src: str | Path) -> list[str]:
    """Every series with a depth folder in a capture, e.g. ['binance.BTCUSDT', 'kraken.BTCUSD']."""
    root, out = Path(src) / "depth", set()
    for venue in FEATURE_VENUES:
        for p in (root / venue).rglob("*.parquet"):
            asset = p.parent.relative_to(root / venue).as_posix()
            if asset != ".":
                out.add(canonical_series(f"{venue}.{asset.replace('-', '').replace('/', '') if venue == 'okx' else asset}"))
    return sorted(out, key=lambda s: (FEATURE_VENUES.index(s.partition(".")[0]), s))


def expand_series(series: list[str], src: str | Path | None) -> list[str]:
    """Replace 'all' and bare exchange names with the series found in ``src``."""
    out: list[str] = []
    for s in series:
        if "." in s:
            found = [canonical_series(s)]
        else:
            if s.lower() != "all" and s.lower() not in FEATURE_VENUES:
                raise ValueError(f"{s!r}: expected EXCHANGE.SYMBOL, an exchange name, or 'all'")
            if src is None:
                raise ValueError(f"{s!r} needs a capture folder (--src) to look in; name the series instead")
            found = [f for f in find_series(src) if s.lower() in ("all", f.partition(".")[0])]
            if not found:
                raise ValueError(f"no {s} series found under {src}/depth")
        out += [f for f in found if f not in out]
    return out


def contract_size(symbol: str, usd_per_contract: float | None, price: float | None,
                  override: float | None = None) -> float:
    """Coins per OKX contract.

    ``usd_per_contract`` (open interest in USD / in contracts) divided by the
    price gives the size independently of the table. A table value that
    disagrees is an error, not a warning: every quantity would be wrong. For a
    coin not in the table the measured size is used when it is within 5% of a
    power of ten (OKX's sizes are); otherwise the caller must say."""
    import math
    measured = usd_per_contract / price if usd_per_contract and price else None
    known = override if override is not None else OKX_CONTRACT_SIZE.get(symbol)
    if known is not None:
        if known <= 0:
            raise ValueError(f"okx_swap.{symbol}: contract size must be positive")
        if measured is not None and abs(measured / known - 1) > 0.05:
            raise ValueError(f"okx_swap.{symbol}: contract size {known:g} does not fit the captured open "
                             f"interest, which implies about {measured:.4g} coins per contract")
        return float(known)
    if measured is not None:
        p10 = 10.0 ** round(math.log10(measured))
        if abs(measured / p10 - 1) <= 0.05:
            return p10
    raise ValueError(f"okx_swap.{symbol}: contract size unknown; pass contract_sizes={{'okx_swap.{symbol}': SIZE}} "
                     f"(CLI: --contract-size okx_swap.{symbol}=SIZE), the instrument's ctVal on OKX")
