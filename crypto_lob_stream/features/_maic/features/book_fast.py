"""Compiled (numba) order-book replay: same rules as book.replay_reference,
20-50x faster, so a whole series can be replayed in time order.

Inputs are plain numpy arrays (times in microseconds, ids with -1 for
"missing"); the book lives in numba typed dicts (price -> quantity) carried
from one call to the next, plus the time each level was last changed.

Two optional behaviours (off = identical to the reference):

* self-healing (heal_us > 0): a lost message (sequence gap) no longer makes
  the book unusable until the next snapshot. The book keeps being updated;
  photos are marked not valid for ``heal_us`` after the gap, then valid
  again. Rationale: a lost message only touches the few levels it carried,
  and levels near the mid are rewritten every few seconds.
* crossed-book repair (repair=True): a level that should have been deleted
  by a lost message ("phantom") shows up as best bid >= best ask once the
  price moves into it. At each photo, while the book is crossed, the older
  of the two best levels (by last-change time) is removed.

chain_mode says how consecutive messages link (to detect a lost one):
  0 = by previous-id (OKX) or first-id = last + 1 (Binance)  [reference rule]
  1 = final id = last + 1 (Bybit)
"""

from __future__ import annotations

import numpy as np
from numba import njit, types
from numba.typed import Dict

NONE = -1                      # "no id" / "no time" sentinel
SNAPSHOT, UPDATE = 1, 0
BID, ASK = 1, 0
# scal (int64 state vector) slots
(S_VALID, S_LAST, S_HASPREV, S_PREV_T, S_PREV_ET, S_PREV_FINAL, S_SKIP, S_SNAPS, S_GAPS, S_SNAP_T,
 S_HEAL_UNTIL, S_REPAIRS, S_HEALS) = range(13)
N_SCAL = 13


def new_side():
    return Dict.empty(key_type=types.float64, value_type=types.float64)


def new_times():
    return Dict.empty(key_type=types.float64, value_type=types.int64)


@njit(cache=True)
def _best(bids, asks):
    bb, bmin = -np.inf, np.inf
    for p in bids:
        if p > bb:
            bb = p
        if p < bmin:
            bmin = p
    ba, amax = np.inf, -np.inf
    for p in asks:
        if p < ba:
            ba = p
        if p > amax:
            amax = p
    return bb, bmin, ba, amax


# The photo only needs levels close to the mid (bands up to 25 bps), but a
# book carried forward for months collects tens of thousands of far-away
# levels (Binance BTC: ~100k per side by Aug 2025), and scanning them all every
# second made a month take hours. So photos work on a "near" copy of the book
# holding levels within WINDOW_BPS of the mid when it was last refreshed; the
# copy is refreshed whenever the mid drifts by REFRESH_BPS (so every level
# within 25 bps of the current mid is always in it). The full book is still
# kept and updated exactly; only the per-second scan is limited.
WINDOW_BPS = 100.0
REFRESH_BPS = 50.0
# fs (float64[5]) slots: window low, window high, mid at refresh, lowest bid, highest ask
F_WLO, F_WHI, F_MID0, F_BMIN, F_AMAX = range(5)
# fl (int64[3]) slots: window valid, lowest bid needs recount, highest ask needs recount
L_WIN, L_MIN_DIRTY, L_MAX_DIRTY = range(3)


@njit(cache=True)
def _refresh(bids, asks, bn, an, fs, fl):
    """Rebuild the near copy around the current mid; recount lowest bid / highest ask."""
    bb, bmin, ba, amax = _best(bids, asks)
    bn.clear()
    an.clear()
    fs[F_BMIN] = bmin
    fs[F_AMAX] = amax
    fl[L_MIN_DIRTY] = 0
    fl[L_MAX_DIRTY] = 0
    if len(bids) == 0 or len(asks) == 0:
        fl[L_WIN] = 0
        return
    mid = (bb + ba) / 2.0
    fs[F_MID0] = mid
    # always include both best levels themselves (very wide spreads, or a crossed book)
    fs[F_WLO] = min(mid * (1.0 - WINDOW_BPS / 1e4), bb, ba)
    fs[F_WHI] = max(mid * (1.0 + WINDOW_BPS / 1e4), bb, ba)
    for p, q in bids.items():
        if p >= fs[F_WLO] and p <= fs[F_WHI]:
            bn[p] = q
    for p, q in asks.items():
        if p >= fs[F_WLO] and p <= fs[F_WHI]:
            an[p] = q
    fl[L_WIN] = 1


@njit(cache=True)
def _photo(bids, asks, bids_t, asks_t, bn, an, fs, fl, bands, out_f, out_i, out_valid, out_crossed, j, scal, t,
           repair):
    """Fill row j of the photo arrays.
    out_f columns: best_bid, best_ask, mid, spread_bps, reach_bps, snapshot_age_s, then bid_k, ask_k per band.
    out_i columns: n_bid_levels, n_ask_levels."""
    anchored = scal[S_VALID] == 1
    if not anchored or len(bids) == 0 or len(asks) == 0:
        out_valid[j] = False
        return
    if fl[L_WIN] == 0 or len(bn) == 0 or len(an) == 0:
        _refresh(bids, asks, bn, an, fs, fl)
    if repair:
        while len(bn) > 0 and len(an) > 0:
            bb, x1, ba, x2 = _best(bn, an)
            if bb < ba:
                break
            tb = bids_t[bb] if bb in bids_t else NONE
            ta = asks_t[ba] if ba in asks_t else NONE
            if tb <= ta:                     # the bid is older: it is the phantom
                del bids[bb]
                del bn[bb]
                if bb in bids_t:
                    del bids_t[bb]
                if bb == fs[F_BMIN]:
                    fl[L_MIN_DIRTY] = 1
            else:
                del asks[ba]
                del an[ba]
                if ba in asks_t:
                    del asks_t[ba]
                if ba == fs[F_AMAX]:
                    fl[L_MAX_DIRTY] = 1
            scal[S_REPAIRS] += 1
            if len(bn) == 0 or len(an) == 0:
                _refresh(bids, asks, bn, an, fs, fl)
    healing = scal[S_HEAL_UNTIL] != NONE and t < scal[S_HEAL_UNTIL]
    nb, na = len(bids), len(asks)
    ok = not healing and nb > 0 and na > 0 and len(bn) > 0 and len(an) > 0
    out_valid[j] = ok
    if not ok:
        return
    bb, x1, ba, x2 = _best(bn, an)
    mid = (bb + ba) / 2.0
    if abs(mid - fs[F_MID0]) / fs[F_MID0] * 1e4 > REFRESH_BPS:
        _refresh(bids, asks, bn, an, fs, fl)
        bb, x1, ba, x2 = _best(bn, an)
        mid = (bb + ba) / 2.0
    if fl[L_MIN_DIRTY] == 1 or fl[L_MAX_DIRTY] == 1:   # the farthest level was deleted: recount
        b0, bmin, a0, amax = _best(bids, asks)
        fs[F_BMIN] = bmin
        fs[F_AMAX] = amax
        fl[L_MIN_DIRTY] = 0
        fl[L_MAX_DIRTY] = 0
    out_f[j, 0] = bb
    out_f[j, 1] = ba
    out_f[j, 2] = mid
    out_f[j, 3] = (ba - bb) / mid * 1e4
    bid_reach = (mid - fs[F_BMIN]) / mid * 1e4
    ask_reach = (fs[F_AMAX] - mid) / mid * 1e4
    out_f[j, 4] = min(bid_reach, ask_reach)
    out_f[j, 5] = (t - scal[S_SNAP_T]) / 1e6 if scal[S_SNAP_T] != NONE else np.nan
    out_crossed[j] = bb >= ba
    out_i[j, 0] = nb
    out_i[j, 1] = na
    # One pass per side over the near copy: put each level in the narrowest band
    # that holds it (same comparisons as the reference: p >= mid*(1-k/1e4) for
    # bids), then add up the buckets so band k holds everything within k bps.
    nk = bands.shape[0]
    lo = np.empty(nk)
    hi = np.empty(nk)
    for k in range(nk):
        lo[k] = mid * (1.0 - bands[k] / 1e4)
        hi[k] = mid * (1.0 + bands[k] / 1e4)
    bsum = np.zeros(nk)
    asum = np.zeros(nk)
    for p, q in bn.items():
        if p >= lo[nk - 1]:
            for k in range(nk):            # bands sorted ascending -> lo descending
                if p >= lo[k]:
                    bsum[k] += p * q
                    break
    for p, q in an.items():
        if p <= hi[nk - 1]:
            for k in range(nk):
                if p <= hi[k]:
                    asum[k] += p * q
                    break
    cb = 0.0
    ca = 0.0
    for k in range(nk):
        cb += bsum[k]
        ca += asum[k]
        out_f[j, 6 + 2 * k] = cb if bid_reach >= bands[k] else np.nan
        out_f[j, 7 + 2 * k] = ca if ask_reach >= bands[k] else np.nan


@njit(cache=True)
def replay_kernel(t, etype, side, price, qty, first, final, prevf,
                  bids, asks, bids_t, asks_t, scal, next_t, step, t_end, bands,
                  out_t, out_f, out_i, out_valid, out_crossed, heal_us, repair, chain_mode, bn, an, fs, fl):
    """Apply rows in file order, taking a photo at each sample time.

    scal (int64[N_SCAL]) carries the state between calls (see the S_* slots).
    Returns (number of photos written, next sample time).
    """
    j = 0
    n = t.shape[0]
    for i in range(n):
        ti = t[i]
        while next_t <= ti and next_t < t_end:          # photo uses rows strictly before next_t
            out_t[j] = next_t
            _photo(bids, asks, bids_t, asks_t, bn, an, fs, fl, bands, out_f, out_i, out_valid, out_crossed, j, scal, next_t,
                   repair)
            j += 1
            next_t += step
        same = scal[S_HASPREV] == 1 and scal[S_PREV_T] == ti and scal[S_PREV_ET] == etype[i] \
            and scal[S_PREV_FINAL] == final[i]
        if not same:                                    # first row of a new message
            scal[S_SKIP] = 0
            if etype[i] == SNAPSHOT:
                bids.clear()
                asks.clear()
                bids_t.clear()
                asks_t.clear()
                bn.clear()
                an.clear()
                fl[L_WIN] = 0
                scal[S_SNAPS] += 1
                scal[S_VALID] = 1
                scal[S_SNAP_T] = ti
                scal[S_HEAL_UNTIL] = NONE
            else:
                last = scal[S_LAST]
                if final[i] != NONE and last != NONE and final[i] <= last:
                    scal[S_SKIP] = 1                    # stale update already covered by the snapshot
                elif scal[S_VALID] == 1 and last != NONE:
                    if chain_mode == 1:
                        gap = final[i] != NONE and final[i] != last + 1
                    else:
                        gap = (prevf[i] != NONE and prevf[i] != last) or \
                              (prevf[i] == NONE and first[i] != NONE and first[i] > last + 1)
                    if gap:
                        scal[S_GAPS] += 1
                        if heal_us > 0:                 # keep the book, distrust it for a while
                            scal[S_HEAL_UNTIL] = ti + heal_us
                            scal[S_HEALS] += 1
                        else:
                            scal[S_VALID] = 0
            if final[i] != NONE and scal[S_SKIP] == 0:
                scal[S_LAST] = final[i]
            scal[S_HASPREV] = 1
            scal[S_PREV_T] = ti
            scal[S_PREV_ET] = etype[i]
            scal[S_PREV_FINAL] = final[i]
        if scal[S_SKIP] == 1:
            continue
        p = price[i]
        inwin = fl[L_WIN] == 1 and p >= fs[F_WLO] and p <= fs[F_WHI]
        if side[i] == BID:
            if qty[i] == 0.0:
                if p in bids:
                    del bids[p]
                    if p == fs[F_BMIN]:
                        fl[L_MIN_DIRTY] = 1
                if p in bids_t:
                    del bids_t[p]
                if inwin and p in bn:
                    del bn[p]
            else:
                if p < fs[F_BMIN] or len(bids) == 0:
                    fs[F_BMIN] = p
                bids[p] = qty[i]
                bids_t[p] = ti
                if inwin:
                    bn[p] = qty[i]
                elif fl[L_WIN] == 1 and p > fs[F_WHI]:
                    fl[L_WIN] = 0              # a bid above the window (crossed book): refresh at next photo
        else:
            if qty[i] == 0.0:
                if p in asks:
                    del asks[p]
                    if p == fs[F_AMAX]:
                        fl[L_MAX_DIRTY] = 1
                if p in asks_t:
                    del asks_t[p]
                if inwin and p in an:
                    del an[p]
            else:
                if p > fs[F_AMAX] or len(asks) == 0:
                    fs[F_AMAX] = p
                asks[p] = qty[i]
                asks_t[p] = ti
                if inwin:
                    an[p] = qty[i]
                elif fl[L_WIN] == 1 and p < fs[F_WLO]:
                    fl[L_WIN] = 0              # an ask below the window (crossed book): refresh at next photo
    while next_t < t_end:
        out_t[j] = next_t
        _photo(bids, asks, bids_t, asks_t, bn, an, fs, fl, bands, out_f, out_i, out_valid, out_crossed, j, scal, next_t,
                   repair)
        j += 1
        next_t += step
    return j, next_t
