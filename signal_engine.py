#!/usr/bin/env python3
"""AURELION v1.1.0 - institutional gold signal engine (SMC/ICT, SCALP + INTRADAY).

Single automatic pass: load state -> validate instrument/data -> monitor open
signals -> analyze -> send -> stats -> daily summary -> atomic save -> exit.
"""
from __future__ import annotations

import bisect
import hashlib
import html
import json
import logging
import math
import os
import random
import shutil
import sys
import time
import traceback
from collections import Counter
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Optional

import requests

# ============================================================================
# CONSTANTS
# ============================================================================
ENGINE_NAME = "AURELION"
ENGINE_VERSION = "1.1.0"
SCHEMA_VERSION = 1
STATE_FILE = "state.json"
CANDLE_FILE = "candle_cache.json"

HL_URL = "https://api.hyperliquid.xyz/info"
DEX = "xyz"
COIN = "xyz:GOLD"
MANILA = timezone(timedelta(hours=8))

MIN = 60_000
HOUR = 3_600_000
DAY = 86_400_000
TF_MS = {"5m": 5 * MIN, "15m": 15 * MIN, "1h": HOUR, "4h": 4 * HOUR}
TFS = ("5m", "15m", "1h", "4h")
CACHE_LEN = {"5m": 900, "15m": 700, "1h": 600, "4h": 400}
MIN_ROWS = 250
OVERLAP = 3
STALE_TOL = {"5m": 4, "15m": 3, "1h": 3, "4h": 3}
GAP_WINDOW = {"5m": 120, "15m": 100, "1h": 80, "4h": 60}
GAP_MAX = {"5m": 8, "15m": 6, "1h": 4, "4h": 3}
MAX_CANDLE_RANGE = 0.08
PRICE_DIVERGENCE = 0.02

# Cost model (assumptions, see report): per-side fee as fraction of price, spread floor/fallback.
FEE_PER_SIDE = 0.0003
MIN_SPREAD_PCT = 0.00003
FALLBACK_SPREAD_PCT = 0.0001
MIN_NET_RR = 1.7

SWEEP_MIN_DEPTH = 0.05
SWEEP_MAX_DEPTH = 3.0
STRUCT_MAX_AGE = 60
EQ_MAX_SEP = 80
POI_TAP_TOL = 0.5
ZONE_DISP = 1.0
MTF_MAX_POS = 0.75

MAX_OPEN_TOTAL = 3
DAILY_R_LIMIT = -3.0
CONSEC_LOSS_LIMIT = 3
CONSEC_PAUSE_MS = 6 * HOUR
BREAKER_WINDOW = 12
BREAKER_MIN_N = 8
BREAKER_NET_R = -5.0
BREAKER_PAUSE_MS = 24 * HOUR
NOTIFY_TTL_MS = 20 * MIN
DUP_WINDOW_MS = 4 * HOUR
USED_EVENT_TTL_MS = 7 * DAY
ALERT_MIN_GAP_MS = 3 * HOUR
SILENCE_ALERT_MS = 48 * HOUR
SILENCE_GAP_MS = 12 * HOUR

# v1.1.0 execution tuning
ENTRY_NEAR_ATR = {"SCALP": 0.30, "INTRADAY": 0.35}   # limit sits up to this far above the zone edge (never above market)
SL_FLUSH_ATR = {"SCALP": 0.55, "INTRADAY": 0.65}     # minimum stop buffer beyond structure (liquidity-flush room)
SL_SPREAD_MULT = 3.0                                 # ...and at least this many spreads
SL_LEVEL_CLEAR = 0.20                                # stop sits this many ATR beyond a nearby liquidity pool / round number
ROUND_STEP = 10.0                                    # gold round-number grid where stops cluster
SUMMARY_HOUR_UTC = 21
CALIB_MIN_N = 20
CALIB_BAND = 6
LEARN_MIN_N = 15
LEARN_LOG_MAX = 1000
ADJ_KEY_MIN, ADJ_KEY_MAX = -2, 4
ADJ_TOTAL_MIN, ADJ_TOTAL_MAX = -3, 8

REGIME_TIGHT = {
    "TREND_BULL": 0, "TREND_BEAR": 0, "VOL_EXPANSION": 2, "REVERSAL": 2,
    "VOL_CONTRACTION": 3, "RANGE": 4, "CONSOLIDATION": 4,
}
CHOPPY = {"RANGE", "CONSOLIDATION", "VOL_CONTRACTION"}

log = logging.getLogger("aurelion")


@dataclass(frozen=True)
class Profile:
    name: str
    htf: str
    mtf: str
    ltf: str
    n_ltf: int
    n_mtf: int
    n_htf: int
    min_score: int
    disp_mult: float
    lookback: int
    max_mss_delay: int
    max_setup_age: int
    max_entry_dist: float
    sl_buffer: float
    min_risk: float
    max_risk: float
    tp_cap: float
    tp_buffer: float
    zone_max: float
    pending_expiry_ms: int
    max_hold_ms: int
    loss_cooldown_ms: int
    signal_gap_ms: int
    max_open: int


PROFILES = {
    "SCALP": Profile("SCALP", "1h", "15m", "5m", 2, 3, 3, 62, 0.9, 220, 16, 36, 1.8,
                     0.30, 0.8, 5.0, 6.0, 0.15, 1.5, 90 * MIN, 6 * HOUR, 45 * MIN, 20 * MIN, 2),
    "INTRADAY": Profile("INTRADAY", "4h", "1h", "15m", 2, 3, 3, 60, 0.9, 180, 14, 30, 2.2,
                        0.30, 0.8, 5.5, 6.5, 0.15, 1.5, 6 * HOUR, 48 * HOUR, 3 * HOUR, 60 * MIN, 2),
}


# ============================================================================
# TIME / SESSION HELPERS
# ============================================================================
def utc_dt(ms: int) -> datetime:
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc)


def manila_str(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000, tz=MANILA).strftime("%Y-%m-%d %H:%M")


def utc_date(ms: int) -> str:
    return utc_dt(ms).strftime("%Y-%m-%d")


def market_closed(ms: int) -> bool:
    dt = utc_dt(ms)
    wd, h = dt.weekday(), dt.hour
    if wd == 5:
        return True
    if wd == 4 and h >= 21:
        return True
    if wd == 6 and h < 23:
        return True
    return h in (21, 22)


def entry_blocked(ms: int) -> bool:
    dt = utc_dt(ms)
    return market_closed(ms) or (dt.weekday() == 4 and dt.hour >= 19)


def session_of(ms: int) -> str:
    h = utc_dt(ms).hour
    if h < 7:
        return "ASIAN"
    if h < 12:
        return "LONDON"
    if h < 21:
        return "NEWYORK"
    return "OFF"


def next_close_start(ms: int) -> int:
    day0 = (ms // DAY) * DAY
    t = day0 + 21 * HOUR
    return t if t > ms else t + DAY


def esc(x: Any) -> str:
    return html.escape(str(x), quote=False)


# ============================================================================
# SERIES + INDICATORS
# ============================================================================
class Series:
    __slots__ = ("tf", "iv", "t", "o", "h", "l", "c", "v", "n")

    def __init__(self, tf: str, rows: list):
        self.tf = tf
        self.iv = TF_MS[tf]
        self.t = [int(r[0]) for r in rows]
        self.o = [float(r[1]) for r in rows]
        self.h = [float(r[2]) for r in rows]
        self.l = [float(r[3]) for r in rows]
        self.c = [float(r[4]) for r in rows]
        self.v = [float(r[5]) for r in rows]
        self.n = len(rows)

    def close_ts(self, i: int) -> int:
        return self.t[i] + self.iv

    def mirror(self) -> "Series":
        m = Series.__new__(Series)
        m.tf, m.iv, m.t, m.v, m.n = self.tf, self.iv, self.t, self.v, self.n
        m.o = [-x for x in self.o]
        m.h = [-x for x in self.l]
        m.l = [-x for x in self.h]
        m.c = [-x for x in self.c]
        return m


def ema(vals: list, p: int) -> list:
    out: list = [None] * len(vals)
    if len(vals) < p:
        return out
    k = 2.0 / (p + 1)
    s = sum(vals[:p]) / p
    out[p - 1] = s
    for i in range(p, len(vals)):
        s = vals[i] * k + s * (1 - k)
        out[i] = s
    return out


def wilder_atr(h: list, l: list, c: list, p: int = 14) -> list:
    n = len(c)
    out: list = [None] * n
    if n <= p:
        return out
    tr = [0.0] * n
    tr[0] = h[0] - l[0]
    for i in range(1, n):
        tr[i] = max(h[i] - l[i], abs(h[i] - c[i - 1]), abs(l[i] - c[i - 1]))
    a = sum(tr[1:p + 1]) / p
    out[p] = a
    for i in range(p + 1, n):
        a = (a * (p - 1) + tr[i]) / p
        out[i] = a
    return out


def rsi_series(c: list, p: int = 14) -> list:
    n = len(c)
    out: list = [None] * n
    if n <= p:
        return out
    g = ls = 0.0
    for i in range(1, p + 1):
        d = c[i] - c[i - 1]
        g += max(d, 0.0)
        ls += max(-d, 0.0)
    ag, al = g / p, ls / p
    out[p] = 100.0 if al == 0 else 100.0 - 100.0 / (1 + ag / al)
    for i in range(p + 1, n):
        d = c[i] - c[i - 1]
        ag = (ag * (p - 1) + max(d, 0.0)) / p
        al = (al * (p - 1) + max(-d, 0.0)) / p
        out[i] = 100.0 if al == 0 else 100.0 - 100.0 / (1 + ag / al)
    return out


def adx_series(h: list, l: list, c: list, p: int = 14) -> list:
    n = len(c)
    out: list = [None] * n
    if n < 2 * p + 1:
        return out
    pdm, mdm, tr = [0.0] * n, [0.0] * n, [0.0] * n
    for i in range(1, n):
        up, dn = h[i] - h[i - 1], l[i - 1] - l[i]
        pdm[i] = up if (up > dn and up > 0) else 0.0
        mdm[i] = dn if (dn > up and dn > 0) else 0.0
        tr[i] = max(h[i] - l[i], abs(h[i] - c[i - 1]), abs(l[i] - c[i - 1]))
    st, sp, sm = sum(tr[1:p + 1]), sum(pdm[1:p + 1]), sum(mdm[1:p + 1])

    def dxv() -> float:
        if st <= 0:
            return 0.0
        pdi, mdi = 100 * sp / st, 100 * sm / st
        s = pdi + mdi
        return 100 * abs(pdi - mdi) / s if s > 0 else 0.0

    dx: list = [None] * n
    dx[p] = dxv()
    for i in range(p + 1, n):
        st = st - st / p + tr[i]
        sp = sp - sp / p + pdm[i]
        sm = sm - sm / p + mdm[i]
        dx[i] = dxv()
    a = sum(dx[p:2 * p]) / p
    out[2 * p - 1] = a
    for i in range(2 * p, n):
        a = (a * (p - 1) + dx[i]) / p
        out[i] = a
    return out


def vwap_series(s: Series) -> list:
    out: list = [None] * s.n
    day, pv, vv = None, 0.0, 0.0
    for i in range(s.n):
        d = s.t[i] // DAY
        if d != day:
            day, pv, vv = d, 0.0, 0.0
        tp = (s.h[i] + s.l[i] + s.c[i]) / 3.0
        pv += tp * s.v[i]
        vv += s.v[i]
        out[i] = pv / vv if vv > 0 else None
    return out


def rel_volume(v: list, i: int, p: int = 20) -> Optional[float]:
    if i < p or i >= len(v):
        return None
    avg = sum(v[i - p:i]) / p
    return v[i] / avg if avg > 0 else None


def volume_reliable(v: list) -> bool:
    w = v[-60:]
    if len(w) < 30:
        return False
    zeros = sum(1 for x in w if x <= 0) / len(w)
    return zeros <= 0.2 and max(w) > min(w)


class Ind:
    def __init__(self, s: Series):
        self.ema21 = ema(s.c, 21)
        self.ema50 = ema(s.c, 50)
        self.ema200 = ema(s.c, 200)
        self.atr = wilder_atr(s.h, s.l, s.c, 14)
        self.adx = adx_series(s.h, s.l, s.c, 14)
        self.rsi = rsi_series(s.c, 14)
        self.vol_ok = volume_reliable(s.v)
        self.vwap = vwap_series(s) if self.vol_ok else [None] * s.n


# ============================================================================
# STRUCTURE: swings, events, zones
# ============================================================================
@dataclass
class Swing:
    idx: int
    kind: str
    price: float
    conf: int


@dataclass
class Ev:
    idx: int
    dir: int
    kind: str
    level: float


@dataclass
class Zone:
    kind: str
    dir: int
    lo: float
    hi: float
    idx: int
    tf: str
    mid_idx: int = -1

    def ident(self) -> tuple:
        return (self.kind, self.tf, self.idx, self.mid_idx)


@dataclass
class Level:
    price: float
    kind: str
    ts: int
    ext: bool
    prio: int
    src: Any = None


def find_swings(s: Series, n: int) -> list:
    out = []
    h, l = s.h, s.l
    for i in range(n, s.n - n):
        hi, lo = h[i], l[i]
        if all(hi > h[k] for k in range(i - n, i)) and all(hi > h[k] for k in range(i + 1, i + n + 1)):
            out.append(Swing(i, "H", hi, i + n))
        if all(lo < l[k] for k in range(i - n, i)) and all(lo < l[k] for k in range(i + 1, i + n + 1)):
            out.append(Swing(i, "L", lo, i + n))
    return out


def structure_events(s: Series, sw: list) -> list:
    hs = [x for x in sw if x.kind == "H"]
    ls = [x for x in sw if x.kind == "L"]
    ev, trend = [], 0
    hp = lp = 0
    lh = ll = None
    bh = bl = False
    for i in range(s.n):
        while hp < len(hs) and hs[hp].conf < i:
            lh, bh = hs[hp], False
            hp += 1
        while lp < len(ls) and ls[lp].conf < i:
            ll, bl = ls[lp], False
            lp += 1
        if lh is not None and not bh and s.c[i] > lh.price:
            ev.append(Ev(i, 1, "CHOCH" if trend == -1 else "BOS", lh.price))
            trend, bh = 1, True
        if ll is not None and not bl and s.c[i] < ll.price:
            ev.append(Ev(i, -1, "CHOCH" if trend == 1 else "BOS", ll.price))
            trend, bl = -1, True
    return ev


def trend_before(ev: list, idx: int) -> int:
    t = 0
    for e in ev:
        if e.idx >= idx:
            break
        t = e.dir
    return t


def bias_from_swings(sw: list) -> int:
    hs = [x for x in sw if x.kind == "H"]
    ls = [x for x in sw if x.kind == "L"]
    if len(hs) < 2 or len(ls) < 2:
        return 0
    hh = hs[-1].price > hs[-2].price
    hl = ls[-1].price > ls[-2].price
    if hh and hl:
        return 1
    if (not hh) and (not hl):
        return -1
    return 0


def find_zones(s: Series, atr: list, tf: str) -> list:
    zones = []
    n = s.n
    for k in range(2, n):
        a = atr[k - 1]
        if a is None:
            continue
        if s.l[k] > s.h[k - 2] and s.l[k] - s.h[k - 2] >= 0.12 * a:
            zones.append(Zone("FVG", 1, s.h[k - 2], s.l[k], k, tf, k - 1))
        elif s.h[k] < s.l[k - 2] and s.l[k - 2] - s.h[k] >= 0.12 * a:
            zones.append(Zone("FVG", -1, s.h[k], s.l[k - 2], k, tf, k - 1))
    for i in range(4, n):
        a = atr[i - 1]
        if a is None:
            continue
        body = abs(s.c[i] - s.o[i])
        rng = s.h[i] - s.l[i]
        if rng <= 0 or body < ZONE_DISP * a or body / rng < 0.5:
            continue
        d = 1 if s.c[i] > s.o[i] else -1
        for k in range(i - 1, max(i - 6, 0), -1):
            if (s.c[k] - s.o[k]) * d < 0:
                if (d == 1 and s.c[i] > s.h[k]) or (d == -1 and s.c[i] < s.l[k]):
                    zones.append(Zone("OB", d, s.l[k], s.h[k], i, tf, k))
                break
        base = []
        for k in range(i - 1, max(i - 4, 0), -1):
            if abs(s.c[k] - s.o[k]) < 0.5 * a and (s.h[k] - s.l[k]) < 1.0 * a:
                base.append(k)
            else:
                break
        if len(base) >= 2:
            lo = min(s.l[k] for k in base)
            hi = max(s.h[k] for k in base)
            if hi - lo <= 1.2 * a:
                zones.append(Zone("DEMAND" if d == 1 else "SUPPLY", d, lo, hi, i, tf, min(base)))
    return zones


def eq_levels(sw: list, tol: float, s: Series, kind: str, low: bool, view: Any) -> list:
    out = []
    for a in range(len(sw)):
        for b in range(a + 1, len(sw)):
            gap = sw[b].idx - sw[a].idx
            if gap > EQ_MAX_SEP:
                break
            if gap < 3:
                continue
            if abs(sw[a].price - sw[b].price) <= tol:
                price = min(sw[a].price, sw[b].price) if low else max(sw[a].price, sw[b].price)
                out.append(Level(price, kind, s.close_ts(sw[b].conf), True, 4, (view, sw[b].idx)))
    return out


class View:
    def __init__(self, ser: Series, d: int, atr: list, n: int):
        self.s = ser if d == 1 else ser.mirror()
        self.d = d
        self.sw = find_swings(self.s, n)
        self.ev = structure_events(self.s, self.sw)
        self.zones = find_zones(self.s, atr, ser.tf)


# ============================================================================
# STATS
# ============================================================================
def wilson_lower(wins: int, n: int, z: float = 1.64) -> float:
    if n <= 0:
        return 0.0
    p = wins / n
    den = 1 + z * z / n
    centre = p + z * z / (2 * n)
    marg = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n))
    return (centre - marg) / den


def is_final(sig: dict) -> bool:
    return sig["status"] in ("TP", "SL", "EXPIRED", "INVALIDATED", "VOID")


def real_signals(sigs: Any) -> list:
    return [s for s in sigs if s["status"] != "VOID"]


def compute_stats(sigs: list) -> dict:
    real = real_signals(sigs)
    done = [s for s in real if is_final(s)]
    filled = [s for s in done if s.get("filled")]
    tp = [s for s in filled if s["status"] == "TP"]
    sl = [s for s in filled if s["status"] == "SL"]
    tout = [s for s in filled if s["status"] == "EXPIRED"]
    rs = [float(s["r"]) for s in filled if s.get("r") is not None]
    gw = sum(r for r in rs if r > 0)
    gl = -sum(r for r in rs if r < 0)
    net = sum(rs)
    decided = len(tp) + len(sl)
    pf: Any
    if gl > 0:
        pf = gw / gl
    else:
        pf = None if gw == 0 else float("inf")
    return {
        "total": len(real), "open": len(real) - len(done), "resolved": len(done),
        "filled": len(filled), "tp": len(tp), "sl": len(sl), "time_exits": len(tout),
        "expired_unfilled": sum(1 for s in done if s["status"] == "EXPIRED" and not s.get("filled")),
        "invalidated": sum(1 for s in done if s["status"] == "INVALIDATED"),
        "net_r": net, "avg_r": (net / len(filled)) if filled else None,
        "win_rate": (len(tp) / decided) if decided else None, "pf": pf,
        "fill_rate": (len(filled) / len(done)) if done else None,
        "expiry_rate": (sum(1 for s in done if s["status"] == "EXPIRED") / len(done)) if done else None,
    }


def breakdown(sigs: list, key: str) -> dict:
    out: dict = {}
    for s in real_signals(sigs):
        if not (is_final(s) and s.get("filled")):
            continue
        b = out.setdefault(str(s.get(key)), {"tp": 0, "sl": 0, "net_r": 0.0, "n": 0})
        b["n"] += 1
        b["net_r"] += float(s.get("r") or 0.0)
        if s["status"] == "TP":
            b["tp"] += 1
        elif s["status"] == "SL":
            b["sl"] += 1
    return out


# ============================================================================
# EXCHANGE CLIENT
# ============================================================================
class ApiError(Exception):
    pass


class HLClient:
    MIN_GAP = 0.25
    RETRIES = 5

    def __init__(self) -> None:
        self.s = requests.Session()
        self.s.headers.update({"Content-Type": "application/json",
                               "User-Agent": f"{ENGINE_NAME}/{ENGINE_VERSION}"})
        self._last = 0.0

    def post(self, payload: dict) -> Any:
        err: Any = None
        for a in range(self.RETRIES):
            gap = self.MIN_GAP - (time.monotonic() - self._last)
            if gap > 0:
                time.sleep(gap)
            self._last = time.monotonic()
            try:
                r = self.s.post(HL_URL, json=payload, timeout=(5, 20))
            except requests.RequestException as e:
                err = e
                time.sleep(min(30.0, 2 ** a + random.random()))
                continue
            if r.status_code == 429:
                try:
                    delay = float(r.headers.get("Retry-After", ""))
                except ValueError:
                    delay = min(60.0, 4.0 * 2 ** a)
                err = ApiError("HTTP 429")
                time.sleep(min(delay, 60.0))
                continue
            if r.status_code >= 500:
                err = ApiError(f"HTTP {r.status_code}")
                time.sleep(min(30.0, 2 ** a + random.random()))
                continue
            if r.status_code >= 400:
                raise ApiError(f"HTTP {r.status_code}: {r.text[:200]}")
            try:
                return r.json()
            except ValueError as e:
                err = e
                time.sleep(min(30.0, 2 ** a + random.random()))
        raise ApiError(f"request failed after retries: {err}")

    def instrument(self) -> dict:
        data = self.post({"type": "meta", "dex": DEX})
        uni = data.get("universe") if isinstance(data, dict) else None
        if not uni:
            raise ApiError("meta: empty universe")
        for a in uni:
            if a.get("name") == COIN:
                if a.get("isDelisted"):
                    raise ApiError(f"{COIN} is delisted")
                sz = int(a["szDecimals"])
                return {"name": COIN, "szDecimals": sz, "price_dec_max": max(0, 6 - sz)}
        raise ApiError(f"{COIN} not found in dex '{DEX}'")

    def candles(self, tf: str, start_ms: int, end_ms: int) -> tuple:
        data = self.post({"type": "candleSnapshot", "req": {
            "coin": COIN, "interval": tf, "startTime": int(start_ms), "endTime": int(end_ms)}})
        if not isinstance(data, list):
            raise ApiError("candleSnapshot: unexpected payload")
        rows, bad = [], 0
        for d in data:
            try:
                t = int(d["t"])
                o, h, l, c = float(d["o"]), float(d["h"]), float(d["l"]), float(d["c"])
                v = float(d.get("v", 0.0))
            except (KeyError, TypeError, ValueError):
                bad += 1
                continue
            vals = (o, h, l, c, v)
            if any(not math.isfinite(x) for x in vals) or min(o, h, l, c) <= 0 or v < 0:
                bad += 1
                continue
            if h < max(o, c, l) or l > min(o, c, h) or (h - l) / c > MAX_CANDLE_RANGE:
                bad += 1
                continue
            rows.append([t, o, h, l, c, v])
        return rows, bad

    def book(self) -> tuple:
        d = self.post({"type": "l2Book", "coin": COIN})
        lv = d["levels"]
        bid, ask = float(lv[0][0]["px"]), float(lv[1][0]["px"])
        if not (bid > 0 and ask > bid):
            raise ApiError("l2Book: invalid top of book")
        return bid, ask


class DataStore:
    def __init__(self, state: dict, client: Any, now_ms: int, replay_from: Optional[int]):
        self.state, self.client, self.now = state, client, now_ms
        self.replay_from = replay_from
        self.health: dict = {}

    def refresh(self) -> None:
        for tf in TFS:
            h = {"ok": False, "issues": [], "bad": 0, "dups": 0}
            try:
                self._refresh_tf(tf, h)
            except ApiError as e:
                h["issues"].append(f"fetch failed: {e}")
            except Exception as e:  # noqa: BLE001
                h["issues"].append(f"fetch error: {e}")
            self.health[tf] = h
            self._assess(tf, h)

    def _refresh_tf(self, tf: str, h: dict) -> None:
        iv = TF_MS[tf]
        rows = self.state["candles"].get(tf, [])
        need_start = self.now - CACHE_LEN[tf] * iv
        if rows and rows[-1][0] >= need_start:
            start = rows[-1][0] - OVERLAP * iv
        else:
            start = need_start
        if tf == "5m" and self.replay_from is not None and (not rows or self.replay_from < rows[0][0]):
            start = min(start, self.replay_from)
        start = max(start, self.now - 4900 * iv)
        new, bad = self.client.candles(tf, start, self.now)
        h["bad"] = bad
        seen = Counter(r[0] for r in new)
        h["dups"] = sum(v - 1 for v in seen.values() if v > 1)
        new = [r for r in new if r[0] + iv <= self.now]
        merged = {r[0]: r for r in rows}
        for r in new:
            merged[r[0]] = r
        out = [merged[k] for k in sorted(merged)]
        keep = CACHE_LEN[tf]
        if tf == "5m" and self.replay_from is not None:
            keep = max(keep, sum(1 for r in out if r[0] >= self.replay_from))
        self.state["candles"][tf] = out[-keep:]
        if not out:
            raise ApiError(f"{tf}: no closed candles")

    def _assess(self, tf: str, h: dict) -> None:
        rows = self.state["candles"].get(tf, [])
        iv = TF_MS[tf]
        if len(rows) < MIN_ROWS:
            h["issues"].append(f"insufficient history ({len(rows)})")
        else:
            expected = (self.now // iv) * iv - iv
            t = rows[-1][0] + iv
            stale = 0
            while t <= expected:
                if not market_closed(t):
                    stale += 1
                t += iv
            if stale > STALE_TOL[tf]:
                h["issues"].append(f"stale: {stale} open-market candles missing at head")
            w = rows[-GAP_WINDOW[tf]:]
            have = {r[0] for r in w}
            miss, t = 0, w[0][0]
            while t <= w[-1][0]:
                if t not in have and not market_closed(t):
                    miss += 1
                t += iv
            if miss > GAP_MAX[tf]:
                h["issues"].append(f"gaps: {miss} missing in last {len(w)}")
        if h["bad"]:
            h["issues"].append(f"{h['bad']} invalid candles dropped")
        h["ok"] = not any(i.startswith(("fetch", "insufficient", "stale", "gaps")) for i in h["issues"])


# ============================================================================
# TELEGRAM
# ============================================================================
class Telegram:
    def __init__(self) -> None:
        self.token = os.environ.get("TG_BOT_TOKEN", "").strip()
        self.chat = os.environ.get("TG_CHAT_ID", "").strip()
        self.enabled = bool(self.token and self.chat)

    def send(self, text: str) -> bool:
        if not self.enabled:
            log.warning("telegram disabled: missing TG_BOT_TOKEN/TG_CHAT_ID")
            return False
        url = f"https://api.telegram.org/bot{self.token}/sendMessage"
        body = {"chat_id": self.chat, "text": text[:4000], "parse_mode": "HTML",
                "disable_web_page_preview": True}
        for a in range(4):
            try:
                r = requests.post(url, json=body, timeout=(5, 20))
            except requests.RequestException as e:
                log.warning("telegram network error: %s", type(e).__name__)
                time.sleep(min(20.0, 2 ** a + random.random()))
                continue
            if r.status_code == 200:
                return True
            if r.status_code == 429:
                try:
                    wait = float(r.json().get("parameters", {}).get("retry_after", 5))
                except (ValueError, AttributeError):
                    wait = 5.0
                time.sleep(min(wait + 1, 60.0))
                continue
            if r.status_code >= 500:
                time.sleep(min(20.0, 2 ** a + random.random()))
                continue
            log.error("telegram rejected message: HTTP %s %s", r.status_code, r.text[:200])
            return False
        return False


# ============================================================================
# STATE
# ============================================================================
def new_state(now: int) -> dict:
    return {
        "schema": SCHEMA_VERSION, "engine": ENGINE_NAME, "version": ENGINE_VERSION,
        "created_ts": now, "updated_ts": now, "run_count": 0,
        "meta": None, "candles": {tf: [] for tf in TFS}, "signals": {}, "used_events": {},
        "learning": {"adjustments": {}, "log": [], "last_n": 0},
        "breakers": {p: {"paused_until": 0, "since_ts": 0, "reason": ""} for p in PROFILES},
        "alerts": {}, "summary": {"last_date": ""}, "machines": {}, "counters": {"seq": 0},
        "last_run": {},
    }


def _fill_defaults(dst: dict, src: dict) -> None:
    for k, v in src.items():
        if k not in dst:
            dst[k] = json.loads(json.dumps(v))
        elif isinstance(v, dict) and isinstance(dst[k], dict):
            _fill_defaults(dst[k], v)


def _migrate_v0(st: dict) -> None:
    _fill_defaults(st, new_state(int(st.get("created_ts", time.time() * 1000))))


MIGRATIONS = {0: _migrate_v0}


def migrate(st: dict) -> dict:
    v = int(st.get("schema", 0))
    if v > SCHEMA_VERSION:
        raise RuntimeError(f"state schema {v} is newer than engine schema {SCHEMA_VERSION}")
    while v < SCHEMA_VERSION:
        MIGRATIONS[v](st)
        v += 1
        st["schema"] = v
    _fill_defaults(st, new_state(int(st.get("created_ts", 0))))
    for p in PROFILES:
        st["breakers"].setdefault(p, {"paused_until": 0, "since_ts": 0, "reason": ""})
    st["version"] = ENGINE_VERSION
    return st


# ============================================================================
# ANALYZER
# ============================================================================
def price_decimals(px: float, meta: Optional[dict]) -> int:
    digits = len(str(int(abs(px)))) if abs(px) >= 1 else 1
    cap = meta["price_dec_max"] if meta else 2
    return max(0, min(cap, 5 - digits))


class Analyzer:
    def __init__(self, series: dict, now_ms: int, spread: float, dec: int, adj_fn: Any):
        self.S = series
        self.I = {tf: Ind(s) for tf, s in series.items()}
        self.now, self.spread, self.dec, self.adj_fn = now_ms, spread, dec, adj_fn
        self._views: dict = {}

    def view(self, tf: str, d: int, n: int) -> View:
        key = (tf, d, n)
        if key not in self._views:
            self._views[key] = View(self.S[tf], d, self.I[tf].atr, n)
        return self._views[key]

    # ---------------------------------------------------------------- regime
    def regime(self, prof: Profile) -> str:
        s, ind = self.S[prof.mtf], self.I[prof.mtf]
        mv = self.view(prof.mtf, 1, prof.n_mtf)
        i = s.n - 1
        adx, at = ind.adx[i], ind.atr[i]
        if adx is None or at is None or at <= 0:
            return "RANGE"
        hist = [x for x in ind.atr[max(0, i - 50):i] if x is not None]
        ratio = at / (sum(hist) / len(hist)) if hist else 1.0
        rng20 = (max(s.h[-20:]) - min(s.l[-20:])) / at
        e21, e50 = ind.ema21[i], ind.ema50[i]
        if mv.ev and mv.ev[-1].kind == "CHOCH" and i - mv.ev[-1].idx <= 8:
            return "REVERSAL"
        if ratio >= 1.5:
            return "VOL_EXPANSION"
        if e21 is not None and e50 is not None and adx >= 22:
            if e21 > e50 and s.c[i] > e50:
                return "TREND_BULL"
            if e21 < e50 and s.c[i] < e50:
                return "TREND_BEAR"
        if rng20 <= 2.5 and adx < 18:
            return "CONSOLIDATION"
        if ratio <= 0.7:
            return "VOL_CONTRACTION"
        return "RANGE"

    # ---------------------------------------------------------------- levels
    def _daily_levels(self, L: View, d: int, a_last: float) -> tuple:
        lows, highs = [], []
        ref = L.s.close_ts(L.s.n - 1)
        today0 = ((ref - 1) // DAY) * DAY
        h1 = self.view("1h", d, 3).s
        idx = [i for i in range(h1.n) if today0 - DAY <= h1.t[i] < today0]
        if len(idx) >= 20:
            lows.append(Level(min(h1.l[i] for i in idx), "PDL", today0, True, 5))
            highs.append(Level(max(h1.h[i] for i in idx), "PDH", today0, True, 5))
        need = int(0.8 * (7 * HOUR / L.s.iv))
        for D in (today0, today0 - DAY):
            if ref < D + 7 * HOUR:
                continue
            idx = [i for i in range(L.s.n) if D <= L.s.t[i] < D + 7 * HOUR]
            if len(idx) >= need:
                lows.append(Level(min(L.s.l[i] for i in idx), "ASIAN_L", D + 7 * HOUR, True, 4))
                highs.append(Level(max(L.s.h[i] for i in idx), "ASIAN_H", D + 7 * HOUR, True, 4))
        return lows, highs

    def _levels(self, prof: Profile, d: int, L: View, M: View, H: View, a_last: float) -> tuple:
        lows, highs = [], []
        n = L.s.n
        tol = 0.12 * a_last
        lsw = [x for x in L.sw if x.idx >= n - 400]
        for x in lsw:
            if x.kind == "L":
                lows.append(Level(x.price, "SSL_INT", L.s.close_ts(x.conf), False, 1, (L, x.idx)))
        lsl = [x for x in lsw if x.kind == "L" and x.idx >= n - 120]
        lsh = [x for x in lsw if x.kind == "H" and x.idx >= n - 120]
        lows += eq_levels(lsl, tol, L.s, "EQL", True, L)
        highs += eq_levels(lsh, tol, L.s, "EQH", False, L)
        hs = [x for x in lsw if x.kind == "H" and x.idx >= n - 300]
        if hs:
            top = max(hs, key=lambda x: x.price)
            highs.append(Level(top.price, "LTF_RANGE_H", L.s.close_ts(top.conf), True, 2, (L, top.idx)))
        for view, kl, kh, pr in ((M, "SSL_MTF", "MTF_H", 3), (H, "SSL_HTF", "HTF_H", 4)):
            lim = view.s.n - 100
            for x in view.sw:
                if x.idx < lim:
                    continue
                lv = Level(x.price, kl if x.kind == "L" else kh, view.s.close_ts(x.conf), True, pr, (view, x.idx))
                (lows if x.kind == "L" else highs).append(lv)
        dl, dh = self._daily_levels(L, d, a_last)
        return lows + dl, highs + dh

    @staticmethod
    def _intact_low_before(lv: Level, L: View, j: int) -> bool:
        X, idx = lv.src
        for k in range(idx + 1, X.s.n):
            if X.s.close_ts(k) > L.s.t[j]:
                break
            if X.s.l[k] < lv.price:
                return False
        return True

    @staticmethod
    def _intact_high(lv: Level, L: View) -> bool:
        if lv.src is not None:
            X, idx = lv.src
            if idx + 1 < X.s.n and max(X.s.h[idx + 1:]) >= lv.price:
                return False
        k0 = bisect.bisect_left(L.s.t, lv.ts)
        if k0 < L.s.n and max(L.s.h[k0:]) >= lv.price:
            return False
        return True

    # ---------------------------------------------------------------- chain stages
    def _sweeps(self, L: View, atr: list, lows: list, lo_idx: int) -> dict:
        s, n = L.s, L.s.n
        best: dict = {}
        for lv in lows:
            start = bisect.bisect_left(s.t, lv.ts)
            j = -1
            for i in range(max(start, 1), n):
                if s.l[i] < lv.price:
                    j = i
                    break
            if j < lo_idx or j > n - 2:
                continue
            a = atr[j - 1]
            if a is None or not (s.c[j] > lv.price):
                continue
            depth = lv.price - s.l[j]
            if depth < SWEEP_MIN_DEPTH * a or depth > SWEEP_MAX_DEPTH * a:
                continue
            if lv.src is not None and lv.src[0] is not L and not self._intact_low_before(lv, L, j):
                continue
            cur = best.get(j)
            if cur is None or lv.prio > cur[0].prio or (lv.prio == cur[0].prio and depth > cur[1]):
                best[j] = (lv, depth)
        return best

    def _mss(self, prof: Profile, L: View, atr: list, j: int, setup: str, mult: float) -> Optional[dict]:
        s, n = L.s, L.s.n
        his = [x for x in L.sw if x.kind == "H" and x.idx < j and j - x.idx <= STRUCT_MAX_AGE]
        if not his:
            return None
        need = prof.disp_mult * mult * (1.2 if setup == "REVERSAL" else 1.0)
        for m in range(j + 1, min(n, j + 1 + prof.max_mss_delay)):
            if s.c[m] < s.l[j]:
                return None
            cand = [x for x in his if x.conf < m]
            if not cand:
                continue
            lvl = cand[-1].price
            if s.c[m] > lvl:
                a = atr[m - 1]
                if a is None:
                    return None
                body, rng = s.c[m] - s.o[m], s.h[m] - s.l[m]
                if rng <= 0 or body < need * a or body / rng < 0.50 or s.c[m] - lvl < 0.05 * a:
                    return None
                kind = "CHOCH" if trend_before(L.ev, j) == -1 else "MSS"
                return {"idx": m, "level": lvl, "kind": kind, "disp": body / (need * a)}
        return None

    def _poi(self, L: View, M: View, atr: list, j: int) -> Optional[dict]:
        s = L.s
        a = atr[j - 1]
        tol = POI_TAP_TOL * a
        best, best_rank = None, -1
        for view, is_mtf in ((L, False), (M, True)):
            vs = view.s
            for z in view.zones:
                if z.dir != 1 or z.kind not in ("OB", "FVG", "DEMAND"):
                    continue
                zts = vs.close_ts(z.idx)
                if zts > s.t[j]:
                    continue
                if not (s.l[j] <= z.hi + tol and s.h[j] >= z.lo - tol):
                    continue
                mitig, touched = False, False
                for k in range(z.idx + 1, vs.n):
                    if vs.close_ts(k) > s.t[j]:
                        break
                    if vs.c[k] < z.lo:
                        mitig = True
                        break
                    if vs.l[k] <= z.hi:
                        touched = True
                if mitig:
                    continue
                rank = (2 if is_mtf else 0) + (2 if not touched else 0) + (1 if z.kind != "DEMAND" else 0)
                if rank > best_rank:
                    best_rank = rank
                    best = {"zone": z, "ts": zts, "mtf": is_mtf, "fresh": not touched,
                            "label": f"{z.kind}_{'MTF' if is_mtf else 'LTF'}"}
        return best

    def _retest_zones(self, L: View, j: int, m: int) -> list:
        s, n = L.s, L.s.n
        out = []
        for z in L.zones:
            if z.dir == 1 and z.kind == "FVG":
                if j + 1 <= z.mid_idx <= m and z.idx >= j + 2:
                    out.append((z, "FVG", z.idx))
            elif z.dir == 1 and z.kind == "OB":
                if j + 1 <= z.mid_idx <= m - 1 and z.mid_idx < z.idx <= m:
                    out.append((z, "OB", m))
            elif z.dir == -1 and z.kind in ("OB", "FVG") and j - 60 <= z.idx < j:
                b = None
                for k in range(z.idx + 1, n):
                    if s.c[k] > z.hi:
                        b = k
                        break
                if b is not None and b > j:
                    kind = "BREAKER" if z.kind == "OB" else "IFVG"
                    out.append((Zone(kind, 1, z.lo, z.hi, b, z.tf, z.mid_idx), kind, b))
        return out

    # ---------------------------------------------------------------- scan
    def scan(self, prof: Profile, d: int, bias: int, regime: str, diag: Counter) -> list:
        L = self.view(prof.ltf, d, prof.n_ltf)
        M = self.view(prof.mtf, d, prof.n_mtf)
        H = self.view(prof.htf, d, prof.n_htf)
        atr = self.I[prof.ltf].atr
        s, n = L.s, L.s.n
        if n < 60 or atr[n - 1] is None or self.I[prof.mtf].atr[-1] is None:
            diag["no_data"] += 1
            return []
        setup = "CONTINUATION" if bias == d else "REVERSAL"
        mult = 1.15 if regime in CHOPPY else 1.0
        lows, highs = self._levels(prof, d, L, M, H, atr[n - 1])
        lo_idx = max(20, n - prof.lookback)
        sweeps = self._sweeps(L, atr, lows, lo_idx)
        diag["sweeps"] += len(sweeps)
        cands = []
        for j in sorted(sweeps):
            lv, depth = sweeps[j]
            if setup == "REVERSAL" and not lv.ext:
                diag["reversal_internal_sweep"] += 1
                continue
            mss = self._mss(prof, L, atr, j, setup, mult)
            if mss is None:
                diag["no_mss"] += 1
                continue
            diag["mss"] += 1
            poi = self._poi(L, M, atr, j)
            if poi is None:
                if lv.prio < 3:
                    diag["no_poi"] += 1
                    continue
                diag["poi_none_ok"] += 1
                poi = {"zone": None, "ts": 0, "mtf": False, "fresh": False, "label": "NONE"}
            else:
                diag["poi"] += 1
            for z, zkind, zform in self._retest_zones(L, j, mss["idx"]):
                if poi["zone"] is not None and z.ident() == poi["zone"].ident():
                    continue
                res = self._build(prof, d, bias, regime, setup, L, M, highs, lows, atr, j, lv, depth, mss, poi, z, zkind, zform)
                if isinstance(res, str):
                    diag[res] += 1
                    continue
                diag["candidates"] += 1
                cands.append(res)
        return cands

    # ---------------------------------------------------------------- build
    def _build(self, prof, d, bias, regime, setup, L, M, highs, lows, atr, j, lv, depth, mss, poi, z, zkind, zform):
        s, n = L.s, L.s.n
        last, m = n - 1, mss["idx"]
        a = atr[last]
        aM = self.I[prof.mtf].atr[-1]
        if a is None or aM is None or a <= 0:
            return "no_atr"
        if last - m > prof.max_setup_age:
            return "late_setup"
        base = max(m, zform)
        if last <= base:
            return "no_retest_candle"
        for k in range(base + 1, n):
            if s.l[k] <= z.hi:
                return "zone_touched"
        r_idx = None
        for k in range(base + 1, n):
            ak = atr[k - 1]
            if ak is not None and s.l[k] - z.hi <= prof.max_entry_dist * ak:
                r_idx = k
                break
        if r_idx is None:
            return "retest_not_near"
        dist = (s.c[last] - z.hi) / a
        if dist > prof.max_entry_dist:
            return "entry_too_far"
        leg_low = min(s.l[j:m + 1])
        leg_high = max(s.h[m:n])
        rng = leg_high - leg_low
        if rng < 1.0 * a:
            return "small_leg"
        zlo = max(z.lo, z.hi - prof.zone_max * a)
        if (zlo + z.hi) / 2 > leg_low + 0.6 * rng:
            return "not_discount"
        ote = z.hi >= leg_high - 0.79 * rng and zlo <= leg_high - 0.62 * rng
        # MTF confirmation
        mev = M.ev[-1] if M.ev else None
        bias_m = bias_from_swings(M.sw)
        mtf_dir = mev.dir if mev else 0
        mh = [x for x in M.sw if x.kind == "H"]
        ml = [x for x in M.sw if x.kind == "L"]
        pos = None
        if mh and ml and mh[-1].price > ml[-1].price:
            pos = (z.hi - ml[-1].price) / (mh[-1].price - ml[-1].price)
        if setup == "REVERSAL":
            ok_mtf = mtf_dir == 1
        else:
            ok_mtf = bias_m == 1 or mtf_dir == 1
        if not ok_mtf or (pos is not None and pos > MTF_MAX_POS):
            return "mtf_reject"
        # entry: limit a little above the zone edge (closer to market), never above last close
        ref = max(z.hi, min(z.hi + ENTRY_NEAR_ATR[prof.name] * a, s.c[last]))
        dist = max(0.0, (s.c[last] - ref) / a)
        # structural SL, widened past liquidity pools / round numbers so a stop-run does not take it
        sl = self._safe_sl(prof, min(leg_low, zlo), lows, a)
        risk_v = ref - sl
        if not (prof.min_risk * a <= risk_v <= prof.max_risk * a):
            return "risk_bounds"
        # TP: nearest meaningful, intact, opposing liquidity above the displacement high
        tp_lv = None
        for lvh in sorted(highs, key=lambda x: x.price):
            if lvh.price <= leg_high + prof.tp_buffer * a or lvh.price <= ref:
                continue
            if self._intact_high(lvh, L):
                tp_lv = lvh
                break
        if tp_lv is None:
            return "no_target"
        tp = tp_lv.price - prof.tp_buffer * a
        if tp - ref > prof.tp_cap * aM:
            return "target_unreachable"
        # back to original price space, tick rounding
        dec = self.dec
        ref_o, sl_o, tp_o = round(d * ref, dec), round(d * sl, dec), round(d * tp, dec)
        e1, e2 = d * zlo, d * ref
        lo_o, hi_o = round(min(e1, e2), dec), round(max(e1, e2), dec)
        risk = d * (ref_o - sl_o)
        reward = d * (tp_o - ref_o)
        cost = self.spread + 2 * FEE_PER_SIDE * abs(ref_o)
        if risk <= 0 or reward <= 0:
            return "bad_geometry"
        rr = (reward - cost) / (risk + cost)
        if rr < MIN_NET_RR:
            return "rr_below_min"
        # explicit chronological validation, no reused events
        ev = {
            "poi_ts": poi["ts"], "sweep_ts": s.close_ts(j), "mss_ts": s.close_ts(m),
            "retest_ts": s.close_ts(r_idx), "entry_ts": s.close_ts(last),
        }
        if not (ev["poi_ts"] < ev["sweep_ts"] < ev["mss_ts"] < ev["retest_ts"] <= ev["entry_ts"]):
            return "sequence_order"
        if j == m or r_idx <= m or (poi["zone"] is not None and poi["zone"].ident() == z.ident()):
            return "reused_event"
        sc, bd = self._score(prof, d, bias, regime, setup, L, lv, depth, mss, poi, z, zkind, ote,
                             bias_m, mtf_dir, pos, rr, m, last, ref_o, atr)
        sess = session_of(ev["entry_ts"])
        smc = (f"{lv.kind} sweep → {mss['kind']}+disp → {zkind} retest | POI {poi['label']}"
               f"{' | OTE' if ote else ''} | {setup}")
        return {
            "profile": prof.name, "d": d, "setup": setup, "regime": regime, "session": sess,
            "sweep": lv.kind, "poi": poi["label"], "zone": zkind, "mss": mss["kind"],
            "lo": lo_o, "hi": hi_o, "ref": ref_o, "sl": sl_o, "tp": tp_o,
            "risk": risk, "cost": cost, "rr": rr, "score": sc, "breakdown": bd,
            "events": ev, "dist": dist, "smc": smc, "ote": ote, "atr_ltf": a, "atr_mtf": aM,
            "tp_kind": tp_lv.kind,
        }

    def _safe_sl(self, prof: Profile, anchor: float, lows: list, a: float) -> float:
        """Stop in direction-normalised space (long geometry): structure - flush buffer,
        then pushed beyond any liquidity pool / round number that sits at or just under it."""
        buf = max(prof.sl_buffer * a, SL_FLUSH_ATR[prof.name] * a, SL_SPREAD_MULT * self.spread)
        sl = anchor - buf
        clear = SL_LEVEL_CLEAR * a
        for _ in range(3):
            moved = False
            for lv in lows:
                if sl - clear < lv.price <= anchor and lv.price - clear < sl:
                    sl = lv.price - clear
                    moved = True
            r = math.floor((sl + 0.4 * a) / ROUND_STEP) * ROUND_STEP
            if sl - clear < r <= sl + 0.4 * a:
                sl = r - clear
                moved = True
            if not moved:
                break
        return sl

    # ---------------------------------------------------------------- scoring
    def _score(self, prof, d, bias, regime, setup, L, lv, depth, mss, poi, z, zkind, ote,
               bias_m, mtf_dir, pos, rr, m, last, ref_o, atr):
        s = L.s
        a = atr[last]
        # --- SMC evidence (max 60)
        sweep_base = {"SSL_INT": 6, "SSL_MTF": 10, "SSL_HTF": 12, "EQL": 11, "PDL": 12, "ASIAN_L": 11}[lv.kind]
        sweep_pts = min(14, sweep_base + (1 if 0.1 * a <= depth <= 1.0 * a else 0))
        mss_pts = 5 if mss["kind"] == "CHOCH" else 4
        mss_pts += min(5.0, max(0.0, min(mss["disp"], 2.0) - 1.0) * 5.0)
        has_fvg = any(zz.dir == 1 and zz.kind == "FVG" and zz.mid_idx in (m, m - 1) for zz in L.zones)
        mss_pts = min(14.0, mss_pts + (4 if has_fvg else 0))
        poi_pts = 0 if poi["zone"] is None else \
            {"OB": 6, "FVG": 6, "DEMAND": 5}[poi["zone"].kind] + (2 if poi["mtf"] else 0) + (2 if poi["fresh"] else 0)
        poi_pts = min(10, poi_pts)
        zone_pts = {"FVG": 6, "OB": 6, "BREAKER": 6, "IFVG": 5}[zkind] + 2
        for zz in L.zones:
            if zz.dir == 1 and zz.kind in ("FVG", "OB") and zz.ident() != z.ident() and zz.idx > m - 6:
                if zz.hi >= z.lo and zz.lo <= z.hi:
                    zone_pts += 2
                    break
        zone_pts = min(10, zone_pts)
        ote_pts = 6 if ote else 3
        mtf_pts = (3 if mtf_dir == 1 else 0) + (2 if bias_m == 1 else 0) + (1 if (pos is not None and pos <= 0.5) else 0)
        smc = sweep_pts + mss_pts + poi_pts + zone_pts + ote_pts + min(6, mtf_pts)
        # --- technical confirmation (max 25, normalised to available inputs)
        mi, li = self.I[prof.mtf], self.I[prof.ltf]
        ms = self.S[prof.mtf]
        mc = ms.c[-1]
        e21, e50, e200 = mi.ema21[-1], mi.ema50[-1], mi.ema200[-1]
        t_earn, t_avail = 0.0, 0.0
        t_avail += 8
        if e21 is not None and e50 is not None:
            t_earn += (2 if d * (mc - e21) > 0 else 0) + (3 if d * (e21 - e50) > 0 else 0)
            if e200 is not None:
                t_earn += 3 if d * (e50 - e200) > 0 else 0
        if li.vol_ok and li.vwap[last] is not None:
            t_avail += 5
            vw = li.vwap[last]
            t_earn += 5 if d * (vw - ref_o) >= 0 else (2.5 if d * (ref_o - vw) <= 0.5 * a else 0)
        t_avail += 6
        r = li.rsi[last]
        if r is not None:
            re = r if d == 1 else 100 - r
            t_earn += 6 if 35 <= re <= 68 else (3 if 28 <= re < 35 or 68 < re <= 75 else 0)
        t_avail += 4
        ad = mi.adx[-1]
        if ad is not None:
            t_earn += 4 if ad >= 20 else (2 if ad >= 15 else 0)
        if li.vol_ok:
            t_avail += 2
            rv = rel_volume(s.v, m)
            if rv is not None:
                t_earn += 2 if rv >= 1.2 else (1 if rv >= 0.9 else 0)
        tech = 25.0 * t_earn / t_avail if t_avail else 0.0
        # --- context (max 15)
        ctx = (6 if setup == "CONTINUATION" else (3 if bias == 0 else 2))
        sess = session_of(s.close_ts(last))
        ctx += 4 if sess in ("LONDON", "NEWYORK") else (2 if sess == "ASIAN" else 0)
        ctx += 3 if rr >= 3 else (2 if rr >= 2.5 else 1)
        ctx += 2 if (regime == "TREND_BULL" and d == 1) or (regime == "TREND_BEAR" and d == -1) else \
            (1 if regime in ("VOL_EXPANSION", "REVERSAL") else 0)
        total = int(round(min(100.0, smc + tech + ctx)))
        return total, {"smc": round(smc, 1), "tech": round(tech, 1), "ctx": ctx}


# ============================================================================
# MESSAGES
# ============================================================================
def fmt_r(x: Optional[float]) -> str:
    return "n/a" if x is None else f"{x:+.2f}R"


def fmt_pct(x: Optional[float]) -> str:
    return "n/a" if x is None else f"{x * 100:.0f}%"


def fmt_pf(x: Any) -> str:
    if x is None:
        return "n/a"
    return "inf" if x == float("inf") else f"{x:.2f}"


def stats_line(st: dict) -> str:
    return (f"{st['total']} sig | {st['tp']}W/{st['sl']}L | WR {fmt_pct(st['win_rate'])} | "
            f"net {fmt_r(st['net_r'])} | avg {fmt_r(st['avg_r'])} | PF {fmt_pf(st['pf'])}")


# ============================================================================
# ENGINE
# ============================================================================
class Engine:
    def __init__(self, client: Any = None, tg: Any = None, now_ms: Optional[int] = None,
                 state_path: str = STATE_FILE, candle_path: str = CANDLE_FILE):
        self.client = client if client is not None else HLClient()
        self.tg = tg if tg is not None else Telegram()
        self.now = int(now_ms if now_ms is not None else time.time() * 1000)
        self.path = state_path
        self.bak = state_path + ".bak"
        self.candle_path = candle_path
        self.candle_bak = candle_path + ".bak"
        self.state: Optional[dict] = None
        self.meta: Optional[dict] = None
        self.spread: float = 0.0
        self.spread_note = "measured"
        self.dec = 1
        self.rel: dict = {}
        self.book_mid: Optional[float] = None
        self.boot_notes: list = []
        self.data: Optional[DataStore] = None
        self.analyzer: Any = None

    # ------------------------------------------------------------ persistence
    def load_state(self) -> None:
        st = None
        existed = os.path.exists(self.path)
        for p in (self.path, self.bak):
            if not os.path.exists(p):
                continue
            try:
                with open(p, "r", encoding="utf-8") as f:
                    cand = json.load(f)
            except (OSError, ValueError) as e:
                self.boot_notes.append(f"state file {p} unreadable: {type(e).__name__}")
                continue
            if not isinstance(cand, dict):
                self.boot_notes.append(f"state file {p} has invalid structure")
                continue
            st = cand
            if p == self.bak:
                self.boot_notes.append("state recovered from backup file")
            break
        if st is None:
            if existed:
                keep = f"{self.path}.corrupt.{self.now}"
                try:
                    os.replace(self.path, keep)
                    self.boot_notes.append(f"corrupt state preserved as {keep}; history reset")
                except OSError:
                    self.boot_notes.append("corrupt state could not be preserved; history reset")
            st = new_state(self.now)
        legacy = st.pop("candles", None)  # candles used to live in state.json
        self.state = migrate(st)
        self.state["candles"] = self._load_candles(legacy)

    def _load_candles(self, legacy: Any) -> dict:
        empty = {tf: [] for tf in TFS}
        for p in (self.candle_path, self.candle_bak):
            if not os.path.exists(p):
                continue
            try:
                with open(p, "r", encoding="utf-8") as f:
                    cand = json.load(f)
            except (OSError, ValueError) as e:
                self.boot_notes.append(f"candle cache {p} unreadable: {type(e).__name__}")
                continue
            if not isinstance(cand, dict):
                self.boot_notes.append(f"candle cache {p} has invalid structure")
                continue
            if p == self.candle_bak:
                self.boot_notes.append("candle cache recovered from backup file")
            return {tf: list(cand.get(tf, [])) for tf in TFS}
        if isinstance(legacy, dict) and any(legacy.get(tf) for tf in TFS):
            self.boot_notes.append(f"candles migrated from state file to {self.candle_path}")
            return {tf: list(legacy.get(tf, [])) for tf in TFS}
        return empty

    def _atomic_write(self, path: str, bak: str, obj: Any, pretty: bool = False) -> None:
        tmp = path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            if pretty:
                json.dump(obj, f, indent=2, ensure_ascii=False, allow_nan=False)
                f.write("\n")
            else:
                json.dump(obj, f, separators=(",", ":"), allow_nan=False)
            f.flush()
            os.fsync(f.fileno())
        if os.path.exists(path):
            try:
                with open(path, "r", encoding="utf-8") as f:
                    json.load(f)
                shutil.copyfile(path, bak)
            except (OSError, ValueError):
                pass
        os.replace(tmp, path)

    def save(self) -> bool:
        if self.state is None:
            return False
        self.state["updated_ts"] = int(time.time() * 1000)
        try:
            # candles first: if the state write fails, the cache is still a superset of history
            self._atomic_write(self.candle_path, self.candle_bak, self.state.get("candles", {}))
            slim = {k: v for k, v in self.state.items() if k != "candles"}
            self._atomic_write(self.path, self.bak, slim, pretty=True)
            return True
        except (OSError, ValueError, TypeError) as e:
            log.error("state save failed: %s", e)
            return False

    # ------------------------------------------------------------ alerts
    def alert(self, key: str, msg: str, gap: int = ALERT_MIN_GAP_MS) -> None:
        st = self.state
        if st is None:
            return
        if self.now - st["alerts"].get(key, 0) < gap:
            log.info("alert suppressed (rate limit): %s", key)
            return
        text = f"<b>{ENGINE_NAME} v{ENGINE_VERSION} | HEALTH ALERT</b>\n{esc(msg)}"
        if self.tg.send(text):
            st["alerts"][key] = self.now

    # ------------------------------------------------------------ run
    def run(self) -> int:
        code = 0
        try:
            self.load_state()
            assert self.state is not None
            self.state["run_count"] += 1
            for note in self.boot_notes:
                log.warning(note)
                self.alert("state:" + note[:40], note)
            self.step_validate()
            self.step_monitor()
            self.step_analyze()
            self.check_silence()
            self.step_stats()
            self.step_summary()
        except Exception as e:  # noqa: BLE001
            log.error("fatal: %s\n%s", e, traceback.format_exc())
            if self.state is None:
                code = 1
            else:
                try:
                    self.alert("exception", f"Unhandled {type(e).__name__}: {e}")
                except Exception:  # noqa: BLE001
                    pass
        finally:
            if self.state is not None and not self.save():
                code = 1
        return code

    # ------------------------------------------------------------ validate
    def step_validate(self) -> None:
        st = self.state
        issues = []
        try:
            self.meta = self.client.instrument()
            st["meta"] = self.meta
        except ApiError as e:
            self.meta = None
            issues.append(f"instrument validation failed: {e}")
        replay_from = None
        for s in st["signals"].values():
            if not is_final(s) and s["notified"]["new"]:
                rp = s["replay_ts"] + 1
                replay_from = rp if replay_from is None else min(replay_from, rp)
        self.data = DataStore(st, self.client, self.now, replay_from)
        self.data.refresh()
        mid = None
        try:
            bid, ask = self.client.book()
            mid = (bid + ask) / 2
            self.book_mid = mid
            floor = MIN_SPREAD_PCT * mid
            self.spread, self.spread_note = max(ask - bid, floor), "measured"
        except (ApiError, KeyError, IndexError, ValueError, TypeError) as e:
            self.spread_note = "assumed"
            issues.append(f"order book unavailable ({type(e).__name__}); spread assumed")
        rows5 = st["candles"]["5m"]
        last_px = rows5[-1][4] if rows5 else None
        if last_px:
            if mid is None:
                self.spread = FALLBACK_SPREAD_PCT * last_px
            self.dec = price_decimals(last_px, self.meta)
        diverge = bool(mid and last_px and abs(last_px - mid) / mid > PRICE_DIVERGENCE)
        if diverge:
            issues.append(f"price divergence: last candle {last_px} vs book mid {mid}")
        for name, prof in PROFILES.items():
            probs = []
            for tf in (prof.htf, prof.mtf, prof.ltf):
                h = self.data.health.get(tf, {"ok": False, "issues": ["no data"]})
                if not h["ok"]:
                    probs.append(f"{tf}: {'; '.join(h['issues'])}")
            if diverge:
                probs.append("price divergence")
            if self.meta is None:
                probs.append("instrument not validated")
            self.rel[name] = probs
            if probs:
                issues.append(f"{name} suppressed -> " + " | ".join(probs))
        st["last_run"] = {"ts": self.now, "issues": issues, "spread": round(self.spread, 5),
                          "spread_note": self.spread_note}
        if issues:
            log.warning("data issues: %s", issues)
            if not market_closed(self.now):
                self.alert("data", "Data/instrument issues:\n" + "\n".join(issues[:6]))

    # ------------------------------------------------------------ notifications
    def fmt_signal(self, s: dict) -> str:
        dec = s["dec"]
        direction = "LONG" if s["d"] == 1 else "SHORT"
        conf = self.calibration(s["profile"], s["score"])
        score = f"{s['score']}/100 " + (f"(similar-score hit rate {conf[0]:.0f}%, n={conf[1]})" if conf else "(raw, uncalibrated)")
        return (
            f"<b>GOLD | {esc(s['profile'])} | {direction}</b>\n"
            f"Entry: <code>{s['entry_lo']:.{dec}f}</code> - <code>{s['entry_hi']:.{dec}f}</code>\n"
            f"TP: <code>{s['tp']:.{dec}f}</code>\n"
            f"SL: <code>{s['sl']:.{dec}f}</code>\n"
            f"Net R:R: <b>{s['net_rr']:.2f}</b>\n"
            f"Score: {score}\n"
            f"Regime: {esc(s['regime'])}\n"
            f"SMC: {esc(s['smc'])}\n"
            f"Valid until: {manila_str(s['expires_ts'])} Manila\n"
            f"Time: {manila_str(self.now)} Manila\n"
            f"<code>{esc(s['id'])}</code>"
        )

    def fmt_outcome(self, s: dict) -> str:
        dec = s["dec"]
        head = f"GOLD | {s['profile']} | {'LONG' if s['d'] == 1 else 'SHORT'}"
        st = s["status"]
        if st == "TP":
            title, body = "TP HIT", f"Result: <b>{fmt_r(s['r'])}</b> (net)"
        elif st == "SL":
            title, body = "SL HIT", f"Result: <b>{fmt_r(s['r'])}</b> (net)"
        elif st == "EXPIRED":
            if s.get("filled"):
                title, body = "EXPIRED (filled, closed at timeout)", f"Result: <b>{fmt_r(s['r'])}</b> (net)"
            else:
                title, body = "EXPIRED (never filled)", "Not counted as win or loss."
        else:
            title, body = "INVALIDATED", f"Reason: {esc(s.get('reason', ''))}\nNot counted as win or loss."
        return (
            f"<b>{title}</b>\n{esc(head)}\n"
            f"Entry: <code>{s['entry_lo']:.{dec}f} - {s['entry_hi']:.{dec}f}</code> | "
            f"TP: <code>{s['tp']:.{dec}f}</code> | SL: <code>{s['sl']:.{dec}f}</code>\n"
            f"{body}\nTime: {manila_str(s.get('resolved_ts') or self.now)} Manila\n"
            f"<code>{esc(s['id'])}</code>"
        )

    def flush_new(self) -> None:
        for s in list(self.state["signals"].values()):
            if s["status"] in ("PENDING", "ACTIVE") and not s["notified"]["new"]:
                if self.now - s["created_ts"] > NOTIFY_TTL_MS:
                    s["status"], s["reason"] = "VOID", "not delivered within TTL"
                    s["notified"]["final"] = True
                    continue
                self._deliver_new(s)

    def _deliver_new(self, s: dict) -> bool:
        if self.tg.send(self.fmt_signal(s)):
            s["notified"]["new"] = True
            vf = -(-int(time.time() * 1000) // (5 * MIN)) * (5 * MIN)
            s["valid_from_ts"] = max(s["valid_from_ts"], vf)
            s["replay_ts"] = s["valid_from_ts"] - 1
            self.save()
            return True
        return False

    def flush_final(self) -> None:
        for s in self.state["signals"].values():
            if s["notified"]["new"] and is_final(s) and s["status"] != "VOID" and not s["notified"]["final"]:
                if self.tg.send(self.fmt_outcome(s)):
                    s["notified"]["final"] = True
                    self.save()

    # ------------------------------------------------------------ monitoring
    @staticmethod
    def resolve(s: dict, status: str, ts: int, r: Optional[float], reason: str = "", exit_px: Optional[float] = None) -> None:
        if is_final(s):
            return
        s["status"], s["resolved_ts"], s["r"], s["reason"], s["exit_px"] = status, ts, r, reason, exit_px

    def replay(self, s: dict, rows: list, times: list) -> None:
        d = s["d"]
        iv = TF_MS["5m"]
        start = bisect.bisect_right(times, s["replay_ts"])
        for t, o, h, l, c, v in rows[start:]:
            s["replay_ts"] = t
            if t < s["valid_from_ts"]:
                continue
            if s["status"] == "PENDING":
                if t >= s["expires_ts"]:
                    self.resolve(s, "EXPIRED", t, None, "pending expired unfilled")
                    break
                touched = (l <= s["ref"]) if d == 1 else (h >= s["ref"])
                if touched:
                    s["status"], s["filled"], s["fill_ts"] = "ACTIVE", True, t
                    if (l <= s["sl"]) if d == 1 else (h >= s["sl"]):
                        self.resolve(s, "SL", t + iv, -1.0, "stop hit on fill candle", s["sl"])
                        break
                    continue
                if (h >= s["tp"]) if d == 1 else (l <= s["tp"]):
                    self.resolve(s, "INVALIDATED", t + iv, None, "target reached before fill")
                    break
            elif s["status"] == "ACTIVE":
                if t >= s["fill_ts"] + s["max_hold_ms"]:
                    r = ((o - s["ref"]) * d - s["cost"]) / s["r_unit"]
                    self.resolve(s, "EXPIRED", t, r, "max hold reached, closed at open", o)
                    break
                sl_hit = (l <= s["sl"]) if d == 1 else (h >= s["sl"])
                tp_hit = (h >= s["tp"]) if d == 1 else (l <= s["tp"])
                if sl_hit:
                    self.resolve(s, "SL", t + iv, -1.0, "stop hit" + (" (same-candle TP unknown order)" if tp_hit else ""), s["sl"])
                    break
                if tp_hit:
                    self.resolve(s, "TP", t + iv, s["net_rr"], "target hit", s["tp"])
                    break

    def step_monitor(self) -> None:
        st = self.state
        self.flush_new()
        rows = st["candles"]["5m"]
        times = [r[0] for r in rows]
        for s in st["signals"].values():
            if is_final(s) or not s["notified"]["new"]:
                continue
            if rows and rows[0][0] > s["replay_ts"] + 3 * TF_MS["5m"] and s["status"] != "PENDING":
                log.warning("replay coverage gap for %s", s["id"])
            self.replay(s, rows, times)
        self.flush_final()
        self.update_learning()
        self.check_breakers()
        cut = self.now - USED_EVENT_TTL_MS
        st["used_events"] = {k: v for k, v in st["used_events"].items() if v >= cut}

    # ------------------------------------------------------------ learning
    def filled_decided(self) -> list:
        out = [s for s in self.state["signals"].values()
               if s["status"] in ("TP", "SL") and s.get("filled") and s.get("r") is not None]
        return sorted(out, key=lambda s: s["resolved_ts"])

    def calibration(self, profile: str, score: int) -> Optional[tuple]:
        near = [s for s in self.filled_decided() if s["profile"] == profile and abs(s["score"] - score) <= CALIB_BAND]
        if len(near) < CALIB_MIN_N:
            return None
        return 100.0 * sum(1 for s in near if s["status"] == "TP") / len(near), len(near)

    def update_learning(self) -> None:
        L = self.state["learning"]
        sigs = self.filled_decided()
        if len(sigs) == L.get("last_n", 0):
            return
        L["last_n"] = len(sigs)
        new: dict = {}
        reasons: dict = {}
        dims = ("setup", "poi", "sweep", "regime", "session", "dir")
        for pname in PROFILES:
            ps = [s for s in sigs if s["profile"] == pname]
            for dim in dims:
                groups: dict = {}
                for s in ps:
                    groups.setdefault(str(s.get(dim)), []).append(s)
                for val, g in groups.items():
                    key = f"{pname}|{dim}={val}"
                    n = len(g)
                    avg = sum(x["r"] for x in g) / n
                    wins = sum(1 for x in g if x["status"] == "TP")
                    adj = 0
                    if n >= LEARN_MIN_N:
                        if avg <= -0.15:
                            adj = min(ADJ_KEY_MAX, max(1, round(-avg * 6)))
                        elif avg >= 0.35 and wilson_lower(wins, n) >= 0.40:
                            adj = -2 if avg >= 0.7 else -1
                    new[key] = adj
                    reasons[key] = f"n={n} avgR={avg:+.2f} wins={wins}"
        old = L["adjustments"]
        for key in set(old) | set(new):
            o, nv = old.get(key, 0), new.get(key, 0)
            if o != nv:
                L["log"].append({"ts": self.now, "key": key, "old": o, "new": nv,
                                 "reason": reasons.get(key, "no data"), "min_n": LEARN_MIN_N})
        L["log"] = L["log"][-LEARN_LOG_MAX:]
        L["adjustments"] = {k: v for k, v in new.items() if v != 0}

    def adjustment(self, keys: list) -> int:
        adj = self.state["learning"]["adjustments"]
        tot = sum(max(ADJ_KEY_MIN, min(ADJ_KEY_MAX, adj.get(k, 0))) for k in keys)
        return max(ADJ_TOTAL_MIN, min(ADJ_TOTAL_MAX, tot))

    def check_breakers(self) -> None:
        sigs = self.filled_decided()
        for pname, br in self.state["breakers"].items():
            if self.now < br["paused_until"]:
                continue
            ps = [s for s in sigs if s["profile"] == pname and s["created_ts"] >= br["since_ts"]]
            streak = 0
            for s in reversed(ps):
                if s["status"] == "SL":
                    streak += 1
                else:
                    break
            recent = ps[-BREAKER_WINDOW:]
            net = sum(s["r"] for s in recent)
            reason = None
            if streak >= CONSEC_LOSS_LIMIT:
                br["paused_until"], reason = self.now + CONSEC_PAUSE_MS, f"{streak} consecutive losses"
            elif len(recent) >= BREAKER_MIN_N and net <= BREAKER_NET_R:
                br["paused_until"], reason = self.now + BREAKER_PAUSE_MS, f"circuit breaker: net {net:+.2f}R over last {len(recent)}"
            if reason:
                br["since_ts"], br["reason"] = self.now, reason
                self.state["learning"]["log"].append({"ts": self.now, "key": f"{pname}|breaker", "old": 0,
                                                      "new": 1, "reason": reason, "min_n": BREAKER_MIN_N})
                self.alert(f"breaker:{pname}", f"{pname} paused: {reason}")

    # ------------------------------------------------------------ analysis
    def open_signals(self) -> list:
        return [s for s in self.state["signals"].values() if s["status"] in ("PENDING", "ACTIVE")]

    def day_r(self) -> float:
        d0 = (self.now // DAY) * DAY
        return sum(s["r"] for s in self.state["signals"].values()
                   if s["status"] in ("TP", "SL", "EXPIRED") and s.get("filled") and s.get("r") is not None
                   and (s.get("resolved_ts") or 0) >= d0)

    def gate(self, prof: Profile) -> Optional[str]:
        st = self.state
        if not self.tg.enabled:
            return "telegram not configured"
        if self.meta is None:
            return "instrument not validated"
        if self.rel.get(prof.name):
            return "data unreliable"
        if entry_blocked(self.now):
            return "market closed / pre-close window"
        br = st["breakers"][prof.name]
        if self.now < br["paused_until"]:
            return f"paused: {br['reason']}"
        if self.day_r() <= DAILY_R_LIMIT:
            return "daily R loss limit"
        op = self.open_signals()
        if len(op) >= MAX_OPEN_TOTAL:
            return "max concurrent signals"
        if sum(1 for s in op if s["profile"] == prof.name) >= prof.max_open:
            return "profile max concurrent signals"
        losses = [s for s in self.filled_decided() if s["profile"] == prof.name and s["status"] == "SL"]
        if losses and self.now < losses[-1]["resolved_ts"] + prof.loss_cooldown_ms:
            return "post-loss cooldown"
        return None

    def reject_candidate(self, prof: Profile, c: dict, regime: str) -> Optional[str]:
        d = c["d"]
        keys = [f"{prof.name}|setup={c['setup']}", f"{prof.name}|poi={c['poi']}", f"{prof.name}|sweep={c['sweep']}",
                f"{prof.name}|regime={c['regime']}", f"{prof.name}|session={c['session']}",
                f"{prof.name}|dir={'LONG' if d == 1 else 'SHORT'}"]
        tight = REGIME_TIGHT.get(regime, 4)
        if (regime == "TREND_BULL" and d == -1) or (regime == "TREND_BEAR" and d == 1):
            tight = 5
        need = prof.min_score + tight + self.adjustment(keys)
        c["need"] = need
        if c["score"] < need:
            return f"score {c['score']} < {need}"
        ukey = f"{prof.name}|{d}|{c['events']['sweep_ts']}|{c['events']['mss_ts']}"
        if ukey in self.state["used_events"]:
            return "event already used"
        c["ukey"] = ukey
        for s in self.open_signals():
            if s["profile"] == prof.name and s["d"] != d:
                return "opposite open signal in profile"
        same = [s for s in self.state["signals"].values()
                if s["profile"] == prof.name and s["d"] == d and s["status"] != "VOID"]
        if same and self.now - max(s["created_ts"] for s in same) < prof.signal_gap_ms:
            return "signal spacing"
        a15 = self.analyzer.I["15m"].atr[-1] or c["atr_ltf"]
        for s in self.state["signals"].values():
            if s["status"] == "VOID" or s["d"] != d or self.now - s["created_ts"] > DUP_WINDOW_MS:
                continue
            if abs(s["ref"] - c["ref"]) <= 0.6 * a15:
                return "near-identical to existing signal"
            if abs(s["tp"] - c["tp"]) <= 0.3 * a15 and abs(s["sl"] - c["sl"]) <= 0.3 * a15:
                return "near-identical to existing signal"
        return None

    def step_analyze(self) -> None:
        st = self.state
        series = {tf: Series(tf, st["candles"][tf]) for tf in TFS if st["candles"][tf]}
        if len(series) < len(TFS):
            log.warning("analysis skipped: missing timeframes")
            return
        self.analyzer = Analyzer(series, self.now, self.spread, self.dec, None)
        for name, prof in PROFILES.items():
            diag: Counter = Counter()
            why = self.gate(prof)
            try:
                regime = self.analyzer.regime(prof)
                bias = bias_from_swings(self.analyzer.view(prof.htf, 1, prof.n_htf).sw)
            except Exception as e:  # noqa: BLE001
                log.error("%s regime/bias failed: %s", name, e)
                continue
            st["machines"][name] = {"ts": self.now, "regime": regime, "bias": bias,
                                    "gate": why, "stages": {}}
            if why:
                log.info("%s: no new signals (%s)", name, why)
                continue
            cands = []
            for d in (1, -1):
                cands += self.analyzer.scan(prof, d, bias, regime, diag)
            st["machines"][name]["stages"] = dict(diag)
            ranked = sorted(cands, key=lambda c: (c["score"] - 5 * c["dist"], c["events"]["entry_ts"]), reverse=True)
            chosen = None
            rej: Counter = Counter()
            for c in ranked:
                reason = self.reject_candidate(prof, c, regime)
                if reason:
                    log.info("%s candidate rejected: %s", name, reason)
                    rej["score_below_need" if reason.startswith("score") else reason] += 1
                    continue
                chosen = c
                break
            st["machines"][name]["rejects"] = dict(rej)
            log.info("%s regime=%s bias=%s stages=%s -> %s", name, regime, bias, dict(diag),
                     "signal" if chosen else "none")
            if chosen:
                self.emit(prof, chosen)

    def emit(self, prof: Profile, c: dict) -> None:
        st = self.state
        st["counters"]["seq"] += 1
        h = hashlib.sha1(c["ukey"].encode()).hexdigest()[:6]
        sid = f"AUR-{prof.name[:2]}-{utc_dt(self.now).strftime('%Y%m%d%H%M')}-{st['counters']['seq']}-{h}"
        d = c["d"]
        valid_from = c["events"]["entry_ts"]
        sig = {
            "id": sid, "profile": prof.name, "d": d, "dir": "LONG" if d == 1 else "SHORT",
            "created_ts": self.now, "valid_from_ts": valid_from, "replay_ts": valid_from - 1,
            "expires_ts": min(self.now + prof.pending_expiry_ms, next_close_start(self.now)),
            "max_hold_ms": prof.max_hold_ms, "status": "PENDING", "filled": False, "fill_ts": None,
            "resolved_ts": None, "r": None, "exit_px": None, "reason": "",
            "entry_lo": c["lo"], "entry_hi": c["hi"], "ref": c["ref"], "sl": c["sl"], "tp": c["tp"],
            "risk": c["risk"], "cost": c["cost"], "r_unit": c["risk"] + c["cost"], "net_rr": round(c["rr"], 4),
            "score": c["score"], "breakdown": c["breakdown"], "need": c.get("need"),
            "regime": c["regime"], "setup": c["setup"], "poi": c["poi"], "sweep": c["sweep"],
            "zone": c["zone"], "session": c["session"], "smc": c["smc"], "events": c["events"],
            "tp_kind": c["tp_kind"], "dec": self.dec, "engine_version": ENGINE_VERSION,
            "notified": {"new": False, "final": False},
        }
        st["signals"][sid] = sig
        st["used_events"][c["ukey"]] = self.now
        st["counters"]["last_signal_ts"] = self.now
        self.save()
        if self._deliver_new(sig):
            log.info("signal sent: %s", sid)
        else:
            log.warning("signal %s stored but not delivered; will retry within TTL", sid)

    # ------------------------------------------------------------ diagnostics
    @staticmethod
    def funnel_line(m: dict) -> str:
        parts = [f"regime={m.get('regime')} bias={m.get('bias')}"]
        if m.get("gate"):
            parts.append(f"GATE={m['gate']}")
        stg = m.get("stages") or {}
        if stg:
            parts.append("stages " + " ".join(f"{k}={v}" for k, v in sorted(stg.items(), key=lambda kv: -kv[1])[:8]))
        rj = m.get("rejects") or {}
        if rj:
            parts.append("rejected " + " ".join(f"{k}={v}" for k, v in sorted(rj.items(), key=lambda kv: -kv[1])[:4]))
        return " | ".join(parts)

    def check_silence(self) -> None:
        st = self.state
        created = [s["created_ts"] for s in st["signals"].values()]
        last = st["counters"].get("last_signal_ts") or (max(created) if created else st["created_ts"])
        if market_closed(self.now) or self.now - last < SILENCE_ALERT_MS:
            return
        lines = [f"No signal for {(self.now - last) / HOUR:.0f}h (engine is running)."]
        if not self.tg.enabled:
            lines.append("Telegram is NOT configured (TG_BOT_TOKEN/TG_CHAT_ID) - signals cannot be sent.")
        for name, m in st["machines"].items():
            lines.append(f"{name}: {self.funnel_line(m)}")
        self.alert("silence", "\n".join(lines), gap=SILENCE_GAP_MS)

    # ------------------------------------------------------------ stats / summary
    def step_stats(self) -> None:
        sigs = list(self.state["signals"].values())
        st = compute_stats(sigs)
        self.state["last_run"]["stats"] = {k: (None if isinstance(v, float) and not math.isfinite(v) else v)
                                           for k, v in st.items()}
        log.info("lifetime: %s", stats_line(st))

    def step_summary(self) -> None:
        st = self.state
        today = utc_date(self.now)
        due = today if utc_dt(self.now).hour >= SUMMARY_HOUR_UTC else utc_date(self.now - DAY)
        last = st["summary"]["last_date"]
        if last and due <= last:
            return
        if not last and utc_dt(self.now).hour < SUMMARY_HOUR_UTC and not st["signals"]:
            return
        d_dt = datetime.strptime(due, "%Y-%m-%d").replace(tzinfo=timezone.utc)
        d0 = int(d_dt.timestamp() * 1000)
        sigs = list(st["signals"].values())
        resolved_today = [s for s in real_signals(sigs) if is_final(s) and d0 <= (s.get("resolved_ts") or 0) < d0 + DAY]
        issued = sum(1 for s in real_signals(sigs) if d0 <= s["created_ts"] < d0 + DAY)
        ds, ls_ = compute_stats(resolved_today), compute_stats(sigs)
        lines = [f"<b>GOLD DAILY SUMMARY | {due} UTC</b>",
                 f"Issued: {issued} | Open: {ls_['open']}",
                 f"Day resolved: {ds['resolved']} | {ds['tp']}W/{ds['sl']}L | net {fmt_r(ds['net_r'])} | "
                 f"unfilled-expired {ds['expired_unfilled']} | invalidated {ds['invalidated']}",
                 "", "<b>Lifetime</b>", esc(stats_line(ls_)),
                 f"Fill rate {fmt_pct(ls_['fill_rate'])} | Expiry rate {fmt_pct(ls_['expiry_rate'])} | "
                 f"timeouts after fill {ls_['time_exits']}"]
        for pname in PROFILES:
            ps = compute_stats([s for s in sigs if s["profile"] == pname])
            lines.append(esc(f"{pname}: {stats_line(ps)}"))
        for dname in ("LONG", "SHORT"):
            b = breakdown(sigs, "dir").get(dname)
            if b:
                lines.append(esc(f"{dname}: {b['tp']}W/{b['sl']}L net {fmt_r(b['net_r'])}"))
        for pname, m in st["machines"].items():
            lines.append(esc(f"{pname} funnel: {self.funnel_line(m)}"))
        lines.append("")
        lines.append(f"{ENGINE_NAME} v{ENGINE_VERSION}")
        if self.tg.send("\n".join(lines)):
            st["summary"]["last_date"] = due


# ============================================================================
# ENTRY POINT
# ============================================================================
def dump_funnel() -> int:
    try:
        with open(STATE_FILE, "r", encoding="utf-8") as f:
            st = json.load(f)
    except (OSError, ValueError) as e:
        print(f"cannot read {STATE_FILE}: {e}")
        return 1
    lr = st.get("last_run", {})
    print(f"{ENGINE_NAME} funnel | runs={st.get('run_count')} | last run {manila_str(lr['ts']) if lr.get('ts') else 'n/a'} Manila")
    for i in lr.get("issues", []):
        print("  issue:", i)
    ls = st.get("counters", {}).get("last_signal_ts")
    print("  last signal:", manila_str(ls) + " Manila" if ls else "never")
    print("  telegram configured:", bool(os.environ.get("TG_BOT_TOKEN") and os.environ.get("TG_CHAT_ID")))
    for name, m in st.get("machines", {}).items():
        print(f"  {name}: {Engine.funnel_line(m)}")
    return 0


def main() -> int:
    if "--dump-funnel" in sys.argv:
        return dump_funnel()
    logging.basicConfig(level=logging.INFO, stream=sys.stdout,
                        format="%(asctime)s %(levelname)s %(message)s")
    return Engine().run()


if __name__ == "__main__":
    sys.exit(main())
