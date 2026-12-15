#!/usr/bin/env python3
"""FLASHPOINT 1.1.3 - xyz:GOLD signal engine (Hyperliquid), ported from Pine v6.

Run once per scheduler tick (every 5 min):   python flashpoint.py
Tools:  --replay TF | --parity TF file.csv [--htf-csv file4h.csv] | --dump-funnel | --test | --offline
        --msb-guard dead|lagged  (override SMC.msb_guard; use with --parity/--replay to settle the ta.change question)
Env:    TG_BOT_TOKEN, TG_CHAT_ID (required to send), FLASHPOINT_DIR (state dir, default: script dir),
        FLASHPOINT_HEARTBEAT_URL (optional dead-man's-switch URL, GET after every completed run)
Pine is the source of truth; places where the port had to interpret Pine are tagged "# DECISION:".
"""
from __future__ import annotations

import argparse
import bisect
import csv
import html
import json
import logging
import math
import os
import random
import shutil
import sys
import tempfile
import time
import unittest
from collections import Counter
from dataclasses import dataclass, field, replace as dc_replace
from datetime import datetime, timedelta, timezone
from typing import Any

import requests

try:  # single-instance lock (POSIX only; silently skipped elsewhere)
    import fcntl
except ImportError:  # pragma: no cover
    fcntl = None

# =============================================================================
# CONFIG (every setting lives here)
# =============================================================================


@dataclass(frozen=True)
class OttParams:
    src: str = "close"      # only "close" is supported
    length: int = 2
    percent: float = 1.4
    ma_type: str = "VAR"    # "VAR" | "WWMA"


@dataclass(frozen=True)
class SmcConfig:
    # internal OTT: also drives the 4h filter (Pine defaults: close, 2, 1.4, VAR)
    ott: OttParams = field(default_factory=lambda: OttParams("close", 2, 1.4, "VAR"))
    use_htf: bool = True
    htf_tf: str = "4h"              # Pine input 240
    req_htf: bool = True            # hard-require HTF agreement
    req_ltf: bool = True            # require LTF OTT agreement (Pine default on)
    max_touches: int = 2            # "max retests"
    min_score: int = 4
    sweep_len: int = 10
    use_atr_filter: bool = True
    atr_len: int = 14
    atr_min_mult: float = 0.3
    atr_max_mult: float = 3.0
    use_rr_filter: bool = True
    min_rr: float = 1.5
    sl_buffer_pct: float = 0.1
    # Pine defaults (Appendix A)
    zigzag_len: int = 9
    fib_factor: float = 0.33
    use_ote: bool = True
    ote_depth: float = 0.79         # oteTop/oteBot use (1 - 0.79)
    req_rejection: bool = True
    bb_req_rejection: bool = True
    require_fvg: bool = False
    use_confluence: bool = True
    confluence_only: bool = False
    show_bu_ob: bool = True
    show_bu_bb: bool = True
    show_be_ob: bool = True
    show_be_bb: bool = True
    max_zones: int = 16
    # DECISION: Pine reads ta.change(msb_market) BEFORE msb_market is reassigned on the same bar.
    # "dead"   = change is always 0 -> valuewhen never fires -> the "unchanged since last flip" guard is inert.
    # "lagged" = change sees the previous bar's flip (alternative reading of Pine's ta.* runtime).
    # Default "dead" (series-history semantics). Use --parity against your chart to confirm.
    msb_guard: str = "dead"


@dataclass(frozen=True)
class OttSignalConfig:
    ott: OttParams = field(default_factory=lambda: OttParams("close", 7, 1.4, "WWMA"))
    support_cross_signals: bool = True      # crossover/crossunder(MAvg, OTT[2])
    price_cross_signals: bool = False       # off (not defined in Appendix A; must stay False)
    color_change_signals: bool = False      # off (not defined in Appendix A; must stay False)


@dataclass(frozen=True)
class EngineConfig:
    timeframes: tuple = ("5m", "15m", "1h")
    htf_timeframe: str = "4h"
    tracking_timeframe: str = "5m"          # candles used to resolve TP/SL
    min_bars: int = 3000                    # closed bars cached per signal TF (at least)
    htf_min_bars: int = 500                 # closed 4h bars cached (at least)
    min_valid_bars: int = 300               # below this a TF is "bad data"
    min_valid_htf_bars: int = 200           # from MIDAS (stricter than the old 60): OTT trailing state needs history
    stale_bars: int = 1                     # from MIDAS: data may lag this many bars (cron can fire before the last candle posts)
    gap_tolerance: int = 0                  # from MIDAS: missing open-market bars tolerated inside the recent window
    gap_check_bars: int = 200               # DECISION: gaps only block when inside the most recent N bars
    page_bars: int = 1000                   # candles requested per API page
    send_window_s: int = 20 * 60            # send only bars closed within this window
    entry_freshness: bool = True            # skip a signal whose entry is no longer near the market at send time
    max_chase_r: float = 0.25               # skip if price already ran this many R beyond entry (in trade direction)
    max_adverse_r: float = 0.5              # skip if price moved this many R against entry (toward SL)
    limit_near_market: bool = True          # SMC entry = limit placed at the live touch (not the stale bar close), so it fills
    limit_cross_pct: float = 0.01           # % placed THROUGH the touch (long: above ask, short: below bid) to guarantee a fill
    block_when_market_closed: bool = True   # block new signals when market_closed or Fri >= 19:00 UTC
    fee_per_side_pct: float = 0.03          # reporting only, never gates signals
    notify_results: bool = True             # message when a tracked SMC signal resolves
    track_ott_only: bool = True             # paper-track OTT-only signals so the summary can report their win rate
    ott_only_tp_r: float = 1.5              # ASSUMED rule for OTT-only: SL = OTT line, TP = this many R. Reporting only.
    no_signal_alert_hours: float = 48.0
    # DECISION: count only market-open hours, otherwise every weekend would raise the alert
    no_signal_open_hours_only: bool = True
    no_signal_realert_s: int = 24 * 3600
    health_min_interval_s: int = 6 * 3600
    summary_hour_utc: int = 21
    price_display_decimals: int = 1         # decimals shown for Entry/SL/TP/prices in Telegram (display only)
    sent_keep_days: int = 7
    closed_trades_keep: int = 1000
    run_deadline_s: int = 240               # PATCH #7: hard wall-clock budget for API calls in one run (< scheduler tick)
    hung_alert_s: int = 900                 # PATCH #7: lock held longer than this -> previous run is considered hung
    hung_realert_s: int = 6 * 3600
    settle_s: int = 10                      # PATCH #4: wait this long after a bar boundary so the exchange finalizes the candle
    crash_realert_s: int = 3600             # PATCH hygiene: unhandled-exception alert rate limit


SMC = SmcConfig()
OTT_SIG = OttSignalConfig()
ENG = EngineConfig()

TF_MS = {"5m": 300_000, "15m": 900_000, "1h": 3_600_000, "4h": 14_400_000}
DAY_MS = 86_400_000
WEEK_MS = 7 * DAY_MS

DATA_DIR = os.environ.get("FLASHPOINT_DIR") or os.path.dirname(os.path.abspath(__file__))
STATE_PATH = os.path.join(DATA_DIR, "state.json")
CANDLE_PATH = os.path.join(DATA_DIR, "candle_cache.json")
LOCK_PATH = os.path.join(DATA_DIR, "flashpoint.lock")
HUNG_PATH = os.path.join(DATA_DIR, "flashpoint.hung")
CRASH_PATH = os.path.join(DATA_DIR, "flashpoint.crash")

log = logging.getLogger("flashpoint")
PHT = timezone(timedelta(hours=8))
PRICE_DEC = 1  # replaced at runtime from the instrument meta (capped by ENG.price_display_decimals)

# =============================================================================
# APPENDIX B (unchanged apart from imports above)
# =============================================================================
HL_URL = "https://api.hyperliquid.xyz/info"
DEX, COIN = "xyz", "xyz:GOLD"
MAX_CANDLE_RANGE = 0.08
ENGINE_NAME, ENGINE_VERSION = "FLASHPOINT", "1.1.3"

def settle_delay_s(now_ms: int) -> float:
    """PATCH #4: seconds to wait so the just-closed candle is final. Every TF boundary is a multiple of 5m,
    so one check covers all timeframes. Waiting (not skipping) keeps alert latency at ~settle_s."""
    since = now_ms % min(TF_MS.values())
    return max(0.0, (ENG.settle_s * 1000 - since) / 1000)


def utc_dt(ms: int) -> datetime:
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc)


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
        self.deadline: float | None = None      # time.monotonic() value; None = no limit

    def _remaining(self):
        return None if self.deadline is None else self.deadline - time.monotonic()

    def _check_deadline(self) -> None:
        r = self._remaining()
        if r is not None and r <= 0:
            raise ApiError("run deadline exceeded")

    def _sleep(self, secs: float) -> None:
        r = self._remaining()
        time.sleep(max(0.0, secs if r is None else min(secs, r)))

    def post(self, payload: dict) -> Any:
        err: Any = None
        for a in range(self.RETRIES):
            self._check_deadline()
            gap = self.MIN_GAP - (time.monotonic() - self._last)
            if gap > 0:
                time.sleep(gap)
            self._last = time.monotonic()
            try:
                r = self.s.post(HL_URL, json=payload, timeout=(5, 20))
            except requests.RequestException as e:
                err = e
                self._sleep(min(30.0, 2 ** a + random.random()))
                continue
            if r.status_code == 429:
                try:
                    delay = float(r.headers.get("Retry-After", ""))
                except ValueError:
                    delay = min(60.0, 4.0 * 2 ** a)
                err = ApiError("HTTP 429")
                self._sleep(min(delay, 60.0))
                continue
            if r.status_code >= 500:
                err = ApiError(f"HTTP {r.status_code}")
                self._sleep(min(30.0, 2 ** a + random.random()))
                continue
            if r.status_code >= 400:
                raise ApiError(f"HTTP {r.status_code}: {r.text[:200]}")
            try:
                return r.json()
            except ValueError as e:
                err = e
                self._sleep(min(30.0, 2 ** a + random.random()))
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


def safe_truncate(text: str, limit: int = 4000) -> str:
    """PATCH hygiene: cut at a line break so no HTML tag is split (a split tag = permanent HTTP 400 retry loop)."""
    if len(text) <= limit:
        return text
    cut = text.rfind("\n", 0, limit - 2)
    return text[:cut if cut > 0 else limit - 2] + "\n…"


class Telegram:
    def __init__(self) -> None:
        self.token = os.environ.get("TG_BOT_TOKEN", "").strip()
        self.chat = os.environ.get("TG_CHAT_ID", "").strip()
        self.enabled = bool(self.token and self.chat)

    last_id = None      # message_id of the most recent successful send (used to thread result replies)

    def send(self, text: str, reply_to: int | None = None) -> bool:
        if not self.enabled:
            log.warning("telegram disabled: missing TG_BOT_TOKEN/TG_CHAT_ID")
            return False
        self.last_id = None
        url = f"https://api.telegram.org/bot{self.token}/sendMessage"
        body = {"chat_id": self.chat, "text": safe_truncate(text), "parse_mode": "HTML",
                "disable_web_page_preview": True}
        if reply_to:                    # thread under the original signal; still sends if that message was deleted
            body["reply_parameters"] = {"message_id": int(reply_to), "allow_sending_without_reply": True}
        for a in range(4):
            try:
                r = requests.post(url, json=body, timeout=(5, 20))
            except requests.RequestException as e:
                log.warning("telegram network error: %s", type(e).__name__)
                time.sleep(min(20.0, 2 ** a + random.random()))
                continue
            if r.status_code == 200:
                try:
                    self.last_id = int(r.json()["result"]["message_id"])
                except (ValueError, KeyError, TypeError):
                    self.last_id = None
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


# =============================================================================
# SMALL HELPERS
# =============================================================================
esc = html.escape


def fmt_utc(ms: int) -> str:
    return utc_dt(ms).strftime("%Y-%m-%d %H:%M")


def fmt_pht(ms: int) -> str:
    return utc_dt(ms).astimezone(PHT).strftime("%Y-%m-%d %H:%M")


def fmt_px(x) -> str:
    return "n/a" if x is None else f"{x:.{PRICE_DEC}f}"


def week_floor(ms: int) -> int:
    """Monday 00:00 UTC at or before ms (epoch day 0 is a Thursday)."""
    off = 4 * DAY_MS
    return ((ms - off) // WEEK_MS) * WEEK_MS + off


def lt(a, b) -> bool:
    return a is not None and b is not None and a < b


def validate_config() -> None:
    for p in (SMC.ott, OTT_SIG.ott):
        if p.src != "close":
            raise ValueError("only OTT src=close is supported")
        if p.ma_type not in ("VAR", "WWMA"):
            raise ValueError(f"OTT ma_type {p.ma_type!r} not supported (VAR, WWMA only)")
    if OTT_SIG.price_cross_signals or OTT_SIG.color_change_signals:
        raise ValueError("price-cross / color-change OTT signals are not defined in Appendix A; keep them False")
    if SMC.htf_tf != ENG.htf_timeframe:      # PATCH hygiene: SMC.htf_tf was dead config; now it must agree with the engine
        raise ValueError(f"SMC.htf_tf ({SMC.htf_tf}) must equal ENG.htf_timeframe ({ENG.htf_timeframe})")
    if SMC.msb_guard not in ("dead", "lagged"):
        raise ValueError("msb_guard must be 'dead' or 'lagged'")
    for tf in ENG.timeframes + (ENG.htf_timeframe, ENG.tracking_timeframe):
        if tf not in TF_MS:
            raise ValueError(f"unknown timeframe {tf}")


# =============================================================================
# PINE PRIMITIVES
# =============================================================================
def pine_range(a, b):
    """Pine `for i = a to b`: inclusive, counts DOWN when a > b. na bound -> no iterations (DECISION)."""
    if a is None or b is None:
        return range(0)
    a, b = int(a), int(b)
    return range(a, b + 1) if a <= b else range(a, b - 1, -1)


def scan_last(a, b, pred):
    """Visit pine_range(a, b) in order; the LAST visited i with pred(i) wins."""
    last = None
    for i in pine_range(a, b):
        if pred(i):
            last = i
    return last


class Ott:
    """Port of f_ott. update(s) -> (mavg, line = ott[2], line_prev = ott[3]). na is None."""

    def __init__(self, p: OttParams) -> None:
        if p.src != "close":
            raise ValueError("only src=close supported")
        if p.ma_type not in ("VAR", "WWMA"):
            raise ValueError(f"ma_type {p.ma_type} not supported")
        self.p = p
        self.valpha = 2.0 / (p.length + 1)
        self.wwalpha = 1.0 / p.length
        self.src: list = []
        self.vud: list = []
        self.vdd: list = []
        self.mavg: list = []
        self.ott: list = []     # raw ott per bar (un-shifted)
        self._var = 0.0         # nz(maVAR[1])
        self._ww = 0.0          # nz(maWWMA[1])
        self._ls = None
        self._ss = None
        self._dir = None

    def update(self, s: float):
        prev = self.src[-1] if self.src else None
        vud1 = s - prev if (prev is not None and s > prev) else 0.0
        vdd1 = prev - s if (prev is not None and s < prev) else 0.0
        self.src.append(s)
        self.vud.append(vud1)
        self.vdd.append(vdd1)
        if len(self.vud) >= 9:                      # math.sum(x, 9) is na before 9 bars -> nz() -> 0
            v_ud, v_dd = sum(self.vud[-9:]), sum(self.vdd[-9:])
            den = v_ud + v_dd
            cmo = (v_ud - v_dd) / den if den != 0 else 0.0   # x/0 -> na -> nz -> 0
        else:
            cmo = 0.0
        a = self.valpha * abs(cmo)
        ma_var = a * s + (1 - a) * self._var
        ma_ww = self.wwalpha * s + (1 - self.wwalpha) * self._ww
        self._var, self._ww = ma_var, ma_ww
        mavg = ma_var if self.p.ma_type == "VAR" else ma_ww

        fark = mavg * self.p.percent * 0.01
        long_stop = mavg - fark
        ls_prev = self._ls if self._ls is not None else long_stop
        if mavg > ls_prev:
            long_stop = max(long_stop, ls_prev)
        short_stop = mavg + fark
        ss_prev = self._ss if self._ss is not None else short_stop
        if mavg < ss_prev:
            short_stop = min(short_stop, ss_prev)
        d = self._dir if self._dir is not None else 1
        if d == -1 and mavg > ss_prev:
            d = 1
        elif d == 1 and mavg < ls_prev:
            d = -1
        mt = long_stop if d == 1 else short_stop
        pct = self.p.percent
        ott = mt * (200 + pct) / 200 if mavg > mt else mt * (200 - pct) / 200
        self._ls, self._ss, self._dir = long_stop, short_stop, d
        self.mavg.append(mavg)
        self.ott.append(ott)
        t = len(self.ott) - 1
        line = self.ott[t - 2] if t >= 2 else None
        line_prev = self.ott[t - 3] if t >= 3 else None
        return mavg, line, line_prev


def build_htf(ltf_ts: list, h4_rows: list, p: OttParams, h4_ms: int):
    """request.security(..., [m[1], o[1]], lookahead_on) with o = ott[2].
    An LTF bar inside 4h bar k sees closed bar j = k-1: (mavg[j], ott_raw[j-2]). h4_rows = CLOSED bars only."""
    ott = Ott(p)
    for r in h4_rows:
        ott.update(r[4])
    h4_t = [r[0] for r in h4_rows]
    out_ma, out_line = [], []
    for ts in ltf_ts:
        p_idx = bisect.bisect_right(h4_t, ts) - 1           # last 4h bar opened at or before ts
        if p_idx >= 0 and h4_t[p_idx] + h4_ms > ts:
            j = p_idx - 1                                   # ts is inside bar p_idx (= k): use k-1
        else:
            j = p_idx                                       # bar k is still forming / absent: last closed bar
        out_ma.append(ott.mavg[j] if j >= 0 else None)
        out_line.append(ott.ott[j - 2] if j >= 2 else None)
    return out_ma, out_line


def run_ott_signals(rows: list, tf: str, tf_ms: int, cfg: OttSignalConfig, trace: bool = False):
    """Standalone OTT: crossover/crossunder(MAvg, OTT[2])."""
    ott = Ott(cfg.ott)
    sigs, tr = [], []
    for t, r in enumerate(rows):
        m, line, line_prev = ott.update(r[4])
        mp = ott.mavg[t - 1] if t >= 1 else None
        up = dn = False
        if cfg.support_cross_signals and None not in (m, line, mp, line_prev):
            up = m > line and mp <= line_prev           # ta.crossover
            dn = m < line and mp >= line_prev           # ta.crossunder
        if up or dn:
            sigs.append({"type": "OTT", "tf": tf, "bar_index": t, "bar_ms": r[0], "close_ms": r[0] + tf_ms,
                         "dir": 1 if up else -1, "price": r[4], "mavg": m, "ott": line, "zone_id": None})
        if trace:
            tr.append((m, line, 1 if up else (-1 if dn else 0)))
    return sigs, tr


# =============================================================================
# SMC ENGINE (market structure + zones)
# =============================================================================
class Zone:
    __slots__ = ("d", "is_bb", "lbl", "fvg", "conf", "touches", "inside", "fired",
                 "top", "bot", "ote_top", "ote_bot", "created_ms", "bar_index")

    def __init__(self, d, is_bb, lbl, fvg, top, bot, created_ms, bar_index, ote_depth):
        h = top - bot
        self.d, self.is_bb, self.lbl, self.fvg = d, is_bb, lbl, fvg
        self.conf, self.touches, self.inside, self.fired = False, 0, False, False
        self.top, self.bot = top, bot
        self.ote_top = bot + h * (1 - ote_depth) if d == 1 else top
        self.ote_bot = bot if d == 1 else top - h * (1 - ote_depth)
        self.created_ms, self.bar_index = created_ms, bar_index

    @property
    def zone_id(self) -> str:
        return f"{self.created_ms}:{self.lbl}"


class SmcEngine:
    def __init__(self, cfg: SmcConfig, tf: str, tf_ms: int, trace: bool = False) -> None:
        self.cfg, self.tf, self.tf_ms, self.want_trace = cfg, tf, tf_ms, trace
        self.ott = Ott(cfg.ott)
        self.T: list = []
        self.O: list = []
        self.H: list = []
        self.L: list = []
        self.C: list = []
        self.to_up: list = []
        self.to_dn: list = []
        self.trend = 1
        self.trend_prev = None
        self.bs_up = self.bs_dn = self.bs_lowm = self.bs_highm = None
        self.hp: list = [None] * 5      # array.new<float>(5) starts with 5 na entries
        self.hi: list = [None] * 5
        self.lp: list = [None] * 5
        self.li: list = [None] * 5
        self.market = 1
        self.market_prev = None
        self.flip_prev = False
        self.last_l0 = self.last_h0 = None
        self.l0i_hist: list = []
        self.h0i_hist: list = []
        self.bu_ob = self.be_ob = self.be_bb = self.bu_bb = 0     # var int = bar_index on bar 0
        self.tr: list = []
        self.atr = None
        self.zones: list = []
        self.signals: list = []
        self.funnel: Counter = Counter()
        self.trace: list = []

    # ---- helpers -----------------------------------------------------------
    def _scan(self, a, b, t, bearish):
        """for i = a to b: if candle[i] matches -> idx := i  (last visited match wins, so search backwards)."""
        O, C = self.O, self.C
        for i in reversed(pine_range(a, b)):
            if 0 <= i <= t:
                if (O[i] > C[i]) if bearish else (O[i] < C[i]):
                    return i
        return None

    def _fvg(self, t, d, lookback):
        H, L = self.H, self.L
        for i in range(0, lookback + 1):
            a, b = t - i, t - i - 2
            if a < 0 or b < 0:
                continue
            if (d == 1 and L[a] > H[b]) or (d == -1 and H[a] < L[b]):
                return True
        return False

    def _confluence(self):
        zs = self.zones
        if len(zs) > 1:
            n = zs[-1]
            for z in zs[:-1]:
                if z.d == n.d and z.is_bb != n.is_bb and z.bot <= n.top and z.top >= n.bot:
                    z.conf = True
                    n.conf = True

    def _add_zone(self, t, ts, d, is_bb, lbl, idx):
        since = t - idx
        fvg = self._fvg(t, d, since + 3)
        z = Zone(d, is_bb, lbl, fvg, self.H[idx], self.L[idx], ts, t, self.cfg.ote_depth)
        self.zones.append(z)
        self.funnel["zone_created"] += 1
        if self.cfg.use_confluence:
            self._confluence()
        while len(self.zones) > self.cfg.max_zones:
            self.zones.pop(0)
            self.funnel["zone_cap_dropped"] += 1

    # ---- one closed bar ------------------------------------------------------
    def step(self, ts, o, h, l, c, htf_ma, htf_ott):
        cfg = self.cfg
        Zl = cfg.zigzag_len
        O, H, L, C = self.O, self.H, self.L, self.C
        t = len(self.T)
        self.T.append(ts)
        O.append(o)
        H.append(h)
        L.append(l)
        C.append(c)

        # OTT / HTF filter
        mavg, line, _ = self.ott.update(c)
        ott_bull = mavg is not None and line is not None and mavg > line
        ott_bear = mavg is not None and line is not None and mavg < line
        if cfg.use_htf:
            have = htf_ma is not None and htf_ott is not None
            htf_bull = have and htf_ma > htf_ott
            htf_bear = have and htf_ma < htf_ott
        else:
            htf_bull = htf_bear = True

        # --- market structure ---
        hi_n = max(H[t - Zl + 1:t + 1]) if t + 1 >= Zl else None      # ta.highest(len): na until len bars
        lo_n = min(L[t - Zl + 1:t + 1]) if t + 1 >= Zl else None
        to_up = hi_n is not None and h >= hi_n
        to_dn = lo_n is not None and l <= lo_n
        trend = self.trend
        if trend == 1 and to_dn:
            trend = -1
        elif trend == -1 and to_up:
            trend = 1
        prev_up = self.to_up[-1] if t >= 1 else False                 # msb_to_up[1]
        prev_dn = self.to_dn[-1] if t >= 1 else False
        self.to_up.append(to_up)
        self.to_dn.append(to_dn)
        self.bs_up = 0 if prev_up else (self.bs_up + 1 if self.bs_up is not None else None)
        self.bs_dn = 0 if prev_dn else (self.bs_dn + 1 if self.bs_dn is not None else None)

        n_lo = self.bs_up if (self.bs_up is not None and self.bs_up > 0) else 1
        low_val = min(L[t - n_lo + 1:t + 1]) if t + 1 >= n_lo else None
        m_lo = low_val is not None and low_val == l
        self.bs_lowm = 0 if m_lo else (self.bs_lowm + 1 if self.bs_lowm is not None else None)
        low_index = t - self.bs_lowm if self.bs_lowm is not None else None

        n_hi = self.bs_dn if (self.bs_dn is not None and self.bs_dn > 0) else 1
        high_val = max(H[t - n_hi + 1:t + 1]) if t + 1 >= n_hi else None
        m_hi = high_val is not None and high_val == h
        self.bs_highm = 0 if m_hi else (self.bs_highm + 1 if self.bs_highm is not None else None)
        high_index = t - self.bs_highm if self.bs_highm is not None else None

        # DECISION: ta.change on bar 0 is na and `na != 0` is treated as false
        if self.trend_prev is not None and trend != self.trend_prev:
            if trend == 1:
                self.lp.append(low_val)
                self.li.append(low_index)
                if len(self.lp) > 20:
                    self.lp.pop(0)
                    self.li.pop(0)
            if trend == -1:
                self.hp.append(high_val)
                self.hi.append(high_index)
                if len(self.hp) > 20:
                    self.hp.pop(0)
                    self.hi.pop(0)
        self.trend_prev = self.trend = trend

        h0, h0i, h1, h1i = self.hp[-1], self.hi[-1], self.hp[-2], self.hi[-2]
        l0, l0i, l1, l1i = self.lp[-1], self.li[-1], self.lp[-2], self.li[-2]
        l0i_z = self.l0i_hist[t - Zl] if t - Zl >= 0 else None        # msb_l0i[zigzag_len]
        h0i_z = self.h0i_hist[t - Zl] if t - Zl >= 0 else None
        self.l0i_hist.append(l0i)
        self.h0i_hist.append(h0i)

        # msb_last_l0/h0 = valuewhen(ta.change(msb_market) != 0, ...) evaluated BEFORE msb_market is reassigned
        if cfg.msb_guard == "lagged" and self.flip_prev:
            self.last_l0, self.last_h0 = l0, h0
        keep = ((self.last_l0 is not None and l0 is not None and self.last_l0 == l0) or
                (self.last_h0 is not None and h0 is not None and self.last_h0 == h0))
        mk = self.market
        if not keep:
            fib = cfg.fib_factor
            if (mk == 1 and None not in (l0, l1, h0) and l0 < l1 and l0 < l1 - abs(h0 - l1) * fib):
                mk = -1
            elif (mk == -1 and None not in (h0, h1, l0) and h0 > h1 and h0 > h1 + abs(h1 - l0) * fib):
                mk = 1
        flip = self.market_prev is not None and mk != self.market_prev
        self.flip_prev = flip
        self.market_prev = self.market = mk

        # OB / BB index searches (run on every bar, absolute bar indexes)
        r = self._scan(h1i, l0i_z, t, True)
        if r is not None:
            self.bu_ob = r
        r = self._scan(l1i, h0i_z, t, False)
        if r is not None:
            self.be_ob = r
        r = self._scan(None if h1i is None else h1i - Zl, l1i, t, True)
        if r is not None:
            self.be_bb = r
        r = self._scan(None if l1i is None else l1i - Zl, h1i, t, False)
        if r is not None:
            self.bu_bb = r

        # --- zones: create on flip ---
        if flip:
            self.funnel["struct_flip_bull" if mk == 1 else "struct_flip_bear"] += 1
            if mk == 1:
                if cfg.show_bu_ob:
                    self._add_zone(t, ts, 1, False, "Bu-OB", self.bu_ob)
                if cfg.show_bu_bb:
                    self._add_zone(t, ts, 1, True, "Bu-BB" if lt(l0, l1) else "Bu-MB", self.bu_bb)
            else:
                if cfg.show_be_ob:
                    self._add_zone(t, ts, -1, False, "Be-OB", self.be_ob)
                if cfg.show_be_bb:
                    self._add_zone(t, ts, -1, True, "Be-BB" if (h0 is not None and h1 is not None and h0 > h1) else "Be-MB", self.be_bb)

        # --- ATR(14) = RMA(tr, 14) seeded with SMA; tr(true): bar 0 = high-low ---
        pc = C[t - 1] if t >= 1 else None
        tr = h - l if pc is None else max(h - l, abs(h - pc), abs(l - pc))
        self.tr.append(tr)
        n = len(self.tr)
        L14 = cfg.atr_len
        if n < L14:
            self.atr = None
        elif n == L14:
            self.atr = sum(self.tr) / L14
        else:
            self.atr = (self.atr * (L14 - 1) + tr) / L14
        S = cfg.sweep_len
        sweep_lo = min(L[t - S:t]) if t >= S else None                # ta.lowest(low, S)[1]
        sweep_hi = max(H[t - S:t]) if t >= S else None
        eq = (h0 + l0) / 2.0 if (h0 is not None and l0 is not None) else None

        ctx = {"ott_bull": ott_bull, "ott_bear": ott_bear, "htf_bull": htf_bull, "htf_bear": htf_bear,
               "atr": self.atr, "sweep_lo": sweep_lo, "sweep_hi": sweep_hi, "eq": eq, "h0": h0, "l0": l0}
        self._process_zones(t, ts, o, h, l, c, ctx)

        if self.want_trace:
            self.trace.append((mavg, line, htf_ma, htf_ott, trend, mk, h0, h1, l0, l1, flip, len(self.zones)))

    # ---- zone processing, newest to oldest ----------------------------------------
    def _process_zones(self, t, ts, o, h, l, c, ctx):
        cfg, F = self.cfg, self.funnel
        zs = self.zones
        for i in range(len(zs) - 1, -1, -1):
            z = zs[i]
            dead = c < z.bot if z.d == 1 else c > z.top
            if dead:
                F["zone_killed"] += 1
                del zs[i]
                continue
            touching = l <= z.top and h >= z.bot
            if touching and not z.inside:
                z.touches += 1                                  # retest = entry after being outside
            z.inside = touching
            if not touching:
                z.fired = False                                 # re-arm while outside
                F["zone_bar_outside"] += 1
                continue
            if z.fired:
                F["skip_already_fired"] += 1
                continue
            if z.touches > cfg.max_touches:
                F["skip_retests_exceeded"] += 1
                continue
            F["setup_evaluated"] += 1
            zb = z.ote_bot if cfg.use_ote else z.bot
            zt = z.ote_top if cfg.use_ote else z.top
            req_rej = cfg.bb_req_rejection if z.is_bb else cfg.req_rejection
            in_sub = l <= zt and h >= zb
            if z.d == 1:
                candle = (c > o and c > zb) if req_rej else c > o
            else:
                candle = (c < o and c < zt) if req_rej else c < o
            ltf_ok = ctx["ott_bull"] if z.d == 1 else ctx["ott_bear"]
            htf_ok = ctx["htf_bull"] if z.d == 1 else ctx["htf_bear"]
            zh = z.top - z.bot
            atr = ctx["atr"]
            fails = []
            if cfg.req_ltf and not ltf_ok:
                fails.append("ltf")
            if cfg.use_htf and cfg.req_htf and not htf_ok:
                fails.append("htf")
            if cfg.require_fvg and not z.fvg:
                fails.append("fvg")
            if cfg.confluence_only and not z.conf:
                fails.append("conf")
            if cfg.use_atr_filter and not (atr is not None and zh >= atr * cfg.atr_min_mult and zh <= atr * cfg.atr_max_mult):
                fails.append("atr")
            if not in_sub:
                F["reject_not_in_ote_subzone"] += 1
                continue
            if not candle:
                F["reject_candle"] += 1
                continue
            if fails:
                F["reject_hard_any"] += 1
                for f in fails:
                    F["reject_hard_" + f] += 1
                continue
            sl = z.bot - zh * cfg.sl_buffer_pct if z.d == 1 else z.top + zh * cfg.sl_buffer_pct
            tp = ctx["h0"] if z.d == 1 else ctx["l0"]
            risk = (c - sl) if z.d == 1 else (sl - c)
            reward = (tp - c) if (z.d == 1 and tp is not None) else ((c - tp) if tp is not None else None)
            rr = (reward / risk) if (risk > 0 and reward is not None) else None
            rr_ok = (not cfg.use_rr_filter) or (rr is not None and rr >= cfg.min_rr)
            sweep = (ctx["sweep_lo"] is not None and l < ctx["sweep_lo"]) if z.d == 1 else \
                    (ctx["sweep_hi"] is not None and h > ctx["sweep_hi"])
            eqb = (ctx["eq"] is not None and c < ctx["eq"]) if z.d == 1 else (ctx["eq"] is not None and c > ctx["eq"])
            score = (1 if ltf_ok else 0) + (1 if (cfg.use_htf and htf_ok) else 0) + (1 if z.fvg else 0) + \
                    (1 if z.conf else 0) + (1 if z.touches == 1 else 0) + (1 if sweep else 0) + (1 if eqb else 0)
            if not rr_ok:
                F["reject_rr"] += 1
                continue
            # PATCH #2: independent of use_rr_filter, a trade needs a TP on the profitable side of entry
            if tp is None or (tp <= c if z.d == 1 else tp >= c):
                F["reject_tp_invalid"] += 1
                continue
            if score < cfg.min_score:
                F["reject_score"] += 1
                continue
            z.fired = True
            F["signal_fired"] += 1
            self.signals.append({
                "type": "SMC", "tf": self.tf, "bar_index": t, "bar_ms": ts, "close_ms": ts + self.tf_ms,
                "dir": z.d, "label": z.lbl, "grade": "A+" if score >= 6 else ("A" if score == 5 else "B"),
                "score": score, "entry": c, "sl": sl, "tp": tp, "rr": rr, "fvg": z.fvg, "conf": z.conf,
                "touches": z.touches, "zone_ms": z.created_ms, "zone_id": z.zone_id})


def analyze_tf(tf, rows, h4_rows, trace=False, smc_cfg=None, ott_cfg=None):
    smc_cfg, ott_cfg = smc_cfg or SMC, ott_cfg or OTT_SIG
    tf_ms = TF_MS[tf]
    htf_ma, htf_line = build_htf([r[0] for r in rows], h4_rows, smc_cfg.ott, TF_MS[ENG.htf_timeframe])
    eng = SmcEngine(smc_cfg, tf, tf_ms, trace=trace)
    for i, r in enumerate(rows):
        eng.step(r[0], r[1], r[2], r[3], r[4], htf_ma[i], htf_line[i])
    ott_sigs, ott_tr = run_ott_signals(rows, tf, tf_ms, ott_cfg, trace=trace)
    return eng, ott_sigs, ott_tr


# =============================================================================
# PERSISTENCE (atomic JSON, backup, corrupt-file recovery)
# =============================================================================
def atomic_write_json(path: str, obj: Any, indent: int | None = None) -> None:
    d = os.path.dirname(path) or "."
    fd, tmp = tempfile.mkstemp(prefix=os.path.basename(path) + ".", suffix=".tmp", dir=d)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            if indent:
                json.dump(obj, f, indent=indent, ensure_ascii=False)
                f.write("\n")
            else:
                json.dump(obj, f, separators=(",", ":"))
            f.flush()
            os.fsync(f.fileno())
        if os.path.exists(path):
            try:
                shutil.copy2(path, path + ".bak")
            except OSError as e:
                log.warning("backup copy failed: %s", e)
        os.replace(tmp, path)
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise


def _read_json(path: str):
    with open(path, encoding="utf-8") as f:
        obj = json.load(f)
    if not isinstance(obj, dict):
        raise ValueError("not a JSON object")
    return obj


def load_json_recover(path: str):
    """-> (obj|None, status) status: ok | missing | recovered_backup | corrupt"""
    bak = path + ".bak"
    if not os.path.exists(path):
        if os.path.exists(bak):
            try:
                return _read_json(bak), "recovered_backup"
            except (OSError, ValueError):
                return None, "corrupt"
        return None, "missing"
    try:
        return _read_json(path), "ok"
    except (OSError, ValueError):
        try:
            os.replace(path, f"{path}.corrupt-{int(time.time())}")
        except OSError:
            pass
        if os.path.exists(bak):
            try:
                return _read_json(bak), "recovered_backup"
            except (OSError, ValueError):
                pass
        return None, "corrupt"


def new_state(now_ms: int) -> dict:
    return {"v": 1, "first_run_ms": now_ms, "sent": {}, "trades": [], "health": {},
            "last_signal_ms": None, "last_summary_date": None, "quarantine_pending": False}


def load_state(now_ms: int):
    obj, status = load_json_recover(STATE_PATH)
    st = new_state(now_ms)
    if obj:
        for k in st:
            if k in obj:
                st[k] = obj[k]
        if not isinstance(st["sent"], dict) or not isinstance(st["trades"], list) or not isinstance(st["health"], dict):
            st, status = new_state(now_ms), "corrupt"
    return st, status


def load_cache() -> dict:
    obj, _ = load_json_recover(CANDLE_PATH)
    out: dict = {}
    if not obj or not isinstance(obj.get("tf"), dict):
        return out
    for tf, rows in obj["tf"].items():
        if not isinstance(rows, list):
            continue
        good = {}
        for r in rows:
            if isinstance(r, list) and len(r) == 6 and all(isinstance(x, (int, float)) for x in r):
                good[int(r[0])] = r
        out[tf] = [good[k] for k in sorted(good)]
    return out


def save_cache(cache: dict) -> None:
    atomic_write_json(CANDLE_PATH, {"v": 1, "tf": cache})


# =============================================================================
# DATA: pagination, cache, validation
# =============================================================================
def compute_anchors(now_ms: int) -> dict:
    """DECISION: the cache start only moves on weekly boundaries, so replays are deterministic and do not
    depend on when the engine ran within a week. Window is always >= min_bars closed bars."""
    a = {tf: week_floor(now_ms - ENG.min_bars * TF_MS[tf]) for tf in ENG.timeframes}
    h4 = TF_MS[ENG.htf_timeframe]
    a[ENG.htf_timeframe] = week_floor(min(min(a.values()) - 4 * h4, now_ms - ENG.htf_min_bars * h4))
    return a


def fetch_range(client, tf: str, start_ms: int, end_ms: int):
    tf_ms = TF_MS[tf]
    step = ENG.page_bars * tf_ms
    out: dict = {}
    bad = 0
    s = start_ms
    while s <= end_ms:
        e = min(end_ms, s + step - 1)
        rows, b = client.candles(tf, s, e)
        bad += b
        for r in rows:
            out[r[0]] = r
        s = e + 1
    return [out[k] for k in sorted(out)], bad


def find_heal_start(ts_sorted: list, tf_ms: int, window: int):
    """PATCH #3: open-time of the bar BEFORE the earliest open-market hole inside the most recent `window` bars
    (the same region validate_rows blocks on), else None. Weekend/break gaps are not holes."""
    recent = ts_sorted[-(window + 1):]
    for a, b in zip(recent, recent[1:]):
        if b - a > tf_ms and any(not market_closed(x) for x in range(a + tf_ms, b, tf_ms)):
            return a
    return None


def update_tf(client, tf: str, cached: list, now_ms: int, anchor_ms: int):
    tf_ms = TF_MS[tf]
    by_t = {int(r[0]): r for r in cached}
    start = max(max(by_t) if by_t else anchor_ms, anchor_ms)       # refetch the last cached bar too
    heal = find_heal_start(sorted(k for k in by_t if k >= anchor_ms), tf_ms, ENG.gap_check_bars + 5)
    if heal is not None and heal < start:
        log.warning("%s: cache hole after %s UTC; refetching from there", tf, fmt_utc(heal))
        start = max(heal, anchor_ms)
    got, bad = fetch_range(client, tf, start, now_ms)
    for r in got:
        if r[0] + tf_ms <= now_ms:                                 # closed bars only
            by_t[r[0]] = r
    rows = [by_t[k] for k in sorted(by_t) if k >= anchor_ms]
    return rows, {"bad": bad, "fetched": len(got), "served_from": got[0][0] if got else None}


def closed_only(rows: list, tf: str, now_ms: int) -> list:
    tf_ms = TF_MS[tf]
    return [r for r in rows if r[0] + tf_ms <= now_ms]


def validate_rows(rows: list, tf: str, now_ms: int, min_valid: int) -> list:
    tf_ms = TF_MS[tf]
    issues = []
    if len(rows) < min_valid:
        return [f"only {len(rows)} bars (< {min_valid})"]
    exp_last = (now_ms // tf_ms) * tf_ms - tf_ms
    last = rows[-1][0]
    if last < exp_last:
        miss = [x for x in range(last + tf_ms, exp_last + 1, tf_ms) if not market_closed(x)]
        if len(miss) > ENG.stale_bars:
            issues.append(f"stale: last bar {fmt_utc(last)} UTC, expected {fmt_utc(exp_last)} ({len(miss)} open-market bars missing)")
    old_gaps = 0
    recent_missing = 0
    gap_notes: list = []
    for i in range(1, len(rows)):
        d = rows[i][0] - rows[i - 1][0]
        recent = i >= len(rows) - ENG.gap_check_bars
        if d <= 0:
            if recent:
                issues.append(f"non-monotonic timestamps at {fmt_utc(rows[i][0])}")
        elif d > tf_ms:
            miss = [x for x in range(rows[i - 1][0] + tf_ms, rows[i][0], tf_ms) if not market_closed(x)]
            if miss:
                if recent:
                    recent_missing += len(miss)
                    gap_notes.append(f"gap before {fmt_utc(rows[i][0])} UTC: {len(miss)} open-market bars missing")
                else:
                    old_gaps += 1
    if recent_missing > ENG.gap_tolerance:
        issues.extend(gap_notes)
    if old_gaps:
        log.warning("%s: %d older gap(s) outside the recent %d bars (not blocking)", tf, old_gaps, ENG.gap_check_bars)
    return issues


# =============================================================================
# MESSAGES, DELIVERY, TRACKING
# =============================================================================
def sig_key(s: dict) -> str:
    return f"{s['type']}|{s['tf']}|{s['bar_ms']}|{s['dir']}|{s.get('zone_id') or '-'}"


def _px_code(x) -> str:
    """Tap-to-copy price: Telegram copies only what is inside <code>."""
    return f"<code>{fmt_px(x)}</code>"


def _smc_text(s: dict) -> str:
    side = "LONG" if s["dir"] == 1 else "SHORT"
    flags = "FVG: " + ("yes" if s["fvg"] else "no") + (" | ★CONFLUENCE" if s["conf"] else "")
    rr = "n/a" if s["rr"] is None else f"{s['rr']:.2f}"
    return (f"<b>SMC</b> {side} {esc(s['label'])} [{esc(s['grade'])} {s['score']}/7] · RR {rr}\n"
            f"Entry: {_px_code(s['entry'])}\n"
            f"SL: {_px_code(s['sl'])}\n"
            f"TP: {_px_code(s['tp'])}\n{flags}")


def _ott_text(s: dict) -> str:
    side = "BUY" if s["dir"] == 1 else "SELL"
    return (f"<b>OTT</b> {side}\nPrice {fmt_px(s['price'])} · Support (MAvg) {fmt_px(s['mavg'])} · OTT[2] {fmt_px(s['ott'])}")


def build_message(tf: str, d: int, smc: list, ott: list) -> str:
    tag = "+".join(n for n, x in (("SMC", smc), ("OTT", ott)) if x)
    first = (smc or ott)[0]
    head = f"{'🟢' if d == 1 else '🔴'} <b>FLASHPOINT · {tag} · {esc(tf)}</b> · XAU ({esc(COIN)})"
    body = "\n".join([_smc_text(s) for s in smc] + [_ott_text(s) for s in ott])
    when = (f"Bar {fmt_pht(first['bar_ms'])}→{fmt_pht(first['close_ms'])[11:]} PHT "
            f"({fmt_utc(first['bar_ms'])}→{fmt_utc(first['close_ms'])[11:]} UTC)")
    return f"{head}\n{body}\n🕒 {when}"


def trade_from_signal(s: dict, kind: str = "SMC") -> dict:
    return {"id": sig_key(s), "kind": kind, "tf": s["tf"], "dir": s["dir"], "label": s["label"], "grade": s["grade"],
            "score": s["score"], "entry": s["entry"], "sl": s["sl"], "tp": s["tp"], "rr": s["rr"],
            "ideal_entry": s.get("orig_entry", s["entry"]),   # bar-close entry, kept for the idealized-vs-executable report
            "entry_ms": s["close_ms"], "status": "open", "checked_to": s["close_ms"]}


def ott_trade(s: dict):
    """OTT-only has no SL/TP of its own. ASSUMED reporting rule: entry = signal close, SL = OTT line,
    TP = ott_only_tp_r x risk. Returns None when the OTT line is not on the protective side of price."""
    entry, sl, d = s.get("price"), s.get("ott"), s["dir"]
    if entry is None or sl is None:
        return None
    risk = (entry - sl) * d
    if risk <= 0:
        return None
    return {"id": sig_key(s), "kind": "OTT", "tf": s["tf"], "dir": d, "label": "OTT cross", "grade": "-",
            "score": 0, "entry": entry, "sl": sl, "tp": entry + d * risk * ENG.ott_only_tp_r,
            "rr": ENG.ott_only_tp_r, "entry_ms": s["close_ms"], "status": "open", "checked_to": s["close_ms"]}


def entry_stale_reason(s: dict, price, rows5: list):
    """None if the entry is still reachable; else why not. Risk (R) = distance entry->SL (OTT: price->OTT line).
    Stale when SL/TP was already touched after the signal bar closed, price ran > max_chase_r past entry, or price
    moved > max_adverse_r against it. Signals with no valid risk are not filtered."""
    entry, sl = (s["entry"], s["sl"]) if s["type"] == "SMC" else (s.get("price"), s.get("ott"))
    d = s["dir"]
    if entry is None or sl is None:
        return None
    risk = (entry - sl) * d
    if risk <= 0:
        return None
    tp = s.get("tp") if s["type"] == "SMC" else None
    for r in rows5:
        if r[0] < s["close_ms"]:
            continue
        sl_hit = r[3] <= sl if d == 1 else r[2] >= sl
        tp_hit = tp is not None and (r[2] >= tp if d == 1 else r[3] <= tp)
        if sl_hit:
            return "SL already touched"
        if tp_hit:
            return "TP already touched"
    if price is None:
        return None
    move = (price - entry) * d / risk
    if move > ENG.max_chase_r:
        return f"price ran {move:.2f}R past entry"
    if move < -ENG.max_adverse_r:
        return f"price moved {-move:.2f}R against entry"
    return None


def live_price(client, rows5: list):
    """Live mid from the order book; falls back to the last closed 5m close."""
    if client is not None:
        try:
            bid, ask = client.book()
            return (bid + ask) / 2
        except (ApiError, KeyError, IndexError, TypeError, ValueError) as e:
            log.warning("live price unavailable, using last 5m close: %s", e)
    return rows5[-1][4] if rows5 else None


def reprice_entry(s: dict, bid, ask, min_rr_check: bool = True):
    """Move an SMC entry from the stale signal-bar close to a limit just through the live touch
    (long: ask + limit_cross_pct, short: bid - limit_cross_pct) so the order fills immediately instead of
    waiting for price to come back and expiring. SL/TP stay as computed; risk and RR are recomputed from the new
    entry. Returns None if OK, else a reason the signal must be dropped (new RR too low / entry beyond SL or TP)."""
    if s["type"] != "SMC" or bid is None or ask is None:
        return None
    d = s["dir"]
    cross = ENG.limit_cross_pct / 100.0
    px = round(ask * (1 + cross) if d == 1 else bid * (1 - cross), PRICE_DEC)
    sl, tp = s["sl"], s["tp"]
    risk, reward = (px - sl) * d, (tp - px) * d
    if risk <= 0 or reward <= 0:
        return f"limit {px} is beyond SL/TP"
    rr = reward / risk
    if min_rr_check and SMC.use_rr_filter and rr < SMC.min_rr:
        return f"RR {rr:.2f} < {SMC.min_rr} at limit {px}"
    s["orig_entry"], s["entry"], s["rr"] = s["entry"], px, rr
    return None


def deliver(cands: list, state: dict, tg, now_ms: int, quarantine: bool = False) -> list:
    """Dedupe on type|tf|bar|dir|zone. Failed sends are NOT recorded, so the next run retries inside the window.
    SMC+OTT of the same direction on the same TF/bar go out as one combined message."""
    sent_msgs = []
    groups: dict = {}
    for s in cands:
        groups.setdefault((s["bar_ms"], s["tf"], s["dir"]), []).append(s)
    for key in sorted(groups):
        bar_ms, tf, d = key
        todo = [s for s in groups[key] if sig_key(s) not in state["sent"]]
        if not todo:
            continue
        smc = [s for s in todo if s["type"] == "SMC"]
        ott = [s for s in todo if s["type"] == "OTT"]
        text = None
        if quarantine:                       # state was lost: mark as seen, never risk a duplicate
            ok = True
        else:
            text = build_message(tf, d, smc, ott)
            ok = tg.send(text)
        if not ok:
            log.warning("send failed for %s %s %s; will retry while inside the window", tf, fmt_utc(bar_ms), d)
            continue
        for s in todo:
            state["sent"][sig_key(s)] = now_ms
        if not quarantine:
            state["last_signal_ms"] = now_ms
            kind = "SMC+OTT" if ott else "SMC"
            mid = getattr(tg, "last_id", None)          # Telegram message_id of the alert, for threaded results
            for s in smc:
                tr_ = trade_from_signal(s, kind)
                if mid:
                    tr_["msg_id"] = mid
                state["trades"].append(tr_)
            if ott and not smc and ENG.track_ott_only:
                for s in ott:
                    t = ott_trade(s)
                    if t is not None:
                        state["trades"].append(t)
            sent_msgs.append(text)
    return sent_msgs


def make_spread_getter(client):
    box: dict = {}

    def get():
        if "v" not in box:
            box["v"] = None
            if client is not None:
                try:
                    bid, ask = client.book()
                    box["v"] = (ask - bid) / ((ask + bid) / 2) * 100
                except (ApiError, KeyError, IndexError, TypeError, ValueError) as e:
                    log.warning("spread unavailable: %s", e)
        return box["v"]
    return get


def resolve_trades(state: dict, rows5: list, get_spread) -> list:
    """Filled at the signal-bar close; resolved on later 5m candles. SL and TP in one candle -> SL.
    Costs (fees + current spread) are applied to reporting only."""
    done = []
    ts_list = [r[0] for r in rows5]
    step5 = TF_MS[ENG.tracking_timeframe]
    for tr in state["trades"]:
        if tr["status"] != "open":
            continue
        if tr.get("tp") is None or tr.get("sl") is None:   # PATCH #2: never let one bad trade crash the run
            log.error("trade %s has no TP/SL; marking INVALID", tr.get("id"))
            tr["status"] = "INVALID"
            continue
        if rows5 and tr["entry_ms"] < rows5[0][0] - step5:
            tr["status"] = "NO_DATA"
            continue
        res = None
        for r in rows5[bisect.bisect_left(ts_list, tr["checked_to"]):]:
            hi, lo = r[2], r[3]
            if tr["dir"] == 1:
                sl_hit, tp_hit = lo <= tr["sl"], hi >= tr["tp"]
            else:
                sl_hit, tp_hit = hi >= tr["sl"], lo <= tr["tp"]
            if sl_hit:
                res = ("SL", r[0])
                break
            if tp_hit:
                res = ("TP", r[0])
                break
        if res is None:
            if rows5:
                tr["checked_to"] = rows5[-1][0] + step5
            continue
        entry = tr["entry"]
        exit_px = tr["tp"] if res[0] == "TP" else tr["sl"]
        gross = (exit_px - entry) / entry * 100 * tr["dir"]
        risk_pct = abs(entry - tr["sl"]) / entry * 100
        spread = get_spread()
        cost = 2 * ENG.fee_per_side_pct + (spread or 0.0)
        net = gross - cost
        tr.update(notified=False, status=res[0], exit_ms=res[1], gross_pct=gross, cost_pct=cost, spread_pct=spread,
                  net_pct=net, net_r=(net / risk_pct if risk_pct > 0 else None))
        ie = tr.get("ideal_entry")                   # same SL/TP levels, but filled at the signal-bar close
        if ie and ie > 0:
            i_gross = (exit_px - ie) / ie * 100 * tr["dir"]
            i_risk = abs(ie - tr["sl"]) / ie * 100
            tr["ideal_net_r"] = (i_gross - cost) / i_risk if i_risk > 0 else None
        done.append(tr)
    closed = [t for t in state["trades"] if t["status"] != "open"]
    if len(closed) > ENG.closed_trades_keep:
        drop = set(id(t) for t in closed[:len(closed) - ENG.closed_trades_keep])
        state["trades"] = [t for t in state["trades"] if id(t) not in drop]
    return done


def flush_result_notifications(state: dict, tg, now_ms: int) -> int:
    """PATCH #8: a resolved trade stays notified=False until Telegram accepts the message (retried each tick,
    given up after 24h). Trades resolved before this patch have no flag and are left alone."""
    n = 0
    for tr in state["trades"]:
        if tr.get("status") not in ("TP", "SL") or tr.get("notified") is not False:
            continue
        if tr.get("kind") == "OTT":                  # paper-tracked for the summary only: never message
            tr["notified"] = True
            continue
        if now_ms - tr.get("exit_ms", 0) > DAY_MS:
            tr["notified"] = True
            continue
        mid = tr.get("msg_id")
        ok = tg.send(result_message(tr), reply_to=mid) if mid else tg.send(result_message(tr))
        if ok:
            tr["notified"] = True
            n += 1
    return n


def result_message(tr: dict) -> str:
    side = "LONG" if tr["dir"] == 1 else "SHORT"
    nr = "n/a" if tr.get("net_r") is None else f"{tr['net_r']:+.2f}R"
    sp = "n/a" if tr.get("spread_pct") is None else f"{tr['spread_pct']:.3f}%"
    return (f"{'✅' if tr['status'] == 'TP' else '❌'} <b>FLASHPOINT · SMC result · {esc(tr['tf'])}</b>\n"
            f"{side} {esc(tr['label'])} [{esc(tr['grade'])} {tr['score']}/7] → <b>{tr['status']}</b>\n"
            f"Entry: {_px_code(tr['entry'])}\n"
            f"SL: {_px_code(tr['sl'])}\n"
            f"TP: {_px_code(tr['tp'])}\n"
            f"Net {tr['net_pct']:+.3f}% ({nr}) after fees {2 * ENG.fee_per_side_pct:.2f}% + spread {sp}\n"
            f"Exit {fmt_pht(tr['exit_ms'])} PHT")


# =============================================================================
# HEALTH, SUMMARY
# =============================================================================
class Health:
    def __init__(self, state: dict, tg, now_ms: int) -> None:
        self.state, self.tg, self.now = state, tg, now_ms

    def alert(self, key: str, text: str, min_interval_s: int | None = None) -> bool:
        gap = ENG.health_min_interval_s if min_interval_s is None else min_interval_s
        last = self.state["health"].get(key, 0)
        if self.now - last < gap * 1000:
            log.info("health alert suppressed (rate limit): %s", key)
            return False
        ok = self.tg.send("⚠️ <b>FLASHPOINT health</b>\n" + esc(text))
        if ok:
            self.state["health"][key] = self.now
        return ok


def open_hours_between(a_ms: int, b_ms: int) -> int:
    n, x = 0, (a_ms // 3_600_000) * 3_600_000
    while x < b_ms:
        if not market_closed(x):
            n += 1
        x += 3_600_000
    return n


def check_no_signal(state: dict, health: Health, now_ms: int) -> None:
    base = state.get("last_signal_ms") or state["first_run_ms"]
    hours = open_hours_between(base, now_ms) if ENG.no_signal_open_hours_only else (now_ms - base) / 3_600_000
    if hours >= ENG.no_signal_alert_hours:
        health.alert("no_signal", f"No signals sent for {hours:.0f}h"
                     f"{' of market-open time' if ENG.no_signal_open_hours_only else ''} "
                     f"(last: {fmt_utc(base)} UTC).", ENG.no_signal_realert_s)


def _wl(xs: list) -> str:
    w = sum(1 for t in xs if t["status"] == "TP")
    n = len(xs)
    return "–" if n == 0 else f"{w}W {n - w}L {w / n * 100:.0f}%"


def _net_r(xs: list) -> float:
    return sum(t["net_r"] for t in xs if t.get("net_r") is not None)


def _ideal_r(xs: list) -> float:
    """Net R if every fill had happened at the bar-close entry (falls back to the real R for older trades)."""
    return sum((t["ideal_net_r"] if t.get("ideal_net_r") is not None else t["net_r"])
               for t in xs if t.get("net_r") is not None)


def build_summary(state: dict, now_ms: int) -> str:
    since = now_ms - DAY_MS
    cnt: Counter = Counter()
    for k, ms in state["sent"].items():
        if ms >= since:
            p = k.split("|")
            cnt[(p[0], p[1])] += 1
    sig_line = " | ".join(f"{ty} " + " ".join(f"{tf}:{cnt[(ty, tf)]}" for tf in ENG.timeframes) for ty in ("SMC", "OTT"))
    tr = state["trades"]
    allc = [t for t in tr if t["status"] in ("TP", "SL")]
    rec = [t for t in allc if t.get("exit_ms", 0) >= since]
    n_open = sum(1 for t in tr if t["status"] == "open")

    def row(label: str, pred) -> str:
        a, b = [t for t in rec if pred(t)], [t for t in allc if pred(t)]
        return f"{label}: {_wl(a)} | all {_wl(b)}"

    kind = lambda t: t.get("kind", "SMC")        # trades saved before v1.2 carry no kind: treated as SMC
    lines = [f"📊 <b>FLASHPOINT daily summary</b>",
             f"{fmt_utc(now_ms)} UTC · {fmt_pht(now_ms)} PHT",
             f"Signals sent (24h): {sig_line}", "",
             f"<b>Overall</b> (win rate = TP / (TP+SL), net of costs)",
             f"24h: {_wl(rec)} · {_net_r(rec):+.2f}R",
             f"All tracked: {_wl(allc)} · {_net_r(allc):+.2f}R · open {n_open}",
             f"Executable (live limit) vs bar-close: 24h {_net_r(rec):+.2f}R vs {_ideal_r(rec):+.2f}R · "
             f"all {_net_r(allc):+.2f}R vs {_ideal_r(allc):+.2f}R", "",
             "<b>By type</b>  (24h | all)"]
    for lab, key in (("SMC+OTT", "SMC+OTT"), ("SMC", "SMC"), ("OTT", "OTT")):
        lines.append(row(lab + ("*" if key == "OTT" else ""), lambda t, k=key: kind(t) == k))
    lines += ["", "<b>By timeframe</b>  (24h | all)"]
    for tf in ENG.timeframes[::-1]:
        lines.append(row(tf, lambda t, f=tf: t["tf"] == f))
    if ENG.track_ott_only:
        lines += ["", f"* OTT-only has no SL/TP: assumed rule SL = OTT line, TP = {ENG.ott_only_tp_r:g}R (not sent as alerts)."]
    return "\n".join(lines)


def maybe_summary(state: dict, tg, now_ms: int) -> None:
    dt = utc_dt(now_ms)
    today = dt.strftime("%Y-%m-%d")
    if dt.hour < ENG.summary_hour_utc or state.get("last_summary_date") == today:
        return
    if tg.send(build_summary(state, now_ms)):
        state["last_summary_date"] = today


# =============================================================================
# LIVE RUN
# =============================================================================
def acquire_lock():
    if fcntl is None:
        return True
    fh = open(LOCK_PATH, "a+")                  # PATCH #7: "a+" so a losing contender cannot wipe the holder's timestamp
    try:
        fcntl.flock(fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        fh.close()
        return None
    try:
        fh.seek(0)
        fh.truncate(0)
        fh.write(str(int(time.time() * 1000)))
        fh.flush()
    except OSError:
        pass
    return fh


def marker_alert(path: str, now_ms: int, interval_s: int, text: str) -> bool:
    """Telegram alert rate-limited by a marker file's mtime (works before/without the state file)."""
    try:
        if now_ms / 1000 - os.path.getmtime(path) < interval_s:
            return False
    except OSError:
        pass
    ok = Telegram().send(text)
    if ok:
        try:
            with open(path, "w") as f:
                f.write(str(now_ms))
        except OSError:
            pass
    return ok


def warn_if_hung(now_ms: int) -> bool:
    """PATCH #7: lock is busy. If the holder started long ago it is hung: alert (rate limited by a marker file)."""
    try:
        with open(LOCK_PATH, encoding="utf-8") as f:
            started = int(f.read().strip())
    except (OSError, ValueError):
        return False
    age_s = (now_ms - started) / 1000
    if age_s < ENG.hung_alert_s:
        return False
    return marker_alert(HUNG_PATH, now_ms, ENG.hung_realert_s,
                        f"⚠️ <b>FLASHPOINT health</b>\nPrevious run has held the lock for {age_s / 60:.0f} min; "
                        "it looks hung. New ticks are being skipped.")


def ping_heartbeat() -> None:
    """PATCH #7: optional dead-man's switch (healthchecks.io style). Absence of pings is what raises the alarm."""
    url = os.environ.get("FLASHPOINT_HEARTBEAT_URL", "").strip()
    if not url:
        return
    try:
        requests.get(url, timeout=(5, 10))
    except requests.RequestException as e:
        log.warning("heartbeat ping failed: %s", type(e).__name__)


def run_once(offline: bool = False) -> int:
    global PRICE_DEC
    validate_config()
    now_ms = int(time.time() * 1000)
    lock = acquire_lock()
    if lock is None:
        log.warning("another run holds the lock; exiting")
        warn_if_hung(now_ms)
        return 0
    if not offline:
        wait = settle_delay_s(now_ms)
        if wait > 0:
            log.info("waiting %.1fs for the closing candle to settle", wait)
            time.sleep(wait)
            now_ms = int(time.time() * 1000)
    state, st_status = load_state(now_ms)
    cache = load_cache()
    tg = Telegram()
    health = Health(state, tg, now_ms)
    # PATCH #6: quarantine survives an aborted run; it is cleared only by a run that analysed every timeframe
    fresh_problem = st_status in ("corrupt", "recovered_backup")
    quarantine = fresh_problem or bool(state.get("quarantine_pending"))
    if quarantine:
        state["quarantine_pending"] = True
    if fresh_problem:
        log.error("state status=%s: this run marks in-window signals as seen without sending", st_status)
        health.alert("state_recovery", f"State file problem ({st_status}); recovered/reset. "
                     "This run suppressed sends to avoid duplicates.", 3600)
    client = None if offline else HLClient()
    if client is not None:
        client.deadline = time.monotonic() + ENG.run_deadline_s
    anchors = compute_anchors(now_ms)
    htf = ENG.htf_timeframe
    fetch_err: dict = {}

    if client is not None:
        try:
            PRICE_DEC = min(client.instrument()["price_dec_max"], 4, ENG.price_display_decimals)
        except (ApiError, KeyError, TypeError, ValueError) as e:
            # from MIDAS: fail closed (also catches a delisted/renamed instrument)
            log.error("instrument check failed: %s", e)
            health.alert("api_instrument", f"instrument check failed, run aborted: {e}")
            atomic_write_json(STATE_PATH, state, indent=2)
            return 1
        for tf in ENG.timeframes + (htf,):
            try:
                cache[tf], info = update_tf(client, tf, cache.get(tf, []), now_ms, anchors[tf])
                if info["bad"]:
                    log.warning("%s: %d candle(s) rejected by the client sanity filter", tf, info["bad"])
                log.info("%s: %d bars cached (fetched %d)", tf, len(cache[tf]), info["fetched"])
            except ApiError as e:
                fetch_err[tf] = str(e)
                log.error("%s fetch failed: %s", tf, e)

    data = {tf: closed_only(cache.get(tf, []), tf, now_ms) for tf in ENG.timeframes + (htf,)}
    issues: dict = {}
    for tf in ENG.timeframes + (htf,):
        mv = ENG.min_valid_htf_bars if tf == htf else ENG.min_valid_bars
        issues[tf] = validate_rows(data[tf], tf, now_ms, mv)
        if tf in fetch_err:
            issues[tf].insert(0, f"api error: {fetch_err[tf]}")
        if issues[tf]:
            log.error("%s data problem: %s", tf, "; ".join(issues[tf][:3]))
            health.alert(f"data:{tf}", f"{tf} data problem, no signals: " + "; ".join(issues[tf][:3]))
    htf_bad = bool(issues[htf])

    cands: list = []
    analysis_complete = not htf_bad
    for tf in ENG.timeframes:
        if htf_bad or issues[tf]:
            analysis_complete = False
            continue
        try:
            eng, ott_sigs, _ = analyze_tf(tf, data[tf], data[htf])
        except Exception as e:  # keep the other timeframes alive
            log.exception("analysis failed for %s", tf)
            health.alert(f"engine:{tf}", f"{tf} analysis crashed: {type(e).__name__}: {e}")
            analysis_complete = False
            continue
        cands += eng.signals + ott_sigs

    live = []
    for s in cands:
        age = now_ms - s["close_ms"]
        if not (0 <= age <= ENG.send_window_s * 1000):
            continue
        if ENG.block_when_market_closed and entry_blocked(s["close_ms"]):
            log.info("blocked (market closed / Friday cutoff): %s", sig_key(s))
            continue
        live.append(s)
    if live and ENG.entry_freshness and not quarantine:
        rows5 = data.get("5m", [])
        px_now = live_price(client, rows5)
        fresh = []
        for s in live:
            why = entry_stale_reason(s, px_now, rows5)
            if why:
                log.info("skipped (entry not near market): %s -> %s", sig_key(s), why)
            else:
                fresh.append(s)
        live = fresh
    if live and ENG.limit_near_market and not quarantine and client is not None:
        try:
            bid_, ask_ = client.book()
        except (ApiError, KeyError, IndexError, TypeError, ValueError) as e:
            bid_ = ask_ = None
            log.warning("limit repricing skipped (no order book), keeping bar-close entry: %s", e)
        if bid_ is not None:
            repriced = []
            for s in live:
                why = reprice_entry(s, bid_, ask_)
                if why:
                    log.info("skipped (limit repricing): %s -> %s", sig_key(s), why)
                else:
                    repriced.append(s)
            live = repriced
    sent = deliver(live, state, tg, now_ms, quarantine=quarantine)
    log.info("signals in window: %d, messages sent: %d", len(live), len(sent))
    if quarantine and analysis_complete:
        state["quarantine_pending"] = False
    # PATCH #1: alerts are out, so persist dedupe keys + new trades NOW; nothing after this may lose them.
    atomic_write_json(STATE_PATH, state, indent=2)

    try:
        resolve_trades(state, data.get(ENG.tracking_timeframe, []), make_spread_getter(client))
        if ENG.notify_results and not quarantine:
            flush_result_notifications(state, tg, now_ms)
        check_no_signal(state, health, now_ms)
        if not quarantine:
            maybe_summary(state, tg, now_ms)
    except Exception as e:  # keep the already-sent state safe; report instead of crashing
        log.exception("post-delivery stage failed")
        health.alert("post_delivery", f"post-delivery stage crashed: {type(e).__name__}: {e}")
    cut = now_ms - ENG.sent_keep_days * DAY_MS
    state["sent"] = {k: v for k, v in state["sent"].items() if v >= cut}
    atomic_write_json(STATE_PATH, state, indent=2)
    if client is not None:
        save_cache(cache)
    ping_heartbeat()
    return 0


# =============================================================================
# TOOLS: replay, funnel, parity
# =============================================================================
def load_for_tools(offline: bool) -> dict:
    now_ms = int(time.time() * 1000)
    cache = load_cache()
    if not offline:
        client = HLClient()
        anchors = compute_anchors(now_ms)
        for tf in ENG.timeframes + (ENG.htf_timeframe,):
            cache[tf], _ = update_tf(client, tf, cache.get(tf, []), now_ms, anchors[tf])
        save_cache(cache)
    return {tf: closed_only(cache.get(tf, []), tf, now_ms) for tf in ENG.timeframes + (ENG.htf_timeframe,)}


def cmd_replay(tf: str, offline: bool) -> int:
    validate_config()
    data = load_for_tools(offline)
    if tf not in ENG.timeframes or not data.get(tf):
        print(f"no data for {tf}", file=sys.stderr)
        return 1
    eng, ott_sigs, _ = analyze_tf(tf, data[tf], data[ENG.htf_timeframe])
    allsig = sorted(eng.signals + ott_sigs, key=lambda s: (s["bar_ms"], s["type"]))
    for s in allsig:
        blk = " [would be blocked: market]" if entry_blocked(s["close_ms"]) else ""
        head = f"{fmt_utc(s['bar_ms'])} UTC | {fmt_pht(s['bar_ms'])} PHT | close {fmt_utc(s['close_ms'])} UTC | {tf} {s['type']} "
        if s["type"] == "SMC":
            print(head + f"{'LONG' if s['dir'] == 1 else 'SHORT'} {s['label']} {s['grade']} {s['score']}/7 "
                  f"entry={s['entry']:.4f} sl={s['sl']:.4f} tp={s['tp']:.4f} "
                  f"rr={'n/a' if s['rr'] is None else format(s['rr'], '.2f')} fvg={'yes' if s['fvg'] else 'no'} "
                  f"conf={'yes' if s['conf'] else 'no'} touches={s['touches']} zone={fmt_utc(s['zone_ms'])}{blk}")
        else:
            print(head + f"{'BUY' if s['dir'] == 1 else 'SELL'} price={s['price']:.4f} "
                  f"support={s['mavg']:.4f} ott2={s['ott']:.4f}{blk}")
    n_smc = sum(1 for s in allsig if s["type"] == "SMC")
    print(f"# {tf}: {len(data[tf])} bars {fmt_utc(data[tf][0][0])} .. {fmt_utc(data[tf][-1][0])} UTC | "
          f"SMC {n_smc} | OTT {len(allsig) - n_smc}", file=sys.stderr)
    return 0


def cmd_funnel(offline: bool) -> int:
    validate_config()
    data = load_for_tools(offline)
    for tf in ENG.timeframes:
        if not data.get(tf):
            print(f"== {tf}: no data")
            continue
        eng, ott_sigs, _ = analyze_tf(tf, data[tf], data[ENG.htf_timeframe])
        print(f"== {tf}: {len(data[tf])} bars | OTT cross signals {len(ott_sigs)}")
        for k, v in sorted(eng.funnel.items()):
            print(f"   {k:32s} {v}")
    return 0


def _parse_time(s: str) -> int:
    s = s.strip()
    try:
        x = float(s)
        return int(x if x > 1e11 else x * 1000)
    except ValueError:
        dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return int(dt.timestamp() * 1000)


def read_tv_csv(path: str) -> list:
    rows = []
    with open(path, newline="", encoding="utf-8-sig") as f:
        rd = csv.DictReader(f)
        cols = {(c or "").strip().lower(): c for c in (rd.fieldnames or [])}
        tcol = next((cols[k] for k in ("time", "date", "datetime", "timestamp") if k in cols), None)
        if tcol is None or not all(k in cols for k in ("open", "high", "low", "close")):
            raise ValueError("CSV needs time/open/high/low/close columns")
        vcol = cols.get("volume")
        for r in rd:
            try:
                rows.append([_parse_time(r[tcol]), float(r[cols["open"]]), float(r[cols["high"]]),
                             float(r[cols["low"]]), float(r[cols["close"]]),
                             float(r[vcol]) if vcol and r[vcol] not in (None, "") else 0.0])
            except (ValueError, TypeError):
                continue
    rows.sort(key=lambda x: x[0])
    return rows


def aggregate_htf(rows: list, tf_ms: int, h_ms: int) -> list:
    """Closed UTC-aligned 4h bars built from the CSV itself (first bucket dropped if partial)."""
    buckets: dict = {}
    order = []
    for r in rows:
        b = r[0] - r[0] % h_ms
        if b not in buckets:
            buckets[b] = [b, r[1], r[2], r[3], r[4], r[5]]
            order.append(b)
        else:
            x = buckets[b]
            x[2], x[3], x[4], x[5] = max(x[2], r[2]), min(x[3], r[3]), r[4], x[5] + r[5]
    out = [buckets[b] for b in order]
    if out and rows[0][0] != order[0]:
        out.pop(0)
    if out and rows[-1][0] + tf_ms < order[-1] + h_ms:
        out.pop()
    return out


def cmd_parity(tf: str, path: str, htf_csv: str | None) -> int:
    validate_config()
    rows = read_tv_csv(path)
    tf_ms = TF_MS[tf]
    h4 = read_tv_csv(htf_csv) if htf_csv else aggregate_htf(rows, tf_ms, TF_MS[ENG.htf_timeframe])
    eng, ott_sigs, ott_tr = analyze_tf(tf, rows, h4, trace=True)
    by_bar: dict = {}
    for s in eng.signals:
        by_bar.setdefault(s["bar_index"], []).append(
            f"{'LONG' if s['dir'] == 1 else 'SHORT'} {s['label']} {s['grade']} {s['score']}/7 "
            f"E{s['entry']:.4f} SL{s['sl']:.4f} TP{s['tp']:.4f} RR{'na' if s['rr'] is None else format(s['rr'], '.2f')}")
    out_path = os.path.join(DATA_DIR, f"flashpoint_parity_{tf}.csv")

    def f(x):
        return "" if x is None else repr(x)
    with open(out_path, "w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(["time_utc", "time_pht", "open", "high", "low", "close", "mavg", "ott2", "htf_mavg", "htf_ott2",
                    "msb_trend", "msb_market", "h0", "h1", "l0", "l1", "struct_flip", "zones", "smc_signal",
                    "ott7_mavg", "ott7_line", "ott7_signal"])
        for i, r in enumerate(rows):
            m, line, hm, hl, trd, mk, h0, h1, l0, l1, flip, nz_ = eng.trace[i]
            sm, sl_, sg = ott_tr[i]
            w.writerow([fmt_utc(r[0]), fmt_pht(r[0]), r[1], r[2], r[3], r[4], f(m), f(line), f(hm), f(hl), trd, mk,
                        f(h0), f(h1), f(l0), f(l1), int(flip), nz_, "; ".join(by_bar.get(i, [])),
                        f(sm), f(sl_), {1: "BUY", -1: "SELL", 0: ""}[sg]])
    flips = sum(1 for x in eng.trace if x[10])
    print(f"wrote {out_path}: {len(rows)} bars, HTF bars {len(h4)}, SMC {len(eng.signals)}, OTT {len(ott_sigs)} | "
          f"msb_guard={SMC.msb_guard}, structure flips={flips}, zones created={eng.funnel['zone_created']}")
    return 0


# =============================================================================
# TESTS (python flashpoint.py --test)
# =============================================================================
def synth_rows(n: int, tf_ms: int, start_ms: int, seed: int = 7, base: float = 4000.0) -> list:
    rnd = random.Random(seed)
    px, drift, rows = base, 0.0, []
    for i in range(n):
        if i % 40 == 0:
            drift = rnd.uniform(-1, 1) * base * 0.0012
        o = px
        c = o + drift + rnd.gauss(0, base * 0.0015)
        hi = max(o, c) + abs(rnd.gauss(0, base * 0.0007))
        lo = min(o, c) - abs(rnd.gauss(0, base * 0.0007))
        rows.append([start_ms + i * tf_ms, o, hi, lo, c, 100.0])
        px = c
    return rows


class FakeTg:
    def __init__(self, results=None):
        self.results, self.msgs, self.replies, self.last_id, self._n = list(results or []), [], [], None, 1000

    def send(self, text, reply_to=None):
        ok = self.results.pop(0) if self.results else True
        if ok:
            self.msgs.append(text)
            self.replies.append(reply_to)
            self._n += 1
            self.last_id = self._n
        return ok


def _mk_sig(typ, bar_ms, d, zone_id=None, tf="15m"):
    s = {"type": typ, "tf": tf, "bar_index": 0, "bar_ms": bar_ms, "close_ms": bar_ms + TF_MS[tf], "dir": d,
         "zone_id": zone_id}
    if typ == "SMC":
        s.update(label="Bu-OB", grade="A", score=5, entry=100.0, sl=99.0, tp=103.0, rr=3.0, fvg=True, conf=False,
                 touches=1, zone_ms=bar_ms - 5 * TF_MS[tf])
    else:
        s.update(price=100.0, mavg=100.1, ott=99.9)
    return s


class FlashpointTests(unittest.TestCase):
    def test_ott_recursion_and_shift(self):
        # WWMA on a constant series: ww[t] = 100 * (1 - (6/7)^(t+1)), recursion starts from 0 via nz()
        o = Ott(OttParams("close", 7, 1.4, "WWMA"))
        for t in range(8):
            o.update(100.0)
            self.assertAlmostEqual(o.mavg[t], 100 * (1 - (6 / 7) ** (t + 1)), places=10)
        # bar 0 by hand: mavg=100/7, longStop = mavg-0.014*mavg, dir=1, mt=longStop, mavg>mt -> mt*(200+1.4)/200
        m0 = 100 / 7
        self.assertAlmostEqual(o.ott[0], m0 * (1 - 0.014) * (200 + 1.4) / 200, places=10)
        # OTT[2] / OTT[3] shift
        o2 = Ott(OttParams("close", 7, 1.4, "WWMA"))
        outs = [o2.update(100.0 + t) for t in range(6)]
        self.assertIsNone(outs[0][1])
        self.assertIsNone(outs[1][1])
        self.assertEqual(outs[2][1], o2.ott[0])
        self.assertEqual(outs[5][1], o2.ott[3])
        self.assertIsNone(outs[2][2])
        self.assertEqual(outs[3][2], o2.ott[0])
        # VAR on 100,101,...: cmo=0 (math.sum na) until bar 8, then |cmo|=1 and alpha=2/3
        v = Ott(OttParams("close", 2, 1.4, "VAR"))
        for t in range(10):
            v.update(100.0 + t)
        self.assertEqual(v.mavg[:8], [0.0] * 8)
        self.assertAlmostEqual(v.mavg[8], 72.0, places=10)
        self.assertAlmostEqual(v.mavg[9], (2 / 3) * 109 + (1 / 3) * 72.0, places=10)

    def test_standalone_cross_semantics(self):
        rows = synth_rows(400, TF_MS["15m"], 1_700_000_000_000 - 1_700_000_000_000 % TF_MS["15m"], seed=3)
        sigs, _ = run_ott_signals(rows, "15m", TF_MS["15m"], OTT_SIG)
        o = Ott(OTT_SIG.ott)
        for r in rows:
            o.update(r[4])
        exp = []
        for t in range(3, len(rows)):
            m, mp, ln, lp = o.mavg[t], o.mavg[t - 1], o.ott[t - 2], o.ott[t - 3]
            if m > ln and mp <= lp:
                exp.append((t, 1))
            if m < ln and mp >= lp:
                exp.append((t, -1))
        self.assertEqual([(s["bar_index"], s["dir"]) for s in sigs], exp)
        self.assertTrue(any(d == 1 for _, d in exp) and any(d == -1 for _, d in exp))

    def test_htf_no_lookahead(self):
        h4ms, l15 = TF_MS["4h"], TF_MS["15m"]
        t0 = 1_700_000_000_000 - 1_700_000_000_000 % h4ms
        closes = [100, 103, 101, 106, 104, 108, 107, 111, 109, 114, 112, 116]
        mk = lambda cl: [[t0 + k * h4ms, c, c + 1, c - 1, c, 1.0] for k, c in enumerate(cl)]
        ref = Ott(SMC.ott)
        for c in closes:
            ref.update(c)
        k = 7
        ltf_ts = [t0 + k * h4ms + i * l15 for i in range(16)] + [t0 + (k + 1) * h4ms + i * l15 for i in range(16)]
        # bars 0..6 closed, bar 7 (the one containing the first 16 LTF bars) still forming
        ma, line = build_htf(ltf_ts, mk(closes)[:7], SMC.ott, h4ms)
        for i in range(16):
            self.assertEqual(ma[i], ref.mavg[6])
            self.assertEqual(line[i], ref.ott[4])
        # bar 7 now closed (and even rewritten): bucket-7 values must not move; bucket 8 sees bar 7
        c2 = list(closes)
        c2[7] = 999
        ma2, line2 = build_htf(ltf_ts, mk(c2)[:8], SMC.ott, h4ms)
        for i in range(16):                       # includes the LAST LTF bar of bucket 7
            self.assertEqual(ma2[i], ref.mavg[6])
            self.assertEqual(line2[i], ref.ott[4])
        ref2 = Ott(SMC.ott)
        for c in c2:
            ref2.update(c)
        self.assertEqual(ma2[16], ref2.mavg[7])
        self.assertEqual(line2[16], ref2.ott[5])
        # warm-up: before bar 2 the line is na
        ma3, line3 = build_htf([t0 + 1 * h4ms + 5 * l15], mk(closes)[:3], SMC.ott, h4ms)
        self.assertEqual(ma3[0], ref.mavg[0])
        self.assertIsNone(line3[0])

    def test_pine_style_descending_loops(self):
        self.assertEqual(list(pine_range(5, 2)), [5, 4, 3, 2])
        self.assertEqual(list(pine_range(2, 5)), [2, 3, 4, 5])
        self.assertEqual(list(pine_range(3, 3)), [3])
        self.assertEqual(list(pine_range(0, -2)), [0, -1, -2])
        self.assertEqual(list(pine_range(None, 4)), [])
        self.assertEqual(scan_last(5, 2, lambda i: i in (4, 3)), 3)     # descending: last visited = smallest
        self.assertEqual(scan_last(2, 5, lambda i: i in (3, 4)), 4)     # ascending: last visited = largest
        eng = SmcEngine(SMC, "15m", TF_MS["15m"])
        rnd = random.Random(1)
        n = 40
        eng.O = [rnd.random() for _ in range(n)]
        eng.C = [rnd.random() for _ in range(n)]
        for _ in range(500):
            a, b = rnd.randint(-12, n + 3), rnd.randint(-12, n + 3)
            t = n - 1
            for bearish in (True, False):
                ref = scan_last(a, b, lambda i: 0 <= i <= t and ((eng.O[i] > eng.C[i]) if bearish else (eng.O[i] < eng.C[i])))
                self.assertEqual(eng._scan(a, b, t, bearish), ref)
        self.assertIsNone(eng._scan(None, 3, 5, True))

    def test_retest_counting(self):
        eng = SmcEngine(SMC, "15m", TF_MS["15m"])
        z = Zone(1, False, "Bu-OB", False, 110.0, 100.0, 1_000, 0, SMC.ote_depth)
        eng.zones.append(z)
        ctx = {"ott_bull": True, "ott_bear": False, "htf_bull": True, "htf_bear": False, "atr": 5.0,
               "sweep_lo": 105.0, "sweep_hi": None, "eq": 120.0, "h0": 130.0, "l0": 95.0}
        outside = (125, 127, 120, 122)
        qual = (101, 105, 100.5, 104)             # inside OTE sub-zone, bullish rejection candle
        seq = [outside, qual, (103, 106, 101, 105), outside, qual, outside, qual]
        touches, nsig = [], []
        for i, (o, h, l, c) in enumerate(seq):
            eng._process_zones(i, 10_000 + i * 900_000, o, h, l, c, ctx)
            touches.append(z.touches)
            nsig.append(len(eng.signals))
        self.assertEqual(touches, [0, 1, 1, 1, 2, 2, 3])
        self.assertEqual(nsig, [0, 1, 1, 1, 2, 2, 2])           # 3rd entry (touches=3 > 2) suppressed
        self.assertEqual(eng.signals[0]["score"], 5)            # ltf+htf+touch1+sweep+eq
        self.assertEqual(eng.signals[1]["score"], 4)
        self.assertEqual(eng.funnel["skip_already_fired"], 1)
        self.assertEqual(eng.funnel["skip_retests_exceeded"], 1)
        # close beyond the zone kills it
        eng._process_zones(7, 0, 99, 100, 90, 95, ctx)
        self.assertEqual(eng.zones, [])

    def test_atr_rma_seed(self):
        eng = SmcEngine(SMC, "15m", TF_MS["15m"])
        for i in range(20):
            eng.step(i * 900_000, 100, 101, 99, 100, None, None)
        self.assertAlmostEqual(eng.atr, 2.0, places=10)

    def test_entry_freshness(self):
        sm = _mk_sig("SMC", 0, 1, "z")                       # entry 100, SL 99, TP 103 -> risk 1.0
        t0 = sm["close_ms"]
        self.assertIsNone(entry_stale_reason(sm, 100.1, []))
        self.assertIn("past entry", entry_stale_reason(sm, 100.4, []))        # ran 0.4R > 0.25R
        self.assertIsNone(entry_stale_reason(sm, 99.6, []))                    # 0.4R against <= 0.5R
        self.assertIn("against", entry_stale_reason(sm, 99.4, []))
        self.assertEqual(entry_stale_reason(sm, 100.0, [[t0, 100, 100.2, 98.9, 99.5, 1]]), "SL already touched")
        self.assertEqual(entry_stale_reason(sm, 100.0, [[t0, 100, 103.2, 99.5, 103, 1]]), "TP already touched")
        self.assertIsNone(entry_stale_reason(sm, 100.0, [[t0 - 300000, 100, 110, 90, 100, 1]]))  # before signal: ignored
        sh = dict(sm, dir=-1, sl=101.0, tp=97.0)
        self.assertIn("past entry", entry_stale_reason(sh, 99.6, []))
        ot = _mk_sig("OTT", 0, 1)                            # price 100, OTT 99.9 -> risk 0.1
        self.assertIn("past entry", entry_stale_reason(ot, 100.05, []))
        self.assertIsNone(entry_stale_reason(dict(ot, ott=100.5), 150, []))    # invalid risk: not filtered

    def test_limit_near_market_reprice(self):
        sm = _mk_sig("SMC", 0, 1, "z")                       # entry 100, SL 99, TP 103
        self.assertIsNone(reprice_entry(sm, 100.2, 100.3))
        self.assertEqual(sm["orig_entry"], 100.0)
        self.assertGreaterEqual(sm["entry"], 100.3)           # long limit sits at/above the ask -> fills
        self.assertAlmostEqual(sm["rr"], (103 - sm["entry"]) / (sm["entry"] - 99))
        sh = dict(_mk_sig("SMC", 0, -1, "z"), sl=101.0, tp=97.0)
        self.assertIsNone(reprice_entry(sh, 99.8, 99.9))
        self.assertLessEqual(sh["entry"], 99.8)               # short limit at/below the bid -> fills
        low = _mk_sig("SMC", 0, 1, "z")
        self.assertIn("RR", reprice_entry(low, 101.9, 102.0))  # RR collapsed -> dropped
        self.assertIn("beyond", reprice_entry(_mk_sig("SMC", 0, 1, "z"), 98.0, 98.5))  # limit at/below SL is invalid
        ot = _mk_sig("OTT", 0, 1)
        self.assertIsNone(reprice_entry(ot, 100.2, 100.3))    # OTT untouched
        self.assertNotIn("orig_entry", ot)

    def test_ideal_vs_executable_tracking(self):
        sm = _mk_sig("SMC", 0, 1, "z")                       # bar-close entry 100, SL 99, TP 103
        self.assertIsNone(reprice_entry(sm, 100.4, 100.5))   # live limit ~100.5 -> worse RR
        st = new_state(0)
        tr = trade_from_signal(sm)
        st["trades"].append(tr)
        self.assertEqual(tr["ideal_entry"], 100.0)
        e = tr["entry_ms"]
        resolve_trades(st, [[e, 100.6, 103.5, 100.5, 103, 1]], lambda: 0.0)   # TP hit
        self.assertEqual(tr["status"], "TP")
        self.assertGreater(tr["ideal_net_r"], tr["net_r"])   # the delay cost shows up as lost R
        self.assertIn("vs", build_summary(st, e + 3_600_000))

    def test_result_replies_to_signal(self):
        st = new_state(0)
        tg = FakeTg()
        bar = 10_000_000_000
        sig = _mk_sig("SMC", bar, 1, "1:Bu-OB")
        deliver([sig], st, tg, bar + 900_000)
        tr = st["trades"][0]
        self.assertEqual(tr["msg_id"], tg.last_id)            # alert's message_id saved on the trade
        alert_id = tr["msg_id"]
        resolve_trades(st, [[tr["entry_ms"], 100, 104, 100, 103, 1]], lambda: 0.0)   # TP
        self.assertEqual(flush_result_notifications(st, tg, tr["exit_ms"] + 60_000), 1)
        self.assertEqual(tg.replies[-1], alert_id)            # result threaded under the alert
        old = {"status": "SL", "notified": False, "exit_ms": 5, "dir": 1, "tf": "15m", "label": "x", "grade": "B",
               "score": 4, "net_pct": -1.0, "net_r": -1.0, "spread_pct": 0.0, "entry": 1, "sl": 1, "tp": 1}
        st["trades"].append(old)                              # pre-upgrade trade: no msg_id -> plain message
        flush_result_notifications(st, tg, 10)
        self.assertIsNone(tg.replies[-1])

    def test_deduplication(self):
        st = new_state(0)
        now = 10_000_000_000
        bar = now - 15 * 60_000 - TF_MS["15m"] + 60_000      # closed ~14 min ago
        smc = _mk_sig("SMC", bar, 1, "123:Bu-OB")
        ott = _mk_sig("OTT", bar, 1)
        tg = FakeTg([False, True])
        self.assertEqual(deliver([smc, ott], st, tg, now), [])          # send fails -> nothing recorded
        self.assertEqual(st["sent"], {})
        out = deliver([smc, ott], st, tg, now)                          # retry succeeds -> ONE combined message
        self.assertEqual(len(out), 1)
        self.assertIn("SMC+OTT", out[0])
        self.assertEqual(len(st["trades"]), 1)
        self.assertEqual(deliver([smc, ott], st, tg, now + 300_000), [])  # replay / restart: never resend
        self.assertEqual(len(tg.msgs), 1)
        smc2 = _mk_sig("SMC", bar, 1, "999:Bu-BB")                      # same bar, other zone -> new key
        self.assertEqual(len(deliver([smc, ott, smc2], st, tg, now)), 1)
        self.assertEqual(len(st["trades"]), 2)
        short = _mk_sig("OTT", bar, -1)
        self.assertEqual(len(deliver([short], st, tg, now)), 1)
        st2 = new_state(0)
        self.assertEqual(deliver([smc], st2, FakeTg(), now, quarantine=True), [])   # quarantine: seen, not sent
        self.assertIn(sig_key(smc), st2["sent"])
        self.assertEqual(st2["trades"], [])

    def test_causality_and_determinism(self):
        start = 1_700_000_000_000 - 1_700_000_000_000 % TF_MS["4h"]
        rows = synth_rows(1500, TF_MS["15m"], start, seed=11)
        h4 = synth_rows(300, TF_MS["4h"], start - 10 * TF_MS["4h"], seed=5)
        e1, o1, _ = analyze_tf("15m", rows, h4)
        e2, o2, _ = analyze_tf("15m", rows, h4)
        self.assertEqual(e1.signals, e2.signals)
        cut = 1100
        e3, o3, _ = analyze_tf("15m", rows[:cut], h4)
        self.assertEqual([s for s in e1.signals if s["bar_index"] < cut], e3.signals)
        self.assertEqual([s for s in o1 if s["bar_index"] < cut], o3)
        self.assertGreater(e1.funnel["zone_created"], 0)

    def test_resolution_sl_first_and_costs(self):
        st = new_state(0)
        tr = trade_from_signal(_mk_sig("SMC", 0, 1, "1:x"))
        st["trades"].append(tr)
        e = tr["entry_ms"]
        rows5 = [[e, 100, 100.5, 99.5, 100, 1], [e + 300_000, 100, 104, 98.5, 100, 1]]   # hits TP(103) and SL(99)
        done = resolve_trades(st, rows5, lambda: 0.01)
        self.assertEqual(done[0]["status"], "SL")
        self.assertAlmostEqual(done[0]["gross_pct"], -1.0)
        self.assertAlmostEqual(done[0]["net_pct"], -1.0 - 0.06 - 0.01)

    # ---- regression tests for the 1.1.1 audit patches ---------------------------------
    def test_patch2_tp_validity_without_rr_filter(self):
        cfg = SmcConfig(use_rr_filter=False)
        base = {"ott_bull": True, "ott_bear": False, "htf_bull": True, "htf_bear": False, "atr": 5.0,
                "sweep_lo": 105.0, "sweep_hi": None, "eq": 120.0, "l0": 95.0}

        def run(h0):
            eng = SmcEngine(cfg, "15m", TF_MS["15m"])
            eng.zones.append(Zone(1, False, "Bu-OB", False, 110.0, 100.0, 1_000, 0, cfg.ote_depth))
            eng._process_zones(0, 10_000, 101, 105, 100.5, 104, dict(base, h0=h0))
            return eng
        self.assertEqual(run(None).signals, [])                  # no TP -> no signal
        self.assertEqual(run(100.2).signals, [])                 # long with TP below entry -> no signal
        self.assertEqual(run(None).funnel["reject_tp_invalid"], 1)
        self.assertEqual(len(run(130.0).signals), 1)             # valid TP still fires
        st = new_state(0)                                         # legacy/bad trade must not crash resolution
        tr = trade_from_signal(_mk_sig("SMC", 0, 1, "1:x"))
        tr["tp"] = None
        st["trades"].append(tr)
        self.assertEqual(resolve_trades(st, [[tr["entry_ms"], 100, 101, 99.5, 100, 1]], lambda: 0.0), [])
        self.assertEqual(tr["status"], "INVALID")

    def test_patch3_cache_hole_heals_and_weekend_is_not_a_hole(self):
        tf, m = "15m", TF_MS["15m"]
        now = 1_797_000_000_000 - 1_797_000_000_000 % m           # a Friday afternoon, market open
        truth = synth_rows(1200, m, now - m - 1199 * m, seed=1)
        hole = truth[-60][0]

        class Full:
            def candles(self, tf_, s_, e_):
                return [r for r in truth if s_ <= r[0] <= e_], 0
        rows, _ = update_tf(Full(), tf, [r for r in truth if r[0] != hole], now, truth[0][0])
        self.assertTrue(any(r[0] == hole for r in rows))
        self.assertEqual(validate_rows(closed_only(rows, tf, now), tf, now, 300), [])
        # a normal weekend closure inside the recent window must NOT be treated as a hole
        t0 = week_floor(now) - WEEK_MS
        ts = [x for x in range(t0, t0 + 2 * WEEK_MS, m) if not market_closed(x)]
        self.assertIsNone(find_heal_start(ts, m, 2000))
        ts_hole = [x for x in ts if x != ts[500]]
        self.assertEqual(find_heal_start(ts_hole, m, 2000), ts[499])

    def test_patch7_deadline_and_hung_alert(self):
        c = HLClient()
        c.deadline = time.monotonic() - 1
        with self.assertRaises(ApiError):                         # raised before any network I/O
            c.post({"type": "meta"})
        from unittest import mock
        d = tempfile.mkdtemp()
        sent: list = []

        class TG:
            enabled = True

            def send(self, text):
                sent.append(text)
                return True
        now = int(time.time() * 1000)                              # marker mtime is real wall-clock
        with mock.patch.object(globals_ := sys.modules[__name__], "LOCK_PATH", os.path.join(d, "l")), \
                mock.patch.object(globals_, "HUNG_PATH", os.path.join(d, "h")), \
                mock.patch.object(globals_, "Telegram", TG):
            with open(globals_.LOCK_PATH, "w") as f:
                f.write(str(now - 5 * 60_000))
            self.assertFalse(warn_if_hung(now))                   # 5 min: still a normal run
            with open(globals_.LOCK_PATH, "w") as f:
                f.write(str(now - 30 * 60_000))
            self.assertTrue(warn_if_hung(now))                    # 30 min: hung -> alert
            self.assertFalse(warn_if_hung(now))                   # rate limited by the marker file
        self.assertEqual(len(sent), 1)

    def test_patch1_state_persisted_before_late_failure(self):
        from unittest import mock
        mod = sys.modules[__name__]
        d = tempfile.mkdtemp()
        now = int(time.time() * 1000)
        cache = {}
        for tf_, n in {"5m": 3300, "15m": 3300, "1h": 3300, "4h": 600}.items():
            m = TF_MS[tf_]
            cache[tf_] = synth_rows(n, m, (now // m) * m - m - (n - 1) * m, seed=9)
        m15 = TF_MS["15m"]
        bar = (now // m15) * m15 - m15
        sent: list = []

        class TG:
            enabled = True

            def send(self, text):
                sent.append(text)
                return True

        def fake_analyze(tf, rows, h4, **k):
            class E:
                signals: list = []
            e = E()
            if tf == "15m":
                e.signals = [_mk_sig("SMC", bar, 1, "123:Bu-OB", tf="15m")]
            return e, [], []

        def boom(*a, **k):
            raise RuntimeError("simulated late-stage failure")
        with mock.patch.object(mod, "STATE_PATH", os.path.join(d, "s.json")), \
                mock.patch.object(mod, "CANDLE_PATH", os.path.join(d, "c.json")), \
                mock.patch.object(mod, "LOCK_PATH", os.path.join(d, "l")), \
                mock.patch.object(mod, "Telegram", TG), mock.patch.object(mod, "analyze_tf", fake_analyze), \
                mock.patch.object(mod, "entry_blocked", lambda ms: False), \
                mock.patch.object(mod, "entry_stale_reason", lambda *a, **k: None):
            atomic_write_json(mod.CANDLE_PATH, {"v": 1, "tf": cache})
            with mock.patch.object(mod, "resolve_trades", boom):
                self.assertEqual(run_once(offline=True), 0)       # no crash, state survives
            self.assertTrue(os.path.exists(mod.STATE_PATH))
            first = sum("\u00b7 SMC \u00b7 15m" in x for x in sent)
            self.assertEqual(first, 1)
            run_once(offline=True)                                # next tick: must NOT resend
            self.assertEqual(sum("\u00b7 SMC \u00b7 15m" in x for x in sent), 1)

    # ---- regression tests for the 1.1.2 audit patches ---------------------------------
    def test_patch4_settle_delay(self):
        b = 1_800_000_000_000 - 1_800_000_000_000 % 900_000          # a 15m/5m/1h-aligned boundary
        self.assertAlmostEqual(settle_delay_s(b + 2_000), 8.0)        # 2s after the close -> wait 8s more
        self.assertAlmostEqual(settle_delay_s(b), 10.0)
        self.assertEqual(settle_delay_s(b + 10_000), 0.0)
        self.assertEqual(settle_delay_s(b + 150_000), 0.0)            # mid-bar tick: no wait

    def test_patch6_quarantine_survives_aborted_run(self):
        from unittest import mock
        mod = sys.modules[__name__]
        d = tempfile.mkdtemp()
        now = int(time.time() * 1000)
        cache = {}
        for tf_, n in {"5m": 3300, "15m": 3300, "1h": 3300, "4h": 600}.items():
            m = TF_MS[tf_]
            cache[tf_] = synth_rows(n, m, (now // m) * m - m - (n - 1) * m, seed=9)
        m15 = TF_MS["15m"]
        bar = (now // m15) * m15 - m15
        sent: list = []

        class TG:
            enabled = True

            def send(self, text):
                sent.append(text)
                return True

        class DeadClient:                                             # instrument check fails -> run aborts early
            deadline = None

            def instrument(self):
                raise ApiError("boom")

        def fake_analyze(tf, rows, h4, **k):
            class E:
                signals: list = []
            e = E()
            if tf == "15m":
                e.signals = [_mk_sig("SMC", bar, 1, "123:Bu-OB", tf="15m")]
            return e, [], []
        n_sig = lambda: sum("\u00b7 SMC \u00b7 15m" in x for x in sent)
        with mock.patch.object(mod, "STATE_PATH", os.path.join(d, "s.json")), \
                mock.patch.object(mod, "CANDLE_PATH", os.path.join(d, "c.json")), \
                mock.patch.object(mod, "LOCK_PATH", os.path.join(d, "l")), \
                mock.patch.object(mod, "Telegram", TG), mock.patch.object(mod, "analyze_tf", fake_analyze), \
                mock.patch.object(mod, "entry_blocked", lambda ms: False), \
                mock.patch.object(mod, "settle_delay_s", lambda ms: 0.0):
            atomic_write_json(mod.CANDLE_PATH, {"v": 1, "tf": cache})
            with open(mod.STATE_PATH, "w") as f:
                f.write("{corrupt")                                   # unrecoverable state, no .bak
            with mock.patch.object(mod, "HLClient", DeadClient):
                self.assertEqual(run_once(offline=False), 1)          # aborted before any delivery
            saved = json.load(open(mod.STATE_PATH))
            self.assertTrue(saved["quarantine_pending"])              # flag persisted through the abort
            self.assertEqual(run_once(offline=True), 0)               # next run: must NOT send, only mark seen
            self.assertEqual(n_sig(), 0)
            saved = json.load(open(mod.STATE_PATH))
            self.assertFalse(saved["quarantine_pending"])             # cleared by a complete analysis
            self.assertTrue(any(k.startswith("SMC|15m|") for k in saved["sent"]))
            run_once(offline=True)
            self.assertEqual(n_sig(), 0)                              # and it never leaks out afterwards

    def test_patch8_result_notification_retried(self):
        st = new_state(0)
        tr = trade_from_signal(_mk_sig("SMC", 0, 1, "1:x"))
        st["trades"].append(tr)
        e = tr["entry_ms"]
        resolve_trades(st, [[e, 100, 104, 100, 103, 1]], lambda: 0.0)   # TP
        self.assertEqual(tr["status"], "TP")
        self.assertIs(tr["notified"], False)
        now = tr["exit_ms"] + 60_000
        tg = FakeTg([False, True])
        self.assertEqual(flush_result_notifications(st, tg, now), 0)    # Telegram down: stays pending
        self.assertIs(tr["notified"], False)
        self.assertEqual(flush_result_notifications(st, tg, now), 1)    # retried next tick
        self.assertEqual(flush_result_notifications(st, tg, now), 0)    # and only once
        old = {"status": "SL", "notified": False, "exit_ms": 0, "dir": 1, "tf": "15m", "label": "x", "grade": "B",
               "score": 4, "net_pct": -1.0, "net_r": -1.0, "spread_pct": 0.0}
        st["trades"].append(old)
        self.assertEqual(flush_result_notifications(st, FakeTg(), 10 * DAY_MS), 0)   # >24h old: dropped, no spam
        self.assertIs(old["notified"], True)

    def test_patch_hygiene(self):
        import dataclasses
        from unittest import mock
        mod = sys.modules[__name__]
        long = "\n".join(f"<b>line {i}</b> " + "x" * 50 for i in range(200))
        out = safe_truncate(long)
        self.assertLessEqual(len(out), 4000)
        self.assertEqual(out.count("<b>"), out.count("</b>"))          # no split tag
        self.assertEqual(safe_truncate("short"), "short")
        with mock.patch.object(mod, "SMC", dataclasses.replace(SMC, htf_tf="1h")):
            with self.assertRaises(ValueError):
                validate_config()                                       # htf_tf can no longer silently diverge
        d = tempfile.mkdtemp()
        sent: list = []

        class TG:
            enabled = True

            def send(self, t):
                sent.append(t)
                return True
        with mock.patch.object(mod, "Telegram", TG):
            p = os.path.join(d, "crash")
            now = int(time.time() * 1000)
            self.assertTrue(marker_alert(p, now, 3600, "x"))
            self.assertFalse(marker_alert(p, now, 3600, "x"))           # rate limited
        self.assertEqual(len(sent), 1)

    def test_msb_guard_switch_is_effective(self):
        ms, h4ms = TF_MS["15m"], TF_MS["4h"]
        start = 1_700_000_000_000 - 1_700_000_000_000 % h4ms
        rows = synth_rows(1400, ms, start, seed=4)
        h4 = synth_rows(1400 * ms // h4ms + 40, h4ms, start - 6 * h4ms, seed=504)
        import dataclasses
        dead, _, _ = analyze_tf("15m", rows, h4, smc_cfg=dataclasses.replace(SMC, msb_guard="dead"))
        lag, _, _ = analyze_tf("15m", rows, h4, smc_cfg=dataclasses.replace(SMC, msb_guard="lagged"))
        self.assertGreater(dead.funnel["struct_flip_bull"] + dead.funnel["struct_flip_bear"],
                           lag.funnel["struct_flip_bull"] + lag.funnel["struct_flip_bear"])


def run_tests() -> int:
    suite = unittest.defaultTestLoader.loadTestsFromTestCase(FlashpointTests)
    res = unittest.TextTestRunner(verbosity=2).run(suite)
    return 0 if res.wasSuccessful() else 1


# =============================================================================
def main(argv=None) -> int:
    global SMC
    ap = argparse.ArgumentParser(description="FLASHPOINT signal engine")
    ap.add_argument("--replay", metavar="TF")
    ap.add_argument("--parity", nargs=2, metavar=("TF", "FILE"))
    ap.add_argument("--htf-csv", metavar="FILE", help="optional 4h TradingView export for --parity")
    ap.add_argument("--dump-funnel", action="store_true")
    ap.add_argument("--offline", action="store_true", help="use cached candles only (no network)")
    ap.add_argument("--test", action="store_true")
    ap.add_argument("--msb-guard", choices=("dead", "lagged"),
                    help="override SMC.msb_guard for this invocation (see the DECISION note in SmcConfig)")
    ap.add_argument("-v", "--verbose", action="store_true")
    a = ap.parse_args(argv)
    logging.basicConfig(level=logging.DEBUG if a.verbose else logging.INFO,
                        format="%(asctime)s %(levelname)s %(message)s", stream=sys.stderr)
    if a.msb_guard:
        SMC = dc_replace(SMC, msb_guard=a.msb_guard)
    try:
        if a.test:
            return run_tests()
        if a.replay:
            return cmd_replay(a.replay, a.offline)
        if a.parity:
            return cmd_parity(a.parity[0], a.parity[1], a.htf_csv)
        if a.dump_funnel:
            return cmd_funnel(a.offline)
        return run_once(offline=a.offline)
    except ApiError as e:
        log.error("API error: %s", e)
        return 2
    except Exception as e:  # PATCH hygiene: an unexpected crash of the live run must not be silent
        log.exception("unhandled error")
        if not (a.test or a.replay or a.parity or a.dump_funnel):
            marker_alert(CRASH_PATH, int(time.time() * 1000), ENG.crash_realert_s,
                         f"⚠️ <b>FLASHPOINT health</b>\nRun crashed: {esc(type(e).__name__)}: {esc(str(e))[:300]}")
        return 3


if __name__ == "__main__":
    sys.exit(main())
