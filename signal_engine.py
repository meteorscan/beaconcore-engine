#!/usr/bin/env python3
"""GOLD perpetual market intelligence and signal engine for Hyperliquid.

Signal-only: this application never signs orders, places orders, or accesses wallet keys.
All market reads use Hyperliquid's public POST /info endpoint.
"""
from __future__ import annotations

import argparse
import email.utils
import hashlib
import html
import json
import logging
import math
import os
import sys
import tempfile
import time
import xml.etree.ElementTree as ET
from dataclasses import dataclass, field
from datetime import datetime, timezone, timedelta, date
from decimal import Decimal, ROUND_DOWN
from pathlib import Path
from typing import Any, Iterable, Optional

import numpy as np
import pandas as pd
import requests

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

LOG = logging.getLogger("gold_engine")
INTERVAL_MS: dict[str, int] = {
    "5m": 5 * 60_000,
    "15m": 15 * 60_000,
    "1h": 60 * 60_000,
    "4h": 4 * 60 * 60_000,
    "1d": 24 * 60 * 60_000,
}
SUPPORTED_INTERVALS = tuple(INTERVAL_MS)
CACHE_NAMESPACE = "_gold_engine"
STATE_NAMESPACE = "_gold_engine"
SCHEMA_VERSION = 1
# Trade-management alerts (entry/TP/stop/expiry) are queued in state and retried until
# delivered. A queued alert older than this is dropped: a very late "stop touched" is noise.
PENDING_ALERT_MAX_AGE_MS = 24 * 3_600_000
PENDING_ALERT_QUEUE_LIMIT = 200
# Alerts delayed beyond this get a "delivered late" note so the person knows the event is old.
LATE_ALERT_NOTE_AFTER_MS = 15 * 60_000


def env_float(name: str, default: Optional[float] = None) -> Optional[float]:
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        return default
    try:
        value = float(raw)
        return value if math.isfinite(value) else default
    except ValueError:
        LOG.warning("Ignoring invalid numeric environment variable %s", name)
        return default


def env_num(name: str, default: float) -> float:
    """Like env_float for settings that always have a default. An explicit 0 stays 0
    (the old `env_float(...) or default` pattern silently turned it into the default)."""
    value = env_float(name, default)
    return default if value is None else value


def env_int(name: str, default: int) -> int:
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        return default
    try:
        return int(raw)
    except ValueError:
        LOG.warning("Ignoring invalid integer environment variable %s", name)
        return default


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def iso_now() -> str:
    return utc_now().isoformat(timespec="seconds")


def utc_ms() -> int:
    return int(time.time() * 1000)


def parse_iso_ms(value: Any) -> Optional[int]:
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return int(parsed.timestamp() * 1000)
    except (ValueError, TypeError, OverflowError):
        return None


@dataclass
class Config:
    api_url: str = os.getenv("HL_API_URL", "https://api.hyperliquid.xyz").rstrip("/")
    target_asset: str = os.getenv("HL_GOLD_ASSET", "GOLD").strip()
    target_dex: str = os.getenv("HL_GOLD_DEX", "").strip()
    candles_file: Path = Path(os.getenv("CANDLE_CACHE_FILE", "candle_cache.json"))
    state_file: Path = Path(os.getenv("STATE_FILE", "state.json"))
    request_timeout: float = env_num("HL_REQUEST_TIMEOUT", 15.0)
    request_retries: int = max(0, env_int("HL_REQUEST_RETRIES", 3))
    candle_bars: int = min(1000, max(230, env_int("CANDLE_HISTORY_BARS", 350)))
    # Per-timeframe cap on persisted candles, so the cache file stops growing forever.
    candle_cache_max_bars: int = max(500, env_int("CANDLE_CACHE_MAX_BARS", 2000))
    stale_multiplier: float = env_num("STALE_CANDLE_MULTIPLIER", 2.5)
    minimum_coverage: float = env_num("MINIMUM_DATA_COVERAGE", 65.0)
    strong_score: float = env_num("STRONG_SIGNAL_SCORE", 80.0)
    valid_score: float = env_num("VALID_SIGNAL_SCORE", 70.0)
    watch_score: float = env_num("WATCHLIST_SCORE", 55.0)
    minimum_rr: float = env_num("MINIMUM_REWARD_RISK", 1.8)
    max_risk_pct: float = env_num("MAX_ACCOUNT_RISK_PCT", 0.5)
    max_concurrent_risk_pct: float = env_num("MAX_CONCURRENT_RISK_PCT", 1.0)
    account_equity: Optional[float] = field(default_factory=lambda: env_float("ACCOUNT_EQUITY_USD"))
    contract_multiplier: Optional[float] = field(default_factory=lambda: env_float("CONTRACT_MULTIPLIER"))
    taker_fee_rate: Optional[float] = field(default_factory=lambda: env_float("TAKER_FEE_RATE"))
    leverage: Optional[float] = field(default_factory=lambda: env_float("CONFIGURED_LEVERAGE"))
    funding_period_hours: float = env_num("FUNDING_PERIOD_HOURS", 1.0)
    expected_hold_hours: Optional[float] = field(default_factory=lambda: env_float("EXPECTED_HOLD_HOURS"))
    signal_cooldown_hours: float = env_num("SIGNAL_COOLDOWN_HOURS", 3.0)
    setup_expiry_hours: float = env_num("SETUP_EXPIRY_HOURS", 12.0)
    # OI/price "since previous observation" is only trusted when that observation is recent;
    # after an outage or a very late cron the change would span an unknown, longer window.
    observation_max_age_minutes: float = env_num("OBSERVATION_MAX_AGE_MINUTES", 30.0)
    oi_change_alert_pct: float = env_num("OI_CHANGE_ALERT_PCT", 3.0)
    abnormal_funding_abs: float = env_num("ABNORMAL_FUNDING_ABS", 0.0005)
    volatility_alert_atr_pct: float = env_num("VOLATILITY_ALERT_ATR_PCT", 0.008)
    volatility_expansion_multiplier: float = env_num("VOLATILITY_EXPANSION_MULTIPLIER", 1.5)
    fred_api_key: str = os.getenv("FRED_API_KEY", "").strip()
    dxy_fred_series: str = os.getenv("FRED_DXY_SERIES", "").strip()
    macro_rss_urls: list[str] = field(default_factory=lambda: [x.strip() for x in os.getenv("MACRO_RSS_URLS", "").split(",") if x.strip()])
    macro_refresh_hours: float = env_num("MACRO_REFRESH_HOURS", 6.0)
    macro_calendar_days: int = env_int("FRED_CALENDAR_LOOKAHEAD_DAYS", 14)
    tg_token: str = os.getenv("TG_BOT_TOKEN", "").strip()
    tg_chat_id: str = os.getenv("TG_CHAT_ID", "").strip()
    telegram_timeout: float = env_num("TELEGRAM_TIMEOUT", 15.0)
    market_name: str = "GOLD perpetual"

    def validate(self) -> None:
        if not self.target_asset:
            raise ValueError("HL_GOLD_ASSET cannot be empty")
        if self.max_risk_pct <= 0 or self.max_risk_pct > 0.5:
            raise ValueError("MAX_ACCOUNT_RISK_PCT must be greater than 0 and no more than 0.5")
        if self.minimum_rr < 1.8:
            raise ValueError("MINIMUM_REWARD_RISK cannot be below 1.8")
        if not (0 <= self.watch_score < self.valid_score <= self.strong_score <= 100):
            raise ValueError("Signal thresholds must satisfy 0 <= WATCHLIST_SCORE < VALID_SIGNAL_SCORE <= STRONG_SIGNAL_SCORE <= 100")
        if not (0 <= self.minimum_coverage <= 100):
            raise ValueError("MINIMUM_DATA_COVERAGE must be between 0 and 100")
        if self.request_timeout <= 0:
            raise ValueError("HL_REQUEST_TIMEOUT must be positive")
        if self.stale_multiplier <= 0 or self.macro_refresh_hours <= 0:
            raise ValueError("Stale multiplier and macro refresh interval must be positive")
        if not 1 <= self.macro_calendar_days <= 60:
            raise ValueError("FRED_CALENDAR_LOOKAHEAD_DAYS must be between 1 and 60")
        if self.signal_cooldown_hours < 0 or self.setup_expiry_hours <= 0:
            raise ValueError("Signal cooldown cannot be negative and setup expiry must be positive")
        if self.taker_fee_rate is not None and self.taker_fee_rate < 0:
            raise ValueError("TAKER_FEE_RATE cannot be negative")
        if self.oi_change_alert_pct < 0 or self.abnormal_funding_abs < 0 or self.volatility_alert_atr_pct <= 0:
            raise ValueError("Market warning thresholds must be non-negative, with ATR/price strictly positive")
        if self.volatility_expansion_multiplier <= 1:
            raise ValueError("VOLATILITY_EXPANSION_MULTIPLIER must be greater than 1")
        if self.account_equity is not None and self.account_equity <= 0:
            raise ValueError("ACCOUNT_EQUITY_USD must be positive")
        if self.contract_multiplier is not None and self.contract_multiplier <= 0:
            raise ValueError("CONTRACT_MULTIPLIER must be positive")
        if self.max_concurrent_risk_pct < self.max_risk_pct:
            raise ValueError("MAX_CONCURRENT_RISK_PCT cannot be below MAX_ACCOUNT_RISK_PCT")
        if self.leverage is not None and self.leverage <= 0:
            raise ValueError("CONFIGURED_LEVERAGE must be positive")
        if self.funding_period_hours <= 0:
            raise ValueError("FUNDING_PERIOD_HOURS must be positive")
        if self.observation_max_age_minutes <= 0 or self.telegram_timeout <= 0:
            raise ValueError("OBSERVATION_MAX_AGE_MINUTES and TELEGRAM_TIMEOUT must be positive")
        if self.expected_hold_hours is not None and self.expected_hold_hours < 0:
            raise ValueError("EXPECTED_HOLD_HOURS cannot be negative")


# ---------------------------------------------------------------------------
# Logging and safe persistence
# ---------------------------------------------------------------------------

class JsonLogFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload = {
            "timestamp": datetime.fromtimestamp(record.created, timezone.utc).isoformat(timespec="seconds"),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        return json.dumps(payload, ensure_ascii=False)


def configure_logging() -> None:
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonLogFormatter())
    root = logging.getLogger()
    root.handlers.clear()
    root.addHandler(handler)
    root.setLevel(os.getenv("LOG_LEVEL", "INFO").upper())


class PersistenceError(RuntimeError):
    pass


def read_json_object(path: Path) -> dict[str, Any]:
    """Read a JSON object. Corrupt files are not replaced or silently reset."""
    if not path.exists():
        return {}
    try:
        with path.open("r", encoding="utf-8") as handle:
            value = json.load(handle)
    except (OSError, json.JSONDecodeError) as exc:
        raise PersistenceError(f"Cannot safely read {path}: {exc}") from exc
    if not isinstance(value, dict):
        raise PersistenceError(f"{path} must contain a JSON object; refusing to overwrite it")
    return value


def atomic_write_json(path: Path, data: dict[str, Any]) -> None:
    """Atomically replace a JSON file after flushing a same-directory temp file."""
    path.parent.mkdir(parents=True, exist_ok=True)
    temp_name: Optional[str] = None
    try:
        with tempfile.NamedTemporaryFile("w", encoding="utf-8", dir=str(path.parent),
                                         prefix=f".{path.name}.", suffix=".tmp", delete=False) as handle:
            temp_name = handle.name
            json.dump(data, handle, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temp_name, path)
        temp_name = None
        try:
            dir_fd = os.open(str(path.parent), os.O_DIRECTORY)
            try:
                os.fsync(dir_fd)
            finally:
                os.close(dir_fd)
        except (AttributeError, OSError):
            pass
    except (OSError, TypeError, ValueError) as exc:
        raise PersistenceError(f"Atomic write failed for {path}: {exc}") from exc
    finally:
        if temp_name and os.path.exists(temp_name):
            try:
                os.unlink(temp_name)
            except OSError:
                pass


def namespace_for(root: dict[str, Any], preferred_key: str) -> dict[str, Any]:
    """Return a namespaced dict without replacing any pre-existing non-dict value."""
    key = preferred_key
    suffix = 1
    while key in root and not isinstance(root[key], dict):
        key = f"{preferred_key}_{suffix}"
        suffix += 1
    if key not in root:
        root[key] = {}
    namespace = root[key]
    namespace.setdefault("schema_version", SCHEMA_VERSION)
    return namespace


def load_stores(config: Config) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any], dict[str, Any]]:
    """Load stores and create additive engine namespaces, preserving unrelated keys."""
    candle_root = read_json_object(config.candles_file)
    state_root = read_json_object(config.state_file)
    candle_ns = namespace_for(candle_root, CACHE_NAMESPACE)
    state_ns = namespace_for(state_root, STATE_NAMESPACE)
    if not isinstance(candle_ns.get("candles"), dict):
        candle_ns["legacy_candles_preserved"] = candle_ns.get("candles")
        candle_ns["candles"] = {}
    state_defaults: dict[str, Any] = {
        "schema_version": SCHEMA_VERSION,
        "current_market_bias": {},
        "previous_signal": None,
        "active_trade_setups": {},
        "signal_identifiers": [],
        "signal_version": 0,
        "last_full_report_date": None,
        "entry_status": {},
        "tp_status": {},
        "sl_status": {},
        "last_alert_timestamps": {},
        "notification_cooldowns": {},
        "last_analysis_timestamp": None,
        "last_processed_candle_timestamp": {},
        "market_observations": [],
        "pending_management_alerts": [],
        "last_macro": {},
    }
    for key, value in state_defaults.items():
        state_ns.setdefault(key, value)
    # Additive type migration: keep any incompatible legacy value before installing
    # the container type expected by this version.
    expected_dicts = ("current_market_bias", "active_trade_setups", "entry_status", "tp_status",
                      "sl_status", "last_alert_timestamps", "notification_cooldowns",
                      "last_processed_candle_timestamp", "last_macro")
    for key in expected_dicts:
        if not isinstance(state_ns.get(key), dict):
            state_ns[f"legacy_{key}_preserved"] = state_ns.get(key)
            state_ns[key] = {}
    for key in ("signal_identifiers", "market_observations", "pending_management_alerts"):
        if not isinstance(state_ns.get(key), list):
            state_ns[f"legacy_{key}_preserved"] = state_ns.get(key)
            state_ns[key] = []
    try:
        state_ns["signal_version"] = max(0, int(state_ns.get("signal_version", 0)))
    except (TypeError, ValueError, OverflowError):
        state_ns["legacy_signal_version_preserved"] = state_ns.get("signal_version")
        state_ns["signal_version"] = 0
    state_ns["schema_version"] = SCHEMA_VERSION
    candle_ns["schema_version"] = SCHEMA_VERSION
    if not isinstance(candle_ns["candles"], dict):
        # Preserve the unexpected old value and start our own isolated subkey.
        prior = candle_ns["candles"]
        candle_ns["legacy_candles_preserved"] = prior
        candle_ns["candles"] = {}
    return candle_root, state_root, candle_ns, state_ns


# ---------------------------------------------------------------------------
# Hyperliquid public API client and market discovery
# ---------------------------------------------------------------------------

class HyperliquidClient:
    def __init__(self, config: Config):
        self.config = config
        self.session = requests.Session()
        self.session.headers.update({"Content-Type": "application/json", "User-Agent": "gold-engine/1.0"})

    def info(self, payload: dict[str, Any]) -> Any:
        url = f"{self.config.api_url}/info"
        last_error: Optional[Exception] = None
        for attempt in range(self.config.request_retries + 1):
            try:
                response = self.session.post(url, json=payload, timeout=self.config.request_timeout)
                if response.status_code == 429 or response.status_code >= 500:
                    if attempt < self.config.request_retries:
                        retry_after = response.headers.get("Retry-After")
                        try:
                            delay = min(20.0, max(0.5, float(retry_after))) if retry_after else min(8.0, 0.75 * (2 ** attempt))
                        except ValueError:
                            delay = min(8.0, 0.75 * (2 ** attempt))
                        time.sleep(delay)
                        continue
                response.raise_for_status()
                try:
                    return response.json()
                except ValueError as exc:
                    raise RuntimeError("Hyperliquid returned a non-JSON response") from exc
            except (requests.RequestException, RuntimeError) as exc:
                last_error = exc
                if attempt < self.config.request_retries:
                    time.sleep(min(8.0, 0.75 * (2 ** attempt)))
                    continue
                break
        raise RuntimeError(f"Hyperliquid info request failed ({payload.get('type', 'unknown')}): {last_error}")

    def discover_markets(self) -> list[dict[str, Any]]:
        """Discover market metadata across native and builder-deployed perpetual DEXs."""
        dexs_response = self.info({"type": "perpDexs"})
        if not isinstance(dexs_response, list):
            raise RuntimeError("Unexpected perpDexs response: expected a list")
        dex_names = [""]
        for item in dexs_response:
            if isinstance(item, dict) and isinstance(item.get("name"), str) and item["name"].strip():
                if item["name"] not in dex_names:
                    dex_names.append(item["name"])

        found: list[dict[str, Any]] = []
        for dex in dex_names:
            payload: dict[str, Any] = {"type": "metaAndAssetCtxs"}
            if dex:
                payload["dex"] = dex
            try:
                response = self.info(payload)
            except Exception as exc:
                LOG.warning("Skipping DEX %s after metadata/context request failed (%s)", dex or "<native>", type(exc).__name__)
                continue
            if not isinstance(response, list) or len(response) < 2:
                LOG.warning("Unexpected metadata/context response for DEX %s", dex or "<native>")
                continue
            meta, contexts = response[0], response[1]
            universe = meta.get("universe") if isinstance(meta, dict) else None
            if not isinstance(universe, list) or not isinstance(contexts, list):
                LOG.warning("Missing universe or asset contexts for DEX %s", dex or "<native>")
                continue
            if len(universe) != len(contexts):
                LOG.warning("Metadata/context count mismatch for DEX %s", dex or "<native>")
            for index, asset in enumerate(universe):
                if index >= len(contexts) or not isinstance(asset, dict) or not isinstance(contexts[index], dict):
                    continue
                name = str(asset.get("name", "")).strip()
                if not name:
                    continue
                canonical = name if ":" in name or not dex else f"{dex}:{name}"
                leaf = canonical.split(":", 1)[-1]
                found.append({
                    "dex": dex,
                    "name": name,
                    "coin": canonical,
                    "leaf": leaf,
                    "metadata": asset,
                    "context": contexts[index],
                    "dex_index": dex_names.index(dex),
                    "universe_index": index,
                })
        if not found:
            raise RuntimeError("No perpetual market metadata/context was retrieved from any DEX")
        return found

    def select_gold_market(self, markets: list[dict[str, Any]]) -> dict[str, Any]:
        requested = self.config.target_asset.strip()
        requested_upper = requested.upper()
        dex_filter = self.config.target_dex.strip().lower()
        exact_canonical = ":" in requested
        matches = []
        for market in markets:
            if market.get("metadata", {}).get("isDelisted") is True:
                continue
            if dex_filter and market["dex"].lower() != dex_filter:
                continue
            if exact_canonical:
                ok = market["coin"].upper() == requested_upper
            else:
                ok = market["leaf"].upper() == requested_upper
            if ok:
                matches.append(market)
        if not matches:
            raise RuntimeError(
                f"No exact GOLD market match for HL_GOLD_ASSET={requested!r} "
                f"and HL_GOLD_DEX={self.config.target_dex!r}. Run --discover and configure the exact market."
            )
        if len(matches) > 1:
            choices = ", ".join(f"{m['coin']} (DEX={m['dex'] or 'native'})" for m in matches)
            raise RuntimeError(f"GOLD market is ambiguous: {choices}. Set HL_GOLD_ASSET to the exact DEX:COIN name or set HL_GOLD_DEX.")
        return matches[0]

    def fetch_candles(self, coin: str, interval: str, start_ms: int, end_ms: int) -> list[dict[str, Any]]:
        payload = {
            "type": "candleSnapshot",
            "req": {"coin": coin, "interval": interval, "startTime": int(start_ms), "endTime": int(end_ms)},
        }
        response = self.info(payload)
        if not isinstance(response, list):
            raise RuntimeError(f"Unexpected candleSnapshot response for {coin} {interval}")
        return [x for x in response if isinstance(x, dict)]

    def fetch_funding_history(self, coin: str, start_ms: int, end_ms: int) -> list[dict[str, Any]]:
        response = self.info({"type": "fundingHistory", "coin": coin, "startTime": start_ms, "endTime": end_ms})
        if not isinstance(response, list):
            raise RuntimeError("Unexpected fundingHistory response")
        return [x for x in response if isinstance(x, dict)]


# ---------------------------------------------------------------------------
# Candle normalization, caching, and quality checks
# ---------------------------------------------------------------------------

REQUIRED_CANDLE_FIELDS = ("t", "T", "o", "h", "l", "c", "v")


def finite_number(value: Any) -> Optional[float]:
    try:
        result = float(value)
        return result if math.isfinite(result) else None
    except (TypeError, ValueError, OverflowError):
        return None


def validate_candle_row(row: dict[str, Any]) -> Optional[dict[str, Any]]:
    if not all(k in row for k in REQUIRED_CANDLE_FIELDS):
        return None
    try:
        start = int(row["t"])
        end = int(row["T"])
    except (TypeError, ValueError, OverflowError):
        return None
    o, h, low, close, volume = (finite_number(row[k]) for k in ("o", "h", "l", "c", "v"))
    if None in (o, h, low, close, volume):
        return None
    if start < 0 or end < start or min(o, h, low, close) <= 0 or volume < 0:
        return None
    if h < max(o, close, low) or low > min(o, close, h):
        return None
    normalized = dict(row)
    normalized.update({"t": start, "T": end, "o": o, "h": h, "l": low, "c": close, "v": volume})
    return normalized


def normalize_candle_records(rows: Iterable[dict[str, Any]]) -> tuple[list[dict[str, Any]], dict[str, int]]:
    issues = {"invalid": 0, "duplicates": 0, "out_of_order": 0}
    accepted: dict[int, dict[str, Any]] = {}
    previous_ts: Optional[int] = None
    for row in rows:
        normalized = validate_candle_row(row)
        if normalized is None:
            issues["invalid"] += 1
            continue
        ts = normalized["t"]
        if previous_ts is not None and ts < previous_ts:
            issues["out_of_order"] += 1
        previous_ts = ts
        if ts in accepted:
            issues["duplicates"] += 1
        accepted[ts] = normalized
    return [accepted[k] for k in sorted(accepted)], issues


def get_cached_candles(client: HyperliquidClient, cache_ns: dict[str, Any], coin: str,
                        interval: str, config: Config, now: int) -> tuple[pd.DataFrame, dict[str, Any]]:
    if interval not in INTERVAL_MS:
        raise ValueError(f"Unsupported timeframe: {interval}")
    market_cache = cache_ns["candles"].setdefault(coin, {})
    if not isinstance(market_cache, dict):
        legacy_bucket = cache_ns.get("legacy_market_cache_preserved")
        if not isinstance(legacy_bucket, dict):
            if legacy_bucket is not None:
                cache_ns["legacy_market_cache_bucket_preserved"] = legacy_bucket
            legacy_bucket = {}
            cache_ns["legacy_market_cache_preserved"] = legacy_bucket
        legacy_bucket[coin] = market_cache
        market_cache = {}
        cache_ns["candles"][coin] = market_cache
    cached_raw = market_cache.get(interval, [])
    if not isinstance(cached_raw, list):
        cached_raw = []
    cached, cache_issues = normalize_candle_records(x for x in cached_raw if isinstance(x, dict))
    duration = INTERVAL_MS[interval]
    if cached:
        start_ms = max(0, cached[-1]["t"] - 2 * duration)
    else:
        start_ms = max(0, now - config.candle_bars * duration)
    api_error: Optional[str] = None
    try:
        fetched = client.fetch_candles(coin, interval, start_ms, now)
        fetched_clean, fetch_issues = normalize_candle_records(fetched)
    except Exception as exc:
        # A failed timeframe must not prevent other frames or cached reporting.
        # Cached candles are never treated as fresh after a failed refresh.
        fetched_clean, fetch_issues = [], {"invalid": 0, "duplicates": 0, "out_of_order": 0}
        api_error = type(exc).__name__
        LOG.warning("Candle refresh failed for %s %s (%s); cached candles will be marked stale", coin, interval, api_error)
    # Overlap between cache and the deliberately backtracked API request is expected;
    # overlapping API candles are deduplicated by timestamp. The newest bars are kept up to
    # a fixed cap (never below the analysis window), so the cache file stays bounded. The
    # analysed frame is built from the same trimmed list, so indicators see a stable window.
    merged, _merge_issues = normalize_candle_records(list(cached) + fetched_clean)
    keep_bars = max(config.candle_cache_max_bars, config.candle_bars)
    if len(merged) > keep_bars:
        merged = merged[-keep_bars:]
    market_cache[interval] = merged

    # T is documented as the candle end timestamp. Only completed candles are used.
    closed = [row for row in merged if row["T"] < now]
    quality: dict[str, Any] = {
        "received": len(merged),
        "closed": len(closed),
        "invalid_rows": cache_issues["invalid"] + fetch_issues["invalid"],
        "duplicate_rows": cache_issues["duplicates"] + fetch_issues["duplicates"],
        "out_of_order_rows": cache_issues["out_of_order"] + fetch_issues["out_of_order"],
        "missing_candle_gaps": 0,
        "gap_ratio": 0.0,
        "gappy": False,
        "stale": True,
        "latest_close_time": None,
        "age_seconds": None,
        "warnings": [],
        "api_refresh_failed": api_error is not None,
    }
    if api_error:
        quality["warnings"].append(f"API refresh failed ({api_error}); cached data is not trusted as current")
    if not closed:
        quality["warnings"].append("No closed candles returned")
        return pd.DataFrame(), quality

    times = np.array([r["t"] for r in closed], dtype=np.int64)
    if len(times) > 1:
        # Keep all historical candles, but judge signal readiness on a recent
        # window. A gap from months ago must not disable the engine forever.
        recent_times = times[-250:]
        quality["missing_candle_gaps"] = int(np.sum(np.diff(recent_times) > duration * 1.5))
        quality["gap_ratio"] = quality["missing_candle_gaps"] / max(1, len(recent_times) - 1)
        quality["gappy"] = quality["gap_ratio"] > 0.05
    latest = closed[-1]
    age = max(0, now - latest["T"])
    quality["latest_close_time"] = latest["T"]
    quality["age_seconds"] = round(age / 1000, 1)
    quality["stale"] = age > duration * config.stale_multiplier or api_error is not None
    if quality["stale"]:
        quality["warnings"].append(f"Latest closed candle is stale ({quality['age_seconds']}s old)")
    if quality["missing_candle_gaps"]:
        quality["warnings"].append(f"{quality['missing_candle_gaps']} candle gap(s) detected ({quality['gap_ratio']:.1%} of intervals)")
    if quality["invalid_rows"] or quality["duplicate_rows"] or quality["out_of_order_rows"]:
        quality["warnings"].append("Candle validation repaired or rejected some records")

    frame = pd.DataFrame(closed)
    frame["time"] = pd.to_datetime(frame["t"], unit="ms", utc=True)
    frame = frame.set_index("time").sort_index()
    frame = frame[["o", "h", "l", "c", "v", "t", "T"]].astype(float)
    frame = frame[~frame.index.duplicated(keep="last")]
    return frame, quality


# ---------------------------------------------------------------------------
# Technical indicators and market structure
# ---------------------------------------------------------------------------

def add_indicators(frame: pd.DataFrame, interval: str) -> pd.DataFrame:
    """Return a copy with indicators calculated from completed OHLCV candles."""
    df = frame.copy()
    close = df["c"].astype(float)
    high = df["h"].astype(float)
    low = df["l"].astype(float)
    volume = df["v"].astype(float)

    for period in (9, 20, 50, 100, 200):
        df[f"ema{period}"] = close.ewm(span=period, adjust=False, min_periods=period).mean()

    delta = close.diff()
    gain = delta.clip(lower=0).ewm(alpha=1 / 14, adjust=False, min_periods=14).mean()
    loss = (-delta.clip(upper=0)).ewm(alpha=1 / 14, adjust=False, min_periods=14).mean()
    rs = gain / loss.replace(0, np.nan)
    df["rsi14"] = 100 - (100 / (1 + rs))
    df.loc[(loss == 0) & (gain > 0), "rsi14"] = 100
    df.loc[(gain == 0) & (loss > 0), "rsi14"] = 0

    ema12 = close.ewm(span=12, adjust=False, min_periods=12).mean()
    ema26 = close.ewm(span=26, adjust=False, min_periods=26).mean()
    df["macd"] = ema12 - ema26
    df["macd_signal"] = df["macd"].ewm(span=9, adjust=False, min_periods=9).mean()
    df["macd_hist"] = df["macd"] - df["macd_signal"]

    prev_close = close.shift(1)
    tr = pd.concat([(high - low), (high - prev_close).abs(), (low - prev_close).abs()], axis=1).max(axis=1)
    df["atr14"] = tr.ewm(alpha=1 / 14, adjust=False, min_periods=14).mean()

    up_move = high.diff()
    down_move = -low.diff()
    plus_dm = pd.Series(np.where((up_move > down_move) & (up_move > 0), up_move, 0.0), index=df.index)
    minus_dm = pd.Series(np.where((down_move > up_move) & (down_move > 0), down_move, 0.0), index=df.index)
    atr_safe = df["atr14"].replace(0, np.nan)
    plus_di = 100 * plus_dm.ewm(alpha=1 / 14, adjust=False, min_periods=14).mean() / atr_safe
    minus_di = 100 * minus_dm.ewm(alpha=1 / 14, adjust=False, min_periods=14).mean() / atr_safe
    dx = 100 * (plus_di - minus_di).abs() / (plus_di + minus_di).replace(0, np.nan)
    df["adx14"] = dx.ewm(alpha=1 / 14, adjust=False, min_periods=14).mean()
    df["plus_di"] = plus_di
    df["minus_di"] = minus_di

    typical = (high + low + close) / 3.0
    if interval == "1d":
        sessions = df.index.to_period("W").astype(str)
    else:
        sessions = df.index.floor("D").astype(str)
    pv = typical * volume
    cumulative_pv = pv.groupby(sessions).cumsum()
    cumulative_volume = volume.groupby(sessions).cumsum().replace(0, np.nan)
    df["vwap"] = cumulative_pv / cumulative_volume

    mid = close.rolling(20, min_periods=20).mean()
    std = close.rolling(20, min_periods=20).std(ddof=0)
    df["bb_mid"] = mid
    df["bb_upper"] = mid + 2 * std
    df["bb_lower"] = mid - 2 * std
    df["volume_ma20"] = volume.rolling(20, min_periods=20).mean()
    df["relative_volume"] = volume / df["volume_ma20"].replace(0, np.nan)

    # Confirm pivots only after `swing_window` closed bars have followed them.
    window = 3
    piv_hi = np.zeros(len(df), dtype=bool)
    piv_lo = np.zeros(len(df), dtype=bool)
    hi_values = high.to_numpy()
    lo_values = low.to_numpy()
    for i in range(window, max(window, len(df) - window)):
        hi_slice = hi_values[i - window:i + window + 1]
        lo_slice = lo_values[i - window:i + window + 1]
        if hi_values[i] == np.max(hi_slice) and np.sum(hi_slice == hi_values[i]) == 1:
            piv_hi[i] = True
        if lo_values[i] == np.min(lo_slice) and np.sum(lo_slice == lo_values[i]) == 1:
            piv_lo[i] = True
    df["pivot_high"] = piv_hi
    df["pivot_low"] = piv_lo
    return df


def extract_structure(df: pd.DataFrame) -> dict[str, Any]:
    if df.empty:
        return {"trend": "unavailable", "label": "Unavailable", "bos_up": False, "bos_down": False,
                "bos_up_event": False, "bos_down_event": False, "choch_up": False, "choch_down": False, "swing_failure_high": False,
                "swing_failure_low": False, "pivot_highs": [], "pivot_lows": [],
                "resistance": None, "support": None}
    # Last three candles cannot confirm a symmetric 3-bar pivot.
    confirmed = df.iloc[:-3] if len(df) > 3 else df.iloc[0:0]
    highs = confirmed[confirmed["pivot_high"]]
    lows = confirmed[confirmed["pivot_low"]]
    pivot_highs = [{"index": int(row["t"]), "price": float(row["h"]), "rsi": finite_number(row.get("rsi14"))}
                   for _, row in highs.tail(4).iterrows()]
    pivot_lows = [{"index": int(row["t"]), "price": float(row["l"]), "rsi": finite_number(row.get("rsi14"))}
                  for _, row in lows.tail(4).iterrows()]
    trend = "neutral"
    label = "Mixed structure"
    if len(pivot_highs) >= 2 and len(pivot_lows) >= 2:
        hh = pivot_highs[-1]["price"] > pivot_highs[-2]["price"]
        hl = pivot_lows[-1]["price"] > pivot_lows[-2]["price"]
        lh = pivot_highs[-1]["price"] < pivot_highs[-2]["price"]
        ll = pivot_lows[-1]["price"] < pivot_lows[-2]["price"]
        if hh and hl:
            trend, label = "bullish", "Higher highs and higher lows"
        elif lh and ll:
            trend, label = "bearish", "Lower highs and lower lows"
    last_row = df.iloc[-1]
    last_close = float(last_row["c"])
    last_candle_high = float(last_row["h"])
    last_candle_low = float(last_row["l"])
    last_high = pivot_highs[-1]["price"] if pivot_highs else None
    last_low = pivot_lows[-1]["price"] if pivot_lows else None
    bos_up = last_high is not None and last_close > last_high
    bos_down = last_low is not None and last_close < last_low
    # bos_up/bos_down are STATES (true on every candle while price stays beyond the pivot).
    # The *_event flags are true only on the candle that first closed beyond the level.
    prev_close = float(df.iloc[-2]["c"]) if len(df) >= 2 else None
    bos_up_event = bool(bos_up and prev_close is not None and prev_close <= last_high)
    bos_down_event = bool(bos_down and prev_close is not None and prev_close >= last_low)
    # A swing failure pattern requires a wick through a confirmed level and a
    # close back inside the prior range on the current closed candle.
    swing_failure_high = last_high is not None and last_candle_high > last_high and last_close < last_high
    swing_failure_low = last_low is not None and last_candle_low < last_low and last_close > last_low
    return {
        "trend": trend,
        "label": label,
        "bos_up": bool(bos_up),
        "bos_down": bool(bos_down),
        "bos_up_event": bos_up_event,
        "bos_down_event": bos_down_event,
        "choch_up": bool(bos_up and trend == "bearish"),
        "choch_down": bool(bos_down and trend == "bullish"),
        "swing_failure_high": bool(swing_failure_high),
        "swing_failure_low": bool(swing_failure_low),
        "pivot_highs": pivot_highs,
        "pivot_lows": pivot_lows,
        "resistance": last_high,
        "support": last_low,
    }


def last_value(row: pd.Series, key: str) -> Optional[float]:
    return finite_number(row.get(key))


def trend_direction(df: pd.DataFrame) -> Optional[int]:
    if df.empty or len(df) < 205:
        return None
    row = df.iloc[-1]
    vals = [last_value(row, x) for x in ("c", "ema20", "ema50", "ema200")]
    if any(x is None for x in vals):
        return None
    close, e20, e50, e200 = vals  # type: ignore[misc]
    if close > e50 and e50 > e200 and e20 > e50:
        return 1
    if close < e50 and e50 < e200 and e20 < e50:
        return -1
    return 0


# ---------------------------------------------------------------------------
# Optional macro intelligence (FRED + configured RSS feeds)
# ---------------------------------------------------------------------------

FRED_DEFAULT_SERIES = {
    "treasury_10y_nominal": "DGS10",
    "treasury_10y_real": "DFII10",
    "fed_funds": "DFF",
    "cpi": "CPIAUCSL",
    "pce": "PCEPI",
    "employment_payrolls": "PAYEMS",
}


def fetch_fred_series(config: Config, series_id: str) -> Optional[dict[str, Any]]:
    if not config.fred_api_key:
        return None
    url = "https://api.stlouisfed.org/fred/series/observations"
    try:
        response = requests.get(url, params={"series_id": series_id, "api_key": config.fred_api_key,
                                             "file_type": "json", "sort_order": "desc", "limit": 3},
                                timeout=config.request_timeout)
        response.raise_for_status()
        body = response.json()
        observations = body.get("observations", [])
        usable = [o for o in observations if isinstance(o, dict) and o.get("value") not in (None, ".")]
        if not usable:
            return None
        latest = usable[0]
        previous = usable[1] if len(usable) > 1 else None
        latest_value = finite_number(latest.get("value"))
        previous_value = finite_number(previous.get("value")) if previous else None
        if latest_value is None:
            return None
        return {"series_id": series_id, "value": latest_value, "date": latest.get("date"),
                "previous_value": previous_value, "previous_date": previous.get("date") if previous else None,
                "change": latest_value - previous_value if previous_value is not None else None,
                "source": "FRED", "retrieved_at": iso_now()}
    except (requests.RequestException, ValueError, TypeError, KeyError) as exc:
        LOG.warning("Macro series %s unavailable (%s)", series_id, type(exc).__name__)
        return None


def fetch_fred_release_calendar(config: Config) -> list[dict[str, Any]]:
    """Fetch source-published dates for selected high-impact US economic releases."""
    if not config.fred_api_key:
        return []
    base = "https://api.stlouisfed.org/fred"
    try:
        response = requests.get(
            f"{base}/releases",
            params={"api_key": config.fred_api_key, "file_type": "json", "limit": 1000,
                     "order_by": "name", "sort_order": "asc"},
            timeout=config.request_timeout,
        )
        response.raise_for_status()
        body = response.json()
        releases = body.get("releases", [])
        if not isinstance(releases, list):
            return []

        selected: dict[str, dict[str, Any]] = {}
        for item in releases:
            if not isinstance(item, dict):
                continue
            name = str(item.get("name", "")).strip()
            lowered = name.lower()
            release_id = item.get("id")
            if release_id is None:
                continue
            if "consumer price index" in lowered:
                selected.setdefault("CPI", {"id": release_id, "name": name})
            elif "personal income and outlays" in lowered or "personal consumption expenditures" in lowered:
                selected.setdefault("PCE", {"id": release_id, "name": name})
            elif "employment situation" in lowered:
                selected.setdefault("Employment Situation", {"id": release_id, "name": name})
            elif "fomc" in lowered or "federal open market committee" in lowered:
                selected.setdefault("Federal Reserve / FOMC", {"id": release_id, "name": name})

        today = utc_now().date()
        last_day = today + timedelta(days=config.macro_calendar_days)
        upcoming: list[dict[str, Any]] = []
        for label, release in selected.items():
            dates_response = requests.get(
                f"{base}/release/dates",
                params={"api_key": config.fred_api_key, "file_type": "json",
                         "release_id": release["id"], "limit": 10000, "sort_order": "asc",
                         "include_release_dates_with_no_data": "true"},
                timeout=config.request_timeout,
            )
            dates_response.raise_for_status()
            dates_body = dates_response.json()
            date_rows = dates_body.get("release_dates", [])
            if not isinstance(date_rows, list):
                continue
            for date_row in date_rows:
                if not isinstance(date_row, dict):
                    continue
                try:
                    event_day = date.fromisoformat(str(date_row.get("date", "")))
                except ValueError:
                    continue
                if today <= event_day <= last_day:
                    upcoming.append({
                        "category": label,
                        "release_name": release["name"],
                        "release_id": release["id"],
                        "date": event_day.isoformat(),
                        "source": "FRED release calendar",
                        "time": None,
                    })
        unique = {(item["release_id"], item["date"]): item for item in upcoming}
        return sorted(unique.values(), key=lambda item: (item["date"], item["category"]))
    except (requests.RequestException, ValueError, TypeError, KeyError) as exc:
        LOG.warning("FRED release calendar unavailable (%s)", type(exc).__name__)
        return []


def parse_rss_feed(url: str, timeout: float) -> list[dict[str, Any]]:
    try:
        response = requests.get(url, timeout=timeout, headers={"User-Agent": "gold-engine/1.0"})
        response.raise_for_status()
        root = ET.fromstring(response.content)
        items: list[dict[str, Any]] = []
        for node in root.iter():
            tag = node.tag.rsplit("}", 1)[-1].lower()
            if tag not in ("item", "entry"):
                continue
            fields: dict[str, str] = {}
            for child in node:
                child_tag = child.tag.rsplit("}", 1)[-1].lower()
                if child_tag == "link" and child.attrib.get("href"):
                    fields["link"] = child.attrib["href"]
                elif child.text:
                    fields[child_tag] = child.text.strip()
            title = fields.get("title")
            date_text = fields.get("pubdate") or fields.get("published") or fields.get("updated")
            if not title:
                continue
            published = None
            if date_text:
                try:
                    dt = email.utils.parsedate_to_datetime(date_text)
                    if dt.tzinfo is None:
                        dt = dt.replace(tzinfo=timezone.utc)
                    published = dt.astimezone(timezone.utc).isoformat(timespec="seconds")
                except (TypeError, ValueError, OverflowError):
                    published = date_text
            items.append({"title": title[:300], "published": published, "link": fields.get("link"), "feed": url})
        return items[:20]
    except (requests.RequestException, ET.ParseError, ValueError) as exc:
        LOG.warning("Configured macro RSS feed unavailable (%s): %s", url, exc)
        return []


def get_macro_intelligence(config: Config, state_ns: dict[str, Any], force: bool = False) -> dict[str, Any]:
    cached = state_ns.get("last_macro")
    if isinstance(cached, dict) and not force:
        retrieved = parse_iso_ms(cached.get("retrieved_at"))
        if retrieved and utc_ms() - retrieved < config.macro_refresh_hours * 3_600_000:
            cached_series = cached.get("series") if isinstance(cached.get("series"), dict) else {}
            cached_headlines = cached.get("headlines") if isinstance(cached.get("headlines"), list) else []
            cached_releases = cached.get("upcoming_releases") if isinstance(cached.get("upcoming_releases"), list) else []
            return {
                "retrieved_at": cached.get("retrieved_at"),
                "source_coverage": cached.get("source_coverage") if isinstance(cached.get("source_coverage"), list) else [],
                "series": {str(k): v for k, v in cached_series.items() if isinstance(v, dict)},
                "headlines": [x for x in cached_headlines if isinstance(x, dict)],
                "upcoming_releases": [x for x in cached_releases if isinstance(x, dict)],
                "dxy_status": cached.get("dxy_status", "Unavailable"),
                "headline_note": cached.get("headline_note", "Feed headlines are source observations, not independently verified event analysis."),
            }

    macro: dict[str, Any] = {"retrieved_at": iso_now(), "source_coverage": [], "series": {}, "headlines": [],
                             "upcoming_releases": [], "dxy_status": "Unavailable"}
    series_map = dict(FRED_DEFAULT_SERIES)
    if config.dxy_fred_series:
        series_map["dxy_configured_series"] = config.dxy_fred_series
    for label, series_id in series_map.items():
        value = fetch_fred_series(config, series_id)
        if value:
            macro["series"][label] = value
            macro["source_coverage"].append(f"{label}:{series_id}")
    if "dxy_configured_series" in macro["series"]:
        macro["dxy_status"] = "Configured FRED series available; verify it is the DXY series"

    macro["upcoming_releases"] = fetch_fred_release_calendar(config)
    headline_items: list[dict[str, Any]] = []
    for feed_url in config.macro_rss_urls:
        headline_items.extend(parse_rss_feed(feed_url, config.request_timeout))
    # Keep only recent observations with a parseable timestamp; don't infer a future macro event.
    cutoff = utc_now() - timedelta(days=3)
    for item in headline_items:
        published_ms = parse_iso_ms(item.get("published"))
        if published_ms is not None and published_ms >= int(cutoff.timestamp() * 1000):
            macro["headlines"].append(item)
    macro["headline_note"] = "Feed headlines are source observations, not independently verified event analysis."
    state_ns["last_macro"] = macro
    return macro


def macro_direction(macro: dict[str, Any]) -> Optional[int]:
    """Return a broad gold-direction hint: +1 supportive, -1 adverse, 0 mixed."""
    votes: list[int] = []
    series = macro.get("series", {}) if isinstance(macro, dict) else {}
    # DXY and real yields usually have an inverse directional relationship with gold.
    dxy = series.get("dxy_configured_series") if isinstance(series, dict) else None
    real = series.get("treasury_10y_real") if isinstance(series, dict) else None
    nominal = series.get("treasury_10y_nominal") if isinstance(series, dict) else None
    for item in (dxy, real, nominal):
        change = finite_number(item.get("change")) if isinstance(item, dict) else None
        if change is not None:
            votes.append(1 if change < 0 else -1 if change > 0 else 0)
    if not votes:
        return None
    score = sum(votes)
    return 1 if score > 0 else -1 if score < 0 else 0


# ---------------------------------------------------------------------------
# Derivatives, bias, scoring, and three independent strategies
# ---------------------------------------------------------------------------

WEIGHTS = {
    "higher_timeframe_trend": 20,
    "market_structure": 15,
    "entry_timeframe_confirmation": 15,
    "momentum": 10,
    "volume_and_oi": 15,
    "funding_and_positioning": 10,
    "volatility_and_liquidity": 10,
    "macro_conditions": 5,
}


def derive_market_bias(frames: dict[str, pd.DataFrame]) -> dict[str, str]:
    groups = {
        "scalping": ("5m", "15m"),
        "intraday": ("1h", "4h"),
        "swing": ("4h", "1d"),
    }
    output: dict[str, str] = {}
    for label, timeframes in groups.items():
        values = [trend_direction(frames.get(tf, pd.DataFrame())) for tf in timeframes]
        usable = [v for v in values if v is not None]
        if not usable:
            output[label] = "Unavailable"
            continue
        score = sum(usable) / len(usable)
        if score >= 0.75:
            output[label] = "Strong Bullish"
        elif score >= 0.25:
            output[label] = "Bullish"
        elif score <= -0.75:
            output[label] = "Strong Bearish"
        elif score <= -0.25:
            output[label] = "Bearish"
        else:
            output[label] = "Neutral"
    return output


def derivatives_read(market: dict[str, Any], state_ns: dict[str, Any], now: int, config: Config) -> dict[str, Any]:
    ctx = market["context"]
    mark = finite_number(ctx.get("markPx"))
    oi = finite_number(ctx.get("openInterest"))
    funding = finite_number(ctx.get("funding"))
    volume = finite_number(ctx.get("dayNtlVlm"))
    mid = finite_number(ctx.get("midPx"))
    oracle = finite_number(ctx.get("oraclePx"))
    impact = ctx.get("impactPxs")
    impact_spread_pct = None
    if isinstance(impact, list) and len(impact) >= 2:
        a, b = finite_number(impact[0]), finite_number(impact[1])
        if a is not None and b is not None and mark:
            impact_spread_pct = abs(b - a) / mark * 100

    observations = state_ns.get("market_observations", [])
    previous = observations[-1] if isinstance(observations, list) and observations else None
    oi_change_pct = None
    prev_price_change_pct = None
    previous_age_minutes: Optional[float] = None
    if isinstance(previous, dict) and previous.get("coin") == market.get("coin"):
        prev_ts = finite_number(previous.get("timestamp"))
        age_ms = now - prev_ts if prev_ts is not None else None
        if age_ms is None or age_ms < 0 or age_ms > config.observation_max_age_minutes * 60_000:
            # Do not present a multi-hour (or unknown-length) move as a short-term change.
            LOG.info("Previous OI/price observation is too old or undated; short-term change unavailable")
        else:
            previous_age_minutes = round(age_ms / 60_000, 1)
            prev_oi = finite_number(previous.get("open_interest"))
            prev_mark = finite_number(previous.get("mark_price"))
            if oi is not None and prev_oi not in (None, 0):
                oi_change_pct = (oi / prev_oi - 1) * 100
            if mark is not None and prev_mark not in (None, 0):
                prev_price_change_pct = (mark / prev_mark - 1) * 100

    positioning = "Unavailable"
    if oi_change_pct is not None and prev_price_change_pct is not None:
        if oi_change_pct > 0.5 and prev_price_change_pct > 0.05:
            positioning = "Increasing positioning with rising price (long accumulation is one possible reading)"
        elif oi_change_pct > 0.5 and prev_price_change_pct < -0.05:
            positioning = "Increasing positioning with falling price (short accumulation is one possible reading)"
        elif oi_change_pct < -0.5 and prev_price_change_pct > 0.05:
            positioning = "OI falling while price rises (short covering is one possible reading)"
        elif oi_change_pct < -0.5 and prev_price_change_pct < -0.05:
            positioning = "OI falling while price falls (long liquidation is one possible reading)"
        else:
            positioning = "No clear short-term OI/price signal"

    prev_day = finite_number(ctx.get("prevDayPx"))
    change_24h_pct = (mark / prev_day - 1) * 100 if mark is not None and prev_day not in (None, 0) else None
    crowding_read = "Unavailable"
    if funding is not None:
        if funding >= config.abnormal_funding_abs:
            crowding_read = "Positive funding: potential long-side crowding; this is a risk indicator, not proof of trader positioning."
        elif funding <= -config.abnormal_funding_abs:
            crowding_read = "Negative funding: potential short-side crowding; this is a risk indicator, not proof of trader positioning."
        else:
            crowding_read = "Funding is not beyond the default crowding threshold."

    observation = {"timestamp": now, "coin": market.get("coin"), "open_interest": oi, "mark_price": mark, "funding": funding}
    if not isinstance(observations, list):
        observations = []
    observations.append(observation)
    state_ns["market_observations"] = observations[-300:]
    return {
        "mark_price": mark,
        "mid_price": mid,
        "oracle_price": oracle,
        "open_interest": oi,
        "open_interest_notional_estimate": oi * mark if oi is not None and mark is not None else None,
        "open_interest_change_pct": oi_change_pct,
        "price_change_since_previous_observation_pct": prev_price_change_pct,
        "previous_observation_age_minutes": previous_age_minutes,
        "funding_rate": funding,
        "day_notional_volume": volume,
        "price_change_24h_pct": change_24h_pct,
        "impact_spread_pct": impact_spread_pct,
        "positioning_read": positioning,
        "crowding_read": crowding_read,
        "context_timestamp": now,
    }


def fetch_funding_cached(client: HyperliquidClient, state_ns: dict[str, Any], coin: str,
                         now: int, config: Config) -> list[dict[str, Any]]:
    key = f"funding_history:{coin}"
    cached = state_ns.get(key)
    if isinstance(cached, dict):
        refreshed = parse_iso_ms(cached.get("retrieved_at"))
        cached_rows = cached.get("rows")
        if refreshed and now - refreshed < 30 * 60_000 and isinstance(cached_rows, list):
            safe_rows = []
            for row in cached_rows:
                if not isinstance(row, dict):
                    continue
                rate = finite_number(row.get("funding_rate"))
                timestamp = finite_number(row.get("time"))
                if rate is not None and timestamp is not None:
                    safe_rows.append({"funding_rate": rate, "time": int(timestamp),
                                      "premium": finite_number(row.get("premium"))})
            return safe_rows
    try:
        rows = client.fetch_funding_history(coin, now - 7 * 24 * 60 * 60_000, now)
        valid = []
        for row in rows:
            rate = finite_number(row.get("fundingRate"))
            timestamp = finite_number(row.get("time"))
            if rate is not None and timestamp is not None:
                valid.append({"funding_rate": rate, "time": int(timestamp), "premium": finite_number(row.get("premium"))})
        valid.sort(key=lambda x: x["time"])
        state_ns[key] = {"retrieved_at": iso_now(), "rows": valid[-250:]}
        return valid[-250:]
    except Exception as exc:  # Funding history is optional, so it must not stop technical analysis.
        LOG.warning("Funding history unavailable for %s: %s", coin, exc)
        return []


def score_components(direction: str, frames: dict[str, pd.DataFrame], structures: dict[str, dict[str, Any]],
                     derivatives: dict[str, Any], macro: dict[str, Any], entry_timeframe: str = "15m") -> dict[str, Any]:
    """Score evidence in one direction and scale coverage down for missing inputs."""
    sign = 1 if direction == "LONG" else -1
    components: dict[str, Optional[float]] = {}
    effective_weights: dict[str, float] = {key: 0.0 for key in WEIGHTS}

    # A single available higher timeframe contributes only half of its component weight.
    htf_values = [trend_direction(frames.get(tf, pd.DataFrame())) for tf in ("4h", "1d")]
    htf_values = [x for x in htf_values if x is not None]
    components["higher_timeframe_trend"] = (sum(htf_values) / len(htf_values)) * sign if htf_values else None
    if htf_values:
        effective_weights["higher_timeframe_trend"] = WEIGHTS["higher_timeframe_trend"] * len(htf_values) / 2.0

    structure_values = []
    for tf in ("1h", "4h"):
        value = structures.get(tf, {}).get("trend")
        if value in ("bullish", "bearish"):
            structure_values.append(1 if value == "bullish" else -1)
    components["market_structure"] = (sum(structure_values) / len(structure_values)) * sign if structure_values else None
    if structure_values:
        effective_weights["market_structure"] = WEIGHTS["market_structure"] * len(structure_values) / 2.0

    entry_df = frames.get(entry_timeframe, pd.DataFrame())
    if not entry_df.empty and len(entry_df) >= 205:
        row = entry_df.iloc[-1]
        close = last_value(row, "c")
        e20 = last_value(row, "ema20")
        e50 = last_value(row, "ema50")
        raw = None
        if close is not None and e20 is not None and e50 is not None:
            raw = 1 if close > e20 > e50 else -1 if close < e20 < e50 else 0
        components["entry_timeframe_confirmation"] = raw * sign if raw is not None else None
        if raw is not None:
            effective_weights["entry_timeframe_confirmation"] = WEIGHTS["entry_timeframe_confirmation"]
    else:
        components["entry_timeframe_confirmation"] = None

    if not entry_df.empty and len(entry_df) >= 35:
        row = entry_df.iloc[-1]
        rsi = last_value(row, "rsi14")
        hist = last_value(row, "macd_hist")
        prev_hist = last_value(entry_df.iloc[-2], "macd_hist")
        if rsi is not None and hist is not None and prev_hist is not None:
            raw = 0.5 * (1 if rsi > 52 else -1 if rsi < 48 else 0) + 0.5 * (1 if hist > prev_hist and hist > 0 else -1 if hist < prev_hist and hist < 0 else 0)
            components["momentum"] = max(-1.0, min(1.0, raw)) * sign
            effective_weights["momentum"] = WEIGHTS["momentum"]
        else:
            components["momentum"] = None
    else:
        components["momentum"] = None

    # Volume and directional OI/price behavior each account for half this component.
    relvol = last_value(entry_df.iloc[-1], "relative_volume") if not entry_df.empty else None
    volume_vote = (1.0 if relvol >= 1.2 else 0.0) if relvol is not None else None
    oi_change = finite_number(derivatives.get("open_interest_change_pct"))
    price_change = finite_number(derivatives.get("price_change_since_previous_observation_pct"))
    oi_vote: Optional[float] = None
    if oi_change is not None and price_change is not None:
        if oi_change > 0.3 and abs(price_change) > 0.05:
            oi_vote = 1.0 if price_change * sign > 0 else -1.0
        elif oi_change < -0.3:
            # Falling OI can mean deleveraging/closing on either side, not a clean directional vote.
            oi_vote = 0.0
    available_subvotes = [x for x in (volume_vote, oi_vote) if x is not None]
    components["volume_and_oi"] = sum(available_subvotes) / len(available_subvotes) if available_subvotes else None
    if available_subvotes:
        effective_weights["volume_and_oi"] = (WEIGHTS["volume_and_oi"] / 2.0) * len(available_subvotes)

    funding = finite_number(derivatives.get("funding_rate"))
    if funding is not None:
        # Crowded positive funding is a mild warning for longs, negative funding for shorts.
        components["funding_and_positioning"] = (1.0 if funding < -0.0001 else -1.0 if funding > 0.0001 else 0.0) * sign
        effective_weights["funding_and_positioning"] = WEIGHTS["funding_and_positioning"]
    else:
        components["funding_and_positioning"] = None

    # ATR is one half of this component; a usable impact spread supplies the other half.
    atr = last_value(entry_df.iloc[-1], "atr14") if not entry_df.empty else None
    close = last_value(entry_df.iloc[-1], "c") if not entry_df.empty else None
    spread = finite_number(derivatives.get("impact_spread_pct"))
    sub_scores: list[float] = []
    if atr is not None and close is not None and close > 0:
        atr_pct = atr / close
        sub_scores.append(-1.0 if atr_pct > 0.025 else 0.0 if atr_pct < 0.0002 else 0.5)
        effective_weights["volatility_and_liquidity"] += WEIGHTS["volatility_and_liquidity"] / 2.0
    if spread is not None:
        sub_scores.append(-1.0 if spread > 0.5 else 0.0)
        effective_weights["volatility_and_liquidity"] += WEIGHTS["volatility_and_liquidity"] / 2.0
    components["volatility_and_liquidity"] = sum(sub_scores) / len(sub_scores) if sub_scores else None

    macro_vote = macro_direction(macro)
    components["macro_conditions"] = macro_vote * sign if macro_vote is not None else None
    if macro_vote is not None:
        effective_weights["macro_conditions"] = WEIGHTS["macro_conditions"]

    available_weight = sum(effective_weights.values())
    if available_weight <= 0:
        score = 0.0
    else:
        weighted = sum(effective_weights[key] * float(value) for key, value in components.items() if value is not None)
        score = max(0.0, min(100.0, (weighted / available_weight + 1.0) * 50.0))
    return {
        "score": round(score, 1),
        "available_weight": round(available_weight, 1),
        "coverage_pct": round(available_weight, 1),
        "components": components,
        "weight_map": effective_weights,
    }


def build_strategy_candidates(frames: dict[str, pd.DataFrame], structures: dict[str, dict[str, Any]],
                              derivatives: dict[str, Any], macro: dict[str, Any]) -> list[dict[str, Any]]:
    candidates: list[dict[str, Any]] = []
    higher = {"LONG": False, "SHORT": False}
    for direction, sign in (("LONG", 1), ("SHORT", -1)):
        vals = [trend_direction(frames.get(tf, pd.DataFrame())) for tf in ("4h", "1d")]
        vals = [v for v in vals if v is not None]
        higher[direction] = bool(vals) and sum(vals) / len(vals) >= 0.5 if sign == 1 else bool(vals) and sum(vals) / len(vals) <= -0.5

    for tf in ("15m", "1h"):
        df = frames.get(tf, pd.DataFrame())
        if df.empty or len(df) < 220:
            continue
        row = df.iloc[-1]
        prev = df.iloc[-2]
        close = last_value(row, "c")
        atr = last_value(row, "atr14")
        if close is None or atr is None or atr <= 0:
            continue
        structure = structures.get(tf, {})
        last_close_time = int(row["T"])
        body_bull = close > float(row["o"])
        body_bear = close < float(row["o"])
        prev_high = float(prev["h"])
        prev_low = float(prev["l"])
        ema20 = last_value(row, "ema20")
        ema50 = last_value(row, "ema50")
        rsi = last_value(row, "rsi14")
        prev_rsi = last_value(prev, "rsi14")
        hist = last_value(row, "macd_hist")
        prev_hist = last_value(prev, "macd_hist")
        relvol = last_value(row, "relative_volume")

        # A. Pullback: higher-timeframe direction, retracement into EMA20/EMA50,
        # then a closed-candle recovery through the prior candle extreme.
        for direction, sign in (("LONG", 1), ("SHORT", -1)):
            if higher[direction] and ema20 is not None and ema50 is not None:
                recent = df.iloc[-4:]
                if direction == "LONG":
                    touched = float(recent["l"].min()) <= ema20 + 0.35 * atr and float(recent["l"].min()) >= ema20 - 1.0 * atr
                    recovery = body_bull and close > prev_high and rsi is not None and prev_rsi is not None and rsi > prev_rsi and rsi >= 45
                else:
                    touched = float(recent["h"].max()) >= ema20 - 0.35 * atr and float(recent["h"].max()) <= ema20 + 1.0 * atr
                    recovery = body_bear and close < prev_low and rsi is not None and prev_rsi is not None and rsi < prev_rsi and rsi <= 55
                if touched and recovery and ((direction == "LONG" and close > ema50) or (direction == "SHORT" and close < ema50)):
                    candidates.append({"strategy": "Pullback", "direction": direction, "timeframe": tf,
                                       "entry_reference": ema20, "entry_zone_low": ema20 - 0.15 * atr,
                                       "entry_zone_high": ema20 + 0.15 * atr, "atr": atr,
                                       "signal_candle_time": last_close_time,
                                       "invalidation_price": max((x["price"] for x in structure.get("pivot_lows", []) if x["price"] < close), default=None) if direction == "LONG" else min((x["price"] for x in structure.get("pivot_highs", []) if x["price"] > close), default=None),
                                       "reason": "Higher-timeframe trend with a retracement toward EMA20 and closed-candle momentum recovery.",
                                       "invalidation": "A confirmed close through the pullback swing structure against the setup."})

        # B. Breakout: prior 20-bar range excluding the signal candle, plus relative volume expansion.
        if len(df) >= 230 and relvol is not None and relvol >= 1.2:
            prior = df.iloc[-21:-1]
            range_high = float(prior["h"].max())
            range_low = float(prior["l"].min())
            range_width = range_high - range_low
            # Only the ATR bound: the old max(6*ATR, 2.5% of price) resolved to the 2.5% leg
            # on gold (~$100 at $4,000), so almost any 20-bar range counted as compact.
            range_is_compact = range_width <= BREAKOUT_MAX_RANGE_ATR * atr
            # M8: like Pullback, trade only in the direction the 4h/1d trend supports.
            if higher["LONG"] and range_is_compact and close > range_high and body_bull:
                candidates.append({"strategy": "Breakout", "direction": "LONG", "timeframe": tf,
                                   "entry_reference": range_high, "entry_zone_low": range_high - 0.15 * atr,
                                   "entry_zone_high": range_high + 0.20 * atr, "atr": atr,
                                   # A retest of the broken level is the entry, so only a close
                                   # beyond the whole entry zone invalidates the breakout.
                                   "signal_candle_time": last_close_time, "invalidation_price": range_high - 0.15 * atr,
                                   "reason": f"Closed-candle range break with relative volume {relvol:.2f}x.",
                                   "invalidation": "A confirmed close back below the entry zone under the broken range high."})
            if higher["SHORT"] and range_is_compact and close < range_low and body_bear:
                candidates.append({"strategy": "Breakout", "direction": "SHORT", "timeframe": tf,
                                   "entry_reference": range_low, "entry_zone_low": range_low - 0.20 * atr,
                                   "entry_zone_high": range_low + 0.15 * atr, "atr": atr,
                                   "signal_candle_time": last_close_time, "invalidation_price": range_low + 0.15 * atr,
                                   "reason": f"Closed-candle range break with relative volume {relvol:.2f}x.",
                                   "invalidation": "A confirmed close back above the entry zone over the broken range low."})

        # C. Reversal: RSI divergence at confirmed pivots plus a confirmed CHOCH, taken only
        # when it resumes the higher-timeframe trend (a counter-trend reversal is not traded).
        confirmed = df.iloc[:-3]
        piv_lo = confirmed[confirmed["pivot_low"]].tail(2)
        piv_hi = confirmed[confirmed["pivot_high"]].tail(2)
        bull_div = False
        bull_div_low: Optional[float] = None
        if len(piv_lo) == 2:
            old, new = piv_lo.iloc[0], piv_lo.iloc[1]
            old_rsi, new_rsi = finite_number(old.get("rsi14")), finite_number(new.get("rsi14"))
            bull_div = float(new["l"]) < float(old["l"]) and old_rsi is not None and new_rsi is not None and new_rsi > old_rsi + 3
            bull_div_low = float(new["l"]) if bull_div else None
        swing_failure_low = bool(structure.get("swing_failure_low"))
        if higher["LONG"] and (bull_div or swing_failure_low) and structure.get("choch_up"):
            level = structure.get("resistance") or close
            invalidation_price = bull_div_low if bull_div_low is not None else float(row["l"])
            evidence = "RSI bullish divergence" if bull_div else "a bullish swing-failure pattern"
            if bull_div and swing_failure_low:
                evidence = "RSI bullish divergence and a bullish swing-failure pattern"
            candidates.append({"strategy": "Reversal", "direction": "LONG", "timeframe": tf,
                               "entry_reference": float(level), "entry_zone_low": float(level) - 0.20 * atr,
                               "entry_zone_high": float(level) + 0.15 * atr, "atr": atr,
                               "signal_candle_time": last_close_time, "invalidation_price": invalidation_price,
                               "reason": f"{evidence} at confirmed structure followed by a bullish CHOCH.",
                               "invalidation": "A confirmed close below the divergence or swing-failure wick low."})

        bear_div = False
        bear_div_high: Optional[float] = None
        if len(piv_hi) == 2:
            old, new = piv_hi.iloc[0], piv_hi.iloc[1]
            old_rsi, new_rsi = finite_number(old.get("rsi14")), finite_number(new.get("rsi14"))
            bear_div = float(new["h"]) > float(old["h"]) and old_rsi is not None and new_rsi is not None and new_rsi < old_rsi - 3
            bear_div_high = float(new["h"]) if bear_div else None
        swing_failure_high = bool(structure.get("swing_failure_high"))
        if higher["SHORT"] and (bear_div or swing_failure_high) and structure.get("choch_down"):
            level = structure.get("support") or close
            invalidation_price = bear_div_high if bear_div_high is not None else float(row["h"])
            evidence = "RSI bearish divergence" if bear_div else "a bearish swing-failure pattern"
            if bear_div and swing_failure_high:
                evidence = "RSI bearish divergence and a bearish swing-failure pattern"
            candidates.append({"strategy": "Reversal", "direction": "SHORT", "timeframe": tf,
                               "entry_reference": float(level), "entry_zone_low": float(level) - 0.15 * atr,
                               "entry_zone_high": float(level) + 0.20 * atr, "atr": atr,
                               "signal_candle_time": last_close_time, "invalidation_price": invalidation_price,
                               "reason": f"{evidence} at confirmed structure followed by a bearish CHOCH.",
                               "invalidation": "A confirmed close above the divergence or swing-failure wick high."})

    # Score candidates separately by direction, without assigning values to missing inputs.
    for candidate in candidates:
        scored = score_components(candidate["direction"], frames, structures, derivatives, macro, candidate["timeframe"])
        candidate.update(scored)
    return candidates


def build_trade_setup(candidate: dict[str, Any], frames: dict[str, pd.DataFrame], structures: dict[str, dict[str, Any]],
                      market: dict[str, Any], config: Config) -> Optional[dict[str, Any]]:
    direction = candidate["direction"]
    tf = candidate["timeframe"]
    df = frames[tf]
    row = df.iloc[-1]
    entry = finite_number(candidate.get("entry_reference"))
    zone_low = finite_number(candidate.get("entry_zone_low"))
    zone_high = finite_number(candidate.get("entry_zone_high"))
    atr = finite_number(candidate.get("atr"))
    if None in (entry, zone_low, zone_high, atr) or entry <= 0 or atr <= 0 or zone_low > zone_high:
        return None
    mark = finite_number(market["context"].get("markPx"))
    price_now = mark if mark is not None else finite_number(row.get("c"))
    if price_now is None:
        return None
    distance_to_zone = max(zone_low - price_now, price_now - zone_high, 0.0)
    if distance_to_zone > 0.75 * atr:
        return None

    structure = structures.get(tf, {})
    if direction == "LONG":
        swings = [x["price"] for x in structure.get("pivot_lows", []) if x["price"] < entry]
        recent_low = float(df.iloc[-10:]["l"].min())
        anchor = max(swings) if swings else recent_low
        stop = min(anchor, recent_low) - 0.20 * atr
        risk = entry - stop
        if risk <= 0 or risk > 3.5 * atr:
            return None
        resistance_levels = sorted(set(x["price"] for x in structure.get("pivot_highs", []) if x["price"] > entry))
        if any(x - entry < config.minimum_rr * risk for x in resistance_levels):
            return None
        eligible = [x for x in resistance_levels if x - entry >= config.minimum_rr * risk]
        tp1 = eligible[0] if eligible else entry + max(config.minimum_rr * risk, 2.0 * atr)
        later = [x for x in resistance_levels if x > tp1]
        tp2 = later[0] if later else entry + max(2.5 * risk, 2.8 * atr, (tp1 - entry) * 1.25)
        tp3_candidates = [x for x in resistance_levels if x > tp2]
        tp3 = tp3_candidates[0] if tp3_candidates else None
    else:
        swings = [x["price"] for x in structure.get("pivot_highs", []) if x["price"] > entry]
        recent_high = float(df.iloc[-10:]["h"].max())
        anchor = min(swings) if swings else recent_high
        stop = max(anchor, recent_high) + 0.20 * atr
        risk = stop - entry
        if risk <= 0 or risk > 3.5 * atr:
            return None
        support_levels = sorted(set(x["price"] for x in structure.get("pivot_lows", []) if x["price"] < entry), reverse=True)
        if any(entry - x < config.minimum_rr * risk for x in support_levels):
            return None
        eligible = [x for x in support_levels if entry - x >= config.minimum_rr * risk]
        tp1 = eligible[0] if eligible else entry - max(config.minimum_rr * risk, 2.0 * atr)
        later = [x for x in support_levels if x < tp1]
        tp2 = later[0] if later else entry - max(2.5 * risk, 2.8 * atr, (entry - tp1) * 1.25)
        tp3_candidates = [x for x in support_levels if x < tp2]
        tp3 = tp3_candidates[0] if tp3_candidates else None

    rr1 = abs(tp1 - entry) / risk
    rr2 = abs(tp2 - entry) / risk
    if rr1 + 1e-9 < config.minimum_rr:
        return None
    if direction == "LONG" and not (stop < entry < tp1 < tp2):
        return None
    if direction == "SHORT" and not (tp2 < tp1 < entry < stop):
        return None
    if tp3 is not None and ((direction == "LONG" and tp3 <= tp2) or (direction == "SHORT" and tp3 >= tp2)):
        tp3 = None

    metadata = market.get("metadata", {})
    max_leverage = finite_number(metadata.get("maxLeverage"))
    sz_decimals_raw = metadata.get("szDecimals")
    try:
        sz_decimals = int(sz_decimals_raw)
        precision_available = sz_decimals >= 0
    except (TypeError, ValueError, OverflowError):
        sz_decimals = None
        precision_available = False

    leverage_assessment = "CONFIGURED_LEVERAGE not set; no liquidation-distance estimate."
    if config.leverage is not None:
        if max_leverage is not None and config.leverage > max_leverage:
            leverage_assessment = f"Configured leverage {config.leverage:g}x exceeds market metadata maximum {max_leverage:g}x; do not use this setting."
        else:
            rough_distance_pct = 100.0 / config.leverage
            stop_distance_pct = risk / entry * 100.0
            leverage_assessment = (f"Initial-margin-only adverse-move approximation {rough_distance_pct:.2f}% at {config.leverage:g}x; "
                                   f"stop distance {stop_distance_pct:.2f}%. This is not a liquidation-price calculation. "
                                   "Actual liquidation depends on maintenance margin, fees, funding, collateral and account state.")
            if stop_distance_pct >= rough_distance_pct:
                leverage_assessment += (" WARNING: the stop is at or beyond the adverse move that would use up the initial margin, "
                                        "so the position would likely be liquidated before the stop. Use lower leverage.")
            elif stop_distance_pct >= 0.5 * rough_distance_pct:
                leverage_assessment += (" CAUTION: the stop uses over half of the initial-margin distance; maintenance margin "
                                        "could trigger liquidation before the stop is reached.")

    sizing: dict[str, Any] = {
        "available": False,
        "reason": "Requires ACCOUNT_EQUITY_USD, CONTRACT_MULTIPLIER and valid exchange szDecimals metadata.",
        "risk_pct": config.max_risk_pct,
    }
    multiplier = config.contract_multiplier
    # Hard ceiling on position size: notional cannot exceed equity x the lowest applicable leverage.
    leverage_limits = [x for x in (config.leverage, max_leverage) if x is not None and x > 0]
    effective_leverage = min(leverage_limits) if leverage_limits else None
    qty_failure_reason: Optional[str] = None
    if config.account_equity is not None and multiplier is not None and precision_available:
        risk_usd = config.account_equity * config.max_risk_pct / 100.0
        raw_qty = risk_usd / (risk * multiplier)
        try:
            quantum = Decimal("1").scaleb(-sz_decimals)
            qty = float(Decimal(str(raw_qty)).quantize(quantum, rounding=ROUND_DOWN))
        except (ArithmeticError, ValueError, OverflowError):
            qty = 0.0
            qty_failure_reason = "Quantity could not be represented safely at the exchange precision; setup size unavailable."
        margin_capped = False
        if qty > 0 and effective_leverage is not None:
            max_qty_raw = config.account_equity * effective_leverage / (entry * multiplier)
            if qty > max_qty_raw:
                # A tight stop made the risk-based size larger than the account can margin.
                try:
                    qty = float(Decimal(str(max_qty_raw)).quantize(quantum, rounding=ROUND_DOWN))
                    margin_capped = True
                except (ArithmeticError, ValueError, OverflowError):
                    qty = 0.0
                if qty <= 0:
                    qty_failure_reason = (f"Risk-based size exceeds what ACCOUNT_EQUITY_USD can margin at {effective_leverage:g}x "
                                          "and the capped size rounds to zero; setup size unavailable.")
        if math.isfinite(qty) and qty > 0:
            notional = qty * entry * multiplier
            fees = notional * config.taker_fee_rate * 2.0 if config.taker_fee_rate is not None else None
            funding_cost = None
            if config.expected_hold_hours is not None:
                funding = finite_number(market["context"].get("funding"))
                if funding is not None:
                    periods = config.expected_hold_hours / config.funding_period_hours
                    direction_sign = 1.0 if direction == "LONG" else -1.0
                    funding_cost = notional * funding * direction_sign * periods
            sizing = {
                "available": True, "risk_budget_usd": risk_usd, "quantity": qty,
                "notional_usd_estimate": notional, "round_trip_taker_fee_usd_estimate": fees,
                "funding_cost_estimate_usd": funding_cost, "risk_pct": config.max_risk_pct,
                "sz_decimals": sz_decimals, "max_leverage": max_leverage,
                "configured_leverage": config.leverage,
                "effective_leverage_cap": effective_leverage, "margin_capped": margin_capped,
                "margin_required_usd_estimate": notional / effective_leverage if effective_leverage else None,
                "risk_usd_at_stop": qty * risk * multiplier,
                "note": "Model sizing only. Contract multiplier and account equity must match the selected market and account.",
            }
        else:
            sizing["reason"] = qty_failure_reason or f"Model quantity rounds to zero at exchange szDecimals={sz_decimals}; setup size unavailable."

    return {
        "setup_id": hashlib.sha256(f"{market['coin']}|{candidate['strategy']}|{direction}|{tf}|{candidate['signal_candle_time']}".encode()).hexdigest()[:20],
        "coin": market["coin"], "strategy": candidate["strategy"], "direction": direction,
        "timeframe": tf, "entry_zone": [round(zone_low, 8), round(zone_high, 8)],
        "entry_reference": entry, "entry_distance_atr": distance_to_zone / atr,
        "stop_loss": stop, "tp1": tp1, "tp2": tp2, "tp3": tp3,
        "reward_risk_tp1": rr1, "reward_risk_tp2": rr2,
        "score": candidate["score"], "coverage_pct": candidate["coverage_pct"],
        "confidence": "High" if candidate["score"] >= config.strong_score and candidate["coverage_pct"] >= 85 else "Moderate",
        "signal_candle_time": candidate["signal_candle_time"], "created_at": iso_now(),
        "reason": candidate["reason"], "invalidation": candidate["invalidation"],
        "invalidation_price": finite_number(candidate.get("invalidation_price")) or stop,
        "position_sizing": sizing, "leverage_assessment": leverage_assessment,
        "max_market_leverage": max_leverage, "contract_multiplier": multiplier,
        "exchange_sz_decimals": sz_decimals, "status": "watching", "targets_touched": [],
        "last_managed_candle": None, "last_invalidation_candle": None,
        "entry_triggered_at": None, "execution_verified": False,
    }


# ---------------------------------------------------------------------------
# Trade state management and market warnings
# ---------------------------------------------------------------------------

def same_live_setup(existing: dict[str, Any], candidate: dict[str, Any], now: int, config: Config) -> bool:
    if existing.get("strategy") != candidate.get("strategy") or existing.get("direction") != candidate.get("direction"):
        return False
    if existing.get("timeframe") != candidate.get("timeframe"):
        return False
    if existing.get("status") not in ("watching", "entry_zone_touched_unverified"):
        return False
    if existing.get("status") == "entry_zone_touched_unverified":
        # A triggered trade stays live until its stop or final target is touched;
        # the waiting-setup expiry window does not apply to it.
        return True
    created = parse_iso_ms(existing.get("created_at"))
    if created is None or now - created > config.setup_expiry_hours * 3_600_000:
        return False
    return True


LIVE_SETUP_STATUSES = ("watching", "entry_zone_touched_unverified")
# A breakout only counts when the prior 20-bar range was tight: at most this many ATRs wide.
BREAKOUT_MAX_RANGE_ATR = 6.0
# Fields full_report_text reads from a setup; older stored records may lack some.
REPORT_SETUP_KEYS = ("strategy", "direction", "timeframe", "entry_zone", "entry_reference", "tp1", "tp2",
                     "stop_loss", "reward_risk_tp1", "reward_risk_tp2", "score", "coverage_pct",
                     "reason", "invalidation")


def manage_active_setups(state_ns: dict[str, Any], five_minute: pd.DataFrame,
                          frames: dict[str, pd.DataFrame], now: int,
                          config: Config) -> list[dict[str, str]]:
    """Process closed 5m bars; never label a price touch as an exchange fill."""
    alerts: list[dict[str, str]] = []
    active = state_ns.get("active_trade_setups", {})
    if not isinstance(active, dict):
        active = {}
        state_ns["active_trade_setups"] = active
    for setup_id, setup in list(active.items()):
        if not isinstance(setup, dict) or setup.get("status") not in ("watching", "entry_zone_touched_unverified"):
            continue
        created_ms = parse_iso_ms(setup.get("created_at")) or int(setup.get("signal_candle_time", now))
        # Expiry only applies to setups still waiting for entry. Once the entry zone
        # has triggered, the trade must keep being tracked for stop and targets.
        if setup.get("status") == "watching" and now - created_ms > config.setup_expiry_hours * 3_600_000:
            setup["status"] = "expired"
            state_ns.setdefault("entry_status", {})[setup_id] = "expired"
            alerts.append({"key": f"{setup_id}:expired", "text": f"{setup.get('coin')} {setup.get('strategy')} {setup.get('direction')} setup expired."})
            continue
        # A waiting setup expires if a later closed candle on its own signal timeframe
        # closes through the structural stop before the entry zone is reached.
        if setup.get("status") == "watching":
            setup_tf = str(setup.get("timeframe", "15m"))
            invalidation_frame = frames.get(setup_tf, pd.DataFrame())
            signal_ts = finite_number(setup.get("signal_candle_time")) or 0
            last_invalidation = finite_number(setup.get("last_invalidation_candle"))
            direction = setup.get("direction")
            stop_value = finite_number(setup.get("invalidation_price"))
            if stop_value is None:
                stop_value = finite_number(setup.get("stop_loss"))
            if not invalidation_frame.empty and stop_value is not None:
                for _, inv_candle in invalidation_frame.iterrows():
                    inv_ts = int(inv_candle["T"])
                    if inv_ts <= signal_ts or (last_invalidation is not None and inv_ts <= last_invalidation):
                        continue
                    close_value = float(inv_candle["c"])
                    invalidated = close_value < stop_value if direction == "LONG" else close_value > stop_value
                    setup["last_invalidation_candle"] = inv_ts
                    last_invalidation = inv_ts
                    if invalidated:
                        setup["status"] = "invalidated"
                        state_ns.setdefault("entry_status", {})[setup_id] = "invalidated_before_entry"
                        alerts.append({"key": f"{setup_id}:invalidated", "text": f"{setup.get('coin')} {setup.get('strategy')} {direction} setup invalidated by a closed {setup_tf} candle beyond its structural stop. No entry was verified."})
                        break
        if setup.get("status") != "watching" and setup.get("status") != "entry_zone_touched_unverified":
            continue
        if five_minute.empty:
            continue
        last_managed = finite_number(setup.get("last_managed_candle"))
        for _, candle in five_minute.iterrows():
            candle_ts = int(candle["T"])
            if candle_ts <= created_ms or (last_managed is not None and candle_ts <= last_managed):
                continue
            high = float(candle["h"])
            low = float(candle["l"])
            direction = setup.get("direction")
            zlo, zhi = setup.get("entry_zone", [None, None])
            stop = finite_number(setup.get("stop_loss"))
            if zlo is None or zhi is None or stop is None:
                continue
            if setup.get("status") == "watching":
                entry_touched = low <= float(zhi) and high >= float(zlo)
                if entry_touched:
                    stop_also_touched = low <= stop if direction == "LONG" else high >= stop
                    targets_in_same_bar = []
                    for label, target_value in (("TP1", finite_number(setup.get("tp1"))),
                                                ("TP2", finite_number(setup.get("tp2"))),
                                                ("TP3", finite_number(setup.get("tp3")))):
                        if target_value is None:
                            continue
                        hit = high >= target_value if direction == "LONG" else low <= target_value
                        if hit:
                            targets_in_same_bar.append(label)
                    if stop_also_touched or targets_in_same_bar:
                        setup["status"] = "path_ambiguous_before_entry"
                        state_ns.setdefault("entry_status", {})[setup_id] = "ambiguous_entry_stop_same_candle" if stop_also_touched else "ambiguous_entry_target_same_candle"
                        if stop_also_touched:
                            state_ns.setdefault("sl_status", {})[setup_id] = "stop_and_entry_inside_same_candle_path_unknown"
                        for label in targets_in_same_bar:
                            state_ns.setdefault("tp_status", {}).setdefault(setup_id, {})[label] = "ambiguous_same_candle_as_entry"
                        alerts.append({"key": f"{setup_id}:entry_path_ambiguous", "text": f"{setup.get('coin')} {direction} setup: a single 5m candle contains the entry zone" + (" and stop" if stop_also_touched else "") + (f" and {', '.join(targets_in_same_bar)}" if targets_in_same_bar else "") + ". OHLC data cannot establish the sequence, so no fill or outcome is assumed."})
                    else:
                        setup["status"] = "entry_zone_touched_unverified"
                        setup["entry_triggered_at"] = datetime.fromtimestamp(candle_ts / 1000, timezone.utc).isoformat(timespec="seconds")
                        state_ns.setdefault("entry_status", {})[setup_id] = "price_triggered_execution_unverified"
                        alerts.append({"key": f"{setup_id}:entry", "text": f"{setup.get('coin')} {setup.get('direction')} entry zone reached. This is a price trigger only, execution is unverified."})
                setup["last_managed_candle"] = candle_ts
                last_managed = candle_ts
                if setup.get("status") not in ("watching", "entry_zone_touched_unverified"):
                    break  # ambiguous entry path: terminal, stop scanning
                # Still watching (zone not touched) or just triggered: keep scanning the
                # backlog. Same-bar targets are deliberately not processed after a
                # possible entry; the next candle is the first one eligible for them.
                continue

            targets = [("TP1", finite_number(setup.get("tp1"))),
                       ("TP2", finite_number(setup.get("tp2"))),
                       ("TP3", finite_number(setup.get("tp3")))]
            stop_hit = low <= stop if direction == "LONG" else high >= stop
            newly_hit = []
            touched = setup.setdefault("targets_touched", [])
            for label, target in targets:
                if target is None or label in touched:
                    continue
                target_hit = high >= target if direction == "LONG" else low <= target
                if target_hit:
                    newly_hit.append((label, target))
            if stop_hit and newly_hit:
                setup["status"] = "path_ambiguous"
                state_ns.setdefault("sl_status", {})[setup_id] = "ambiguous_with_target"
                tp_map = state_ns.setdefault("tp_status", {}).setdefault(setup_id, {})
                for label, _target in newly_hit:
                    tp_map[label] = "ambiguous_with_stop_same_candle"
                alerts.append({"key": f"{setup_id}:ambiguous", "text": f"{setup.get('coin')} {setup.get('direction')} setup: stop and target levels both fall inside one 5m candle. Sequence is unknown; no outcome is assumed."})
            elif stop_hit:
                setup["status"] = "stop_level_touched_unverified"
                state_ns.setdefault("sl_status", {})[setup_id] = "price_touched_execution_unverified"
                state_ns.setdefault("entry_status", {})[setup_id] = "price_triggered_execution_unverified"
                alerts.append({"key": f"{setup_id}:stop", "text": f"{setup.get('coin')} {setup.get('direction')} stop level touched. Execution and realized P/L are unverified."})
            else:
                for label, target in newly_hit:
                    touched.append(label)
                    state_ns.setdefault("tp_status", {}).setdefault(setup_id, {})[label] = "price_touched_execution_unverified"
                    alerts.append({"key": f"{setup_id}:{label}", "text": f"{setup.get('coin')} {setup.get('direction')} {label} level touched at {target:g}. Execution and realized P/L are unverified."})
            if setup.get("status") == "entry_zone_touched_unverified":
                defined = [label for label, target in targets if target is not None]
                if defined and all(label in touched for label in defined):
                    setup["status"] = "completed_targets_touched"
            setup["last_managed_candle"] = candle_ts
            last_managed = candle_ts
            if setup.get("status") not in ("entry_zone_touched_unverified",):
                break
    return alerts


def make_market_warnings(config: Config, derivatives: dict[str, Any], frames: dict[str, pd.DataFrame],
                         structures: dict[str, dict[str, Any]], qualities: dict[str, dict[str, Any]],
                         market: dict[str, Any], macro: dict[str, Any]) -> list[dict[str, str]]:
    warnings: list[dict[str, str]] = []
    oi_change = finite_number(derivatives.get("open_interest_change_pct"))
    if oi_change is not None and abs(oi_change) >= config.oi_change_alert_pct:
        age = finite_number(derivatives.get("previous_observation_age_minutes"))
        window = f"over the last {age:.0f} min " if age is not None else ""
        warnings.append({"key": "oi_change", "text": f"GOLD open interest changed {oi_change:+.2f}% {window}(since the prior engine observation)."})
    funding = finite_number(derivatives.get("funding_rate"))
    if funding is not None and abs(funding) >= config.abnormal_funding_abs:
        warnings.append({"key": "funding", "text": f"GOLD funding is outside the configured normal band: {funding:.6%}."})
    df = frames.get("15m", pd.DataFrame())
    fresh_15m = not qualities.get("15m", {}).get("stale", True) and not qualities.get("15m", {}).get("gappy", False)
    if not df.empty and fresh_15m:
        row = df.iloc[-1]
        atr, close = last_value(row, "atr14"), last_value(row, "c")
        if atr and close and close > 0 and atr / close >= config.volatility_alert_atr_pct:
            warnings.append({"key": "volatility", "text": f"GOLD 15m ATR/price is elevated at {atr / close:.2%}."})
        if "atr14" in df.columns:
            prior_atr = df["atr14"].iloc[-51:-1].dropna()
            baseline = finite_number(prior_atr.median()) if not prior_atr.empty else None
            if atr is not None and baseline not in (None, 0) and atr / baseline >= config.volatility_expansion_multiplier:
                warnings.append({"key": "atr_expansion", "text": f"GOLD 15m ATR has expanded to {atr / baseline:.2f}x its prior 50-candle median (configured trigger {config.volatility_expansion_multiplier:.2f}x)."})
    for tf, quality in qualities.items():
        if quality.get("stale") or quality.get("gappy"):
            reasons = []
            if quality.get("stale"):
                reasons.append("API refresh failed" if quality.get("api_refresh_failed") else "market data is stale or delayed")
            if quality.get("gappy"):
                reasons.append(f"recent candles contain {quality.get('missing_candle_gaps', 0)} gap(s)")
            warnings.append({"key": f"data_quality_{tf}", "text": f"GOLD {tf} feed warning: {'; '.join(reasons)}. No new signal or price-trigger management is allowed from this timeframe."})
    for tf in ("15m", "1h"):
        tf_frame = frames.get(tf, pd.DataFrame())
        quality = qualities.get(tf, {})
        if tf_frame.empty or quality.get("stale", True) or quality.get("gappy", False):
            continue
        structure = structures.get(tf, {})
        if structure.get("bos_up_event"):
            warnings.append({"key": f"bos_up_{tf}", "text": f"GOLD's latest closed {tf} candle is the first to close above its last confirmed swing high (BOS up)."})
        if structure.get("bos_down_event"):
            warnings.append({"key": f"bos_down_{tf}", "text": f"GOLD's latest closed {tf} candle is the first to close below its last confirmed swing low (BOS down)."})
        if tf == "1h" and structure.get("swing_failure_low"):
            warnings.append({"key": "sfp_low_1h", "text": "GOLD 1H candle swept below a confirmed swing low and closed back above it (bullish swing-failure pattern)."})
        if tf == "1h" and structure.get("swing_failure_high"):
            warnings.append({"key": "sfp_high_1h", "text": "GOLD 1H candle swept above a confirmed swing high and closed back below it (bearish swing-failure pattern)."})
    if finite_number(market["context"].get("markPx")) is None:
        warnings.append({"key": "mark_missing", "text": "GOLD mark price is unavailable. New trade signals are disabled."})
    event_terms = ("federal reserve", "fomc", "interest rate decision", "cpi", "pce", "nonfarm payroll",
                   "unemployment", "treasury", "central bank", "gold reserve", "sanction", "ceasefire", "geopolitical")
    today = utc_now().date()
    releases = macro.get("upcoming_releases", []) if isinstance(macro, dict) else []
    for event in releases if isinstance(releases, list) else []:
        if not isinstance(event, dict):
            continue
        try:
            event_day = date.fromisoformat(str(event.get("date", "")))
        except ValueError:
            continue
        if 0 <= (event_day - today).days <= 1:
            event_key = f"fred_release:{event.get('release_id')}:{event_day.isoformat()}"
            warnings.append({"key": event_key,
                             "text": f"Source-published FRED calendar date for {event.get('release_name')} is {event_day.isoformat()}. The calendar does not provide an exact release time; confirm with the issuing agency."})
    headlines = macro.get("headlines", []) if isinstance(macro, dict) else []
    for headline in headlines if isinstance(headlines, list) else []:
        if not isinstance(headline, dict):
            continue
        title = str(headline.get("title", ""))
        if any(term in title.lower() for term in event_terms):
            published = headline.get("published") or "publication time unavailable"
            warnings.append({"key": f"macro:{hashlib.sha256(title.encode()).hexdigest()[:12]}",
                             "text": f"Macro/news feed headline ({published}): {title}. Treat as a source headline, not a verified market-impact conclusion."})
    return warnings


def alert_cooldown_allows(state_ns: dict[str, Any], key: str, now: int, hours: float) -> bool:
    stamps = state_ns.setdefault("last_alert_timestamps", {})
    if not isinstance(stamps, dict):
        stamps = {}
        state_ns["last_alert_timestamps"] = stamps
    previous = finite_number(stamps.get(key))
    return previous is None or now - previous >= hours * 3_600_000


def record_alert_sent(state_ns: dict[str, Any], key: str, now: int) -> None:
    state_ns.setdefault("last_alert_timestamps", {})[key] = now


# ---------------------------------------------------------------------------
# Telegram message formatting and delivery
# ---------------------------------------------------------------------------

def h(value: Any) -> str:
    return html.escape(str(value), quote=False)


def fmt_price(value: Any) -> str:
    number = finite_number(value)
    return "Unavailable" if number is None else f"${number:,.4f}".rstrip("0").rstrip(".")


def fmt_pct(value: Any) -> str:
    number = finite_number(value)
    return "Unavailable" if number is None else f"{number:+.2f}%"


ENGINE_NAME = "AurumPulse"


def quick_signal_text(setup: dict[str, Any], market: dict[str, Any], bias: dict[str, str]) -> str:
    def copyable(value: Any) -> str:
        # Plain number in <code>: tapping it in Telegram copies it, ready to paste.
        number = finite_number(value)
        return "Unavailable" if number is None else f"<code>{f'{number:.4f}'.rstrip('0').rstrip('.')}</code>"

    low, high = setup["entry_zone"]
    return "\n".join([
        f"⚡ <b>{ENGINE_NAME}</b>",
        f"{'🟢' if setup['direction'] == 'LONG' else '🔴'} <b>{h(setup['coin'])} {h(setup['direction'])}</b> ({h(setup['timeframe'])})",
        "",
        f"Entry: {copyable(setup['entry_reference'])}",
        f"TP1: {copyable(setup['tp1'])}",
        f"TP2: {copyable(setup['tp2'])}",
        f"SL: {copyable(setup['stop_loss'])}",
        "",
        f"Zone: {h(fmt_price(low))} to {h(fmt_price(high))}",
        f"Score: {setup['score']:.0f}/100 | RR (TP1): {setup['reward_risk_tp1']:.2f}",
    ])


def full_report_text(market: dict[str, Any], derivatives: dict[str, Any], funding_history: list[dict[str, Any]],
                     frames: dict[str, pd.DataFrame], structures: dict[str, dict[str, Any]],
                     qualities: dict[str, dict[str, Any]], macro: dict[str, Any], bias: dict[str, str],
                     candidates: list[dict[str, Any]], setups: list[dict[str, Any]], config: Config) -> str:
    """Short, phone-readable report: verdict first, detail only where it matters."""
    def money(value: Any) -> str:
        number = finite_number(value)
        return "n/a" if number is None else f"${number:,.1f}"

    def compact(value: Any) -> str:
        number = finite_number(value)
        if number is None:
            return "n/a"
        for size, suffix in ((1e9, "B"), (1e6, "M"), (1e3, "K")):
            if abs(number) >= size:
                return f"${number / size:,.1f}{suffix}"
        return f"${number:,.0f}"

    def icon(text: Any) -> str:
        return "🟢" if "Bullish" in str(text) else "🔴" if "Bearish" in str(text) else "⚪"

    funding = finite_number(derivatives.get("funding_rate"))
    oi_change = finite_number(derivatives.get("open_interest_change_pct"))
    lines = [f"⚡ <b>{ENGINE_NAME} | Daily Summary</b>",
             f"<b>{h(market['coin'])} | {h(money(derivatives.get('mark_price')))} "
             f"({h(fmt_pct(derivatives.get('price_change_24h_pct')))} 24h)</b>",
             f"{utc_now():%d %b %Y, %H:%M} UTC", "",
             (f"<b>✅ {len(setups)} trade setup(s), details below</b>" if setups
              else "<b>⏸ No trade setup passed the filters</b>"),
             "", "<b>Bias</b>"]
    for label, key in (("Scalp", "scalping"), ("Intraday", "intraday"), ("Swing", "swing")):
        value = bias.get(key, "Unavailable")
        lines.append(f"{icon(value)} {label}: {h(value)}")

    lines.extend(["", "<b>Timeframes</b>"])
    stretched: list[str] = []
    levels: list[str] = []
    for tf in SUPPORTED_INTERVALS:
        df = frames.get(tf, pd.DataFrame())
        if df.empty:
            lines.append(f"⚪ {tf}: unavailable")
            continue
        row = df.iloc[-1]
        struct = structures.get(tf, {})
        direction = trend_direction(df)
        mark_icon = "⚪" if not direction else "🟢" if direction > 0 else "🔴"
        rsi, adx = finite_number(row.get("rsi14")), finite_number(row.get("adx14"))
        parts = [f"RSI {rsi:.0f}" if rsi is not None else "RSI n/a",
                 f"ADX {adx:.0f}" if adx is not None else "ADX n/a"]
        if rsi is not None and (rsi >= 70 or rsi <= 30):
            stretched.append(f"{tf} {'overbought' if rsi >= 70 else 'oversold'}")
        for key, text in (("bos_up", "broke swing high"), ("bos_down", "broke swing low"),
                          ("swing_failure_low", "swept low and recovered"),
                          ("swing_failure_high", "swept high and rejected")):
            if struct.get(key):
                parts.append(text)
        quality = qualities.get(tf, {})
        if quality.get("stale") or quality.get("gappy"):
            parts.append("⚠️ stale/gappy data")
        lines.append(f"{mark_icon} {tf}: " + " · ".join(parts))
        if tf in ("15m", "1h", "4h", "1d"):
            levels.append(f"{tf}: {money(struct.get('support'))} / {money(struct.get('resistance'))}")
    if stretched:
        lines.append(f"⚠️ Stretched: {', '.join(stretched)}")

    lines.extend(["", "<b>Last swing low / high</b>", *levels,
                  "", "<b>Positioning</b>",
                  f"24h volume: {compact(derivatives.get('day_notional_volume'))}",
                  f"Open interest: {compact(derivatives.get('open_interest_notional_estimate'))}"
                  + (f" ({oi_change:+.2f}% over {derivatives['previous_observation_age_minutes']:.0f} min)"
                     if oi_change is not None and finite_number(derivatives.get("previous_observation_age_minutes")) is not None
                     else f" ({oi_change:+.2f}% since last run)" if oi_change is not None else ""),
                  "Funding: " + (f"{funding:.4%}" if funding is not None else "n/a")])
    if funding is not None and abs(funding) >= config.abnormal_funding_abs:
        lines.append(f"⚠️ {h(derivatives.get('crowding_read'))}")
    if oi_change is not None:
        lines.append(h(derivatives.get("positioning_read")))

    macro = macro if isinstance(macro, dict) else {}
    macro_lines = [f"{h(key)}: {h(item.get('value'))} ({h(item.get('date'))}, change {h(item.get('change'))})"
                   for key, item in (macro.get("series") or {}).items() if isinstance(item, dict)]
    macro_lines += [f"📅 {h(e.get('date'))}: {h(e.get('release_name'))}" for e in macro.get("upcoming_releases") or []]
    macro_lines += [f"• {h(x.get('title'))} ({h(x.get('feed') or 'unknown feed')}, {h(x.get('published') or 'undated')})"
                    for x in (macro.get("headlines") or [])[:3] if isinstance(x, dict)]
    lines.extend(["", "<b>Macro</b>"])
    lines.extend(macro_lines or ["No macro data this run."])

    lines.extend(["", "<b>Trade setups</b>" if setups else "<b>Watchlist</b>"])
    if setups:
        for setup in setups:
            lo, hi = setup["entry_zone"]
            lines.extend([
                f"{'🟢' if setup['direction'] == 'LONG' else '🔴'} <b>{h(setup['strategy'])} {h(setup['direction'])} ({h(setup['timeframe'])})</b>",
                *([ "Status: price reached the entry zone (execution unverified); stop and targets are being tracked."]
                  if setup.get("status") == "entry_zone_touched_unverified" else []),
                f"Entry zone: {h(fmt_price(lo))} to {h(fmt_price(hi))}; reference {h(fmt_price(setup['entry_reference']))}",
                f"TP1: {h(fmt_price(setup['tp1']))}; TP2: {h(fmt_price(setup['tp2']))}; TP3: {h(fmt_price(setup['tp3']))}",
                f"Stop: {h(fmt_price(setup['stop_loss']))}; RR TP1 {setup['reward_risk_tp1']:.2f}:1, TP2 {setup['reward_risk_tp2']:.2f}:1; score {setup['score']:.1f}/100; coverage {setup['coverage_pct']:.0f}%",
                f"Entry distance from zone: {setup.get('entry_distance_atr', 0):.2f} ATR; configured max risk {config.max_risk_pct:.2f}%.",
                f"Why: {h(setup['reason'])}", f"Counter-case: the setup can fail if structure, volume, or higher-timeframe alignment weakens.",
                f"Invalidation: {h(setup['invalidation'])} ({h(fmt_price(setup.get('invalidation_price')))} close confirmation)",
            ])
            sizing = setup.get("position_sizing", {})
            if sizing.get("available"):
                lines.append(f"Model quantity: {sizing['quantity']:.6g}; risk budget ${sizing['risk_budget_usd']:.2f}; notional estimate ${sizing['notional_usd_estimate']:.2f}")
                if sizing.get("margin_capped"):
                    lines.append(f"Quantity capped by margin at {sizing['effective_leverage_cap']:g}x: risk if stopped out is about ${sizing['risk_usd_at_stop']:.2f}, below the ${sizing['risk_budget_usd']:.2f} budget.")
                if sizing.get("margin_required_usd_estimate") is not None:
                    lines.append(f"Margin required estimate at {sizing['effective_leverage_cap']:g}x: ${sizing['margin_required_usd_estimate']:.2f}")
                if sizing.get("round_trip_taker_fee_usd_estimate") is not None:
                    lines.append(f"Round-trip taker fee estimate: ${sizing['round_trip_taker_fee_usd_estimate']:.2f}")
                if sizing.get("funding_cost_estimate_usd") is not None:
                    lines.append(f"Signed funding estimate for configured holding period (negative means net receipt): ${sizing['funding_cost_estimate_usd']:.2f}")
            else:
                lines.append(f"Position size: Unavailable. {h(sizing.get('reason', 'Account equity, contract multiplier or exchange precision is missing.'))}")
            lines.append(f"Market max leverage: {h(setup.get('max_market_leverage') if setup.get('max_market_leverage') is not None else 'Unavailable')}; leverage warning: {h(setup.get('leverage_assessment', 'Unavailable'))}")
            lines.append("Execution: Not verified. The engine does not execute trades.")
    else:
        watch = [c for c in candidates if c.get("score", 0) >= config.watch_score]
        if watch:
            for candidate in watch[:5]:
                lines.append(f"{h(candidate['strategy'])} {h(candidate['direction'])} {h(candidate['timeframe'])}, score {candidate['score']:.1f}, coverage {candidate['coverage_pct']:.0f}%.")

        if not watch:
            lines.append("Nothing close to qualifying.")
    lines.extend(["", f"<i>Analysis only, not a promise of outcome. Max risk per trade {config.max_risk_pct:.2f}% (a sizing cap, not a loss guarantee). "
                      "No liquidation map, trader positioning or execution feed.</i>"])
    return "\n".join(lines)


def split_telegram_text(message: str, limit: int = 3800) -> list[str]:
    chunks: list[str] = []
    current = ""
    for line in message.splitlines():
        candidate = line if not current else current + "\n" + line
        if len(candidate) <= limit:
            current = candidate
        else:
            if current:
                chunks.append(current)
            # Our generated individual lines should stay well below Telegram's limit.
            while len(line) > limit:
                chunks.append(line[:limit])
                line = line[limit:]
            current = line
    if current:
        chunks.append(current)
    return chunks


def telegram_send(config: Config, message: str, reply_to: Optional[int] = None) -> int | bool:
    """Send a message. Returns its Telegram message_id (True if none was given), or False on failure."""
    message_id: Optional[int] = None
    if not config.tg_token or not config.tg_chat_id:
        LOG.warning("Telegram is not configured; message not sent. Set TG_BOT_TOKEN and TG_CHAT_ID.")
        return False
    url = f"https://api.telegram.org/bot{config.tg_token}/sendMessage"
    message = message.replace("xyz:", "")  # hide the DEX prefix in everything sent
    for chunk in split_telegram_text(message):
        sent = False
        body: dict[str, Any] = {"chat_id": config.tg_chat_id, "text": chunk,
                                "parse_mode": "HTML", "disable_web_page_preview": True}
        if reply_to is not None:
            # Still deliver the update if the original signal was deleted.
            body["reply_parameters"] = {"message_id": reply_to, "allow_sending_without_reply": True}
        for attempt in range(3):
            try:
                response = requests.post(url, json=body,
                                         timeout=config.telegram_timeout)
                response.raise_for_status()
                payload = response.json()
                if not payload.get("ok"):
                    raise RuntimeError("Telegram returned ok=false")
                sent = True
                if message_id is None:
                    message_id = (payload.get("result") or {}).get("message_id")
                break
            except (requests.RequestException, ValueError, RuntimeError) as exc:
                # Do not log the request URL: Telegram bot tokens are part of that URL.
                LOG.warning("Telegram delivery failed (attempt %d/3, %s)", attempt + 1, type(exc).__name__)
                if attempt < 2:
                    time.sleep(0.8 * (2 ** attempt))
        if not sent:
            return False
    return message_id or True


# ---------------------------------------------------------------------------
# Reports and analysis orchestration
# ---------------------------------------------------------------------------

def market_context_is_valid(market: dict[str, Any]) -> bool:
    ctx = market.get("context", {})
    mark = finite_number(ctx.get("markPx"))
    return mark is not None and mark > 0


def create_or_reuse_setup(state_ns: dict[str, Any], setup: dict[str, Any], now: int,
                          config: Config) -> tuple[dict[str, Any] | None, bool]:
    """Register a new setup, or return (None, False) when it must not be registered.

    Returns (setup, True) for a newly registered, publishable setup; (existing, False)
    for a still-live setup it duplicates; and (None, False) when nothing was registered:
    the setup_id already has a record, or the strategy/direction/timeframe is cooling down.
    A setup that is never announced must never be tracked, or the engine would send
    entry/TP/stop alerts for a signal the user was never told about.
    """
    active = state_ns.setdefault("active_trade_setups", {})
    for existing_id, existing in active.items():
        if isinstance(existing, dict) and same_live_setup(existing, setup, now, config):
            return existing, False
    # setup_id is deterministic (coin, strategy, direction, timeframe, signal candle), so a
    # repeat detection of the same candle must not overwrite a record that already exists,
    # including finished ones (invalidated, ambiguous, completed, ...).
    if setup["setup_id"] in active:
        return None, False
    cooldown_key = f"{setup['strategy']}|{setup['direction']}|{setup['timeframe']}"
    stamps = state_ns.setdefault("notification_cooldowns", {})
    last = finite_number(stamps.get(cooldown_key)) if isinstance(stamps, dict) else None
    if last is not None and now - last < config.signal_cooldown_hours * 3_600_000:
        return None, False
    active[setup["setup_id"]] = setup
    if isinstance(stamps, dict):
        stamps[cooldown_key] = now
    return setup, True


def rank_setups(setups: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Best first: highest score, then highest coverage. Stable, so exact ties keep build order."""
    return sorted(setups, key=lambda x: (-(finite_number(x.get("score")) or 0.0),
                                         -(finite_number(x.get("coverage_pct")) or 0.0)))


def attempt_pending_quick_alerts(config: Config, state_ns: dict[str, Any], market: dict[str, Any], bias: dict[str, str], test_mode: bool) -> None:
    """Deliver new-signal alerts that are still pending (first attempt or a retry).

    A signal is only worth sending while the setup is still waiting for its entry zone.
    If the setup has since been invalidated, expired, triggered or otherwise moved on, the
    "Entry Zone..." text is stale, so it is suppressed. The setup is also taken out of
    tracking, because an alert the person never received must not be followed by entry,
    TP or stop alerts for it.
    """
    if test_mode:
        return
    active = state_ns.get("active_trade_setups", {})
    if not isinstance(active, dict):
        return
    for setup_id, setup in active.items():
        if not isinstance(setup, dict) or setup.get("notification_status") != "pending":
            continue
        status = setup.get("status")
        if status != "watching":
            LOG.info("Suppressing stale pending signal %s: setup status is now %s", setup_id, status)
            setup["notification_status"] = "suppressed_stale"
            setup.pop("notification_text", None)
            if status in LIVE_SETUP_STATUSES:
                setup["status"] = "stale_unsent"
                state_ns.setdefault("entry_status", {})[setup_id] = "stale_signal_never_delivered"
            continue
        message = setup.get("notification_text")
        message_id = telegram_send(config, message) if isinstance(message, str) else False
        if message_id:
            if type(message_id) is int:
                setup["telegram_message_id"] = message_id  # trade updates reply to this
            setup["notification_status"] = "sent"
            setup.pop("notification_text", None)
            setup["notification_sent_at"] = iso_now()


def enqueue_management_alerts(state_ns: dict[str, Any], alerts: list[dict[str, str]], now: int) -> None:
    """Persist trade-management alerts so they survive a Telegram outage and are retried.

    manage_active_setups has already committed the state transition by the time it returns
    an alert, so the alert itself must be stored too or a failed send loses it for good.
    Alert keys look like "<setup_id>:<event>"; the event part never contains a colon.
    """
    queue = state_ns.get("pending_management_alerts")
    if not isinstance(queue, list):
        queue = []
        state_ns["pending_management_alerts"] = queue
    queued_keys = {x.get("key") for x in queue if isinstance(x, dict)}
    for alert in alerts:
        key, text = alert.get("key"), alert.get("text")
        if not key or not text or key in queued_keys:
            continue
        queue.append({"key": key, "setup_id": key.rsplit(":", 1)[0], "text": text,
                      "queued_at": now, "attempts": 0})
        queued_keys.add(key)
    del queue[:-PENDING_ALERT_QUEUE_LIMIT]


def deliver_management_alerts(config: Config, state_ns: dict[str, Any], test_mode: bool,
                              now: Optional[int] = None) -> None:
    """Send queued management alerts in order, keeping any that fail for the next run.

    - Alerts wait while their setup's own signal alert is still pending, and are dropped if
      that signal was suppressed as stale: the person never heard of the setup.
    - After the first failed send the rest of the queue is kept untouched (Telegram is down;
      do not burn the retry timeouts on every item).
    - Alerts older than PENDING_ALERT_MAX_AGE_MS are discarded.
    """
    if test_mode:
        return
    queue = state_ns.get("pending_management_alerts")
    if not isinstance(queue, list) or not queue:
        return
    now = utc_ms() if now is None else now
    active = state_ns.get("active_trade_setups", {})
    remaining: list[dict[str, Any]] = []
    blocked = False
    for item in queue:
        if not isinstance(item, dict) or not isinstance(item.get("text"), str) or not item.get("key"):
            continue
        queued_at = finite_number(item.get("queued_at"))
        queued_at = now if queued_at is None else queued_at
        if now - queued_at > PENDING_ALERT_MAX_AGE_MS:
            LOG.warning("Dropping management alert %s: queued too long ago to be useful", item["key"])
            continue
        setup = active.get(item.get("setup_id")) if isinstance(active, dict) else None
        signal_status = setup.get("notification_status") if isinstance(setup, dict) else None
        if signal_status == "suppressed_stale":
            continue
        if blocked or signal_status == "pending":
            remaining.append(item)
            continue
        text = item["text"]
        if now - queued_at > LATE_ALERT_NOTE_AFTER_MS:
            detected = datetime.fromtimestamp(queued_at / 1000, timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
            text += f" (Detected {detected}; delivered late.)"
        reply_to = setup.get("telegram_message_id") if isinstance(setup, dict) else None
        if telegram_send(config, f"<b>GOLD TRADE UPDATE</b>\n{h(text)}", reply_to=reply_to):
            record_alert_sent(state_ns, item["key"], now)
        else:
            item["attempts"] = int(finite_number(item.get("attempts")) or 0) + 1
            remaining.append(item)
            blocked = True
    state_ns["pending_management_alerts"] = remaining


def fresh_analysis_frames(frames: dict[str, pd.DataFrame],
                         qualities: dict[str, dict[str, Any]]) -> dict[str, pd.DataFrame]:
    """Return only nonempty, fresh, non-gappy frames for decision-making.

    Original frames remain available for diagnostics, but stale history must not
    influence directional bias, strategy confirmation, scores, or risk levels.
    """
    fresh: dict[str, pd.DataFrame] = {}
    for timeframe in SUPPORTED_INTERVALS:
        quality = qualities.get(timeframe, {})
        frame = frames.get(timeframe, pd.DataFrame())
        if frame.empty or quality.get("stale", True) or quality.get("gappy", False):
            fresh[timeframe] = pd.DataFrame()
        else:
            fresh[timeframe] = frame
    return fresh


def timeframe_structures(frames: dict[str, pd.DataFrame]) -> dict[str, dict[str, Any]]:
    return {tf: extract_structure(df) for tf, df in frames.items() if not df.empty}


def self_test() -> None:
    """Run deterministic in-memory checks. Synthetic rows are never used for live signals."""
    import tempfile

    # Stale and gappy frames must be excluded from decision-making.
    sentinel = pd.DataFrame([{"c": 1.0}])
    gated = fresh_analysis_frames(
        {"5m": sentinel, "15m": sentinel, "1h": sentinel, "4h": sentinel, "1d": sentinel},
        {"5m": {"stale": False, "gappy": False},
         "15m": {"stale": False, "gappy": False},
         "1h": {"stale": False, "gappy": False},
         "4h": {"stale": True, "gappy": False},
         "1d": {"stale": False, "gappy": True}},
    )
    assert gated["4h"].empty and gated["1d"].empty
    assert not gated["15m"].empty and not gated["1h"].empty

    rows = []
    base = 2000.0
    interval = INTERVAL_MS["15m"]
    now = utc_ms() - 10 * interval
    for i in range(260):
        price = base + i * 0.1 + math.sin(i / 7) * 1.2
        rows.append({"t": now + i * interval, "T": now + (i + 1) * interval - 1,
                     "o": price - 0.1, "h": price + 0.8, "l": price - 0.8,
                     "c": price, "v": 100 + (i % 13)})
    normalized, issues = normalize_candle_records(rows + [rows[-1]])
    assert len(normalized) == 260 and issues["duplicates"] == 1
    df = pd.DataFrame(normalized)
    df["time"] = pd.to_datetime(df["t"], unit="ms", utc=True)
    df = df.set_index("time").astype({"o": float, "h": float, "l": float, "c": float, "v": float})
    enriched = add_indicators(df, "15m")
    assert finite_number(enriched.iloc[-1]["ema200"]) is not None
    assert finite_number(enriched.iloc[-1]["atr14"]) is not None
    assert "pivot_high" in enriched.columns and "vwap" in enriched.columns
    assert split_telegram_text("a\nb\nc", limit=3) == ["a\nb", "c"]

    sfp_rows = []
    for i in range(50):
        sfp_rows.append({"t": i * interval, "h": 105.0, "l": 95.0, "c": 100.0,
                         "rsi14": 50.0, "pivot_high": False, "pivot_low": False})
    sfp_rows[40]["l"] = 100.0
    sfp_rows[40]["pivot_low"] = True
    sfp_rows[-1].update({"h": 103.0, "l": 99.0, "c": 101.0})
    sfp_low = extract_structure(pd.DataFrame(sfp_rows))
    assert sfp_low["swing_failure_low"] is True

    sfp_high_rows = [dict(item) for item in sfp_rows]
    sfp_high_rows[40]["h"] = 110.0
    sfp_high_rows[40]["pivot_low"] = False
    sfp_high_rows[40]["pivot_high"] = True
    sfp_high_rows[-1].update({"h": 111.0, "l": 97.0, "c": 109.0})
    sfp_high = extract_structure(pd.DataFrame(sfp_high_rows))
    assert sfp_high["swing_failure_high"] is True

    # Missing sources must reduce score coverage, not be counted as neutral evidence.
    limited_score = score_components("LONG", {"15m": enriched}, {}, {}, {})
    assert 0 <= limited_score["coverage_pct"] < 100
    assert all(0 <= value <= 100 for value in [limited_score["score"], limited_score["coverage_pct"]])

    # Discovery must select the exact DEX-qualified asset, and reject ambiguity.
    client = HyperliquidClient(Config(target_asset="xyz:GOLD", target_dex="xyz"))
    fake_markets = [
        {"dex": "xyz", "coin": "xyz:GOLD", "leaf": "GOLD", "metadata": {"isDelisted": False}},
        {"dex": "other", "coin": "other:GOLD", "leaf": "GOLD", "metadata": {"isDelisted": False}},
    ]
    assert client.select_gold_market(fake_markets)["coin"] == "xyz:GOLD"

    class FakeDiscoveryClient(HyperliquidClient):
        def info(self, payload: dict[str, Any]) -> Any:
            if payload.get("type") == "perpDexs":
                return [{"name": "xyz"}]
            if payload.get("dex") == "xyz":
                return [{"universe": [{"name": "GOLD", "szDecimals": 2, "maxLeverage": 20}]},
                        [{"markPx": "3000", "openInterest": "100", "funding": "0.0001"}]]
            return [{"universe": [{"name": "BTC", "szDecimals": 5}]}, [{"markPx": "90000"}]]

    discovered = FakeDiscoveryClient(Config(target_asset="xyz:GOLD")).discover_markets()
    assert any(m["coin"] == "xyz:GOLD" and m["dex"] == "xyz" for m in discovered)
    try:
        HyperliquidClient(Config(target_asset="GOLD")).select_gold_market(fake_markets)
    except RuntimeError as exc:
        assert "ambiguous" in str(exc).lower()
    else:
        raise AssertionError("Unqualified ambiguous GOLD market selection was accepted")

    # A failed API refresh may fall back to cache for reporting, but data must be stale.
    cache_rows = []
    cache_start = utc_ms() - 300 * INTERVAL_MS["15m"]
    for i in range(800):
        value = 2100 + i * 0.05
        cache_rows.append({"t": cache_start + i * interval, "T": cache_start + (i + 1) * interval - 1,
                           "o": value, "h": value + 0.5, "l": value - 0.5, "c": value + 0.1, "v": 25})
    class FailingClient:
        def fetch_candles(self, *args: Any, **kwargs: Any) -> list[dict[str, Any]]:
            raise RuntimeError("test outage")
    cache_config = Config(target_asset="xyz:GOLD", candle_bars=250)
    cache_test_store = {"candles": {"xyz:GOLD": {"15m": cache_rows}}}
    cached_frame, cache_quality = get_cached_candles(
        FailingClient(), cache_test_store, "xyz:GOLD", "15m", cache_config, utc_ms(),
    )
    assert len(cached_frame) > 200
    assert len(cache_test_store["candles"]["xyz:GOLD"]["15m"]) == 800
    assert cache_quality["stale"] is True and cache_quality["api_refresh_failed"] is True

    # Existing JSON root values are preserved while engine-owned state is namespaced.
    with tempfile.TemporaryDirectory() as temp_dir:
        cache_path = Path(temp_dir) / "candle_cache.json"
        state_path = Path(temp_dir) / "state.json"
        cache_path.write_text(json.dumps({"legacy_history": {"keep": True}, "_gold_engine": "old-root-value"}), encoding="utf-8")
        state_path.write_text(json.dumps({"legacy_signal": 17, "_gold_engine": {"active_trade_setups": {"old": {"status": "watching"}}}}), encoding="utf-8")
        stores = load_stores(Config(candles_file=cache_path, state_file=state_path))
        assert stores[0]["legacy_history"] == {"keep": True}
        assert stores[0]["_gold_engine"] == "old-root-value"
        assert stores[0]["_gold_engine_1"]["candles"] == {}
        assert stores[1]["legacy_signal"] == 17
        assert stores[3]["active_trade_setups"]["old"]["status"] == "watching"

    # A setup remains valid without sizing metadata, then sizes only with explicit inputs.
    setup_frame = pd.DataFrame({"l": [98.0] * 220, "h": [103.0] * 220,
                                "c": [100.0] * 220, "T": np.arange(220, dtype=np.int64)})
    candidate = {
        "strategy": "Pullback", "direction": "LONG", "timeframe": "15m", "entry_reference": 100.0,
        "entry_zone_low": 99.5, "entry_zone_high": 100.5, "atr": 2.0,
        "signal_candle_time": int(utc_ms()), "score": 82.0, "coverage_pct": 90.0,
        "reason": "Synthetic self-test only", "invalidation": "Close below structural support",
        "invalidation_price": 99.0,
    }
    structures = {"15m": {"pivot_lows": [{"price": 99.0}], "pivot_highs": [{"price": 105.0}, {"price": 110.0}]}}
    market = {"coin": "xyz:GOLD", "context": {"markPx": "100", "funding": "0.0001"},
              "metadata": {"maxLeverage": 20}}
    no_size = build_trade_setup(candidate, {"15m": setup_frame}, structures, market,
                                Config(target_asset="xyz:GOLD", account_equity=10000, contract_multiplier=1))
    assert no_size is not None and no_size["position_sizing"]["available"] is False
    market["metadata"]["szDecimals"] = 2
    sized = build_trade_setup(candidate, {"15m": setup_frame}, structures, market,
                              Config(target_asset="xyz:GOLD", account_equity=10000, contract_multiplier=1))
    assert sized is not None and sized["position_sizing"]["available"] is True
    assert sized["position_sizing"]["quantity"] > 0

    # Time-based expiry still advances during an outage with no fresh candles.
    expired_created = utc_ms() - 20 * 3_600_000
    expired_setup = {
        "coin": "xyz:GOLD", "strategy": "Pullback", "direction": "LONG", "timeframe": "15m",
        "created_at": datetime.fromtimestamp(expired_created / 1000, timezone.utc).isoformat(),
        "signal_candle_time": expired_created, "status": "watching", "entry_zone": [99.5, 100.5],
        "stop_loss": 98.0, "tp1": 105.0, "tp2": 110.0,
    }
    expired_state = {"active_trade_setups": {"expired": expired_setup}}
    expired_alerts = manage_active_setups(expired_state, pd.DataFrame(), {}, utc_ms(), Config())
    assert expired_setup["status"] == "expired"
    assert any("expired" in alert["key"] for alert in expired_alerts)

    # Waiting setups are invalidated only by a later closed signal-timeframe candle.
    created_ms = utc_ms() - 60_000
    invalid_setup = {
        "coin": "xyz:GOLD", "strategy": "Pullback", "direction": "LONG", "timeframe": "15m",
        "created_at": datetime.fromtimestamp(created_ms / 1000, timezone.utc).isoformat(),
        "signal_candle_time": created_ms - 1000, "invalidation_price": 99.0, "stop_loss": 98.0,
        "status": "watching", "entry_zone": [99.5, 100.5], "tp1": 105, "tp2": 110,
    }
    invalid_frame = pd.DataFrame([{"T": created_ms + 10_000, "c": 98.5}])
    invalid_state = {"active_trade_setups": {"invalidate-me": invalid_setup}}
    invalid_alerts = manage_active_setups(invalid_state, pd.DataFrame(), {"15m": invalid_frame},
                                          created_ms + 20_000, Config())
    assert invalid_setup["status"] == "invalidated"
    assert any("invalidated" in alert["key"] for alert in invalid_alerts)

    # OHLC that spans entry and stop cannot establish fill order.
    ambiguous_created = utc_ms() - 60_000
    ambiguous_setup = {
        "coin": "xyz:GOLD", "strategy": "Breakout", "direction": "LONG", "timeframe": "15m",
        "created_at": datetime.fromtimestamp(ambiguous_created / 1000, timezone.utc).isoformat(),
        "signal_candle_time": ambiguous_created - 60_000, "status": "watching",
        "entry_zone": [99.0, 101.0], "stop_loss": 98.0, "invalidation_price": 98.0,
        "tp1": 102.0, "tp2": 104.0,
    }
    ambiguous_candle_time = ambiguous_created + 10_000
    five_minute = pd.DataFrame([{"T": ambiguous_candle_time, "h": 103.0, "l": 97.0}])
    ambiguous_state = {"active_trade_setups": {"ambiguous": ambiguous_setup}}
    ambiguous_alerts = manage_active_setups(ambiguous_state, five_minute, {},
                                            ambiguous_candle_time + 10_000, Config())
    assert ambiguous_setup["status"] == "path_ambiguous_before_entry"
    assert any("entry_path_ambiguous" in alert["key"] for alert in ambiguous_alerts)

    # Helpers for the lifecycle tests below.
    def lifecycle_setup(created_ms: int, **overrides: Any) -> dict[str, Any]:
        base = {
            "coin": "xyz:GOLD", "strategy": "Pullback", "direction": "LONG", "timeframe": "15m",
            "created_at": datetime.fromtimestamp(created_ms / 1000, timezone.utc).isoformat(),
            "signal_candle_time": created_ms - 60_000, "status": "watching",
            "entry_zone": [99.5, 100.5], "stop_loss": 98.0, "invalidation_price": 90.0,
            "tp1": 102.0, "tp2": 104.0, "targets_touched": [],
        }
        base.update(overrides)
        return base

    def bars(start_ms: int, spec: list[tuple[float, float]]) -> pd.DataFrame:
        return pd.DataFrame([{"T": start_ms + (i + 1) * 300_000, "h": h, "l": l}
                             for i, (h, l) in enumerate(spec)])

    # C1: a backlog of untouched 5m candles is scanned in ONE run, and entry is found on candle 6.
    backlog_created = utc_ms() - 3 * 3_600_000
    backlog_setup = lifecycle_setup(backlog_created)
    backlog_bars = bars(backlog_created, [(103.0, 102.0)] * 5 + [(100.4, 99.6)])
    backlog_state = {"active_trade_setups": {"backlog": backlog_setup}}
    backlog_alerts = manage_active_setups(backlog_state, backlog_bars, {}, utc_ms(), Config())
    assert backlog_setup["status"] == "entry_zone_touched_unverified", backlog_setup["status"]
    assert any(a["key"] == "backlog:entry" for a in backlog_alerts)
    assert backlog_setup["last_managed_candle"] == int(backlog_bars["T"].iloc[-1])

    # C1: a backlog with no touch advances the cursor to the last candle and stays watching.
    quiet_created = utc_ms() - 3 * 3_600_000
    quiet_setup = lifecycle_setup(quiet_created)
    quiet_bars = bars(quiet_created, [(103.0, 102.0)] * 6)
    manage_active_setups({"active_trade_setups": {"quiet": quiet_setup}}, quiet_bars, {}, utc_ms(), Config())
    assert quiet_setup["status"] == "watching"
    assert quiet_setup["last_managed_candle"] == int(quiet_bars["T"].iloc[-1])

    # C1: the same backlog produces entry and a later TP in a single run.
    chain_created = utc_ms() - 3 * 3_600_000
    chain_setup = lifecycle_setup(chain_created)
    chain_bars = bars(chain_created, [(103.0, 102.5), (100.4, 99.6), (102.5, 100.8)])
    chain_alerts = manage_active_setups({"active_trade_setups": {"chain": chain_setup}}, chain_bars, {}, utc_ms(), Config())
    assert [a["key"] for a in chain_alerts] == ["chain:entry", "chain:TP1"], [a["key"] for a in chain_alerts]
    assert chain_setup["status"] == "entry_zone_touched_unverified"

    # H1: a triggered trade older than the expiry window is still tracked and its stop is seen.
    old_created = utc_ms() - 20 * 3_600_000
    triggered = lifecycle_setup(old_created, status="entry_zone_touched_unverified",
                                last_managed_candle=old_created)
    triggered_bars = bars(utc_ms() - 600_000, [(100.5, 99.0), (99.0, 97.5)])
    triggered_alerts = manage_active_setups({"active_trade_setups": {"old-trade": triggered}},
                                            triggered_bars, {}, utc_ms(), Config())
    assert triggered["status"] == "stop_level_touched_unverified", triggered["status"]
    assert any(a["key"] == "old-trade:stop" for a in triggered_alerts)
    assert not any("expired" in a["key"] for a in triggered_alerts)
    # ...and it still counts as live for duplicate-suppression despite its age.
    assert same_live_setup(lifecycle_setup(old_created, status="entry_zone_touched_unverified"),
                           {"strategy": "Pullback", "direction": "LONG", "timeframe": "15m"},
                           utc_ms(), Config()) is True
    # A watching setup of the same age is still expired.
    assert same_live_setup(lifecycle_setup(old_created),
                           {"strategy": "Pullback", "direction": "LONG", "timeframe": "15m"},
                           utc_ms(), Config()) is False

    # H2: touching every defined target completes the setup (TP1 then TP2 on separate candles).
    done_created = utc_ms() - 3_600_000
    done = lifecycle_setup(done_created, status="entry_zone_touched_unverified",
                           last_managed_candle=done_created)
    done_bars = bars(done_created, [(102.5, 100.8), (104.5, 102.0)])
    done_alerts = manage_active_setups({"active_trade_setups": {"done": done}}, done_bars, {}, utc_ms(), Config())
    assert done["status"] == "completed_targets_touched", done["status"]
    assert done["targets_touched"] == ["TP1", "TP2"]
    assert [a["key"] for a in done_alerts] == ["done:TP1", "done:TP2"]
    assert same_live_setup(done, {"strategy": "Pullback", "direction": "LONG", "timeframe": "15m"},
                           utc_ms(), Config()) is False
    # A completed setup is not processed again.
    assert manage_active_setups({"active_trade_setups": {"done": done}}, done_bars, {}, utc_ms(), Config()) == []

    # H2: with only TP1 defined, TP1 alone completes it; with TP2 still pending it stays open.
    partial = lifecycle_setup(done_created, status="entry_zone_touched_unverified", last_managed_candle=done_created)
    manage_active_setups({"active_trade_setups": {"partial": partial}}, bars(done_created, [(102.5, 100.8)]), {}, utc_ms(), Config())
    assert partial["status"] == "entry_zone_touched_unverified" and partial["targets_touched"] == ["TP1"]
    single = lifecycle_setup(done_created, status="entry_zone_touched_unverified", last_managed_candle=done_created, tp2=None)
    manage_active_setups({"active_trade_setups": {"single": single}}, bars(done_created, [(102.5, 100.8)]), {}, utc_ms(), Config())
    assert single["status"] == "completed_targets_touched"

    # H3/H4: registration rules in create_or_reuse_setup.
    def reg_setup(setup_id: str = "S1", **overrides: Any) -> dict[str, Any]:
        base = {"setup_id": setup_id, "coin": "xyz:GOLD", "strategy": "Pullback", "direction": "LONG",
                "timeframe": "15m", "status": "watching", "created_at": iso_now()}
        base.update(overrides)
        return base

    reg_now = utc_ms()
    reg_config = Config()
    # Fresh setup: registered, announced, cooldown stamped.
    reg_state: dict[str, Any] = {}
    got, is_new = create_or_reuse_setup(reg_state, reg_setup(), reg_now, reg_config)
    assert is_new is True and got is reg_state["active_trade_setups"]["S1"]
    assert reg_state["notification_cooldowns"]["Pullback|LONG|15m"] == reg_now
    # H3: inside the cooldown a different candle is NOT registered and the stamp is untouched.
    cool_state = {"notification_cooldowns": {"Pullback|LONG|15m": reg_now - 60_000}}
    got, is_new = create_or_reuse_setup(cool_state, reg_setup("S2"), reg_now, reg_config)
    assert got is None and is_new is False
    assert "S2" not in cool_state.get("active_trade_setups", {})
    assert cool_state["notification_cooldowns"]["Pullback|LONG|15m"] == reg_now - 60_000
    # ...and once the cooldown has elapsed the same setup registers normally.
    old_stamp_state = {"notification_cooldowns": {"Pullback|LONG|15m": reg_now - 4 * 3_600_000}}
    got, is_new = create_or_reuse_setup(old_stamp_state, reg_setup("S3"), reg_now, reg_config)
    assert is_new is True and "S3" in old_stamp_state["active_trade_setups"]
    # A different strategy/direction is not affected by that cooldown.
    got, is_new = create_or_reuse_setup(cool_state, reg_setup("S4", direction="SHORT"), reg_now, reg_config)
    assert is_new is True and "S4" in cool_state["active_trade_setups"]
    # H4: a finished record with the same setup_id is never overwritten, cooldown or not.
    for finished in ("path_ambiguous_before_entry", "invalidated", "expired",
                     "stop_level_touched_unverified", "completed_targets_touched"):
        finished_record = reg_setup("DUP", status=finished, marker="keep-me")
        dup_state: dict[str, Any] = {"active_trade_setups": {"DUP": finished_record}}
        got, is_new = create_or_reuse_setup(dup_state, reg_setup("DUP"), reg_now, reg_config)
        assert got is None and is_new is False, finished
        assert dup_state["active_trade_setups"]["DUP"] is finished_record
        assert finished_record["status"] == finished and finished_record["marker"] == "keep-me"
        assert "notification_cooldowns" not in dup_state or not dup_state["notification_cooldowns"]
    # A still-live duplicate is reused, not re-announced.
    live_state: dict[str, Any] = {"active_trade_setups": {"L1": reg_setup("L1")}}
    got, is_new = create_or_reuse_setup(live_state, reg_setup("L2"), reg_now, reg_config)
    assert got is live_state["active_trade_setups"]["L1"] and is_new is False
    assert "L2" not in live_state["active_trade_setups"]

    # M1: the best-scoring setup is first regardless of strategy/timeframe build order.
    ranked = rank_setups([
        {"setup_id": "a", "score": 72.0, "coverage_pct": 90.0},
        {"setup_id": "b", "score": 81.0, "coverage_pct": 85.0},
        {"setup_id": "c", "score": 81.0, "coverage_pct": 95.0},
        {"setup_id": "d", "score": 72.0, "coverage_pct": 90.0},
        {"setup_id": "e"},
    ])
    assert [x["setup_id"] for x in ranked] == ["c", "b", "a", "d", "e"], [x["setup_id"] for x in ranked]

    # ---- H5/H6/M3/M4/M12 ------------------------------------------------------
    sent_messages: list[str] = []
    send_ok = {"value": True}

    replies: list[Optional[int]] = []

    def fake_send(_config: Config, message: str, reply_to: Optional[int] = None) -> int | bool:
        if not send_ok["value"]:
            return False
        sent_messages.append(message)
        replies.append(reply_to)
        return 1000 + len(sent_messages)

    real_send = globals()["telegram_send"]
    globals()["telegram_send"] = fake_send
    try:
        q_now = utc_ms()
        q_config = Config()

        # H5: a failed send keeps the alert queued; the next run delivers it; no duplicates.
        q_state: dict[str, Any] = {"active_trade_setups": {"Q1": {"status": "entry_zone_touched_unverified", "notification_status": "sent"}}}
        enqueue_management_alerts(q_state, [{"key": "Q1:entry", "text": "Q1 entry <zone>"}], q_now)
        enqueue_management_alerts(q_state, [{"key": "Q1:entry", "text": "Q1 entry <zone>"}], q_now)  # same alert again
        assert len(q_state["pending_management_alerts"]) == 1
        assert q_state["pending_management_alerts"][0]["setup_id"] == "Q1"
        send_ok["value"] = False
        deliver_management_alerts(q_config, q_state, False, q_now)
        assert len(q_state["pending_management_alerts"]) == 1 and q_state["pending_management_alerts"][0]["attempts"] == 1
        send_ok["value"] = True
        deliver_management_alerts(q_config, q_state, False, q_now + 60_000)
        assert q_state["pending_management_alerts"] == [] and len(sent_messages) == 1
        assert "&lt;zone&gt;" in sent_messages[0] and "delivered late" not in sent_messages[0]
        deliver_management_alerts(q_config, q_state, False, q_now + 120_000)
        assert len(sent_messages) == 1  # delivered exactly once

        # H5: an outage stops after the first failure, preserves order, and later alerts say they are late.
        sent_messages.clear()
        o_state: dict[str, Any] = {"active_trade_setups": {"Q2": {"notification_status": "sent"}}}
        enqueue_management_alerts(o_state, [{"key": "Q2:entry", "text": "one"}, {"key": "Q2:TP1", "text": "two"}], q_now)
        send_ok["value"] = False
        deliver_management_alerts(q_config, o_state, False, q_now)
        assert [x["key"] for x in o_state["pending_management_alerts"]] == ["Q2:entry", "Q2:TP1"]
        assert [x["attempts"] for x in o_state["pending_management_alerts"]] == [1, 0]
        send_ok["value"] = True
        deliver_management_alerts(q_config, o_state, False, q_now + 3_600_000)
        assert len(sent_messages) == 2 and "one" in sent_messages[0] and "two" in sent_messages[1]  # order preserved
        assert "delivered late" in sent_messages[0]

        # H5: alerts too old are dropped; test mode never sends or touches the queue.
        sent_messages.clear()
        old_state: dict[str, Any] = {"active_trade_setups": {}}
        enqueue_management_alerts(old_state, [{"key": "Q3:stop", "text": "stale"}], q_now)
        deliver_management_alerts(q_config, old_state, True, q_now)
        assert len(old_state["pending_management_alerts"]) == 1 and not sent_messages
        deliver_management_alerts(q_config, old_state, False, q_now + PENDING_ALERT_MAX_AGE_MS + 1)
        assert old_state["pending_management_alerts"] == [] and not sent_messages

        # H5/H6: management alerts wait while the signal alert is pending, and are dropped if it was suppressed.
        gate_state: dict[str, Any] = {"active_trade_setups": {"G1": {"notification_status": "pending", "status": "watching"},
                                                              "G2": {"notification_status": "suppressed_stale"}}}
        enqueue_management_alerts(gate_state, [{"key": "G1:entry", "text": "g1"}, {"key": "G2:stop", "text": "g2"}], q_now)
        deliver_management_alerts(q_config, gate_state, False, q_now)
        assert [x["key"] for x in gate_state["pending_management_alerts"]] == ["G1:entry"] and not sent_messages
        gate_state["active_trade_setups"]["G1"]["notification_status"] = "sent"
        deliver_management_alerts(q_config, gate_state, False, q_now)
        assert gate_state["pending_management_alerts"] == [] and len(sent_messages) == 1 and "g1" in sent_messages[0]

        # H6: a pending signal is sent only while its setup is still watching.
        sent_messages.clear()
        stale_state: dict[str, Any] = {"active_trade_setups": {
            "P-watch": {"status": "watching", "notification_status": "pending", "notification_text": "fresh signal"},
            "P-inval": {"status": "invalidated", "notification_status": "pending", "notification_text": "old signal A"},
            "P-exp": {"status": "expired", "notification_status": "pending", "notification_text": "old signal B"},
            "P-trig": {"status": "entry_zone_touched_unverified", "notification_status": "pending", "notification_text": "old signal C"},
        }}
        attempt_pending_quick_alerts(q_config, stale_state, {}, {}, False)
        pend = stale_state["active_trade_setups"]
        assert sent_messages == ["fresh signal"], sent_messages
        assert pend["P-watch"]["notification_status"] == "sent"
        for stale_id in ("P-inval", "P-exp", "P-trig"):
            assert pend[stale_id]["notification_status"] == "suppressed_stale" and "notification_text" not in pend[stale_id]
        assert pend["P-inval"]["status"] == "invalidated" and pend["P-exp"]["status"] == "expired"
        assert pend["P-trig"]["status"] == "stale_unsent"  # not tracked, so no TP/stop alerts for an unannounced signal
        assert not same_live_setup(pend["P-trig"], {"strategy": "Pullback", "direction": "LONG", "timeframe": "15m"}, q_now, q_config)
        # A failed send leaves a still-watching signal pending for the next run.
        retry_state: dict[str, Any] = {"active_trade_setups": {"R": {"status": "watching", "notification_status": "pending", "notification_text": "retry me"}}}
        send_ok["value"] = False
        attempt_pending_quick_alerts(q_config, retry_state, {}, {}, False)
        assert retry_state["active_trade_setups"]["R"]["notification_status"] == "pending"
        send_ok["value"] = True
        attempt_pending_quick_alerts(q_config, retry_state, {}, {}, False)
        assert retry_state["active_trade_setups"]["R"]["notification_status"] == "sent"

        # Trade updates reply to the message that announced their setup.
        sent_messages.clear()
        replies.clear()
        thread_state: dict[str, Any] = {"active_trade_setups": {
            key: {"status": "watching", "notification_status": "pending", "notification_text": key} for key in ("A", "B")}}
        attempt_pending_quick_alerts(q_config, thread_state, {}, {}, False)
        enqueue_management_alerts(thread_state, [{"key": "B:TP1", "text": "b"}, {"key": "A:stop", "text": "a"}], q_now)
        deliver_management_alerts(q_config, thread_state, False, q_now)
        assert replies == [None, None, 1002, 1001], replies

        # M3: test mode writes neither the state file nor the candle cache; a normal run writes both.
        class _StubClient:
            def __init__(self, *_a: Any, **_k: Any) -> None:
                pass

        def stub_analyze(_config: Config, _client: Any, _candle_ns: dict[str, Any], state_ns: dict[str, Any],
                         test_mode: bool, force_report: bool) -> dict[str, Any]:
            state_ns["market_observations"].append({"marker": "mutated-by-analysis"})
            return {"market": {"coin": "xyz:GOLD"}, "derivatives": {"mark_price": 1.0}, "bias": {},
                    "candidates": [], "setups": [], "events": [], "report": "r", "essential_ok": True,
                    "force_report": force_report, "test_mode": test_mode}

        real_analyze, real_client = globals()["analyze_market"], globals()["HyperliquidClient"]
        globals()["analyze_market"], globals()["HyperliquidClient"] = stub_analyze, _StubClient
        try:
            with tempfile.TemporaryDirectory() as isolated_dir:
                iso_cache, iso_state = Path(isolated_dir) / "c.json", Path(isolated_dir) / "s.json"
                seeded = json.dumps({"keep": "me"})
                iso_state.write_text(seeded, encoding="utf-8")
                iso_config = Config(candles_file=iso_cache, state_file=iso_state)
                import contextlib
                import io
                with contextlib.redirect_stdout(io.StringIO()):
                    run_engine(iso_config, test_mode=True)
                assert not iso_cache.exists(), "test mode created the candle cache"
                assert iso_state.read_text(encoding="utf-8") == seeded, "test mode modified the state file"
                sent_messages.clear()
                with contextlib.redirect_stdout(io.StringIO()):
                    run_engine(iso_config, test_mode=False)
                assert iso_cache.exists()
                assert "mutated-by-analysis" in iso_state.read_text(encoding="utf-8")
        finally:
            globals()["analyze_market"], globals()["HyperliquidClient"] = real_analyze, real_client

        # M4: the engine-failure alert is never sent (or recorded) in test mode.
        sent_messages.clear()
        with tempfile.TemporaryDirectory() as fail_dir:
            fail_state = Path(fail_dir) / "s.json"
            fail_config = Config(candles_file=Path(fail_dir) / "c.json", state_file=fail_state,
                                 tg_token="token", tg_chat_id="chat")
            send_failure_alert(fail_config, True)
            assert not sent_messages and not fail_state.exists()
            send_failure_alert(fail_config, False)
            assert len(sent_messages) == 1 and "ENGINE WARNING" in sent_messages[0] and fail_state.exists()
            send_failure_alert(fail_config, False)
            assert len(sent_messages) == 1  # rate-limited by the existing cooldown
    finally:
        globals()["telegram_send"] = real_send

    # M12: the persisted candle cache is capped per timeframe, keeping the newest bars,
    # and a cache already under the cap is left alone.
    trim_interval = INTERVAL_MS["15m"]
    trim_start = utc_ms() - 900 * trim_interval
    trim_rows = [{"t": trim_start + i * trim_interval, "T": trim_start + (i + 1) * trim_interval - 1,
                  "o": 100.0, "h": 101.0, "l": 99.0, "c": 100.5, "v": 10.0} for i in range(900)]

    class _OfflineClient:
        def fetch_candles(self, *_a: Any, **_k: Any) -> list[dict[str, Any]]:
            raise RuntimeError("offline")

    trim_store = {"candles": {"xyz:GOLD": {"15m": list(trim_rows)}}}
    trim_config = Config(target_asset="xyz:GOLD", candle_bars=250, candle_cache_max_bars=500)
    trim_frame, _trim_quality = get_cached_candles(_OfflineClient(), trim_store, "xyz:GOLD", "15m", trim_config, utc_ms())
    stored = trim_store["candles"]["xyz:GOLD"]["15m"]
    assert len(stored) == 500 and stored[-1]["t"] == trim_rows[-1]["t"] and stored[0]["t"] == trim_rows[-500]["t"]
    assert len(trim_frame) <= 500
    small_store = {"candles": {"xyz:GOLD": {"15m": list(trim_rows[:300])}}}
    get_cached_candles(_OfflineClient(), small_store, "xyz:GOLD", "15m", trim_config, utc_ms())
    assert len(small_store["candles"]["xyz:GOLD"]["15m"]) == 300
    # The cap can never drop below the analysis window.
    floor_store = {"candles": {"xyz:GOLD": {"15m": list(trim_rows)}}}
    get_cached_candles(_OfflineClient(), floor_store, "xyz:GOLD", "15m",
                       Config(target_asset="xyz:GOLD", candle_bars=700, candle_cache_max_bars=500), utc_ms())
    assert len(floor_store["candles"]["xyz:GOLD"]["15m"]) == 700

    # ---- L1: an explicit 0 stays 0; unset or invalid falls back to the default ----
    for env_name, env_value, expected in (("_SE_TEST_NUM", "0", 0.0), ("_SE_TEST_NUM", "2.5", 2.5),
                                          ("_SE_TEST_NUM", "", 3.0), ("_SE_TEST_NUM", "abc", 3.0)):
        os.environ[env_name] = env_value
        try:
            assert env_num(env_name, 3.0) == expected, (env_value, env_num(env_name, 3.0))
        finally:
            del os.environ[env_name]
    assert env_num("_SE_TEST_UNSET", 3.0) == 3.0

    # ---- M5: a breakout is invalidated only by a close beyond its whole entry zone ----
    bo_interval = INTERVAL_MS["15m"]
    bo_start = utc_ms() - 300 * bo_interval

    def breakout_frame(final: dict[str, float], base: float = 100.0, drift: float = 0.0) -> pd.DataFrame:
        """240 quiet bars (optionally drifting in the last 20), then one signal bar."""
        bo_rows = []
        for i in range(240):
            px = base + 0.4 * math.sin(i / 3) + drift * max(0, i - 220)
            bo_rows.append({"t": bo_start + i * bo_interval, "T": bo_start + (i + 1) * bo_interval - 1,
                            "o": px - 0.1, "h": px + 0.3, "l": px - 0.3, "c": px, "v": 100.0})
        bo_rows.append({"t": bo_start + 240 * bo_interval, "T": bo_start + 241 * bo_interval - 1, **final})
        bo_df = pd.DataFrame(bo_rows)
        bo_df["time"] = pd.to_datetime(bo_df["t"], unit="ms", utc=True)
        return add_indicators(bo_df.set_index("time").astype(float), "15m")

    def trend_frame(direction: int, interval_name: str) -> pd.DataFrame:
        """A steady trend: direction=1 gives trend_direction 1, -1 gives -1, 0 a flat market."""
        step_ms = INTERVAL_MS[interval_name]
        first = utc_ms() - 260 * step_ms
        t_rows = []
        for i in range(240):
            px = 500.0 + direction * i * 0.5 if direction else 500.0 + 0.2 * math.sin(i / 3)
            t_rows.append({"t": first + i * step_ms, "T": first + (i + 1) * step_ms - 1,
                           "o": px - 0.1, "h": px + 0.3, "l": px - 0.3, "c": px, "v": 100.0})
        t_df = pd.DataFrame(t_rows)
        t_df["time"] = pd.to_datetime(t_df["t"], unit="ms", utc=True)
        return add_indicators(t_df.set_index("time").astype(float), interval_name)
    assert [trend_direction(trend_frame(d, "4h")) for d in (1, -1, 0)] == [1, -1, 0]

    for bo_direction, bo_final in (("LONG", {"o": 100.2, "h": 101.8, "l": 100.1, "c": 101.6, "v": 400.0}),
                                   ("SHORT", {"o": 99.8, "h": 99.9, "l": 98.2, "c": 98.4, "v": 400.0})):
        bo_df = breakout_frame(bo_final)
        htf = trend_frame(1 if bo_direction == "LONG" else -1, "4h")
        found = [x for x in build_strategy_candidates({"15m": bo_df, "4h": htf, "1d": htf}, {"15m": extract_structure(bo_df)}, {}, {})
                 if x["strategy"] == "Breakout" and x["direction"] == bo_direction]
        assert len(found) == 1, bo_direction
        cand = found[0]
        if bo_direction == "LONG":
            assert abs(cand["invalidation_price"] - cand["entry_zone_low"]) < 1e-9
            assert cand["invalidation_price"] < cand["entry_reference"]  # was equal to the entry reference
        else:
            assert abs(cand["invalidation_price"] - cand["entry_zone_high"]) < 1e-9
            assert cand["invalidation_price"] > cand["entry_reference"]

    # ---- M8: Breakout and Reversal need the higher-timeframe trend to agree ----
    up4, down4, flat4 = trend_frame(1, "4h"), trend_frame(-1, "4h"), trend_frame(0, "4h")
    long_bar = {"o": 100.2, "h": 101.8, "l": 100.1, "c": 101.6, "v": 400.0}
    short_bar = {"o": 99.8, "h": 99.9, "l": 98.2, "c": 98.4, "v": 400.0}

    def strategies_found(df15: pd.DataFrame, htf: Optional[pd.DataFrame], structure_patch: Optional[dict[str, Any]] = None) -> set[tuple[str, str]]:
        st15 = extract_structure(df15)
        st15.update(structure_patch or {})
        frames_in = {"15m": df15} if htf is None else {"15m": df15, "4h": htf, "1d": htf}
        return {(c["strategy"], c["direction"]) for c in build_strategy_candidates(frames_in, {"15m": st15}, {}, {})}

    long_df, short_df = breakout_frame(long_bar), breakout_frame(short_bar)
    assert ("Breakout", "LONG") in strategies_found(long_df, up4)
    for blocked_htf in (None, flat4, down4):  # missing, neutral and opposing higher timeframes
        assert ("Breakout", "LONG") not in strategies_found(long_df, blocked_htf)
    assert ("Breakout", "SHORT") in strategies_found(short_df, down4)
    for blocked_htf in (None, flat4, up4):
        assert ("Breakout", "SHORT") not in strategies_found(short_df, blocked_htf)
    quiet_df = breakout_frame({"o": 100.0, "h": 100.3, "l": 99.7, "c": 100.0, "v": 100.0})
    last_close = float(quiet_df.iloc[-1]["c"])
    bull_reversal = {"choch_up": True, "swing_failure_low": True, "resistance": last_close + 0.5}
    bear_reversal = {"choch_down": True, "swing_failure_high": True, "support": last_close - 0.5}
    assert ("Reversal", "LONG") in strategies_found(quiet_df, up4, bull_reversal)
    for blocked_htf in (None, flat4, down4):
        assert ("Reversal", "LONG") not in strategies_found(quiet_df, blocked_htf, bull_reversal)
    assert ("Reversal", "SHORT") in strategies_found(quiet_df, down4, bear_reversal)
    for blocked_htf in (None, flat4, up4):
        assert ("Reversal", "SHORT") not in strategies_found(quiet_df, blocked_htf, bear_reversal)

    # ---- M6: a wide, trending 20-bar range is not "compact", even on a high-priced market ----
    # At a $4,000 price the old 2.5%-of-price bound was ~$100, far wider than 6 ATR.
    wide_df = breakout_frame({"o": 4004.0, "h": 4012.0, "l": 4003.0, "c": 4011.0, "v": 400.0}, base=4000.0, drift=0.5)
    wide_row = wide_df.iloc[-1]
    prior_width = float(wide_df.iloc[-21:-1]["h"].max() - wide_df.iloc[-21:-1]["l"].min())
    assert prior_width > BREAKOUT_MAX_RANGE_ATR * float(wide_row["atr14"]), (prior_width, wide_row["atr14"])
    assert prior_width < 0.025 * 4000  # the old filter would have passed this range
    assert ("Breakout", "LONG") not in strategies_found(wide_df, up4)
    # ...while the same breakout out of a tight range is still found.
    tight_df = breakout_frame({"o": 4000.2, "h": 4001.8, "l": 4000.1, "c": 4001.6, "v": 400.0}, base=4000.0)
    assert ("Breakout", "LONG") in strategies_found(tight_df, up4)

    # ---- M9: BOS is an event on the first closing candle, not a state on every later candle ----
    def bos_rows(prev_close: float, last_close: float, pivot: str) -> pd.DataFrame:
        rows_b = [{"t": i * 900_000, "h": 105.0, "l": 95.0, "c": 100.0, "rsi14": 50.0,
                   "pivot_high": False, "pivot_low": False} for i in range(50)]
        rows_b[40]["pivot_high" if pivot == "high" else "pivot_low"] = True
        rows_b[-2].update({"c": prev_close})
        rows_b[-1].update({"c": last_close})
        return pd.DataFrame(rows_b)

    first_up = extract_structure(bos_rows(100.0, 106.0, "high"))
    assert first_up["bos_up"] and first_up["bos_up_event"]
    later_up = extract_structure(bos_rows(106.0, 107.0, "high"))
    assert later_up["bos_up"] and not later_up["bos_up_event"]  # still beyond the level, but not new
    first_down = extract_structure(bos_rows(100.0, 94.0, "low"))
    assert first_down["bos_down"] and first_down["bos_down_event"]
    later_down = extract_structure(bos_rows(94.0, 93.0, "low"))
    assert later_down["bos_down"] and not later_down["bos_down_event"]
    warn_market = {"context": {"markPx": "100"}}
    warn_ok = {"15m": {"stale": False, "gappy": False}, "1h": {"stale": False, "gappy": False}}
    warn_frame = {"15m": pd.DataFrame([{"c": 1.0}]), "1h": pd.DataFrame([{"c": 1.0}])}
    event_keys = [w["key"] for w in make_market_warnings(Config(), {}, warn_frame, {"15m": first_up, "1h": later_up}, warn_ok, warn_market, {})]
    assert "bos_up_15m" in event_keys and "bos_up_1h" not in event_keys, event_keys

    # ---- M11: OI/price change only from a recent previous observation ----
    oi_now = utc_ms()
    oi_market = {"coin": "xyz:GOLD", "context": {"markPx": "101", "openInterest": "1030"}}
    for age_min, expect_value in ((10, True), (180, False), (None, False)):
        obs: dict[str, Any] = {"coin": "xyz:GOLD", "open_interest": 1000.0, "mark_price": 100.0}
        if age_min is not None:
            obs["timestamp"] = oi_now - age_min * 60_000
        oi_state: dict[str, Any] = {"market_observations": [obs]}
        oi_read = derivatives_read(oi_market, oi_state, oi_now, Config())
        if expect_value:
            assert abs(oi_read["open_interest_change_pct"] - 3.0) < 1e-9 and oi_read["previous_observation_age_minutes"] == 10.0
            assert "over the last 10 min" in make_market_warnings(Config(), oi_read, {}, {}, {}, warn_market, {})[0]["text"]
        else:
            assert oi_read["open_interest_change_pct"] is None and oi_read["price_change_since_previous_observation_pct"] is None
            assert oi_read["positioning_read"] == "Unavailable" and oi_read["previous_observation_age_minutes"] is None
            assert not [w for w in make_market_warnings(Config(), oi_read, {}, {}, {}, warn_market, {}) if w["key"] == "oi_change"]
        assert len(oi_state["market_observations"]) == 2  # the new observation is still recorded

    # ---- M10: position size is capped by margin; liquidation-distance flags ----
    m10_market = {"coin": "xyz:GOLD", "context": {"markPx": "100", "funding": "0.0001"},
                  "metadata": {"maxLeverage": 100, "szDecimals": 2}}
    m10_candidate = dict(candidate)
    m10_candidate["signal_candle_time"] = int(utc_ms())
    m10_frames, m10_structures = {"15m": setup_frame}, structures
    base_cfg = dict(target_asset="xyz:GOLD", account_equity=1000, contract_multiplier=1, max_risk_pct=5.0)
    uncapped = build_trade_setup(m10_candidate, m10_frames, m10_structures, m10_market, Config(**base_cfg))
    assert uncapped is not None and uncapped["position_sizing"]["margin_capped"] is False
    assert abs(uncapped["position_sizing"]["risk_usd_at_stop"] - uncapped["position_sizing"]["risk_budget_usd"]) < 0.05
    capped = build_trade_setup(m10_candidate, m10_frames, m10_structures, m10_market, Config(leverage=1.0, **base_cfg))
    cap_sizing = capped["position_sizing"]
    assert cap_sizing["margin_capped"] is True and cap_sizing["available"] is True
    assert cap_sizing["notional_usd_estimate"] <= 1000 * 1.0 + 1e-9, cap_sizing["notional_usd_estimate"]
    assert cap_sizing["risk_usd_at_stop"] < cap_sizing["risk_budget_usd"]
    assert cap_sizing["margin_required_usd_estimate"] <= 1000 + 1e-9
    # The market's own maximum leverage is also a ceiling when no leverage is configured.
    low_max_market = {**m10_market, "metadata": {"maxLeverage": 1, "szDecimals": 2}}
    market_capped = build_trade_setup(m10_candidate, m10_frames, m10_structures, low_max_market, Config(**base_cfg))
    assert market_capped["position_sizing"]["margin_capped"] is True
    # A cap that rounds the size to zero reports that reason, not the generic one.
    tiny = build_trade_setup(m10_candidate, m10_frames, m10_structures, m10_market,
                             Config(leverage=1.0, **{**base_cfg, "account_equity": 0.5}))
    assert tiny["position_sizing"]["available"] is False and "margin" in tiny["position_sizing"]["reason"]
    # Stop vs approximate liquidation distance.
    stop_pct = (capped["entry_reference"] - capped["stop_loss"]) / capped["entry_reference"] * 100
    assert stop_pct > 1.0
    warn_lev = 100.0 / (stop_pct * 0.9)   # initial-margin distance just inside the stop -> WARNING
    caution_lev = 100.0 / (stop_pct * 1.5)  # stop uses 2/3 of it -> CAUTION
    safe_lev = 100.0 / (stop_pct * 3.0)
    for lev, flag in ((warn_lev, "WARNING"), (caution_lev, "CAUTION"), (safe_lev, None)):
        lev_setup = build_trade_setup(m10_candidate, m10_frames, m10_structures, m10_market, Config(leverage=lev, **base_cfg))
        text = lev_setup["leverage_assessment"]
        assert (flag in text) if flag else ("WARNING" not in text and "CAUTION" not in text), (lev, text)

    # ---- M2: the report lists live/published setups, not every valid candidate ----
    report_market = {"coin": "xyz:GOLD", "context": {"markPx": "100"}}
    report_args = (report_market, {}, [], {}, {}, {}, {}, {}, [])
    assert "No trade setup passed" in full_report_text(*report_args, [], Config())
    live_for_report = {**capped, "status": "entry_zone_touched_unverified"}
    report_text = full_report_text(*report_args, [live_for_report], Config())
    assert "1 trade setup(s)" in report_text and "price reached the entry zone" in report_text
    assert "capped by margin" in report_text and "Margin required estimate" in report_text
    assert all(k in capped for k in REPORT_SETUP_KEYS)  # a stored setup always has what the report reads


def analyze_market(config: Config, client: HyperliquidClient, candle_ns: dict[str, Any],
                   state_ns: dict[str, Any], test_mode: bool, force_report: bool) -> dict[str, Any]:
    now = utc_ms()
    market = client.select_gold_market(client.discover_markets())
    mark_price_valid = market_context_is_valid(market)
    if not mark_price_valid:
        LOG.error("Essential mark price is unavailable for %s; market report may continue but trade signals are disabled", market["coin"])

    # Freshly read each timeframe, merge with cache, and calculate indicators only on closed candles.
    raw_frames: dict[str, pd.DataFrame] = {}
    qualities: dict[str, dict[str, Any]] = {}
    frames: dict[str, pd.DataFrame] = {}
    for tf in SUPPORTED_INTERVALS:
        raw, quality = get_cached_candles(client, candle_ns, market["coin"], tf, config, now)
        raw_frames[tf] = raw
        qualities[tf] = quality
        frames[tf] = add_indicators(raw, tf) if not raw.empty else raw

    # 15m is the signal timeframe; 1h and at least one higher timeframe are context.
    essential_ok = mark_price_valid and all(not frames.get(tf, pd.DataFrame()).empty and not qualities[tf].get("stale", True)
                       and not qualities[tf].get("gappy", False) and len(frames[tf]) >= 205 for tf in ("15m", "1h"))
    higher_ok = any(not frames.get(tf, pd.DataFrame()).empty and not qualities[tf].get("stale", True)
                    and not qualities[tf].get("gappy", False) and len(frames[tf]) >= 205 for tf in ("4h", "1d"))
    if not essential_ok:
        LOG.error("Essential candle data is missing, stale, or too short. No trade signal will be generated.")
    if not higher_ok:
        LOG.error("No fresh higher-timeframe frame is available. No trade signal will be generated.")

    structures = timeframe_structures(frames)
    trusted_frames = fresh_analysis_frames(frames, qualities)
    trusted_structures = timeframe_structures(trusted_frames)
    derivatives = derivatives_read(market, state_ns, now, config)
    funding_history = fetch_funding_cached(client, state_ns, market["coin"], now, config)
    macro = get_macro_intelligence(config, state_ns)
    bias = derive_market_bias(trusted_frames)

    candidates: list[dict[str, Any]] = []
    setups: list[dict[str, Any]] = []
    if essential_ok and higher_ok:
        candidates = build_strategy_candidates(trusted_frames, trusted_structures, derivatives, macro)
        for candidate in candidates:
            if candidate["score"] < config.valid_score or candidate["coverage_pct"] < config.minimum_coverage:
                continue
            setup = build_trade_setup(candidate, trusted_frames, trusted_structures, market, config)
            if setup:
                setups.append(setup)
        # Highest score first, so the best candidate wins the one-setup-per-coin slot.
        setups = rank_setups(setups)

    five_minute = trusted_frames.get("5m", pd.DataFrame())
    management_frames = trusted_frames
    # Manage older setups before conflict/exposure checks for newly detected candidates.
    # Expiry is time-based and can still advance during a feed outage.
    management_alerts = [] if test_mode else manage_active_setups(state_ns, five_minute, management_frames, now, config)
    # State transitions are already committed; queue their alerts in the same state write
    # so a failed or suppressed send is retried instead of lost.
    enqueue_management_alerts(state_ns, management_alerts, now)

    published: list[dict[str, Any]] = []
    # The report lists setups the engine would actually act on. In test mode nothing is
    # registered, so show the single best candidate (one live setup per coin is allowed).
    report_setups: list[dict[str, Any]] = setups[:1]
    if not test_mode:
        active = state_ns.setdefault("active_trade_setups", {})
        live_setups = [x for x in active.values() if isinstance(x, dict) and x.get("status") in ("watching", "entry_zone_touched_unverified")]
        current_exposure = 0.0
        for existing_setup in live_setups:
            sizing_data = existing_setup.get("position_sizing")
            stored_risk = finite_number(sizing_data.get("risk_pct")) if isinstance(sizing_data, dict) else None
            current_exposure += stored_risk if stored_risk is not None and stored_risk >= 0 else config.max_risk_pct
        for setup in setups:
            # One instrument, so overlapping same-direction or opposite-direction alerts
            # are treated as duplicate/conflicting exposure rather than separate trades.
            conflicting = any(x.get("coin") == setup["coin"] for x in live_setups)
            if conflicting:
                LOG.info("Suppressing duplicate/conflicting setup %s because another GOLD setup is active", setup["setup_id"])
                continue
            if current_exposure + config.max_risk_pct > config.max_concurrent_risk_pct + 1e-9:
                LOG.info("Suppressing setup %s: concurrent configured risk would exceed %.2f%%",
                         setup["setup_id"], config.max_concurrent_risk_pct)
                continue
            reused, is_new = create_or_reuse_setup(state_ns, setup, now, config)
            if reused is None:
                LOG.info("Not registering setup %s: cooldown active or setup_id already recorded", setup["setup_id"])
                continue
            live_setups.append(reused)
            if is_new:
                state_ns["signal_version"] = int(state_ns.get("signal_version", 0)) + 1
                reused["signal_version"] = state_ns["signal_version"]
                reused["notification_status"] = "pending"
                state_ns.setdefault("entry_status", {})[reused["setup_id"]] = "watching"
                state_ns.setdefault("tp_status", {})[reused["setup_id"]] = {"TP1": "pending", "TP2": "pending", "TP3": "pending" if reused.get("tp3") is not None else "not_defined"}
                state_ns.setdefault("sl_status", {})[reused["setup_id"]] = "pending"
                reused["notification_text"] = quick_signal_text(reused, market, bias)
                published.append(reused)
                state_ns["previous_signal"] = {"setup_id": reused["setup_id"], "direction": reused["direction"],
                                                "strategy": reused["strategy"], "created_at": reused["created_at"]}
                state_ns.setdefault("signal_identifiers", []).append(reused["setup_id"])
                state_ns["signal_identifiers"] = state_ns["signal_identifiers"][-1000:]
                current_exposure += config.max_risk_pct

        report_setups = [x for x in live_setups if isinstance(x, dict) and all(k in x for k in REPORT_SETUP_KEYS)]

    warnings = make_market_warnings(config, derivatives, frames, structures, qualities, market, macro)

    state_ns["current_market_bias"] = bias
    state_ns["last_analysis_timestamp"] = iso_now()
    for tf, df in frames.items():
        if not df.empty:
            state_ns.setdefault("last_processed_candle_timestamp", {})[tf] = int(df.iloc[-1]["T"])

    report = full_report_text(market, derivatives, funding_history, frames, structures, qualities,
                              macro, bias, candidates, report_setups, config)

    # Persist analysis and pending notices before attempting network delivery.
    return {
        "market": market, "derivatives": derivatives, "frames": frames, "qualities": qualities,
        "structures": structures, "funding_history": funding_history, "macro": macro,
        "bias": bias, "candidates": candidates, "setups": setups, "published": published,
        "events": warnings, "report": report, "essential_ok": essential_ok and higher_ok,
        "force_report": force_report, "test_mode": test_mode,
    }


def run_engine(config: Config, test_mode: bool = False, force_report: bool = False) -> int:
    config.validate()
    candle_root, state_root, candle_ns, state_ns = load_stores(config)
    client = HyperliquidClient(config)
    result = analyze_market(config, client, candle_ns, state_ns, test_mode, force_report)

    # Save pending setup notifications and queued alerts before network delivery to reduce
    # duplicate alerts after a crash. Test mode never persists anything: the analysis above
    # mutates observations and the funding/macro/candle caches, and a test run must not
    # become the "previous observation" for the next real run.
    if not test_mode:
        atomic_write_json(config.candles_file, candle_root)
        atomic_write_json(config.state_file, state_root)

    if test_mode:
        LOG.info("TEST MODE: market analysis completed; Telegram messages are disabled and no state or cache file is written.")
        LOG.info("Market=%s; price=%s; bias=%s; candidates=%d; valid_setups=%d",
                 result["market"]["coin"], result["derivatives"].get("mark_price"),
                 result["bias"], len(result["candidates"]), len(result["setups"]))
        for candidate in result["candidates"]:
            LOG.info("Candidate strategy=%s direction=%s timeframe=%s score=%.1f coverage=%.1f",
                     candidate["strategy"], candidate["direction"], candidate["timeframe"],
                     candidate["score"], candidate["coverage_pct"])
    else:
        attempt_pending_quick_alerts(config, state_ns, result["market"], result["bias"], False)
        deliver_management_alerts(config, state_ns, False)
        report_day = utc_now().date().isoformat()
        daily_due = state_ns.get("last_full_report_date") != report_day
        if force_report or daily_due:
            if telegram_send(config, result["report"]):
                state_ns["last_full_report_timestamp"] = iso_now()
                state_ns["last_full_report_date"] = report_day

    if not test_mode:
        atomic_write_json(config.candles_file, candle_root)
        atomic_write_json(config.state_file, state_root)
    print("\n".join([
        f"Market: {result['market']['coin']}",
        f"Mark price: {fmt_price(result['derivatives'].get('mark_price'))}",
        f"Bias: {json.dumps(result['bias'])}",
        f"Valid setups: {len(result['setups'])}",
        f"Data ready: {result['essential_ok']}",
        "Telegram: suppressed" if test_mode else "Telegram: enabled when credentials are configured",
    ]))
    return 0


def run_discovery(config: Config) -> int:
    client = HyperliquidClient(config)
    markets = client.discover_markets()
    print("Discovered perpetual DEX markets:")
    matches = []
    for market in markets:
        if market["leaf"].upper() == "GOLD" and market.get("metadata", {}).get("isDelisted") is not True:
            matches.append(market)
        print(f"DEX={market['dex'] or '<native>':<16} coin={market['coin']:<24} "
              f"szDecimals={market['metadata'].get('szDecimals')} maxLeverage={market['metadata'].get('maxLeverage')} "
              f"delisted={market['metadata'].get('isDelisted', False)} markPx={market['context'].get('markPx')} "
              f"openInterest={market['context'].get('openInterest')} funding={market['context'].get('funding')}")
    print("\nExact GOLD-name matches:")
    if not matches:
        print("No market whose exact leaf symbol is GOLD was returned by the current DEX metadata.")
    for market in matches:
        print(f"HL_GOLD_ASSET={market['coin']}  HL_GOLD_DEX={market['dex']}")
    print("Set HL_GOLD_ASSET to the exact displayed coin. If more than one match exists, also set HL_GOLD_DEX.")
    return 0


def send_failure_alert(config: Config, test_mode: bool) -> None:
    """Best-effort outage alert, rate-limited through the state file. Never sent in test mode."""
    if test_mode or not (config.tg_token and config.tg_chat_id):
        return
    try:
        _croot, sroot, _cns, sns = load_stores(config)
        now_ms = utc_ms()
        alert_key = "engine_run_failure"
        if alert_cooldown_allows(sns, alert_key, now_ms, 1.0):
            if telegram_send(config, "<b>GOLD ENGINE WARNING</b>\nThe latest run failed. No new signal is available from this run. Check the GitHub Actions log for the failure details."):
                record_alert_sent(sns, alert_key, now_ms)
                atomic_write_json(config.state_file, sroot)
    except Exception:
        LOG.warning("Could not persist or deliver the engine-failure alert")


def main() -> int:
    configure_logging()
    parser = argparse.ArgumentParser(description="Hyperliquid GOLD perpetual signal-only engine")
    parser.add_argument("--test", action="store_true", help="Run live analysis but suppress all Telegram messages")
    parser.add_argument("--report", action="store_true", help="Send a full institutional report after analysis")
    parser.add_argument("--discover", action="store_true", help="List available perpetual markets and exact GOLD matches")
    args = parser.parse_args()
    config = Config()
    try:
        if args.discover:
            return run_discovery(config)
        if args.test:
            self_test()
            LOG.info("Local deterministic self-tests passed.")
        return run_engine(config, test_mode=args.test, force_report=args.report)
    except KeyboardInterrupt:
        LOG.warning("Graceful shutdown requested")
        return 130
    except Exception as exc:
        LOG.exception("Engine run failed: %s", exc)
        if not args.discover:
            send_failure_alert(config, args.test)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
