"""
analysis_engine.py
------------------
Quantitative & Technical Analysis Engine for XAUUSD / Forex / Crypto.
Implements:
1. Exact SinyalXAUUSD.mq5 Non-Repaint Logic (EMA 9/21/200, RSI 14, ATR 14, SL/TP)
2. Support & Resistance (SNR) — Fractal pivot clustering with strength & touches
3. Market Structure — Swing High/Low (HH, HL, LH, LL), BOS, CHoCH, Bias
4. Smart Money Concepts (SMC) — Order Blocks (OB), Fair Value Gaps (FVG),
   Liquidity Sweeps (EQH/EQL), Premium / Discount / Equilibrium / OTE zones
5. Candlestick Confirmations — Bullish/Bearish Engulfing & Pinbar (Hammer/Shooting Star)
6. Signal Confluence Scoring (0-100) & Historical Non-Repaint Signal Performance
"""

from __future__ import annotations

import math
from datetime import datetime, timezone, timedelta
from typing import Any, Dict, List, Optional, Tuple

import numpy as np
import pandas as pd

WIB_TZ = timezone(timedelta(hours=7))


def _safe_float(val: Any, digits: int = 2) -> Optional[float]:
    if val is None:
        return None
    try:
        f = float(val)
        if math.isnan(f) or math.isinf(f):
            return None
        return round(f, digits)
    except Exception:
        return None


def _detect_digits(symbol: str, sample_price: float) -> int:
    sym = symbol.upper()
    if "XAU" in sym or "GOLD" in sym:
        return 2
    if "JPY" in sym:
        return 3
    if any(k in sym for k in ["BTC", "ETH", "SOL", "BNB"]):
        return 2 if sample_price >= 100 else 4
    if sample_price < 10:
        return 5
    return 2


def _pip_size(symbol: str, sample_price: float) -> float:
    sym = symbol.upper()
    if "XAU" in sym or "GOLD" in sym:
        return 0.1  # 1 pip on Gold = $0.10 (10 points)
    if "JPY" in sym:
        return 0.01
    if sample_price < 10:
        return 0.0001
    return 1.0


def _compute_ema(series: pd.Series, period: int) -> pd.Series:
    return series.ewm(span=max(1, int(period)), adjust=False).mean()


def _compute_rsi(series: pd.Series, period: int) -> pd.Series:
    delta = series.diff()
    gain = delta.clip(lower=0.0)
    loss = (-delta.clip(upper=0.0))
    alpha = 1.0 / max(1, int(period))
    avg_gain = gain.ewm(alpha=alpha, adjust=False).mean()
    avg_loss = loss.ewm(alpha=alpha, adjust=False).mean()
    rs = avg_gain / avg_loss.replace(0.0, np.nan)
    rsi = 100.0 - (100.0 / (1.0 + rs))
    return rsi.fillna(50.0)


def _compute_atr(high: pd.Series, low: pd.Series, close: pd.Series, period: int) -> pd.Series:
    prev_close = close.shift(1)
    tr = pd.concat(
        [
            (high - low).abs(),
            (high - prev_close).abs(),
            (low - prev_close).abs(),
        ],
        axis=1,
    ).max(axis=1)
    alpha = 1.0 / max(1, int(period))
    return tr.ewm(alpha=alpha, adjust=False).mean()


# ============================================================================
# 1. Candlestick Patterns (Engulfing + Pinbar)
# ============================================================================
def _detect_candlestick_patterns(df: pd.DataFrame, atr: np.ndarray) -> List[Dict[str, Any]]:
    patterns: List[Dict[str, Any]] = []
    n = len(df)
    if n < 3:
        return patterns

    opens = df["open"].values
    highs = df["high"].values
    lows = df["low"].values
    closes = df["close"].values
    times = df["timestamp"].values

    # Only evaluate closed candles (up to n - 2)
    for i in range(1, n - 1):
        o0, h0, l0, c0 = opens[i - 1], highs[i - 1], lows[i - 1], closes[i - 1]
        o1, h1, l1, c1 = opens[i], highs[i], lows[i], closes[i]

        body0 = abs(c0 - o0)
        body1 = abs(c1 - o1)
        range1 = max(h1 - l1, 1e-9)
        cur_atr = atr[i] if not np.isnan(atr[i]) else range1

        # Bullish Engulfing: prev bearish, curr bullish, curr body engulfs prev body
        if c0 < o0 and c1 > o1:
            if o1 <= c0 and c1 >= o0 and body1 > body0 * 1.05 and body1 >= cur_atr * 0.25:
                patterns.append(
                    {
                        "index": i,
                        "time": int(times[i]),
                        "type": "BULLISH_ENGULFING",
                        "label": "Bull Engulf",
                        "direction": "BULLISH",
                        "price": float(l1),
                    }
                )
                continue

        # Bearish Engulfing: prev bullish, curr bearish, curr body engulfs prev body
        if c0 > o0 and c1 < o1:
            if o1 >= c0 and c1 <= o0 and body1 > body0 * 1.05 and body1 >= cur_atr * 0.25:
                patterns.append(
                    {
                        "index": i,
                        "time": int(times[i]),
                        "type": "BEARISH_ENGULFING",
                        "label": "Bear Engulf",
                        "direction": "BEARISH",
                        "price": float(h1),
                    }
                )
                continue

        # Bullish Pinbar (Hammer / Rejection Wick)
        lower_wick = min(o1, c1) - l1
        upper_wick = h1 - max(o1, c1)
        if range1 >= cur_atr * 0.45 and lower_wick >= body1 * 2.0 and lower_wick >= range1 * 0.58 and upper_wick <= range1 * 0.25:
            patterns.append(
                {
                    "index": i,
                    "time": int(times[i]),
                    "type": "BULLISH_PINBAR",
                    "label": "Bull Pinbar",
                    "direction": "BULLISH",
                    "price": float(l1),
                }
            )
        elif range1 >= cur_atr * 0.45 and upper_wick >= body1 * 2.0 and upper_wick >= range1 * 0.58 and lower_wick <= range1 * 0.25:
            patterns.append(
                {
                    "index": i,
                    "time": int(times[i]),
                    "type": "BEARISH_PINBAR",
                    "label": "Bear Pinbar",
                    "direction": "BEARISH",
                    "price": float(h1),
                }
            )

    return patterns


# ============================================================================
# 2. Swing Pivots & Market Structure (HH, HL, LH, LL, BOS, CHoCH)
# ============================================================================
def _detect_market_structure(
    df: pd.DataFrame,
    digits: int,
    left: int = 3,
    right: int = 3,
) -> Dict[str, Any]:
    n = len(df)
    highs = df["high"].values
    lows = df["low"].values
    closes = df["close"].values
    times = df["timestamp"].values

    swings: List[Dict[str, Any]] = []
    # Only confirm pivots on closed candles
    end_idx = n - 1 - right
    for i in range(left, max(left, end_idx)):
        window_h = highs[i - left : i + right + 1]
        window_l = lows[i - left : i + right + 1]
        if highs[i] == np.max(window_h) and np.sum(window_h == highs[i]) == 1:
            swings.append({"index": i, "time": int(times[i]), "kind": "HIGH", "price": float(highs[i])})
        if lows[i] == np.min(window_l) and np.sum(window_l == lows[i]) == 1:
            swings.append({"index": i, "time": int(times[i]), "kind": "LOW", "price": float(lows[i])})

    swings.sort(key=lambda x: x["index"])

    # Clean alternating swings (keep highest high / lowest low in consecutive same-type runs)
    cleaned: List[Dict[str, Any]] = []
    for s in swings:
        if not cleaned:
            cleaned.append(s)
        elif cleaned[-1]["kind"] == s["kind"]:
            if (s["kind"] == "HIGH" and s["price"] > cleaned[-1]["price"]) or (
                s["kind"] == "LOW" and s["price"] < cleaned[-1]["price"]
            ):
                cleaned[-1] = s
        else:
            cleaned.append(s)

    # Label HH / HL / LH / LL
    last_high: Optional[float] = None
    last_low: Optional[float] = None
    for s in cleaned:
        if s["kind"] == "HIGH":
            if last_high is None:
                s["label"] = "SH"
            else:
                s["label"] = "HH" if s["price"] > last_high else "LH"
            last_high = s["price"]
        else:
            if last_low is None:
                s["label"] = "SL"
            else:
                s["label"] = "HL" if s["price"] > last_low else "LL"
            last_low = s["price"]
        s["price"] = round(s["price"], digits)

    # Detect BOS & CHoCH on closed candles
    events: List[Dict[str, Any]] = []
    bias = "RANGING"
    active_sh: Optional[Dict[str, Any]] = None
    active_sl: Optional[Dict[str, Any]] = None
    sh_broken = False
    sl_broken = False

    swing_by_idx: Dict[int, Dict[str, Any]] = {s["index"]: s for s in cleaned}

    for i in range(0, max(0, n - 1)):
        # A swing at idx-right becomes confirmed at bar i
        conf_idx = i - right
        if conf_idx in swing_by_idx:
            sw = swing_by_idx[conf_idx]
            if sw["kind"] == "HIGH":
                active_sh = sw
                sh_broken = False
            else:
                active_sl = sw
                sl_broken = False

        c = float(closes[i])
        if active_sh is not None and not sh_broken and c > active_sh["price"]:
            sh_broken = True
            ev_type = "CHoCH" if bias == "BEARISH" else "BOS"
            bias = "BULLISH"
            events.append(
                {
                    "index": i,
                    "time": int(times[i]),
                    "type": ev_type,
                    "direction": "BULLISH",
                    "level": round(active_sh["price"], digits),
                    "from_time": active_sh["time"],
                    "label": f"Bull {ev_type}",
                }
            )
        elif active_sl is not None and not sl_broken and c < active_sl["price"]:
            sl_broken = True
            ev_type = "CHoCH" if bias == "BULLISH" else "BOS"
            bias = "BEARISH"
            events.append(
                {
                    "index": i,
                    "time": int(times[i]),
                    "type": ev_type,
                    "direction": "BEARISH",
                    "level": round(active_sl["price"], digits),
                    "from_time": active_sl["time"],
                    "label": f"Bear {ev_type}",
                }
            )

    return {
        "bias": bias,
        "swings": cleaned[-24:],
        "events": events[-14:],
        "last_event": events[-1] if events else None,
        "active_swing_high": active_sh,
        "active_swing_low": active_sl,
    }


# ============================================================================
# 3. Support & Resistance (SNR)
# ============================================================================
def _detect_snr_levels(
    df: pd.DataFrame,
    atr_val: float,
    digits: int,
    left: int = 4,
    right: int = 4,
) -> Dict[str, Any]:
    n = len(df)
    if n < 20:
        return {"levels": [], "nearest_support": None, "nearest_resistance": None}

    highs = df["high"].values
    lows = df["low"].values
    closes = df["close"].values
    current_price = float(closes[-1])

    raw_levels: List[Tuple[float, str]] = []
    start = max(left, n - 250)
    end = n - 1 - right
    for i in range(start, max(start, end)):
        if highs[i] == np.max(highs[i - left : i + right + 1]):
            raw_levels.append((float(highs[i]), "R"))
        if lows[i] == np.min(lows[i - left : i + right + 1]):
            raw_levels.append((float(lows[i]), "S"))

    if not raw_levels:
        return {"levels": [], "nearest_support": None, "nearest_resistance": None}

    tolerance = max(atr_val * 0.45, current_price * 0.0006)
    raw_levels.sort(key=lambda x: x[0])

    clusters: List[Dict[str, Any]] = []
    for price, _ in raw_levels:
        placed = False
        for cl in clusters:
            if abs(price - cl["mean"]) <= tolerance:
                cl["prices"].append(price)
                cl["mean"] = float(np.mean(cl["prices"]))
                cl["touches"] += 1
                placed = True
                break
        if not placed:
            clusters.append({"prices": [price], "mean": price, "touches": 1})

    levels: List[Dict[str, Any]] = []
    for cl in clusters:
        lvl_price = round(cl["mean"], digits)
        role = "RESISTANCE" if lvl_price > current_price else "SUPPORT"
        dist = abs(lvl_price - current_price)
        strength = "STRONG" if cl["touches"] >= 3 else ("MODERATE" if cl["touches"] == 2 else "MINOR")
        levels.append(
            {
                "price": lvl_price,
                "role": role,
                "touches": cl["touches"],
                "strength": strength,
                "distance": round(dist, digits),
            }
        )

    # Prioritize nearest 4 supports and nearest 4 resistances with best touches
    supports = sorted([l for l in levels if l["role"] == "SUPPORT"], key=lambda x: x["distance"])
    resistances = sorted([l for l in levels if l["role"] == "RESISTANCE"], key=lambda x: x["distance"])

    selected = supports[:4] + resistances[:4]
    selected.sort(key=lambda x: x["price"], reverse=True)

    return {
        "levels": selected,
        "nearest_support": supports[0] if supports else None,
        "nearest_resistance": resistances[0] if resistances else None,
    }


# ============================================================================
# 4. Smart Money Concepts (OB, FVG, Liquidity Sweeps, Premium/Discount)
# ============================================================================
def _detect_smc(
    df: pd.DataFrame,
    atr: np.ndarray,
    swings: List[Dict[str, Any]],
    digits: int,
) -> Dict[str, Any]:
    n = len(df)
    if n < 15:
        return {
            "order_blocks": [],
            "fvgs": [],
            "liquidity_levels": [],
            "dealing_range": None,
        }

    opens = df["open"].values
    highs = df["high"].values
    lows = df["low"].values
    closes = df["close"].values
    times = df["timestamp"].values
    current_price = float(closes[-1])

    # A. Fair Value Gaps (FVG / Imbalance) on closed candles
    fvgs: List[Dict[str, Any]] = []
    start_scan = max(2, n - 120)
    for i in range(start_scan, n - 1):
        cur_atr = atr[i] if not np.isnan(atr[i]) else (highs[i] - lows[i])
        min_gap = cur_atr * 0.15

        # Bullish FVG: Low[i] > High[i-2]
        if lows[i] > highs[i - 2] and (lows[i] - highs[i - 2]) >= min_gap:
            top = float(lows[i])
            bottom = float(highs[i - 2])
            # Check if mitigated by subsequent candles
            mitigated = bool(np.any(lows[i + 1 :] <= bottom))
            partial = bool(np.any(lows[i + 1 :] < top)) and not mitigated
            fvgs.append(
                {
                    "index": i - 1,
                    "time": int(times[i - 1]),
                    "type": "BULLISH_FVG",
                    "top": round(top, digits),
                    "bottom": round(bottom, digits),
                    "mid": round((top + bottom) / 2.0, digits),
                    "status": "MITIGATED" if mitigated else ("PARTIAL" if partial else "FRESH"),
                }
            )
        # Bearish FVG: High[i] < Low[i-2]
        elif highs[i] < lows[i - 2] and (lows[i - 2] - highs[i]) >= min_gap:
            top = float(lows[i - 2])
            bottom = float(highs[i])
            mitigated = bool(np.any(highs[i + 1 :] >= top))
            partial = bool(np.any(highs[i + 1 :] > bottom)) and not mitigated
            fvgs.append(
                {
                    "index": i - 1,
                    "time": int(times[i - 1]),
                    "type": "BEARISH_FVG",
                    "top": round(top, digits),
                    "bottom": round(bottom, digits),
                    "mid": round((top + bottom) / 2.0, digits),
                    "status": "MITIGATED" if mitigated else ("PARTIAL" if partial else "FRESH"),
                }
            )

    active_fvgs = [f for f in fvgs if f["status"] != "MITIGATED"][-6:]

    # B. Order Blocks (OB): Last opposing candle before impulsive displacement
    order_blocks: List[Dict[str, Any]] = []
    for i in range(start_scan, n - 3):
        cur_atr = atr[i] if not np.isnan(atr[i]) else (highs[i] - lows[i])
        body_next = abs(closes[i + 1] - opens[i + 1])
        move_2bar_up = closes[i + 2] - opens[i + 1]
        move_2bar_dn = opens[i + 1] - closes[i + 2]

        # Bullish OB: bearish candle [i] followed by impulsive bullish displacement breaking high[i]
        if (
            closes[i] < opens[i]
            and closes[i + 1] > opens[i + 1]
            and (closes[i + 1] > highs[i] or closes[i + 2] > highs[i])
            and (body_next >= cur_atr * 0.85 or move_2bar_up >= cur_atr * 1.25)
        ):
            ob_top = float(highs[i])
            ob_bottom = float(lows[i])
            invalidated = bool(np.any(closes[i + 2 : n - 1] < ob_bottom))
            if not invalidated:
                tested = bool(np.any(lows[i + 2 :] <= ob_top))
                order_blocks.append(
                    {
                        "index": i,
                        "time": int(times[i]),
                        "type": "BULLISH_OB",
                        "top": round(ob_top, digits),
                        "bottom": round(ob_bottom, digits),
                        "mid": round((ob_top + ob_bottom) / 2.0, digits),
                        "status": "TESTED" if tested else "FRESH",
                    }
                )
        # Bearish OB: bullish candle [i] followed by impulsive bearish displacement breaking low[i]
        elif (
            closes[i] > opens[i]
            and closes[i + 1] < opens[i + 1]
            and (closes[i + 1] < lows[i] or closes[i + 2] < lows[i])
            and (body_next >= cur_atr * 0.85 or move_2bar_dn >= cur_atr * 1.25)
        ):
            ob_top = float(highs[i])
            ob_bottom = float(lows[i])
            invalidated = bool(np.any(closes[i + 2 : n - 1] > ob_top))
            if not invalidated:
                tested = bool(np.any(highs[i + 2 :] >= ob_bottom))
                order_blocks.append(
                    {
                        "index": i,
                        "time": int(times[i]),
                        "type": "BEARISH_OB",
                        "top": round(ob_top, digits),
                        "bottom": round(ob_bottom, digits),
                        "mid": round((ob_top + ob_bottom) / 2.0, digits),
                        "status": "TESTED" if tested else "FRESH",
                    }
                )

    active_obs = order_blocks[-6:]

    # C. Liquidity Levels (Equal Highs / Equal Lows + Recent Sweeps)
    last_atr = float(atr[-1]) if not np.isnan(atr[-1]) else 1.0
    eq_tol = last_atr * 0.28
    liquidity_levels: List[Dict[str, Any]] = []

    high_swings = [s for s in swings if s["kind"] == "HIGH"]
    low_swings = [s for s in swings if s["kind"] == "LOW"]

    for idx_a in range(len(high_swings) - 1):
        a = high_swings[idx_a]
        for idx_b in range(idx_a + 1, len(high_swings)):
            b = high_swings[idx_b]
            if abs(a["price"] - b["price"]) <= eq_tol:
                lvl = round((a["price"] + b["price"]) / 2.0, digits)
                swept = bool(np.any(highs[b["index"] + 1 :] > lvl))
                liquidity_levels.append(
                    {
                        "type": "BSL (EQH)",
                        "side": "BUY_SIDE",
                        "price": lvl,
                        "swept": swept,
                        "time": b["time"],
                    }
                )
                break

    for idx_a in range(len(low_swings) - 1):
        a = low_swings[idx_a]
        for idx_b in range(idx_a + 1, len(low_swings)):
            b = low_swings[idx_b]
            if abs(a["price"] - b["price"]) <= eq_tol:
                lvl = round((a["price"] + b["price"]) / 2.0, digits)
                swept = bool(np.any(lows[b["index"] + 1 :] < lvl))
                liquidity_levels.append(
                    {
                        "type": "SSL (EQL)",
                        "side": "SELL_SIDE",
                        "price": lvl,
                        "swept": swept,
                        "time": b["time"],
                    }
                )
                break

    # D. Premium / Discount / Equilibrium Dealing Range (last 60 candles)
    lookback = min(60, n)
    range_high = float(np.max(highs[-lookback:]))
    range_low = float(np.min(lows[-lookback:]))
    eq_price = (range_high + range_low) / 2.0
    span = max(range_high - range_low, 1e-9)
    pos_pct = ((current_price - range_low) / span) * 100.0

    if pos_pct >= 62.0:
        zone = "PREMIUM"
    elif pos_pct <= 38.0:
        zone = "DISCOUNT"
    else:
        zone = "EQUILIBRIUM"

    dealing_range = {
        "high": round(range_high, digits),
        "low": round(range_low, digits),
        "equilibrium": round(eq_price, digits),
        "ote_buy_top": round(range_high - span * 0.618, digits),
        "ote_buy_bottom": round(range_high - span * 0.786, digits),
        "ote_sell_bottom": round(range_low + span * 0.618, digits),
        "ote_sell_top": round(range_low + span * 0.786, digits),
        "position_pct": round(pos_pct, 1),
        "zone": zone,
    }

    return {
        "order_blocks": active_obs,
        "fvgs": active_fvgs,
        "liquidity_levels": liquidity_levels[-6:],
        "dealing_range": dealing_range,
    }


# ============================================================================
# 5. Master Analysis Pipeline (MQ5 + Confluence + Backtest Stats)
# ============================================================================
def run_full_analysis(
    candles: List[Dict[str, Any]],
    symbol: str = "OANDA:XAUUSD",
    timeframe: str = "5",
    params: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """
    Runs the complete SinyalXAUUSD.mq5 + SNR + SMC + Market Structure + Engulfing engine.
    Returns JSON-ready payload for the frontend terminal.
    """
    cfg = {
        "fast_ema": 9,
        "slow_ema": 21,
        "trend_ema": 200,
        "rsi_period": 14,
        "atr_period": 14,
        "sl_mult": 1.5,
        "rr_ratio": 2.0,
        "use_trend": True,
        "use_rsi": True,
        "require_engulfing": False,
        "require_smc_bias": False,
    }
    if params:
        for k, v in params.items():
            if k in cfg and v is not None:
                cfg[k] = v

    if not candles or len(candles) < 30:
        return {"status": "INSUFFICIENT_DATA", "symbol": symbol, "timeframe": timeframe}

    df = pd.DataFrame(candles)
    df = df.drop_duplicates(subset=["timestamp"], keep="last").sort_values("timestamp").reset_index(drop=True)

    sample_price = float(df["close"].iloc[-1])
    digits = _detect_digits(symbol, sample_price)
    pip = _pip_size(symbol, sample_price)

    close_s = df["close"].astype(float)
    high_s = df["high"].astype(float)
    low_s = df["low"].astype(float)
    open_s = df["open"].astype(float)

    fast_ema = _compute_ema(close_s, int(cfg["fast_ema"]))
    slow_ema = _compute_ema(close_s, int(cfg["slow_ema"]))
    trend_ema = _compute_ema(close_s, int(cfg["trend_ema"]))
    rsi = _compute_rsi(close_s, int(cfg["rsi_period"]))
    atr = _compute_atr(high_s, low_s, close_s, int(cfg["atr_period"]))

    fast_arr = fast_ema.values
    slow_arr = slow_ema.values
    trend_arr = trend_ema.values
    rsi_arr = rsi.values
    atr_arr = atr.values
    close_arr = close_s.values
    high_arr = high_s.values
    low_arr = low_s.values
    time_arr = df["timestamp"].values

    # Sub-modules
    patterns = _detect_candlestick_patterns(df, atr_arr)
    pattern_by_idx = {p["index"]: p for p in patterns}

    structure = _detect_market_structure(df, digits=digits)
    last_atr = float(atr_arr[-1]) if not np.isnan(atr_arr[-1]) else 1.0
    snr = _detect_snr_levels(df, atr_val=last_atr, digits=digits)
    smc = _detect_smc(df, atr=atr_arr, swings=structure["swings"], digits=digits)

    # Track market structure bias over time for historical signal confluence
    event_bias_map: Dict[int, str] = {}
    running_bias = "RANGING"
    ev_by_idx = {ev["index"]: ev["direction"] for ev in structure["events"]}
    for idx in range(len(df)):
        if idx in ev_by_idx:
            running_bias = ev_by_idx[idx]
        event_bias_map[idx] = running_bias

    # Core SinyalXAUUSD.mq5 Signal Loop (STRICT NON-REPAINT: stops at n - 2)
    n = len(df)
    start_bar = min(max(int(cfg["slow_ema"]) + 2, 25), max(1, n - 2))
    signals: List[Dict[str, Any]] = []

    sl_mult = float(cfg["sl_mult"])
    rr_ratio = float(cfg["rr_ratio"])
    use_trend = bool(cfg["use_trend"])
    use_rsi = bool(cfg["use_rsi"])
    req_engulf = bool(cfg["require_engulfing"])
    req_smc = bool(cfg["require_smc_bias"])

    for i in range(start_bar, n - 1):  # NEVER touch i == n - 1 (live candle)
        cross_up = fast_arr[i - 1] <= slow_arr[i - 1] and fast_arr[i] > slow_arr[i]
        cross_down = fast_arr[i - 1] >= slow_arr[i - 1] and fast_arr[i] < slow_arr[i]

        buy_ok = cross_up
        sell_ok = cross_down

        if use_trend and i >= min(int(cfg["trend_ema"]), n // 2):
            buy_ok = buy_ok and (close_arr[i] > trend_arr[i])
            sell_ok = sell_ok and (close_arr[i] < trend_arr[i])

        if use_rsi:
            buy_ok = buy_ok and (rsi_arr[i] > 50.0)
            sell_ok = sell_ok and (rsi_arr[i] < 50.0)

        # Check candlestick confirmation within last 2 closed bars
        pat = pattern_by_idx.get(i) or pattern_by_idx.get(i - 1)
        has_bull_pat = pat is not None and pat["direction"] == "BULLISH"
        has_bear_pat = pat is not None and pat["direction"] == "BEARISH"

        if req_engulf:
            buy_ok = buy_ok and has_bull_pat
            sell_ok = sell_ok and has_bear_pat

        bar_bias = event_bias_map.get(i, "RANGING")
        if req_smc:
            buy_ok = buy_ok and (bar_bias == "BULLISH")
            sell_ok = sell_ok and (bar_bias == "BEARISH")

        if not buy_ok and not sell_ok:
            continue

        cur_atr = float(atr_arr[i]) if not np.isnan(atr_arr[i]) else last_atr
        entry = float(close_arr[i])
        sl_dist = cur_atr * sl_mult
        tp_dist = sl_dist * rr_ratio

        if buy_ok:
            direction = "BUY"
            sl = entry - sl_dist
            tp1 = entry + sl_dist * 1.0
            tp = entry + tp_dist
            tp3 = entry + sl_dist * (rr_ratio + 1.0)
            arrow_price = float(low_arr[i]) - cur_atr * 0.45
        else:
            direction = "SELL"
            sl = entry + sl_dist
            tp1 = entry - sl_dist * 1.0
            tp = entry - tp_dist
            tp3 = entry - sl_dist * (rr_ratio + 1.0)
            arrow_price = float(high_arr[i]) + cur_atr * 0.45

        # Confluence Score (0-100)
        score = 35  # Base EMA cross
        reasons = ["EMA Cross"]
        if (direction == "BUY" and close_arr[i] > trend_arr[i]) or (direction == "SELL" and close_arr[i] < trend_arr[i]):
            score += 15
            reasons.append("EMA 200 Trend")
        if (direction == "BUY" and rsi_arr[i] > 50.0) or (direction == "SELL" and rsi_arr[i] < 50.0):
            score += 15
            reasons.append(f"RSI {rsi_arr[i]:.1f}")
        if (direction == "BUY" and bar_bias == "BULLISH") or (direction == "SELL" and bar_bias == "BEARISH"):
            score += 15
            reasons.append(f"MS {bar_bias}")
        if (direction == "BUY" and has_bull_pat) or (direction == "SELL" and has_bear_pat):
            score += 12
            reasons.append(pat["label"])
        # SMC / Dealing Range bonus
        dr = smc.get("dealing_range")
        if dr:
            if (direction == "BUY" and dr["zone"] == "DISCOUNT") or (direction == "SELL" and dr["zone"] == "PREMIUM"):
                score += 8
                reasons.append(f"SMC {dr['zone']}")
        score = min(100, score)

        # Evaluate real historical outcome (did TP or SL hit first after bar i?)
        outcome = "ACTIVE"
        pnl_r = 0.0
        for j in range(i + 1, n):
            if direction == "BUY":
                if low_arr[j] <= sl:
                    outcome = "LOSS"
                    pnl_r = -1.0
                    break
                if high_arr[j] >= tp:
                    outcome = "WIN"
                    pnl_r = rr_ratio
                    break
            else:
                if high_arr[j] >= sl:
                    outcome = "LOSS"
                    pnl_r = -1.0
                    break
                if low_arr[j] <= tp:
                    outcome = "WIN"
                    pnl_r = rr_ratio
                    break

        ts = int(time_arr[i])
        dt_wib = datetime.fromtimestamp(ts, tz=WIB_TZ).strftime("%d %b %H:%M WIB")
        signals.append(
            {
                "id": f"{direction}_{ts}",
                "index": i,
                "time": ts,
                "time_wib": dt_wib,
                "direction": direction,
                "entry": round(entry, digits),
                "sl": round(sl, digits),
                "tp1": round(tp1, digits),
                "tp": round(tp, digits),
                "tp3": round(tp3, digits),
                "sl_pips": round(sl_dist / pip, 1),
                "tp_pips": round(tp_dist / pip, 1),
                "rr": rr_ratio,
                "atr": round(cur_atr, digits),
                "rsi": round(float(rsi_arr[i]), 1),
                "arrow_price": round(arrow_price, digits),
                "confluence": score,
                "reasons": reasons,
                "pattern": pat["label"] if pat else "-",
                "outcome": outcome,
                "pnl_r": round(pnl_r, 2),
                "is_fresh": i == n - 2,
            }
        )

    # Signal Performance Stats
    closed_sigs = [s for s in signals if s["outcome"] in ("WIN", "LOSS")]
    wins = sum(1 for s in closed_sigs if s["outcome"] == "WIN")
    losses = sum(1 for s in closed_sigs if s["outcome"] == "LOSS")
    win_rate = round((wins / len(closed_sigs)) * 100.0, 1) if closed_sigs else 0.0
    gross_win = sum(s["pnl_r"] for s in closed_sigs if s["pnl_r"] > 0)
    gross_loss = abs(sum(s["pnl_r"] for s in closed_sigs if s["pnl_r"] < 0))
    profit_factor = round(gross_win / gross_loss, 2) if gross_loss > 0 else (round(gross_win, 2) if gross_win > 0 else 0.0)

    # Live confluence snapshot on the latest closed candle (n - 2) & live price (n - 1)
    c_idx = n - 2
    live_price = float(close_arr[-1])
    prev_close = float(close_arr[-2])
    first_close = float(close_arr[0])
    session_change = live_price - first_close
    session_change_pct = (session_change / first_close * 100.0) if first_close else 0.0

    # Live Market Checklist (6 Pillars)
    ema_bull = fast_arr[c_idx] > slow_arr[c_idx]
    trend_bull = close_arr[c_idx] > trend_arr[c_idx]
    rsi_val = float(rsi_arr[c_idx])
    recent_pat = next((p for p in reversed(patterns) if p["index"] >= n - 5), None)
    ms_bias = structure["bias"]
    dr_zone = smc["dealing_range"]["zone"] if smc.get("dealing_range") else "EQUILIBRIUM"

    bull_points = 0
    bear_points = 0
    if ema_bull:
        bull_points += 20
    else:
        bear_points += 20
    if trend_bull:
        bull_points += 20
    else:
        bear_points += 20
    if rsi_val > 50:
        bull_points += 15
    elif rsi_val < 50:
        bear_points += 15
    if ms_bias == "BULLISH":
        bull_points += 20
    elif ms_bias == "BEARISH":
        bear_points += 20
    if recent_pat:
        if recent_pat["direction"] == "BULLISH":
            bull_points += 15
        else:
            bear_points += 15
    if dr_zone == "DISCOUNT":
        bull_points += 10
    elif dr_zone == "PREMIUM":
        bear_points += 10

    checklist = {
        "ema_cross": {
            "status": "BULLISH" if ema_bull else "BEARISH",
            "detail": f"EMA{cfg['fast_ema']} ({fast_arr[c_idx]:.{digits}f}) {'>' if ema_bull else '<'} EMA{cfg['slow_ema']} ({slow_arr[c_idx]:.{digits}f})",
        },
        "ema_trend": {
            "status": "BULLISH" if trend_bull else "BEARISH",
            "detail": f"Harga {'di atas' if trend_bull else 'di bawah'} EMA{cfg['trend_ema']} ({trend_arr[c_idx]:.{digits}f})",
        },
        "rsi": {
            "status": "BULLISH" if rsi_val > 50 else ("BEARISH" if rsi_val < 50 else "NEUTRAL"),
            "value": round(rsi_val, 1),
            "detail": f"RSI({cfg['rsi_period']}) = {rsi_val:.1f} ({'Momentum Naik' if rsi_val > 50 else 'Momentum Turun'})",
        },
        "market_structure": {
            "status": ms_bias,
            "detail": f"Bias {ms_bias}" + (f" • Last: {structure['last_event']['label']}" if structure["last_event"] else ""),
        },
        "smc": {
            "status": "BULLISH" if dr_zone == "DISCOUNT" else ("BEARISH" if dr_zone == "PREMIUM" else "NEUTRAL"),
            "detail": f"Zona {dr_zone} • {len(smc['order_blocks'])} OB • {len(smc['fvgs'])} FVG",
        },
        "candlestick": {
            "status": recent_pat["direction"] if recent_pat else "NEUTRAL",
            "detail": recent_pat["label"] if recent_pat else "Belum ada pola Engulfing/Pinbar terbaru",
        },
        "bull_score": bull_points,
        "bear_score": bear_points,
    }

    # Build lightweight chart arrays (last 260 candles for super-snappy rendering)
    tail = min(260, n)
    offset = n - tail

    chart_candles = []
    ema_fast_line = []
    ema_slow_line = []
    ema_trend_line = []

    for i in range(offset, n):
        t = int(time_arr[i])
        chart_candles.append(
            {
                "time": t,
                "open": round(float(open_s.iloc[i]), digits),
                "high": round(float(high_arr[i]), digits),
                "low": round(float(low_arr[i]), digits),
                "close": round(float(close_arr[i]), digits),
                "volume": round(float(df["volume"].iloc[i]), 2) if "volume" in df.columns else 0.0,
            }
        )
        ema_fast_line.append({"time": t, "value": _safe_float(fast_arr[i], digits)})
        ema_slow_line.append({"time": t, "value": _safe_float(slow_arr[i], digits)})
        ema_trend_line.append({"time": t, "value": _safe_float(trend_arr[i], digits)})

    return {
        "status": "OK",
        "symbol": symbol,
        "timeframe": timeframe,
        "digits": digits,
        "pip_size": pip,
        "server_time_wib": datetime.now(WIB_TZ).strftime("%H:%M:%S WIB"),
        "price": {
            "last": round(live_price, digits),
            "prev_close": round(prev_close, digits),
            "open": round(float(open_s.iloc[-1]), digits),
            "high": round(float(high_arr[-1]), digits),
            "low": round(float(low_arr[-1]), digits),
            "change": round(session_change, digits),
            "change_pct": round(session_change_pct, 2),
        },
        "indicators": {
            "ema_fast": _safe_float(fast_arr[-1], digits),
            "ema_slow": _safe_float(slow_arr[-1], digits),
            "ema_trend": _safe_float(trend_arr[-1], digits),
            "rsi": _safe_float(rsi_arr[-1], 2),
            "atr": _safe_float(atr_arr[-1], digits),
        },
        "params": cfg,
        "candles": chart_candles,
        "ema_lines": {
            "fast": ema_fast_line,
            "slow": ema_slow_line,
            "trend": ema_trend_line,
        },
        "signals": signals[-30:],
        "latest_signal": signals[-1] if signals else None,
        "stats": {
            "total": len(signals),
            "closed": len(closed_sigs),
            "wins": wins,
            "losses": losses,
            "win_rate": win_rate,
            "profit_factor": profit_factor,
        },
        "patterns": [p for p in patterns if p["index"] >= offset][-25:],
        "structure": structure,
        "snr": snr,
        "smc": smc,
        "checklist": checklist,
    }
