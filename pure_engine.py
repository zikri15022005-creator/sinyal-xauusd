"""
pure_engine.py
--------------
Zero-dependency Pure-Python TradingView Real-Time Fetcher + Quantitative Analysis Engine.
Works on Vercel Serverless Functions (0ms cold start, <50KB bundle) AND local servers.
Implements:
- Direct TradingView WebSocket OHLCV fetcher (wss://data.tradingview.com)
- Official TradingView Scanner API rating fetcher (scanner.tradingview.com)
- Exact SinyalXAUUSD.mq5 Non-Repaint Engine (EMA 9/21/200, RSI 14, ATR 14, SL/TP)
- Support & Resistance (SNR)
- Market Structure (HH, HL, LH, LL, BOS, CHoCH)
- Smart Money Concepts (OB, FVG, EQH/EQL Liquidity, Premium/Discount/OTE)
- Candlestick Confirmation (Engulfing & Pinbar)
"""

from __future__ import annotations

import base64
import json
import math
import os
import re
import socket
import ssl
import urllib.request
from datetime import datetime, timezone, timedelta
from typing import Any, Dict, List, Optional, Tuple

WIB_TZ = timezone(timedelta(hours=7))

TF_MAP = {
    "1m": "1", "1": "1",
    "5m": "5", "5": "5",
    "15m": "15", "15": "15",
    "30m": "30", "30": "30",
    "1h": "60", "1H": "60", "60": "60",
    "4h": "240", "4H": "240", "240": "240",
    "1D": "1D", "D": "1D",
}

SCANNER_TF_MAP = {
    "1": "|1", "5": "|5", "15": "|15", "30": "|30",
    "60": "|60", "240": "|240", "1D": "",
}


def normalize_symbol(symbol: str) -> str:
    s = (symbol or "OANDA:XAUUSD").strip().upper()
    if ":" not in s:
        if s in ("XAUUSD", "XAGUSD", "USOIL", "UKOIL"):
            return f"OANDA:{s}"
        if s.endswith("USDT"):
            return f"BINANCE:{s}"
        return f"FX:{s}"
    return s


def normalize_tf(tf: str) -> str:
    return TF_MAP.get((tf or "5").strip(), "5")


def _detect_digits(symbol: str, price: float) -> int:
    s = symbol.upper()
    if "XAU" in s or "GOLD" in s:
        return 2
    if "JPY" in s:
        return 3
    if any(k in s for k in ("BTC", "ETH", "SOL", "BNB")):
        return 2 if price >= 100 else 4
    if price < 10:
        return 5
    return 2


def _pip_size(symbol: str, price: float) -> float:
    s = symbol.upper()
    if "XAU" in s or "GOLD" in s:
        return 0.1
    if "JPY" in s:
        return 0.01
    if price < 10:
        return 0.0001
    return 1.0


def _detect_screener(symbol: str) -> str:
    s = symbol.upper()
    if s.startswith("IDX:"):
        return "indonesia"
    if any(s.startswith(p) for p in ("BINANCE:", "BYBIT:", "COINBASE:", "OKX:", "CRYPTO:")):
        return "crypto"
    if any(s.startswith(p) for p in ("NASDAQ:", "NYSE:", "AMEX:")):
        return "america"
    if any(s.startswith(p) for p in ("FX:", "FX_IDC:")):
        return "forex"
    return "cfd"


def _rating_label(score: Optional[float]) -> str:
    if score is None:
        return "NEUTRAL"
    if score >= 0.5:
        return "STRONG BUY"
    if score >= 0.1:
        return "BUY"
    if score > -0.1:
        return "NEUTRAL"
    if score > -0.5:
        return "SELL"
    return "STRONG SELL"


# ============================================================================
# 1. Direct TradingView WebSocket Fetcher (Pure Python stdlib)
# ============================================================================
def _ws_send_text(ssock: ssl.SSLSocket, text: str) -> None:
    payload = text.encode("utf-8")
    frame = bytearray([0x81])
    length = len(payload)
    if length < 126:
        frame.append(0x80 | length)
    elif length < 65536:
        frame.append(0x80 | 126)
        frame.extend(length.to_bytes(2, "big"))
    else:
        frame.append(0x80 | 127)
        frame.extend(length.to_bytes(8, "big"))
    mask = os.urandom(4)
    frame.extend(mask)
    frame.extend(bytes(b ^ mask[i % 4] for i, b in enumerate(payload)))
    ssock.sendall(frame)


def _ws_recv_exact(ssock: ssl.SSLSocket, n: int) -> bytes:
    buf = bytearray()
    while len(buf) < n:
        chunk = ssock.recv(n - len(buf))
        if not chunk:
            break
        buf.extend(chunk)
    return bytes(buf)


def _ws_recv_frame(ssock: ssl.SSLSocket) -> Optional[str]:
    header = _ws_recv_exact(ssock, 2)
    if len(header) < 2:
        return None
    opcode = header[0] & 0x0F
    length = header[1] & 0x7F
    if length == 126:
        ext = _ws_recv_exact(ssock, 2)
        if len(ext) < 2:
            return None
        length = int.from_bytes(ext, "big")
    elif length == 127:
        ext = _ws_recv_exact(ssock, 8)
        if len(ext) < 8:
            return None
        length = int.from_bytes(ext, "big")
    data = _ws_recv_exact(ssock, length)
    if opcode == 0x8:
        return None
    return data.decode("utf-8", errors="ignore")


def _tv_pack(func: str, params: list) -> str:
    msg = json.dumps({"m": func, "p": params}, separators=(",", ":"))
    return f"~m~{len(msg)}~m~{msg}"


def fetch_tv_candles_sync(symbol: str = "OANDA:XAUUSD", timeframe: str = "5", num_bars: int = 320) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
    sym = normalize_symbol(symbol)
    res = normalize_tf(timeframe)
    quote: Dict[str, Any] = {}
    buf = ""

    ctx = ssl.create_default_context()
    with socket.create_connection(("data.tradingview.com", 443), timeout=7) as sock:
        with ctx.wrap_socket(sock, server_hostname="data.tradingview.com") as ssock:
            ssock.settimeout(5.5)
            key = base64.b64encode(os.urandom(16)).decode()
            handshake = (
                "GET /socket.io/websocket?from=chart%2F HTTP/1.1\r\n"
                "Host: data.tradingview.com\r\n"
                "Upgrade: websocket\r\n"
                "Connection: Upgrade\r\n"
                "Origin: https://id.tradingview.com\r\n"
                f"Sec-WebSocket-Key: {key}\r\n"
                "Sec-WebSocket-Version: 13\r\n\r\n"
            )
            ssock.sendall(handshake.encode())
            ssock.recv(4096)

            cs = f"cs_{os.urandom(3).hex()}"
            qs = f"qs_{os.urandom(3).hex()}"
            sym_json = json.dumps({"symbol": sym, "adjustment": "splits"})
            cmds = (
                _tv_pack("set_auth_token", ["unauthorized_user_token"])
                + _tv_pack("chart_create_session", [cs, ""])
                + _tv_pack("resolve_symbol", [cs, "sds_sym_1", f"={sym_json}"])
                + _tv_pack("create_series", [cs, "sds_1", "s1", "sds_sym_1", res, num_bars, ""])
                + _tv_pack("quote_create_session", [qs])
                + _tv_pack("quote_set_fields", [qs, "lp", "ch", "chp", "bid", "ask"])
                + _tv_pack("quote_add_symbols", [qs, sym])
            )
            _ws_send_text(ssock, cmds)

            for _ in range(32):
                frame_txt = _ws_recv_frame(ssock)
                if frame_txt is None:
                    break
                if frame_txt.startswith("~m~") and "~h~" in frame_txt:
                    _ws_send_text(ssock, frame_txt)
                buf += frame_txt
                if '"series_completed"' in frame_txt and buf.count('{"i":') >= 40:
                    break

    # Extract quote fields if present
    for k in ("lp", "ch", "chp", "bid", "ask"):
        m = re.findall(rf'"{k}":(-?\d+(?:\.\d+)?)', buf)
        if m:
            quote[k] = float(m[-1])

    matches = re.findall(r'\{"i":\d+,"v":\[([^\]]+)\]\}', buf)
    by_ts: Dict[int, Dict[str, Any]] = {}
    for m in matches:
        parts = [float(x) for x in m.split(",")]
        if len(parts) < 5:
            continue
        ts = int(parts[0])
        by_ts[ts] = {
            "timestamp": ts,
            "open": parts[1],
            "high": parts[2],
            "low": parts[3],
            "close": parts[4],
            "volume": parts[5] if len(parts) > 5 else 0.0,
        }

    candles = [by_ts[k] for k in sorted(by_ts.keys())]
    if candles and "lp" in quote:
        lp = quote["lp"]
        candles[-1]["close"] = lp
        if lp > candles[-1]["high"]:
            candles[-1]["high"] = lp
        if lp < candles[-1]["low"]:
            candles[-1]["low"] = lp

    return candles, quote


def fetch_tv_rating_sync(symbol: str = "OANDA:XAUUSD", tf: str = "5") -> Dict[str, Any]:
    sym = normalize_symbol(symbol)
    res = normalize_tf(tf)
    suffix = SCANNER_TF_MAP.get(res, "|5")
    base_cols = [
        "Recommend.All", "Recommend.MA", "Recommend.Other",
        "RSI", "ADX", "Pivot.M.Classic.Middle", "Pivot.M.Classic.R1", "Pivot.M.Classic.S1",
    ]
    cols = [f"{c}{suffix}" for c in base_cols]
    primary = _detect_screener(sym)
    screeners = [primary] + [s for s in ("cfd", "forex", "crypto", "indonesia", "america", "global") if s != primary]

    for scr in screeners:
        url = f"https://scanner.tradingview.com/{scr}/scan"
        payload = json.dumps({"symbols": {"tickers": [sym], "query": {"types": []}}, "columns": cols}).encode()
        req = urllib.request.Request(
            url,
            data=payload,
            headers={
                "Content-Type": "application/json",
                "Origin": "https://id.tradingview.com",
                "Referer": "https://id.tradingview.com/",
                "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64)",
            },
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=6) as resp:
                data = json.loads(resp.read().decode("utf-8"))
                rows = data.get("data") or []
                if rows and rows[0].get("d"):
                    raw = dict(zip(base_cols, rows[0]["d"]))
                    return {
                        "status": "OK",
                        "symbol": sym,
                        "tf": res,
                        "overall": _rating_label(raw.get("Recommend.All")),
                        "overall_score": round(raw["Recommend.All"], 3) if raw.get("Recommend.All") is not None else 0.0,
                        "ma": _rating_label(raw.get("Recommend.MA")),
                        "ma_score": round(raw["Recommend.MA"], 3) if raw.get("Recommend.MA") is not None else 0.0,
                        "osc": _rating_label(raw.get("Recommend.Other")),
                        "osc_score": round(raw["Recommend.Other"], 3) if raw.get("Recommend.Other") is not None else 0.0,
                        "adx": round(raw["ADX"], 1) if raw.get("ADX") is not None else None,
                        "pivot_p": round(raw["Pivot.M.Classic.Middle"], 2) if raw.get("Pivot.M.Classic.Middle") is not None else None,
                        "pivot_r1": round(raw["Pivot.M.Classic.R1"], 2) if raw.get("Pivot.M.Classic.R1") is not None else None,
                        "pivot_s1": round(raw["Pivot.M.Classic.S1"], 2) if raw.get("Pivot.M.Classic.S1") is not None else None,
                    }
        except Exception:
            continue

    return {"status": "ERROR", "symbol": sym, "overall": "NEUTRAL", "overall_score": 0.0}


# ============================================================================
# 2. Pure-Python Technical Indicators
# ============================================================================
def _ema(values: List[float], period: int) -> List[float]:
    n = len(values)
    if n == 0:
        return []
    k = 2.0 / (max(1, period) + 1.0)
    out = [values[0]] * n
    for i in range(1, n):
        out[i] = values[i] * k + out[i - 1] * (1.0 - k)
    return out


def _rsi(closes: List[float], period: int) -> List[float]:
    n = len(closes)
    if n == 0:
        return []
    alpha = 1.0 / max(1, period)
    out = [50.0] * n
    avg_g = 0.0
    avg_l = 0.0
    for i in range(1, n):
        d = closes[i] - closes[i - 1]
        g = d if d > 0 else 0.0
        l = -d if d < 0 else 0.0
        if i == 1:
            avg_g, avg_l = g, l
        else:
            avg_g = alpha * g + (1.0 - alpha) * avg_g
            avg_l = alpha * l + (1.0 - alpha) * avg_l
        if avg_l == 0:
            out[i] = 100.0 if avg_g > 0 else 50.0
        else:
            rs = avg_g / avg_l
            out[i] = 100.0 - (100.0 / (1.0 + rs))
    return out


def _atr(highs: List[float], lows: List[float], closes: List[float], period: int) -> List[float]:
    n = len(closes)
    if n == 0:
        return []
    alpha = 1.0 / max(1, period)
    out = [highs[0] - lows[0]] * n
    for i in range(1, n):
        tr = max(highs[i] - lows[i], abs(highs[i] - closes[i - 1]), abs(lows[i] - closes[i - 1]))
        out[i] = alpha * tr + (1.0 - alpha) * out[i - 1]
    return out


def _adx(highs: List[float], lows: List[float], closes: List[float], period: int = 14) -> List[float]:
    n = len(closes)
    if n < 3:
        return [20.0] * n
    alpha = 1.0 / max(1, period)
    tr_s = highs[0] - lows[0]
    pdm_s = 0.0
    mdm_s = 0.0
    adx_val = 20.0
    out = [20.0] * n
    for i in range(1, n):
        up_m = highs[i] - highs[i - 1]
        dn_m = lows[i - 1] - lows[i]
        pdm = up_m if (up_m > dn_m and up_m > 0) else 0.0
        mdm = dn_m if (dn_m > up_m and dn_m > 0) else 0.0
        tr = max(highs[i] - lows[i], abs(highs[i] - closes[i - 1]), abs(lows[i] - closes[i - 1]))
        tr_s = alpha * tr + (1.0 - alpha) * tr_s
        pdm_s = alpha * pdm + (1.0 - alpha) * pdm_s
        mdm_s = alpha * mdm + (1.0 - alpha) * mdm_s
        pdi = (100.0 * pdm_s / tr_s) if tr_s > 0 else 0.0
        mdi = (100.0 * mdm_s / tr_s) if tr_s > 0 else 0.0
        dx = (100.0 * abs(pdi - mdi) / (pdi + mdi)) if (pdi + mdi) > 0 else 0.0
        adx_val = alpha * dx + (1.0 - alpha) * adx_val
        out[i] = adx_val
    return out


def _get_market_session() -> Dict[str, str]:
    now_wib = datetime.now(WIB_TZ)
    h = now_wib.hour
    if 19 <= h < 21:
        return {"name": "LONDON/NY OVERLAP", "short": "⚡ LDN-NY PEAK", "tone": "hot", "note": "Likuiditas puncak, tren paling kencang"}
    if 21 <= h < 23:
        return {"name": "NEW YORK KILLZONE", "short": "🔥 NY KILLZONE", "tone": "hot", "note": "Volatilitas tinggi, ideal untuk XAUUSD"}
    if 14 <= h < 19:
        return {"name": "LONDON SESSION", "short": "🔥 LONDON", "tone": "good", "note": "Sesi aktif Eropa, tren bersih"}
    if 6 <= h < 14:
        return {"name": "ASIA SESSION", "short": "🟡 ASIA", "tone": "warn", "note": "Rawan sideways, pilih confluence tinggi"}
    return {"name": "OFF-PEAK / ROLLOVER", "short": "⚪ OFF-PEAK", "tone": "mute", "note": "Volume tipis / spread cenderung lebar"}


# ============================================================================
# 3. Full Quantitative Analysis (Pure Python)
# ============================================================================
def run_full_analysis_pure(
    candles: List[Dict[str, Any]],
    symbol: str = "OANDA:XAUUSD",
    timeframe: str = "5",
    params: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    cfg = {
        "fast_ema": 9, "slow_ema": 21, "trend_ema": 200,
        "rsi_period": 14, "atr_period": 14,
        "sl_mult": 1.5, "rr_ratio": 2.0,
        "use_trend": True, "use_rsi": True,
        "require_engulfing": False, "require_smc_bias": False,
        "signal_mode": "pro",
    }
    if params:
        for k, v in params.items():
            if k in cfg and v is not None:
                cfg[k] = v

    n = len(candles)
    if n < 30:
        return {"status": "INSUFFICIENT_DATA", "symbol": symbol, "timeframe": timeframe}

    times = [int(c["timestamp"]) for c in candles]
    opens = [float(c["open"]) for c in candles]
    highs = [float(c["high"]) for c in candles]
    lows = [float(c["low"]) for c in candles]
    closes = [float(c["close"]) for c in candles]
    vols = [float(c.get("volume", 0.0)) for c in candles]

    digits = _detect_digits(symbol, closes[-1])
    pip = _pip_size(symbol, closes[-1])

    fast_arr = _ema(closes, int(cfg["fast_ema"]))
    slow_arr = _ema(closes, int(cfg["slow_ema"]))
    trend_arr = _ema(closes, int(cfg["trend_ema"]))
    rsi_arr = _rsi(closes, int(cfg["rsi_period"]))
    atr_arr = _atr(highs, lows, closes, int(cfg["atr_period"]))
    adx_arr = _adx(highs, lows, closes, 14)
    last_atr = atr_arr[-1] if atr_arr[-1] > 0 else 1.0

    # 1. Candlestick Patterns (Closed candles only, with XAUUSD micro-gap tolerance)
    patterns: List[Dict[str, Any]] = []
    for i in range(1, n - 1):
        o0, c0 = opens[i - 1], closes[i - 1]
        o1, h1, l1, c1 = opens[i], highs[i], lows[i], closes[i]
        body0 = abs(c0 - o0)
        body1 = abs(c1 - o1)
        range1 = max(h1 - l1, 1e-9)
        cur_atr = atr_arr[i] or range1
        gap_tol = cur_atr * 0.08

        if c0 < o0 and c1 > o1 and o1 <= c0 + gap_tol and c1 >= o0 - gap_tol and body1 >= body0 * 0.98 and body1 >= cur_atr * 0.22:
            patterns.append({"index": i, "time": times[i], "type": "BULLISH_ENGULFING", "label": "Bull Engulf", "direction": "BULLISH", "price": l1})
            continue
        if c0 > o0 and c1 < o1 and o1 >= c0 - gap_tol and c1 <= o0 + gap_tol and body1 >= body0 * 0.98 and body1 >= cur_atr * 0.22:
            patterns.append({"index": i, "time": times[i], "type": "BEARISH_ENGULFING", "label": "Bear Engulf", "direction": "BEARISH", "price": h1})
            continue

        lower_wick = min(o1, c1) - l1
        upper_wick = h1 - max(o1, c1)
        if range1 >= cur_atr * 0.42 and lower_wick >= body1 * 1.8 and lower_wick >= range1 * 0.55 and upper_wick <= range1 * 0.28:
            patterns.append({"index": i, "time": times[i], "type": "BULLISH_PINBAR", "label": "Bull Pinbar", "direction": "BULLISH", "price": l1})
        elif range1 >= cur_atr * 0.42 and upper_wick >= body1 * 1.8 and upper_wick >= range1 * 0.55 and lower_wick <= range1 * 0.28:
            patterns.append({"index": i, "time": times[i], "type": "BEARISH_PINBAR", "label": "Bear Pinbar", "direction": "BEARISH", "price": h1})
    pattern_by_idx = {p["index"]: p for p in patterns}

    # 2. Market Structure (Swings + BOS/CHoCH — responsive left=2, right=2)
    left, right = 2, 2
    swings: List[Dict[str, Any]] = []
    for i in range(left, max(left, n - 1 - right)):
        wh = highs[i - left : i + right + 1]
        wl = lows[i - left : i + right + 1]
        if highs[i] == max(wh) and wh.count(highs[i]) == 1:
            swings.append({"index": i, "time": times[i], "kind": "HIGH", "price": highs[i]})
        if lows[i] == min(wl) and wl.count(lows[i]) == 1:
            swings.append({"index": i, "time": times[i], "kind": "LOW", "price": lows[i]})
    swings.sort(key=lambda x: x["index"])

    cleaned: List[Dict[str, Any]] = []
    for s in swings:
        if not cleaned or cleaned[-1]["kind"] != s["kind"]:
            cleaned.append(s)
        elif (s["kind"] == "HIGH" and s["price"] > cleaned[-1]["price"]) or (s["kind"] == "LOW" and s["price"] < cleaned[-1]["price"]):
            cleaned[-1] = s

    lh_val, ll_val = None, None
    for s in cleaned:
        if s["kind"] == "HIGH":
            s["label"] = "SH" if lh_val is None else ("HH" if s["price"] > lh_val else "LH")
            lh_val = s["price"]
        else:
            s["label"] = "SL" if ll_val is None else ("HL" if s["price"] > ll_val else "LL")
            ll_val = s["price"]
        s["price"] = round(s["price"], digits)

    events: List[Dict[str, Any]] = []
    bias = "RANGING"
    active_sh = active_sl = None
    sh_broken = sl_broken = False
    swing_by_idx = {s["index"]: s for s in cleaned}
    event_bias_map: Dict[int, str] = {}
    event_by_idx: Dict[int, Dict[str, Any]] = {}

    for i in range(0, max(0, n - 1)):
        ci = i - right
        if ci in swing_by_idx:
            sw = swing_by_idx[ci]
            if sw["kind"] == "HIGH":
                active_sh, sh_broken = sw, False
            else:
                active_sl, sl_broken = sw, False
        c = closes[i]
        if active_sh and not sh_broken and c > active_sh["price"]:
            sh_broken = True
            ev_t = "CHoCH" if bias == "BEARISH" else "BOS"
            bias = "BULLISH"
            ev = {"index": i, "time": times[i], "type": ev_t, "direction": "BULLISH", "level": round(active_sh["price"], digits), "label": f"Bull {ev_t}"}
            events.append(ev)
            event_by_idx[i] = ev
        elif active_sl and not sl_broken and c < active_sl["price"]:
            sl_broken = True
            ev_t = "CHoCH" if bias == "BULLISH" else "BOS"
            bias = "BEARISH"
            ev = {"index": i, "time": times[i], "type": ev_t, "direction": "BEARISH", "level": round(active_sl["price"], digits), "label": f"Bear {ev_t}"}
            events.append(ev)
            event_by_idx[i] = ev
        event_bias_map[i] = bias

    structure = {"bias": bias, "swings": cleaned[-24:], "events": events[-14:], "last_event": events[-1] if events else None}

    # 3. Support & Resistance (SNR)
    raw_lvls: List[float] = []
    for i in range(max(4, n - 240), max(4, n - 5)):
        if highs[i] == max(highs[i - 4 : i + 5]):
            raw_lvls.append(highs[i])
        if lows[i] == min(lows[i - 4 : i + 5]):
            raw_lvls.append(lows[i])
    raw_lvls.sort()
    tol = max(last_atr * 0.45, closes[-1] * 0.0006)
    clusters: List[Dict[str, Any]] = []
    for p in raw_lvls:
        placed = False
        for cl in clusters:
            if abs(p - cl["mean"]) <= tol:
                cl["prices"].append(p)
                cl["mean"] = sum(cl["prices"]) / len(cl["prices"])
                cl["touches"] += 1
                placed = True
                break
        if not placed:
            clusters.append({"prices": [p], "mean": p, "touches": 1})

    snr_levels = []
    for cl in clusters:
        lp = round(cl["mean"], digits)
        role = "RESISTANCE" if lp > closes[-1] else "SUPPORT"
        strength = "STRONG" if cl["touches"] >= 3 else ("MODERATE" if cl["touches"] == 2 else "MINOR")
        snr_levels.append({"price": lp, "role": role, "touches": cl["touches"], "strength": strength, "distance": round(abs(lp - closes[-1]), digits)})
    sups = sorted([l for l in snr_levels if l["role"] == "SUPPORT"], key=lambda x: x["distance"])[:4]
    ress = sorted([l for l in snr_levels if l["role"] == "RESISTANCE"], key=lambda x: x["distance"])[:4]
    snr = {"levels": sorted(sups + ress, key=lambda x: x["price"], reverse=True), "nearest_support": sups[0] if sups else None, "nearest_resistance": ress[0] if ress else None}

    # 4. Smart Money Concepts (FVG, OB, Liquidity, Dealing Range)
    start_scan = max(2, n - 120)
    fvgs = []
    for i in range(start_scan, n - 1):
        min_gap = (atr_arr[i] or 1.0) * 0.15
        if lows[i] > highs[i - 2] and (lows[i] - highs[i - 2]) >= min_gap:
            top, bot = lows[i], highs[i - 2]
            mit = any(lows[k] <= bot for k in range(i + 1, n))
            if not mit:
                part = any(lows[k] < top for k in range(i + 1, n))
                fvgs.append({"index": i - 1, "time": times[i - 1], "type": "BULLISH_FVG", "top": round(top, digits), "bottom": round(bot, digits), "mid": round((top + bot) / 2, digits), "status": "PARTIAL" if part else "FRESH"})
        elif highs[i] < lows[i - 2] and (lows[i - 2] - highs[i]) >= min_gap:
            top, bot = lows[i - 2], highs[i]
            mit = any(highs[k] >= top for k in range(i + 1, n))
            if not mit:
                part = any(highs[k] > bot for k in range(i + 1, n))
                fvgs.append({"index": i - 1, "time": times[i - 1], "type": "BEARISH_FVG", "top": round(top, digits), "bottom": round(bot, digits), "mid": round((top + bot) / 2, digits), "status": "PARTIAL" if part else "FRESH"})

    obs = []
    for i in range(start_scan, n - 3):
        cur_atr = atr_arr[i] or 1.0
        body_next = abs(closes[i + 1] - opens[i + 1])
        m2u = closes[i + 2] - opens[i + 1]
        m2d = opens[i + 1] - closes[i + 2]
        if closes[i] < opens[i] and closes[i + 1] > opens[i + 1] and (closes[i + 1] > highs[i] or closes[i + 2] > highs[i]) and (body_next >= cur_atr * 0.85 or m2u >= cur_atr * 1.25):
            if not any(closes[k] < lows[i] for k in range(i + 2, n - 1)):
                tested = any(lows[k] <= highs[i] for k in range(i + 2, n))
                obs.append({"index": i, "time": times[i], "type": "BULLISH_OB", "top": round(highs[i], digits), "bottom": round(lows[i], digits), "mid": round((highs[i] + lows[i]) / 2, digits), "status": "TESTED" if tested else "FRESH"})
        elif closes[i] > opens[i] and closes[i + 1] < opens[i + 1] and (closes[i + 1] < lows[i] or closes[i + 2] < lows[i]) and (body_next >= cur_atr * 0.85 or m2d >= cur_atr * 1.25):
            if not any(closes[k] > highs[i] for k in range(i + 2, n - 1)):
                tested = any(highs[k] >= lows[i] for k in range(i + 2, n))
                obs.append({"index": i, "time": times[i], "type": "BEARISH_OB", "top": round(highs[i], digits), "bottom": round(lows[i], digits), "mid": round((highs[i] + lows[i]) / 2, digits), "status": "TESTED" if tested else "FRESH"})

    eq_tol = last_atr * 0.28
    liq = []
    hs_list = [s for s in cleaned[-24:] if s["kind"] == "HIGH"]
    ls_list = [s for s in cleaned[-24:] if s["kind"] == "LOW"]
    for a_i in range(len(hs_list) - 1):
        for b_i in range(a_i + 1, len(hs_list)):
            if abs(hs_list[a_i]["price"] - hs_list[b_i]["price"]) <= eq_tol:
                lvl = round((hs_list[a_i]["price"] + hs_list[b_i]["price"]) / 2, digits)
                swept = any(highs[k] > lvl for k in range(hs_list[b_i]["index"] + 1, n))
                liq.append({"type": "BSL (EQH)", "side": "BUY_SIDE", "price": lvl, "swept": swept, "time": hs_list[b_i]["time"]})
                break
    for a_i in range(len(ls_list) - 1):
        for b_i in range(a_i + 1, len(ls_list)):
            if abs(ls_list[a_i]["price"] - ls_list[b_i]["price"]) <= eq_tol:
                lvl = round((ls_list[a_i]["price"] + ls_list[b_i]["price"]) / 2, digits)
                swept = any(lows[k] < lvl for k in range(ls_list[b_i]["index"] + 1, n))
                liq.append({"type": "SSL (EQL)", "side": "SELL_SIDE", "price": lvl, "swept": swept, "time": ls_list[b_i]["time"]})
                break

    lb = min(60, n)
    r_hi = max(highs[-lb:])
    r_lo = min(lows[-lb:])
    eq_p = (r_hi + r_lo) / 2.0
    span = max(r_hi - r_lo, 1e-9)
    pos_pct = ((closes[-1] - r_lo) / span) * 100.0
    zone = "PREMIUM" if pos_pct >= 62 else ("DISCOUNT" if pos_pct <= 38 else "EQUILIBRIUM")
    dr = {
        "high": round(r_hi, digits), "low": round(r_lo, digits), "equilibrium": round(eq_p, digits),
        "ote_buy_top": round(r_hi - span * 0.618, digits), "ote_buy_bottom": round(r_hi - span * 0.786, digits),
        "position_pct": round(pos_pct, 1), "zone": zone,
    }
    smc = {"order_blocks": obs[-6:], "fvgs": fvgs[-6:], "liquidity_levels": liq[-6:], "dealing_range": dr}

    # 5. Multi-Setup Non-Repaint Signal Loop (STRICT NON-REPAINT: stops at n - 2)
    start_bar = min(max(int(cfg["slow_ema"]) + 2, 25), max(1, n - 2))
    signals: List[Dict[str, Any]] = []
    sl_mult = float(cfg["sl_mult"])
    rr_ratio = float(cfg["rr_ratio"])
    pro_mode = str(cfg.get("signal_mode", "pro")).lower() != "mq5_only"
    last_sig_bar = -999

    for i in range(start_bar, n - 1):
        cur_atr = atr_arr[i] or last_atr
        pat = pattern_by_idx.get(i) or pattern_by_idx.get(i - 1)
        hb = pat is not None and pat["direction"] == "BULLISH"
        hs = pat is not None and pat["direction"] == "BEARISH"
        bb = event_bias_map.get(i, "RANGING")
        ev_now = event_by_idx.get(i)

        trend_ready = i >= min(int(cfg["trend_ema"]), n // 2)
        above_trend = (not cfg["use_trend"]) or (not trend_ready) or (closes[i] > trend_arr[i])
        below_trend = (not cfg["use_trend"]) or (not trend_ready) or (closes[i] < trend_arr[i])
        rsi_buy_ok = (not cfg["use_rsi"]) or (rsi_arr[i] > 50.0)
        rsi_sell_ok = (not cfg["use_rsi"]) or (rsi_arr[i] < 50.0)

        cu = fast_arr[i - 1] <= slow_arr[i - 1] and fast_arr[i] > slow_arr[i]
        cd = fast_arr[i - 1] >= slow_arr[i - 1] and fast_arr[i] < slow_arr[i]

        buy_ok = False
        sell_ok = False
        setup_name = ""

        # Setup A: Original SinyalXAUUSD.mq5 EMA Cross
        cur_adx = adx_arr[i]
        not_overbought = rsi_arr[i] <= 73.0
        not_oversold = rsi_arr[i] >= 27.0
        trend_strong = cur_adx >= 18.0
        dist_to_ema200 = abs(closes[i] - trend_arr[i])

        if cu and above_trend and rsi_buy_ok and (not pro_mode or (not_overbought and trend_strong)):
            buy_ok = True
            setup_name = "EMA Cross"
        elif cd and below_trend and rsi_sell_ok and (not pro_mode or (not_oversold and trend_strong)):
            sell_ok = True
            setup_name = "EMA Cross"
        elif pro_mode and (i - last_sig_bar) >= 4:
            # Setup B: Trend Break (EMA 9/21 already aligned, price breaks EMA 200)
            if trend_ready and closes[i - 1] <= trend_arr[i - 1] and closes[i] > trend_arr[i] and fast_arr[i] > slow_arr[i] and rsi_arr[i] > 52.0 and not_overbought:
                buy_ok = True
                setup_name = "Trend Break"
            elif trend_ready and closes[i - 1] >= trend_arr[i - 1] and closes[i] < trend_arr[i] and fast_arr[i] < slow_arr[i] and rsi_arr[i] < 48.0 and not_oversold:
                sell_ok = True
                setup_name = "Trend Break"
            # Setup C: Trend Pullback to EMA 9/21 Value Zone (Anti-Sideways + Anti-Pucuk)
            elif (
                trend_strong
                and not_overbought
                and above_trend
                and fast_arr[i] > slow_arr[i]
                and rsi_arr[i] > 50.0
                and closes[i] > opens[i]
                and closes[i] > fast_arr[i]
                and (lows[i] <= slow_arr[i] + cur_atr * 0.25 or lows[i - 1] <= slow_arr[i - 1] + cur_atr * 0.2)
                and (hb or (closes[i] - opens[i]) >= cur_atr * 0.45)
            ):
                buy_ok = True
                setup_name = "Trend Pullback"
            elif (
                trend_strong
                and not_oversold
                and below_trend
                and fast_arr[i] < slow_arr[i]
                and rsi_arr[i] < 50.0
                and closes[i] < opens[i]
                and closes[i] < fast_arr[i]
                and (highs[i] >= slow_arr[i] - cur_atr * 0.25 or highs[i - 1] >= slow_arr[i - 1] - cur_atr * 0.2)
                and (hs or (opens[i] - closes[i]) >= cur_atr * 0.45)
            ):
                sell_ok = True
                setup_name = "Trend Pullback"
            # Setup D: SMC BOS / CHoCH Momentum Breakout (100% Trend-Aligned + Strict Anti-Pucuk on Intraday)
            elif (
                ev_now
                and ev_now["direction"] == "BULLISH"
                and above_trend
                and rsi_arr[i] > 52.0
                and (rsi_arr[i] <= 65.0 if str(timeframe) in ("1", "5", "15", "30") else not_overbought)
                and closes[i] > fast_arr[i]
                and trend_strong
            ):
                buy_ok = True
                setup_name = f"SMC {ev_now['type']}"
            elif (
                ev_now
                and ev_now["direction"] == "BEARISH"
                and below_trend
                and rsi_arr[i] < 48.0
                and (rsi_arr[i] >= 35.0 if str(timeframe) in ("1", "5", "15", "30") else not_oversold)
                and closes[i] < fast_arr[i]
                and trend_strong
            ):
                sell_ok = True
                setup_name = f"SMC {ev_now['type']}"

        if cfg["require_engulfing"]:
            buy_ok = buy_ok and hb
            sell_ok = sell_ok and hs
        if cfg["require_smc_bias"]:
            buy_ok = buy_ok and bb == "BULLISH"
            sell_ok = sell_ok and bb == "BEARISH"
        # Anti-Fakeout Wick Guard (Intraday M1-M30): block BUY on strong upper rejection, SELL on strong lower rejection
        if str(timeframe) in ("1", "5", "15", "30"):
            c_body = max(abs(closes[i] - opens[i]), 1e-9)
            c_up_wick = highs[i] - max(opens[i], closes[i])
            c_dn_wick = min(opens[i], closes[i]) - lows[i]
            if buy_ok and c_up_wick > c_body * 1.2 and c_up_wick >= cur_atr * 0.45:
                buy_ok = False
            if sell_ok and c_dn_wick > c_body * 1.2 and c_dn_wick >= cur_atr * 0.45:
                sell_ok = False

        if not buy_ok and not sell_ok:
            continue

        last_sig_bar = i
        entry = closes[i]
        sl_d = cur_atr * sl_mult
        tp_d = sl_d * rr_ratio
        direction = "BUY" if buy_ok else "SELL"
        sl = entry - sl_d if buy_ok else entry + sl_d
        tp1 = entry + sl_d if buy_ok else entry - sl_d
        tp = entry + tp_d if buy_ok else entry - tp_d
        tp3 = entry + sl_d * (rr_ratio + 1.0) if buy_ok else entry - sl_d * (rr_ratio + 1.0)

        score = 35
        reasons = [setup_name]
        if (buy_ok and closes[i] > trend_arr[i]) or (sell_ok and closes[i] < trend_arr[i]):
            score += 15; reasons.append("EMA 200 Trend")
        if (buy_ok and rsi_arr[i] > 50) or (sell_ok and rsi_arr[i] < 50):
            score += 15; reasons.append(f"RSI {rsi_arr[i]:.1f}")
        if (buy_ok and bb == "BULLISH") or (sell_ok and bb == "BEARISH"):
            score += 15; reasons.append(f"MS {bb}")
        if (buy_ok and hb) or (sell_ok and hs):
            score += 12; reasons.append(pat["label"])
        if (buy_ok and zone == "DISCOUNT") or (sell_ok and zone == "PREMIUM"):
            score += 8; reasons.append(f"SMC {zone}")

        outcome, pnl_r = "ACTIVE", 0.0
        for j in range(i + 1, n):
            if buy_ok:
                if lows[j] <= sl:
                    outcome, pnl_r = "LOSS", -1.0; break
                if highs[j] >= tp:
                    outcome, pnl_r = "WIN", rr_ratio; break
            else:
                if highs[j] >= sl:
                    outcome, pnl_r = "LOSS", -1.0; break
                if lows[j] <= tp:
                    outcome, pnl_r = "WIN", rr_ratio; break

        floating_pips = round(((closes[-1] - entry) if buy_ok else (entry - closes[-1])) / pip, 1) if outcome == "ACTIVE" else None

        ts = times[i]
        signals.append({
            "id": f"{direction}_{ts}", "index": i, "time": ts,
            "time_wib": datetime.fromtimestamp(ts, tz=WIB_TZ).strftime("%d %b %H:%M WIB"),
            "direction": direction, "setup": setup_name, "entry": round(entry, digits),
            "sl": round(sl, digits), "tp1": round(tp1, digits), "tp": round(tp, digits), "tp3": round(tp3, digits),
            "sl_pips": round(sl_d / pip, 1), "tp_pips": round(tp_d / pip, 1), "rr": rr_ratio,
            "confluence": min(100, score), "reasons": reasons, "pattern": pat["label"] if pat else "-",
            "outcome": outcome, "pnl_r": round(pnl_r, 2), "floating_pips": floating_pips,
            "is_fresh": i == n - 2,
        })

    closed_s = [s for s in signals if s["outcome"] in ("WIN", "LOSS")]
    wins = sum(1 for s in closed_s if s["outcome"] == "WIN")
    losses = len(closed_s) - wins
    gw = sum(s["pnl_r"] for s in closed_s if s["pnl_r"] > 0)
    gl = abs(sum(s["pnl_r"] for s in closed_s if s["pnl_r"] < 0))

    c_idx = n - 2
    ema_bull = fast_arr[c_idx] > slow_arr[c_idx]
    trend_bull = closes[c_idx] > trend_arr[c_idx]
    rsi_v = rsi_arr[c_idx]
    rec_pat = next((p for p in reversed(patterns) if p["index"] >= n - 5), None)

    bull_p = (20 if ema_bull else 0) + (20 if trend_bull else 0) + (15 if rsi_v > 50 else 0) + (20 if bias == "BULLISH" else 0) + (15 if rec_pat and rec_pat["direction"] == "BULLISH" else 0) + (10 if zone == "DISCOUNT" else 0)
    bear_p = (0 if ema_bull else 20) + (0 if trend_bull else 20) + (15 if rsi_v < 50 else 0) + (20 if bias == "BEARISH" else 0) + (15 if rec_pat and rec_pat["direction"] == "BEARISH" else 0) + (10 if zone == "PREMIUM" else 0)

    checklist = {
        "ema_cross": {"status": "BULLISH" if ema_bull else "BEARISH", "detail": f"EMA{cfg['fast_ema']} ({fast_arr[c_idx]:.{digits}f}) {'>' if ema_bull else '<'} EMA{cfg['slow_ema']} ({slow_arr[c_idx]:.{digits}f})"},
        "ema_trend": {"status": "BULLISH" if trend_bull else "BEARISH", "detail": f"Harga {'di atas' if trend_bull else 'di bawah'} EMA{cfg['trend_ema']} ({trend_arr[c_idx]:.{digits}f})"},
        "rsi": {"status": "BULLISH" if rsi_v > 50 else ("BEARISH" if rsi_v < 50 else "NEUTRAL"), "value": round(rsi_v, 1), "detail": f"RSI({cfg['rsi_period']}) = {rsi_v:.1f}"},
        "market_structure": {"status": bias, "detail": f"Bias {bias}" + (f" • Last: {events[-1]['label']}" if events else "")},
        "smc": {"status": "BULLISH" if zone == "DISCOUNT" else ("BEARISH" if zone == "PREMIUM" else "NEUTRAL"), "detail": f"Zona {zone} • {len(smc['order_blocks'])} OB • {len(smc['fvgs'])} FVG"},
        "candlestick": {"status": rec_pat["direction"] if rec_pat else "NEUTRAL", "detail": rec_pat["label"] if rec_pat else "Belum ada pola Engulfing/Pinbar terbaru"},
        "bull_score": bull_p, "bear_score": bear_p,
    }

    tail = min(260, n)
    off = n - tail
    chart_candles = [{"time": times[i], "open": round(opens[i], digits), "high": round(highs[i], digits), "low": round(lows[i], digits), "close": round(closes[i], digits), "volume": round(vols[i], 2)} for i in range(off, n)]
    ch = closes[-1] - closes[0]
    chp = (ch / closes[0] * 100.0) if closes[0] else 0.0

    # Live Forming Candle Preview (Non-Repaint Warning Radar for bar n - 1)
    live_preview = None
    li = n - 1
    o_prev, c_prev = opens[li - 1], closes[li - 1]
    o_cur, h_cur, l_cur, c_cur = opens[li], highs[li], lows[li], closes[li]
    b_prev, b_cur = abs(c_prev - o_prev), abs(c_cur - o_cur)
    r_cur = max(h_cur - l_cur, 1e-9)
    gt = last_atr * 0.08
    live_pat = None
    if c_prev < o_prev and c_cur > o_cur and o_cur <= c_prev + gt and c_cur >= o_prev - gt and b_cur >= b_prev * 0.95:
        live_pat = ("BULLISH", "Bull Engulf")
    elif c_prev > o_prev and c_cur < o_cur and o_cur >= c_prev - gt and c_cur <= o_prev + gt and b_cur >= b_prev * 0.95:
        live_pat = ("BEARISH", "Bear Engulf")
    elif (min(o_cur, c_cur) - l_cur) >= max(b_cur * 1.8, r_cur * 0.55) and r_cur >= last_atr * 0.4:
        live_pat = ("BULLISH", "Bull Pinbar")
    elif (h_cur - max(o_cur, c_cur)) >= max(b_cur * 1.8, r_cur * 0.55) and r_cur >= last_atr * 0.4:
        live_pat = ("BEARISH", "Bear Pinbar")

    live_above_trend = (not cfg["use_trend"]) or (closes[li] > trend_arr[li])
    live_below_trend = (not cfg["use_trend"]) or (closes[li] < trend_arr[li])
    live_cu = fast_arr[li - 1] <= slow_arr[li - 1] and fast_arr[li] > slow_arr[li]
    live_cd = fast_arr[li - 1] >= slow_arr[li - 1] and fast_arr[li] < slow_arr[li]
    if live_cu and live_above_trend and rsi_arr[li] > 50:
        live_preview = {"direction": "BUY", "label": "Calon BUY (EMA Cross)", "detail": "Searah EMA 200 — tunggu candle close"}
    elif live_cd and live_below_trend and rsi_arr[li] < 50:
        live_preview = {"direction": "SELL", "label": "Calon SELL (EMA Cross)", "detail": "Searah EMA 200 — tunggu candle close"}
    elif live_pat:
        p_dir, p_lbl = live_pat
        if p_dir == "BULLISH" and live_above_trend and rsi_arr[li] > 48:
            live_preview = {"direction": "BUY", "label": f"Calon BUY ({p_lbl})", "detail": "Searah tren EMA 200 — tunggu close candle"}
        elif p_dir == "BEARISH" and live_below_trend and rsi_arr[li] < 52:
            live_preview = {"direction": "SELL", "label": f"Calon SELL ({p_lbl})", "detail": "Searah tren EMA 200 — tunggu close candle"}

    return {
        "status": "OK", "type": "snapshot", "tv_connected": True,
        "symbol": symbol, "timeframe": timeframe, "digits": digits, "pip_size": pip,
        "server_time_wib": datetime.now(WIB_TZ).strftime("%H:%M:%S WIB"),
        "session": _get_market_session(),
        "live_preview": live_preview,
        "price": {"last": round(closes[-1], digits), "prev_close": round(closes[-2], digits), "open": round(opens[-1], digits), "high": round(highs[-1], digits), "low": round(lows[-1], digits), "change": round(ch, digits), "change_pct": round(chp, 2)},
        "indicators": {"ema_fast": round(fast_arr[-1], digits), "ema_slow": round(slow_arr[-1], digits), "ema_trend": round(trend_arr[-1], digits), "rsi": round(rsi_arr[-1], 2), "atr": round(atr_arr[-1], digits), "adx": round(adx_arr[-1], 1)},
        "params": cfg, "candles": chart_candles,
        "ema_lines": {
            "fast": [{"time": times[i], "value": round(fast_arr[i], digits)} for i in range(off, n)],
            "slow": [{"time": times[i], "value": round(slow_arr[i], digits)} for i in range(off, n)],
            "trend": [{"time": times[i], "value": round(trend_arr[i], digits)} for i in range(off, n)],
        },
        "signals": signals[-30:], "latest_signal": signals[-1] if signals else None,
        "stats": {"total": len(signals), "closed": len(closed_s), "wins": wins, "losses": losses, "win_rate": round(wins / len(closed_s) * 100, 1) if closed_s else 0.0, "profit_factor": round(gw / gl, 2) if gl > 0 else round(gw, 2)},
        "patterns": [p for p in patterns if p["index"] >= off][-25:],
        "structure": structure, "snr": snr, "smc": smc, "checklist": checklist,
    }
