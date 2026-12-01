import json
import os
import sys
import time
from http.server import BaseHTTPRequestHandler
from urllib.parse import urlparse, parse_qs

# Ensure repo root is importable on Vercel
ROOT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT_DIR not in sys.path:
    sys.path.insert(0, ROOT_DIR)

from pure_engine import fetch_tv_candles_sync, run_full_analysis_pure, normalize_symbol, normalize_tf


def _parse_bool(val: str, default: bool) -> bool:
    if val is None:
        return default
    return str(val).lower() in ("1", "true", "yes", "on")


class handler(BaseHTTPRequestHandler):
    def do_GET(self):
        parsed = urlparse(self.path)
        q = parse_qs(parsed.query)

        def get1(key, default=None):
            arr = q.get(key)
            return arr[0] if arr else default

        symbol = normalize_symbol(get1("symbol", "OANDA:XAUUSD"))
        tf = normalize_tf(get1("tf", "5"))
        params = {
            "fast_ema": int(get1("fast_ema", 9)),
            "slow_ema": int(get1("slow_ema", 21)),
            "trend_ema": int(get1("trend_ema", 200)),
            "rsi_period": int(get1("rsi_period", 14)),
            "atr_period": int(get1("atr_period", 14)),
            "sl_mult": float(get1("sl_mult", 1.5)),
            "rr_ratio": float(get1("rr_ratio", 2.0)),
            "use_trend": _parse_bool(get1("use_trend"), True),
            "use_rsi": _parse_bool(get1("use_rsi"), True),
            "require_engulfing": _parse_bool(get1("require_engulfing"), False),
            "require_smc_bias": _parse_bool(get1("require_smc_bias"), False),
        }

        try:
            candles, quote = fetch_tv_candles_sync(symbol=symbol, timeframe=tf, num_bars=320)
            result = run_full_analysis_pure(candles, symbol=symbol, timeframe=tf, params=params)
            result["quote"] = quote
            result["server_ts_ms"] = int(time.time() * 1000)
            status_code = 200
        except Exception as exc:
            result = {"status": "ERROR", "message": str(exc)}
            status_code = 500

        body = json.dumps(result).encode("utf-8")
        self.send_response(status_code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Cache-Control", "no-store, max-age=0")
        self.send_header("Access-Control-Allow-Origin", "*")
        self.end_headers()
        self.wfile.write(body)
