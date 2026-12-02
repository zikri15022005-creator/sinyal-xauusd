"""
server.py
---------
Zero-dependency Pure-Python WSGI Application for Vercel (CLI 68+) & Any Python Host.
Exposes standard WSGI `app(environ, start_response)` entrypoint.
Serves:
- GET /                 -> static/index.html
- GET /manifest.json    -> static/manifest.json
- GET /static/<file>    -> static assets (CSS, JS, JSON)
- GET /api/snapshot     -> Live TradingView OHLCV + MQ5 + SNR + SMC + Market Structure + Engulfing
- GET /api/tv-rating    -> Official TradingView Technical Rating
- GET /health           -> Health check JSON
"""

from __future__ import annotations

import json
import mimetypes
import os
import time
from pathlib import Path
from urllib.parse import parse_qs

from pure_engine import (
    fetch_tv_candles_sync,
    fetch_tv_rating_sync,
    normalize_symbol,
    normalize_tf,
    run_full_analysis_pure,
)

try:
    from ui_assets import ASSETS as EMBEDDED_ASSETS
except ImportError:
    EMBEDDED_ASSETS = {}

BASE_DIR = Path(__file__).resolve().parent
STATIC_DIR = BASE_DIR / "static"


def _parse_bool(val: str | None, default: bool) -> bool:
    if val is None:
        return default
    return str(val).lower() in ("1", "true", "yes", "on")


def _json_response(start_response, payload: dict, status: str = "200 OK"):
    body = json.dumps(payload).encode("utf-8")
    headers = [
        ("Content-Type", "application/json; charset=utf-8"),
        ("Cache-Control", "no-store, max-age=0"),
        ("Access-Control-Allow-Origin", "*"),
        ("Content-Length", str(len(body))),
    ]
    start_response(status, headers)
    return [body]


def _file_response(start_response, filepath: Path, asset_key: str | None = None):
    key = asset_key or filepath.name
    if filepath.is_file():
        data = filepath.read_bytes()
    elif key in EMBEDDED_ASSETS:
        val = EMBEDDED_ASSETS[key]
        data = val if isinstance(val, bytes) else val.encode("utf-8")
    else:
        return _json_response(start_response, {"error": "Not found"}, "404 Not Found")

    ctype, _ = mimetypes.guess_type(str(filepath))
    if filepath.suffix == ".js":
        ctype = "application/javascript; charset=utf-8"
    elif filepath.suffix == ".css":
        ctype = "text/css; charset=utf-8"
    elif filepath.suffix == ".html":
        ctype = "text/html; charset=utf-8"
    elif filepath.suffix == ".json":
        ctype = "application/json; charset=utf-8"
    elif filepath.suffix == ".svg":
        ctype = "image/svg+xml"
    elif filepath.suffix == ".png":
        ctype = "image/png"
    elif not ctype:
        ctype = "application/octet-stream"

    headers = [
        ("Content-Type", ctype),
        ("Content-Length", str(len(data))),
        ("Cache-Control", "public, max-age=60" if filepath.suffix != ".html" else "no-cache"),
    ]
    start_response("200 OK", headers)
    return [data]


def app(environ, start_response):
    path = environ.get("PATH_INFO", "/") or "/"
    query = parse_qs(environ.get("QUERY_STRING", ""))

    def get1(key: str, default=None):
        arr = query.get(key)
        return arr[0] if arr else default

    if path == "/" or path == "/index.html":
        return _file_response(start_response, STATIC_DIR / "index.html", "index.html")

    if path == "/manifest.json":
        return _file_response(start_response, STATIC_DIR / "manifest.json", "manifest.json")

    if path == "/icon.svg":
        return _file_response(start_response, STATIC_DIR / "icon.svg", "icon.svg")

    if path == "/apple-touch-icon.png":
        return _file_response(start_response, STATIC_DIR / "apple-touch-icon.png", "apple-touch-icon.png")

    if path.startswith("/static/"):
        rel = path[len("/static/"):].lstrip("/")
        if rel in EMBEDDED_ASSETS:
            return _file_response(start_response, STATIC_DIR / rel, rel)
        target = (STATIC_DIR / rel).resolve()
        if str(target).startswith(str(STATIC_DIR.resolve())):
            return _file_response(start_response, target, rel)
        return _json_response(start_response, {"error": "Forbidden"}, "403 Forbidden")

    if path == "/health":
        return _json_response(start_response, {"status": "ok", "mode": "vercel-wsgi"})

    if path == "/api/tv-rating":
        symbol = get1("symbol", "OANDA:XAUUSD")
        tf = get1("tf", "5")
        return _json_response(start_response, fetch_tv_rating_sync(symbol=symbol, tf=tf))

    if path == "/api/snapshot":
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
            "signal_mode": get1("signal_mode", "pro"),
        }
        try:
            candles, quote = fetch_tv_candles_sync(symbol=symbol, timeframe=tf, num_bars=320)
            result = run_full_analysis_pure(candles, symbol=symbol, timeframe=tf, params=params)
            result["quote"] = quote
            result["server_ts_ms"] = int(time.time() * 1000)
            return _json_response(start_response, result)
        except Exception as exc:
            return _json_response(start_response, {"status": "ERROR", "message": str(exc)}, "500 Internal Server Error")

    return _json_response(start_response, {"error": "Not found", "path": path}, "404 Not Found")


if __name__ == "__main__":
    from wsgiref.simple_server import make_server
    host = os.environ.get("HOST", "0.0.0.0")
    port = int(os.environ.get("PORT", "8080"))
    print(f"XAUUSD Pro WSGI server running on http://{host}:{port}")
    make_server(host, port, app).serve_forever()
