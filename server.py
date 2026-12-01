#!/usr/bin/env python3
"""
server.py
---------
Real-Time TradingView WebSocket Streaming Backend (0ms delay).
Connects persistently to wss://data.tradingview.com/socket.io/websocket
and streams live tick-by-tick OHLCV + SinyalXAUUSD.mq5 + SNR + SMC +
Market Structure + Engulfing analysis to connected browser clients.
"""

from __future__ import annotations

import asyncio
import inspect
import json
import os
import re
import time
from datetime import datetime, timezone, timedelta
from pathlib import Path
from typing import Any, Dict, List, Optional, Set, Tuple

import aiohttp
from aiohttp import web
import websockets

from analysis_engine import run_full_analysis

BASE_DIR = Path(__file__).resolve().parent
STATIC_DIR = BASE_DIR / "static"
WIB_TZ = timezone(timedelta(hours=7))

TV_WS_URL = "wss://data.tradingview.com/socket.io/websocket?from=chart%2F"
TV_HEADERS = {
    "Origin": "https://id.tradingview.com",
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36",
}

TF_MAP = {
    "1m": "1",
    "1": "1",
    "5m": "5",
    "5": "5",
    "15m": "15",
    "15": "15",
    "30m": "30",
    "30": "30",
    "1h": "60",
    "1H": "60",
    "60": "60",
    "4h": "240",
    "4H": "240",
    "240": "240",
    "1D": "1D",
    "D": "1D",
}

SCANNER_TF_MAP = {
    "1": "|1",
    "5": "|5",
    "15": "|15",
    "30": "|30",
    "60": "|60",
    "240": "|240",
    "1D": "",
}


def _tv_pack(func: str, params: list) -> str:
    msg = json.dumps({"m": func, "p": params}, separators=(",", ":"))
    return f"~m~{len(msg)}~m~{msg}"


def _tv_split_frames(raw: str) -> List[str]:
    frames: List[str] = []
    idx = 0
    n = len(raw)
    while idx < n:
        if raw.startswith("~m~", idx):
            idx += 3
            end_len = raw.find("~m~", idx)
            if end_len == -1:
                break
            try:
                length = int(raw[idx:end_len])
            except ValueError:
                break
            start_payload = end_len + 3
            payload = raw[start_payload : start_payload + length]
            frames.append(payload)
            idx = start_payload + length
        else:
            break
    return frames


def _normalize_symbol(symbol: str) -> str:
    s = (symbol or "OANDA:XAUUSD").strip().upper()
    if ":" not in s:
        if s in ("XAUUSD", "XAGUSD", "USOIL", "UKOIL"):
            return f"OANDA:{s}"
        if s.endswith("USDT"):
            return f"BINANCE:{s}"
        return f"FX:{s}"
    return s


def _normalize_tf(tf: str) -> str:
    return TF_MAP.get((tf or "5").strip(), "5")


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
# Persistent Live TradingView Stream per (symbol, timeframe)
# ============================================================================
class TradingViewChannel:
    """Maintains a live, auto-reconnecting TradingView WebSocket for a (symbol, tf) pair."""

    def __init__(self, symbol: str, tf: str):
        self.symbol = symbol
        self.tf = tf
        self.candles_by_ts: Dict[int, Dict[str, Any]] = {}
        self.quote: Dict[str, Any] = {}
        self.clients: Dict[web.WebSocketResponse, Dict[str, Any]] = {}
        self.task: Optional[asyncio.Task] = None
        self.running = False
        self.last_tv_tick_ms: int = 0
        self.last_candle_ts: int = 0
        self.connected_to_tv: bool = False
        self._last_full_broadcast: float = 0.0

    def start(self) -> None:
        if not self.running:
            self.running = True
            self.task = asyncio.create_task(self._run_loop())

    async def stop(self) -> None:
        self.running = False
        if self.task and not self.task.done():
            self.task.cancel()
            try:
                await self.task
            except asyncio.CancelledError:
                pass

    def get_sorted_candles(self) -> List[Dict[str, Any]]:
        if not self.candles_by_ts:
            return []
        keys = sorted(self.candles_by_ts.keys())
        # Keep up to 450 bars in memory
        if len(keys) > 450:
            for old_k in keys[:-450]:
                del self.candles_by_ts[old_k]
            keys = keys[-450:]
        return [self.candles_by_ts[k] for k in keys]

    def build_snapshot_for_client(self, params: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        candles = self.get_sorted_candles()
        if len(candles) < 30:
            return None
        analysis = run_full_analysis(candles, symbol=self.symbol, timeframe=self.tf, params=params)
        if analysis.get("status") != "OK":
            return None
        analysis["type"] = "snapshot"
        analysis["tv_connected"] = self.connected_to_tv
        analysis["quote"] = self.quote
        analysis["server_ts_ms"] = int(time.time() * 1000)
        return analysis

    async def add_client(self, ws: web.WebSocketResponse, params: Dict[str, Any]) -> None:
        self.clients[ws] = dict(params)
        self.start()
        snap = self.build_snapshot_for_client(params)
        if snap:
            await self._safe_send(ws, snap)

    async def remove_client(self, ws: web.WebSocketResponse) -> None:
        self.clients.pop(ws, None)

    async def update_client_params(self, ws: web.WebSocketResponse, params: Dict[str, Any]) -> None:
        self.clients[ws] = dict(params)
        snap = self.build_snapshot_for_client(params)
        if snap:
            await self._safe_send(ws, snap)

    async def _safe_send(self, ws: web.WebSocketResponse, payload: Dict[str, Any]) -> None:
        if ws.closed:
            self.clients.pop(ws, None)
            return
        try:
            await ws.send_json(payload)
        except Exception:
            self.clients.pop(ws, None)

    async def _broadcast_snapshot(self) -> None:
        if not self.clients or len(self.candles_by_ts) < 30:
            return
        self._last_full_broadcast = time.monotonic()
        # Group clients by identical params so we compute analysis once per unique param set
        cache: Dict[str, Dict[str, Any]] = {}
        dead: List[web.WebSocketResponse] = []
        for ws, params in list(self.clients.items()):
            key = json.dumps(params, sort_keys=True)
            if key not in cache:
                snap = self.build_snapshot_for_client(params)
                if snap:
                    cache[key] = snap
            if key in cache:
                try:
                    if ws.closed:
                        dead.append(ws)
                    else:
                        await ws.send_json(cache[key])
                except Exception:
                    dead.append(ws)
        for ws in dead:
            self.clients.pop(ws, None)

    async def _broadcast_tick(self, bar: Dict[str, Any]) -> None:
        if not self.clients:
            return
        payload = {
            "type": "tick",
            "symbol": self.symbol,
            "timeframe": self.tf,
            "tv_connected": self.connected_to_tv,
            "server_ts_ms": int(time.time() * 1000),
            "server_time_wib": datetime.now(WIB_TZ).strftime("%H:%M:%S WIB"),
            "bar": {
                "time": int(bar["timestamp"]),
                "open": bar["open"],
                "high": bar["high"],
                "low": bar["low"],
                "close": bar["close"],
                "volume": bar.get("volume", 0.0),
            },
            "quote": self.quote,
        }
        dead: List[web.WebSocketResponse] = []
        for ws in list(self.clients.keys()):
            try:
                if ws.closed:
                    dead.append(ws)
                else:
                    await ws.send_json(payload)
            except Exception:
                dead.append(ws)
        for ws in dead:
            self.clients.pop(ws, None)

    async def _run_loop(self) -> None:
        # Determine correct header kwarg for installed websockets version
        sig = inspect.signature(websockets.connect)
        header_kwarg = "additional_headers" if "additional_headers" in sig.parameters else "extra_headers"

        while self.running:
            if not self.clients:
                await asyncio.sleep(2.0)
                continue

            try:
                connect_kwargs = {
                    header_kwarg: TV_HEADERS,
                    "ping_interval": 20,
                    "ping_timeout": 20,
                    "max_size": 8 * 1024 * 1024,
                }
                async with websockets.connect(TV_WS_URL, **connect_kwargs) as tv_ws:
                    self.connected_to_tv = True
                    cs = f"cs_{os.urandom(4).hex()}"
                    qs = f"qs_{os.urandom(4).hex()}"
                    sym_json = json.dumps({"symbol": self.symbol, "adjustment": "splits"})

                    init_cmds = (
                        _tv_pack("set_auth_token", ["unauthorized_user_token"])
                        + _tv_pack("chart_create_session", [cs, ""])
                        + _tv_pack("resolve_symbol", [cs, "sds_sym_1", f"={sym_json}"])
                        + _tv_pack("create_series", [cs, "sds_1", "s1", "sds_sym_1", self.tf, 380, ""])
                        + _tv_pack("quote_create_session", [qs])
                        + _tv_pack(
                            "quote_set_fields",
                            [qs, "lp", "ch", "chp", "bid", "ask", "high_price", "low_price", "open_price", "prev_close_price"],
                        )
                        + _tv_pack("quote_add_symbols", [qs, self.symbol])
                    )
                    await tv_ws.send(init_cmds)

                    initial_sent = False
                    async for raw_msg in tv_ws:
                        if not self.running or not self.clients:
                            break
                        if not isinstance(raw_msg, str):
                            continue

                        frames = _tv_split_frames(raw_msg)
                        bars_changed = False
                        new_bar_opened = False
                        quote_updated = False

                        for frame in frames:
                            if frame.startswith("~h~"):
                                # Echo TradingView heartbeat immediately
                                await tv_ws.send(f"~m~{len(frame)}~m~{frame}")
                                continue

                            if not frame.startswith("{"):
                                continue

                            try:
                                obj = json.loads(frame)
                            except json.JSONDecodeError:
                                continue

                            method = obj.get("m")
                            params = obj.get("p") or []

                            if method in ("timescale_update", "du") and len(params) >= 2 and isinstance(params[1], dict):
                                sds = params[1].get("sds_1")
                                if sds and isinstance(sds, dict):
                                    s_list = sds.get("s") or []
                                    for item in s_list:
                                        v = item.get("v")
                                        if not v or len(v) < 5:
                                            continue
                                        ts = int(v[0])
                                        if ts > self.last_candle_ts and self.last_candle_ts > 0:
                                            new_bar_opened = True
                                        if ts > self.last_candle_ts:
                                            self.last_candle_ts = ts
                                        self.candles_by_ts[ts] = {
                                            "timestamp": ts,
                                            "open": float(v[1]),
                                            "high": float(v[2]),
                                            "low": float(v[3]),
                                            "close": float(v[4]),
                                            "volume": float(v[5]) if len(v) > 5 else 0.0,
                                        }
                                        bars_changed = True
                                        self.last_tv_tick_ms = int(time.time() * 1000)

                            elif method == "qsd" and len(params) >= 2 and isinstance(params[1], dict):
                                v = params[1].get("v") or {}
                                if isinstance(v, dict):
                                    for k in ("lp", "ch", "chp", "bid", "ask", "high_price", "low_price", "open_price", "prev_close_price"):
                                        if k in v and v[k] is not None:
                                            self.quote[k] = float(v[k])
                                            quote_updated = True
                                    # Sync live candle close/high/low directly with TradingView's real-time quote tick
                                    if "lp" in v and v["lp"] is not None and self.last_candle_ts in self.candles_by_ts:
                                        lp = float(v["lp"])
                                        live_bar = self.candles_by_ts[self.last_candle_ts]
                                        live_bar["close"] = lp
                                        if lp > live_bar["high"]:
                                            live_bar["high"] = lp
                                        if lp < live_bar["low"]:
                                            live_bar["low"] = lp
                                        self.last_tv_tick_ms = int(time.time() * 1000)

                            elif method == "series_completed":
                                if not initial_sent and len(self.candles_by_ts) >= 30:
                                    initial_sent = True
                                    await self._broadcast_snapshot()

                        if bars_changed or quote_updated:
                            now_mono = time.monotonic()
                            if (not initial_sent and len(self.candles_by_ts) >= 30) or new_bar_opened:
                                initial_sent = True
                                await self._broadcast_snapshot()
                            elif self.last_candle_ts in self.candles_by_ts:
                                # Instant 0ms tick push to chart & live ticker
                                await self._broadcast_tick(self.candles_by_ts[self.last_candle_ts])
                                # Periodic full analysis refresh every 4 seconds for live indicators/SNR/SMC
                                if now_mono - self._last_full_broadcast >= 4.0:
                                    await self._broadcast_snapshot()

            except asyncio.CancelledError:
                break
            except Exception as exc:
                self.connected_to_tv = False
                print(f"[TV Stream {self.symbol} {self.tf}] Reconnecting after error: {exc}")
                await asyncio.sleep(2.0)

        self.connected_to_tv = False


class StreamHub:
    def __init__(self) -> None:
        self.channels: Dict[Tuple[str, str], TradingViewChannel] = {}

    def get_channel(self, symbol: str, tf: str) -> TradingViewChannel:
        key = (symbol, tf)
        if key not in self.channels:
            self.channels[key] = TradingViewChannel(symbol, tf)
        return self.channels[key]

    async def shutdown(self) -> None:
        for ch in list(self.channels.values()):
            await ch.stop()


hub = StreamHub()


# ============================================================================
# HTTP & WebSocket Handlers
# ============================================================================
async def handle_index(request: web.Request) -> web.FileResponse:
    return web.FileResponse(STATIC_DIR / "index.html")


async def handle_ws(request: web.Request) -> web.WebSocketResponse:
    ws = web.WebSocketResponse(heartbeat=25)
    await ws.prepare(request)

    symbol = _normalize_symbol(request.query.get("symbol", "OANDA:XAUUSD"))
    tf = _normalize_tf(request.query.get("tf", "5"))
    params: Dict[str, Any] = {}

    channel = hub.get_channel(symbol, tf)
    await channel.add_client(ws, params)

    try:
        async for msg in ws:
            if msg.type == aiohttp.WSMsgType.TEXT:
                try:
                    data = json.loads(msg.data)
                except json.JSONDecodeError:
                    continue
                msg_type = data.get("type")
                if msg_type == "switch":
                    new_sym = _normalize_symbol(data.get("symbol", symbol))
                    new_tf = _normalize_tf(data.get("tf", tf))
                    if isinstance(data.get("params"), dict):
                        params = data["params"]
                    if (new_sym, new_tf) != (symbol, tf):
                        await channel.remove_client(ws)
                        symbol, tf = new_sym, new_tf
                        channel = hub.get_channel(symbol, tf)
                        await channel.add_client(ws, params)
                    else:
                        await channel.update_client_params(ws, params)
                elif msg_type == "update_params":
                    if isinstance(data.get("params"), dict):
                        params = data["params"]
                        await channel.update_client_params(ws, params)
            elif msg.type == aiohttp.WSMsgType.ERROR:
                break
    finally:
        await channel.remove_client(ws)

    return ws


async def handle_tv_rating(request: web.Request) -> web.Response:
    """Fetches official TradingView Technical Analysis rating from scanner.tradingview.com."""
    symbol = _normalize_symbol(request.query.get("symbol", "OANDA:XAUUSD"))
    tf = _normalize_tf(request.query.get("tf", "5"))
    suffix = SCANNER_TF_MAP.get(tf, "|5")

    base_cols = [
        "Recommend.All",
        "Recommend.MA",
        "Recommend.Other",
        "RSI",
        "ADX",
        "MACD.macd",
        "MACD.signal",
        "Pivot.M.Classic.Middle",
        "Pivot.M.Classic.R1",
        "Pivot.M.Classic.S1",
    ]
    cols = [f"{c}{suffix}" for c in base_cols]

    primary = _detect_screener(symbol)
    screeners = [primary] + [s for s in ("cfd", "forex", "crypto", "indonesia", "america", "global") if s != primary]

    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=7)) as session:
        for scr in screeners:
            url = f"https://scanner.tradingview.com/{scr}/scan"
            payload = {"symbols": {"tickers": [symbol], "query": {"types": []}}, "columns": cols}
            try:
                async with session.post(
                    url,
                    json=payload,
                    headers={
                        "Origin": "https://id.tradingview.com",
                        "Referer": "https://id.tradingview.com/",
                        "User-Agent": TV_HEADERS["User-Agent"],
                    },
                ) as resp:
                    if resp.status != 200:
                        continue
                    data = await resp.json()
                    rows = data.get("data") or []
                    if rows and rows[0].get("d"):
                        raw = dict(zip(base_cols, rows[0]["d"]))
                        return web.json_response(
                            {
                                "status": "OK",
                                "symbol": symbol,
                                "tf": tf,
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
                        )
            except Exception:
                continue

    return web.json_response({"status": "ERROR", "symbol": symbol, "overall": "NEUTRAL", "overall_score": 0.0})


async def handle_health(request: web.Request) -> web.Response:
    return web.json_response({"status": "ok", "active_channels": len(hub.channels)})


async def handle_manifest(request: web.Request) -> web.FileResponse:
    return web.FileResponse(STATIC_DIR / "manifest.json")


async def on_shutdown(app: web.Application) -> None:
    await hub.shutdown()


def create_app() -> web.Application:
    app = web.Application()
    app.router.add_get("/", handle_index)
    app.router.add_get("/health", handle_health)
    app.router.add_get("/manifest.json", handle_manifest)
    app.router.add_get("/ws", handle_ws)
    app.router.add_get("/api/tv-rating", handle_tv_rating)
    app.router.add_static("/static/", path=STATIC_DIR, name="static")
    app.on_shutdown.append(on_shutdown)
    return app


if __name__ == "__main__":
    host = os.environ.get("HOST", "0.0.0.0")
    port = int(os.environ.get("PORT", "8080"))
    print("=" * 64)
    print("  XAUUSD PRO SIGNAL TERMINAL - REAL-TIME TRADINGVIEW STREAM")
    print(f"  Server running on http://{host}:{port}")
    print("=" * 64)
    web.run_app(create_app(), host=host, port=port, print=None)
