#!/usr/bin/env python3
"""
Coinalyze PumpGlass Élite Scanner Bot
Filtros de alta convicción (short squeeze):

  OI (USD)        > 10_000_000
  OI Change 24h   > +15%
  Funding Rate    < -0.005%
  Price Change 24h entre -15% y +40%
  Long/Short Ratio < 1.0

Orden: Funding más negativo → OI Change más alto.
Envía señales a Telegram. API Coinalyze gratis (key requerida).
Diseñado para Railway.
"""

from __future__ import annotations

import asyncio
import logging
import os
import time
from collections import deque
from datetime import datetime, timezone
from typing import Any, Deque, Dict, List, Optional, Tuple

import aiohttp
from dotenv import load_dotenv
from telegram import Bot
from telegram.constants import ParseMode
from telegram.error import BadRequest, RetryAfter

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
# Evita que httpx/telegram impriman la URL con el token del bot en los logs
for _noisy in ("httpx", "httpcore", "telegram", "aiohttp"):
    logging.getLogger(_noisy).setLevel(logging.WARNING)
logger = logging.getLogger("coinalyze-squeeze")

# ================== CONFIG ==================
def env_float(k: str, d: float) -> float:
    try:
        return float(os.getenv(k, d))
    except (TypeError, ValueError):
        return d


def env_int(k: str, d: int) -> int:
    try:
        return int(os.getenv(k, d))
    except (TypeError, ValueError):
        return d


def env_bool(k: str, d: bool) -> bool:
    v = os.getenv(k)
    if v is None:
        return d
    return v.strip().lower() in ("1", "true", "yes", "on")


TELEGRAM_TOKEN = os.getenv("TELEGRAM_TOKEN", "").strip()
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "").strip()
COINALYZE_API_KEY = os.getenv("COINALYZE_API_KEY", "").strip()

# Filtros PumpGlass Élite (exactos del checklist)
MIN_OI_USD = env_float("MIN_OI_USD", 10_000_000)
MIN_OI_CHANGE_24H = env_float("MIN_OI_CHANGE_24H", 15.0)
MAX_FUNDING = env_float("MAX_FUNDING", -0.005)  # % ; funding < -0.005
MIN_PRICE_CHANGE_24H = env_float("MIN_PRICE_CHANGE_24H", -15.0)
MAX_PRICE_CHANGE_24H = env_float("MAX_PRICE_CHANGE_24H", 40.0)
MAX_LONG_SHORT_RATIO = env_float("MAX_LONG_SHORT_RATIO", 1.0)

SCAN_INTERVAL_SECONDS = env_int("SCAN_INTERVAL_SECONDS", 180)
COOLDOWN_MINUTES = env_int("COOLDOWN_MINUTES", 60)
EXCHANGE_FILTER = os.getenv("EXCHANGE_FILTER", "A").strip()  # A = Binance en Coinalyze
MAX_SYMBOLS_SCAN = env_int("MAX_SYMBOLS_SCAN", 120)  # símbolos por ciclo (se rota por todo el universo)
# Coinalyze: 40 llamadas/min por API key y CADA SÍMBOLO de una petición cuenta como 1 llamada.
API_CALLS_PER_MIN = max(3, env_int("API_CALLS_PER_MIN", 36))  # margen bajo el límite de 40
BATCH_SIZE = max(1, min(20, API_CALLS_PER_MIN // 3))  # 3 lotes/min aprovechan todo el presupuesto

COINALYZE_BASE = "https://api.coinalyze.net/v1"

# State
_alerted: Dict[str, float] = {}  # symbol -> last alert ts


# ================== HTTP ==================
# Limitador de ventana deslizante: (instante, llamadas consumidas)
_call_log: Deque[Tuple[float, int]] = deque()


async def throttle(weight: int) -> None:
    """Espera hasta que haya cupo. Cada símbolo de una petición consume 1 de las 40 llamadas/min."""
    weight = max(1, min(weight, API_CALLS_PER_MIN))
    while True:
        now = time.monotonic()
        while _call_log and now - _call_log[0][0] >= 61.0:
            _call_log.popleft()
        used = sum(w for _, w in _call_log)
        if used + weight <= API_CALLS_PER_MIN:
            _call_log.append((now, weight))
            return
        await asyncio.sleep(max(61.0 - (now - _call_log[0][0]), 0.5))


async def cg_get(
    session: aiohttp.ClientSession,
    path: str,
    params: Optional[Dict[str, Any]] = None,
) -> Any:
    params = dict(params or {})
    params["api_key"] = COINALYZE_API_KEY
    url = f"{COINALYZE_BASE}{path}"
    symbols_param = params.get("symbols")
    weight = len(str(symbols_param).split(",")) if symbols_param else 1
    for attempt in range(5):
        await throttle(weight)
        async with session.get(url, params=params, timeout=aiohttp.ClientTimeout(total=20)) as resp:
            if resp.status == 429:
                # Retry-After puede venir como decimal (ej. "52.286")
                try:
                    retry = float(resp.headers.get("Retry-After", "15"))
                except (TypeError, ValueError):
                    retry = 15.0
                retry = min(max(retry, 1.0), 90.0) + 0.5
                logger.warning(
                    f"Rate limit 429 en {path} (peso {weight}), sleep {retry:.1f}s (intento {attempt + 1}/5)"
                )
                await asyncio.sleep(retry)
                continue
            if resp.status != 200:
                text = await resp.text()
                raise RuntimeError(f"Coinalyze {path} HTTP {resp.status}: {text[:200]}")
            return await resp.json()
    raise RuntimeError(f"Coinalyze {path}: rate limit persistente tras 5 intentos")


def chunks(lst: List[str], n: int) -> List[List[str]]:
    return [lst[i : i + n] for i in range(0, len(lst), n)]


# ================== DATA ==================
async def load_binance_perp_symbols(session: aiohttp.ClientSession) -> List[Dict[str, Any]]:
    """Carga mercados futuros perpetuos USDT de Binance (código exchange A en Coinalyze)."""
    markets = await cg_get(session, "/future-markets")
    out = []
    for m in markets:
        if not m.get("is_perpetual"):
            continue
        if m.get("quote_asset") not in ("USDT", "USD"):
            continue
        # Prefer Binance: exchange code often ends with .A or exchange name BINANCE
        exch = (m.get("exchange") or "").upper()
        sym = m.get("symbol") or ""
        if EXCHANGE_FILTER:
            # Coinalyze symbols like BTCUSDT_PERP.A  (A = Binance)
            if not sym.endswith(f".{EXCHANGE_FILTER}") and EXCHANGE_FILTER not in exch:
                if EXCHANGE_FILTER == "A" and "BINANCE" not in exch and not sym.endswith(".A"):
                    continue
        out.append(m)
    # Deduplicate by base asset preferring .A
    by_base: Dict[str, Dict] = {}
    for m in out:
        base = (m.get("base_asset") or "").upper()
        if not base:
            continue
        prev = by_base.get(base)
        if prev is None or str(m.get("symbol", "")).endswith(".A"):
            by_base[base] = m
    symbols = list(by_base.values())
    symbols.sort(key=lambda x: x.get("base_asset") or "")
    logger.info(f"Mercados perp cargados: {len(symbols)}")
    return symbols


async def fetch_current_map(
    session: aiohttp.ClientSession,
    path: str,
    symbols: List[str],
    extra: Optional[Dict] = None,
) -> Dict[str, float]:
    """Batch current values → {symbol: value}."""
    result: Dict[str, float] = {}
    for batch in chunks(symbols, BATCH_SIZE):
        params = {"symbols": ",".join(batch)}
        if extra:
            params.update(extra)
        try:
            data = await cg_get(session, path, params)
            for row in data or []:
                sym = row.get("symbol")
                val = row.get("value")
                if sym is not None and val is not None:
                    try:
                        result[sym] = float(val)
                    except (TypeError, ValueError):
                        pass
        except Exception as e:
            logger.warning(f"{path} batch error: {e}")
    return result


async def fetch_oi_change_24h(
    session: aiohttp.ClientSession, symbols: List[str]
) -> Dict[str, float]:
    """OI % change 24h using history daily or 1hour."""
    now = int(time.time())
    from_ts = now - 48 * 3600
    result: Dict[str, float] = {}
    for batch in chunks(symbols, BATCH_SIZE):
        params = {
            "symbols": ",".join(batch),
            "interval": "1hour",
            "from": from_ts,
            "to": now,
            "convert_to_usd": "true",
        }
        try:
            data = await cg_get(session, "/open-interest-history", params)
            for row in data or []:
                sym = row.get("symbol")
                hist = row.get("history") or []
                if not sym or len(hist) < 2:
                    continue
                # find point ~24h ago and latest
                latest = hist[-1]
                target_t = latest["t"] - 24 * 3600
                past = hist[0]
                for h in hist:
                    if h["t"] <= target_t:
                        past = h
                    else:
                        break
                c0 = float(past.get("c") or past.get("o") or 0)
                c1 = float(latest.get("c") or 0)
                if c0 > 0:
                    result[sym] = (c1 - c0) / c0 * 100.0
        except Exception as e:
            logger.warning(f"OI history batch error: {e}")
    return result


async def fetch_price_change_24h(
    session: aiohttp.ClientSession, symbols: List[str]
) -> Dict[str, Tuple[float, float]]:
    """Returns {symbol: (price_now, change_pct_24h)}."""
    now = int(time.time())
    from_ts = now - 48 * 3600
    result: Dict[str, Tuple[float, float]] = {}
    for batch in chunks(symbols, BATCH_SIZE):
        params = {
            "symbols": ",".join(batch),
            "interval": "1hour",
            "from": from_ts,
            "to": now,
        }
        try:
            data = await cg_get(session, "/ohlcv-history", params)
            for row in data or []:
                sym = row.get("symbol")
                hist = row.get("history") or []
                if not sym or len(hist) < 2:
                    continue
                latest = hist[-1]
                target_t = latest["t"] - 24 * 3600
                past = hist[0]
                for h in hist:
                    if h["t"] <= target_t:
                        past = h
                    else:
                        break
                p0 = float(past.get("c") or 0)
                p1 = float(latest.get("c") or 0)
                if p0 > 0:
                    result[sym] = (p1, (p1 - p0) / p0 * 100.0)
        except Exception as e:
            logger.warning(f"OHLCV batch error: {e}")
    return result


async def fetch_lsr(
    session: aiohttp.ClientSession, symbols: List[str]
) -> Dict[str, float]:
    """Latest long/short ratio."""
    now = int(time.time())
    from_ts = now - 6 * 3600
    result: Dict[str, float] = {}
    for batch in chunks(symbols, BATCH_SIZE):
        params = {
            "symbols": ",".join(batch),
            "interval": "1hour",
            "from": from_ts,
            "to": now,
        }
        try:
            data = await cg_get(session, "/long-short-ratio-history", params)
            for row in data or []:
                sym = row.get("symbol")
                hist = row.get("history") or []
                if not sym or not hist:
                    continue
                last = hist[-1]
                # r = long/short ratio
                r = last.get("r")
                if r is not None:
                    try:
                        result[sym] = float(r)
                    except (TypeError, ValueError):
                        pass
        except Exception as e:
            logger.warning(f"LSR batch error: {e}")
    return result


# ================== SCAN ==================
def passes_filters(
    oi_usd: float,
    oi_chg: float,
    funding: float,
    price_chg: float,
    lsr: Optional[float],
) -> bool:
    if oi_usd < MIN_OI_USD:
        return False
    if oi_chg < MIN_OI_CHANGE_24H:
        return False
    # Funding en Coinalyze suele venir como fracción o %; normalizamos
    fr = funding
    # Si viene como 0.0001 → 0.01%; si viene como -0.01 ya es %
    if abs(fr) < 0.001:
        fr = fr * 100.0
    if fr >= MAX_FUNDING:  # queremos funding MÁS negativo que MAX_FUNDING
        return False
    if price_chg < MIN_PRICE_CHANGE_24H or price_chg > MAX_PRICE_CHANGE_24H:
        return False
    if lsr is not None and lsr >= MAX_LONG_SHORT_RATIO:
        return False
    return True


def score_setup(
    oi_chg: float,
    funding: float,
    price_chg: float,
    lsr: Optional[float],
) -> float:
    """Score 0-100: prioriza funding muy negativo + OI fuerte + LSR bajo."""
    fr = funding
    if abs(fr) < 0.001:
        fr = fr * 100.0
    s = 0.0
    # Funding (más negativo = mejor)
    s += min(40.0, max(0.0, -fr * 800))  # -0.05% → 40 pts
    # OI change
    s += min(30.0, max(0.0, (oi_chg - 15) * 1.2))
    # LSR
    if lsr is not None:
        s += min(20.0, max(0.0, (1.0 - lsr) * 40))
    # Precio en zona ideal 0-15%
    if 0 <= price_chg <= 15:
        s += 10.0
    elif -5 <= price_chg < 0:
        s += 5.0
    return min(100.0, s)


def _fr_pct(fr: float) -> float:
    """Normaliza funding a % (misma heurística que passes_filters)."""
    return fr * 100.0 if abs(fr) < 0.001 else fr


_scan_offset = 0  # posición en el universo de símbolos; rota entre ciclos


async def scan_once(session: aiohttp.ClientSession) -> List[Dict[str, Any]]:
    """Un ciclo de escaneo. Filtra por etapas (de más a menos selectivo) para gastar pocas llamadas."""
    global _scan_offset
    markets = await load_binance_perp_symbols(session)
    total = len(markets)
    if total == 0:
        return []
    n = min(max(MAX_SYMBOLS_SCAN, 1), total)
    start = _scan_offset % total
    chosen = [markets[(start + i) % total] for i in range(n)]
    _scan_offset = (start + n) % total
    symbols = [m["symbol"] for m in chosen]
    base_map = {m["symbol"]: (m.get("base_asset") or m["symbol"]) for m in chosen}

    logger.info(f"Scaneando {n} de {total} símbolos (desde la posición {start})...")

    # 1) Funding: el filtro más selectivo. Ya no se pide predicted-funding para todos.
    fr_map = await fetch_current_map(session, "/funding-rate", symbols)
    neg = [
        s for s in symbols
        if fr_map.get(s) is not None and _fr_pct(fr_map[s]) < MAX_FUNDING and not in_cooldown(s)
    ]
    logger.info(f"Filtro funding < {MAX_FUNDING}%: {len(neg)} de {len(fr_map)} con dato")
    if not neg:
        return []

    # 2) Open Interest solo para los que pasaron funding
    oi_map = await fetch_current_map(session, "/open-interest", neg, {"convert_to_usd": "true"})
    candidates = [s for s in neg if oi_map.get(s, 0) >= MIN_OI_USD]
    logger.info(f"Filtro OI > ${MIN_OI_USD / 1e6:.0f}M: {len(candidates)} candidatos")
    if not candidates:
        return []

    # 3) Históricos, uno a uno, reduciendo la lista tras cada filtro
    oi_chg_map = await fetch_oi_change_24h(session, candidates)
    candidates = [s for s in candidates if oi_chg_map.get(s, float("-inf")) >= MIN_OI_CHANGE_24H]
    logger.info(f"Filtro OI Δ24h > +{MIN_OI_CHANGE_24H:.0f}%: {len(candidates)}")
    if not candidates:
        return []

    price_map = await fetch_price_change_24h(session, candidates)
    candidates = [
        s for s in candidates
        if s in price_map and MIN_PRICE_CHANGE_24H <= price_map[s][1] <= MAX_PRICE_CHANGE_24H
    ]
    logger.info(f"Filtro precio 24h: {len(candidates)}")
    if not candidates:
        return []

    lsr_map = await fetch_lsr(session, candidates)

    hits: List[Dict[str, Any]] = []
    for sym in candidates:
        oi = oi_map.get(sym, 0)
        oi_chg = oi_chg_map.get(sym)
        fr = fr_map.get(sym)
        price_info = price_map.get(sym)
        lsr = lsr_map.get(sym)
        if oi_chg is None or fr is None or price_info is None:
            continue
        price, price_chg = price_info
        if not passes_filters(oi, oi_chg, fr, price_chg, lsr):
            continue
        hits.append(
            {
                "symbol": sym,
                "base": base_map.get(sym, sym),
                "price": price,
                "price_chg_24h": price_chg,
                "oi_usd": oi,
                "oi_chg_24h": oi_chg,
                "funding": _fr_pct(fr),
                "predicted_funding": None,
                "lsr": lsr,
                "score": score_setup(oi_chg, fr, price_chg, lsr),
            }
        )

    # 4) Predicted funding solo para los que han pasado todos los filtros
    if hits:
        pfr_map = await fetch_current_map(
            session, "/predicted-funding-rate", [h["symbol"] for h in hits]
        )
        for h in hits:
            pfr = pfr_map.get(h["symbol"])
            h["predicted_funding"] = _fr_pct(pfr) if pfr is not None else None

    # Orden: funding más negativo, luego OI change
    hits.sort(key=lambda x: (x["funding"], -x["oi_chg_24h"]))
    return hits


# ================== TELEGRAM ==================
async def send_message(bot: Bot, text: str) -> None:
    try:
        await bot.send_message(
            chat_id=TELEGRAM_CHAT_ID,
            text=text,
            parse_mode=ParseMode.MARKDOWN,
            disable_web_page_preview=True,
        )
    except RetryAfter as e:
        await asyncio.sleep(e.retry_after + 1)
        await bot.send_message(
            chat_id=TELEGRAM_CHAT_ID,
            text=text,
            parse_mode=ParseMode.MARKDOWN,
            disable_web_page_preview=True,
        )
    except BadRequest:
        # fallback plain
        await bot.send_message(chat_id=TELEGRAM_CHAT_ID, text=text)


def format_alert(h: Dict[str, Any]) -> str:
    lsr_s = f"{h['lsr']:.2f}" if h.get("lsr") is not None else "n/a"
    pfr_s = f"{h['predicted_funding']:+.4f}%" if h.get("predicted_funding") is not None else "n/a"
    oi_m = h["oi_usd"] / 1e6
    return (
        f"🔥 *SHORT SQUEEZE SETUP* — `{h['base']}`\n"
        f"Score: `{h['score']:.0f}/100`\n\n"
        f"*Precio:* `${h['price']:.6g}`  ({h['price_chg_24h']:+.1f}% 24h)\n"
        f"*OI:* `${oi_m:.1f}M`  (*OI Δ 24h:* `{h['oi_chg_24h']:+.1f}%`)\n"
        f"*Funding:* `{h['funding']:+.4f}%`  (pred: `{pfr_s}`)\n"
        f"*Long/Short Ratio:* `{lsr_s}`\n\n"
        f"✅ OI > $10M + OI↑ + Funding negativo + L/S < 1\n"
        f"→ Combustible de squeeze (shorts atrapados)\n"
        f"_Fuente: Coinalyze · {datetime.now(timezone.utc).strftime('%H:%M')} UTC_"
    )


def in_cooldown(symbol: str) -> bool:
    last = _alerted.get(symbol)
    if last is None:
        return False
    return (time.time() - last) < COOLDOWN_MINUTES * 60


# ================== MAIN ==================
async def main() -> None:
    if not TELEGRAM_TOKEN or not TELEGRAM_CHAT_ID:
        raise SystemExit("Falta TELEGRAM_TOKEN o TELEGRAM_CHAT_ID")
    if not COINALYZE_API_KEY:
        raise SystemExit(
            "Falta COINALYZE_API_KEY. Consíguela gratis en https://coinalyze.net/account/api-key/"
        )

    bot = Bot(token=TELEGRAM_TOKEN)
    logger.info("Starting Coinalyze PumpGlass Élite Scanner...")
    await send_message(
        bot,
        "🤖 *Coinalyze Squeeze Bot* iniciado\n\n"
        f"Filtros:\n"
        f"• OI > `${MIN_OI_USD/1e6:.0f}M`\n"
        f"• OI Δ 24h > `+{MIN_OI_CHANGE_24H:.0f}%`\n"
        f"• Funding < `{MAX_FUNDING}%`\n"
        f"• Price 24h: `{MIN_PRICE_CHANGE_24H:.0f}%` → `{MAX_PRICE_CHANGE_24H:.0f}%`\n"
        f"• L/S Ratio < `{MAX_LONG_SHORT_RATIO}`\n"
        f"Ciclos de {MAX_SYMBOLS_SCAN} símbolos · pausa {SCAN_INTERVAL_SECONDS}s · API máx {API_CALLS_PER_MIN} llamadas/min",
    )

    async with aiohttp.ClientSession() as session:
        while True:
            try:
                hits = await scan_once(session)
                logger.info(f"Setups encontrados: {len(hits)}")
                for h in hits:
                    if in_cooldown(h["symbol"]):
                        continue
                    await send_message(bot, format_alert(h))
                    _alerted[h["symbol"]] = time.time()
                    await asyncio.sleep(1.2)
            except Exception as e:
                logger.exception(f"Scan error: {e}")
            await asyncio.sleep(SCAN_INTERVAL_SECONDS)


if __name__ == "__main__":
    asyncio.run(main())
