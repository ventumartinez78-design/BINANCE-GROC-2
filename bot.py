"""
Escáner personal de señales en Binance → Telegram.
NO ejecuta órdenes ni opera por ti: solo envía señales; tú las abres a mano
(cada alerta lleva un botón que abre el par directamente en Binance).

Señales:
- Volumen de FUTUROS perpetuos USDT-M (en TIEMPO REAL, sin esperar a que cierre la vela)
- Long/Short Ratio de los top N futuros
- Fear & Greed Index (extremos + contexto en las alertas de volumen)

Velocidad:
- Volumen: se evalúa en cada actualización de la vela abierta (~cada 2 s)
- Telegram: las señales de volumen se envían AL INSTANTE (sin cola), con conexión
  caliente (keep-alive + ping periódico). El resto de avisos usan una cola con prioridad.
- orjson + uvloop si están instalados (opcionales)
"""
import asyncio
import collections
import itertools
import json
import logging
import os
import sys
import time
from datetime import datetime, timezone

import httpx
import websockets

try:
    from zoneinfo import ZoneInfo

    TZ = ZoneInfo(os.environ.get("TZ_NAME", "Europe/Madrid"))
except Exception:  # sin base de datos de zonas horarias → UTC
    TZ = timezone.utc


def hhmmss(ts):
    return datetime.fromtimestamp(ts, TZ).strftime("%H:%M:%S")


try:
    import orjson

    loads = orjson.loads
    dumps = orjson.dumps
except ImportError:  # pragma: no cover
    loads = json.loads

    def dumps(o):
        return json.dumps(o).encode()

# ─── Configuración base ───────────────────────────────────────────────────────
TELEGRAM_TOKEN = os.environ["TELEGRAM_TOKEN"]
CHAT_ID = os.environ["TELEGRAM_CHAT_ID"]
TG_WORKERS = int(os.environ.get("TG_WORKERS", "4"))
TG_TIMEOUT = float(os.environ.get("TG_TIMEOUT", "6"))
TG_RETRIES = int(os.environ.get("TG_RETRIES", "3"))

QUOTE = os.environ.get("QUOTE_ASSET", "USDT")
INTERVAL = os.environ.get("INTERVAL", "1m")
WINDOW = int(os.environ.get("WINDOW", "20"))
VOL_RATIO = float(os.environ.get("VOL_RATIO", "5"))
MIN_MOVE = float(os.environ.get("MIN_MOVE", "0.02"))
MIN_QUOTE_VOL = float(os.environ.get("MIN_QUOTE_VOL", "150000"))
COOLDOWN = int(os.environ.get("COOLDOWN", "900"))
# Alerta en dos niveles: AVISO TEMPRANO (EARLY_MOVE) y CONFIRMADO (MIN_MOVE)
EARLY_ENABLED = os.environ.get("EARLY_ENABLED", "1") == "1"
CONFIRM_ENABLED = os.environ.get("CONFIRM_ENABLED", "0") == "1"  # 0 = una sola señal, sin segunda de confirmación
EARLY_MOVE = float(os.environ.get("EARLY_MOVE", "0.01"))
# Ventana móvil: la subida se mide desde el MÍNIMO de los últimos ROLL_SECONDS, no desde la apertura de la vela
ROLL_SECONDS = int(os.environ.get("ROLL_SECONDS", "60"))
# Si ya subió más que esto en la ventana, la señal llega tarde: se descarta (0 = sin límite)
MAX_MOVE = float(os.environ.get("MAX_MOVE", "0.08"))
# Presión compradora mínima: parte del volumen de la vela que fue compra agresiva (taker buy)
MIN_BUY_PCT = float(os.environ.get("MIN_BUY_PCT", "0.65"))
# Dónde cierra la vela dentro de su rango (0 = mínimo, 1 = máximo). Descarta picos que ya se están devolviendo.
MIN_CLOSE_POS = float(os.environ.get("MIN_CLOSE_POS", "0.75"))
# Tope de señales de volumen por hora (0 = sin tope)
MAX_ALERTS_PER_HOUR = int(os.environ.get("MAX_ALERTS_PER_HOUR", "10"))

# Interruptores: pon 0 para apagar un tipo de señal
ENABLE_FNG = os.environ.get("ENABLE_FNG", "1") == "1"
ENABLE_LS = os.environ.get("ENABLE_LS", "1") == "1"
STREAMS_PER_CONN = int(os.environ.get("STREAMS_PER_CONN", "200"))
MIN_24H_QUOTE_VOL = float(os.environ.get("MIN_24H_QUOTE_VOL", "2000000"))
PRELOAD_LIMIT = int(os.environ.get("PRELOAD_LIMIT", "400"))
PRELOAD_CONCURRENCY = int(os.environ.get("PRELOAD_CONCURRENCY", "20"))

# ─── Fear & Greed ─────────────────────────────────────────────────────────────
FNG_EXTREME_FEAR = int(os.environ.get("FNG_EXTREME_FEAR", "25"))
FNG_EXTREME_GREED = int(os.environ.get("FNG_EXTREME_GREED", "75"))
FNG_CHECK_INTERVAL = int(os.environ.get("FNG_CHECK_INTERVAL", "900"))
FNG_COOLDOWN = int(os.environ.get("FNG_COOLDOWN", "21600"))

# ─── Long/Short (top N por volumen de futuros) ────────────────────────────────
LS_TOP_N = int(os.environ.get("LS_TOP_N", "30"))
LS_PERIOD = os.environ.get("LS_PERIOD", "5m")  # el dato de Binance se actualiza cada 5 min
LS_CHECK_INTERVAL = int(os.environ.get("LS_CHECK_INTERVAL", "60"))
LS_LONG_THRESHOLD = float(os.environ.get("LS_LONG_THRESHOLD", "0.75"))
LS_SHORT_THRESHOLD = float(os.environ.get("LS_SHORT_THRESHOLD", "0.75"))
LS_COOLDOWN = int(os.environ.get("LS_COOLDOWN", "14400"))
LS_CONCURRENCY = int(os.environ.get("LS_CONCURRENCY", "16"))
LS_MAX_PER_CYCLE = int(os.environ.get("LS_MAX_PER_CYCLE", "3"))

# ─── Endpoints ────────────────────────────────────────────────────────────────
FAPI_EXCHANGE = "https://fapi.binance.com/fapi/v1/exchangeInfo"
FAPI_TICKER_24H = "https://fapi.binance.com/fapi/v1/ticker/24hr"
FAPI_KLINES = "https://fapi.binance.com/fapi/v1/klines"
# Desde 2026 los streams de mercado de futuros (kline incluido) viven bajo /market/
# (la ruta antigua /stream conecta pero ya no envía velas).
FSTREAM_WS = os.environ.get("FSTREAM_WS", "wss://fstream.binance.com/market/stream?streams=")
FAPI_LS_GLOBAL = "https://fapi.binance.com/futures/data/globalLongShortAccountRatio"
FAPI_LS_TOP = "https://fapi.binance.com/futures/data/topLongShortAccountRatio"
FNG_API = "https://api.alternative.me/fng/?limit=1"

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
# httpx loguea cada petición con la URL completa → filtraba el token de Telegram en los logs.
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("httpcore").setLevel(logging.WARNING)
log = logging.getLogger("bot")

sentiment_state = {"fng_value": None, "fng_label": None}
_tasks = set()


_sent_spot = collections.deque()


def spot_allowed(now):
    """Tope de señales de volumen por hora (ventana deslizante)."""
    if MAX_ALERTS_PER_HOUR <= 0:
        return True
    while _sent_spot and now - _sent_spot[0] > 3600:
        _sent_spot.popleft()
    if len(_sent_spot) >= MAX_ALERTS_PER_HOUR:
        return False
    _sent_spot.append(now)
    return True


def spawn(coro):
    t = asyncio.create_task(coro)
    _tasks.add(t)
    t.add_done_callback(_tasks.discard)
    return t


def safe(e):
    """Texto de error sin el token de Telegram."""
    return str(e).replace(TELEGRAM_TOKEN, "***")[:200]


# ─── Telegram: envío inmediato para volumen + cola con prioridad para el resto ─
PRIO_SPOT, PRIO_FNG, PRIO_LS = 0, 1, 2
JSON_HDR = {"Content-Type": "application/json"}


class Notifier:
    def __init__(self):
        self.base = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}"
        self.url = f"{self.base}/sendMessage"
        self.client = httpx.AsyncClient(
            limits=httpx.Limits(max_keepalive_connections=12, max_connections=16, keepalive_expiry=300),
            timeout=httpx.Timeout(TG_TIMEOUT, connect=4),
        )
        self.q = asyncio.PriorityQueue()
        self.seq = itertools.count()

    def send(self, text, buttons=None, prio=PRIO_LS, html=False):
        """buttons: lista de (texto, url). Un botón por fila.
        Prioridad de volumen → sale YA en su propia tarea (sin esperar cola ni workers)."""
        item = (text, buttons, html, prio, time.time())
        if prio == PRIO_SPOT:
            spawn(self._deliver(*item))
        else:
            self.q.put_nowait((prio, next(self.seq), item))

    async def start(self):
        try:  # abre la conexión TLS de antemano → el primer mensaje sale sin handshake
            await self.client.get(f"{self.base}/getMe")
        except Exception as e:
            log.warning("Warm-up Telegram falló: %s", safe(e))
        for _ in range(TG_WORKERS):
            spawn(self._worker())
        spawn(self._keepalive())

    async def _keepalive(self):
        """Mantiene la conexión con Telegram caliente: la señal nunca paga un handshake nuevo."""
        while True:
            await asyncio.sleep(20)
            try:
                await self.client.get(f"{self.base}/getMe")
            except Exception:
                pass

    async def _worker(self):
        while True:
            _, _, item = await self.q.get()
            await self._deliver(*item)

    async def _deliver(self, text, buttons, html, prio, created):
        payload = {"chat_id": CHAT_ID, "text": text, "disable_web_page_preview": True}
        if html:
            payload["parse_mode"] = "HTML"
        if buttons:
            payload["reply_markup"] = {"inline_keyboard": [[{"text": t, "url": u}] for t, u in buttons]}
        body = dumps(payload)
        for attempt in range(TG_RETRIES + 1):
            retry_after = 0.3
            try:
                r = await self.client.post(self.url, content=body, headers=JSON_HDR)
                if r.status_code == 200:
                    if prio == PRIO_SPOT:
                        log.info("Telegram OK: %d ms desde la detección", (time.time() - created) * 1000)
                    return
                if r.status_code == 429:
                    try:
                        retry_after = float(r.json()["parameters"]["retry_after"]) + 0.1
                    except Exception:
                        retry_after = 1.0
                elif r.status_code < 500:
                    log.error("Telegram %s: %s", r.status_code, r.text[:200])
                    return
            except Exception as e:
                log.error("Error Telegram: %s", safe(e))
            if attempt < TG_RETRIES:
                await asyncio.sleep(retry_after)


FNG_ES = {
    "Extreme Fear": "Miedo extremo",
    "Fear": "Miedo",
    "Neutral": "Neutral",
    "Greed": "Codicia",
    "Extreme Greed": "Codicia extrema",
}


def fng_line():
    v, label = sentiment_state["fng_value"], sentiment_state["fng_label"]
    return "" if v is None else f"\nMiedo y Codicia: {v} ({FNG_ES.get(label, label)})"


def fng_line_html():
    v, label = sentiment_state["fng_value"], sentiment_state["fng_label"]
    if v is None:
        return ""
    emoji = "😨" if v <= FNG_EXTREME_FEAR else "🤑" if v >= FNG_EXTREME_GREED else "😐"
    return f"\n{emoji} Miedo y Codicia: <b>{v}</b> ({FNG_ES.get(label, label)})"


def fut_url(sym):
    return f"https://www.binance.com/en/futures/{sym}"


# ─── Futures volume scanner ───────────────────────────────────────────────────

async def fetch_symbols(client):
    """Perpetuos USDT-M en trading con volumen 24h >= MIN_24H_QUOTE_VOL, ordenados por volumen."""
    for attempt in range(5):
        try:
            r = await client.get(FAPI_EXCHANGE, timeout=20)
            r.raise_for_status()
            candidates = [
                s["symbol"]
                for s in r.json()["symbols"]
                if s.get("contractType") == "PERPETUAL"
                and s.get("quoteAsset") == QUOTE
                and s.get("status") == "TRADING"
            ]
            break
        except Exception as e:
            log.warning("No pude leer futures exchangeInfo (%s), reintento %d", e, attempt + 1)
            await asyncio.sleep(10 * (attempt + 1))
    else:
        raise RuntimeError("No se pudo obtener la lista de futuros de Binance (¿región bloqueada 451/403?)")

    try:
        r = await client.get(FAPI_TICKER_24H, timeout=20)
        r.raise_for_status()
        cset = set(candidates)
        vol_map = {
            t["symbol"]: float(t.get("quoteVolume", 0)) for t in r.json() if t.get("symbol") in cset
        }
        filtered = [s for s in candidates if vol_map.get(s, 0) >= MIN_24H_QUOTE_VOL]
        filtered.sort(key=lambda s: vol_map.get(s, 0), reverse=True)
        log.info(
            "Futuros %s perpetuos: %d candidatos → %d tras filtro 24h (>= %.0f)",
            QUOTE, len(candidates), len(filtered), MIN_24H_QUOTE_VOL,
        )
        return filtered
    except Exception as e:
        log.warning("No pude obtener ticker 24h de futuros (%s). Uso lista sin filtrar.", e)
        return candidates


async def preload_history(client, symbols, vols):
    to_load = symbols[:PRELOAD_LIMIT]
    if not to_load:
        return
    sem = asyncio.Semaphore(PRELOAD_CONCURRENCY)
    loaded = 0

    async def one(sym):
        nonlocal loaded
        async with sem:
            for attempt in range(2):
                try:
                    r = await client.get(
                        FAPI_KLINES,
                        params={"symbol": sym, "interval": INTERVAL, "limit": WINDOW + 1},
                        timeout=12,
                    )
                    r.raise_for_status()
                    # La última vela es la que está en curso: se descarta para que el
                    # promedio solo use velas CERRADAS.
                    qvs = [float(k[7]) for k in r.json()[:-1]]
                    if qvs:
                        vols[sym] = collections.deque(qvs[-WINDOW:], maxlen=WINDOW)
                        loaded += 1
                    return
                except Exception:
                    await asyncio.sleep(1)

    await asyncio.gather(*(one(s) for s in to_load))
    log.info("Historial precargado para %d/%d pares", loaded, len(to_load))


STARTED = time.time()
_roll = {}  # sym -> deque[(ts, precio, vol_delta, compra_delta)]
_prev = {}  # sym -> (inicio_vela, vol_acum, compra_acum)


def roll_update(sym, k, now):
    """Convierte las actualizaciones acumuladas de la vela en una ventana móvil de ROLL_SECONDS."""
    c = float(k["c"])
    qv = float(k["q"])
    bq = float(k.get("Q", 0))
    t = k["t"]
    p = _prev.get(sym)
    if p is None:  # primera actualización: no sabemos cuánto es nuevo
        dv = db = 0.0
    elif p[0] == t:
        dv, db = max(qv - p[1], 0.0), max(bq - p[2], 0.0)
    else:  # vela nueva
        dv, db = qv, bq
    _prev[sym] = (t, qv, bq)
    dq = _roll.get(sym)
    if dq is None:
        dq = _roll[sym] = collections.deque()
    dq.append((now, c, dv, db))
    cutoff = now - ROLL_SECONDS
    while dq and dq[0][0] < cutoff:
        dq.popleft()
    return dq


def check(sym, k, vols, last, now):
    """
    Se llama en CADA actualización de vela (~2 s). Mide sobre una ventana móvil de ROLL_SECONDS
    (así detecta pumps que cruzan el cambio de vela y no espera a que la vela acumule la subida).
    Niveles: 1 = señal/aviso temprano (>= EARLY_MOVE), 2 = confirmado (>= MIN_MOVE, solo si CONFIRM_ENABLED).
    Filtros de calidad: volumen >= VOL_RATIO x promedio, compras agresivas, cierre cerca del máximo.
    Devuelve (nivel, ratio, subida, vol_ventana, precio, %compras) o None.
    """
    hist = vols.get(sym)
    if hist is None:
        hist = vols[sym] = collections.deque(maxlen=WINDOW)
    dq = roll_update(sym, k, now)
    result = None

    if len(hist) == WINDOW and len(dq) >= 3 and now - STARTED >= ROLL_SECONDS:
        vol = sum(d[2] for d in dq)
        if vol >= MIN_QUOTE_VOL:
            avg = sum(hist) / WINDOW  # volumen medio por minuto (velas cerradas)
            ratio = vol / (avg * ROLL_SECONDS / 60) if avg > 0 else 0.0
            if ratio >= VOL_RATIO:
                prices = [d[1] for d in dq]
                low, high, c = min(prices), max(prices), prices[-1]
                move = c / low - 1 if low > 0 else 0.0
                buy_pct = sum(d[3] for d in dq) / vol
                close_pos = (c - low) / (high - low) if high > low else 1.0
                if (
                    buy_pct >= MIN_BUY_PCT
                    and close_pos >= MIN_CLOSE_POS
                    and (MAX_MOVE <= 0 or move <= MAX_MOVE)
                ):
                    l1, l2 = last.get(sym, (0, 0))
                    level = 0
                    if CONFIRM_ENABLED and move >= MIN_MOVE:
                        if now - l2 > COOLDOWN:
                            level = 2
                    elif EARLY_ENABLED and move >= EARLY_MOVE:
                        if now - l1 > COOLDOWN and now - l2 > COOLDOWN:
                            level = 1
                    if level:
                        last[sym] = (now, now) if level == 2 else (now, l2)
                        result = (level, ratio, move, vol, c, buy_pct)

    if k["x"]:  # vela cerrada → entra al histórico
        hist.append(float(k["q"]))
    return result


async def watch_group(group, tg, vols, last):
    streams = "/".join(f"{s.lower()}@kline_{INTERVAL}" for s in group)
    url = FSTREAM_WS + streams
    backoff = 3
    while True:
        try:
            async with websockets.connect(
                url, ping_interval=20, max_size=2**22, compression=None, open_timeout=10
            ) as ws:
                log.info("Conectado a %d futuros", len(group))
                backoff = 3
                async for raw in ws:
                    msg = loads(raw)
                    k = msg.get("data", {}).get("k")
                    if not k:
                        continue
                    now = time.time()
                    res = check(k["s"], k, vols, last, now)
                    if not res:
                        continue
                    level, ratio, move, vol, price, buy_pct = res
                    sym = k["s"]
                    if not spot_allowed(now):
                        log.info("Tope por hora alcanzado: omito %s", sym)
                        continue
                    base = sym[: -len(QUOTE)]
                    head = "📈 CONFIRMADO" if level == 2 else "🚀 SEÑAL"
                    tg.send(
                        f"🚨🚨🚨 <b>{head}</b> 🚨🚨🚨\n"
                        f"\n"
                        f"🪙 <b>{base}/{QUOTE}</b>  ·  FUTUROS\n"
                        f"\n"
                        f"🔺 <b>SUBE +{move * 100:.2f}%</b> en {ROLL_SECONDS}s\n"
                        f"💵 Precio: <b>{price:.8g}</b>\n"
                        f"\n"
                        f"📊 Volumen: <b>{ratio:.1f}x</b> lo normal\n"
                        f"🟢 Compras: <b>{buy_pct * 100:.0f}%</b>\n"
                        f"💰 Movido en {ROLL_SECONDS}s: <b>{vol:,.0f} {QUOTE}</b>\n"
                        f"\n"
                        f"🕐 Detectado: <b>{hhmmss(now)}</b>"
                        f"{fng_line_html()}",
                        buttons=[(f"🔥 ABRIR {base}/{QUOTE} FUTUROS", fut_url(sym))],
                        prio=PRIO_SPOT,
                        html=True,
                    )
                    ev = msg["data"].get("E")
                    lag = f" | retraso Binance→bot {int(now * 1000 - ev)} ms" if ev else ""
                    log.info("SEÑAL VOLUMEN FUTUROS N%d %s %.1fx +%.2f%% compras %.0f%%%s", level, sym, ratio, move * 100, buy_pct * 100, lag)
        except Exception as e:
            log.warning("Conexión futuros caída (%s). Reintento en %ds", e, backoff)
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 60)


# ─── Fear & Greed ─────────────────────────────────────────────────────────────

async def monitor_fear_greed(client, tg):
    last_zone = None
    last_ts = 0
    while True:
        try:
            r = await client.get(FNG_API, timeout=10)
            r.raise_for_status()
            data = r.json()["data"][0]
            value = int(data["value"])
            label = data["value_classification"]
            sentiment_state["fng_value"] = value
            sentiment_state["fng_label"] = label

            now = time.time()
            zone = "fear" if value <= FNG_EXTREME_FEAR else "greed" if value >= FNG_EXTREME_GREED else None
            if zone and zone != last_zone and (now - last_ts) > FNG_COOLDOWN:
                emoji = "😨" if zone == "fear" else "🤑"
                msg = (
                    "Miedo extremo → posible oportunidad de compra (a contracorriente)"
                    if zone == "fear"
                    else "Codicia extrema → posible sobrecalentamiento del mercado"
                )
                tg.send(
                    f"{emoji} Índice de Miedo y Codicia: {value} — {FNG_ES.get(label, label)}\n{msg}",
                    buttons=[("Ver índice", "https://alternative.me/crypto/fear-and-greed-index/")],
                    prio=PRIO_FNG,
                )
                last_zone, last_ts = zone, now
                log.info("SEÑAL F&G: %d (%s)", value, label)
            elif not zone:
                last_zone = None
        except Exception as e:
            log.warning("Error Fear & Greed: %s", e)
        await asyncio.sleep(FNG_CHECK_INTERVAL)


# ─── Long/Short (top N) ───────────────────────────────────────────────────────

async def fetch_ls(client, sym, sem):
    """Devuelve dict con los datos o None. Lanza RuntimeError('ratelimit') si Binance limita."""
    params = {"symbol": sym, "period": LS_PERIOD, "limit": 1}
    async with sem:
        g, t = await asyncio.gather(
            client.get(FAPI_LS_GLOBAL, params=params, timeout=10),
            client.get(FAPI_LS_TOP, params=params, timeout=10),
            return_exceptions=True,
        )
    if isinstance(g, Exception):
        return None
    if g.status_code in (418, 429):
        raise RuntimeError("ratelimit")
    if g.status_code != 200:
        return None
    gj = g.json()[0]
    out = {
        "sym": sym,
        "long": float(gj["longAccount"]),
        "short": float(gj["shortAccount"]),
        "ratio": float(gj["longShortRatio"]),
        "top_long": None,
        "top_short": None,
    }
    if not isinstance(t, Exception) and t.status_code == 200:
        try:
            tj = t.json()[0]
            out["top_long"] = float(tj["longAccount"])
            out["top_short"] = float(tj["shortAccount"])
        except Exception:
            pass
    return out


async def monitor_long_short(client, tg, futures_symbols):
    symbols = futures_symbols[:LS_TOP_N]
    if not symbols:
        return
    last_alert = {}
    sem = asyncio.Semaphore(LS_CONCURRENCY)
    log.info("Long/Short activo sobre top %d futuros (cada %ds)", len(symbols), LS_CHECK_INTERVAL)

    while True:
        rate_limited = False
        results = await asyncio.gather(*(fetch_ls(client, s, sem) for s in symbols), return_exceptions=True)
        now = time.time()
        found = []
        for d in results:
            if isinstance(d, RuntimeError):
                rate_limited = True
                continue
            if not d or now - last_alert.get(d["sym"], 0) < LS_COOLDOWN:
                continue
            alerts, score = [], 0.0
            if d["long"] >= LS_LONG_THRESHOLD:
                alerts.append(f"Global: largos {d['long'] * 100:.1f}%")
                score = max(score, d["long"])
            if d["short"] >= LS_SHORT_THRESHOLD:
                alerts.append(f"Global: cortos {d['short'] * 100:.1f}%")
                score = max(score, d["short"])
            if d["top_long"] is not None and d["top_long"] >= LS_LONG_THRESHOLD:
                alerts.append(f"Traders top: largos {d['top_long'] * 100:.1f}%")
                score = max(score, d["top_long"])
            if d["top_short"] is not None and d["top_short"] >= LS_SHORT_THRESHOLD:
                alerts.append(f"Traders top: cortos {d['top_short'] * 100:.1f}%")
                score = max(score, d["top_short"])
            if alerts:
                found.append((score, d, alerts))

        found.sort(key=lambda x: x[0], reverse=True)
        for _, d, alerts in found[:LS_MAX_PER_CYCLE]:
            lines = [
                f"⚖️ Largos/Cortos {d['sym']} ({LS_PERIOD})",
                f"Global → largos {d['long'] * 100:.1f}% / cortos {d['short'] * 100:.1f}% (ratio {d['ratio']:.2f})",
            ]
            if d["top_long"] is not None:
                lines.append(f"Traders top → largos {d['top_long'] * 100:.1f}% / cortos {d['top_short'] * 100:.1f}%")
            lines.append("")
            lines.extend(f"• {a}" for a in alerts)
            tg.send("\n".join(lines), buttons=[(f"Abrir {d['sym']}", fut_url(d["sym"]))], prio=PRIO_LS)
            last_alert[d["sym"]] = now
            log.info("SEÑAL LS %s: %s", d["sym"], alerts)

        if rate_limited:
            log.warning("Binance limitó Long/Short (418/429). Pauso 60 s")
            await asyncio.sleep(60)
        await asyncio.sleep(LS_CHECK_INTERVAL)


# ─── Main ─────────────────────────────────────────────────────────────────────

async def main():
    tg = Notifier()
    limits = httpx.Limits(max_keepalive_connections=40, max_connections=60)
    async with httpx.AsyncClient(limits=limits) as client:
        await tg.start()

        symbols = await fetch_symbols(client)  # futuros perpetuos, ordenados por volumen 24h
        if not symbols:
            raise RuntimeError("No quedaron futuros para escanear")
        futures_symbols = symbols

        vols, last = {}, {}

        # Sentimiento y long/short arrancan ya, sin esperar a la precarga de historial
        if ENABLE_FNG:
            spawn(monitor_fear_greed(client, tg))
        if ENABLE_LS and futures_symbols:
            spawn(monitor_long_short(client, tg, futures_symbols))

        await preload_history(client, symbols, vols)

        tg.send(
            f"✅ Bot iniciado (solo señales, no opera)\n"
            f"• Volumen FUTUROS: {len(symbols)} perpetuos {QUOTE} ({INTERVAL}), tiempo real\n"
            f"• Señal: ≥{EARLY_MOVE * 100:.1f}% en {ROLL_SECONDS}s (máx {MAX_MOVE * 100:.0f}%), compras ≥{MIN_BUY_PCT * 100:.0f}%\n"
            f"• Filtros: volumen ≥{VOL_RATIO:g}x, compras ≥{MIN_BUY_PCT * 100:.0f}%, máx {MAX_ALERTS_PER_HOUR}/hora\n"
            f"• Largos/Cortos {'activo' if ENABLE_LS else 'apagado'}"
            f" | Miedo y Codicia {'activo' if ENABLE_FNG else 'apagado'}",
            prio=PRIO_LS,
        )

        groups = [symbols[i:i + STREAMS_PER_CONN] for i in range(0, len(symbols), STREAMS_PER_CONN)]
        await asyncio.gather(*(watch_group(g, tg, vols, last) for g in groups))


def run():
    try:
        import uvloop
    except ImportError:
        asyncio.run(main())
        return
    if sys.version_info >= (3, 12):
        asyncio.run(main(), loop_factory=uvloop.new_event_loop)
    else:
        uvloop.install()
        asyncio.run(main())


if __name__ == "__main__":
    run()
