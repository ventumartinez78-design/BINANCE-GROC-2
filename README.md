# Binance → Telegram: señales de volumen y sentimiento

Bot personal que **solo envía señales a Telegram**. No opera ni ejecuta órdenes:
tú abres cada señal a mano (cada mensaje trae un botón que abre el futuro en Binance).

## Señales

1. **Volumen de futuros (perpetuos USDT-M)**: ventana móvil de `ROLL_SECONDS` (60 s), evaluada cada ~2 s. La subida se mide desde el
   **mínimo de la ventana**, así detecta pumps que cruzan el cambio de vela. Filtros de calidad: volumen ≥`VOL_RATIO`x (5),
   compras agresivas ≥`MIN_BUY_PCT` (65%), precio cerca del máximo de la ventana (`MIN_CLOSE_POS`), futuros con ≥2M USDT/24h,
   tope de `MAX_ALERTS_PER_HOUR` (10) y descarte si ya subió más de `MAX_MOVE` (8%, llega tarde).
   Señal ⚡ a partir de `EARLY_MOVE` (1%). Con `CONFIRM_ENABLED=1` llega además un 📈 CONFIRMADO en `MIN_MOVE` (2%).
   El mensaje usa negritas y emojis para leerse de un vistazo, con un botón grande que abre el futuro en Binance. Cada aviso muestra la hora de detección; en los logs verás `Telegram OK: N ms desde la detección`.
2. **Long/Short**: top N futuros por volumen, consulta cada 60 s.
3. **Fear & Greed**: alertas en extremos + contexto en las señales de volumen.

## Velocidad

- Las señales de volumen se envían **al instante**, sin pasar por la cola, y la conexión con Telegram se mantiene caliente (ping cada 20 s).
- El resto de avisos (Fear & Greed, Long/Short) usan una cola con prioridad y workers en paralelo.
- Reintento automático ante 429 de Telegram (respeta `retry_after`).
- Variables: `TG_WORKERS` (4), `TG_TIMEOUT` (6 s), `TG_RETRIES` (3).
- `orjson` y `uvloop` aceleran el procesamiento (opcionales).
- En Railway, elige una región cercana a Binance (p. ej. Singapur) y que Binance no bloquee (errores 451/403 → cambia de región).

## Puesta en marcha (Railway)

1. Crea el bot con @BotFather y guarda el token.
2. Obtén tu chat ID (@userinfobot).
3. Sube esta carpeta a GitHub (sin `.env`).
4. Railway → New Project → Deploy from GitHub.
5. Añade `TELEGRAM_TOKEN` y `TELEGRAM_CHAT_ID`.
6. Railway detecta el `Procfile` y ejecuta el worker.

Todas las demás variables son opcionales: ver `_env.example`.

## Notas

- Los logs ya no muestran el token de Telegram.
- Las señales no son recomendaciones de inversión.
