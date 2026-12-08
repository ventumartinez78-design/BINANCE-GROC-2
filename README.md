# Binance → Telegram: señales de volumen y sentimiento

Bot personal que **solo envía señales a Telegram**. No opera ni ejecuta órdenes:
tú abres cada señal a mano (cada mensaje trae un botón que abre el par en Binance).

## Señales

1. **Volumen spot USDT**: se evalúa en cada actualización de la vela abierta (~2 s), sin esperar al cierre.
2. **Funding extremo**: stream en vivo de todos los perpetuos USDT-M, agrupado en un solo mensaje.
3. **Long/Short**: top N futuros por volumen, consulta cada 60 s.
4. **Fear & Greed**: alertas en extremos + contexto en las señales de volumen.

## Velocidad

- Cola de Telegram con prioridad (volumen primero) y workers en paralelo, conexión siempre caliente.
- Reintento automático ante 429 de Telegram (respeta `retry_after`).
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
