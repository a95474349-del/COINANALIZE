# Coinalyze PumpGlass Élite Scanner

Bot de Telegram que aplica los filtros de **alta convicción / short squeeze** sobre datos de [Coinalyze](https://coinalyze.net):

| Filtro | Valor |
|--------|--------|
| Open Interest | > $10M |
| OI Change 24h | > +15% |
| Funding Rate | < -0.005% |
| Price Change 24h | entre -15% y +40% |
| Long/Short Ratio | < 1.0 |

Orden de prioridad: funding más negativo → mayor OI change.

## Setup rápido

1. Crea cuenta gratis en https://coinalyze.net y genera API key:  
   https://coinalyze.net/account/api-key/
2. Crea bot en Telegram (@BotFather) y obtén `TELEGRAM_TOKEN` + `TELEGRAM_CHAT_ID`.
3. Copia `.env.example` → `.env` y rellena las 3 claves.
4. Local:
   ```bash
   pip install -r requirements.txt
   python bot.py
   ```
5. Railway: sube el repo, variables de entorno = `.env`, start command = `python bot.py`.

## Lógica de la señal

- **OI alto + OI subiendo** → dinero nuevo entrando  
- **Funding negativo** → shorts pagan a longs (combustible squeeze)  
- **L/S < 1** → más cuentas cortas que largas (contrarian)  
- **Precio no explotado** → todavía hay recorrido  

Cuando se cumplen → alerta Telegram con score 0-100.
