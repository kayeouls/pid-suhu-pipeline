"""
Notifikasi Telegram
===================
Dipakai saat run batch GAGAL dan saat ada ALERT suhu > 35 °C.

Isi di .env (opsional):
    TELEGRAM_BOT_TOKEN=123456:ABC...   (dari @BotFather)
    TELEGRAM_CHAT_ID=123456789         (dari @userinfobot)
Kalau kosong, pesan hanya ditulis ke log (tidak error).
Token tidak pernah ditulis ke log.
"""
import logging
import os

import requests

log = logging.getLogger("notify")


def send_telegram(text: str) -> bool:
    token = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
    chat_id = os.getenv("TELEGRAM_CHAT_ID", "").strip()
    if not token or not chat_id:
        print(f"[notify] (Telegram belum diatur, hanya log) {text}", flush=True)
        return False
    try:
        r = requests.post(f"https://api.telegram.org/bot{token}/sendMessage",
                          json={"chat_id": chat_id, "text": text}, timeout=10)
        ok = r.ok and r.json().get("ok", False)
        print(f"[notify] Telegram {'terkirim' if ok else f'gagal HTTP {r.status_code}'}: {text}", flush=True)
        return ok
    except requests.RequestException as e:
        print(f"[notify] Telegram gagal ({type(e).__name__}): {text}", flush=True)
        return False
