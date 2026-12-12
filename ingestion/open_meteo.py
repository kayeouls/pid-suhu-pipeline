"""
Data real: suhu luar ruangan Kota Malang dari Open-Meteo  |  Orang 1 (Hulu)
==========================================================================
Sumber 4 (opsional): https://open-meteo.com  (gratis, tanpa API key)
- respon utuh disimpan ke raw.outdoor_weather (JSONB, apa adanya)
- suhu per jam di-upsert ke processed.outdoor_temp (pembanding di dashboard)

Kayla: panggil fetch_and_store() dari task Airflow (misal tiap jam).
Jalankan manual:
    python -m ingestion.open_meteo
"""
import json
from datetime import datetime, timedelta, timezone

import requests

from ingestion.db import get_conn

URL = "https://api.open-meteo.com/v1/forecast"
PARAMS = {
    "latitude": -7.98,      # Kota Malang
    "longitude": 112.63,
    "hourly": "temperature_2m",
    "past_days": 1,
    "forecast_days": 1,
    "timezone": "Asia/Jakarta",
}
WIB = timezone(timedelta(hours=7))


def fetch_malang_temp() -> dict:
    r = requests.get(URL, params=PARAMS, timeout=10)
    r.raise_for_status()
    return r.json()


def parse_hourly(payload: dict) -> list[tuple[datetime, float]]:
    """Ubah payload Open-Meteo jadi [(ts WIB, suhu)], buang jam di masa depan & nilai null."""
    hourly = payload["hourly"]
    now = datetime.now(WIB)
    out = []
    for t, temp in zip(hourly["time"], hourly["temperature_2m"]):
        ts = datetime.fromisoformat(t).replace(tzinfo=WIB)  # waktu sudah Asia/Jakarta
        if temp is not None and ts <= now:
            out.append((ts, temp))
    return out


def store(payload: dict) -> int:
    rows = parse_hourly(payload)
    with get_conn() as conn, conn.cursor() as cur:
        cur.execute("INSERT INTO raw.outdoor_weather (payload) VALUES (%s)", (json.dumps(payload),))
        cur.executemany(
            """INSERT INTO processed.outdoor_temp (ts, temperature) VALUES (%s,%s)
               ON CONFLICT (ts) DO UPDATE SET temperature = EXCLUDED.temperature""",
            rows,
        )
    return len(rows)


def fetch_and_store() -> int:
    return store(fetch_malang_temp())


if __name__ == "__main__":
    print(f"[open-meteo] {fetch_and_store()} jam tersimpan ke processed.outdoor_temp")
