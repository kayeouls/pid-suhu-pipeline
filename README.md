# pid-suhu-pipeline
Final project PID – End-to-End Data Pipeline Monitoring Suhu Ruang

Arsitektur hybrid **batch + stream**:

```
                 ┌──────────────────────┐   tiap jam (Airflow)    ┌─────────────────────────┐
 Sumber 1        │ Gateway API (FastAPI)│ ─────────────────────▶  │ raw.api_reading         │
 REST berhalaman │ token + pagination   │   extract berhalaman    │   ↓ validasi/dedup/join │
                 └──────────────────────┘                         │ processed.reading       │
                                                                  │ processed.hourly_room_avg│──▶ Report API / Grafana
 Sumber 2        ┌──────────────────────┐   tiap 2 detik (MQTT)   │                         │
 sensor stream   │ Simulator ─▶ Mosquitto│ ─────────────────────▶ │ raw.stream_reading      │
                 └──────────────────────┘   stream consumer       │ ops.alert (> 35 °C)     │──▶ Telegram
 Sumber 3        master.device / master.room (PostgreSQL)  ──join──┘                         │
 Sumber 4        Open-Meteo suhu luar Malang ─────────────▶ processed.outdoor_temp ──────────┘
```

| Bagian | Isi | Folder |
|---|---|---|
| Orang 1 - Hulu | schema DB, Gateway API + mode fault, simulator MQTT + fault injection, Mosquitto, compose dasar, ingestion ke raw, Open-Meteo | `db/`, `gateway_api/`, `simulator/`, `mosquitto/`, `ingestion/`, `tests/test_ingestion.py` |
| Kayla - Tengah | quality.py (V1-V6), DAG batch, stream consumer (window + alert) | `dags/`, `stream_consumer/` |
| Orang 3 - Hilir | Report API + API key, Grafana, role read-only, Telegram, monitoring | `report_api/`, `grafana/` |

---

## Cara menjalankan (dari nol)

### 0. Install sekali saja
- **Docker Desktop** (https://www.docker.com/products/docker-desktop/) → buka sampai statusnya *Engine running*.
- **Git** (https://git-scm.com/downloads)
- **Python 3.11+** (untuk menjalankan test di laptop)

### 1. Ambil kode
```bash
git clone https://github.com/kayeouls/pid-suhu-pipeline.git
cd pid-suhu-pipeline
```

### 2. Konfigurasi
```bash
cp .env.example .env        # Windows PowerShell: copy .env.example .env
```
Boleh ganti password di `.env`. File `.env` tidak ikut di-commit.
Password MQTT **tidak perlu dibuat manual**: container Mosquitto membuat file password otomatis dari `MQTT_USER` / `MQTT_PASSWORD` di `.env`.

### 3. Jalankan
```bash
docker compose up -d --build
docker compose ps           # tunggu semua (healthy) / Up
```

### 4. Cek satu per satu
(Di Windows PowerShell pakai `curl.exe`, bukan `curl`.)
```bash
# API dengan token -> JSON 5 baris
curl -H "X-API-Token: dev-token" "http://localhost:8000/readings?page=1&size=5"
# tanpa token -> {"detail":"invalid token"} (401)
curl "http://localhost:8000/readings?page=1"
# halaman habis -> "count":0
curl -H "X-API-Token: dev-token" "http://localhost:8000/readings?page=99"
# dokumentasi API interaktif: buka http://localhost:8000/docs di browser

# data MQTT live (Ctrl+C untuk berhenti)
docker compose exec mosquitto mosquitto_sub -u sensor -P sensorpass -t "sensors/#" -v
# atau lihat log simulator
docker compose logs -f simulator

# isi database
docker compose exec postgres psql -U pid -d sensordb -c "SELECT * FROM master.device;"
```

### 5. Test otomatis
```bash
python -m venv .venv
# Mac/Linux: source .venv/bin/activate     Windows: .venv\Scripts\activate
pip install -r requirements.txt
# Mac/Linux:
PYTHONPATH=. pytest tests/ -v
# Windows PowerShell:
$env:PYTHONPATH="."; pytest tests/ -v
```
Test Hulu (`tests/test_ingestion.py`) otomatis di-skip kalau stack belum jalan.

### 6. Ingestion manual (opsional, sebelum DAG Airflow jadi)
```bash
python -m ingestion.api_extract              # tarik semua halaman API -> raw.api_reading
python -m ingestion.api_extract error500     # demo retry 2,4,8 detik lalu gagal
python -m ingestion.open_meteo               # suhu luar Malang -> processed.outdoor_temp (butuh internet)
docker compose exec postgres psql -U pid -d sensordb -c "SELECT * FROM ops.ingestion_log ORDER BY id DESC LIMIT 10;"
```

### Mematikan / reset
```bash
docker compose down        # matikan, data tetap ada
docker compose down -v     # matikan + HAPUS data (schema.sql dijalankan ulang saat up berikutnya)
```

---

## Kontrak data (untuk Kayla & Orang 3)

**Gateway API** – `GET /readings?page=N&size=50`, header `X-API-Token: <GATEWAY_TOKEN>`
- Respon: `{"page","size","count","data":[{"event_id","device_id","timestamp","temperature"}]}`
- 307 baris = 7 baris uji tahap 1 (E001-E006) + 300 baris sintetis. `count: 0` = data habis.
- Mode fault: `FAULT_MODE` di `.env` atau `?fault=` per request: `none | timeout | error500 | flaky` (flaky = 30% acak 500).
- Dari dalam container: `http://gateway-api:8000`.

**MQTT** – broker `mosquitto:1883` (dari laptop `localhost:1883`), wajib login `MQTT_USER`/`MQTT_PASSWORD`
- Topik: `sensors/{room_id}/{device_id}/temperature`, QoS 1, tiap 2 detik per perangkat.
- Payload: `{"event_id":"E179...","device_id":"D001","timestamp":"2026-12-12T16:10:46+07:00","temperature":29.1}`
- R103 kepanasan 36-40 °C selama 1 menit tiap 3 menit (pemicu alert > 35 °C).
- Fault injection 10% (`FAULT_RATE`): `invalid_temp` (999), `unknown_device` (D099), `future_ts` (besok), `missing_field` (tanpa temperature), `duplicate` (pesan diulang), `bad_id` (X-123).

**Database** `sensordb` (PostgreSQL 16, `localhost:5432` / `postgres:5432`)

| Schema | Tabel | Isi |
|---|---|---|
| master | room, device | R101-R103, D001-D004 (D099 sengaja tidak terdaftar) |
| raw | api_reading, stream_reading, outdoor_weather | data apa adanya (TEXT/JSONB), termasuk yang rusak |
| processed | reading, hourly_room_avg, outdoor_temp | hanya data lolos validasi; ada CHECK suhu -10..60, FK device, format event_id |
| ops | quarantine, pipeline_run, ingestion_log, alert | karantina, status run, log per halaman (tanpa token), alert suhu |

## Pengujian bagian Hulu (`tests/test_ingestion.py`)

| Aspek | Test |
|---|---|
| Functional | health, pagination 307 baris berhenti di halaman kosong ke-8, 7 baris tahap 1 ada apa adanya, data sintetis tidak di masa depan |
| Failure | `fault=error500` → 500, `fault=timeout` → timeout klien, extract retry 2/4/8 detik lalu FAILED, 401 langsung berhenti tanpa retry |
| Security | API tanpa/salah token → 401, MQTT password salah ditolak |
| Integrasi sumber → DB | master ter-seed, 4 schema ada, extract API → 307 baris di raw (E004=999 & duplikat E003 tetap tersimpan), log 8 halaman, Open-Meteo → processed.outdoor_temp |
| Data quality (DB) | constraint processed menolak suhu 999, device D099, event_id `X-...` |
| Stream | ≥ 4 pesan MQTT dalam 5 detik, format topik & payload |
