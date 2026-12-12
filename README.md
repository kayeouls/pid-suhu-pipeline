# pid-suhu-pipeline

Pipeline data end-to-end untuk monitoring suhu ruang. Data suhu masuk lewat dua jalur:

- **Batch**: REST API berhalaman (pakai token) diambil berkala, lalu dihitung rata-rata suhu per ruang per jam.
- **Stream**: sensor mengirim data tiap 2 detik lewat MQTT untuk dashboard live dan peringatan ruang kepanasan (> 35 °C).

Data perangkat dan ruang disimpan di PostgreSQL. Suhu luar ruangan Kota Malang diambil dari Open-Meteo sebagai pembanding.

```
Gateway API (REST, berhalaman) ──batch──▶ ┐
Sensor simulator ─▶ Mosquitto (MQTT) ─stream─▶ ├─▶ PostgreSQL (raw → processed) ─▶ laporan / dashboard
Open-Meteo (suhu luar Malang) ─────────────▶ ┘
```

## Komponen

| Service | Port | Fungsi |
|---|---|---|
| `postgres` | 5432 | Database `sensordb` (schema `master`, `raw`, `processed`, `ops`) |
| `mosquitto` | 1883 | Broker MQTT, wajib login |
| `gateway-api` | 8000 | REST API data suhu berhalaman, pakai token |
| `simulator` | – | Mengirim data sensor ke MQTT tiap 2 detik |

---

## 1. Persiapan (sekali saja)

Install:
- [Docker Desktop](https://www.docker.com/products/docker-desktop/), lalu buka sampai statusnya *Engine running*
- [Git](https://git-scm.com/downloads)
- [Python 3.11+](https://www.python.org/downloads/) (untuk menjalankan test)

## 2. Ambil kode

```bash
git clone https://github.com/nazwaaliya1710/pid-suhu-pipeline.git
cd pid-suhu-pipeline
```

## 3. Buat file konfigurasi `.env`

```bash
cp .env.example .env
```
Windows (PowerShell): `copy .env.example .env`

Isi default sudah bisa langsung dipakai. Kalau password diganti, cukup ganti di `.env`.

| Variabel | Default | Keterangan |
|---|---|---|
| `POSTGRES_USER` / `POSTGRES_PASSWORD` | `pid` / `pidpass` | Login database |
| `MQTT_USER` / `MQTT_PASSWORD` | `sensor` / `sensorpass` | Login broker MQTT (file password dibuat otomatis) |
| `GATEWAY_TOKEN` | `dev-token` | Token untuk header `X-API-Token` |
| `FAULT_MODE` | `none` | Simulasi gangguan API: `none`, `timeout`, `error500`, `flaky` |
| `FAULT_RATE` | `0.1` | Persentase data sensor yang sengaja dirusak (10%) |

## 4. Jalankan

```bash
docker compose up -d --build
docker compose ps
```
Tunggu sampai semua service berstatus `Up` / `(healthy)`.

## 5. Cek hasilnya

Di Windows PowerShell, tulis `curl.exe`, bukan `curl`.

**REST API**
```bash
# dengan token → JSON berisi 5 data
curl -H "X-API-Token: dev-token" "http://localhost:8000/readings?page=1&size=5"

# tanpa token → ditolak (401)
curl "http://localhost:8000/readings?page=1"

# halaman sudah habis → "count":0
curl -H "X-API-Token: dev-token" "http://localhost:8000/readings?page=99"
```
Dokumentasi API interaktif: buka http://localhost:8000/docs di browser.

**Data MQTT live** (Ctrl+C untuk berhenti)
```bash
docker compose exec mosquitto mosquitto_sub -u sensor -P sensorpass -t "sensors/#" -v
```

**Database**
```bash
docker compose exec postgres psql -U pid -d sensordb -c "SELECT * FROM master.device;"
```

## 6. Jalankan test

```bash
python -m venv .venv
```
Aktifkan: Mac/Linux `source .venv/bin/activate`, Windows `.venv\Scripts\activate`

```bash
pip install -r requirements.txt
```
Mac/Linux:
```bash
PYTHONPATH=. pytest tests/ -v
```
Windows (PowerShell):
```powershell
$env:PYTHONPATH="."; pytest tests/ -v
```
Stack harus sudah jalan (langkah 4). Kalau belum, test ingestion otomatis di-skip.

## 7. Ambil data manual (opsional)

```bash
python -m ingestion.api_extract            # ambil semua halaman API → tabel raw.api_reading
python -m ingestion.api_extract error500   # demo retry (jeda 2, 4, 8 detik) lalu gagal
python -m ingestion.open_meteo             # suhu luar Malang → processed.outdoor_temp (butuh internet)
```
Lihat log pengambilan:
```bash
docker compose exec postgres psql -U pid -d sensordb -c "SELECT * FROM ops.ingestion_log ORDER BY id DESC LIMIT 10;"
```

## 8. Mematikan

```bash
docker compose down       # matikan, data tetap tersimpan
docker compose down -v    # matikan dan hapus semua data (database dibuat ulang saat up berikutnya)
```

---

## Struktur folder

```
db/schema.sql          skema database + data awal ruang & perangkat
mosquitto/config/      konfigurasi broker MQTT
gateway_api/           REST API sumber data batch
simulator/             simulator sensor MQTT
ingestion/             ambil data API → raw, ambil data Open-Meteo
tests/                 pengujian
dags/                  DAG Airflow (batch)
stream_consumer/       pemroses data stream + alert
report_api/            API laporan
grafana/               dashboard
docs/                  catatan teknis
```

Detail format data, topik MQTT, dan isi tabel ada di [docs/CATATAN_TIM.md](docs/CATATAN_TIM.md).

## Kalau ada masalah

| Masalah | Solusi |
|---|---|
| `port is already allocated` (5432 / 1883 / 8000) | Ada program lain yang memakai port itu, misalnya PostgreSQL yang terinstall di laptop. Matikan program itu, atau ganti port kiri di `docker-compose.yml` (misal `"5433:5432"`). |
| `Cannot connect to the Docker daemon` | Docker Desktop belum dibuka / belum *running*. |
| `curl` di PowerShell error aneh | Pakai `curl.exe`. |
| Mengubah `schema.sql` tapi database tidak berubah | Skema hanya dijalankan saat database pertama dibuat. Jalankan `docker compose down -v` lalu `docker compose up -d`. |
| Simulator terus restart | Cek `docker compose logs simulator`. Biasanya password MQTT di `.env` diganti tapi container belum dibuat ulang: jalankan `docker compose up -d --force-recreate`. |
| Test di-skip semua | Stack belum jalan. Jalankan langkah 4 dulu. |
