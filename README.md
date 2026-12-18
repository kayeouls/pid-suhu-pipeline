# pid-suhu-pipeline

Pipeline data end-to-end untuk monitoring suhu ruang, dengan arsitektur hybrid **batch + stream** dari **satu set sensor yang sama** (D001–D004):

- **Stream (cepat)**: tiap pembacaan sensor dikirim lewat MQTT (±2 detik sekali) → stream consumer → dashboard live + peringatan ruang kepanasan (rata-rata 1 menit > 35 °C) ke Telegram.
- **Batch (lengkap)**: pembacaan yang sama juga disimpan di riwayat server IoT (Gateway API). Airflow mengambilnya tiap jam → validasi → deduplikasi → join data perangkat → laporan rata-rata suhu per ruang per jam. Data yang hilang/telat di MQTT ikut terisi di sini.
- Data yang datang lewat dua jalur tidak dobel karena `event_id` sama (dedup).
- **Data real**: suhu luar ruangan Kota Malang dari Open-Meteo sebagai pembanding.

```
                  ┌─▶ Mosquitto (MQTT) ─▶ Stream consumer ──────┐  stream: cepat, alert
Sensor D001–D004 ─┤                                              ├─▶ PostgreSQL ──▶ Report API (API key)
  (simulator)     └─▶ riwayat ─▶ Gateway API ─▶ Airflow (tiap jam)┤   raw → processed    Grafana dashboard
                                                                 │   ops (karantina,    Telegram (gagal / alert)
Open-Meteo (suhu luar Malang) ─▶ Airflow ────────────────────────┘   log, alert)
```

## Komponen

| Service | Alamat | Fungsi |
|---|---|---|
| `postgres` | localhost:5432 | Database `sensordb` (schema `master`, `raw`, `processed`, `ops`) |
| `mosquitto` | localhost:1883 | Broker MQTT, wajib login |
| `gateway-api` | http://localhost:8000/docs | Riwayat sensor (jalur batch): REST API berhalaman + token |
| `simulator` | – | 4 sensor: kirim lewat MQTT (±2 detik) + catat ke riwayat. 5% pesan MQTT sengaja hilang |
| `stream-consumer` | – | MQTT → database, validasi, window 1 menit, alert > 35 °C |
| `airflow` | http://localhost:8080 | Web Airflow (lihat & trigger DAG) |
| `airflow-scheduler` | – | Menjalankan pipeline batch tiap jam |
| `db-setup` | – | Menyiapkan database Airflow & user read-only, lalu berhenti |
| `report-api` | http://localhost:8001/docs | API laporan, wajib API key |
| `grafana` | http://localhost:3000 | Dashboard monitoring |

Kebutuhan laptop: RAM minimal 8 GB (Docker Desktop diberi ±4 GB), ruang disk ±5 GB.

---

## 1. Persiapan (sekali saja)

Install:
- [Docker Desktop](https://www.docker.com/products/docker-desktop/), lalu buka sampai statusnya *Engine running*
- [Git](https://git-scm.com/downloads)
- [Python 3.11+](https://www.python.org/downloads/) (untuk menjalankan test)

## 2. Ambil kode

```bash
git clone https://github.com/kayeouls/pid-suhu-pipeline.git
cd pid-suhu-pipeline
```

## 3. Buat file konfigurasi `.env`

```bash
cp .env.example .env
```
Windows (PowerShell): `copy .env.example .env`

Isi default sudah bisa langsung dipakai. Semua password ada di `.env` dan file ini tidak ikut di-commit.

| Variabel | Default | Keterangan |
|---|---|---|
| `POSTGRES_USER` / `POSTGRES_PASSWORD` | `pid` / `pidpass` | Login database (admin pipeline) |
| `REPORT_DB_PASSWORD` | `readerpass` | Password user database read-only `report_reader` (Report API & Grafana) |
| `MQTT_USER` / `MQTT_PASSWORD` | `sensor` / `sensorpass` | Login broker MQTT |
| `GATEWAY_TOKEN` | `dev-token` | Token sumber API (header `X-API-Token`) |
| `REPORT_API_KEY` | `report-key` | API key Report API (header `X-API-Key`) |
| `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` | `admin` / `admin` | Login Airflow |
| `GRAFANA_USER` / `GRAFANA_PASSWORD` | `admin` / `admin` | Login Grafana |
| `TELEGRAM_BOT_TOKEN` / `TELEGRAM_CHAT_ID` | kosong | Notifikasi Telegram (opsional, lihat langkah 8) |
| `FAULT_MODE` | `none` | Simulasi gangguan sumber API: `none`, `timeout`, `error500`, `flaky` |
| `FAULT_RATE` | `0.1` | Persentase data sensor yang sengaja dirusak (10%) |
| `MQTT_DROP_RATE` | `0.05` | Persentase pesan MQTT yang sengaja hilang (5%), nanti dilengkapi batch |
| `ALERT_THRESHOLD` | `35` | Batas suhu alert (°C) |

## 4. Jalankan

```bash
docker compose up -d --build
docker compose ps
```
Pertama kali butuh ±5–10 menit (download image). Tunggu sampai semua service `Up` / `(healthy)`. Airflow butuh ±2 menit lebih lama dari yang lain. Service `db-setup` memang berhenti sendiri dengan status `Exited (0)` setelah selesai menyiapkan database, itu normal.

## 5. Buka di browser

| Apa | Alamat | Login |
|---|---|---|
| Dashboard Grafana | http://localhost:3000 | admin / admin (bisa di-*skip* saat diminta ganti password) |
| Airflow | http://localhost:8080 | admin / admin |
| Report API | http://localhost:8001/docs | klik **Authorize**, isi `report-key` |
| Gateway API | http://localhost:8000/docs | – |

Dashboard Grafana langsung terbuka di halaman utama. Data live muncul dalam beberapa detik, alert ruang R103 muncul setelah ±3–4 menit.

Di Airflow, DAG `batch_suhu_per_jam` otomatis jalan tiap jam (menit ke-5). Untuk menjalankan sekarang: klik DAG-nya → tombol ▶ **Trigger DAG**.

## 6. Cek lewat terminal

Di Windows PowerShell, tulis `curl.exe`, bukan `curl`.

```bash
# Gateway API (riwayat sensor): dengan token → JSON, tanpa token → 401, halaman habis → "count":0
curl -H "X-API-Token: dev-token" "http://localhost:8000/readings?page=1&size=5"
curl "http://localhost:8000/readings?page=1"
curl -H "X-API-Token: dev-token" "http://localhost:8000/readings?page=99"

# Report API: tanpa key → 401, dengan key → laporan
curl "http://localhost:8001/report/summary"
curl -H "X-API-Key: report-key" "http://localhost:8001/report/summary"
curl -H "X-API-Key: report-key" "http://localhost:8001/alerts"
curl -H "X-API-Key: report-key" "http://localhost:8001/metrics"

# Data MQTT live (Ctrl+C untuk berhenti)
docker compose exec mosquitto mosquitto_sub -u sensor -P sensorpass -t "sensors/#" -v

# Log stream consumer (karantina, window, alert)
docker compose logs -f stream-consumer

# Isi database
docker compose exec postgres psql -U pid -d sensordb -c "SELECT * FROM ops.pipeline_run ORDER BY started_at DESC LIMIT 5;"
docker compose exec postgres psql -U pid -d sensordb -c "SELECT source, rule, reason, count(*) FROM ops.quarantine GROUP BY 1,2,3 ORDER BY 1,2;"

# Satu sumber, dua jalur: berapa data masuk lewat stream, berapa dilengkapi batch (source = api)
docker compose exec postgres psql -U pid -d sensordb -c "SELECT source, count(*) FROM processed.reading GROUP BY 1;"

# Pesan yang sengaja hilang di MQTT (nanti muncul lagi lewat batch)
docker compose logs simulator | findstr drop      # Windows
docker compose logs simulator | grep drop         # Mac/Linux
```

## 7. Jalankan test

```bash
python -m venv .venv
```
Aktifkan: Mac/Linux `source .venv/bin/activate`, Windows `.venv\Scripts\activate`

```bash
pip install -r requirements.txt
```
Mac/Linux:
```bash
PYTHONPATH=. pytest tests/ -v -s
```
Windows (PowerShell):
```powershell
$env:PYTHONPATH="."; pytest tests/ -v -s
```

| File test | Isi | Butuh stack jalan? |
|---|---|---|
| `tests/test_quality.py` | aturan V1–V6, test 7 baris (hitung manual), performance 100.000 baris | tidak |
| `tests/test_stream_window.py` | window 1 menit, alert > 35 °C, notifikasi Telegram | tidak |
| `tests/test_ingestion.py` | Gateway API & MQTT (sumber sama), pagination, retry, schema & constraint DB | ya |
| `tests/test_pipeline.py` | pipeline batch & stream, batch melengkapi data yang hilang di MQTT, karantina, gagal, idempotent, latency | ya |
| `tests/test_report_api.py` | API key, user read-only, SQL injection, end-to-end | ya |

Test yang butuh stack otomatis di-skip kalau stack belum jalan. Test alert butuh stack sudah jalan ±4 menit, test "batch melengkapi stream" ±90 detik.

## 8. Demo & skenario

**Gangguan sumber API (failure handling)**
```bash
python -m pipeline.batch            # run batch normal tanpa Airflow
python -m pipeline.batch error500   # sumber error terus → retry 2, 4, 8 detik → FAILED + notifikasi
```
Atau ubah `FAULT_MODE=flaky` di `.env`, jalankan `docker compose up -d gateway-api`, lalu trigger DAG di Airflow. Kembalikan ke `none` setelah demo.

**Notifikasi Telegram (opsional)**
1. Di Telegram, chat **@BotFather** → `/newbot` → salin token
2. Kirim pesan apa saja ke bot barumu, lalu chat **@userinfobot** untuk melihat chat ID-mu
3. Isi `TELEGRAM_BOT_TOKEN` dan `TELEGRAM_CHAT_ID` di `.env`, lalu `docker compose up -d`

Tanpa Telegram, notifikasi tetap tercatat di log (`docker compose logs stream-consumer airflow`).

## 9. Mematikan

```bash
docker compose down       # matikan, data tetap tersimpan
docker compose down -v    # matikan dan hapus semua data (database dibuat ulang saat up berikutnya)
```

---

## Struktur folder

```
db/                  skema database, data awal, user read-only
mosquitto/config/    konfigurasi broker MQTT
gateway_api/         riwayat sensor untuk jalur batch (REST API berhalaman)
simulator/           sensor: kirim MQTT (stream) + catat riwayat (batch)
ingestion/           ambil data API → raw, ambil data Open-Meteo
quality.py           aturan kualitas data V1–V6
pipeline/            langkah-langkah pipeline batch
dags/                DAG Airflow
stream_consumer/     pemroses stream: validasi, window, alert
report_api/          API laporan
grafana/             datasource + dashboard (otomatis ter-load)
monitoring/          notifikasi Telegram
tests/               pengujian
docs/                catatan tim & format data
```

Detail format data dan pembagian tugas ada di [docs/CATATAN_TIM.md](docs/CATATAN_TIM.md).

## Kalau ada masalah

| Masalah | Solusi |
|---|---|
| `port is already allocated` (5432 / 1883 / 3000 / 8000 / 8001 / 8080) | Ada program lain yang memakai port itu, misalnya PostgreSQL yang terinstall di laptop. Matikan program itu, atau ganti angka kiri di `ports` pada `docker-compose.yml` (misal `"5433:5432"`). |
| `Cannot connect to the Docker daemon` | Docker Desktop belum dibuka / belum *running*. |
| Airflow: daftar DAG kosong ("No results") | Tombol filter **Running** atau **Failed** di atas tabel sedang aktif (warna biru). Klik tombol itu sekali lagi supaya mati, atau buka http://localhost:8080/home?lastrun=all_states |
| Airflow: login admin ditolak | Jalankan `docker compose up -d` lagi. Saat start, Airflow selalu membuat user admin & menyamakan password dengan `.env`. Cek dengan `docker compose logs airflow`. |
| Airflow lama tidak `healthy` / container mati sendiri | RAM Docker kurang. Docker Desktop → Settings → Resources → Memory minimal 4 GB. |
| `curl` di PowerShell error aneh | Pakai `curl.exe`. |
| Mengubah file di `db/` tapi database tidak berubah | File `db/` hanya dijalankan saat database pertama dibuat. Jalankan `docker compose down -v` lalu `docker compose up -d`. |
| Grafana / Report API: `database tidak tersedia` setelah ganti `REPORT_DB_PASSWORD` | Password user read-only dibuat saat database pertama dibuat. Jalankan `docker compose down -v` lalu `up -d` lagi. |
| Panel "suhu luar Malang" kosong | Open-Meteo butuh internet dan baru diambil saat DAG jalan. Trigger DAG di Airflow. |
| Test di-skip | Stack belum jalan. Jalankan langkah 4 dulu. |
| Masih ada data lama E007–E306 di database | Itu data dummy versi lama. Jalankan `docker compose down -v` lalu `docker compose up -d --build`. |
