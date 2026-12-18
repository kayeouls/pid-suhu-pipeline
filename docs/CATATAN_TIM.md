# Catatan tim

## Pembagian tugas & file

Setiap anggota menjelaskan file miliknya saat demo.

### Orang 1 - Hulu (sumber data & penyimpanan)
| File | Isi |
|---|---|
| `db/schema.sql` | 4 schema: `master` (ruang, perangkat), `raw` (data apa adanya), `processed` (data bersih), `ops` (karantina, log, alert). Constraint CHECK/FK/PK = lapisan kualitas kedua |
| `simulator/sensor_sim.py` | SATU set sensor (4 sensor, ±2 detik, interval acak). Tiap pembacaan: kirim MQTT (stream) + catat ke riwayat (batch). 5% pesan MQTT sengaja hilang, R103 kepanasan berkala, fault injection 10% |
| `gateway_api/app.py` | Riwayat server IoT (jalur batch): sajikan riwayat sensor yang sama, berhalaman, token `X-API-Token`, mode fault `timeout/error500/flaky` |
| `mosquitto/config/mosquitto.conf` | Broker MQTT, wajib login |
| `ingestion/api_extract.py` | Ambil semua halaman → `raw.api_reading`, retry 2/4/8 detik, 401 langsung berhenti, log per halaman |
| `ingestion/open_meteo.py` | Sumber 4: suhu luar Malang dari Open-Meteo |
| `docker-compose.yml` (bagian postgres, mosquitto, gateway-api, simulator), `.env.example` | Infrastruktur dasar |
| `tests/test_ingestion.py` | Functional ingestion, integrasi sumber ke DB |

**Demo:** data mengalir (MQTT live `mosquitto_sub`, API berhalaman dengan/tanpa token, halaman kosong), dan `SELECT source, count(*) FROM processed.reading GROUP BY 1` untuk menunjukkan data yang dilengkapi batch.

---

## Kenapa ada 2 jalur (batch + stream)?

Revisi setelah masukan dosen saat demo: dulu batch dan stream memakai 2 data dummy terpisah. Sekarang **satu set sensor**, datanya diambil lewat 2 jalan:

| | Stream (MQTT) | Batch (Gateway API + Airflow) |
|---|---|---|
| Tujuan | **Cepat**: dashboard live + alert kepanasan dalam ±1 menit | **Lengkap**: laporan per jam yang tidak bolong |
| Kelemahan | Pesan bisa hilang (sinyal putus, consumer mati/restart) | Lambat (tiap jam) |
| Data | Pembacaan sensor saat itu juga | Riwayat pembacaan yang sama, disimpan server IoT |

- `event_id` sama di dua jalur → dedup di `processed.reading` (PK `event_id`), data tidak dobel. Event yang sudah masuk lewat stream dilewati batch (`already_loaded`).
- Untuk membuktikan fungsi batch, simulator sengaja tidak mengirim 5% pesan lewat MQTT (`[drop]` di log simulator). Data itu masuk lewat batch dengan `source = 'api'`. Data yang dikirim sebelum stream consumer menyala juga terisi dengan cara yang sama.
- Volume tidak lagi sama tiap periode: interval acak (1–3 detik), pesan hilang & data rusak acak.

### Kayla - Tengah (pemrosesan)
| File | Isi |
|---|---|
| `quality.py` | Aturan V1–V6, dipakai jalur batch & stream |
| `pipeline/batch.py` | Langkah batch: extract → validasi → dedup → join → upsert → agregasi per jam, catat `ops.pipeline_run` |
| `dags/batch_suhu_dag.py` | DAG Airflow `batch_suhu_per_jam`, tiap jam, callback gagal → FAILED + Telegram |
| `stream_consumer/consumer.py` | MQTT → raw → validasi → processed / karantina, tumbling window 1 menit, alert > 35 °C |
| `docker-compose.yml` (bagian airflow, airflow-scheduler, stream-consumer) | |
| `tests/test_quality.py`, `tests/test_stream_window.py`, `tests/test_pipeline.py` | Data quality (termasuk test 7 baris), performance, window & alert, integrasi pipeline |

**Demo:** trigger DAG di Airflow, tunjukkan data sebelum (`raw`) / sesudah (`processed`), isi `ops.quarantine`.

### Orang 3 - Hilir (penyajian, keamanan, monitoring)
| File | Isi |
|---|---|
| `report_api/app.py` | Report API, wajib `X-API-Key`, input divalidasi, log tiap request, endpoint `/metrics` |
| `db/setup.sh` | User DB read-only `report_reader` (tidak bisa ubah data, tidak bisa baca `raw`) + database airflow, dijalankan service `db-setup` tiap start |
| `grafana/provisioning/`, `grafana/dashboards/suhu_ruang.json` | Datasource (pakai user read-only) & dashboard otomatis ter-load |
| `monitoring/notify.py` | Notifikasi Telegram saat run gagal & saat alert |
| `docker-compose.yml` (bagian report-api, grafana) | |
| `tests/test_report_api.py` | Security (API key, read-only, SQL injection), failure, end-to-end |

**Demo:** dashboard Grafana, Report API dengan/tanpa key, demo gagal (`FAULT_MODE=error500` atau `python -m pipeline.batch error500`).

---

## Aturan kualitas data (quality.py)

| Aturan | Cek | Alasan karantina |
|---|---|---|
| V1 | semua field wajib ada & tidak kosong | data tidak lengkap |
| V2 | `event_id` = huruf E + angka | format ID salah |
| V3 | timestamp ISO 8601 valid & tidak di masa depan (toleransi 5 menit) | waktu tidak valid |
| V4 | suhu berupa angka, -10 s/d 60 °C | suhu tidak valid |
| V5 | `event_id` belum pernah diterima (simpan yang pertama) | duplikat |
| V6 | `device_id` ada di `master.device` | perangkat belum terdaftar |

Urutan: V1–V4 (validasi) → V5 (dedup) → V6 (join), sama dengan flowchart tahap 1.
Hasil 7 baris uji tahap 1: 7 → 6 → 5 → 4 baris, R101 = 30 °C (3 data), R102 = 27 °C (1 data).

## Format data

**Gateway API**: `GET /readings?page=N&size=200` (size maks 1000), header `X-API-Token`
- Respon: `{"page","size","count","data":[{"event_id","device_id","timestamp","temperature"}]}`
- Isi = 7 baris uji tahap 1 (E001–E006, supaya hitung manual tahap 1 tetap bisa diuji) + riwayat sensor jam ini & jam sebelumnya (maks ±2 jam). Pembacaan yang baru < 30 detik belum ditampilkan. `count: 0` = data habis.
- Riwayat ditulis simulator ke volume Docker `sensorhistory` (1 file JSONL per jam, disimpan 3 jam).

**MQTT**: topik `sensors/{room_id}/{device_id}/temperature`, QoS 1, JSON
`{"event_id":"E179...","device_id":"D001","timestamp":"2026-12-12T16:10:46+07:00","temperature":29.1}`
Fault injection: `invalid_temp` (999), `unknown_device` (D099), `future_ts`, `missing_field`, `duplicate`, `bad_id`.
Semua kecuali `duplicate` berasal dari sensor, jadi ada di kedua jalur (dikarantina dengan `source` api & stream). `duplicate` = kirim ulang di MQTT saja.

**Report API** (`X-API-Key`): `/rooms`, `/report/hourly`, `/report/summary`, `/readings/latest`, `/alerts`, `/outdoor`, `/quality/quarantine`, `/pipeline/runs`, `/metrics`.

## Tabel database

| Schema | Tabel | Isi |
|---|---|---|
| master | room, device | R101–R103, D001–D004 (D099 sengaja tidak terdaftar) |
| raw | api_reading, stream_reading, outdoor_weather | data apa adanya, termasuk yang rusak |
| processed | reading | data bersih dari api & stream (+ `ingested_at` untuk ukur latency) |
| processed | hourly_room_avg | laporan rata-rata per ruang per jam (batch) |
| processed | stream_window | rata-rata per ruang per menit (stream) |
| processed | outdoor_temp | suhu luar Malang per jam |
| ops | quarantine | data yang ditolak + aturan + alasan |
| ops | pipeline_run | status tiap run batch (SUCCESS / SUCCESS_NO_DATA / FAILED) |
| ops | ingestion_log | log per halaman API (tanpa token) |
| ops | alert | alert suhu > 35 °C |

## Status pengujian (dijalankan di Linux + Docker, 15 Des 2026)

107 test lulus (termasuk test baru: Gateway API berisi event yang sama dengan stream, dan batch melengkapi event yang hilang di MQTT tanpa dobel). DAG `batch_suhu_per_jam` & `python -m pipeline.batch error500` dicek manual. Yang **belum** diuji langsung:
- Pengambilan data asli dari Open-Meteo (jaringan penguji diblokir; bagian simpan ke DB diuji pakai data contoh)
- Pengiriman Telegram asli (diuji dengan tiruan; tanpa token hanya ditulis ke log)
- Perintah khusus Windows / PowerShell
