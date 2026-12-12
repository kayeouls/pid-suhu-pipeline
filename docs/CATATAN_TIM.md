# Catatan tim

## Pembagian tugas & file

Setiap anggota menjelaskan file miliknya saat demo.

### Orang 1 - Nazwa (sumber data & penyimpanan)
| File | Isi |
|---|---|
| `db/schema.sql` | 4 schema: `master` (ruang, perangkat), `raw` (data apa adanya), `processed` (data bersih), `ops` (karantina, log, alert). Constraint CHECK/FK/PK = lapisan kualitas kedua |
| `gateway_api/app.py` | Sumber 1 (batch): REST API berhalaman, token `X-API-Token`, mode fault `timeout/error500/flaky` |
| `simulator/sensor_sim.py` | Sumber 2 (stream): 4 sensor, tiap 2 detik, R103 kepanasan berkala, fault injection 10% |
| `mosquitto/config/mosquitto.conf` | Broker MQTT, wajib login |
| `ingestion/api_extract.py` | Ambil semua halaman → `raw.api_reading`, retry 2/4/8 detik, 401 langsung berhenti, log per halaman |
| `ingestion/open_meteo.py` | Sumber 4: suhu luar Malang dari Open-Meteo |
| `docker-compose.yml` (bagian postgres, mosquitto, gateway-api, simulator), `.env.example` | Infrastruktur dasar |
| `tests/test_ingestion.py` | Functional ingestion, integrasi sumber ke DB |

**Demo:** data mengalir (MQTT live `mosquitto_sub`, API berhalaman dengan/tanpa token, halaman kosong).

### Kayla - Tengah (pemrosesan)
| File | Isi |
|---|---|
| `quality.py` | Aturan V1–V6, dipakai jalur batch & stream |
| `pipeline/batch.py` | Langkah batch: extract → validasi → dedup → join → upsert → agregasi per jam, catat `ops.pipeline_run` |
| `dags/batch_suhu_dag.py` | DAG Airflow `batch_suhu_per_jam`, tiap jam, callback gagal → FAILED + Telegram |
| `stream_consumer/consumer.py` | MQTT → raw → validasi → processed / karantina, tumbling window 1 menit, alert > 35 °C |
| `docker-compose.yml` (bagian airflow, stream-consumer) | |
| `tests/test_quality.py`, `tests/test_stream_window.py`, `tests/test_pipeline.py` | Data quality (termasuk test 7 baris), performance, window & alert, integrasi pipeline |

**Demo:** trigger DAG di Airflow, tunjukkan data sebelum (`raw`) / sesudah (`processed`), isi `ops.quarantine`.

### Orang 3 - Fira (penyajian, keamanan, monitoring)
| File | Isi |
|---|---|
| `report_api/app.py` | Report API, wajib `X-API-Key`, input divalidasi, log tiap request, endpoint `/metrics` |
| `db/02_roles_and_airflow.sh` | User DB read-only `report_reader` (tidak bisa ubah data, tidak bisa baca `raw`) |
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

**Gateway API**: `GET /readings?page=N&size=50`, header `X-API-Token`
- Respon: `{"page","size","count","data":[{"event_id","device_id","timestamp","temperature"}]}`
- 307 baris = 7 baris uji tahap 1 (E001–E006) + 300 baris sintetis. `count: 0` = data habis.

**MQTT**: topik `sensors/{room_id}/{device_id}/temperature`, QoS 1, JSON
`{"event_id":"E179...","device_id":"D001","timestamp":"2026-12-12T16:10:46+07:00","temperature":29.1}`
Fault injection: `invalid_temp` (999), `unknown_device` (D099), `future_ts`, `missing_field`, `duplicate`, `bad_id`.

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

## Status pengujian (dijalankan di Linux + Docker, 12 Des 2026)

Semua test lulus. Yang **belum** diuji langsung:
- Pengambilan data asli dari Open-Meteo (jaringan penguji diblokir; bagian simpan ke DB diuji pakai data contoh)
- Pengiriman Telegram asli (diuji dengan tiruan; tanpa token hanya ditulis ke log)
- Perintah khusus Windows / PowerShell
