# dags/  (Kayla - Tengah)

DAG batch Airflow: extract berhalaman -> validasi (quality.py V1-V6) -> dedup -> join master.device -> upsert processed.reading -> agregasi processed.hourly_room_avg.

Sudah disiapkan dari Hulu:
- `ingestion.api_extract.extract_to_raw(run_id)` = task extract (pagination + retry 2/4/8 detik + log ke `ops.ingestion_log`). Hasilnya ada di `raw.api_reading WHERE batch_id = run_id`.
- `ingestion.open_meteo.fetch_and_store()` = task opsional suhu luar Malang.
- Dari dalam container, pakai `GATEWAY_URL=http://gateway-api:8000` dan `POSTGRES_HOST=postgres`.
