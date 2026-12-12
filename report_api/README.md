# report_api/  (Orang 3 - Hilir)

Report API + API key, role DB read-only, notifikasi Telegram, logging/monitoring.
Baca dari `processed.hourly_room_avg`, `processed.reading`, `processed.outdoor_temp`, `ops.alert`, `ops.pipeline_run`.
Untuk demo gagal: set `FAULT_MODE=timeout|error500|flaky` di .env lalu `docker compose up -d gateway-api`.
