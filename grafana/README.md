# grafana/  (Orang 3 - Hilir)

Dashboard Grafana (provisioned JSON). Datasource PostgreSQL: host `postgres:5432`, db `sensordb`.
Panel yang disarankan: suhu live per ruang (processed.reading source='stream'), rata-rata per jam (processed.hourly_room_avg), suhu luar Malang (processed.outdoor_temp), daftar alert (ops.alert), jumlah karantina per aturan (ops.quarantine).
