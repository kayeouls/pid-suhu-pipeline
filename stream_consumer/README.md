# stream_consumer/  (Kayla - Tengah)

Subscribe `sensors/#` di broker `mosquitto:1883` (user/password = MQTT_USER / MQTT_PASSWORD di .env), simpan payload apa adanya ke `raw.stream_reading`, validasi pakai quality.py, simpan yang lolos ke `processed.reading` (source='stream'), yang gagal ke `ops.quarantine`, lalu window per ruang -> kalau rata-rata > 35 °C tulis ke `ops.alert`.

Ruang R103 dibuat kepanasan (36-40 °C) 1 menit tiap 3 menit oleh simulator, jadi alert pasti muncul saat demo.
