# pid-suhu-pipeline
Final project PID – End-to-End Data Pipeline Monitoring Suhu Ruang
# 1. Konfigurasi
cp .env.example .env          # edit semua password
set -a; source .env; set +a

# 2. Password file MQTT (sekali saja; warning permission Mosquitto itu normal)
docker run --rm -v "$PWD/mosquitto/config:/mosquitto/config" eclipse-mosquitto:2.0.18 \
  mosquitto_passwd -b -c /mosquitto/config/passwd "$MQTT_USER" "$MQTT_PASSWORD"

# 3. Jalankan
docker compose up -d --build
docker compose ps

# 4. Unit test (di laptop, butuh Python 3.11)
pip install -r requirements.txt pytest
PYTHONPATH=. pytest tests/ -v
