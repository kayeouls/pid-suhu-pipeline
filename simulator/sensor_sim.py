"""
Sensor Simulator MQTT  |  Bagian Orang 1 (Hulu)
================================================
Sumber 2 (STREAM): tiap INTERVAL detik (default 2), setiap perangkat
mengirim 1 pembacaan suhu ke broker Mosquitto.

Topik   : sensors/{room_id}/{device_id}/temperature
Payload : {"event_id","device_id","timestamp","temperature"}  (JSON, QoS 1)

Skenario panas: ruang HOT_ROOM (default R103) kepanasan 36-40 °C
selama 1 menit setiap 3 menit -> memicu alert > 35 °C di stream consumer.

Fault injection (FAULT_RATE, default 10%) supaya aturan kualitas bisa didemokan:
  invalid_temp   -> temperature = 999
  unknown_device -> device_id = D099 (tidak terdaftar)
  future_ts      -> timestamp besok
  missing_field  -> field temperature dihapus
  duplicate      -> kirim ulang pesan sebelumnya (event_id sama)
  bad_id         -> event_id tidak berformat E+angka
"""
import json
import os
import random
import time
from datetime import datetime, timedelta, timezone

import paho.mqtt.client as mqtt

HOST = os.getenv("MQTT_HOST", "mosquitto")
PORT = int(os.getenv("MQTT_PORT", "1883"))
USER = os.getenv("MQTT_USER", "sensor")
PWD = os.getenv("MQTT_PASSWORD", "sensorpass")
INTERVAL = float(os.getenv("INTERVAL", "2"))
FAULT_RATE = float(os.getenv("FAULT_RATE", "0.1"))
HOT_ROOM = os.getenv("HOT_ROOM", "R103")
WIB = timezone(timedelta(hours=7))
DEVICES = {"D001": "R101", "D002": "R101", "D003": "R102", "D004": "R103"}
FAULTS = ["invalid_temp", "unknown_device", "future_ts", "missing_field", "duplicate", "bad_id"]


def connect() -> mqtt.Client:
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="sensor-sim")
    client.username_pw_set(USER, PWD)
    for attempt in range(1, 31):  # tunggu broker siap, maks +-60 detik
        try:
            client.connect(HOST, PORT, keepalive=60)
            client.loop_start()
            print(f"[sim] terhubung ke {HOST}:{PORT} sebagai '{USER}'", flush=True)
            return client
        except OSError as e:
            print(f"[sim] broker belum siap ({e}), coba lagi {attempt}/30", flush=True)
            time.sleep(2)
    raise SystemExit("[sim] gagal konek ke broker MQTT")


def make_reading(seq: int, dev: str, room: str) -> dict:
    temp = random.gauss(29, 1.5)
    if room == HOT_ROOM and (time.time() // 60) % 3 == 0:  # 1 menit panas tiap 3 menit
        temp = random.uniform(36, 40)
    return {
        "event_id": f"E{int(time.time())}{seq:05d}",
        "device_id": dev,
        "timestamp": datetime.now(WIB).isoformat(timespec="seconds"),
        "temperature": round(temp, 2),
    }


def inject_fault(msg: dict, last: dict | None, seq: int):
    fault = random.choice(FAULTS)
    if fault == "duplicate" and last is None:
        fault = "invalid_temp"
    if fault == "invalid_temp":
        msg["temperature"] = 999
    elif fault == "unknown_device":
        msg["device_id"] = "D099"
    elif fault == "future_ts":
        msg["timestamp"] = (datetime.now(WIB) + timedelta(days=1)).isoformat(timespec="seconds")
    elif fault == "missing_field":
        msg.pop("temperature")
    elif fault == "bad_id":
        msg["event_id"] = f"X-{seq}"
    elif fault == "duplicate":
        msg = dict(last)
    return msg, fault


def main():
    client = connect()
    seq, last = 0, None
    while True:
        for dev, room in DEVICES.items():
            seq += 1
            msg = make_reading(seq, dev, room)
            topic = f"sensors/{room}/{dev}/temperature"
            fault = None
            if random.random() < FAULT_RATE:
                msg, fault = inject_fault(msg, last and last[1], seq)
                if fault == "duplicate":
                    topic = last[0]  # kirim ulang persis: topik & payload sama
            client.publish(topic, json.dumps(msg), qos=1)
            print(f"[pub] {topic} {json.dumps(msg)} fault={fault}", flush=True)
            last = (topic, msg)
        time.sleep(INTERVAL)


if __name__ == "__main__":
    main()
