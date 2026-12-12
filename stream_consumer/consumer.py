"""
Stream consumer: MQTT -> PostgreSQL + window + alert
===================================================
1. Subscribe  sensors/#  di Mosquitto (QoS 1, wajib login)
2. Simpan payload APA ADANYA ke raw.stream_reading
3. Cek kualitas dengan quality.py (V1-V6, sama dengan jalur batch)
     lolos -> processed.reading (source='stream')
     gagal -> ops.quarantine (source='stream')
4. Tumbling window 1 menit per ruang (berdasarkan timestamp sensor):
     setelah window ditutup (+ jeda GRACE detik untuk data telat), hitung rata-rata
     -> processed.stream_window
     -> kalau rata-rata > ALERT_THRESHOLD (35 °C): ops.alert + notifikasi Telegram
"""
from __future__ import annotations

import json
import os
import signal
import threading
import time
from collections import OrderedDict
from datetime import datetime, timedelta

import quality
from monitoring.notify import send_telegram

WIB = quality.WIB
MQTT_HOST = os.getenv("MQTT_HOST", "mosquitto")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
MQTT_USER = os.getenv("MQTT_USER", "sensor")
MQTT_PASSWORD = os.getenv("MQTT_PASSWORD", "sensorpass")
TOPIC = os.getenv("MQTT_TOPIC", "sensors/#")
WINDOW = timedelta(seconds=int(os.getenv("WINDOW_SECONDS", "60")))
GRACE = timedelta(seconds=int(os.getenv("GRACE_SECONDS", "5")))
ALERT_THRESHOLD = float(os.getenv("ALERT_THRESHOLD", "35"))
SEEN_MAX = 50_000  # batas memori daftar event_id yang sudah diterima


def window_start(ts: datetime, size: timedelta = WINDOW) -> datetime:
    epoch = ts.timestamp()
    sec = size.total_seconds()
    return datetime.fromtimestamp(epoch - (epoch % sec), tz=WIB)


class WindowAggregator:
    """Tumbling window per ruang. Tidak tergantung DB/MQTT supaya mudah dites."""

    def __init__(self, size: timedelta = WINDOW, grace: timedelta = GRACE, threshold: float = ALERT_THRESHOLD):
        self.size, self.grace, self.threshold = size, grace, threshold
        self.buf: dict[tuple[str, datetime], list[float]] = {}
        self.late = 0

    def add(self, room_id: str, ts: datetime, temp: float, now: datetime) -> bool:
        ws = window_start(ts, self.size)
        if ws + self.size + self.grace <= now:  # window sudah ditutup -> data telat
            self.late += 1
            return False
        self.buf.setdefault((room_id, ws), []).append(temp)
        return True

    def close_ready(self, now: datetime) -> list[dict]:
        """Tutup window yang sudah lewat. Return daftar hasil window (+ flag alert)."""
        out = []
        for key in sorted(k for k in self.buf if k[1] + self.size + self.grace <= now):
            temps = self.buf.pop(key)
            avg = round(sum(temps) / len(temps), 2)
            out.append({"room_id": key[0], "window_start": key[1], "n": len(temps), "avg": avg,
                        "max": round(max(temps), 2), "alert": avg > self.threshold})
        return out


class Consumer:
    def __init__(self):
        from ingestion.db import get_conn
        self.conn = get_conn()
        self.conn.autocommit = True
        self.lock = threading.Lock()
        self.agg = WindowAggregator()
        self.seen: OrderedDict[str, None] = OrderedDict()
        self.device_room: dict[str, str] = {}
        self.devices_loaded_at = 0.0
        self.stats = {"received": 0, "valid": 0, "quarantined": 0, "alerts": 0}

    def devices(self) -> dict[str, str]:
        if time.time() - self.devices_loaded_at > 60:  # refresh master.device tiap menit
            with self.conn.cursor() as cur:
                cur.execute("SELECT device_id, room_id FROM master.device")
                self.device_room = dict(cur.fetchall())
            self.devices_loaded_at = time.time()
        return self.device_room

    def handle(self, topic: str, raw_payload: bytes) -> None:
        now = datetime.now(WIB)
        text = raw_payload.decode("utf-8", errors="replace")
        try:
            payload = json.loads(text)
        except json.JSONDecodeError:
            payload = None
        with self.lock, self.conn.cursor() as cur:
            self.stats["received"] += 1
            cur.execute("INSERT INTO raw.stream_reading (topic, payload) VALUES (%s, %s)",
                        (topic, json.dumps(payload if isinstance(payload, dict) else {"_raw": text})))
            row = payload if isinstance(payload, dict) else {}
            eid = str(row.get("event_id", "")).strip()
            seen = {eid} if eid in self.seen else set()
            res = quality.run_quality([row], self.devices(), now=now, seen=seen)
            for clean in res.valid:
                cur.execute(
                    """INSERT INTO processed.reading (event_id, device_id, room_id, ts, temperature, source)
                       VALUES (%s,%s,%s,%s,%s,'stream') ON CONFLICT (event_id) DO NOTHING RETURNING event_id""",
                    (clean["event_id"], clean["device_id"], clean["room_id"], clean["ts"], clean["temperature"]),
                )
                if cur.fetchone() is None:  # sudah ada di DB -> duplikat
                    res.rejected.append(quality.Rejected("V5", quality.RULES["V5"], row))
                    continue
                self._remember(clean["event_id"])
                self.stats["valid"] += 1
                self.agg.add(clean["room_id"], clean["ts"], clean["temperature"], now)
            for rj in res.rejected:
                self.stats["quarantined"] += 1
                cur.execute(
                    """INSERT INTO ops.quarantine (source, batch_id, event_id, rule, reason, payload)
                       VALUES ('stream', %s, %s, %s, %s, %s)""",
                    (topic, str(row.get("event_id")) if row.get("event_id") is not None else None,
                     rj.rule, rj.reason, json.dumps(row if row else {"_raw": text})),
                )
                print(f"[consumer] KARANTINA {rj.rule} ({rj.reason}) {topic} {text}", flush=True)

    def _remember(self, event_id: str) -> None:
        self.seen[event_id] = None
        if len(self.seen) > SEEN_MAX:
            self.seen.popitem(last=False)

    def flush_windows(self) -> None:
        with self.lock, self.conn.cursor() as cur:
            for w in self.agg.close_ready(datetime.now(WIB)):
                cur.execute(
                    """INSERT INTO processed.stream_window (room_id, window_start, n_readings, avg_temp, max_temp)
                       VALUES (%s,%s,%s,%s,%s) ON CONFLICT (room_id, window_start) DO UPDATE
                       SET n_readings=EXCLUDED.n_readings, avg_temp=EXCLUDED.avg_temp, max_temp=EXCLUDED.max_temp""",
                    (w["room_id"], w["window_start"], w["n"], w["avg"], w["max"]),
                )
                if w["alert"]:
                    self.stats["alerts"] += 1
                    cur.execute(
                        "INSERT INTO ops.alert (room_id, window_start, avg_temp, threshold) VALUES (%s,%s,%s,%s)",
                        (w["room_id"], w["window_start"], w["avg"], self.agg.threshold),
                    )
                    msg = (f"🔥 ALERT suhu ruang {w['room_id']}: rata-rata {w['avg']} °C "
                           f"(> {self.agg.threshold:g} °C) pada {w['window_start']:%H:%M}-"
                           f"{(w['window_start'] + self.agg.size):%H:%M} WIB")
                    print(f"[consumer] {msg}", flush=True)
                    send_telegram(msg)
                else:
                    print(f"[consumer] window {w['room_id']} {w['window_start']:%H:%M} avg={w['avg']} n={w['n']}",
                          flush=True)


def main():
    import paho.mqtt.client as mqtt

    for attempt in range(30):  # tunggu Postgres siap
        try:
            c = Consumer()
            break
        except Exception as e:  # noqa: BLE001
            print(f"[consumer] DB belum siap ({e}), coba lagi", flush=True)
            time.sleep(2)
    else:
        raise SystemExit("DB tidak bisa dihubungi")

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="stream-consumer", clean_session=False)
    client.username_pw_set(MQTT_USER, MQTT_PASSWORD)

    def on_connect(cl, _u, _f, rc, _p):
        print(f"[consumer] terhubung ke MQTT rc={rc}, subscribe {TOPIC}", flush=True)
        cl.subscribe(TOPIC, qos=1)

    def on_message(_cl, _u, msg):
        try:
            c.handle(msg.topic, msg.payload)
        except Exception as e:  # noqa: BLE001 - satu pesan rusak tidak boleh mematikan consumer
            print(f"[consumer] ERROR memproses pesan {msg.topic}: {e}", flush=True)

    client.on_connect = on_connect
    client.on_message = on_message
    client.reconnect_delay_set(1, 30)
    client.connect(MQTT_HOST, MQTT_PORT, keepalive=60)
    client.loop_start()

    stop = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    last_stat = time.time()
    while not stop.is_set():
        stop.wait(5)
        c.flush_windows()
        if time.time() - last_stat >= 60:
            print(f"[consumer] statistik {c.stats} late={c.agg.late}", flush=True)
            last_stat = time.time()
    client.loop_stop()


if __name__ == "__main__":
    main()
