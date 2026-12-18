"""
Pengujian ingestion: Functional ingestion + Integrasi sumber ke DB.

Butuh stack jalan dulu:  docker compose up -d --build
Kalau stack belum jalan, semua test di file ini otomatis di-SKIP
(supaya test unit anggota lain tetap bisa jalan).

Jalankan:  PYTHONPATH=. pytest tests/test_ingestion.py -v
"""
import json
import os
import re
import threading
import time
import uuid
from datetime import datetime, timedelta, timezone

import paho.mqtt.client as mqtt
import psycopg2
import pytest
import requests

API = os.getenv("GATEWAY_URL", "http://localhost:8000")
TOKEN = os.getenv("GATEWAY_TOKEN", "dev-token")
H = {"X-API-Token": TOKEN}
MQTT_HOST = os.getenv("MQTT_TEST_HOST", "localhost")
MQTT_USER = os.getenv("MQTT_USER", "sensor")
MQTT_PASS = os.getenv("MQTT_PASSWORD", "sensorpass")
WIB = timezone(timedelta(hours=7))


def _stack_up() -> bool:
    try:
        return requests.get(f"{API}/health", timeout=2).ok
    except requests.RequestException:
        return False


pytestmark = pytest.mark.skipif(not _stack_up(), reason="stack belum jalan (docker compose up -d --build)")


def db():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "sensordb"),
        user=os.getenv("POSTGRES_USER", "pid"),
        password=os.getenv("POSTGRES_PASSWORD", "pidpass"),
    )


# ---------------------------------------------------------------- REST API
def test_health():
    r = requests.get(f"{API}/health", timeout=5).json()
    assert r["status"] == "ok" and r["stage1_rows"] == 7
    assert r["rows"] == 7 + r["sensor_rows"]


def test_auth_rejected_without_token():
    assert requests.get(f"{API}/readings", timeout=5).status_code == 401


def test_auth_rejected_wrong_token():
    r = requests.get(f"{API}/readings", headers={"X-API-Token": "salah"}, timeout=5)
    assert r.status_code == 401


def test_pagination_ends_with_empty_page():
    n0 = requests.get(f"{API}/health", timeout=5).json()["rows"]
    page, total = 1, 0
    while True:
        r = requests.get(f"{API}/readings", headers=H, params={"page": page, "size": 50}, timeout=10).json()
        if r["count"] == 0:
            break
        assert r["count"] == 50 or total + r["count"] >= n0  # halaman penuh, kecuali halaman terakhir
        total += r["count"]
        page += 1
    assert total >= n0 and page == total // 50 + (1 if total % 50 else 0) + 1


def test_page_99_is_empty():
    """Demo "data habis": halaman 99 (size default 200) kosong."""
    r = requests.get(f"{API}/readings", headers=H, params={"page": 99}, timeout=10).json()
    assert r["count"] == 0 and r["data"] == []


def test_stage1_rows_present():
    """7 baris uji manual tahap 1 ada di awal halaman 1, apa adanya (belum dibersihkan)."""
    data = requests.get(f"{API}/readings", headers=H, params={"page": 1, "size": 7}, timeout=5).json()["data"]
    assert [d["event_id"] for d in data] == ["E001", "E002", "E003", "E003", "E004", "E005", "E006"]
    assert data[4]["temperature"] == 999 and data[5]["device_id"] == "D099"


def _gateway_all() -> list[dict]:
    out, page = [], 1
    while True:
        r = requests.get(f"{API}/readings", headers=H, params={"page": page, "size": 1000}, timeout=10).json()
        if r["count"] == 0:
            return out
        out += r["data"]
        page += 1


def test_gateway_serves_same_sensor_events_as_stream():
    """Satu sumber: event yang lewat MQTT (stream) juga ada di riwayat Gateway API (batch)."""
    with db() as conn, conn.cursor() as cur:
        cur.execute("""SELECT event_id FROM processed.reading WHERE source='stream'
                       AND ingested_at BETWEEN now() - interval '30 minutes' AND now() - interval '45 seconds'
                       ORDER BY ingested_at DESC LIMIT 20""")
        stream_ids = {r[0] for r in cur.fetchall()}
    if not stream_ids:
        pytest.skip("stream belum punya data > 45 detik")
    gw = _gateway_all()
    gw_ids = {d.get("event_id") for d in gw}
    assert stream_ids <= gw_ids
    sensor_rows = [d for d in gw[7:] if isinstance(d.get("event_id"), str) and re.fullmatch(r"E\d+", d["event_id"])]
    assert sensor_rows and all(d["device_id"] in {"D001", "D002", "D003", "D004", "D099"} for d in sensor_rows)


def test_fault_error500():
    r = requests.get(f"{API}/readings", headers=H, params={"fault": "error500"}, timeout=5)
    assert r.status_code == 500


def test_fault_timeout():
    with pytest.raises(requests.Timeout):
        requests.get(f"{API}/readings", headers=H, params={"fault": "timeout"}, timeout=2)


# ---------------------------------------------------------------- MQTT
def _collect(seconds: float, user=MQTT_USER, pwd=MQTT_PASS):
    got, rc_holder = [], {}
    c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f"test-{uuid.uuid4().hex[:6]}")
    c.username_pw_set(user, pwd)
    c.on_connect = lambda cl, u, f, rc, p: (rc_holder.setdefault("rc", rc), cl.subscribe("sensors/#", qos=1))
    c.on_message = lambda cl, u, m: got.append(m)
    c.connect(MQTT_HOST, 1883)
    c.loop_start()
    time.sleep(seconds)
    c.loop_stop()
    c.disconnect()
    return got, rc_holder.get("rc")


def test_mqtt_message_arrives_within_5s():
    got, _ = _collect(5)
    assert len(got) >= 3  # 4 perangkat x tiap +-2 detik (interval acak, 5% sengaja hilang)


def test_mqtt_topic_and_payload_format():
    got, _ = _collect(5)
    topic_re = re.compile(r"^sensors/R\d{3}/D\d{3}/temperature$")
    assert all(topic_re.match(m.topic) for m in got)
    payloads = [json.loads(m.payload) for m in got]
    assert all({"event_id", "device_id", "timestamp"} <= p.keys() for p in payloads)


def test_mqtt_rejects_wrong_password():
    got, rc = _collect(2, user="sensor", pwd="salah")
    assert got == [] and rc is not None and rc.is_failure


# ---------------------------------------------------------------- Database
def test_master_seeded():
    with db() as conn, conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM master.device")
        assert cur.fetchone()[0] == 4
        cur.execute("SELECT count(*) FROM master.room")
        assert cur.fetchone()[0] == 3
        cur.execute("SELECT count(*) FROM master.device WHERE device_id = 'D099'")
        assert cur.fetchone()[0] == 0  # sengaja tidak terdaftar


def test_schemas_exist():
    with db() as conn, conn.cursor() as cur:
        cur.execute("SELECT schema_name FROM information_schema.schemata")
        names = {r[0] for r in cur.fetchall()}
    assert {"master", "raw", "processed", "ops"} <= names


@pytest.mark.parametrize("row", [
    ("E9001", "D001", "R101", 999, "api"),     # suhu di luar rentang -> CHECK
    ("E9002", "D099", "R101", 25, "api"),      # perangkat tidak terdaftar -> FK
    ("X-9003", "D001", "R101", 25, "api"),     # format event_id salah -> CHECK
])
def test_processed_constraints_reject_bad_rows(row):
    """Lapisan kualitas kedua: constraint DB menolak data kotor walau lolos dari kode."""
    conn = db()
    try:
        with pytest.raises(psycopg2.IntegrityError), conn.cursor() as cur:
            cur.execute(
                "INSERT INTO processed.reading (event_id, device_id, room_id, ts, temperature, source)"
                " VALUES (%s,%s,%s,now(),%s,%s)", row)
    finally:
        conn.rollback()
        conn.close()


# ------------------------------------------------- Integrasi sumber -> DB (raw)
def test_extract_api_to_raw():
    from ingestion.api_extract import extract_to_raw

    run_id = f"TEST-{uuid.uuid4().hex[:8]}"
    result = extract_to_raw(run_id=run_id)
    assert result["status"] == "SUCCESS" and result["rows"] >= 7 and result["pages"] >= 1
    with db() as conn, conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM raw.api_reading WHERE batch_id = %s", (run_id,))
        assert cur.fetchone()[0] == result["rows"]
        # data rusak tetap tersimpan apa adanya di raw
        cur.execute("SELECT temperature_raw FROM raw.api_reading WHERE batch_id=%s AND event_id='E004'", (run_id,))
        assert cur.fetchone()[0] == "999"
        cur.execute("SELECT count(*) FROM raw.api_reading WHERE batch_id=%s AND event_id='E003'", (run_id,))
        assert cur.fetchone()[0] == 2
        cur.execute("SELECT event, status FROM ops.ingestion_log WHERE run_id=%s ORDER BY page_no", (run_id,))
        log = cur.fetchall()
    assert log[-1] == ("EMPTY_PAGE", "SUCCESS") and len(log) == result["pages"] + 1


def test_extract_retries_then_fails_on_500():
    from ingestion.api_extract import SourceUnavailable, extract_to_raw

    run_id = f"TEST-{uuid.uuid4().hex[:8]}"
    waits = []
    with pytest.raises(SourceUnavailable):
        extract_to_raw(run_id=run_id, fault="error500", sleep=waits.append)
    assert waits == [2, 4, 8]  # exponential backoff
    with db() as conn, conn.cursor() as cur:
        cur.execute("SELECT attempt, status FROM ops.ingestion_log WHERE run_id=%s ORDER BY id", (run_id,))
        assert cur.fetchall() == [(0, "RETRY"), (1, "RETRY"), (2, "RETRY"), (3, "FAILED")]
        cur.execute("SELECT count(*) FROM raw.api_reading WHERE batch_id=%s", (run_id,))
        assert cur.fetchone()[0] == 0


def test_extract_stops_immediately_on_401(monkeypatch):
    import ingestion.api_extract as ex

    monkeypatch.setattr(ex, "TOKEN", "token-salah")
    run_id = f"TEST-{uuid.uuid4().hex[:8]}"
    with pytest.raises(ex.AuthError):
        ex.extract_to_raw(run_id=run_id, sleep=lambda s: pytest.fail("401 tidak boleh di-retry"))
    with db() as conn, conn.cursor() as cur:
        cur.execute("SELECT event, attempt, status FROM ops.ingestion_log WHERE run_id=%s", (run_id,))
        assert cur.fetchall() == [("AUTH_401", 0, "FAILED")]


def test_open_meteo_store_parses_payload():
    """Tanpa internet: pakai payload contoh format Open-Meteo."""
    from ingestion.open_meteo import store

    now = datetime.now(WIB).replace(minute=0, second=0, microsecond=0)
    times = [(now - timedelta(hours=h)).strftime("%Y-%m-%dT%H:%M") for h in (2, 1)]
    future = (now + timedelta(hours=3)).strftime("%Y-%m-%dT%H:%M")
    payload = {"hourly": {"time": times + [future], "temperature_2m": [23.4, None, 30.0]}}
    try:
        assert store(payload) == 1  # null & jam masa depan dibuang
    finally:  # bersihkan data uji supaya tidak tampil di dashboard
        with db() as conn, conn.cursor() as cur:
            cur.execute("DELETE FROM processed.outdoor_temp WHERE ts = %s", (now - timedelta(hours=2),))
            cur.execute("DELETE FROM raw.outdoor_weather WHERE NOT payload ? 'latitude'")
