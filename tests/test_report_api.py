"""
Test Report API: security (API key, role read-only, input validation) & end-to-end.
Butuh docker compose jalan.
"""
import os

import psycopg2
import pytest
import requests

from tests._util import GATEWAY, REPORT, db, needs

pytestmark = needs(GATEWAY, REPORT)
KEY = {"X-API-Key": os.getenv("REPORT_API_KEY", "report-key")}
ENDPOINTS = ["/rooms", "/report/hourly", "/report/summary", "/readings/latest", "/alerts",
             "/outdoor", "/quality/quarantine", "/pipeline/runs", "/metrics"]
READER_PASS = os.getenv("REPORT_DB_PASSWORD", "readerpass")


def get(path, headers=None, **params):
    return requests.get(f"{REPORT}{path}", headers=headers, params=params, timeout=10)


# ------------------------------------------------------------------ SECURITY
def test_health_is_public():
    assert get("/health").json()["status"] == "ok"


@pytest.mark.parametrize("path", ENDPOINTS)
def test_without_key_rejected(path):
    assert get(path).status_code == 401


@pytest.mark.parametrize("path", ENDPOINTS)
def test_wrong_key_rejected(path):
    assert get(path, headers={"X-API-Key": "salah"}).status_code == 401


@pytest.mark.parametrize("path", ENDPOINTS)
def test_with_key_ok(path):
    assert get(path, headers=KEY).status_code == 200


@pytest.mark.parametrize("params", [
    {"room_id": "R101' OR '1'='1"},     # percobaan SQL injection
    {"room_id": "R1"},
    {"hours": "-1"},
    {"hours": "abc"},
])
def test_invalid_input_rejected(params):
    assert get("/report/hourly", headers=KEY, **params).status_code == 422


def _reader():
    return psycopg2.connect(host=os.getenv("POSTGRES_HOST", "localhost"), dbname=os.getenv("POSTGRES_DB", "sensordb"),
                            user="report_reader", password=READER_PASS)


@pytest.mark.parametrize("sql", [
    "INSERT INTO ops.alert (room_id, avg_temp) VALUES ('R101', 99)",
    "DELETE FROM processed.reading",
    "UPDATE master.device SET room_id='R102'",
    "DROP TABLE processed.hourly_room_avg",
])
def test_read_only_role_cannot_modify(sql):
    conn = _reader()
    try:
        with pytest.raises(psycopg2.Error), conn.cursor() as cur:
            cur.execute(sql)
    finally:
        conn.rollback()
        conn.close()


def test_read_only_role_cannot_read_raw():
    conn = _reader()
    try:
        with pytest.raises(psycopg2.errors.InsufficientPrivilege), conn.cursor() as cur:
            cur.execute("SELECT * FROM raw.api_reading LIMIT 1")
    finally:
        conn.close()


def test_read_only_role_can_read_processed():
    with _reader() as conn, conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM processed.reading")
        assert cur.fetchone()[0] >= 0


def test_gateway_rejects_unknown_fault_mode():
    r = requests.get(f"{GATEWAY}/readings", headers={"X-API-Token": os.getenv("GATEWAY_TOKEN", "dev-token")},
                     params={"fault": "hack"}, timeout=5)
    assert r.status_code == 400


# ------------------------------------------------------------------ END-TO-END
def test_e2e_batch_report_matches_manual():
    """Sumber API -> pipeline batch -> processed -> Report API: hasil = hitung manual tahap 1."""
    from pipeline.batch import run

    assert run()["status"] == "SUCCESS"
    rows = get("/report/summary", headers=KEY, source="api",
               date_from="2026-11-16T00:00:00+07:00", date_to="2026-11-17T00:00:00+07:00").json()
    got = {r["room_id"]: (r["n_readings"], float(r["avg_temp"])) for r in rows}
    assert got == {"R101": (3, 30.0), "R102": (1, 27.0)}


def test_e2e_hourly_report_available():
    rows = get("/report/hourly", headers=KEY, hours=24 * 31).json()
    assert any(r["room_id"] == "R101" for r in rows)


def test_e2e_stream_latest_reading_per_room():
    """Sensor -> MQTT -> consumer -> processed -> Report API, data terbaru < 30 detik."""
    from datetime import datetime, timedelta, timezone

    rows = {r["room_id"]: r for r in get("/readings/latest", headers=KEY).json()}
    assert {"R101", "R102", "R103"} <= rows.keys()
    now = datetime.now(timezone.utc)
    for room in ("R101", "R102", "R103"):
        ts = datetime.fromisoformat(rows[room]["ts"])
        assert now - ts < timedelta(seconds=30), room


def test_metrics_monitoring():
    m = get("/metrics", headers=KEY).json()
    assert m["stream"]["readings_last_minute"] > 0
    assert m["last_batch_run"] is not None
