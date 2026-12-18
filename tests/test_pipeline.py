"""
Test integrasi pipeline batch & stream (butuh docker compose jalan).
Mencakup: integration, data quality di DB, failure handling, performance.
"""
import time

import pytest

from tests._util import GATEWAY, db, needs, scalar

pytestmark = needs(GATEWAY)


def _hourly_snapshot():
    with db() as conn, conn.cursor() as cur:
        cur.execute("SELECT room_id, hour_start, n_readings, avg_temp FROM processed.hourly_room_avg ORDER BY 1, 2")
        return cur.fetchall()


# ------------------------------------------------------------------ BATCH
def test_batch_run_success_and_quarantine():
    from pipeline.batch import run

    t0 = time.perf_counter()
    res = run()
    elapsed = time.perf_counter() - t0
    print(f"\n[performance] 1 run batch ({res['rows_in']} baris) selesai dalam {elapsed:.2f} s")
    assert res["status"] == "SUCCESS" and res["rows_in"] >= 7
    assert res["quarantined"] >= 3  # minimal E003 duplikat, E004 suhu 999, E005 D099 (+ data rusak sensor)
    assert elapsed < 60
    with db() as conn, conn.cursor() as cur:
        cur.execute("""SELECT event_id, rule FROM ops.quarantine WHERE batch_id=%s
                       AND event_id IN ('E001','E002','E003','E004','E005','E006') ORDER BY event_id""",
                    (res["run_id"],))
        assert cur.fetchall() == [("E003", "V5"), ("E004", "V4"), ("E005", "V6")]
        cur.execute("SELECT status, rows_in, rows_quarantined FROM ops.pipeline_run WHERE run_id=%s", (res["run_id"],))
        assert cur.fetchone() == ("SUCCESS", res["rows_in"], res["quarantined"])


def test_batch_result_matches_manual_calculation():
    """Data uji tahap 1 di database: hanya E001, E002, E003, E006 yang masuk processed."""
    from pipeline.batch import run

    run()
    with db() as conn, conn.cursor() as cur:
        cur.execute("""SELECT event_id FROM processed.reading
                       WHERE event_id IN ('E001','E002','E003','E004','E005','E006') ORDER BY 1""")
        assert [r[0] for r in cur.fetchall()] == ["E001", "E002", "E003", "E006"]
        cur.execute("""SELECT room_id, count(*), round(avg(temperature), 2) FROM processed.reading
                       WHERE event_id IN ('E001','E002','E003','E006') GROUP BY 1 ORDER BY 1""")
        assert [(r, n, float(a)) for r, n, a in cur.fetchall()] == [("R101", 3, 30.0), ("R102", 1, 27.0)]


def test_batch_rerun_is_idempotent():
    """Run ulang tidak menggandakan data: event yang sudah dimuat run pertama tidak dimasukkan lagi.
    (Run kedua boleh menambah event sensor BARU yang muncul di antara dua run.)"""
    from pipeline.batch import run

    first = run()
    with db() as conn, conn.cursor() as cur:
        cur.execute("SELECT now()")
        t_between = cur.fetchone()[0]
    res = run()
    assert res["status"] == "SUCCESS"
    with db() as conn, conn.cursor() as cur:
        cur.execute("""SELECT count(*) FROM processed.reading p WHERE p.source='api' AND p.ingested_at > %s
                       AND p.event_id IN (SELECT event_id FROM raw.api_reading WHERE batch_id=%s)""",
                    (t_between, first["run_id"]))
        assert cur.fetchone()[0] == 0
        cur.execute("SELECT count(*) FROM processed.reading WHERE event_id IN ('E001','E002','E003','E006')")
        assert cur.fetchone()[0] == 4


def test_batch_fills_events_missing_from_stream():
    """Satu sumber, dua jalan: event yang hilang di MQTT dilengkapi batch dari riwayat Gateway API,
    dan event yang sudah masuk lewat stream TIDAK dobel."""
    from pipeline.batch import run

    uptime = scalar("SELECT extract(epoch FROM now() - min(received_at)) FROM raw.stream_reading") or 0
    if uptime < 90:
        pytest.skip(f"stack baru jalan {uptime:.0f} detik, tunggu +-90 detik supaya ada pesan MQTT yang hilang")
    res = run()
    assert res["status"] == "SUCCESS"
    assert res["already_loaded"] > 0  # event sensor yang sudah datang lewat stream dilewati
    with db() as conn, conn.cursor() as cur:
        # event sensor live (bukan data uji tahap 1) yang masuk lewat batch ...
        cur.execute("""SELECT event_id FROM processed.reading
                       WHERE source='api' AND event_id !~ '^E00[0-9]$'""")
        filled = [r[0] for r in cur.fetchall()]
        assert filled, "belum ada event yang dilengkapi batch"
        # ... memang tidak pernah diterima lewat MQTT
        cur.execute("SELECT count(*) FROM raw.stream_reading WHERE payload->>'event_id' = ANY(%s)", (filled,))
        assert cur.fetchone()[0] == 0


def test_batch_failure_does_not_touch_report():
    """Gangguan sumber (HTTP 500 terus) -> run FAILED, laporan lama tidak berubah."""
    from pipeline.batch import run

    before = _hourly_snapshot()
    res = run(fault="error500", sleep=lambda s: None)
    assert res["status"] == "FAILED" and "SourceUnavailable" in res["error"]
    assert scalar("SELECT status FROM ops.pipeline_run WHERE run_id=%s", (res["run_id"],)) == "FAILED"
    # bandingkan hanya jam-jam lama (stream bisa menambah jam berjalan)
    after = {(r, h): (n, a) for r, h, n, a in _hourly_snapshot()}
    assert all(after[(r, h)] == (n, a) for r, h, n, a in before if (r, h) in after and h.year == 2026 and h.month == 11)


def test_batch_auth_failure(monkeypatch):
    import ingestion.api_extract as ex
    from pipeline.batch import run

    monkeypatch.setattr(ex, "TOKEN", "token-salah")
    res = run()
    assert res["status"] == "FAILED" and "AuthError" in res["error"]


# ------------------------------------------------------------------ STREAM
def test_stream_raw_and_processed_growing():
    raw0 = scalar("SELECT count(*) FROM raw.stream_reading")
    pro0 = scalar("SELECT count(*) FROM processed.reading WHERE source='stream'")
    time.sleep(6)
    assert scalar("SELECT count(*) FROM raw.stream_reading") - raw0 >= 6   # 4 sensor x +-3 putaran (interval acak)
    assert scalar("SELECT count(*) FROM processed.reading WHERE source='stream'") > pro0


def test_stream_latency_under_2s():
    lat = scalar("""SELECT avg(extract(epoch FROM ingested_at - ts)) FROM processed.reading
                    WHERE source='stream' AND ingested_at > now() - interval '1 minute'""")
    print(f"\n[performance] latency stream rata-rata {float(lat):.3f} s")
    assert lat is not None and float(lat) < 2


def test_stream_quarantine_has_faults():
    """Fault injection simulator (10%) harus tertangkap di karantina, bukan masuk processed."""
    deadline = time.time() + 60
    while time.time() < deadline:
        if scalar("SELECT count(*) FROM ops.quarantine WHERE source='stream'") > 0:
            break
        time.sleep(3)
    assert scalar("SELECT count(*) FROM ops.quarantine WHERE source='stream'") > 0
    assert scalar("SELECT count(*) FROM processed.reading WHERE device_id='D099' OR temperature > 60") == 0


def test_stream_window_written():
    deadline = time.time() + 75  # window 1 menit + grace
    while time.time() < deadline:
        if scalar("SELECT count(*) FROM processed.stream_window") > 0:
            break
        time.sleep(5)
    assert scalar("SELECT count(*) FROM processed.stream_window") > 0


def test_stream_alert_for_hot_room():
    """R103 dibuat panas 1 menit tiap 3 menit -> harus ada alert (perlu stack jalan >= 4 menit)."""
    n = scalar("SELECT count(*) FROM ops.alert WHERE room_id='R103'")
    if n == 0:
        uptime = scalar("SELECT extract(epoch FROM now() - min(received_at)) FROM raw.stream_reading") or 0
        if uptime < 240:
            pytest.skip(f"stack baru jalan {uptime:.0f} detik, alert muncul setelah +-4 menit")
    assert n > 0
    assert scalar("SELECT min(avg_temp) FROM ops.alert WHERE room_id='R103'") > 35
