"""
Report API: menyajikan hasil pipeline
=====================================
- Wajib header  X-API-Key: <REPORT_API_KEY>  (kecuali /health)
- Koneksi DB memakai role READ-ONLY "report_reader" (tidak bisa INSERT/UPDATE/DELETE,
  tidak bisa membaca schema raw)
- Semua query memakai parameter (aman dari SQL injection)
- Setiap request dicatat ke log (method, path, status, durasi) - API key tidak dicatat

Dokumentasi interaktif: http://localhost:8001/docs
"""
from __future__ import annotations

import hmac
import os
import time
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone

import psycopg2
import psycopg2.extras
from fastapi import Depends, FastAPI, HTTPException, Query, Request, Security
from fastapi.security import APIKeyHeader

API_KEY = os.getenv("REPORT_API_KEY", "report-key")
WIB = timezone(timedelta(hours=7))
ROOM_RE = r"^R\d{3}$"

app = FastAPI(title="Report API - Suhu Ruang", version="1.0")
api_key_header = APIKeyHeader(name="X-API-Key", auto_error=False)


def require_key(key: str | None = Security(api_key_header)) -> None:
    if not key or not hmac.compare_digest(key, API_KEY):
        raise HTTPException(status_code=401, detail="API key tidak valid")


@contextmanager
def db():
    conn = psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "sensordb"),
        user=os.getenv("REPORT_DB_USER", "report_reader"),
        password=os.getenv("REPORT_DB_PASSWORD", "readerpass"),
        connect_timeout=5,
        cursor_factory=psycopg2.extras.RealDictCursor,
    )
    try:
        with conn.cursor() as cur:
            yield cur
    finally:
        conn.close()


def query(sql: str, params: tuple = ()) -> list[dict]:
    try:
        with db() as cur:
            cur.execute(sql, params)
            return [dict(r) for r in cur.fetchall()]
    except psycopg2.Error as e:
        print(f"[report-api] DB error: {type(e).__name__}", flush=True)
        raise HTTPException(status_code=503, detail="database tidak tersedia") from e


@app.middleware("http")
async def access_log(request: Request, call_next):
    t0 = time.perf_counter()
    response = await call_next(request)
    ms = (time.perf_counter() - t0) * 1000
    print(f"[report-api] {request.method} {request.url.path} -> {response.status_code} ({ms:.1f} ms)", flush=True)
    return response


@app.get("/health")
def health():
    try:
        query("SELECT 1 AS ok")
        return {"status": "ok", "db": "ok"}
    except HTTPException:
        return {"status": "degraded", "db": "down"}


@app.get("/rooms", dependencies=[Depends(require_key)])
def rooms():
    return query("""SELECT r.room_id, r.room_name, count(d.device_id) AS n_devices
                    FROM master.room r LEFT JOIN master.device d USING (room_id)
                    GROUP BY 1, 2 ORDER BY 1""")


@app.get("/report/hourly", dependencies=[Depends(require_key)])
def report_hourly(room_id: str | None = Query(None, pattern=ROOM_RE),
                  hours: int = Query(24, ge=1, le=24 * 31)):
    """Laporan rata-rata suhu per ruang per jam (hasil batch)."""
    return query(
        """SELECT room_id, hour_start, n_readings, avg_temp FROM processed.hourly_room_avg
           WHERE hour_start >= now() - make_interval(hours => %s)
             AND (%s::text IS NULL OR room_id = %s)
           ORDER BY hour_start DESC, room_id""",
        (hours, room_id, room_id),
    )


@app.get("/report/summary", dependencies=[Depends(require_key)])
def report_summary(date_from: datetime | None = None, date_to: datetime | None = None,
                   source: str | None = Query(None, pattern="^(api|stream)$")):
    """Rata-rata suhu per ruang pada rentang waktu (default: semua data)."""
    return query(
        """SELECT room_id, count(*) AS n_readings, round(avg(temperature), 2) AS avg_temp,
                  min(temperature) AS min_temp, max(temperature) AS max_temp
           FROM processed.reading
           WHERE (%s::timestamptz IS NULL OR ts >= %s) AND (%s::timestamptz IS NULL OR ts < %s)
             AND (%s::text IS NULL OR source = %s)
           GROUP BY room_id ORDER BY room_id""",
        (date_from, date_from, date_to, date_to, source, source),
    )


@app.get("/readings/latest", dependencies=[Depends(require_key)])
def latest():
    """Suhu terakhir tiap ruang (dari stream)."""
    return query("""SELECT DISTINCT ON (room_id) room_id, device_id, ts, temperature, source
                    FROM processed.reading ORDER BY room_id, ts DESC""")


@app.get("/alerts", dependencies=[Depends(require_key)])
def alerts(limit: int = Query(20, ge=1, le=500)):
    return query("""SELECT id, room_id, window_start, avg_temp, threshold, created_at
                    FROM ops.alert ORDER BY created_at DESC LIMIT %s""", (limit,))


@app.get("/outdoor", dependencies=[Depends(require_key)])
def outdoor(hours: int = Query(24, ge=1, le=24 * 7)):
    """Suhu luar ruangan Kota Malang (Open-Meteo)."""
    return query("""SELECT ts, temperature FROM processed.outdoor_temp
                    WHERE ts >= now() - make_interval(hours => %s) ORDER BY ts""", (hours,))


@app.get("/quality/quarantine", dependencies=[Depends(require_key)])
def quarantine_summary(hours: int = Query(24, ge=1, le=24 * 31)):
    """Jumlah data karantina per sumber & aturan."""
    return query("""SELECT source, rule, reason, count(*) AS n FROM ops.quarantine
                    WHERE created_at >= now() - make_interval(hours => %s)
                    GROUP BY 1, 2, 3 ORDER BY 1, 2""", (hours,))


@app.get("/pipeline/runs", dependencies=[Depends(require_key)])
def runs(limit: int = Query(10, ge=1, le=100)):
    return query("""SELECT run_id, dag_id, status, rows_in, rows_out, rows_quarantined,
                           started_at, finished_at, error,
                           round(extract(epoch FROM finished_at - started_at)::numeric, 2) AS duration_s
                    FROM ops.pipeline_run ORDER BY started_at DESC NULLS LAST LIMIT %s""", (limit,))


@app.get("/metrics", dependencies=[Depends(require_key)])
def metrics():
    """Monitoring ringkas: throughput & latency stream, status batch terakhir, karantina, alert."""
    stream = query("""SELECT count(*) AS readings_last_minute,
                             round(count(*) / 60.0, 2) AS throughput_per_s,
                             round(avg(extract(epoch FROM ingested_at - ts))::numeric, 3) AS avg_latency_s,
                             round(max(extract(epoch FROM ingested_at - ts))::numeric, 3) AS max_latency_s,
                             max(ts) AS last_reading_at
                      FROM processed.reading
                      WHERE source = 'stream' AND ingested_at >= now() - interval '1 minute'""")
    last_run = query("""SELECT run_id, status, rows_in, rows_out, rows_quarantined, finished_at,
                               round(extract(epoch FROM finished_at - started_at)::numeric, 2) AS duration_s
                        FROM ops.pipeline_run ORDER BY started_at DESC NULLS LAST LIMIT 1""")
    q = query("""SELECT count(*) AS n FROM ops.quarantine WHERE created_at >= now() - interval '1 hour'""")
    a = query("""SELECT count(*) AS n FROM ops.alert WHERE created_at >= now() - interval '24 hours'""")
    return {
        "generated_at": datetime.now(WIB).isoformat(timespec="seconds"),
        "stream": stream[0] if stream else {},
        "last_batch_run": last_run[0] if last_run else None,
        "quarantined_last_hour": q[0]["n"],
        "alerts_last_24h": a[0]["n"],
    }
