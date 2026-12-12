"""
Pipeline BATCH: laporan rata-rata suhu per ruang per jam
=======================================================
Alur (sama dengan flowchart tahap 1):
  extract berhalaman -> raw.api_reading
  -> validasi V1-V4 -> dedup V5 -> join master.device V6   (quality.py)
  -> upsert processed.reading, baris gagal -> ops.quarantine
  -> agregasi processed.hourly_room_avg
  -> catat ops.pipeline_run (SUCCESS / SUCCESS_NO_DATA / FAILED)

Fungsi-fungsi di sini dipanggil oleh DAG Airflow (dags/batch_suhu_dag.py),
tapi juga bisa dijalankan langsung tanpa Airflow:
    python -m pipeline.batch            # run normal
    python -m pipeline.batch error500   # demo gagal
"""
from __future__ import annotations

import json
import sys
import uuid
from datetime import datetime

from psycopg2.extras import execute_values

import quality
from ingestion.api_extract import extract_to_raw
from ingestion.db import get_conn
from monitoring.notify import send_telegram

WIB = quality.WIB


def new_run_id() -> str:
    return "RUN-" + datetime.now(WIB).strftime("%Y%m%d-%H%M%S-") + uuid.uuid4().hex[:4]


def start_run(run_id: str, dag_id: str = "batch_suhu_per_jam") -> None:
    with get_conn() as conn, conn.cursor() as cur:
        cur.execute(
            """INSERT INTO ops.pipeline_run (run_id, dag_id, status, started_at)
               VALUES (%s, %s, 'RUNNING', now())
               ON CONFLICT (run_id) DO UPDATE SET status='RUNNING', started_at=now(),
                 finished_at=NULL, error=NULL""",
            (run_id, dag_id),
        )


def finish_run(run_id: str, status: str, rows_in=None, rows_out=None, rows_q=None, error=None) -> None:
    with get_conn() as conn, conn.cursor() as cur:
        cur.execute(
            """UPDATE ops.pipeline_run SET status=%s, rows_in=%s, rows_out=%s, rows_quarantined=%s,
                      error=%s, finished_at=now() WHERE run_id=%s""",
            (status, rows_in, rows_out, rows_q, error, run_id),
        )


def load_device_room(cur) -> dict[str, str]:
    cur.execute("SELECT device_id, room_id FROM master.device")
    return dict(cur.fetchall())


def transform_load(run_id: str) -> dict:
    """Validasi + dedup + join untuk satu batch, lalu simpan ke processed & karantina."""
    with get_conn() as conn, conn.cursor() as cur:
        cur.execute(
            """SELECT event_id, device_id, ts_raw, temperature_raw, page_no, row_no
               FROM raw.api_reading WHERE batch_id=%s ORDER BY page_no, row_no""",
            (run_id,),
        )
        rows = [
            {"event_id": e, "device_id": d, "timestamp": t, "temperature": temp, "_page": p, "_row": r}
            for e, d, t, temp, p, r in cur.fetchall()
        ]
        res = quality.run_quality(rows, load_device_room(cur))

        inserted = 0
        if res.valid:
            out = execute_values(
                cur,
                """INSERT INTO processed.reading (event_id, device_id, room_id, ts, temperature, source)
                   VALUES %s ON CONFLICT (event_id) DO NOTHING RETURNING event_id""",
                [(v["event_id"], v["device_id"], v["room_id"], v["ts"], v["temperature"], "api") for v in res.valid],
                fetch=True,
            )
            inserted = len(out)
        if res.rejected:
            execute_values(
                cur,
                "INSERT INTO ops.quarantine (source, batch_id, event_id, rule, reason, payload) VALUES %s",
                [("api", run_id, rj.row.get("event_id"), rj.rule, rj.reason, json.dumps(rj.row, default=str))
                 for rj in res.rejected],
            )
    return {
        "rows_in": res.counts["input"],
        "valid": len(res.valid),
        "inserted": inserted,                      # baru (yang sudah ada dari run lalu dilewati)
        "already_loaded": len(res.valid) - inserted,
        "quarantined": len(res.rejected),
        "counts": res.counts,
    }


def aggregate_hourly() -> int:
    """Hitung ulang rata-rata per ruang per jam dari semua data bersih (api + stream)."""
    with get_conn() as conn, conn.cursor() as cur:
        cur.execute(
            """INSERT INTO processed.hourly_room_avg (room_id, hour_start, n_readings, avg_temp)
               SELECT room_id, date_trunc('hour', ts), count(*), round(avg(temperature), 2)
               FROM processed.reading GROUP BY 1, 2
               ON CONFLICT (room_id, hour_start) DO UPDATE
                 SET n_readings = EXCLUDED.n_readings, avg_temp = EXCLUDED.avg_temp"""
        )
        return cur.rowcount


def notify_failure(run_id: str, error: str) -> None:
    send_telegram(f"⚠️ Pipeline batch GAGAL\nrun_id: {run_id}\nerror: {error}\nLaporan tidak dibuat (laporan lama tidak ditimpa).")


def run(run_id: str | None = None, fault: str | None = None, sleep=None) -> dict:
    """Satu run batch lengkap tanpa Airflow."""
    run_id = run_id or new_run_id()
    start_run(run_id, dag_id="manual")
    try:
        kw = {"fault": fault}
        if sleep is not None:
            kw["sleep"] = sleep
        ext = extract_to_raw(run_id=run_id, **kw)
        if ext["rows"] == 0:
            finish_run(run_id, "SUCCESS_NO_DATA", 0, 0, 0)
            return {"run_id": run_id, "status": "SUCCESS_NO_DATA"}
        tl = transform_load(run_id)
        aggregate_hourly()
        finish_run(run_id, "SUCCESS", tl["rows_in"], tl["inserted"], tl["quarantined"])
        return {"run_id": run_id, "status": "SUCCESS", **tl}
    except Exception as e:  # noqa: BLE001 - semua kegagalan dicatat & dinotifikasi
        msg = f"{type(e).__name__}: {e}"
        finish_run(run_id, "FAILED", error=msg)
        notify_failure(run_id, msg)
        return {"run_id": run_id, "status": "FAILED", "error": msg}


if __name__ == "__main__":
    print(run(fault=sys.argv[1] if len(sys.argv) > 1 else None))
