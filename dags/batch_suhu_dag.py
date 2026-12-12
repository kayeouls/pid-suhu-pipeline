"""
DAG Airflow: batch_suhu_per_jam
===============================
Jadwal : tiap jam (menit ke-5), tidak mengejar jadwal lama (catchup=False)
Urutan :
    start_run -> extract -> transform_load -> aggregate_hourly -> finish_run
    outdoor_weather (Open-Meteo) jalan paralel; kalau gagal hanya dicatat, TIDAK menggagalkan laporan.

Penanganan gagal:
- extract sudah punya retry per halaman (timeout/5xx: 3x, jeda 2-4-8 detik; 401/403: langsung berhenti)
- kalau satu task gagal -> on_failure_callback: ops.pipeline_run = FAILED + notifikasi Telegram
- laporan lama tidak ditimpa karena agregasi hanya jalan kalau extract & transform sukses
"""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow.decorators import dag, task
from airflow.operators.python import get_current_context

from pipeline import batch


def _run_id(context) -> str:
    return "RUN-" + context["run_id"].replace(":", "").replace("+", "_")[-40:]


def _on_failure(context):
    run_id = _run_id(context)
    err = f"task {context['task_instance'].task_id} gagal: {context.get('exception')}"
    batch.finish_run(run_id, "FAILED", error=err)
    batch.notify_failure(run_id, err)


@dag(
    dag_id="batch_suhu_per_jam",
    schedule="5 * * * *",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 0, "on_failure_callback": _on_failure},
    tags=["batch", "suhu"],
    doc_md=__doc__,
)
def batch_suhu_per_jam():

    @task
    def start_run() -> str:
        run_id = _run_id(get_current_context())
        batch.start_run(run_id, dag_id="batch_suhu_per_jam")
        return run_id

    @task(execution_timeout=timedelta(minutes=15))
    def extract(batch_id: str) -> dict:
        from ingestion.api_extract import extract_to_raw
        return extract_to_raw(run_id=batch_id)

    @task
    def transform_load(batch_id: str, ext: dict) -> dict:
        if ext["rows"] == 0:
            return {"rows_in": 0, "inserted": 0, "quarantined": 0, "no_data": True}
        return batch.transform_load(batch_id)

    @task
    def aggregate_hourly(tl: dict) -> int:
        if tl.get("no_data"):
            return 0  # tidak ada data -> laporan lama tidak disentuh
        return batch.aggregate_hourly()

    @task
    def finish_run(batch_id: str, tl: dict, _agg: int) -> None:
        status = "SUCCESS_NO_DATA" if tl.get("no_data") else "SUCCESS"
        batch.finish_run(batch_id, status, tl["rows_in"], tl["inserted"], tl["quarantined"])

    @task(on_failure_callback=None)
    def outdoor_weather() -> int:
        """Sumber opsional: kalau Open-Meteo tidak bisa diakses, cukup dicatat (laporan tetap jalan)."""
        import time
        from ingestion.open_meteo import fetch_and_store
        for attempt, wait in enumerate([2, 4, 8, None]):
            try:
                return fetch_and_store()
            except Exception as e:  # noqa: BLE001
                print(f"[open-meteo] percobaan {attempt} gagal: {e}")
                if wait is None:
                    print("[open-meteo] dilewati, data suhu luar tidak diperbarui pada run ini")
                    return 0
                time.sleep(wait)

    batch_id = start_run()
    ext = extract(batch_id)
    tl = transform_load(batch_id, ext)
    agg = aggregate_hourly(tl)
    finish_run(batch_id, tl, agg)
    outdoor_weather()


batch_suhu_per_jam()
