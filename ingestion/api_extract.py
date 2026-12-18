"""
Ekstraksi REST API berhalaman -> raw.api_reading
===================================================================
Mengikuti rancangan BAB 5 laporan tahap 1:
- mulai halaman 1, naik 1 per halaman, berhenti saat halaman kosong
- batas pengaman MAX_PAGES (1000)
- timeout 10 detik per permintaan
- timeout & 5xx  -> coba ulang maks 3x, jeda 2, 4, 8 detik (exponential backoff)
- 401 / 403      -> TIDAK dicoba ulang, run langsung gagal
- tiap halaman yang berhasil langsung disimpan ke raw (apa adanya, kolom TEXT)
- tiap kejadian dicatat di ops.ingestion_log (token TIDAK pernah dicatat)

Untuk DAG Airflow: fungsi extract_to_raw() ini bisa langsung dipanggil sebagai task
pertama DAG batch, lalu validasi/dedup/join membaca dari raw.api_reading
WHERE batch_id = <run_id>.

Jalankan manual (stack harus sudah up):
    python -m ingestion.api_extract
"""
import os
import sys
import time
import uuid
from datetime import datetime, timedelta, timezone

import requests

from ingestion.db import get_conn

API_URL = os.getenv("GATEWAY_URL", "http://localhost:8000")
TOKEN = os.getenv("GATEWAY_TOKEN", "dev-token")
PAGE_SIZE = int(os.getenv("PAGE_SIZE", "200"))
REQUEST_TIMEOUT = 10
MAX_RETRIES = 3
BACKOFF = [2, 4, 8]
MAX_PAGES = 1000
WIB = timezone(timedelta(hours=7))


class AuthError(Exception):
    """401/403: token salah / tidak punya izin. Tidak dicoba ulang."""


class SourceUnavailable(Exception):
    """Timeout/5xx tetap gagal setelah 3x coba ulang."""


def _log(cur, run_id, page, event, attempt, status):
    cur.execute(
        "INSERT INTO ops.ingestion_log (run_id, page_no, event, attempt, status) VALUES (%s,%s,%s,%s,%s)",
        (run_id, page, event, attempt, status),
    )
    print(f"[extract] run={run_id} page={page} event={event} attempt={attempt} status={status}", flush=True)


def fetch_page(cur, run_id: str, page: int, fault: str | None = None, sleep=time.sleep) -> list[dict]:
    """Ambil satu halaman dengan aturan retry BAB 5."""
    params = {"page": page, "size": PAGE_SIZE}
    if fault:
        params["fault"] = fault
    for attempt in range(MAX_RETRIES + 1):  # 1 awal + 3 ulang
        try:
            r = requests.get(f"{API_URL}/readings", params=params,
                             headers={"X-API-Token": TOKEN}, timeout=REQUEST_TIMEOUT)
        except requests.Timeout:
            event = "TIMEOUT"
        except requests.ConnectionError:
            event = "CONNECTION_ERROR"
        else:
            if r.status_code in (401, 403):
                _log(cur, run_id, page, f"AUTH_{r.status_code}", attempt, "FAILED")
                raise AuthError(f"autentikasi ditolak (HTTP {r.status_code}), cek GATEWAY_TOKEN")
            if r.status_code >= 500:
                event = f"HTTP_{r.status_code}"
            else:
                r.raise_for_status()
                data = r.json()["data"]
                _log(cur, run_id, page, "OK" if data else "EMPTY_PAGE", attempt, "SUCCESS")
                return data
        if attempt == MAX_RETRIES:
            _log(cur, run_id, page, event, attempt, "FAILED")
            raise SourceUnavailable(f"halaman {page}: {event} setelah {MAX_RETRIES}x coba ulang")
        _log(cur, run_id, page, event, attempt, "RETRY")
        sleep(BACKOFF[attempt])
    raise AssertionError("unreachable")


def extract_to_raw(run_id: str | None = None, fault: str | None = None, sleep=time.sleep) -> dict:
    """Ambil semua halaman, simpan ke raw.api_reading. Return ringkasan run."""
    run_id = run_id or "RUN-" + datetime.now(WIB).strftime("%Y%m%d-%H%M%S-") + uuid.uuid4().hex[:4]
    conn = get_conn()
    conn.autocommit = True  # tiap halaman langsung tersimpan (BAB 5.1 poin 5)
    cur = conn.cursor()
    total, last_ok_page = 0, 0
    try:
        for page in range(1, MAX_PAGES + 1):
            rows = fetch_page(cur, run_id, page, fault=fault, sleep=sleep)
            if not rows:
                break
            cur.executemany(
                """INSERT INTO raw.api_reading
                   (batch_id, page_no, row_no, event_id, device_id, ts_raw, temperature_raw)
                   VALUES (%s,%s,%s,%s,%s,%s,%s)""",
                [
                    (run_id, page, i, _s(row.get("event_id")), _s(row.get("device_id")),
                     _s(row.get("timestamp")), _s(row.get("temperature")))
                    for i, row in enumerate(rows, start=1)
                ],
            )
            total += len(rows)
            last_ok_page = page
        status = "SUCCESS" if total else "SUCCESS_NO_DATA"
        return {"run_id": run_id, "status": status, "rows": total, "pages": last_ok_page}
    finally:
        cur.close()
        conn.close()


def _s(v):
    """Simpan apa adanya sebagai teks (None tetap NULL)."""
    return None if v is None else str(v)


if __name__ == "__main__":
    try:
        print(extract_to_raw(fault=sys.argv[1] if len(sys.argv) > 1 else None))
    except (AuthError, SourceUnavailable) as e:
        print(f"[extract] RUN GAGAL: {e}")
        sys.exit(1)
