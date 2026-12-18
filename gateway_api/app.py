"""
Sensor Gateway API (riwayat server IoT)
=======================================
Sumber jalur BATCH: REST API berhalaman yang menyajikan RIWAYAT pembacaan dari
sensor yang SAMA dengan jalur stream (MQTT). Simulator mencatat setiap
pembacaan ke file riwayat (volume bersama), API ini membacanya.
Fungsinya: melengkapi data yang hilang/telat di jalur stream + bahan laporan per jam.

- Autentikasi : header  X-API-Token: <GATEWAY_TOKEN>   (salah/kosong -> 401)
- Pagination  : GET /readings?page=N&size=200
                halaman kosong (count = 0) = tanda data sudah habis
- Mode fault  : env FAULT_MODE atau query ?fault=...  (untuk demo retry/gagal)
                none | timeout | error500 | flaky

Isi data (urut):
1. 7 baris uji manual tahap 1 (E001-E006, termasuk duplikat E003, suhu 999 di E004,
   perangkat D099 di E005) -> supaya hasil hitung manual tahap 1 tetap bisa diuji.
2. Riwayat sensor jam ini + jam sebelumnya (maks +-2 jam). Pembacaan yang baru
   dicatat < HISTORY_DELAY detik belum ditampilkan (beri kesempatan jalur stream
   datang duluan, seperti server yang menyimpan data per beberapa detik).
"""
import glob
import json
import os
import random
import threading
import time
from datetime import datetime, timedelta, timezone

from fastapi import FastAPI, Header, HTTPException, Query

app = FastAPI(title="Sensor Gateway API", version="2.0")

TOKEN = os.getenv("GATEWAY_TOKEN", "dev-token")
FAULT = os.getenv("FAULT_MODE", "none")          # none|timeout|error500|flaky
TIMEOUT_SLEEP = int(os.getenv("TIMEOUT_SLEEP", "30"))  # > batas 10 detik di klien
HISTORY_DIR = os.getenv("HISTORY_DIR", "/data")
HISTORY_DELAY = float(os.getenv("HISTORY_DELAY", "30"))
WIB = timezone(timedelta(hours=7))
VALID_FAULTS = {"none", "timeout", "error500", "flaky"}

# 7 baris data uji manual tahap 1 (Tabel 4.1 laporan tahap 1)
STAGE1 = [
    {"event_id": "E001", "device_id": "D001", "timestamp": "2026-11-16T08:00:00+07:00", "temperature": 28},
    {"event_id": "E002", "device_id": "D001", "timestamp": "2026-11-16T09:00:00+07:00", "temperature": 30},
    {"event_id": "E003", "device_id": "D002", "timestamp": "2026-11-16T08:30:00+07:00", "temperature": 32},
    {"event_id": "E003", "device_id": "D002", "timestamp": "2026-11-16T08:30:00+07:00", "temperature": 32},
    {"event_id": "E004", "device_id": "D003", "timestamp": "2026-11-16T08:00:00+07:00", "temperature": 999},
    {"event_id": "E005", "device_id": "D099", "timestamp": "2026-11-16T08:15:00+07:00", "temperature": 29},
    {"event_id": "E006", "device_id": "D003", "timestamp": "2026-11-16T09:00:00+07:00", "temperature": 27},
]

# cache per file: path -> (posisi byte terakhir dibaca, daftar baris riwayat)
_cache: dict[str, tuple[int, list[dict]]] = {}
_lock = threading.Lock()


def _read_file(path: str) -> list[dict]:
    pos, rows = _cache.get(path, (0, []))
    with open(path, "rb") as f:
        f.seek(pos)
        chunk = f.read()
    end = chunk.rfind(b"\n") + 1  # hanya baris yang sudah lengkap
    for line in chunk[:end].splitlines():
        try:
            rows.append(json.loads(line))
        except json.JSONDecodeError:
            continue
    _cache[path] = (pos + end, rows)
    return rows


def history() -> list[dict]:
    """Riwayat sensor jam ini + jam sebelumnya, urut waktu catat."""
    now = datetime.now(WIB)
    wanted = {f"events-{t:%Y%m%d%H}.jsonl" for t in (now, now - timedelta(hours=1))}
    paths = sorted(p for p in glob.glob(os.path.join(HISTORY_DIR, "events-*.jsonl"))
                   if os.path.basename(p) in wanted)
    cutoff = time.time() - HISTORY_DELAY
    with _lock:
        for old in set(_cache) - set(paths):
            _cache.pop(old)
        return [r["event"] for p in paths for r in _read_file(p) if r.get("written_at", 0) <= cutoff]


def all_data() -> list[dict]:
    return STAGE1 + history()


_fault_rng = random.Random()


@app.get("/health")
def health():
    """Cek API hidup (tanpa token)."""
    h = history()
    return {"status": "ok", "rows": len(STAGE1) + len(h), "stage1_rows": len(STAGE1),
            "sensor_rows": len(h), "fault_mode": FAULT}


@app.get("/readings")
def readings(
    page: int = Query(1, ge=1, description="Nomor halaman, mulai 1"),
    size: int = Query(200, ge=1, le=1000, description="Jumlah baris per halaman"),
    x_api_token: str | None = Header(None, description="Token autentikasi"),
    fault: str | None = Query(None, description="Override mode fault: none|timeout|error500|flaky"),
):
    if x_api_token != TOKEN:
        raise HTTPException(status_code=401, detail="invalid token")

    mode = fault or FAULT
    if mode not in VALID_FAULTS:
        raise HTTPException(status_code=400, detail=f"fault harus salah satu dari {sorted(VALID_FAULTS)}")
    if mode == "timeout":
        time.sleep(TIMEOUT_SLEEP)
    if mode == "error500" or (mode == "flaky" and _fault_rng.random() < 0.3):
        raise HTTPException(status_code=500, detail="upstream sensor gateway error")

    start = (page - 1) * size
    items = all_data()[start:start + size]
    return {"page": page, "size": size, "count": len(items), "data": items}
