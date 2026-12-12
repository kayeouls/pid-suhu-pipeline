"""
Sensor Gateway API  |  Bagian Orang 1 (Hulu)
=============================================
Sumber 1 (BATCH): REST API berhalaman yang menyajikan data pembacaan suhu.

- Autentikasi : header  X-API-Token: <GATEWAY_TOKEN>   (salah/kosong -> 401)
- Pagination  : GET /readings?page=N&size=50
                halaman kosong (count = 0) = tanda data sudah habis
- Mode fault  : env FAULT_MODE atau query ?fault=...  (untuk demo retry/gagal)
                none | timeout | error500 | flaky

Data = 7 baris uji manual tahap 1 (E001-E006, termasuk duplikat E003,
suhu 999 di E004, perangkat D099 di E005) + 300 baris sintetis 25 jam terakhir.
Total 307 baris -> 7 halaman berisi + halaman ke-8 kosong (size=50).
"""
import os
import random
import time
from datetime import datetime, timedelta, timezone

from fastapi import FastAPI, Header, HTTPException, Query

app = FastAPI(title="Sensor Gateway API", version="1.0")

TOKEN = os.getenv("GATEWAY_TOKEN", "dev-token")
FAULT = os.getenv("FAULT_MODE", "none")          # none|timeout|error500|flaky
TIMEOUT_SLEEP = int(os.getenv("TIMEOUT_SLEEP", "30"))  # > batas 10 detik di klien
WIB = timezone(timedelta(hours=7))
VALID_FAULTS = {"none", "timeout", "error500", "flaky"}

# 7 baris data uji manual tahap 1 (Tabel 4.1 laporan tahap 1)
DATA = [
    {"event_id": "E001", "device_id": "D001", "timestamp": "2026-11-16T08:00:00+07:00", "temperature": 28},
    {"event_id": "E002", "device_id": "D001", "timestamp": "2026-11-16T09:00:00+07:00", "temperature": 30},
    {"event_id": "E003", "device_id": "D002", "timestamp": "2026-11-16T08:30:00+07:00", "temperature": 32},
    {"event_id": "E003", "device_id": "D002", "timestamp": "2026-11-16T08:30:00+07:00", "temperature": 32},
    {"event_id": "E004", "device_id": "D003", "timestamp": "2026-11-16T08:00:00+07:00", "temperature": 999},
    {"event_id": "E005", "device_id": "D099", "timestamp": "2026-11-16T08:15:00+07:00", "temperature": 29},
    {"event_id": "E006", "device_id": "D003", "timestamp": "2026-11-16T09:00:00+07:00", "temperature": 27},
]

# 300 baris sintetis, tiap 5 menit, berakhir +-30 menit sebelum API dinyalakan
# (supaya tidak ada timestamp di masa depan pada data "normal").
_rng = random.Random(42)
_base = datetime.now(WIB).replace(minute=0, second=0, microsecond=0) - timedelta(hours=26)
for i in range(7, 307):
    DATA.append({
        "event_id": f"E{i:03d}",
        "device_id": _rng.choice(["D001", "D002", "D003", "D004"]),
        "timestamp": (_base + timedelta(minutes=5 * i)).isoformat(),
        "temperature": round(_rng.uniform(24, 34), 1),
    })

_fault_rng = random.Random()


@app.get("/health")
def health():
    """Cek API hidup (tanpa token)."""
    return {"status": "ok", "rows": len(DATA), "fault_mode": FAULT}


@app.get("/readings")
def readings(
    page: int = Query(1, ge=1, description="Nomor halaman, mulai 1"),
    size: int = Query(50, ge=1, le=200, description="Jumlah baris per halaman"),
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
    items = DATA[start:start + size]
    return {"page": page, "size": size, "count": len(items), "data": items}
