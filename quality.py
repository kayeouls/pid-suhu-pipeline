"""
quality.py - aturan kualitas data V1-V6
=======================================
Dipakai oleh jalur BATCH (DAG Airflow) dan jalur STREAM (stream consumer),
jadi aturan yang dipakai sama persis di kedua jalur.

Urutan sesuai rancangan tahap 1 (validasi -> deduplikasi -> penggabungan):

  V1  kelengkapan   semua field wajib ada & tidak kosong        "data tidak lengkap"
  V2  format ID     event_id = huruf E + angka (E001)            "format ID salah"
  V3  waktu         ISO 8601 valid & tidak di masa depan         "waktu tidak valid"
  V4  suhu          angka & dalam rentang -10 s/d 60 °C          "suhu tidak valid"
  V5  duplikat      event_id sama -> simpan yang pertama         "duplikat"
  V6  perangkat     device_id terdaftar di master.device         "perangkat belum terdaftar"

Timestamp tanpa zona waktu dianggap WIB (UTC+7), sesuai subbab 3.4 tahap 1.
"""
from __future__ import annotations

import math
import re
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone

WIB = timezone(timedelta(hours=7))
REQUIRED = ("event_id", "device_id", "timestamp", "temperature")
EVENT_ID_RE = re.compile(r"^E\d+$")
TEMP_MIN, TEMP_MAX = -10.0, 60.0
FUTURE_TOLERANCE = timedelta(minutes=5)  # toleransi selisih jam antar mesin

RULES = {
    "V1": "data tidak lengkap",
    "V2": "format ID salah",
    "V3": "waktu tidak valid",
    "V4": "suhu tidak valid",
    "V5": "duplikat",
    "V6": "perangkat belum terdaftar",
}


@dataclass
class Rejected:
    rule: str
    reason: str
    row: dict


@dataclass
class QualityResult:
    valid: list[dict] = field(default_factory=list)      # baris bersih + room_id + ts (datetime) + temperature (float)
    rejected: list[Rejected] = field(default_factory=list)
    counts: dict = field(default_factory=dict)            # jumlah data tiap tahap (Tabel 4.3)


def _empty(v) -> bool:
    return v is None or (isinstance(v, str) and v.strip() == "")


def parse_ts(value) -> datetime | None:
    if not isinstance(value, str):
        return None
    try:
        ts = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    except ValueError:
        return None
    return ts if ts.tzinfo else ts.replace(tzinfo=WIB)


def parse_temp(value) -> float | None:
    if isinstance(value, bool):
        return None
    try:
        t = float(value)
    except (TypeError, ValueError):
        return None
    return t if math.isfinite(t) else None


def check_row(row: dict, now: datetime | None = None) -> tuple[str | None, dict | None]:
    """Cek V1-V4 untuk satu baris. Return (rule_yang_dilanggar, None) atau (None, baris_bersih)."""
    now = now or datetime.now(WIB)
    if not isinstance(row, dict) or any(_empty(row.get(f)) for f in REQUIRED):
        return "V1", None
    event_id = str(row["event_id"]).strip()
    if not EVENT_ID_RE.match(event_id):
        return "V2", None
    ts = parse_ts(row["timestamp"])
    if ts is None or ts > now + FUTURE_TOLERANCE:
        return "V3", None
    temp = parse_temp(row["temperature"])
    if temp is None or not (TEMP_MIN <= temp <= TEMP_MAX):
        return "V4", None
    return None, {"event_id": event_id, "device_id": str(row["device_id"]).strip(), "ts": ts, "temperature": temp}


def run_quality(rows: list[dict], device_room: dict[str, str], now: datetime | None = None,
                seen: set[str] | None = None) -> QualityResult:
    """Jalankan V1-V6 untuk sekumpulan baris.

    device_room : {device_id: room_id} dari master.device
    seen        : event_id yang sudah pernah diterima sebelumnya (opsional, untuk stream)
    """
    now = now or datetime.now(WIB)
    seen = set() if seen is None else seen
    res = QualityResult()
    res.counts["input"] = len(rows)

    # Tahap 1: validasi V1-V4
    validated = []
    for row in rows:
        rule, clean = check_row(row, now)
        if rule:
            res.rejected.append(Rejected(rule, RULES[rule], row))
        else:
            validated.append((row, clean))
    res.counts["after_validation"] = len(validated)

    # Tahap 2: deduplikasi V5 (simpan yang pertama diterima)
    deduped = []
    for row, clean in validated:
        if clean["event_id"] in seen:
            res.rejected.append(Rejected("V5", RULES["V5"], row))
            continue
        seen.add(clean["event_id"])
        deduped.append((row, clean))
    res.counts["after_dedup"] = len(deduped)

    # Tahap 3: penggabungan metadata V6 (device_id -> room_id)
    for row, clean in deduped:
        room = device_room.get(clean["device_id"])
        if room is None:
            res.rejected.append(Rejected("V6", RULES["V6"], row))
            continue
        clean["room_id"] = room
        res.valid.append(clean)
    res.counts["after_join"] = len(res.valid)
    return res


def average_per_room(valid: list[dict]) -> dict[str, tuple[int, float]]:
    """{room_id: (jumlah_pembacaan, rata_rata)} - dipakai untuk cek hitung manual."""
    acc: dict[str, list[float]] = {}
    for r in valid:
        acc.setdefault(r["room_id"], []).append(r["temperature"])
    return {room: (len(v), round(sum(v) / len(v), 2)) for room, v in sorted(acc.items())}
