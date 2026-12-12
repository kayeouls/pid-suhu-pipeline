"""
Data quality test (unit, tidak butuh docker).
Termasuk TEST 7 BARIS = hitung manual tahap 1 (Tabel 4.1 - 4.5).
"""
import time
from datetime import datetime, timedelta

import pytest

import quality
from quality import WIB, average_per_room, check_row, run_quality

DEVICES = {"D001": "R101", "D002": "R101", "D003": "R102", "D004": "R103"}
NOW = datetime(2026, 12, 12, 12, 0, tzinfo=WIB)

SEVEN_ROWS = [
    {"event_id": "E001", "device_id": "D001", "timestamp": "2026-11-16T08:00:00+07:00", "temperature": 28},
    {"event_id": "E002", "device_id": "D001", "timestamp": "2026-11-16T09:00:00+07:00", "temperature": 30},
    {"event_id": "E003", "device_id": "D002", "timestamp": "2026-11-16T08:30:00+07:00", "temperature": 32},
    {"event_id": "E003", "device_id": "D002", "timestamp": "2026-11-16T08:30:00+07:00", "temperature": 32},
    {"event_id": "E004", "device_id": "D003", "timestamp": "2026-11-16T08:00:00+07:00", "temperature": 999},
    {"event_id": "E005", "device_id": "D099", "timestamp": "2026-11-16T08:15:00+07:00", "temperature": 29},
    {"event_id": "E006", "device_id": "D003", "timestamp": "2026-11-16T09:00:00+07:00", "temperature": 27},
]


def test_seven_rows_stage_counts_match_manual():
    """Tabel 4.3: 7 -> validasi 6 -> dedup 5 -> join 4."""
    res = run_quality(SEVEN_ROWS, DEVICES, now=NOW)
    assert res.counts == {"input": 7, "after_validation": 6, "after_dedup": 5, "after_join": 4}
    # tidak ada baris yang hilang tanpa catatan: 4 valid + 3 ditolak = 7
    assert len(res.valid) + len(res.rejected) == 7


def test_seven_rows_rejected_with_reason():
    res = run_quality(SEVEN_ROWS, DEVICES, now=NOW)
    got = sorted((r.row["event_id"], r.rule, r.reason) for r in res.rejected)
    assert got == [("E003", "V5", "duplikat"), ("E004", "V4", "suhu tidak valid"),
                   ("E005", "V6", "perangkat belum terdaftar")]


def test_seven_rows_final_report_matches_manual():
    """Tabel 4.4 & 4.5: R101 = 3 pembacaan rata-rata 30 °C, R102 = 1 pembacaan 27 °C."""
    res = run_quality(SEVEN_ROWS, DEVICES, now=NOW)
    assert [r["event_id"] for r in res.valid] == ["E001", "E002", "E003", "E006"]
    assert average_per_room(res.valid) == {"R101": (3, 30.0), "R102": (1, 27.0)}


def test_without_cleaning_result_is_wrong():
    """Pembanding 4.2.d: tanpa penyaringan R101 = 30,5 dan R102 = 513."""
    r101 = [r["temperature"] for r in SEVEN_ROWS if r["device_id"] in ("D001", "D002")]
    r102 = [r["temperature"] for r in SEVEN_ROWS if r["device_id"] == "D003"]
    assert sum(r101) / len(r101) == 30.5 and sum(r102) / len(r102) == 513


@pytest.mark.parametrize("row,rule", [
    ({"device_id": "D001", "timestamp": "2026-12-12T10:00:00+07:00", "temperature": 28}, "V1"),
    ({"event_id": "", "device_id": "D001", "timestamp": "2026-12-12T10:00:00+07:00", "temperature": 28}, "V1"),
    ({"event_id": "E1", "device_id": "D001", "timestamp": "2026-12-12T10:00:00+07:00"}, "V1"),
    ({"event_id": "X-12", "device_id": "D001", "timestamp": "2026-12-12T10:00:00+07:00", "temperature": 28}, "V2"),
    ({"event_id": "e001", "device_id": "D001", "timestamp": "2026-12-12T10:00:00+07:00", "temperature": 28}, "V2"),
    ({"event_id": "E1", "device_id": "D001", "timestamp": "kemarin", "temperature": 28}, "V3"),
    ({"event_id": "E1", "device_id": "D001", "timestamp": "2026-12-13T10:00:00+07:00", "temperature": 28}, "V3"),
    ({"event_id": "E1", "device_id": "D001", "timestamp": "2026-12-12T10:00:00+07:00", "temperature": "abc"}, "V4"),
    ({"event_id": "E1", "device_id": "D001", "timestamp": "2026-12-12T10:00:00+07:00", "temperature": 60.1}, "V4"),
    ({"event_id": "E1", "device_id": "D001", "timestamp": "2026-12-12T10:00:00+07:00", "temperature": -10.5}, "V4"),
    ({"event_id": "E1", "device_id": "D001", "timestamp": "2026-12-12T10:00:00+07:00", "temperature": "nan"}, "V4"),
    ({"event_id": "E1", "device_id": "D001", "timestamp": "2026-12-12T10:00:00+07:00", "temperature": True}, "V4"),
])
def test_each_rule_rejects(row, rule):
    assert check_row(row, NOW)[0] == rule


@pytest.mark.parametrize("temp", [-10, 60, "28.5", 0])
def test_boundaries_and_numeric_strings_accepted(temp):
    rule, clean = check_row({"event_id": "E1", "device_id": "D001",
                             "timestamp": "2026-12-12T10:00:00+07:00", "temperature": temp}, NOW)
    assert rule is None and clean["temperature"] == float(temp)


def test_timestamp_without_timezone_is_wib():
    _, clean = check_row({"event_id": "E1", "device_id": "D001", "timestamp": "2026-12-12T10:00:00",
                          "temperature": 28}, NOW)
    assert clean["ts"] == datetime(2026, 12, 12, 10, 0, tzinfo=WIB)


def test_duplicate_keeps_first_even_across_pages():
    rows = [{"event_id": "E10", "device_id": "D001", "timestamp": "2026-12-12T10:00:00+07:00", "temperature": 25},
            {"event_id": "E11", "device_id": "D002", "timestamp": "2026-12-12T10:00:00+07:00", "temperature": 26},
            {"event_id": "E10", "device_id": "D001", "timestamp": "2026-12-12T10:00:00+07:00", "temperature": 99}]
    res = run_quality(rows, DEVICES, now=NOW)
    assert [(r["event_id"], r["temperature"]) for r in res.valid] == [("E10", 25.0), ("E11", 26.0)]


def test_seen_set_detects_duplicate_from_earlier_message():
    row = {"event_id": "E10", "device_id": "D001", "timestamp": "2026-12-12T10:00:00+07:00", "temperature": 25}
    res = run_quality([row], DEVICES, now=NOW, seen={"E10"})
    assert res.valid == [] and res.rejected[0].rule == "V5"


def test_all_rules_have_reason():
    assert set(quality.RULES) == {"V1", "V2", "V3", "V4", "V5", "V6"}


def test_performance_100k_rows():
    """Performance: validasi 100.000 baris harus < 5 detik."""
    base = NOW - timedelta(days=2)
    rows = [{"event_id": f"E{i}", "device_id": f"D00{i % 4 + 1}",
             "timestamp": (base + timedelta(seconds=i)).isoformat(), "temperature": 20 + i % 15}
            for i in range(100_000)]
    t0 = time.perf_counter()
    res = run_quality(rows, DEVICES, now=NOW)
    elapsed = time.perf_counter() - t0
    print(f"\n[performance] 100.000 baris divalidasi dalam {elapsed:.2f} s "
          f"({100_000 / elapsed:,.0f} baris/detik)")
    assert len(res.valid) == 100_000 and elapsed < 5
