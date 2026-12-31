"""FLY-TSK-105, INT-PLN-044: records, finance, home places and corrections are read at once, and the log line holds timings and counts only."""
import asyncio
import json
import os
import sys
import threading
from datetime import date
from pathlib import Path

os.environ.setdefault("AWS_DEFAULT_REGION", "us-west-2")
os.environ.setdefault("TABLE_NAME", "io-travel-flights")
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "backend" / "lambda" / "travel_mcp"))

import lane_3a_trips as lane  # noqa: E402


RECORDS = [{"date": "2030-01-02", "note": "SECRET-RECORD"}]


def _stub(monkeypatch, read_home, places, corrections, records=lambda: RECORDS):
    monkeypatch.setattr(lane, "_records", records)
    monkeypatch.setattr(lane, "_read_home", read_home)
    monkeypatch.setattr(lane, "_home_places", places)
    monkeypatch.setattr(lane, "_periods", lambda read: [])
    monkeypatch.setattr(lane.lane_2b_home, "_table", lambda: None)
    monkeypatch.setattr(lane.lane_2e_corrections, "_table", lambda: None)
    monkeypatch.setattr(lane.lane_2e_corrections, "load_corrections", corrections)


def test_the_four_reads_overlap_and_the_log_has_no_values(monkeypatch, capsys):
    all_in = threading.Barrier(4, timeout=5)  # breaks, and fails the test, if any read waits for another to end

    def read_home(lo, hi):
        all_in.wait()

    async def places():
        all_in.wait()
        return []

    def corrections(table, retired):
        all_in.wait()
        return []

    def records():
        all_in.wait()
        return RECORDS

    _stub(monkeypatch, read_home, places, corrections, records)
    asyncio.run(lane._sources(date(2030, 1, 10)))
    line = capsys.readouterr().err.strip()
    logged = json.loads(line)
    assert set(logged) == {"trips_read_ms", "counts"}
    assert set(logged["trips_read_ms"]) == {"records", "finance", "places", "corrections", "all"}
    assert logged["counts"] == {"records": 1, "corrections": 0, "places": 0}
    assert "SECRET" not in line and "2030" not in line


def test_finance_is_asked_before_the_tables_are_made(monkeypatch):
    asked = threading.Event()

    async def places():
        return []

    _stub(monkeypatch, lambda lo, hi: asked.set(), places, lambda table, retired: [])
    seen = []
    monkeypatch.setattr(lane, "_made", lambda make: seen.append(asked.wait(5)))
    asyncio.run(lane._sources(date(2030, 1, 10)))
    assert seen and all(seen)


def test_the_finance_failure_is_the_one_told(monkeypatch):
    def read_home(lo, hi):
        raise lane.home_service.HomeError("HOME_UNAVAILABLE", "finance is unreachable", cause="unreachable")

    async def places():
        raise RuntimeError("places")

    _stub(monkeypatch, read_home, places, lambda table, retired: [])
    try:
        asyncio.run(lane._sources(date(2030, 1, 10)))
    except lane._Refuse as exc:
        assert exc.code == "HOME_UNAVAILABLE" and exc.retryable
    else:
        raise AssertionError("no refusal")


def test_finance_is_asked_wide_and_the_answer_is_cut_to_the_records_window(monkeypatch):
    asked, seen = [], []
    hs = lane.home_service

    def period(uid, first, end):
        return hs.HomePeriod(first, end, "ended" if end else "ongoing", uid, "rent", None, None)

    def read_home(lo, hi):
        asked.append((lo, hi))
        periods = (period("before", date(2000, 1, 1), date(2029, 1, 1)), period("ends-first-day", date(2029, 1, 1), date(2030, 1, 2)),
                   period("in", date(2030, 1, 2), None), period("after", date(2040, 1, 1), None))
        return hs.HomeRead((date.fromisoformat(lo), date.fromisoformat(hi)), periods)

    async def places():
        return []

    _stub(monkeypatch, read_home, places, lambda table, retired: [])
    monkeypatch.setattr(lane, "_periods", lambda read: seen.append(read) or [])
    asyncio.run(lane._sources(date(2030, 1, 10)))
    assert asked == [lane._ALL_DATES]
    assert [p.residence_uid for p in seen[0].periods] == ["in"]
    assert seen[0].window == (date(2030, 1, 2), date(2030, 1, 10)) and not seen[0].uncovered
