"""FLY-TSK-105: finance, home places and corrections are read at once, and the log line holds timings and counts only."""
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


def _stub(monkeypatch, read_home, places, corrections):
    monkeypatch.setattr(lane, "_records", lambda: [{"date": "2030-01-02", "note": "SECRET-RECORD"}])
    monkeypatch.setattr(lane, "_read_home", read_home)
    monkeypatch.setattr(lane, "_home_places", places)
    monkeypatch.setattr(lane, "_periods", lambda read: [])
    monkeypatch.setattr(lane.lane_2b_home, "_table", lambda: None)
    monkeypatch.setattr(lane.lane_2e_corrections, "_table", lambda: None)
    monkeypatch.setattr(lane.lane_2e_corrections, "load_corrections", corrections)


def test_the_three_reads_overlap_and_the_log_has_no_values(monkeypatch, capsys):
    all_in = threading.Barrier(3, timeout=5)  # breaks, and fails the test, if any read waits for another to end

    def read_home(lo, hi):
        all_in.wait()

    async def places():
        all_in.wait()
        return []

    def corrections(table, retired):
        all_in.wait()
        return []

    _stub(monkeypatch, read_home, places, corrections)
    asyncio.run(lane._sources(date(2030, 1, 10)))
    line = capsys.readouterr().err.strip()
    logged = json.loads(line)
    assert set(logged) == {"trips_read_ms", "counts"}
    assert set(logged["trips_read_ms"]) == {"records", "finance", "places", "corrections", "all"}
    assert logged["counts"] == {"records": 1, "corrections": 0, "places": 0}
    assert "SECRET" not in line and "2030" not in line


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
