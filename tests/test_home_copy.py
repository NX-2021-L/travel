"""INT-PLN-044: travel's copy of the home dates holds id, first night and last night, and the trips page reads it."""
import asyncio
import json
import os
import sys
from datetime import date
from pathlib import Path

os.environ.setdefault("AWS_DEFAULT_REGION", "us-west-2")
os.environ.setdefault("TABLE_NAME", "io-travel-flights")
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "backend" / "lambda" / "travel_mcp"))

import home_copy  # noqa: E402
import home_service  # noqa: E402
import lane_3a_trips as lane  # noqa: E402

ALL = ("1900-01-01", "2199-12-31")
MARK = "NEVER-KEPT"
P = home_service.HomePeriod


class Table:
    def __init__(self, item=None):
        self.item, self.puts = item, []

    def get_item(self, Key, ConsistentRead):
        return {"Item": self.item} if self.item else {}

    def put_item(self, Item):
        self.item = Item
        self.puts.append(Item)


def _read(*periods):
    return home_service.HomeRead((date(1900, 1, 1), date(2199, 12, 31)), periods)


def _full():
    return _read(P(date(2001, 1, 1), date(2002, 3, 1), "ended", "r1", MARK, MARK, MARK),
                 P(date(2002, 3, 1), None, "end_unknown", "r2", MARK, MARK, MARK),
                 P(date(2003, 5, 5), None, "ongoing", "r3", MARK, MARK, MARK))


def test_no_other_field_can_enter_the_copy():
    table = Table()
    assert home_copy.check(table, _full) == {"checked": True, "changed": False}
    (item,) = table.puts
    assert set(item) == {"pk", "sk", "kind", "periods"}
    assert [set(e) for e in item["periods"]] == [{"id", "first_night", "last_night"}] * 3
    assert MARK not in json.dumps(item)


def test_an_item_with_anything_more_is_not_read():
    table = Table()
    home_copy.check(table, _full)
    good = table.item
    for bad in ({**good, "city": MARK}, {**good, "periods": [{**good["periods"][0], "state": MARK}]},
                {**good, "periods": []}, {**good, "periods": [{"id": "r1", "first_night": "x", "last_night": None}]}):
        assert home_copy.load(Table(bad), ALL) is None
    assert home_copy.load(Table(), ALL) is None


def test_the_copy_gives_the_engine_the_same_home_dates():
    table = Table()
    home_copy.check(table, _full)
    keys = ("residence_uid", "first_night", "last_night")
    assert [[p[k] for k in keys] for p in lane._periods(home_copy.load(table, ALL))] == [[p[k] for k in keys] for p in lane._periods(_full())]


def test_changed_only_when_a_copy_was_out_of_date():
    table = Table()
    home_copy.check(table, _full)
    assert home_copy.check(table, _full) == {"checked": True, "changed": False}
    assert len(table.puts) == 1
    assert home_copy.check(table, lambda: _read(_full().periods[0])) == {"checked": True, "changed": True}
    assert len(table.item["periods"]) == 1


def test_when_finance_cannot_be_asked_the_copy_stands():
    table = Table()
    home_copy.check(table, _full)

    def down():
        raise home_service.HomeError("HOME_UNAVAILABLE", "finance is unreachable")

    assert home_copy.check(table, down) == {"checked": False, "changed": False}
    assert len(table.puts) == 1


def test_the_page_reads_the_copy_and_other_reads_ask_finance(monkeypatch, capsys):
    table = Table()
    home_copy.check(table, _full)
    asked = []

    async def places():
        return []

    monkeypatch.setattr(lane, "_records", lambda: [])
    monkeypatch.setattr(lane, "_read_home", lambda lo, hi: asked.append(1) or _full())
    monkeypatch.setattr(lane, "_home_places", places)
    monkeypatch.setattr(lane.lane_2b_home, "_table", lambda: table)
    monkeypatch.setattr(lane.lane_2e_corrections, "_table", lambda: None)
    monkeypatch.setattr(lane.lane_2e_corrections, "load_corrections", lambda t, retired: [])

    _, periods, _, _ = asyncio.run(lane._sources(date(2030, 1, 10), copy=True))
    assert asked == [] and [p["residence_uid"] for p in periods][-1] == "r3"
    assert set(json.loads(capsys.readouterr().err)["trips_read_ms"]) == {"records", "copy", "places", "corrections", "all"}

    asyncio.run(lane._sources(date(2030, 1, 10)))
    assert asked == [1]
    table.item = None
    asyncio.run(lane._sources(date(2030, 1, 10), copy=True))
    assert asked == [1, 1]


def test_the_route_is_signed_in_only_and_answers_two_flags(monkeypatch):
    import records_fixture
    import records_routes

    for name, value in records_fixture.env().items():
        monkeypatch.setenv(name, value)
    table = Table()
    monkeypatch.setattr(lane.lane_2b_home, "_table", lambda: table)
    monkeypatch.setattr(lane, "_read_home", lambda lo, hi: _full())
    event = {"requestContext": {"http": {"method": "POST", "path": "/records/home-check"}}, "headers": {}}
    assert records_routes.handle(event)["statusCode"] == 401 and table.puts == []
    event["headers"] = {"authorization": "Bearer " + records_fixture.token()}
    reply = records_routes.handle(event)
    assert reply["statusCode"] == 200 and json.loads(reply["body"]) == {"checked": True, "changed": False}
    assert len(table.puts) == 1
