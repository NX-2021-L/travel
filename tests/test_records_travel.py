"""FLY-TSK-102: the travel_records set (edit in place, add, replace, cancel, undo), clock times on a trip read, and a trip
of its own begun from one record.

Offline: moto tables, the REAL engine and handlers, a synthetic door key. Every record, name, place and date is invented.
"""
import asyncio
import json
import re
import sys
from datetime import date, timedelta
from pathlib import Path

import boto3
import pytest
from moto import mock_aws

sys.path.insert(0, str(Path(__file__).resolve().parent))
import records_fixture as fx  # noqa: E402
import test_records_writes  # noqa: E402,F401  (stubs io_kit_mcp_edge where it is not installed)

import contract  # noqa: E402
import lambda_function as lf  # noqa: E402
import lane_2a_records as lane  # noqa: E402
import lane_3a_trips  # noqa: E402
import records_routes as rr  # noqa: E402
import records_travel as rt  # noqa: E402
import records_writes as rw  # noqa: E402
import trip_engine  # noqa: E402

TABLE = "fixture-records"
SUB, OTHER = "synthetic-sub", "fixture-other-sub"
BASE = "/records/recordsets/travel_records"


def run(tool, **args):
    out = json.loads(asyncio.run(lf._TOOL_HANDLERS[tool](args))[0].text)
    return out["result"] if out["success"] else out


@pytest.fixture(autouse=True)
def world(monkeypatch):
    for k, v in fx.env().items():
        monkeypatch.setenv(k, v)
    monkeypatch.setenv("RECORDS_TABLE_NAME", TABLE)
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    monkeypatch.setattr(lf, "_dynamo_resource", None)
    monkeypatch.setattr(lane, "_resource", None)
    monkeypatch.setattr(lane_3a_trips, "_today", lambda: date.fromisoformat(fx.TODAY))
    monkeypatch.setattr(lane_3a_trips, "_periods", lambda read: [fx.HOME])
    monkeypatch.setattr(lane_3a_trips, "_read_home", lambda lo, hi: None)

    async def places():
        return []

    monkeypatch.setattr(lane_3a_trips, "_home_places", places)
    with mock_aws():
        d = boto3.resource("dynamodb", region_name=lf.REGION)
        d.create_table(TableName=TABLE, BillingMode="PAY_PER_REQUEST",
                       KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}, {"AttributeName": "sk", "KeyType": "RANGE"}],
                       AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}, {"AttributeName": "sk", "AttributeType": "S"}])
        flights = d.create_table(TableName=lf.TABLE_NAME, BillingMode="PAY_PER_REQUEST",
                                 KeySchema=[{"AttributeName": "flight_id", "KeyType": "HASH"}],
                                 AttributeDefinitions=[{"AttributeName": "flight_id", "AttributeType": "S"}])
        for r in fx.RECORDS:
            flights.put_item(Item=r)
        yield d


def call(method, path, body=None, sub=SUB, key=None, token=None):
    h = {"Authorization": f"Bearer {token or fx.token(sub=sub)}", **({"Idempotency-Key": key} if key else {})}
    r = rr.handle({"requestContext": {"http": {"method": method, "path": path}}, "headers": h, "body": json.dumps(body) if body else None})
    return r["statusCode"], json.loads(r["body"])


_n = iter(range(10 ** 6))


def intent(kind, key=None, sub=SUB, reason="fixture reason", **body):
    b = {"kind": kind, **({"reason": reason} if reason else {}), **body}
    return call("POST", BASE + "/intents", b, sub=sub, key=key or f"k{next(_n)}")


def rows():
    status, body = call("GET", BASE + "/rows")
    assert status == 200, body
    return {r["key"]: r for r in body["rows"]}


def trips():
    return run("list_trips")["trips"]


def trip_of(rid):
    return next((t for t in trips() if rid in t["record_ids"]), None)


def door_trip(rid):
    status, body = call("GET", "/records/recordsets/trips/rows")
    assert status == 200, body
    return next(r["values"] for r in body["rows"] if rid in r["values"]["record_ids"])


def made(**patch):
    status, rc = intent("create", patch=patch)
    assert status == 200, rc
    return rc["rows"][0]


def amend(row, key=None, **patch):
    return call("POST", BASE + "/intents", {"kind": "amend", "key": row["key"], "if_version": row["version"], "patch": patch,
                                            "reason": "fixture reason"}, key=key or f"k{next(_n)}")


def undo(rc, key=None, sub=SUB):
    return intent("undo", key=key, sub=sub, reason=None, undo_token=rc["undo"]["token"])


DRIVE = dict(kind="drive", date="2024-10-03", origin="Sample City B", destination="Sample City D")
STAY = dict(kind="lodging", name="Sample Inn", city="Sample City B", state="Sample State", country="Sampleland",
            first_night="2024-10-01", last_night="2024-10-03")
CAR = dict(kind="car_rental", company="Sample Car Hire", pickup_place="Sample City B", pickup_date="2024-10-02")


# ------------------------------------------------------------------ criterion 0: the clock times
def test_a_trip_read_carries_clock_times_when_held_and_null_when_not():
    leg = door_trip("F-OUT1")["legs"][0]
    assert leg["depart_time"] is None and leg["arrive_time"] is None
    status, rc = amend(rows()["F-OUT1"], depart_time="07:40", arrive_time="09:55")
    assert status == 200 and rc["rows"][0]["values"]["depart_time"] == "07:40"
    legs = door_trip("F-OUT1")["legs"]
    assert (legs[0]["depart_time"], legs[0]["arrive_time"]) == ("07:40", "09:55")
    assert legs[1]["depart_time"] is None


def test_a_time_inside_the_date_is_never_read_as_a_local_time(world):
    world.Table(lf.TABLE_NAME).update_item(Key={"flight_id": "F-OUT1"}, UpdateExpression="SET date_iso = :d, arrive_time = :a",
                                           ExpressionAttributeValues={":d": "2024-10-01T07:40:00Z", ":a": "later"})
    leg = door_trip("F-OUT1")["legs"][0]
    assert leg["depart_time"] is None and leg["arrive_time"] is None and leg["date"] == "2024-10-01"


@pytest.mark.parametrize("bad", ["7:40", "24:00", "07:60", "07:40Z", 740, "07:40\n"])
def test_a_malformed_time_is_refused_at_its_field(bad):
    status, rc = amend(rows()["F-OUT1"], depart_time=bad)
    assert status == 422 and rc["problems"][0]["field"] == "depart_time"


def test_a_trip_names_its_stays_cars_and_drives():
    made(**STAY)
    made(**CAR, dropoff_place="Sample City D", dropoff_date="2024-10-05")
    made(**DRIVE, via=["the coast road"], means="my car")
    t = door_trip("F-OUT1")
    assert (t["stays"][0]["name"], t["stays"][0]["city"]) == ("Sample Inn", "Sample City B")
    assert (t["rentals"][0]["company"], t["rentals"][0]["dropoff_place"]) == ("Sample Car Hire", "Sample City D")
    leg = next(x for x in t["legs"] if x["kind"] == "drive")
    assert (leg["via"], leg["means"]) == (["the coast road"], "my car")


# ------------------------------------------------------------------ criterion 1: edit in place
def test_a_drive_takes_via_and_means_in_words_with_a_receipt_and_undo():
    row = made(**DRIVE)
    assert row["values"]["means"] == "road" and row["values"]["trip_key"] == "F-OUT1"
    status, rc = amend(row, via=["the coast road"], means="my car")
    assert status == 200 and rc["status"] == "applied" and rc["refreshed"] == ["travel_records", "trips"]
    v = rc["rows"][0]["values"]
    assert (v["via"], v["means"]) == (["the coast road"], "my car")
    tool = run("get_travel_record", record_id=row["key"])
    assert tool["means"] == "road" and "means_text" not in tool  # what an older client sends back is still accepted
    status, back = undo(rc)
    assert status == 200 and back["rows"][0]["values"] == row["values"] and back["undo"] is None
    assert rows()[row["key"]]["version"] == row["version"]


def test_the_tools_still_accept_what_they_read_after_a_door_edit():
    row = made(**DRIVE)
    amend(row, means="my car")
    r = run("get_travel_record", record_id=row["key"])
    assert run("create_drive", date="2024-10-04", origin=r["origin"], destination=r["destination"], means=r["means"])["means"] == "road"
    assert run("update_drive", drive_id=row["key"], via=["inland"])["via"] == ["inland"]


@pytest.mark.parametrize("new,patch", [(STAY, {"last_night": "2024-10-04", "address": "1 Sample Street", "confirmation_code": "SAMPLE1", "place_label": "Inn",
                                               "check_in_time": "15:00", "check_out_time": "11:00"}),
                                       (CAR, {"dropoff_place": "Sample City D", "dropoff_date": "2024-10-06", "pickup_time": "10:00", "dropoff_time": "18:30"}),
                                       (DRIVE, {"via": ["one", "two"], "means": "a friend's van"})])
def test_every_editable_field_of_a_stay_car_and_drive_is_stored_and_undone(new, patch):
    assert set(patch) == set(rt.EDITABLE[new["kind"]])
    row = made(**new)
    status, rc = amend(row, **patch)
    assert status == 200 and {f: rc["rows"][0]["values"][f] for f in patch} == patch
    assert undo(rc)[1]["rows"][0]["values"] == row["values"]


def test_every_editable_field_of_a_flight_is_stored_cleared_and_undone():
    patch = {f: "Sample" for f in rt.EDITABLE["flight"]}
    patch.update(depart_time="07:40", arrive_time="09:55", arrive_date="2024-09-30", base_fare=10.5, extra_fees=0, total_paid=10.5)
    row = rows()["F-OUT1"]
    rc = amend(row, **patch)[1]
    assert {f: rc["rows"][0]["values"][f] for f in patch} == patch
    cleared = amend(rc["rows"][0], **{f: None for f in patch})[1]
    assert all(cleared["rows"][0]["values"].get(f) is None for f in patch)  # an arrival date not held is left out
    assert undo(cleared)[1]["rows"][0]["values"] == rc["rows"][0]["values"]


@pytest.mark.parametrize("empty", ["", None])
def test_an_empty_value_clears_a_stored_time(empty):
    row = made(**{**STAY, "check_in_time": "15:00"})
    assert row["values"]["check_in_time"] == "15:00"
    status, rc = amend(row, check_in_time=empty)
    assert status == 200 and "check_in_time" not in rc["rows"][0]["values"]
    assert "check_in_time" not in rows()[row["key"]]["values"]


def test_a_stored_time_stays_when_another_field_changes():
    row = made(**{**STAY, "check_in_time": "15:00"})
    status, rc = amend(row, last_night="2024-10-04")
    assert status == 200 and rc["rows"][0]["values"]["check_in_time"] == "15:00"
    assert rows()[row["key"]]["values"]["check_in_time"] == "15:00"


STAY_TIMES = {"check_in_time": "15:00", "check_out_time": "11:00"}
CAR_TIMES = {"pickup_time": "10:00", "dropoff_time": "18:30"}


@pytest.mark.parametrize("new, times", [(STAY, STAY_TIMES), (CAR, CAR_TIMES)])
def test_a_stay_or_car_created_with_times_holds_them_and_one_undo_cancels_it(new, times):
    status, rc = intent("create", patch={**new, **times})
    assert status == 200, rc
    row = rc["rows"][0]
    assert {f: rows()[row["key"]]["values"][f] for f in times} == times
    status, back = undo(rc)
    assert status == 200 and back["rows"][0]["values"]["status"] == "cancelled" and back["rows"][0]["retired"]


@pytest.mark.parametrize("new, times", [(STAY, STAY_TIMES), (CAR, CAR_TIMES)])
def test_a_stay_or_car_created_without_times_serves_none(new, times):
    row = made(**new)
    assert not set(times) & set(rows()[row["key"]]["values"])


@pytest.mark.parametrize("new, times, change", [(STAY, STAY_TIMES, {"name": "Other Inn"}),
                                                (CAR, CAR_TIMES, {"company": "Other Car Hire"})])
def test_a_replacement_stores_the_times_it_gives(new, times, change):
    old = made(**new)
    row = made(replaces=old["key"], **change, **times)
    assert row["key"] != old["key"]
    assert {f: rows()[row["key"]]["values"][f] for f in times} == times


def test_what_makes_a_record_itself_is_refused_with_a_way_on():
    row = made(**DRIVE)
    status, rc = amend(row, destination="Sample City E")
    assert status == 422 and rc["problems"][0]["field"] == "destination" and "replace this drive" in rc["problems"][0]["detail"]
    for f, v in (("status", "cancelled"), ("trip_key", "x"), ("depart_time", "07:40"), ("source", "x")):
        assert amend(row, **{f: v})[1]["problems"][0]["field"] == f
    assert amend(row, means=None)[1]["problems"][0]["field"] == "means"
    assert amend(made(**STAY), last_night="2024-09-30")[1]["problems"][0]["field"] == "last_night"
    assert rows()[row["key"]]["version"] == row["version"]


def test_an_edit_needs_a_reason_a_key_and_the_current_version():
    row = made(**DRIVE)
    body = {"kind": "amend", "key": row["key"], "if_version": row["version"], "patch": {"means": "my car"}}
    assert call("POST", BASE + "/intents", body, key="a")[1]["problems"][0]["field"] == "reason"
    assert call("POST", BASE + "/intents", {**body, "reason": "r"})[0] == 400
    assert call("POST", BASE + "/intents", {**body, "reason": "r", "if_version": None}, key="a")[0] == 422
    assert amend(row, means="my car")[0] == 200
    status, rc = amend(row, means="a van")
    assert status == 409 and rc["status"] == "conflict" and rc["rows"][0]["values"]["means"] == "my car"


def test_a_write_that_lands_between_the_read_and_the_store_is_a_conflict(monkeypatch):
    row, real = made(**DRIVE), rt._commit

    def raced(changes):
        monkeypatch.setattr(rt, "_commit", real)
        assert amend(row, means="first")[0] == 200
        return real(changes)

    monkeypatch.setattr(rt, "_commit", raced)
    status, rc = amend(row, means="second")
    assert status == 409 and rows()[row["key"]]["values"]["means"] == "first"


def test_the_same_key_writes_once_and_is_not_reused_for_another_request():
    row = made(**DRIVE)
    a, b = amend(row, key="same", means="my car"), amend(row, key="same", means="my car")
    assert a[0] == b[0] == 200 and a[1]["rows"] == b[1]["rows"] and b[1]["undo"] == a[1]["undo"]
    assert len(call("GET", BASE + "/writes")[1]) == 2  # the create and one amend
    assert amend(row, key="same", means="a van")[0] == 422


# ------------------------------------------------------------------ undo
def test_undo_is_refused_when_changed_since_expired_or_anothers(monkeypatch):
    row = made(**DRIVE)
    rc = amend(row, means="my car")[1]
    assert undo(rc, sub=OTHER)[0] == 422
    run("update_drive", drive_id=row["key"], via=["by a tool"])
    assert undo(rc)[0] == 409
    rc = amend(rows()[row["key"]], means="a van")[1]
    real = rw._now
    monkeypatch.setattr(rw, "_now", lambda: real() + timedelta(seconds=301))
    assert undo(rc)[0] == 422 and rows()[row["key"]]["values"]["means"] == "a van"
    assert intent("undo", undo_token="nonsense")[0] == 422


def test_undo_twice_under_one_key_is_one_undo():
    rc = amend(made(**DRIVE), means="my car")[1]
    assert undo(rc, key="u")[0] == undo(rc, key="u")[0] == 200
    assert undo(rc, key="other")[0] == 409


# ------------------------------------------------------------------ add, cancel, replace
def test_add_a_flight_home_closes_a_trip_with_no_way_home():
    out = made(kind="flight", date="2025-03-01", origin="aaa", dest="bbb", depart_time="07:40")
    t = trip_of(out["key"])
    assert t["last_basis"] == "undecided" and any(f.startswith("return not") for f in t["flags"])
    back = made(kind="flight", date="2025-03-05", origin="BBB", dest="AAA")
    assert back["values"]["trip_key"] == out["key"]
    t = trip_of(out["key"])
    assert (t["last_date"], t["last_basis"], t["nights"], t["flags"]) == ("2025-03-05", "recorded", 4, [])


def test_a_create_names_the_field_it_lacks_and_refuses_a_double():
    for kind, need in rt.REQUIRED.items():
        base = {"drive": DRIVE, "lodging": STAY, "car_rental": CAR, "flight": dict(kind="flight", date="2025-01-01", origin="AAA", dest="BBB")}[kind]
        for f in need:
            status, rc = intent("create", patch={k: v for k, v in base.items() if k != f})
            assert status == 422 and rc["problems"][0]["field"] == f
    made(**DRIVE)
    assert intent("create", patch=DRIVE)[0] == 422
    assert intent("create", patch={**DRIVE, "status": "active"})[1]["problems"][0]["field"] == "status"
    assert intent("create", patch={"kind": "home_places"})[1]["problems"][0]["field"] == "kind"


def test_an_undone_create_can_be_made_again():
    rc = intent("create", patch=DRIVE)[1]
    gone = undo(rc)[1]["rows"][0]
    assert gone["retired"] and gone["values"]["status"] == "cancelled" and gone["values"]["in_no_trip"] == "cancelled"
    again = made(**DRIVE, means="my car")
    assert again["key"] == rc["rows"][0]["key"] and again["values"]["status"] == "active" and "retired" not in again


def test_cancel_and_put_back():
    row = rows()["F-BACK1"]
    status, rc = call("POST", BASE + "/intents", {"kind": "retire", "key": "F-BACK1", "if_version": row["version"], "reason": "r"}, key="c1")
    assert status == 200 and rc["rows"][0]["values"]["status"] == "cancelled"
    assert undo(rc)[0] == 200 and rows()["F-BACK1"] == row
    assert "cancelled_at" not in run("get_flight", flight_id="F-BACK1")


def test_replace_is_one_write_that_carries_the_rest_and_one_undo_puts_both_back():
    old = made(**DRIVE, via=["the coast road"], means="my car")
    status, rc = intent("create", patch={"replaces": old["key"], "destination": "Sample City E"})
    assert status == 200, rc
    new, gone = rc["rows"]
    assert (new["values"]["destination"], new["values"]["via"], new["values"]["means"]) == ("Sample City E", ["the coast road"], "my car")
    assert new["values"]["trip_key"] == "F-OUT1" and gone["key"] == old["key"] and gone["values"]["status"] == "cancelled"
    assert run("get_travel_record", record_id=new["key"])["to_place_id"] == "addr:sample-city-e"  # placed again
    status, back = undo(rc)
    assert status == 200 and [r["values"]["status"] for r in back["rows"]] == ["cancelled", "active"]
    assert rows()[old["key"]]["values"] == old["values"]


def test_replacing_a_flight_keeps_no_clock_time_of_the_old_one():
    amend(rows()["F-BACK1"], depart_time="07:40", flight_number="SA1")
    rc = intent("create", patch={"replaces": "F-BACK1", "date": "2024-10-09"})[1]
    v = rc["rows"][0]["values"]
    assert (v["date"], v["origin"], v["dest"], v["flight_number"], v["depart_time"]) == ("2024-10-09", "BBB", "AAA", "SA1", None)


def test_a_replacement_that_changes_nothing_or_names_nothing_is_refused():
    old = made(**{**DRIVE, "sequence": 2}, via=["x"])
    for patch, field in (({"replaces": old["key"], "means": "my car"}, "replaces"), ({"replaces": "drive-0000000000000000", "date": "2024-10-04"}, "replaces"),
                         ({"replaces": old["key"], "kind": "flight"}, "kind")):
        assert intent("create", patch=patch)[1]["problems"][0]["field"] == field
    assert rows()[old["key"]]["values"]["status"] == "active"


def test_a_replacement_that_names_an_old_version_is_a_conflict_and_stores_nothing():
    old = made(**DRIVE)
    newer = amend(old, means="first")[1]["rows"][0]
    patch = {"replaces": old["key"], "destination": "Sample City E"}
    before = rows()
    status, rc = intent("create", patch=patch, if_version=old["version"])
    assert status == 409 and rc["status"] == "conflict" and rc["rows"][0]["version"] == newer["version"]
    assert rows() == before
    status, rc = intent("create", key="replace-once", patch=patch, if_version=newer["version"])
    assert status == 200 and rc["rows"][0]["values"]["means"] == "first" and rc["rows"][1]["values"]["status"] == "cancelled"
    assert intent("create", key="replace-once", patch=patch, if_version=newer["version"])[1]["rows"] == rc["rows"]  # a retry is the same write


def test_a_failed_half_of_a_replacement_stores_neither(monkeypatch):
    old, real = made(**DRIVE), rt._commit

    def raced(changes):
        monkeypatch.setattr(rt, "_commit", real)
        amend(old, means="first")
        return real(changes)

    monkeypatch.setattr(rt, "_commit", raced)
    assert intent("create", patch={"replaces": old["key"], "destination": "Sample City E"})[0] == 409
    assert {r["values"].get("destination") for r in rows().values() if r["values"]["kind"] == "drive"} == {"Sample City D"}


# ------------------------------------------------------------------ rows, descriptor, log
def test_rows_say_which_trip_or_why_none_and_match_the_trips():
    r = rows()
    assert r["F-OUT1"]["values"]["trip_key"] == "F-OUT1" and r["F-OUT1"]["values"]["what"] == "AAA → BBB"
    assert r["F-GONE"]["values"]["in_no_trip"] == "cancelled" and r["F-GONE"]["retired"]
    loose = {k for k, x in r.items() if x["values"]["in_no_trip"]}
    assert loose == {e["record_id"] for e in run("list_trips")["excluded"]}
    assert made(**{**STAY, "last_night": "2024-10-01"})["values"]["what"] == "Sample Inn, 1 night"


def test_the_descriptor_covers_every_value_and_marks_what_can_be_edited():
    d = call("GET", BASE + "/descriptor")[1]
    cols = {c["id"]: c for c in d["columns"]}
    assert len(cols) == len(d["columns"]) and d["capabilities"] == ["create", "amend", "retire"] and d["reason"] == "required"
    for new in (STAY, CAR, DRIVE):
        made(**new)
    for r in rows().values():
        assert set(r["values"]) <= set(cols)
    assert all(set(o["fields"]) <= set(cols) for o in cols["kind"]["options"])
    assert cols["depart_time"]["editable"] is True and cols["origin"]["editable"] == "on_create_only" and cols["status"]["editable"] is False


def test_the_descriptor_publishes_a_format_on_the_clock_fields_only():
    cols = call("GET", BASE + "/descriptor")[1]["columns"]
    held = {c["id"]: c for c in cols if "constraints" in c}
    assert set(held) == {"depart_time", "arrive_time", "check_in_time", "check_out_time", "pickup_time", "dropoff_time"}
    assert all(c["type"] == "text" and c["constraints"] == {"pattern": rt.CLOCK_PATTERN} for c in held.values())


@pytest.mark.parametrize("value", ["00:00", "07:40", "19:59", "23:59", "24:00", "9:30", "09:60", "09:30:00", "07:40Z",
                                   "07:40\n", " 07:40", ""])
def test_the_published_format_and_the_save_check_agree(value):
    # fullmatch: a JavaScript `$` without flags, as the page applies it, is the very end; Python's search is not
    published = re.fullmatch(rt.CLOCK_PATTERN, value) is not None
    assert published == (trip_engine.clock_time(value) is not None)


def test_the_set_is_served_but_not_listed():
    assert [s["id"] for s in call("GET", "/records/recordsets")[1]] == ["trips", "trip_corrections"]
    status, body = call("GET", "/records/recordsets/home_places/descriptor")  # the conformance run's unserved set
    assert status == 404 and body == call("GET", "/records/recordsets/no-such-set/descriptor")[1]


def test_the_log_names_each_write_oldest_first():
    rc = amend(made(**DRIVE), means="my car")[1]
    undo(rc)
    log = call("GET", BASE + "/writes")[1]
    assert [e["kind"] for e in log] == ["create", "amend", "undo"]
    assert all(e["door"] == "human" and e["principal"] == "you" for e in log)
    assert {e["kind"]: e.get("undo_closed") for e in log} == {"create": "changed", "amend": "changed", "undo": "is_undo"}


def test_a_records_history_is_bounded():
    row = made(**DRIVE)
    for n in range(rt.HISTORY_MAX + 3):
        row = amend(row, means=f"car {n}")[1]["rows"][0]
    assert len(call("GET", BASE + "/writes")[1]) == rt.HISTORY_MAX


# ------------------------------------------------------------------ criterion 2: a person only
def test_no_tool_gains_a_field_a_kind_or_the_history():
    caps = json.dumps(lf.build_caps())
    for word in ("means_text", "check_in_time", "pickup_time", contract.OWN_TRIP, rt.HISTORY):
        assert word not in caps
    row = made(**DRIVE)
    amend(rows()["F-OUT1"], depart_time="07:40")
    assert run("update_drive", drive_id=row["key"], means="my car")["error_envelope"]["code"] == "invalid"
    for out in (run("get_flight", flight_id="F-OUT1"), run("get_travel_record", record_id=row["key"]), run("search_travel_records"),
                run("list_trips"), run("update_flight", flight_id="F-OUT1", flight_number="x") , run("cancel_drive", drive_id=row["key"])):
        assert rt.HISTORY not in json.dumps(out)


# A trip's records as the tools answered them before FLY-TSK-102.
TOOL_KEYS = {"legs": {"record_id", "kind", "date", "from", "to"}, "stays": {"record_id", "first_night", "checkout"},
             "rentals": {"record_id", "pickup_date", "dropoff_date"}}


def test_a_tools_trip_says_what_it_said_before_and_the_doors_row_says_more():
    made(**STAY)
    made(**CAR, dropoff_place="Sample City D")
    made(**DRIVE, via=["the coast road"], means="my car")
    amend(rows()["F-OUT1"], depart_time="07:40", arrive_time="09:55", airline="Sample Air", flight_number="SA1")
    door = door_trip("F-OUT1")
    for tool in (trip_of("F-OUT1"), run("get_trip", trip_key="F-OUT1")):
        for part, keys in TOOL_KEYS.items():
            assert tool[part] and all(set(x) == keys for x in tool[part])
            assert all(set(x) == keys | set(lane_3a_trips.DOOR_ONLY[part]) for x in door[part])
            assert [{k: x[k] for k in keys} for x in door[part]] == tool[part]
        for word in ("Sample Inn", "Sample Car Hire", "Sample Air", "SA1", "the coast road", "my car", "07:40", "09:55"):
            assert word not in json.dumps(tool)


def test_no_tool_answers_with_a_value_only_the_door_writes():
    """Except that the flight tools answer with a flight's two times and its arrival date."""
    when = {"depart_time", "arrive_time", "arrive_date"}
    row = made(**DRIVE)
    amend(row, means="my car")
    amend(rows()["F-OUT1"], depart_time="07:40", arrive_time="09:55")
    flight = (run("get_flight", flight_id="F-OUT1"), run("search_flights"), run("update_flight", flight_id="F-OUT1", flight_number="x"),
              run("cancel_flight", flight_id="F-OUT1", dry_run=True))
    other = (run("get_travel_record", record_id=row["key"]), run("search_travel_records"), run("update_drive", drive_id=row["key"], via=["x"]))
    for out, allowed in [(o, when) for o in flight] + [(o, set()) for o in other]:
        text = json.dumps(out)
        assert out.get("success") is not False, text
        assert not any(w in text for w in (rt.DOOR_ONLY - allowed) | {"my car"})
        assert allowed or not any(w in text for w in ("07:40", "09:55"))


def test_only_the_human_door_reaches_the_set():
    row = rows()["F-OUT1"]
    body = {"kind": "amend", "key": "F-OUT1", "if_version": row["version"], "patch": {"depart_time": "07:40"}, "reason": "r"}
    for bad in (fx.token(principal_type="agent"), fx.other_key_token(), "an-api-key"):
        assert call("POST", BASE + "/intents", body, key="x", token=bad)[0] == 401
        for rows_of in ("travel_records", "trips", "trip_corrections"):
            assert call("GET", f"/records/recordsets/{rows_of}/rows", token=bad)[0] == 401
    assert rows()["F-OUT1"] == row


# ------------------------------------------------------------------ a trip of its own
def own(rid, sub=SUB):
    return call("POST", "/records/recordsets/trip_corrections/intents",
                {"kind": "create", "patch": {"kind": contract.OWN_TRIP, "record_ids": [rid]}, "reason": "r"}, sub=sub, key=f"k{next(_n)}")


def take_out(rid):
    lf._PRINCIPAL.set({"kind": "internal-key", "id": "tester"})
    try:
        assert run("record_trip_correction", kind="leave_out", record_ids=[rid])["status"] == "active"
    finally:
        lf._PRINCIPAL.reset()


def day_out(day="2024-11-10"):
    return made(kind="flight", date=day, origin="AAA", dest="AAA")


def test_a_record_in_no_trip_begins_one_and_undo_ends_it():
    rec = day_out()
    assert rec["values"]["in_no_trip"] == "at_home"
    status, rc = own(rec["key"])
    assert status == 200, rc
    t = trip_of(rec["key"])
    assert (t["key"], t["first_date"], t["last_date"], t["nights"]) == (rec["key"], "2024-11-10", "2024-11-10", 0)
    assert rows()[rec["key"]]["values"]["trip_key"] == rec["key"]
    token = rc["undo"]["token"]
    assert call("POST", "/records/recordsets/trip_corrections/intents", {"kind": "undo", "undo_token": token}, key="z")[0] == 200
    assert trip_of(rec["key"]) is None


def test_a_record_taken_out_of_a_trip_can_be_a_trip_and_take_others():
    stay = made(**{**STAY, "first_night": "2024-11-20", "last_night": "2024-11-22"})
    take_out(stay["key"])
    assert rows()[stay["key"]]["values"]["in_no_trip"] == "left_out"
    assert own(stay["key"])[0] == 200
    t = trip_of(stay["key"])
    assert (t["first_date"], t["last_date"], t["nights"]) == ("2024-11-20", "2024-11-23", 3)
    rec = day_out("2024-11-23")
    status, _ = call("POST", "/records/recordsets/trip_corrections/intents",
                     {"kind": "create", "patch": {"kind": "bring_in", "record_ids": [rec["key"]], "trip_key": t["key"]}, "reason": "r"}, key="b")
    assert status == 200 and rec["key"] in trip_of(stay["key"])["record_ids"]


def test_a_new_trip_is_refused_in_a_sentence_with_no_id():
    inside = made(**STAY)
    take_out(inside["key"])  # and it lies between the days of the trip it was in
    for rid, words in (("F-OUT1", "already in the trip"), ("F-GONE", "cancelled"), (inside["key"], "inside the trip")):
        status, rc = own(rid)
        assert status == 422 and words in rc["problems"][0]["detail"] and rid not in rc["problems"][0]["detail"]
    body = {"kind": "create", "patch": {"kind": contract.OWN_TRIP, "record_ids": ["F-GONE", "F-OUT1"]}, "reason": "r"}
    assert call("POST", "/records/recordsets/trip_corrections/intents", body, key="two")[0] == 422


def test_an_agent_cannot_begin_a_trip():
    rec = day_out()
    lf._PRINCIPAL.set({"kind": "internal-key", "id": "agent"})
    try:
        out = run("record_trip_correction", kind=contract.OWN_TRIP, record_ids=[rec["key"]])
    finally:
        lf._PRINCIPAL.reset()
    assert out["error_envelope"]["field"] == "kind" and contract.OWN_TRIP not in out["error"]


def test_the_trips_page_read_answers_each_set_as_its_own_route_does(world, monkeypatch):
    """FLY-TSK-107: one request, one read of the sources, the same bytes as the three rows routes."""
    reads = []
    real = lane_3a_trips._records
    monkeypatch.setattr(lane_3a_trips, "_records", lambda: reads.append(1) or real())
    status, page = call("GET", "/records/trips-page")
    assert status == 200, page
    assert len(reads) == 1
    for set_id in ("trips", "travel_records", "trip_corrections"):
        status, alone = call("GET", f"/records/recordsets/{set_id}/rows")
        assert status == 200
        assert page[set_id] == alone, set_id
    assert page["trips"]["rows"] and page["travel_records"]["rows"]


def test_the_trips_page_read_refuses_what_the_sets_refuse():
    r = rr.handle({"requestContext": {"http": {"method": "GET", "path": "/records/trips-page"}}, "headers": {}})
    assert r["statusCode"] == 401
    status, _ = call("POST", "/records/trips-page", {})
    assert status == 405


def test_a_stay_needs_a_state_only_where_the_country_uses_one():
    """FLY-TSK-108: new, replaced and tool-made stays share the rule; a stay with no state reaches a trip."""
    abroad = {k: v for k, v in STAY.items() if k != "state"}
    for country in ("US", "U.S.A.", "united states", "Canada", "au"):
        status, rc = intent("create", patch={**abroad, "country": country})
        assert status == 422 and rc["problems"][0]["field"] == "state", country
        out = run("create_lodging", **{**{k: v for k, v in abroad.items() if k != "kind"}, "country": country})
        assert out["success"] is False and "state" in out["error"], country
    tool = {k: v for k, v in abroad.items() if k != "kind"}
    made_by_tool = run("create_lodging", **{**tool, "name": "Fixture Lodge", "first_night": "2024-09-01", "last_night": "2024-09-02"})
    assert made_by_tool.get("success") is not False, made_by_tool
    rid = made(**abroad)["key"]
    assert rid in {r for t in trips() for r in t["record_ids"]}
    assert not rows()[rid]["values"].get("state")
    status, rc = intent("create", patch={"replaces": rid, "country": "US"})
    assert status == 422 and rc["problems"][0]["field"] == "state"


# ------------------------------------------------------------------ INT-PLN-044: trips home reads a window, not everything
def get(path, **query):
    r = rr.handle({"requestContext": {"http": {"method": "GET", "path": path}}, "queryStringParameters": query,
                   "headers": {"Authorization": f"Bearer {fx.token(sub=SUB)}"}})
    return r["statusCode"], json.loads(r["body"])


def test_the_ranged_page_holds_the_window_and_one_trips_records():
    _, every = get("/records/recordsets/trips/rows")
    all_trips = every["rows"]
    assert all_trips
    status, page = get("/records/trips-page", date_from="1900-01-01", date_to="2199-12-31", trip=all_trips[0]["key"])
    assert status == 200, page
    assert set(page) == {"trips", "travel_records", "selected", "no_trip_count"}
    assert [r["key"] for r in page["trips"]["rows"]] == [r["key"] for r in all_trips]
    assert page["selected"] == all_trips[0]["key"]
    mine = page["travel_records"]["rows"]
    assert {r["key"] for r in mine} == set(all_trips[0]["values"]["record_ids"])
    assert [r["values"]["day"] for r in mine] == sorted(r["values"]["day"] for r in mine)
    loose = get("/records/recordsets/travel_records/rows", trip="none")[1]["rows"]
    assert page["no_trip_count"] == len(loose) and all(r["values"]["trip_key"] is None for r in loose)
    counted = get("/records/recordsets/travel_records/rows", trip="none", limit="1")[1]["counts"]
    assert set(counted) == set(rt.KINDS) and sum(counted.values()) == len(loose)
    assert get("/records/recordsets/travel_records/rows", trip=all_trips[0]["key"])[1]["rows"] == mine
    assert get("/records/recordsets/trips/rows", key=all_trips[0]["key"])[1]["rows"] == all_trips[:1]


def test_a_window_that_holds_no_trip_selects_none_and_bad_dates_are_refused():
    status, page = get("/records/trips-page", date_from="1901-01-01", date_to="1901-12-31")
    assert status == 200 and page["trips"]["rows"] == [] and page["travel_records"]["rows"] == [] and page["selected"] is None
    for query in ({"date_from": "1901-01-01"}, {"date_from": "soon", "date_to": "1901-12-31"}, {"trip": "x"}):
        assert get("/records/trips-page", **query)[0] == 400, query
    assert get("/records/recordsets/trips/rows", ended_before="soon")[0] == 400


def test_earlier_is_past_trips_only_newest_first_and_pages():
    every = get("/records/recordsets/trips/rows")[1]["rows"]
    past = [r for r in every if r["values"]["state"] == "past"]
    got, cursor = [], None
    while True:
        query = {"ended_before": "2199-01-01", "limit": "1", **({"cursor": cursor} if cursor else {})}
        status, body = get("/records/recordsets/trips/rows", **query)
        assert status == 200, body
        got += body["rows"]
        cursor = body["next_cursor"]
        if not cursor:
            break
    assert got == past
    assert get("/records/recordsets/trips/rows", ended_before="1901-01-01")[1]["rows"] == []


def test_a_stay_and_a_car_take_times_no_tool_shows_and_a_record_without_one_is_served_as_before():
    stay = made(**STAY)
    assert not {"check_in_time", "check_out_time", "pickup_time"} & set(stay["values"])
    status, rc = amend(stay, check_in_time="15:00", check_out_time="11:00")
    assert status == 200, rc
    values = rows()[stay["key"]]["values"]
    assert (values["check_in_time"], values["check_out_time"]) == ("15:00", "11:00")
    assert "check_in_time" not in json.dumps(run("search_travel_records", limit=200))
    status, rc = amend(rows()[stay["key"]], check_in_time="3pm")
    assert status == 422 and rc["problems"][0]["field"] == "check_in_time"


def test_the_trips_page_logs_where_its_time_went_and_nothing_else(capsys):
    for query in ({}, {"date_from": "1900-01-01", "date_to": "2199-12-31"}):
        capsys.readouterr()
        assert get("/records/trips-page", **query)[0] == 200
        line = next(json.loads(s) for s in capsys.readouterr().err.splitlines() if "trips_page_ms" in s)
        assert set(line) == {"trips_page_ms"}
        assert {"read", "engine", "trip_rows", "record_rows", "encode", "all"} <= set(line["trips_page_ms"])
        assert all(type(v) is int for v in line["trips_page_ms"].values())


def test_a_flight_keeps_an_arrival_date_only_where_it_is_given(world):
    """Optional: none means the same day, a day early is the date line, two days early is refused, and empty removes it."""
    before = rows()["F-OUT1"]
    assert "arrive_date" not in before["values"]
    status, rc = amend(before, arrive_date="2024-09-29")
    assert status == 422 and "arrive_date" in json.dumps(rc)
    status, rc = amend(rows()["F-OUT1"], arrive_date="2024-09-30")
    assert status == 200 and rc["rows"][0]["values"]["arrive_date"] == "2024-09-30"
    assert door_trip("F-OUT1")["legs"][0]["arrive_date"] == "2024-09-30"
    status, rc = amend(rows()["F-OUT1"], arrive_date="")
    assert status == 200 and "arrive_date" not in rc["rows"][0]["values"]


# ------------------------------------------------------------------ the flight tools may save when a flight flies
def _held(flight_id):
    return rows()[flight_id]["values"]


def test_flight_tools_save_times_and_arrival_date_and_answer_with_them():
    made_one = run("create_flight", date="2025-03-01", origin="aaa", dest="bbb", depart_time="23:10", arrive_time="06:20",
                   arrive_date="2025-03-02")
    when = ("depart_time", "arrive_time", "arrive_date")
    assert tuple(made_one[f] for f in when) == ("23:10", "06:20", "2025-03-02")
    out = run("update_flight", flight_id=made_one["flight_id"], arrive_time="06:45")
    assert tuple(out[f] for f in when) == ("23:10", "06:45", "2025-03-02")
    run("update_flight", flight_id=made_one["flight_id"], flight_number="SA1", depart_time=None)
    for held in (run("get_flight", flight_id=made_one["flight_id"]), _held(made_one["flight_id"])):
        assert tuple(held[f] for f in when) == ("23:10", "06:45", "2025-03-02")
    dry = run("create_flight", date="2025-04-01", origin="AAA", dest="BBB", depart_time="07:40", dry_run=True)
    assert dry["resolved_call"]["underlying"][0]["body"]["depart_time"] == "07:40"


def test_the_three_are_the_only_fields_that_join_a_flight_answer():
    amend(rows()["F-OUT1"], depart_time="07:40", arrive_time="09:55", arrive_date="2024-10-01")
    stored = lf._get_table().get_item(Key={"flight_id": "F-OUT1"})["Item"]
    assert rt.HISTORY in stored  # the door kept its writes on the record, and no answer may carry them
    want = set(stored) - (rt.DOOR_ONLY - {"depart_time", "arrive_time", "arrive_date"})
    assert set(run("get_flight", flight_id="F-OUT1")) == want
    found = {x["flight_id"]: x for x in run("search_flights", limit=100)["flights"]}
    plain = next(x for k, x in found.items() if k != "F-OUT1")  # a flight that holds none: its summary is as before
    assert set(found["F-OUT1"]) == set(plain) | {"depart_time", "arrive_time", "arrive_date"}
    row = made(**DRIVE)
    amend(rows()[row["key"]], means="my car")
    for out in (run("get_travel_record", record_id=row["key"]), run("search_travel_records"), run("list_trips")):
        text = json.dumps(out)
        assert not [w for w in ("depart_time", "arrive_time", "arrive_date", "means_text", rt.HISTORY) if w in text]


@pytest.mark.parametrize("field,bad", [("depart_time", "7:40"), ("arrive_time", ""), ("arrive_date", "2025-02-27"),
                                       ("arrive_date", "March 2")])
def test_flight_tools_refuse_what_the_form_refuses(field, bad):
    out = run("create_flight", date="2025-03-01", origin="AAA", dest="BBB", **{field: bad})
    assert out["error_envelope"]["code"] == "invalid_value"
    ok = run("create_flight", date="2025-03-01", origin="AAA", dest="BBB")
    assert run("update_flight", flight_id=ok["flight_id"], **{field: bad})["error_envelope"]["code"] == "invalid_value"
    assert _held(ok["flight_id"])[field] is None if field != "arrive_date" else not _held(ok["flight_id"]).get(field)
