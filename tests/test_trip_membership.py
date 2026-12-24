"""FLY-TSK-100 (BRD DOC-769B31750561 FR-32, A-6; T-22, T-23, T-24): take a record out of a trip, add one to a chosen trip.

Design note DOC-2C1EA3FEC155. Both gestures are trip corrections: taking out is `leave_out`, adding is
contract.ADD_TO_TRIP (io names the kind, so no test spells it). Offline: the real engine, the real handlers, moto
tables. Every id, place and date is invented.
"""
import json
import random
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import test_lane_3a_trips as t3a  # noqa: E402  (its offline world: moto tables, a stubbed finance, the real handlers)
import contract  # noqa: E402
import lane_2e_corrections as lane  # noqa: E402
import lane_3a_trips  # noqa: E402
import records_fixture as fx  # noqa: E402
import records_routes as rr  # noqa: E402
import records_writes as rw  # noqa: E402
import trip_engine as te  # noqa: E402

ADD, OUT = contract.ADD_TO_TRIP, contract.TAKE_OUT
world, call, flight, rec = t3a.world, t3a.call, t3a.flight, t3a.rec

HOM, AAA, BBB = ("apt:HOM", "city:hom"), ("apt:AAA", "city:aaa"), ("apt:BBB", "city:bbb")
HOME = {"residence_uid": "R1", "first_night": "2020-01-01", "last_night": None,
        "places": [{"place_id": "apt:HOM", "area_id": "city:hom"}]}


def fl(fid, day, o, d):
    return {"flight_id": fid, "date_iso": day, "origin_place_id": o[0], "origin_area_id": o[1], "dest_place_id": d[0],
            "dest_area_id": d[1], "status": "active"}


def stay(rid, first, last, p=AAA, **kw):
    return {"kind": "lodging", "record_id": rid, "first_night": first, "last_night": last, "place_id": p[0], "area_id": p[1],
            "status": "active", **kw}


def car(rid, a, b, p=AAA):
    return {"kind": "car_rental", "record_id": rid, "pickup_date": a, "dropoff_date": b, "pickup_place_id": p[0],
            "pickup_area_id": p[1], "status": "active"}


def drive(rid, day, o, d, seq=0):
    return {"kind": "drive", "record_id": rid, "date": day, "sequence": seq, "from_place_id": o[0], "from_area_id": o[1],
            "to_place_id": d[0], "to_area_id": d[1], "status": "active"}


def corr(cid, kind, ids, at=1, trip=None, status="active", **kw):
    c = {"correction_id": cid, "kind": kind, "record_ids": ids, "status": status, "created_at": f"2024-06-01T00:00:{at:02d}Z", **kw}
    return {**c, "trip_key": trip, "trip_anchor": trip} if trip else c


def run(records, corrections=()):
    return te.compute_trips(records, [HOME], today="2024-12-01", corrections=list(corrections))


def trip_of(res, rid):
    return next((t for t in res["trips"] if rid in t["record_ids"]), None)


def gone(res):
    return {x["record_id"]: x["disposition"] for x in res["excluded"]}


def why(res, cid):
    return next(u["not_placed"]["code"] for u in res["unapplied_corrections"] if u["correction_id"] == cid)


def dates(t):
    return t["first_date"], t["last_date"]


TRIP = [fl("out", "2024-03-10", HOM, AAA), fl("back", "2024-03-14", AAA, HOM)]


# ------------------------------------------------------------------ the engine: taking out (T-22)
def test_taking_out_moves_the_dates_and_retiring_restores_them():
    recs = [stay("lodging-a", "2024-03-10", "2024-03-12"), stay("lodging-b", "2024-03-13", "2024-03-15")]
    before = run(recs)
    assert dates(trip_of(before, "lodging-b")) == ("2024-03-10", "2024-03-16")
    after = run(recs, [corr("c1", OUT, ["lodging-b"])])
    assert gone(after) == {"lodging-b": "left_out"} and dates(trip_of(after, "lodging-a")) == ("2024-03-10", "2024-03-13")
    assert run(recs, [corr("c1", OUT, ["lodging-b"], status="retired")]) == before


# ------------------------------------------------------------------ the engine: adding (T-23)
def test_a_record_inside_the_dates_joins_and_changes_no_date():
    recs = TRIP + [drive("drive-local", "2024-03-10", HOM, HOM)]
    assert gone(run(recs)) == {"drive-local": "at_home"}
    res = run(recs, [corr("c1", ADD, ["drive-local"], trip="out")])
    (t,) = res["trips"]
    assert set(t["record_ids"]) == {"out", "back", "drive-local"} and dates(t) == ("2024-03-10", "2024-03-14")
    assert (t["first_basis"], t["first_by"]) == ("recorded", "flight") and res["excluded"] == [] and res["unapplied_corrections"] == []
    assert [c["correction_id"] for c in t["corrections"]] == ["c1"]
    assert "city:hom" not in t["places_visited"]


def test_a_record_that_begins_earlier_moves_the_first_date_and_says_a_correction_did():
    recs = TRIP + [stay("lodging-near", "2024-03-09", "2024-03-09", HOM)]
    (t,) = run(recs, [corr("c1", ADD, ["lodging-near"], trip="out")])["trips"]
    # the night before a recorded departure is attached by the engine or placed by the correction; the dates hold it
    assert "lodging-near" in t["record_ids"]
    recs = TRIP + [drive("drive-eve", "2024-03-09", HOM, HOM)]
    (t,) = run(recs, [corr("c1", ADD, ["drive-eve"], trip="out")])["trips"]
    assert dates(t) == ("2024-03-09", "2024-03-14") and (t["first_basis"], t["first_by"]) == ("recorded", "correction")
    assert t["key"] == "drive-eve" and t["nights"] == 5


def test_a_record_that_ends_later_moves_the_last_date():
    recs = TRIP + [drive("drive-late", "2024-03-15", HOM, HOM)]
    (t,) = run(recs, [corr("c1", ADD, ["drive-late"], trip="out")])["trips"]
    assert dates(t) == ("2024-03-10", "2024-03-15") and (t["last_basis"], t["last_by"]) == ("recorded", "correction")


def test_an_added_way_back_settles_an_undecided_return():
    recs = [fl("out", "2024-03-10", HOM, AAA), fl("home", "2024-03-14", AAA, HOM)]
    out = corr("c1", OUT, ["home"], 1)
    assert trip_of(run(recs, [out]), "out")["last_basis"] == "undecided"
    (t,) = run(recs, [out, corr("c2", ADD, ["home"], 2, "out")])["trips"]
    assert dates(t) == ("2024-03-10", "2024-03-14") and t["last_basis"] == "recorded" and t["flags"] == []


@pytest.mark.parametrize("extra,ids,trip,code", [
    ([], ["back"], "nowhere", "no_trip"),
    ([drive("drive-x", "2024-03-20", HOM, HOM)], ["drive-x"], "out", "apart"),
    ([drive("drive-x", "2024-03-07", HOM, HOM)], ["drive-x"], "out", "apart"),
    ([{**stay("lodging-x", "2024-03-11", "2024-03-12"), "status": "cancelled"}], ["lodging-x"], "out", "not_live"),
    ([{**stay("lodging-x", "2024-03-11", "2024-03-12"), "first_night": "bad"}], ["lodging-x"], "out", "not_live"),
    ([fl("o2", "2024-05-01", HOM, BBB), fl("b2", "2024-05-03", BBB, HOM)], ["o2"], "out", "in_another_trip"),
])
def test_a_record_that_cannot_belong_is_not_placed_and_says_why(extra, ids, trip, code):
    recs = TRIP + extra
    base, res = run(recs), run(recs, [corr("c1", ADD, ids, trip=trip)])
    assert (res["trips"], res["excluded"]) == (base["trips"], base["excluded"])  # nothing moved, nothing guessed
    assert why(res, "c1") == code


def test_a_way_home_in_the_middle_is_refused_and_so_is_running_into_the_next_trip():
    for mid in (fl("mid", "2024-03-12", BBB, HOM), fl("mid", "2024-03-12", HOM, BBB), fl("mid", "2024-03-12", HOM, HOM)):
        c = [corr("c1", OUT, ["mid"], 1), corr("c2", ADD, ["mid"], 2, "out")]
        assert why(run(TRIP + [mid], c), "c2") == "passes_home"
    nxt = TRIP + [stay("lodging-long", "2024-03-14", "2024-03-20", BBB), fl("o2", "2024-03-17", HOM, BBB), fl("b2", "2024-03-22", BBB, HOM)]
    c = [corr("c1", OUT, ["lodging-long"], 1), corr("c2", ADD, ["lodging-long"], 2, "out")]
    assert why(run(nxt, c), "c2") == "runs_into"


def test_a_stored_return_keeps_the_last_word():
    recs = TRIP + [drive("drive-late", "2024-03-15", HOM, HOM)]
    c = [corr("r", "returned", ["back"], date="2024-03-14"), corr("c1", ADD, ["drive-late"], 2, "out")]
    assert why(run(recs, c), "c1") == "outside"


def test_a_trip_that_would_become_a_day_out_and_back_takes_nothing():
    recs = [fl("out", "2024-03-10", HOM, AAA), fl("home", "2024-03-10", AAA, HOM)]
    c = [corr("c1", OUT, ["home"], 1), corr("c2", ADD, ["home"], 2, "out")]
    assert why(run(recs, c), "c2") == "no_longer_a_trip"


def test_several_records_are_placed_together_or_not_at_all():
    chain = TRIP + [drive("drive-1", "2024-03-15", HOM, HOM), drive("drive-2", "2024-03-16", HOM, HOM)]
    (t,) = run(chain, [corr("c1", ADD, ["drive-1", "drive-2"], trip="out")])["trips"]
    assert dates(t) == ("2024-03-10", "2024-03-16")  # the second reaches the trip through the first
    far = TRIP + [drive("drive-1", "2024-03-15", HOM, HOM), drive("drive-2", "2024-03-20", HOM, HOM)]
    res = run(far, [corr("c1", ADD, ["drive-1", "drive-2"], trip="out")])
    assert why(res, "c1") == "apart" and set(gone(res)) == {"drive-1", "drive-2"}


def test_a_record_from_a_day_out_and_back_can_be_added_and_the_rest_stays_out():
    recs = TRIP + [drive("drive-a", "2024-03-09", HOM, BBB, 0), drive("drive-b", "2024-03-09", BBB, HOM, 1)]
    res = run(recs, [corr("c1", ADD, ["drive-a"], trip="out")])
    assert len(res["trips"]) == 1 and gone(res) == {"drive-b": "day_out_and_back"}
    assert dates(res["trips"][0]) == ("2024-03-09", "2024-03-14")


# ------------------------------------------------------------------ the two together: the newest word on a record wins
def test_a_record_moves_from_one_trip_to_another_by_two_gestures_and_each_retires():
    recs = TRIP + [stay("lodging-m", "2024-03-15", "2024-03-16", BBB)]
    base = run(recs)
    assert len(base["trips"]) == 2 and why(run(recs, [corr("a", ADD, ["lodging-m"], trip="out")]), "a") == "in_another_trip"
    out, add = corr("o", OUT, ["lodging-m"], 1), corr("a", ADD, ["lodging-m"], 2, "out")
    moved = run(recs, [out, add])
    (t,) = moved["trips"]
    assert dates(t) == ("2024-03-10", "2024-03-17") and moved["unapplied_corrections"] == []
    assert run(recs, [out, {**add, "status": "retired"}]) == run(recs, [out])  # back in no trip
    under = run(recs, [{**out, "status": "retired"}, add])                     # the records have it again; reported
    assert (under["trips"], why(under, "a")) == (base["trips"], "in_another_trip")
    again = corr("o2", OUT, ["lodging-m"], 3)                                   # taken out again: the newest word
    res = run(recs, [out, add, again])
    assert gone(res) == {"lodging-m": "left_out"} and res["unapplied_corrections"] == []
    assert run(recs, [out, add, {**again, "status": "retired"}]) == moved


def test_an_addition_follows_its_anchor_and_is_reported_when_the_anchor_goes():
    recs = TRIP + [drive("drive-eve", "2024-03-09", HOM, HOM)]
    res = run(recs, [corr("a", ADD, ["drive-eve"], 1, "out"), corr("o", OUT, ["out"], 2)])
    assert why(res, "a") == "no_trip" and gone(res)["drive-eve"] == "at_home"
    ghost = run(recs, [corr("a", ADD, ["drive-eve"], 1, "never")])
    assert ghost["unapplied_corrections"][0]["unknown_record_ids"] == ["never"]


def test_every_record_stays_in_exactly_one_place_whatever_is_added():
    rng, placed = random.Random(100), 0
    places = [HOM, AAA, BBB]
    for _ in range(1200):
        recs = []
        for i in range(rng.randint(2, 9)):
            day, last = rng.randint(1, 20), rng.randint(0, 4)
            a, b = f"2024-03-{day:02d}", f"2024-03-{day + last:02d}"
            o, d = rng.choice(places), rng.choice(places)
            recs.append(rng.choice([fl(f"f{i}", a, o, d), drive(f"drive-{i}", a, o, d), stay(f"lodging-{i}", a, b, d), car(f"car_rental-{i}", a, b, d)]))
        ids = [r.get("flight_id") or r["record_id"] for r in recs]
        cs = [corr(f"c{k}", rng.choice([ADD, ADD, OUT, "together"]), rng.sample(ids, rng.randint(1, 2)), k, rng.choice(ids))
              for k in range(rng.randint(1, 5))]
        res = run(recs, cs)
        natural = {i for t in run(recs, [c for c in cs if c["kind"] != ADD])["trips"] for i in t["record_ids"]}
        assert sorted([i for t in res["trips"] for i in t["record_ids"]] + [x["record_id"] for x in res["excluded"]]) == sorted(ids)
        for t in res["trips"]:
            assert t["first_date"] <= t["last_date"]
            for c in t["corrections"]:  # a trip that lists an addition holds what it added, inside its dates
                if c["kind"] == ADD:
                    for r in recs:
                        rid = r.get("flight_id") or r["record_id"]
                        if rid in c["record_ids"] and rid in t["record_ids"] and rid not in natural:
                            placed += 1
                            ev = te._normalise(r)
                            assert t["first_date"] <= te._iso(te._begin(ev)) and te._iso(te._end_day(ev)) <= t["last_date"]
        assert run(list(reversed(recs)), list(reversed(cs))) == res  # the order of the inputs never matters
    assert placed > 50  # the check above had something to check


# ------------------------------------------------------------------ the handlers: preview, store, refuse (T-22, T-23)
def _world(w):
    flight(w, "out", "2026-03-10", "SEA", "JFK")
    flight(w, "back", "2026-03-14", "JFK", "SEA")
    seattle = dict(from_place_id="apt:SEA", from_area_id="city:seattle", to_place_id="apt:SEA", to_area_id="city:seattle")
    rec(w, "drive", "eve", date="2026-03-09", sequence=0, **seattle)
    rec(w, "drive", "far", date="2026-04-20", sequence=0, **seattle)
    rec(w, "lodging", "in", first_night="2026-03-10", last_night="2026-03-12", place_id="city:new-york", area_id="city:new-york")


def _stored(w):
    return [i for i in w.records.scan()["Items"] if i["kind"] == "correction"]


def _add(ids, trip, **kw):
    return call("record_trip_correction", {"kind": ADD, "record_ids": ids, "trip_key": trip, "reason": "fixture", **kw})


def _listing():
    r = call("list_trips", {})["result"]
    return {k: r[k] for k in ("trips", "excluded", "unapplied_corrections")}


def _bare(listing):
    """The listing without the retired corrections a trip still lists."""
    return {**listing, "trips": [{**t, "corrections": [c for c in t["corrections"] if c["status"] == "active"]} for t in listing["trips"]]}


def test_adding_is_shown_first_then_stored_then_retired(world):
    _world(world)
    before = _listing()
    shown = _add(["drive-eve"], "out", dry_run=True)["result"]["resolved_call"]
    assert _stored(world) == [] and _listing() == before  # a preview writes nothing
    d = {x["pointer"]: x for x in shown["diff"]}
    assert [(t["key"], t["first_date"]) for t in d["/trips"]["before"]] == [("out", "2026-03-10")]
    assert [(t["key"], t["first_date"]) for t in d["/trips"]["after"]] == [("drive-eve", "2026-03-09")]
    assert (d["/in_no_trip"]["before"], d["/in_no_trip"]["after"]) == (["drive-eve"], [])
    made = _add(["drive-eve"], "out")["result"]
    assert (made["trip_key"], made["trip_anchor"]) == ("out", "out")
    (t,) = _listing()["trips"]
    assert (t["key"], t["first_date"], t["first_basis"]) == ("drive-eve", "2026-03-09", "recorded")
    b = call("get_trip", {"trip_key": "drive-eve"})["result"]["boundaries"]["first"]
    assert [c["correction_id"] for c in b["corrections"]] == [made["correction_id"]]  # what set the date is named
    assert call("retire_trip_correction", {"correction_id": made["correction_id"]})["success"]
    assert _bare(_listing()) == before and len(_stored(world)) == 1


def test_taking_out_is_shown_first_and_retiring_restores_both(world):
    _world(world)
    before = _listing()
    ask = {"kind": OUT, "record_ids": ["back"], "reason": "fixture"}
    shown = call("record_trip_correction", {**ask, "dry_run": True})["result"]["resolved_call"]
    d = {x["pointer"]: x for x in shown["diff"]}
    assert d["/in_no_trip"]["after"] == ["back"] and d["/trips"]["before"][0]["last_date"] == "2026-03-14"
    assert d["/trips"]["after"][0]["last_date"] == "2026-03-13" and _stored(world) == []
    cid = call("record_trip_correction", ask)["result"]["correction_id"]
    now = _listing()
    assert now["trips"][0]["last_date"] == "2026-03-13" and "back" in {x["record_id"] for x in now["excluded"]}
    call("retire_trip_correction", {"correction_id": cid})
    assert _bare(_listing()) == before


def test_the_anchor_is_the_trips_own_record_not_one_that_was_added(world):
    _world(world)
    eve = _add(["drive-eve"], "out")["result"]
    rec(world, "drive", "end", date="2026-03-15", sequence=0, from_place_id="apt:SEA", from_area_id="city:seattle",
        to_place_id="apt:SEA", to_area_id="city:seattle")
    end = _add(["drive-end"], "drive-eve")["result"]  # the trip's key is now the added record
    assert (end["trip_key"], end["trip_anchor"]) == ("drive-eve", "out")
    call("retire_trip_correction", {"correction_id": eve["correction_id"]})
    (t,) = _listing()["trips"]
    assert (t["first_date"], t["last_date"]) == ("2026-03-10", "2026-03-15")


def test_a_preview_warns_when_another_correction_would_stop_applying(world):
    _world(world)
    made = _add(["drive-eve"], "out")["result"]
    shown = call("record_trip_correction", {"kind": OUT, "record_ids": ["out"], "dry_run": True})["result"]["resolved_call"]
    assert any(made["correction_id"] in w for w in shown["warnings"])


@pytest.mark.parametrize("ids,trip,field,words", [
    (["drive-far"], "out", "record_ids", "whole day"),
    (["lodging-in"], "out", "record_ids", "already in"),
    (["drive-eve"], "nowhere", "trip_key", "no trip"),
    (["drive-eve"], None, "trip_key", "required"),
    (["ghost"], "out", "record_ids", "No such record"),
])
@pytest.mark.parametrize("dry", [True, False])
def test_what_cannot_belong_is_refused_with_a_sentence_and_nothing_is_stored(world, ids, trip, field, words, dry):
    _world(world)
    out = _add(ids, trip, dry_run=dry)
    env = out["error_envelope"]
    assert (out["success"], env["code"], env["field"]) == (False, "invalid", field)
    assert words in env["message"] and env["message"].endswith(".") and _stored(world) == []
    assert words == "No such record" or ids[0] not in env["message"]  # the page shows it, and no screen shows an id


def test_with_several_records_the_refusal_names_the_one_at_fault(world):
    _world(world)
    message = _add(["drive-eve", "drive-far"], "out")["error_envelope"]["message"]
    assert "drive-far" in message and "drive-eve" not in message and _stored(world) == []


def test_every_reason_the_engine_gives_has_a_sentence():
    assert set(lane.WHY_NOT) == set(te.NOT_PLACED)


def test_only_an_adding_names_a_trip(world):
    _world(world)
    out = call("record_trip_correction", {"kind": OUT, "record_ids": ["out"], "trip_key": "out"})
    assert out["error_envelope"]["field"] == "trip_key"


def test_with_no_home_an_adding_is_refused_and_a_taking_out_says_its_effect_is_unknown(world):
    _world(world)
    world.finance.exc = TimeoutError("fixture")
    out = _add(["drive-eve"], "out")
    assert out["success"] is False and _stored(world) == []
    shown = call("record_trip_correction", {"kind": OUT, "record_ids": ["out"], "dry_run": True})["result"]["resolved_call"]
    assert "diff" not in shown and shown["warnings"]
    assert call("record_trip_correction", {"kind": OUT, "record_ids": ["out"]})["success"]  # storing it needs no home read


# ------------------------------------------------------------------ the records door (T-24)
def _door(monkeypatch, method, tail, body=None, key="fixture-key"):
    for k, v in fx.env().items():
        monkeypatch.setenv(k, v)
    path = f"/records/recordsets/{tail}"
    r = rr.handle({"requestContext": {"http": {"method": method, "path": path}}, "rawPath": path, "rawQueryString": "",
                   "headers": {"Authorization": f"Bearer {fx.token()}", "Idempotency-Key": key},
                   "body": json.dumps(body) if body is not None else None})
    return r["statusCode"], json.loads(r["body"])


def test_the_set_is_still_served_and_its_actions_keep_their_names(world, monkeypatch):
    status, d = _door(monkeypatch, "GET", "trip_corrections/descriptor")
    assert status == 200 and (d["id"], d["capabilities"], d["reason"]) == ("trip_corrections", ["create", "retire"], "required")
    assert set(rw._KINDS) == {"create", "retire", "undo"}
    assert {"record_trip_correction", "retire_trip_correction"} <= set(contract.TOOL_NAMES)
    kinds = [o["value"] for o in next(c for c in d["columns"] if c["id"] == "kind")["options"]]
    assert kinds == ["returned", "left", "together", "leave_out", "confirmed", ADD, contract.OWN_TRIP]
    assert contract.OWN_TRIP not in contract.CORRECTION_KINDS  # the door's alone: no tool offers it (FLY-TSK-102)


def test_adding_through_the_door_stores_once_replays_and_undoes(world, monkeypatch):
    _world(world)
    ask = {"kind": "create", "reason": "fixture", "patch": {"kind": ADD, "record_ids": ["drive-eve"], "trip_key": "out"}}
    status, rc = _door(monkeypatch, "POST", "trip_corrections/intents", ask)
    assert status == 200 and rc["rows"][0]["values"]["trip_key"] == "out", rc
    status, again = _door(monkeypatch, "POST", "trip_corrections/intents", ask)  # a replay, not "already in that trip"
    assert status == 200 and again["rows"] == rc["rows"] and len(_stored(world)) == 1
    other = {**ask, "patch": {**ask["patch"], "trip_key": "back"}}
    assert _door(monkeypatch, "POST", "trip_corrections/intents", other)[0] == 422  # the key was used for another intent
    status, un = _door(monkeypatch, "POST", "trip_corrections/intents", {"kind": "undo", "undo_token": rc["undo"]["token"]}, "fixture-key-2")
    assert status == 200 and un["rows"][0]["retired"] is True
    assert _listing()["trips"][0]["first_date"] == "2026-03-10"


def test_a_refusal_through_the_door_names_the_field(world, monkeypatch):
    _world(world)
    ask = {"kind": "create", "reason": "fixture", "patch": {"kind": ADD, "record_ids": ["drive-far"], "trip_key": "out"}}
    status, rc = _door(monkeypatch, "POST", "trip_corrections/intents", ask)
    assert status == 422 and rc["problems"][0]["field"] == "record_ids" and _stored(world) == []
