"""The trip engine (FLY-TSK-029-0D, BRD DOC-14994CDDA217 section 6.5, lane 2D).

Pure computation: no storage, no network, no wall clock. Records and residence periods in,
trips out. Lanes 3A (list_trips, get_trip) and 3B import this module; it exposes no HANDLERS and
is not in contract.LANE_MODULES.

ENTRY POINT
    compute_trips(records, home_periods, *, today, home_places=(), corrections=(),
                  near_home_km=50.0) -> dict

    records        flight rows (carry `flight_id`), and lodging / car_rental / drive records
                   (carry `kind` and `record_id`), as dicts. Any status; cancelled ones are
                   excluded with a stated disposition.
    home_periods   residence periods as finance returns them: residence_uid, first_night,
                   last_night (None = open), optional city/state/country/tenure/evidence. An
                   optional `places` list ({place_id, area_id, lat, lon, radius_km}) is accepted.
    home_places    home_places records ({residence_uid, valid_from, valid_to, places, status}).
    corrections    correction records (kind one of contract.CORRECTION_KINDS, date, record_ids,
                   status, author, question_id; contract.ADD_TO_TRIP also trip_key and trip_anchor; or contract.OWN_TRIP).
    today          ISO date or date; required, because the engine never reads a clock.
    Raises NoHomeRecorded when home_periods is empty (the read's NO_HOME_RECORDED refusal).

    Returns {"trips": [...], "excluded": [...], "unapplied_corrections": [...], "duplicate_inputs": [...]}, a PARTITION:
    every input record id is in exactly one trip's `record_ids` or in exactly one `excluded`
    entry {record_id, kind, disposition, detail}; an id supplied twice is one record (listed in duplicate_inputs). Dispositions are DISPOSITIONS. Trips are in
    chronological order (first_date, key); use order_trips_for_listing for the BRD list order.

Each trip carries the contract.TRIP_FIELDS plus first_rule / last_rule (contract.GET_TRIP_EXTRA_FIELDS),
record_ids, nights_exact, first_evidence_date / last_evidence_date, first_by / last_by (what set a recorded
boundary: the movement's record kind, or "correction"). A boundary basis is one of
contract.BASES: `recorded`; `derived` with the name of the rule in first_rule / last_rule (from_lodging,
forced, a_move); or `undecided`, which still shows a bound when one exists (rule `bounded`).
A boundary set by an active correction reads `recorded`, and the correction is listed in `corrections`.

Membership (FLY-TSK-100, design note DOC-2C1EA3FEC155): a contract.ADD_TO_TRIP correction places records that are in no
trip into the trip holding its trip_anchor, after every trip is cut, so it never changes how another trip is cut. One
that cannot be placed moves nothing and is in unapplied_corrections with `not_placed` {code in NOT_PLACED, record_ids,
date}. The newest active taking out or adding that names a record decides for it.

Determinism: inputs are sorted by explicit keys, sets are never iterated unsorted.
"""
import datetime as _dt
import math
import re

import contract

DISPOSITIONS = contract.DISPOSITIONS  # the vocabulary lives in the contract
KIND_ORDER = {"flight": 0, "drive": 1, "lodging": 2, "car_rental": 3}
STATE_ORDER = {"under way": 0, "upcoming": 1, "planned": 2, "past": 3}
_ONE = _dt.timedelta(days=1)
# Why an addition was not placed (_placement); the write path has one sentence for each (lane_2e_corrections.WHY_NOT).
NOT_PLACED = ("no_trip", "not_live", "in_another_trip", "apart", "passes_home", "runs_into", "no_longer_a_trip", "outside",
              "inside_another")


class NoHomeRecorded(Exception):
    """No residence period at all: the read refuses with NO_HOME_RECORDED."""


def _d(v):
    if v is None or v == "":
        return None
    if isinstance(v, _dt.datetime):
        return v.date()
    if isinstance(v, _dt.date):
        return v
    return _dt.date.fromisoformat(str(v)[:10])


def _iso(d):
    return d.isoformat() if d else None


# --------------------------------------------------------------------------- normalise
def _end(rec, pid, aid, lat=None, lon=None, label=()):
    """A place end. `label` names the record's own words for the place, first present wins (FLY-TSK-091)."""
    words = next((str(rec[k]).strip() for k in label if rec.get(k) and str(rec[k]).strip()), None)
    return {"place_id": rec.get(pid) or None, "area_id": rec.get(aid) or None,
            "lat": rec.get(lat) if lat else None, "lon": rec.get(lon) if lon else None, "label": words}


def _kind_of(rec):
    if rec.get("kind"):
        return rec["kind"]
    if rec.get("flight_id"):
        return "flight"
    return str(rec.get("record_id", "")).split("-")[0]


def _rid(rec):
    rid = rec.get("flight_id") or rec.get("record_id")
    if not rid:
        raise ValueError("record without flight_id or record_id")
    return rid


_CLOCK = re.compile(r"([01][0-9]|2[0-3]):[0-5][0-9]")


def clock_time(v):
    """A stored local clock time, "HH:MM", or None. A time in `date_iso` is never read as one: it is marked UTC, and
    nothing says it was meant as the airport's own clock."""
    return v if isinstance(v, str) and _CLOCK.fullmatch(v) else None


def drive_means(rec):
    """How a drive was made, in the person's words when they gave them (FLY-TSK-102), else the stored vocabulary word."""
    return rec.get("means_text") or rec.get("means") or None


def _shown(rec, kind):
    """What a trip read says about a record besides its dates and places: the record's own words, None when it has none."""
    if kind == "flight":
        return {"depart_time": clock_time(rec.get("depart_time")), "arrive_time": clock_time(rec.get("arrive_time")),
                "arrive_date": str(rec.get("arrive_date") or "")[:10] or None,
                "airline": rec.get("airline") or None, "flight_number": rec.get("flight_number") or None, "via": None, "means": None}
    if kind == "drive":
        return {"depart_time": None, "arrive_time": None, "arrive_date": None, "airline": None, "flight_number": None,
                "via": list(rec.get("via") or []) or None, "means": drive_means(rec)}
    fields = {"lodging": ("name", "city"), "car_rental": ("company", "pickup_place", "dropoff_place")}.get(kind, ())
    return {f: rec.get(f) or None for f in fields}


def _normalise(rec):
    """-> event dict, or None when the record cannot be read."""
    kind, rid = _kind_of(rec), _rid(rec)
    ev = {"id": rid, "kind": kind, "shown": _shown(rec, kind)}
    try:
        if kind == "flight":
            o, t = rec.get("origin"), rec.get("dest")
            ev.update(date=_d(rec.get("date_iso")), seq=rec.get("sequence") or 0, time=clock_time(rec.get("depart_time")) or "",
                      frm=_end(rec, "origin_place_id", "origin_area_id"), to=_end(rec, "dest_place_id", "dest_area_id"))
            # DOC-76D85C855CBE s5: a flight's place_id is `apt:` plus the existing origin / dest
            ev["frm"]["place_id"] = ev["frm"]["place_id"] or (f"apt:{o}" if o else None)
            ev["to"]["place_id"] = ev["to"]["place_id"] or (f"apt:{t}" if t else None)
            ok = ev["date"] and ev["frm"]["place_id"] and ev["to"]["place_id"]
        elif kind == "drive":
            ev.update(date=_d(rec.get("date")), seq=rec.get("sequence") or 0, time="",
                      frm=_end(rec, "from_place_id", "from_area_id", "from_lat", "from_lon"),
                      to=_end(rec, "to_place_id", "to_area_id", "to_lat", "to_lon", ("destination",)))
            ok = ev["date"] is not None
        elif kind == "lodging":
            first = _d(rec.get("first_night"))
            last = _d(rec.get("last_night")) or first
            ev.update(date=first, start=first, checkout=(last + _ONE) if last else None,
                      place=_end(rec, "place_id", "area_id", "lat", "lon", ("city", "place_label")))
            ok = first is not None and last >= first
        elif kind == "car_rental":
            pick = _d(rec.get("pickup_date"))
            drop = _d(rec.get("dropoff_date")) or pick
            ev.update(date=pick, start=pick, checkout=drop, place=_end(rec, "pickup_place_id", "pickup_area_id", label=("pickup_place",)))
            ok = pick is not None and drop >= pick
        else:
            ok = False
    except ValueError:
        ok = False
    return ev if ok else None


# --------------------------------------------------------------------------- home
class _Home:
    def __init__(self, periods, home_places):
        ps = [{"uid": p.get("residence_uid"), "first": _d(p.get("first_night")), "last": _d(p.get("last_night")),
               "src": p, "places": list(p.get("places") or [])} for p in periods]
        ps = [p for p in ps if p["first"]]
        ps.sort(key=lambda p: (p["first"], str(p["uid"])))
        if not ps:
            raise NoHomeRecorded("no residence period recorded")
        for hp in sorted((h for h in home_places if h.get("status", "active") != "cancelled"),
                         key=lambda h: (str(h.get("residence_uid")), str(h.get("valid_from")))):
            for p in ps:
                if p["uid"] == hp.get("residence_uid"):
                    p["places"].extend(hp.get("places") or [])
        self.periods = ps

    def on(self, d):
        """-> (periods covering d, covered). With none covering, the nearest period stands in and covered is False."""
        c = [p for p in self.periods if p["first"] <= d and (p["last"] is None or d <= p["last"])]
        if c:
            return c, True

        def gap(p):
            return (p["first"] - d).days if d < p["first"] else (d - p["last"]).days
        return [sorted(self.periods, key=lambda p: (gap(p), p["first"], str(p["uid"])))[0]], False


def _hav(a, b):
    la1, lo1, la2, lo2 = map(math.radians, (a[0], a[1], b[0], b[1]))
    h = math.sin((la2 - la1) / 2) ** 2 + math.cos(la1) * math.cos(la2) * math.sin((lo2 - lo1) / 2) ** 2
    return 6371.0 * 2 * math.asin(math.sqrt(h))


def _place_is(end, hp):
    """Same node by place_id, same metro by area_id, or within the home place's radius. Never string parsing."""
    if end.get("place_id") and end["place_id"] == hp.get("place_id"):
        return True
    if end.get("area_id") and end["area_id"] == hp.get("area_id"):
        return True
    r = hp.get("radius_km")
    if r and None not in (end.get("lat"), end.get("lon"), hp.get("lat"), hp.get("lon")):
        return _hav((end["lat"], end["lon"]), (hp["lat"], hp["lon"])) <= r
    return False


def _home_uid(end, periods):
    for p in periods:
        if any(_place_is(end, hp) for hp in p["places"]):
            return p["uid"]
    return None


def _home_ends(m, home):
    """-> (uid of the home a movement leaves or None, uid of the home it reaches or None)."""
    pto = home.on(m["date"])[0]
    pfrom = pto + [p for p in home.on(m["date"] - _ONE)[0] if p not in pto]  # slept at the old home the night before
    return _home_uid(m["frm"], pfrom), _home_uid(m["to"], pto)


# --------------------------------------------------------------------------- stretches
def _stretch(m, start_rec, lo, uid):
    return {"movs": [m], "start_rec": start_rec, "end_rec": False, "lo": lo, "hi": None, "uid": uid,
            "end_rule": None, "lodging": [], "rentals": []}


def _order_day(movs):
    """Same-day movements follow the chain of places (origin = previous destination); ties by seq, time, id."""
    rest, out = sorted(movs, key=lambda m: (m["seq"], m["time"], m["id"])), []
    while rest:
        dests = [m["to"]["place_id"] for m in rest]
        cur = next((m for m in rest if m["frm"]["place_id"] not in dests), rest[0])
        while cur:
            rest.remove(cur)
            out.append(cur)
            cur = next((m for m in rest if m["frm"]["place_id"] and m["frm"]["place_id"] == cur["to"]["place_id"]), None)
    return out


def _cut(movs, home, excluded):
    """Rules home_to_home and a_move: one line of movements -> stretches away from home."""
    by_day = {}
    for m in movs:
        by_day.setdefault(m["date"], []).append(m)
    line = [m for d in sorted(by_day) for m in _order_day(by_day[d])]
    stretches, cur, last_arrival = [], None, None
    for m in line:
        d = m["date"]
        from_uid, to_uid = _home_ends(m, home)
        fh, th = from_uid is not None, to_uid is not None
        if fh and th:
            if cur is not None:
                cur["hi"] = d
                stretches.append(cur)
                cur = None
            moved = from_uid != to_uid
            excluded.append({"record_id": m["id"], "kind": m["kind"], "disposition": "a_move" if moved else "at_home",
                             "detail": "arrives at a new residence on or after its first night" if moved
                             else "between places that count as home"})
            last_arrival = d
        elif fh:
            if cur is not None:
                cur["hi"] = d
                stretches.append(cur)
            cur = _stretch(m, True, last_arrival, from_uid)
        elif th:
            if cur is not None:
                cur["movs"].append(m)
                cur["end_rec"] = True
                cur["end_rule"] = "a_move" if to_uid != cur["uid"] else None
                stretches.append(cur)
                cur = None
            else:
                s = _stretch(m, False, last_arrival, to_uid)
                s["end_rec"] = True
                stretches.append(s)
            last_arrival = d
        elif cur is None:
            cur = _stretch(m, False, last_arrival, None)
        else:
            cur["movs"].append(m)
    if cur is not None:
        stretches.append(cur)
    return stretches


def _window(s):
    left = s["movs"][0]["date"] if s["start_rec"] else (s["lo"] or _dt.date.min)
    if s["end_rec"]:
        return left, s["movs"][-1]["date"], True
    return left, (s["hi"] or _dt.date.max), s["hi"] is None


def _attach(stretches, presences, home, excluded):
    """Rule one_line: lodging and rentals ride the same line. The first stretch whose window they overlap takes them
    (one container each). Leftovers away from home form presence-only stretches (no_flight_needed); at home, excluded."""
    wins = [_window(s) for s in stretches]
    loose = []
    for p in sorted(presences, key=lambda e: (e["start"], KIND_ORDER[e["kind"]], e["id"])):
        for s, (left, right, incl) in zip(stretches, wins):
            if p["start"] <= (right if incl else right - _ONE) and p["checkout"] >= left:
                s["lodging" if p["kind"] == "lodging" else "rentals"].append(p)
                break
        else:
            loose.append(p)
    extra, ends = [], []
    for p in loose:
        if _home_uid(p["place"], home.on(p["start"])[0]) is not None:
            excluded.append({"record_id": p["id"], "kind": p["kind"], "disposition": "at_home",
                             "detail": "stay or rental at a place that counts as home"})
            continue
        if extra and p["start"] <= ends[-1]:
            ends[-1] = max(ends[-1], p["checkout"])
        else:
            extra.append({"movs": [], "start_rec": False, "end_rec": False, "lo": None, "hi": None, "uid": None,
                          "end_rule": None, "lodging": [], "rentals": []})
            ends.append(p["checkout"])
        extra[-1]["lodging" if p["kind"] == "lodging" else "rentals"].append(p)
    return stretches + extra


# --------------------------------------------------------------------------- boundaries
def _all(s):
    """Every event of the stretch. `added`: movements an addition placed, kept apart from the stretch's own `movs`,
    which alone say how it was cut; placed stays and rentals sit in lodging and rentals. `placed` lists all of them."""
    return s["movs"] + s.get("added", []) + s["lodging"] + s["rentals"]


def _begin(e):
    return e.get("start") or e["date"]


def _end_day(e):
    return e.get("checkout") or e["date"]


def _evidence(s):
    return (min([m["date"] for m in s["movs"]] + [p["start"] for p in s["lodging"] + s["rentals"]]),
            max([m["date"] for m in s["movs"]] + [p["checkout"] for p in s["lodging"] + s["rentals"]]))


def _start(s):
    """recorded -> from_lodging -> forced -> bounded -> undecided. -> (date, basis, rule)"""
    if s["start_rec"]:
        return s["movs"][0]["date"], "recorded", None
    if s["lodging"]:
        ci = min(p["start"] for p in s["lodging"])
        if not s["movs"] or ci <= s["movs"][0]["date"]:
            return ci, "derived", "from_lodging"
    if s["lo"] is not None and s["lo"] == s["first_ev"]:
        return s["first_ev"], "derived", "forced"
    if s["lo"] is not None:
        return s["lo"], "undecided", "bounded"
    return s["first_ev"], "undecided", None


def _finish(s):
    if s["end_rec"]:
        return s["movs"][-1]["date"], ("derived" if s["end_rule"] else "recorded"), s["end_rule"]
    if s["lodging"]:
        co = max(p["checkout"] for p in s["lodging"])
        if co >= s["last_ev"] and (s["hi"] is None or co <= s["hi"]):
            return co, "derived", "from_lodging"
    if s["hi"] is not None and s["hi"] == s["last_ev"]:
        return s["last_ev"], "derived", "forced"
    if s["hi"] is not None:
        return s["hi"], "undecided", "bounded"
    return s["last_ev"], "undecided", None


def _places_visited(s, home=None):
    """Rule connection_or_visit: a place left the day it was reached is a connection, not a place visited.
    `home` is given for a trip with placed records: a movement that reaches home there visits no place."""
    movs, vis = s["movs"], []
    for i, m in enumerate(movs):
        last = i + 1 == len(movs)
        if (not last and movs[i + 1]["date"] == m["date"]) or (last and s["end_rec"]):
            continue
        if home is not None and _home_ends(m, home)[1] is not None:
            continue
        vis.append(m["to"])
    if not movs:
        vis = [p["place"] for p in sorted(s["lodging"] + s["rentals"], key=lambda e: (e["start"], e["id"]))]
    out = []
    for e in vis:
        k = _place_key(e)
        if k and (not out or out[-1] != k):
            out.append(k)
    return out


def _place_key(e):
    return e.get("area_id") or e.get("place_id")


def _words_of_key(k):
    """A place id read as words when no record names it: city:san-francisco -> san francisco; apt:LIS -> LIS."""
    _, _, rest = str(k).partition(":")
    return rest.replace("-", " ") if str(k).startswith("city:") else rest or str(k)


PLACE_LABEL_MAX = 3


def _place_label(s, visited):
    """The trip's place label (FLY-TSK-091): each place visited, in order, in the words of the trip's own records
    for it (a stay's city, a drive's destination, a rental's pickup place), else its id read as words; None when
    the trip visited no place. Past PLACE_LABEL_MAX places it ends "and N more"."""
    ends = [m["to"] for m in s["movs"]] + [p["place"] for p in sorted(s["lodging"] + s["rentals"], key=lambda e: (e["start"], e["id"]))]
    named = {}
    for e in ends:
        k = _place_key(e)
        if k and e.get("label") and k not in named:
            named[k] = e["label"]
    words = []
    for k in visited:
        w = named.get(k) or _words_of_key(k)
        if w and w not in words:
            words.append(w)
    if not words:
        return None
    head = ", ".join(words[:PLACE_LABEL_MAX])
    return head + (f" and {len(words) - PLACE_LABEL_MAX} more" if len(words) > PLACE_LABEL_MAX else "")


# --------------------------------------------------------------------------- the entry point
def compute_trips(records, home_periods, *, today, home_places=(), corrections=(), near_home_km=50.0):
    today = _d(today)
    if today is None:
        raise ValueError("today is required; the engine never reads the clock")
    home = _Home(list(home_periods), list(home_places))
    corr = sorted((c for c in corrections if c.get("status", "active") == "active"),
                  key=lambda c: (str(c.get("kind")), str(c.get("date")), ",".join(sorted(c.get("record_ids") or [])),
                                 str(c.get("created_at"))))
    left_out = {i for c in corr if c.get("kind") == contract.TAKE_OUT for i in (c.get("record_ids") or [])}

    excluded, seen, events, repeated = [], set(), [], []
    live = {}  # every record that is not cancelled and can be read, left out ones included: what an addition may place
    for rec in sorted(records, key=lambda r: (_rid(r), str(r.get("status")), str(r.get("date_iso") or r.get("first_night")))):
        rid, kind = _rid(rec), _kind_of(rec)
        why = None
        if rid in seen:  # the same id again is the same record: counted once, reported in duplicate_inputs
            repeated.append(rid)
            continue
        if rec.get("status") == "cancelled":
            why = ("cancelled", "status cancelled")
        elif rid in left_out:
            why = ("left_out", "a leave_out correction")
        seen.add(rid)
        ev = None if why and why[0] == "cancelled" else _normalise(rec)
        if ev is not None:
            live[rid] = ev
        if why is None and ev is None:
            why = ("unreadable", "missing or invalid fields")
        if why:
            excluded.append({"record_id": rid, "kind": kind, "disposition": why[0], "detail": why[1]})
        else:
            events.append(ev)

    movs = [e for e in events if e["kind"] in ("flight", "drive")]
    pres = [e for e in events if e["kind"] in ("lodging", "car_rental")]
    stretches = _attach(_cut(movs, home, excluded), pres, home, excluded)
    for s in stretches:
        s["first_ev"], s["last_ev"] = _evidence(s)
    stretches.sort(key=lambda s: (s["first_ev"], min(e["id"] for e in _all(s))))
    stretches, applied = _merge_together(stretches, corr)

    kept = []
    for s in stretches:
        b = _bounds(s, home, corr)
        applied.update(id(c) for c in b["corrections"])
        if b["day_out"]:
            excluded.extend({"record_id": e["id"], "kind": e["kind"], "disposition": "day_out_and_back",
                             "detail": "left and arrived home on the same day"} for e in _all(s))
        else:
            kept.append(s)
    not_placed = _begin_trips(kept, live, excluded, home, corr, applied)
    not_placed.update(_place_additions(kept, live, excluded, home, corr, applied))
    trips = [_finalize(s, home, today, corr, near_home_km) for s in kept]
    trips.sort(key=lambda t: (t["first_date"], t["key"]))
    _signals(trips)
    superseded = _superseded(corr)
    _arc(trips, [c for c in corr if c.get("kind") == "confirmed" and id(c) not in superseded], applied)
    excluded.sort(key=lambda x: (x["record_id"], x["disposition"]))
    unapplied = _unapplied(corr, applied, seen, not_placed)
    return {"trips": trips, "excluded": excluded, "unapplied_corrections": unapplied,
            "duplicate_inputs": sorted(set(repeated))}


def _superseded(corr):
    """Ids (of the active confirmations) that another active confirmation names in its `supersedes`."""
    named = {i for c in corr if c.get("kind") == "confirmed" for i in (c.get("supersedes") or [])}
    return {id(c) for c in corr if c.get("kind") == "confirmed" and c.get("correction_id") in named}


def _arc(trips, confirmations, applied):
    """arc: confirmed (an active confirmation's record set and both dates equal the trip's, and its id), else proposed
    (no flag, no signal, no undecided boundary), else detected. Reads the confirmations; changes no record or date."""
    for t in trips:
        ids = set(t["record_ids"])
        hit = [c for c in confirmations if set(c.get("record_ids") or []) == ids
               and c.get("first_date") == t["first_date"] and c.get("last_date") == t["last_date"]]
        for c in hit:
            applied.add(id(c))
        if hit:
            win = max(hit, key=lambda c: (str(c.get("created_at")), str(c.get("correction_id"))))  # newest; the id breaks a tie
            t["arc"], t["confirmation_id"] = "confirmed", win.get("correction_id")
        else:
            quiet = not t["flags"] and not t["signals"] and "undecided" not in (t["first_basis"], t["last_basis"])
            t["arc"], t["confirmation_id"] = ("proposed" if quiet else "detected"), None


def _unapplied(corr, applied, held, not_placed):
    """Every active correction that no longer fits: it matched nothing, or it names a record id the engine does not hold
    (any kind, leave_out included). A confirmation that another active confirmation supersedes is not reported.
    An addition that could not be placed says why in `not_placed`."""
    gone = _superseded(corr)
    out = []
    for c in corr:
        unknown = sorted({i for i in _named(c) if i not in held})
        if id(c) in not_placed:
            out.append({**c, "not_placed": not_placed[id(c)], **({"unknown_record_ids": unknown} if unknown else {})})
        elif unknown:
            out.append({**c, "unknown_record_ids": unknown})
        elif c.get("kind") != contract.TAKE_OUT and id(c) not in applied and id(c) not in gone:
            out.append(c)
    return out


def _anchor(c):
    return c.get("trip_anchor") or c.get("trip_key")


def _named(c):
    """The record ids a correction names; an addition also names the record that stands for its trip."""
    return list(c.get("record_ids") or []) + ([_anchor(c)] if c.get("kind") == contract.ADD_TO_TRIP and _anchor(c) else [])


def _said_when(c):
    return str(c.get("created_at")), str(c.get("correction_id"))


_MEMBERSHIP = (contract.TAKE_OUT, contract.ADD_TO_TRIP, contract.OWN_TRIP)


def _last_word(corr):
    """record id -> the newest taking out, adding or trip of its own that names it: that one decides for the record."""
    word = {}
    for c in sorted((c for c in corr if c.get("kind") in _MEMBERSHIP), key=_said_when):
        word.update((i, c) for i in (c.get("record_ids") or []))
    return word


def _begin_trips(stretches, live, excluded, home, corr, applied):
    """Begin a trip from each record a person says is one (contract.OWN_TRIP), oldest first; changes `stretches` and
    `excluded` in place. A record already in a trip needs none. -> like _place_additions, those that could not begin."""
    word, refused = _last_word(corr), {}
    for c in sorted((c for c in corr if c.get("kind") == contract.OWN_TRIP), key=_said_when):
        ids = [i for i in sorted(set(c.get("record_ids") or [])) if word[i] is c]
        held = {e["id"] for s in stretches for e in _all(s)}
        if all(i in held for i in ids):  # a newer correction decides, or the records themselves now make the trip
            applied.add(id(c))
            continue
        if any(i not in live for i in ids):
            refused[id(c)] = {"code": "not_live", "record_ids": [i for i in ids if i not in live], "date": None}
            continue
        s = _own_stretch([live[i] for i in ids if i not in held], home, c)
        span = _span(s, _bounds(s, home, corr))
        over = next((o for o in (_span(o, _bounds(o, home, corr)) for o in stretches) if _cross(span, o)), None)
        if over:
            refused[id(c)] = {"code": "inside_another", "record_ids": ids, "date": _iso(over[0])}
            continue
        stretches.append(s)
        excluded[:] = [x for x in excluded if x["record_id"] not in ids]
        applied.add(id(c))
    return refused


def _own_stretch(evs, home, c):
    moves = _order_day([e for e in evs if "frm" in e])
    s = {"movs": moves, "lodging": [e for e in evs if e["kind"] == "lodging"], "rentals": [e for e in evs if e["kind"] == "car_rental"],
         "start_rec": bool(moves) and _home_ends(moves[0], home)[0] is not None,
         "end_rec": bool(moves) and _home_ends(moves[-1], home)[1] is not None,
         "lo": None, "hi": None, "uid": None, "end_rule": None, "joined": [c], "own": True}
    s["first_ev"], s["last_ev"] = _evidence(s)
    return s


def _place_additions(stretches, live, excluded, home, corr, applied):
    """Place each addition, oldest first, in the stretch holding its anchor; changes `stretches` and `excluded` in place.
    -> {id(correction): {code, record_ids, date}} for those that could not be placed."""
    word, refused = _last_word(corr), {}
    for c in sorted((c for c in corr if c.get("kind") == contract.ADD_TO_TRIP), key=_said_when):
        ids = sorted(i for i in set(c.get("record_ids") or []) if word[i] is c)
        if not ids:  # a newer correction decides for every record it names: overruled, not at fault
            applied.add(id(c))
            continue
        at, cand, no = _placement(stretches, ids, _anchor(c), live, home, corr)
        if no:
            refused[id(c)] = no
            continue
        stretches[at] = {**cand, "joined": cand.get("joined", []) + [c]}
        put = set(ids)
        excluded[:] = [x for x in excluded if x["record_id"] not in put]
        applied.add(id(c))
    return refused


def _placement(stretches, ids, anchor, live, home, corr):
    """The one rule for what can belong to a trip (design note 3.3). -> (index, the stretch with the records in it, None)
    or (None, None, {code, record_ids, date}). Never guesses: every record is placed, or none is."""
    def no(code, which=ids, date=None):
        return None, None, {"code": code, "record_ids": list(which), "date": _iso(date)}

    at = next((k for k, s in enumerate(stretches) if any(e["id"] == anchor for e in _all(s))), None)
    if at is None:
        return no("no_trip")
    s = stretches[at]
    here = {e["id"] for e in _all(s)}
    ids = [i for i in ids if i not in here]  # one the records already put there needs no placing
    elsewhere = {e["id"] for k, o in enumerate(stretches) if k != at for e in _all(o)}
    if any(i in elsewhere for i in ids):
        return no("in_another_trip", [i for i in ids if i in elsewhere])
    if any(i not in live for i in ids):
        return no("not_live", [i for i in ids if i not in live])
    was = _bounds(s, home, corr)

    # a trip is an unbroken run of days: each record must meet it with no whole day between, through another one or not.
    # Movements whose way out or back is undecided, with nothing to bound it, leave that side open (as _window does).
    lo = _dt.date.min if s["movs"] and was["fb"] == "undecided" and s["lo"] is None else was["fd"]
    hi = _dt.date.max if s["movs"] and was["lb"] == "undecided" and s["hi"] is None else was["ld"]
    rest = [live[i] for i in ids]
    while True:
        meets = [e for e in rest if (_begin(e) - hi).days <= 1 and (lo - _end_day(e)).days <= 1]
        if not meets:
            break
        lo, hi = min([lo] + [_begin(e) for e in meets]), max([hi] + [_end_day(e) for e in meets])
        rest = [e for e in rest if all(e is not m for m in meets)]
    if rest:
        return no("apart", [e["id"] for e in rest])

    new = [live[i] for i in ids]
    moves = [e for e in new if "frm" in e]
    line = s["movs"] + s.get("added", []) + moves
    for m in moves:  # a trip leaves home once and reaches home once
        leaves, reaches = (u is not None for u in _home_ends(m, home))
        others = [o["date"] for o in line if o is not m]
        late = any(d < m["date"] for d in others) or (was["fb"] == "recorded" and m["date"] > was["fd"])
        early = any(d > m["date"] for d in others) or (was["lb"] == "recorded" and m["date"] < was["ld"])
        if (leaves and not reaches and late) or (reaches and not leaves and early) or \
                (leaves and reaches and was["fd"] < m["date"] < was["ld"]):
            return no("passes_home", [m["id"]], m["date"])

    cand = {**s, "added": s.get("added", []) + moves, "placed": s.get("placed", []) + new,
            "lodging": s["lodging"] + [e for e in new if e["kind"] == "lodging"],
            "rentals": s["rentals"] + [e for e in new if e["kind"] == "car_rental"]}
    cand["first_ev"], cand["last_ev"] = _evidence(cand)
    now = _bounds(cand, home, corr)
    if now["day_out"]:
        return no("no_longer_a_trip")
    out = [e["id"] for e in cand["placed"] if _begin(e) < now["fd"] or _end_day(e) > now["ld"]]
    if out:
        return no("outside", out)
    before, after = _span(s, was), _span(cand, now)
    for k, o in enumerate(stretches):
        other = _span(o, _bounds(o, home, corr)) if k != at else None
        if other and _cross(after, other) and not _cross(before, other):
            return no("runs_into", ids, other[0])
    return at, cand, None


def _span(s, b):
    """The days a trip is known to cover: its dates, or its records' where a boundary is undecided."""
    evs = _all(s)
    return (b["fd"] if b["fb"] != "undecided" else min(_begin(e) for e in evs),
            b["ld"] if b["lb"] != "undecided" else max(_end_day(e) for e in evs))


def _cross(a, b):
    return a[0] < b[1] and a[1] > b[0]  # one may end the day the other begins


def _merge_together(stretches, corr):
    """A `together` correction joins the stretches holding its records into one trip."""
    applied, out = set(), list(stretches)
    for c in corr:
        if c.get("kind") != "together":
            continue
        ids = set(c.get("record_ids") or [])
        hit = [s for s in out if {e["id"] for e in _all(s)} & ids]
        if hit:
            applied.add(id(c))
        if len(hit) < 2:
            continue
        hit.sort(key=lambda s: (s["first_ev"], min(e["id"] for e in _all(s))))
        a, z = hit[0], hit[-1]
        merged = {"movs": sorted([m for s in hit for m in s["movs"]], key=lambda m: (m["date"], m["seq"], m["time"], m["id"])),
                  "lodging": [p for s in hit for p in s["lodging"]], "rentals": [p for s in hit for p in s["rentals"]],
                  "start_rec": a["start_rec"], "lo": a["lo"], "uid": a["uid"],
                  "end_rec": z["end_rec"], "hi": z["hi"], "end_rule": z["end_rule"]}
        merged["first_ev"], merged["last_ev"] = _evidence(merged)
        out = [s for s in out if all(s is not h for h in hit)] + [merged]
        out.sort(key=lambda s: (s["first_ev"], min(e["id"] for e in _all(s))))
    return out, applied


def _bounds(s, home, corr):
    """The stretch's two boundaries and the corrections that touch it: its own records by rule, then the records an
    addition placed, then a stored left or returned, which has the last word."""
    ids = {e["id"] for e in _all(s)}
    fd, fb, fr = _start(s)
    ld, lb, lr = _finish(s)
    # first_by / last_by (FLY-TSK-091): what set a recorded boundary, the movement's record kind or "correction".
    fby = s["movs"][0]["kind"] if fb == "recorded" and s["movs"] else None
    lby = s["movs"][-1]["kind"] if lb == "recorded" and s["movs"] else None
    if s.get("placed"):
        ends = [(m["date"], *(u is not None for u in _home_ends(m, home))) for m in s.get("added", [])]
        away, back = [d for d, a, z in ends if a and not z], [d for d, a, z in ends if z and not a]
        if away and (fb != "recorded" or min(away) < fd):  # it leaves home: that settles the first date
            fd, fb, fr, fby = min(away), "recorded", None, "correction"
        if back and (lb != "recorded" or max(back) > ld):
            ld, lb, lr, lby = max(back), "recorded", None, "correction"
        first, last = min(map(_begin, s["placed"])), max(map(_end_day, s["placed"]))
        if first < fd:  # the trip holds the record, so its dates do; an undecided boundary stays undecided
            fd, fr = first, None
            fb, fby = (fb, fby) if fb == "undecided" else ("recorded", "correction")
        if last > ld:
            ld, lr = last, None
            lb, lby = (lb, lby) if lb == "undecided" else ("recorded", "correction")
    mine = []
    for c in corr:
        if not ids & set(c.get("record_ids") or []):
            continue
        if c.get("kind") == "returned" and _d(c.get("date")):
            ld, lb, lr, lby = _d(c["date"]), "recorded", None, "correction"
        elif c.get("kind") == "left" and _d(c.get("date")):
            fd, fb, fr, fby = _d(c["date"]), "recorded", None, "correction"
        elif c.get("kind") != "together" and all(c is not j for j in s.get("joined", [])):
            continue
        mine.append(c)
    return {"fd": fd, "fb": fb, "fr": fr, "fby": fby, "ld": ld, "lb": lb, "lr": lr, "lby": lby, "corrections": mine,
            # a day out and back is no trip, unless a person said it is one
            "day_out": not s.get("own") and fb != "undecided" and lb != "undecided" and fd == ld}


def _finalize(s, home, today, corr, near_km):
    b = _bounds(s, home, corr)
    fd, fb, fr, fby, ld, lb, lr, lby, mine = (b[k] for k in ("fd", "fb", "fr", "fby", "ld", "lb", "lr", "lby", "corrections"))
    if s.get("added"):  # one line of movements from here on; the boundaries are settled
        by_day = {}
        for m in s["movs"] + s["added"]:
            by_day.setdefault(m["date"], []).append(m)
        s = {**s, "movs": [m for d in sorted(by_day) for m in _order_day(by_day[d])], "added": []}
        s["first_ev"], s["last_ev"] = _evidence(s)
    recs = sorted(_all(s), key=lambda e: (e["date"], KIND_ORDER[e["kind"]], e.get("seq", 0), e["id"]))
    flags = []
    if fb == "undecided":
        flags.append("start not recorded")
    if lb == "undecided":
        flags.append("return not planned yet" if s["last_ev"] >= today and s["hi"] is None else "return not recorded")
    if any(not home.on(x)[1] for e in recs for x in (e["date"], e.get("checkout") or e["date"])):
        flags.append("home not recorded for these dates")
    if _near_unlisted(s, home, near_km):
        flags.append("is this place home")
    per = home.on(fd)[0][0]
    visited = _places_visited(s, home if s.get("placed") else None)
    return {
        "key": recs[0]["id"], "first_date": _iso(fd), "first_basis": fb, "first_rule": fr,
        "last_date": _iso(ld), "last_basis": lb, "last_rule": lr, "first_by": fby, "last_by": lby,
        "nights": max((ld - fd).days, 0),
        "nights_exact": fb != "undecided" and lb != "undecided",
        "first_evidence_date": _iso(s["first_ev"]), "last_evidence_date": _iso(s["last_ev"]),
        "places_visited": visited, "place": _place_label(s, visited),
        "legs": [{"record_id": m["id"], "kind": m["kind"], "date": _iso(m["date"]),
                  "from": m["frm"]["place_id"] or m["frm"]["area_id"], "to": m["to"]["place_id"] or m["to"]["area_id"], **m["shown"]}
                 for m in s["movs"]],
        "stays": [{"record_id": p["id"], "first_night": _iso(p["start"]), "checkout": _iso(p["checkout"]), **p["shown"]}
                  for p in sorted(s["lodging"], key=lambda e: (e["start"], e["id"]))],
        "rentals": [{"record_id": p["id"], "pickup_date": _iso(p["start"]), "dropoff_date": _iso(p["checkout"]), **p["shown"]}
                    for p in sorted(s["rentals"], key=lambda e: (e["start"], e["id"]))],
        "state": _state(fd, lb, ld, s, today), "flags": flags, "signals": [],
        "residence_period": {k: per["src"].get(k) for k in
                             ("residence_uid", "city", "state", "country", "first_night", "last_night", "tenure", "evidence")},
        "corrections": [{"correction_id": c.get("correction_id"), "kind": c.get("kind"), "status": c.get("status", "active"),
                         "date": c.get("date"), "date_iso": c.get("date_iso"), "record_ids": sorted(c.get("record_ids") or []),
                         "created_at": c.get("created_at"), "author": c.get("author"),
                         "question_id": c.get("question_id")} for c in mine],
        "record_ids": [e["id"] for e in recs],
    }


def _near_unlisted(s, home, km):
    """A place with coordinates that is not a listed home place, but lies within km of one: 'is this place home'."""
    for e in _all(s):
        ends = [e["place"]] if "place" in e else ([e["frm"], e["to"]] if e["kind"] == "drive" else [])
        pers = home.on(e["date"])[0]
        for end in ends:
            if None in (end.get("lat"), end.get("lon")) or _home_uid(end, pers) is not None:
                continue
            if any(None not in (hp.get("lat"), hp.get("lon")) and _hav((end["lat"], end["lon"]), (hp["lat"], hp["lon"])) <= km
                   for p in pers for hp in p["places"]):
                return True
    return False


def _state(fd, lb, ld, s, today):
    if fd > today:
        return "upcoming" if lb != "undecided" else "planned"
    if ld >= today or (lb == "undecided" and s["hi"] is None and s["last_ev"] >= today):
        return "under way"
    return "past"


def _signals(trips):
    """likely duplicate: two movements on one route within a day. unusually long: a complete trip over 3x the
    ninth decile of complete trips' nights, once there are ten to measure against."""
    legs = sorted(((l["from"] or "", l["to"] or "", l["date"], t["key"], l["record_id"]) for t in trips for l in t["legs"]))
    dup = set()
    for a, b in zip(legs, legs[1:]):
        if a[:2] == b[:2] and a[4] != b[4] and abs((_d(a[2]) - _d(b[2])).days) <= 1:
            dup.update((a[3], b[3]))
    nights = sorted(t["nights"] for t in trips if t["nights_exact"])
    limit = 3 * nights[min(len(nights) - 1, int(0.9 * len(nights)))] if len(nights) >= 10 else None
    for t in trips:
        if t["key"] in dup:
            t["signals"].append("likely duplicate")
        if limit is not None and t["nights_exact"] and t["nights"] > limit:
            t["signals"].append("unusually long")


def order_trips_for_listing(trips):
    """BRD list_trips order: under way, upcoming, planned (soonest first), then past newest first."""
    live = sorted((t for t in trips if t["state"] != "past"), key=lambda t: (STATE_ORDER[t["state"]], t["first_date"], t["key"]))
    past = sorted((t for t in trips if t["state"] == "past"), key=lambda t: (t["first_date"], t["key"]), reverse=True)
    return live + past


def trips_in_range(trips, date_from=None, date_to=None):
    """Trips overlapping [date_from, date_to] (ISO dates, both optional, inclusive)."""
    return [t for t in trips if (not date_to or t["first_date"] <= date_to) and (not date_from or t["last_date"] >= date_from)]
