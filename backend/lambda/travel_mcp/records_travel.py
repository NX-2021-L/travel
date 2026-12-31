"""The travel_records set of the records door (FLY-TSK-102): the records trips are made of, one row each, edited in place.

  GET  /records/recordsets/travel_records/{descriptor,rows,writes}
  POST /records/recordsets/travel_records/intents     create | amend | retire | undo   (Idempotency-Key, reason, receipt)

Rows are the flights table and the lodging, car rental and drive records, with the trip each is in or why it is in none.
A create may name `replaces`: the new record is made and the old one cancelled in one transaction, and one undo puts both
back. With `if_version` it is a conflict, and stores nothing, when the old record changed since it was read. Nothing is deleted: retire cancels, and an undo puts back what a write changed.

A person only: the door admits no other principal, and no tool, schema or permission rule names this set. Of the fields it
adds, the two flight tools may write and answer with a flight's depart_time, arrive_time and arrive_date, under the same checks; none names a drive's means in words or a stay's or car's times. The tools keep their own rules. The set is served
but not listed by GET /recordsets, so a host that draws one tab per listed set draws no new one.

Every write is kept on the record it changed (HISTORY, the newest HISTORY_MAX of them): what was there before is what an
undo restores. lambda_function._success takes HISTORY out of every tool's answer. A change made by a tool is not in it,
and closes the undo of the write before it. No table, index or permission is new.
"""
import asyncio
import base64
import hashlib
import json
import re
import sys
from datetime import date, timedelta
from decimal import Decimal

from botocore.exceptions import ClientError

import contract
import lane_2a_records as lane
import records_writes as rw
import trip_engine
from records_writes import Refusal

SET = "travel_records"
HISTORY = "door_history"  # the attribute of a record that holds its door writes, oldest first
HISTORY_MAX = 25
# Attributes this door writes (the flight tools write and answer with a flight's times and arrival date). No other tool
# answers with one (lambda_function._success): what an agent is told is io's call.
# INT-PLN-044: the clock times of a stay and a car, optional; a record that holds none is served without the field
STAY_CLOCK, CAR_CLOCK = ("check_in_time", "check_out_time"), ("pickup_time", "dropoff_time")
# a flight's arrival date, only where it may differ from the day it leaves; none held means the same day
ARRIVE_DATE = "arrive_date"
DOOR_ONLY = frozenset({HISTORY, "depart_time", "arrive_time", ARRIVE_DATE, "means_text", *STAY_CLOCK, *CAR_CLOCK})
REFRESHED = [SET, "trips"]
CAPABILITIES = ["create", "amend", "retire"]
FLIGHT = "flight"
KINDS = (FLIGHT,) + tuple(lane.KINDS)
MONEY = ("base_fare", "extra_fees", "total_paid")
FLIGHT_CLOCK = ("depart_time", "arrive_time")
CLOCK = FLIGHT_CLOCK + STAY_CLOCK + CAR_CLOCK
MEANS_MAX = 200
# what the descriptor publishes for a clock field: the form trip_engine.clock_time takes
CLOCK_PATTERN = f"^{trip_engine._CLOCK.pattern}$"

# What makes a record the record it is: set on create only; to change it, replace the record.
IDENTITY = {FLIGHT: ("date", "origin", "dest"),
            "lodging": ("name", "city", "state", "country", "first_night"),
            "car_rental": ("company", "pickup_place", "pickup_date"),
            "drive": ("date", "origin", "destination")}
EDITABLE = {FLIGHT: FLIGHT_CLOCK + ("arrive_date",) + ("airline", "flight_number", "booked_class", "confirmation_code", "trip_city", "cost_type") + MONEY
            + ("funding_source", "website"),
            "lodging": ("last_night", "address", "confirmation_code", "place_label") + STAY_CLOCK,
            "car_rental": ("dropoff_place", "dropoff_date") + CAR_CLOCK,
            "drive": ("via", "means")}
CREATE_ONLY = {FLIGHT: ("sequence",), "lodging": (), "car_rental": ("confirmation_code",), "drive": ("sequence",)}
# state is part of what a stay is, but needed only where contract.state_required says so
REQUIRED = {k: tuple(f for f in IDENTITY[k] if f != "state") + (("last_night",) if k == "lodging" else ()) for k in KINDS}
KEPT = {"last_night", "means"}  # can be changed, never emptied
FIELDS = {k: IDENTITY[k] + EDITABLE[k] + CREATE_ONLY[k] for k in KINDS}
# Carried by a replacement besides the fields above, unless the words they describe changed (then the place is worked out
# again). A flight's clock times are never carried: they were another flight's.
_CARRIED = {FLIGHT: ("international", "eqm_miles"), "lodging": ("source",), "car_rental": ("source",), "drive": ("source",)}
_PLACED = {"lodging": ((("name", "city", "state", "country"), ("place_id", "area_id", "place_label", "lat", "lon")),),
           "car_rental": ((("pickup_place",), ("pickup_place_id", "pickup_area_id")),
                          (("dropoff_place",), ("return_place_id", "return_area_id"))),
           "drive": ((("origin",), ("from_place_id", "from_area_id", "from_lat", "from_lon")),
                     (("destination",), ("to_place_id", "to_area_id", "to_lat", "to_lon")))}
_DAY = {FLIGHT: "date_iso", "lodging": "first_night", "car_rental": "pickup_date", "drive": "date"}

KIND_LABELS = {FLIGHT: "flight", "lodging": "stay", "car_rental": "car", "drive": "drive"}
IN_NO_TRIP = {"cancelled": "cancelled", "left_out": "taken out of its trip", "unreadable": "missing a date or place",
              "at_home": "at home", "a_move": "part of a move", "day_out_and_back": "out and back in a day"}
if set(IN_NO_TRIP) != set(contract.DISPOSITIONS):
    raise RuntimeError("records in no trip: the words do not match the contract's dispositions")


# --------------------------------------------------------------------------- the descriptor
_TYPES = {"date": "date", "first_night": "date", "last_night": "date", "pickup_date": "date", "dropoff_date": "date",
          "arrive_date": "date", "via": "json", "sequence": "number", **{f: "number" for f in MONEY}}
_LABELS = {"origin": "from", "dest": "to", "destination": "to", "depart_time": "departs, local time",
           "arrive_time": "arrives, local time", "arrive_date": "arrives, date", "booked_class": "class", "confirmation_code": "confirmation",
           "funding_source": "paid with", "place_label": "place as booked", "dropoff_place": "drop-off place",
           "dropoff_date": "drop-off date", "check_in_time": "check-in, local time", "check_out_time": "check-out, local time",
           "pickup_time": "pick-up, local time", "dropoff_time": "drop-off, local time"}
_ORDER = list(dict.fromkeys(f for k in KINDS for f in FIELDS[k]))


def columns():
    def col(id_, type_="text", editable=False, options=None, label=None, **hint):
        c = {"id": id_, "label": label or _LABELS.get(id_, id_.replace("_", " ")), "type": type_, "editable": editable}
        if options is not None:
            c["options"] = options
        if hint:
            c["hint"] = hint
        if id_ in CLOCK:
            c["constraints"] = {"pattern": CLOCK_PATTERN}
        return c

    amendable = {f for k in KINDS for f in EDITABLE[k]}
    return [col("what", label="record"),
            col("kind", "enum", "on_create_only",
                [{"value": k, "label": KIND_LABELS[k], "fields": list(FIELDS[k])} for k in KINDS]),
            col("day", "date"), col("status", "enum", options=[{"value": s, "label": s} for s in contract.STATUSES]),
            col("trip_key", label="trip", default_hidden=True),
            col("in_no_trip", "enum", options=[{"value": d, "label": IN_NO_TRIP[d]} for d in contract.DISPOSITIONS],
                label="why in no trip"),
            *(col(f, _TYPES.get(f, "text"), True if f in amendable else "on_create_only", default_hidden=True) for f in _ORDER),
            col("replaces", editable="on_create_only", default_hidden=True)]


def descriptor():
    return {"id": SET, "title": "travel records", "key": "record_id", "class": "amend_with_audit", "capabilities": list(CAPABILITIES),
            "description": "the flights, stays, cars and drives my trips are put together from.",
            "reason": "required", "collection": "client", "order": "free", "columns": columns()}


# --------------------------------------------------------------------------- rows
def _rid(item):
    return trip_engine._rid(item)


def _kind(item):
    return trip_engine._kind_of(item)


def _native(v):
    return lane._lf()._decimal_to_native(v)


def _held(item, f):
    """One field of a stored record, as the door serves it; None when the record holds none."""
    if f == "means":
        return trip_engine.drive_means(item)
    if f in CLOCK:
        return trip_engine.clock_time(item.get(f))
    v = item.get("date_iso") if f == "date" and _kind(item) == FLIGHT else item.get(f)
    if v is None or v == "" or v == []:
        return None
    return str(v)[:10] if _TYPES.get(f) == "date" else _native(v)


def _nights(item):
    try:
        return (date.fromisoformat(str(item["last_night"])[:10]) - date.fromisoformat(str(item["first_night"])[:10])).days + 1
    except (KeyError, ValueError):
        return None


def _what(item):
    kind, get = _kind(item), lambda f: str(item.get(f) or "").strip()
    if kind == "lodging":
        n = _nights(item)
        parts = [get("name") or get("city"), f"{n} {'night' if n == 1 else 'nights'}" if n and n > 0 else ""]
    elif kind == "car_rental":
        parts = [get("company"), get("pickup_place")]
    else:
        parts = [" → ".join(p for p in (get("origin"), get("dest" if kind == FLIGHT else "destination")) if p)]
    return ", ".join(p for p in parts if p) or KIND_LABELS.get(kind, "record")


def _stored(item):
    """What the record itself says, as served: the row's version is of this alone, not of the trips."""
    kind = _kind(item)
    return {"kind": kind, "status": item.get("status") or "active", "day": str(item.get(_DAY[kind]) or "")[:10] or None,
            "what": _what(item),
            # a stay or car time, or an arrival date, not held is left out, so that the version of a record without one stays what it was
            **{f: v for f, v in ((f, _held(item, f)) for f in FIELDS[kind]) if v is not None or f not in STAY_CLOCK + CAR_CLOCK + (ARRIVE_DATE,)}}


def version(item):
    return hashlib.sha256(json.dumps(_stored(item), sort_keys=True, default=str).encode()).hexdigest()[:16]


def _row(item, where):
    trip, why = where.get(_rid(item), (None, None))
    row = {"key": _rid(item), "version": version(item), "values": {**_stored(item), "trip_key": trip, "in_no_trip": why},
           "sources": [], "source": None}
    if row["values"]["status"] == "cancelled":
        row["retired"] = True
    return row


def _where(result):
    """record id -> (the key of its trip, why it is in none)"""
    out = {e["record_id"]: (None, e["disposition"]) for e in result["excluded"]}
    out.update({i: (t["key"], None) for t in result["trips"] for i in t["record_ids"]})
    return out


def _lane_3a():
    import lane_3a_trips  # looked up lazily, as the routes do
    return lane_3a_trips


def _vintage(rows):
    return hashlib.sha256(json.dumps([[r["key"], r["version"], r["values"]["trip_key"], r["values"]["in_no_trip"]] for r in rows],
                                     sort_keys=True).encode()).hexdigest()[:16]


def of_trip(rows_, ids):
    """The rows of the records a trip names, in date order."""
    return sorted((r for r in rows_ if r["key"] in ids), key=lambda r: (r["values"]["day"] or "", r["key"]))


def rows(query=None):
    """(rows, findings, vintage), newest first. ?trip=<key>: that trip's records, in date order. ?trip=none: the records
    in no trip."""
    records, result = asyncio.run(_lane_3a().with_records())
    out, findings, vintage = rows_from(records, result)
    wanted = (query or {}).get("trip")
    if wanted is None:
        return out, findings, vintage
    if wanted == "none":
        out = [r for r in out if r["values"]["trip_key"] is None]
    else:
        out = of_trip(out, next((set(t["record_ids"]) for t in result["trips"] if t["key"] == wanted), set()))
    return out, findings, _vintage(out)


def rows_from(records, result):
    """rows() over records and an engine result already read."""
    known, where = {_rid(r): r for r in records if _kind(r) in KINDS}, _where(result)
    out = sorted((_row(r, where) for r in known.values()), key=lambda r: (r["values"]["day"] or "", r["key"]), reverse=True)
    return out, [], _vintage(out)


# --------------------------------------------------------------------------- the store
def _place_of(rid):
    """(table, key) of a record id."""
    m = re.fullmatch(r"(lodging|car_rental|drive)-([0-9a-f]{16})", rid)
    if m:
        return lane._table()[0], {"pk": f"{m.group(1)}#{m.group(2)}", "sk": contract.SK_CURRENT}
    return lane._lf()._get_table(), {"flight_id": rid}


def _get(rid):
    if not isinstance(rid, str) or not rid.strip():
        return None
    table, key = _place_of(rid)
    item = table.get_item(Key=key, ConsistentRead=True).get("Item")
    return item if item and _kind(item) in KINDS else None


def _diff(old, new):
    """What to set to turn one stored record into another (None removes), and what was there before."""
    changed = {f for f in set(old) | set(new) if old.get(f) != new.get(f)}
    return {f: new.get(f) for f in changed}, {f: old.get(f) for f in changed}


class _Change:
    """One record's part of a write: `after` is the whole record as it will be, `held` as it is (None: there is none)."""

    def __init__(self, held, after, entry):
        self.held, self.entry = held, entry
        before = {f: v for f, v in _diff(held or {}, after)[1].items() if f != HISTORY}
        entry = {**entry, "before": before if held else {"status": "cancelled"}, "after_version": version(after)}
        self.after = {**after, HISTORY: ((held or {}).get(HISTORY) or [])[-(HISTORY_MAX - 1):] + [entry]}

    def update(self):
        table, key = _place_of(_rid(self.after))
        sets, _ = _diff(self.held or {}, self.after)
        names, vals, put, drop = {}, {}, [], []
        for i, (f, v) in enumerate(sorted((f, v) for f, v in sets.items() if f not in key)):
            names[f"#f{i}"] = f
            if v is None:
                drop.append(f"#f{i}")
            else:
                vals[f":v{i}"] = v
                put.append(f"#f{i} = :v{i}")
        out = {"TableName": table.name, "Key": key, "ExpressionAttributeNames": names, "ExpressionAttributeValues": vals,
               "UpdateExpression": "SET " + ", ".join(put) + (" REMOVE " + ", ".join(drop) if drop else "")}
        if self.held is None:
            names["#k"] = next(iter(key))
            out["ConditionExpression"] = "attribute_not_exists(#k)"
            return out
        # Unchanged since it was read: a tool's write moves updated_at, a door's write moves the history too.
        cond = []
        for tag, f in (("u", "updated_at"), ("h", HISTORY)):
            names[f"#{tag}"] = f
            if self.held.get(f) is None:
                cond.append(f"attribute_not_exists(#{tag})")
            else:
                vals[f":{tag}"] = self.held[f]
                cond.append(f"#{tag} = :{tag}")
        out["ConditionExpression"] = " AND ".join(cond)
        return out


def _commit(changes):
    """Store every part or none. A record that moved since it was read is a conflict."""
    client = lane._lf()._get_table().meta.client
    try:
        client.transact_write_items(TransactItems=[{"Update": c.update()} for c in changes])
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") != "TransactionCanceledException":
            raise
        reasons = {r.get("Code") for r in exc.response.get("CancellationReasons") or []} - {"None", None}
        if reasons and not reasons <= {"ConditionalCheckFailed", "TransactionConflict"}:
            raise
        now = [i for i in (_get(_rid(c.after)) for c in changes) if i]
        raise Refusal(409, "Conflict", "The record changed since it was read.", rows=_rows_of(now), conflict=True)


def _rows_of(items):
    """The rows of these records with the trip each is in now. The scan behind the trips may trail the write, so these
    records are taken as given; if the trips cannot be told, the write still stands and the row says nothing of a trip."""
    try:
        _, result = asyncio.run(_lane_3a().with_records(items))
        where = _where(result)
    except Exception as exc:  # noqa: BLE001
        print(json.dumps({"records_receipt_without_trips": type(exc).__name__}), file=sys.stderr)
        where = {}
    return [_row(i, where) for i in items]


# --------------------------------------------------------------------------- checking a patch
def _bad(field, detail):
    return Refusal(422, "Write refused", detail, field)


def _checked(kind, f, v):
    """One value as it is stored. Raises a refusal naming the field."""
    label = _LABELS.get(f, f.replace("_", " "))
    if f in CLOCK:
        if trip_engine.clock_time(v) is None:
            raise _bad(f, "A clock time is HH:MM, 24 hours, in the airport's own time." if f in FLIGHT_CLOCK
                       else "A clock time is HH:MM, 24 hours, local time.")
        return v
    if f in MONEY:
        if isinstance(v, bool) or not isinstance(v, (int, float)) or not 0 <= v < 1e9:
            raise _bad(f, f"The {label} must be a number, zero or more.")
        return Decimal(str(round(v, 2)))
    if f == "sequence":
        if isinstance(v, bool) or not isinstance(v, int) or not 0 <= v < 1000:
            raise _bad(f, "The sequence must be a whole number, zero or more.")
        return v
    if f == "via":
        if not isinstance(v, list) or not all(isinstance(x, str) and x.strip() for x in v):
            raise _bad(f, "The places on the way must be a list of names.")
        return [x.strip() for x in v]
    if not isinstance(v, str) or not v.strip():
        raise _bad(f, f"The {label} must be text.")
    v = v.strip()
    if _TYPES.get(f) == "date":
        try:
            if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", v):
                raise ValueError
            date.fromisoformat(v)
        except ValueError:
            raise _bad(f, f"The {label} must be a date, YYYY-MM-DD.")
    if kind == FLIGHT and f in ("origin", "dest"):
        v = v.upper()
        if not re.fullmatch(r"[A-Z]{3}", v):
            raise _bad(f, "An airport is its three letter code.")
    if f == "means" and len(v) > MEANS_MAX:
        raise _bad(f, f"The means must be {MEANS_MAX} characters or fewer.")
    return v


def _in_order(item):
    # a flight may land the day before it left, over the date line, and no earlier than that
    left, lands = item.get("date_iso") or item.get("date"), item.get(ARRIVE_DATE)
    if left and lands and date.fromisoformat(str(lands)[:10]) < date.fromisoformat(str(left)[:10]) - timedelta(days=1):
        raise _bad(ARRIVE_DATE, "The arrival date must not be more than a day before the flight's date.")
    for a, b in (("first_night", "last_night"), ("pickup_date", "dropoff_date")):
        if item.get(a) and item.get(b) and str(item[b])[:10] < str(item[a])[:10]:
            raise _bad(b, f"The {_LABELS.get(b, b.replace('_', ' '))} must not be before the {a.replace('_', ' ')}.")


def _patch(intent):
    patch = intent.get("patch")
    if not isinstance(patch, dict) or not patch:
        raise _bad("patch", "The fields to write go in patch.")
    return patch


def _set(item, f, v):
    """Put one checked value on a stored record. A drive's words sit beside `means`, which keeps the vocabulary the tools
    read and write; the vocabulary's own word is stored as it always was."""
    if f == "means":
        item.pop("means_text", None)
        if v in contract.DRIVE_MEANS:
            item["means"] = v
        else:
            item["means_text"] = v
    elif v is None:
        item.pop(f, None)
    else:
        item[f] = v


# --------------------------------------------------------------------------- the history
def _print(intent):
    """What an intent asks for, so the same key with another request is told apart from a replay."""
    return hashlib.sha256(json.dumps([intent.get(k) for k in ("kind", "key", "patch", "reason", "undo_token")], sort_keys=True,
                                     default=str).encode()).hexdigest()[:16]


def _entry(intent, caller, key, **more):
    return {"key": key, "kind": intent["kind"], "print": _print(intent), "at": rw._iso(rw._now()), "by": caller, "door": "human",
            **({"reason": intent["reason"].strip()} if intent.get("reason") else {}), **more}


def _made_under(item, key):
    return next((e for e in reversed((item or {}).get(HISTORY) or []) if e.get("key") == key), None)


def _token(rid, key):
    return base64.urlsafe_b64encode(json.dumps({"s": SET, "c": rid, "k": key}, separators=(",", ":")).encode()).decode().rstrip("=")


def _untoken(token):
    try:
        raw = json.loads(base64.urlsafe_b64decode(str(token) + "=" * (-len(str(token)) % 4)))
        if raw["s"] != SET or not isinstance(raw["c"], str) or not isinstance(raw["k"], str):
            raise ValueError
        return raw["c"], raw["k"]
    except Exception:  # noqa: BLE001 - every unreadable token reads the same
        raise Refusal(422, "Undo not available", "The undo token is not one this set issued.", "undo_token", problem=True)


def _undo_state(item, e, caller):
    """(undo, why there is none) for one write of a record's history."""
    if e["kind"] == "undo":
        return None, "is_undo"
    if item[HISTORY][-1] is not e or version(item) != e["after_version"]:
        return None, "changed"
    expires = rw._parse_time(e["at"]) + rw.UNDO_WINDOW
    if rw._now() >= expires:
        return None, "expired"
    if e["by"] != caller:
        return None, None
    return {"token": _token(_rid(item), e["key"]), "expires_at": rw._iso(expires)}, None


def _receipt(items, caller, key):
    undo = None
    if items and _made_under(items[0], key):
        undo, _ = _undo_state(items[0], _made_under(items[0], key), caller)
    out = _rows_of(items)
    return {"status": "applied", "rows": out, "problems": [], "undo": undo, "vintage": _vintage(out),
            "refreshed": list(REFRESHED), "stale": None}


def _replay(item, intent, caller, key):
    """The receipt of a write already made under this key, or None. The key with another request is refused."""
    e = _made_under(item, key)
    if e is None:
        return None
    if e["print"] != _print(intent) or e["by"] != caller:
        raise Refusal(422, "Idempotency key reused", "This key was used for another intent.", "idempotency_key", problem=True)
    pair = _get(e["pair"]) if e.get("pair") else None
    return _receipt([item] + ([pair] if pair else []), caller, key)


# --------------------------------------------------------------------------- intents
def _new_record(kind, args, words, caller):
    """A whole new stored record from checked fields, through the same builders the tools use."""
    lf = lane._lf()
    if kind == FLIGHT:
        item, refused = lf._flight_item(args)
        if refused:
            raise _bad("patch", "The flight could not be made from these fields.")
        item.update({f: words[f] for f in CLOCK + (ARRIVE_DATE,) if words.get(f)})
        return item
    try:
        fields, keyvals = lane._validate_create(kind, args)
    except lane._Refuse as exc:
        raise _bad("patch", exc.message)
    was = lf._PRINCIPAL.set({"kind": "records-door", "id": caller, "sub": caller, "groups": [], "allowed": True})
    try:
        item = lane._stamp_new(kind, fields, keyvals, args)  # stamps its author from the request's principal
    finally:
        lf._PRINCIPAL.reset(was)
    item.update({f: words[f] for f in STAY_CLOCK + CAR_CLOCK if words.get(f)})
    if words.get("means"):
        _set(item, "means", words["means"])
    return item


def _carried(kind, old, patch):
    """The fields of `old` a replacement keeps."""
    stale = {p for named, placed in _PLACED.get(kind, ()) if any(f in patch for f in named) for p in placed}
    placed = [p for _, ps in _PLACED.get(kind, ()) for p in ps] + (["place_resolution"] if kind != FLIGHT and not stale else [])
    keep = dict.fromkeys([f for f in FIELDS[kind] if f not in CLOCK + (ARRIVE_DATE,)] + list(_CARRIED[kind]) + placed)
    out = {f: old.get("date_iso") if f == "date" and kind == FLIGHT else old.get(f) for f in keep if f not in stale}
    if out.get("date"):
        out["date"] = str(out["date"])[:10]
    if kind == "drive":
        out["means"] = trip_engine.drive_means(old)
    return {f: _native(v) for f, v in out.items() if v is not None and v != ""}


def _create(intent, caller, key):
    patch = dict(_patch(intent))
    old, kind = None, patch.pop("kind", None)
    if "replaces" in patch:
        old = _get(patch.pop("replaces"))
        if old is None:
            raise _bad("replaces", "There is no such record to replace.")
        if kind not in (None, _kind(old)):
            raise _bad("kind", "A record is replaced by one of its own kind.")
        kind = _kind(old)
    if kind not in KINDS:
        raise _bad("kind", "A record is a flight, a stay, a car or a drive.")
    extra = sorted(set(patch) - set(FIELDS[kind]))
    if extra:
        raise _bad(extra[0], f"A {KIND_LABELS[kind]} is not created with that field.")
    given = {f: _checked(kind, f, v) for f, v in patch.items() if v is not None and v != "" and v != []}
    emptied = {f for f in patch if f not in given}
    all_ = {**(_carried(kind, old, patch) if old else {}), **given}
    for f in emptied:
        all_.pop(f, None)
    needs_state = kind == "lodging" and contract.state_required(all_.get("country"))
    missing = next((f for f in REQUIRED[kind] + (("state",) if needs_state else ()) if not all_.get(f)), None)
    if missing:
        raise _bad(missing, f"A {KIND_LABELS[kind]} needs its {_LABELS.get(missing, missing.replace('_', ' '))}.")
    _in_order(all_)
    words = {f: all_.pop(f) for f in CLOCK + (ARRIVE_DATE, "means") if f in all_}
    new = _new_record(kind, all_, words, caller)
    held = _get(_rid(new))
    done = _replay(held, intent, caller, key)
    if done:
        return done
    if old is not None and intent.get("if_version") is not None and str(intent["if_version"]) != version(old):
        raise Refusal(409, "Conflict", "The record changed since it was read.", rows=_rows_of([old]), conflict=True)
    if old is not None and _rid(old) == _rid(new):
        raise _bad("replaces", f"Nothing that makes it this {KIND_LABELS[kind]} changes. Edit it instead.")
    if old is not None and old.get("status") == "cancelled":
        raise _bad("replaces", "This record is cancelled already.")
    if held is not None and held.get("status") != "cancelled":
        raise _bad(IDENTITY[kind][0], f"This {KIND_LABELS[kind]} is already recorded.")
    pair = {"pair": _rid(old)} if old is not None else {}
    changes = [_Change(held, new, _entry(intent, caller, key, **pair))]  # a cancelled one is begun again, and undo cancels it
    if old is not None:
        changes.append(_cancelled(old, {**_entry(intent, caller, key, pair=_rid(new)), "kind": "retire"}))
    _commit(changes)
    return _receipt([c.after for c in changes], caller, key)


def _cancelled(item, entry):
    now = lane._lf()._now_iso()
    after = {k: v for k, v in item.items() if k != HISTORY}
    return _Change(item, {**after, "status": "cancelled", "cancelled_at": now, "updated_at": now}, entry)


def _named(intent, caller, key):
    """(the record an amend or retire names, the receipt when it was already done under this key)"""
    item = _get(intent.get("key"))
    if item is None:
        raise Refusal(404, "Not found", "No such record.", "key", problem=True)
    done = _replay(item, intent, caller, key)
    if done:
        return item, done
    if intent.get("if_version") is None:
        raise Refusal(422, "Write refused", "The write carries the row's version in if_version.", "if_version", problem=True)
    if str(intent["if_version"]) != version(item):
        raise Refusal(409, "Conflict", "The record changed since it was read.", rows=_rows_of([item]), conflict=True)
    if item.get("status") == "cancelled":
        raise _bad("key", "This record is cancelled, so it cannot be changed.")
    return item, None


def _amend(intent, caller, key):
    item, done = _named(intent, caller, key)
    if done:
        return done
    kind, patch = _kind(item), _patch(intent)
    for f in patch:
        if f in EDITABLE[kind]:
            continue
        if f in IDENTITY[kind] + CREATE_ONLY[kind] + ("kind",):
            raise _bad(f, f"That is part of what makes it this {KIND_LABELS[kind]}. To change it, replace this {KIND_LABELS[kind]}.")
        raise _bad(f, f"A {KIND_LABELS[kind]} has no such field to edit.")
    after = {k: v for k, v in item.items() if k != HISTORY}
    for f, v in patch.items():
        if v is None or v == "" or v == []:
            if f in KEPT:
                raise _bad(f, f"The {_LABELS.get(f, f.replace('_', ' '))} can be changed, not emptied.")
            _set(after, f, None)
        else:
            _set(after, f, _checked(kind, f, v))
    _in_order(after)
    if version(after) == version(item):
        raise _bad(next(iter(patch)), "Nothing would change.")
    after["updated_at"] = lane._lf()._now_iso()
    change = _Change(item, after, _entry(intent, caller, key))
    _commit([change])
    return _receipt([change.after], caller, key)


def _retire(intent, caller, key):
    item, done = _named(intent, caller, key)
    if done:
        return done
    change = _cancelled(item, _entry(intent, caller, key))
    _commit([change])
    return _receipt([change.after], caller, key)


def _undo(intent, caller, key):
    rid, was = _untoken(intent.get("undo_token"))
    item = _get(rid)
    done = _replay(item, intent, caller, key)
    if done:
        return done
    e = _made_under(item, was)
    if e is None or e["by"] != caller or e["kind"] == "undo":
        raise Refusal(422, "Undo not available", "The undo token is not one this set issued to this caller.", "undo_token", problem=True)
    parts = [(item, e)]
    if e.get("pair"):  # a replacement: both records go back, or neither
        other = _get(e["pair"])
        parts.append((other, _made_under(other, was)))
    states = [_undo_state(i, x, caller) if x else (None, "changed") for i, x in parts]
    if any(why == "changed" for _, why in states):
        raise Refusal(409, "Conflict", "The record changed since; there is nothing to undo.",
                      rows=_rows_of([i for i, _ in parts if i]), conflict=True)
    if any(why == "expired" for _, why in states):
        raise Refusal(422, "Undo not available", "The undo window has passed.", "undo_token", problem=True)
    now, changes = lane._lf()._now_iso(), []
    for i, x in parts:
        after = {**{k: v for k, v in i.items() if k != HISTORY}, **x["before"], "updated_at": now}
        if after.get("status") == "cancelled" and not after.get("cancelled_at"):
            after["cancelled_at"] = now
        after = {k: v for k, v in after.items() if v is not None}
        pair = {"pair": next(_rid(o) for o, _ in parts if o is not i)} if len(parts) == 2 else {}
        changes.append(_Change(i, after, _entry(intent, caller, key, **pair)))
    _commit(changes)
    return _receipt([c.after for c in changes], caller, key)


KIND_HANDLERS = {"create": _create, "amend": _amend, "retire": _retire, "undo": _undo}


def write(kind, intent, caller, key):
    try:
        return KIND_HANDLERS[kind](intent, caller, key)
    except lane._Refuse as exc:
        raise Refusal(503, "Records unavailable", "The write could not be made.") from exc


# --------------------------------------------------------------------------- the writes log
def writes(caller):
    """Every door write still held, oldest first, as WriteEntry. A tool's writes leave none."""
    out = []
    for item in _lane_3a()._records():
        for e in item.get(HISTORY) or []:
            undo, closed = _undo_state(item, e, caller)
            entry = {"idempotency_key": e["key"], "kind": e["kind"], "key": _rid(item), "at": e["at"], "vintage": e["after_version"],
                     "principal": rw.principal_word(e["door"]), "door": e["door"], "undo": undo}
            if e.get("reason"):
                entry["reason"] = e["reason"]
            if closed:
                entry["undo_closed"] = closed
            out.append(entry)
    return sorted(out, key=lambda e: e["at"])  # stable: two writes of one record in one second keep their order
