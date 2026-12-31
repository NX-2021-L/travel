"""@io-kit/records routes (FLY-TSK-083, FLY-FTR-004; write half FLY-TSK-087): travel proves the records contract is general.

  GET  /records/recordsets
  GET  /records/recordsets/{id}/descriptor
  GET  /records/recordsets/{id}/rows       [?today=YYYY-MM-DD&near_home_km=N for trips] [?limit=N&cursor=...]
                                            INT-PLN-044: trips [?key=<trip> | ?ended_before=YYYY-MM-DD]; travel_records
                                            [?trip=<trip> | ?trip=none]
  GET  /records/trips-page                  FLY-TSK-107: {trips, travel_records, trip_corrections}, each as its rows route
                                            INT-PLN-044: [?date_from=&date_to=&trip=] the ranged read (_window_response)
  GET  /records/recordsets/trip_corrections/rows?preview=<kind>&record_ids=<id,...>[&trip_key=&date=]
                                            what that create would change, by the tool's own dry run: no rows, no write,
                                            {preview: {diff, warnings}} (INT-PLN-044)
  GET  /records/recordsets/{id}/writes     the corrections' create and retire events (records_writes)
  POST /records/recordsets/trip_corrections/intents   create | retire | undo, through the two tool handlers only

Two listed sets, both served from what the tools already read; there is no business logic here, only shape:
  trips             class derived, order fixed. Rows are lane_3a_trips._compute (trip_engine.compute_trips) ordered by
                    trip_engine.order_trips_for_listing. Params are the engine's set-level parameters (today, near_home_km).
                    Each row's source lists its record ids; excluded records, unapplied corrections and duplicate inputs
                    are findings.
  trip_corrections  class amend_with_audit, capabilities create and retire, reason required: lane_2e_corrections.
                    load_corrections, retired ones included. Writes go through record_trip_correction and
                    retire_trip_correction (records_writes); this module writes nothing itself.
A third, travel_records (records_travel, FLY-TSK-102), is served and not listed: the records themselves, for a page that
edits one in place. Its rows, checks and writes are that module's.

Auth: a human-door token only (records_door.authenticate), any think sign-in (io, 2026-11-24: "Any think sign-in"; no
per-subject list). Every refusal, descriptors included, is the same 401 problem.
The routes are not tools: they never appear in tools/list, caps.json or the permission manifest (ui_only).
Responses carry no ids or values of any deployment beyond the rows the caller is entitled to read.
"""
import asyncio
import base64
import hashlib
import inspect
import json
import re
import sys
import time
import urllib.parse
from datetime import date

import contract
import lane_2e_corrections
import records_door
import records_travel
import records_writes
import trip_engine

PREFIX = "/records"
PAGE = "trips-page"  # not a record set: one read of the three the trips page needs
HOME_CHECK = "home-check"  # POST: bring travel's copy of the home dates up to date (home_copy)
JSON = "application/json"
PROBLEM = "application/problem+json"

SOURCE_SET = records_travel.SET  # lineage target: the underlying travel records. Served, not listed (UNLISTED), so an {external} input
TRIPS, CORRECTIONS, RECORDS = "trips", "trip_corrections", records_travel.SET
# Served to a caller that names it, and left out of GET /recordsets: think draws a tab for every set listed there, and no
# board draws one for this (FLY-TSK-102).
UNLISTED = (RECORDS,)


def _col(id_, label, type_, options=None, editable=False, **hint):
    c = {"id": id_, "label": label, "type": type_, "editable": editable}
    if options is not None:
        c["options"] = options
    if hint:
        c["hint"] = hint
    return c


# Inline options (FLY-TSK-088, BRD DOC-D14184D324F0 6.7): every enum column serves its values with travel's own glosses.
# The values come from the contract's vocabularies, so a value added there without a gloss fails the import, not a view.
# Wording: the design canvas's Travel board (lowercase is in the strings, never CSS).
_GLOSSES = {
    "kind": {"returned": "i came home on a date no record shows", "left": "i set out on a date no record shows",
             "together": "these records are one trip", "leave_out": "this is not a trip",
             "confirmed": "the engine has it right. stop asking.",
             contract.ADD_TO_TRIP: "these records belong to that trip",
             contract.OWN_TRIP: "this record is a trip of its own"},
    "method": {"examined": "looked at the records", "accepted_list": "accepted from the list"},
    "basis": {"recorded": "a record shows it", "derived": "worked out by a rule", "undecided": "not settled"},
    "state": {"under way": "under way", "upcoming": "upcoming", "planned": "planned, dates not settled", "past": "past"},
}
_VALUES = {"kind": contract.DOOR_CORRECTION_KINDS, "method": contract.CONFIRMATION_METHODS,
           "basis": contract.BASES, "state": tuple(trip_engine.STATE_ORDER)}


def _options(vocab):
    glosses = _GLOSSES[vocab]
    missing = [v for v in _VALUES[vocab] if v not in glosses]
    if missing or set(glosses) - set(_VALUES[vocab]):
        raise RuntimeError(f"records options for {vocab} do not match the contract: {sorted(set(glosses) ^ set(_VALUES[vocab]))}")
    return [{"value": v, "label": glosses[v]} for v in _VALUES[vocab]]


# Option.fields and Option.description (lane 2P, io-kit PR 327, the W2b kit release; FLY-TSK-092; canvas A7.7): each
# correction kind names the columns its create needs, matching lane_2e_corrections._validate (returned and left need a
# date; every kind names its records, or the panel neither shows nor sends them; confirmed takes its first and last
# date, and this door sets method). A form shows only these plus the columns no kind names (kind), so the "correct this
# trip" panel offers just the fields a kind needs. The label is the kind's own word (drawn in mono) and the gloss is
# its description, drawn beneath. On since think went live on that release (intelligence 958); off, the gloss is the label.
KIND_FIELDS = {
    "returned": ["date", "record_ids"], "left": ["date", "record_ids"], "together": ["record_ids"],
    "leave_out": ["record_ids"], "confirmed": ["record_ids", "first_date", "last_date"],
    contract.ADD_TO_TRIP: ["record_ids", "trip_key"], contract.OWN_TRIP: ["record_ids"],
}
KIND_LABELS = {"returned": "returned", "left": "left", "together": "together", "leave_out": "leave out",
               "confirmed": "confirmed", contract.ADD_TO_TRIP: contract.ADD_TO_TRIP.replace("_", " "),
               contract.OWN_TRIP: contract.OWN_TRIP.replace("_", " ")}
SERVE_OPTION_FIELDS = True


def _kind_options():
    opts = _options("kind")
    if not SERVE_OPTION_FIELDS:
        return opts
    if set(KIND_FIELDS) != set(KIND_LABELS) or set(KIND_FIELDS) != {o["value"] for o in opts}:
        raise RuntimeError("records kind fields do not match the contract's correction kinds")
    return [{"value": o["value"], "label": KIND_LABELS[o["value"]], "description": o["label"],
             "fields": list(KIND_FIELDS[o["value"]])} for o in opts]


TRIP_COLUMNS = [
    # place (FLY-TSK-091, canvas A6.3): the trip's places in its own records' words, "unknown" when it visited none; the
    # key stays the identity and is drawn under it. The *_hint columns carry the canvas A6.4 words drawn under a date or
    # nights; the basis enum and nights_exact stay served, and a host that draws the hints needs no column for them.
    _col("place", "trip", "text"), _col("key", "key", "text"),
    _col("first_date", "first date", "date"), _col("first_hint", "first date, how known", "text", default_hidden=True),
    _col("first_basis", "first date basis", "enum", _options("basis")),
    _col("last_date", "last date", "date"), _col("last_hint", "last date, how known", "text", default_hidden=True),
    _col("last_basis", "last date basis", "enum", _options("basis")),
    _col("nights", "nights", "number", align="end"), _col("nights_hint", "nights, exact or not", "text", default_hidden=True),
    _col("nights_exact", "nights exact", "boolean"),
    _col("state", "state", "enum", _options("state")),
    _col("places_visited", "places visited", "json", default_hidden=True),
    _col("flags", "flags", "json", default_hidden=True), _col("signals", "signals", "json", default_hidden=True),
    _col("legs", "legs", "json", default_hidden=True), _col("stays", "stays", "json", default_hidden=True),
    _col("rentals", "rentals", "json", default_hidden=True),
    _col("corrections", "corrections", "json", default_hidden=True),
    _col("record_ids", "record ids", "json", default_hidden=True),
]
# Canvas A6.4: the words under a date, read from the engine's basis, rule and what set a recorded boundary.
_RECORDED_BY = {"flight": "from a flight", "drive": "from a drive", "correction": "from a correction"}
NIGHTS_HINT = {True: "exact", False: "not exact"}


def date_hint(basis, rule, by):
    if basis == "recorded":
        return _RECORDED_BY.get(by, "recorded")
    if basis == "derived":
        return "from a stay" if rule == "from_lodging" else "inferred"
    return "not settled"


CORRECTION_COLUMNS = [
    # editable marks the fields a correction is created with (records_writes.CREATE_FIELDS); nothing is amended.
    # A retired correction is served with Row.retired true (contract 0.5.0) and its values unchanged, so the row
    # carries no status, retired_at or retired_by: the retire is the writes log's entry (FLY-TSK-089).
    # Shown: the board's id, kind, date, reason and meta (canvas A6.7, A7.7); the rest is served and hidden by default.
    # meta is the line under the reason: the created time alone, YYYY-MM-DD HH:MM (A14); the session column stays hidden.
    _col("correction_id", "correction", "text"), _col("kind", "kind", "enum", _kind_options(), True),
    _col("date", "date", "text", editable=True), _col("date_iso", "date (iso)", "date", default_hidden=True),
    _col("record_ids", "record ids", "json", editable=True, default_hidden=True), _col("reason", "reason", "text"),
    _col("meta", "meta", "text"),
    _col("author", "author", "text", default_hidden=True), _col("session", "session", "text", default_hidden=True),
    _col("question_id", "question", "text", default_hidden=True),
    _col("created_at", "created", "text", default_hidden=True),
    _col("first_date", "first date", "date", editable=True, default_hidden=True),
    _col("last_date", "last date", "date", editable=True, default_hidden=True),
    _col("trip_key", "trip", "text", editable=True, default_hidden=True),  # the trip an adding names (FLY-TSK-100)
    _col("method", "method", "enum", _options("method"), default_hidden=True),
    _col("supersedes", "supersedes", "json", default_hidden=True),
    # label (lane 2AS, 3A pass 3 N27): the row's name for people, "<kind word> · <date>", hidden. The kit names a row by
    # this when no visible text column comes first; computed on read, never stored, and outside the version.
    _col("label", "name", "text", default_hidden=True),
]
# Column.hint.under (lane 2O, io-kit PR 325, the W2b kit release): set on the PAIRED column, naming the column it is
# drawn beneath; the kit draws its value as a sub-line there and gives it no column of its own. hint.tone maps the
# paired column's own served value to "dim" or "soft" (unlisted values are dim): canvas A6.4 draws "inferred" and
# "not settled" in the board's soft tone. On since think went live on that release (intelligence 958); a consumer
# on an older kit rejects the field. With the hints served, the basis enum and nights_exact stay served, hidden by default.
SOFT = {"inferred": "soft", "not settled": "soft"}
# io's ruling (about 00:32Z on 2026-11-25): no id column on any DVP-PLN-021 screen; the kit's per-row copy button
# (M39) copies the item id instead. So the trip key is served but hidden by default and drawn under nothing.
UNDER = {"first_hint": ("first_date", SOFT), "last_hint": ("last_date", SOFT), "nights_hint": ("nights", None)}
HIDDEN_WHEN_HINTED = ("key", "first_basis", "last_basis", "nights_exact")
SERVE_UNDER_HINTS = True
PLACE_UNKNOWN = "unknown"
# Column.hint.default_width, in px, from the Travel board's grid (canvas v30): the dates hold their mono value and its
# sub-line on one 60 px row at 132, nights at 88, state at 108. The trip (place) column takes the rest of the row.
TRIP_WIDTHS = {"first_date": 132, "last_date": 132, "nights": 88, "state": 108}


# The corrections row (canvas A7.7): the date drawn under the kind, the meta line under the reason. The correction id
# is hidden by default (io's ruling above); kind is 104 px on the board, the reason takes the rest.
CORRECTION_UNDER = {"date": ("kind", None), "meta": ("reason", None)}
CORRECTION_HIDDEN = ("correction_id",)
CORRECTION_WIDTHS = {"kind": 104}


def _widths(columns, widths):
    return [{**c, "hint": {**c.get("hint", {}), "default_width": widths[c["id"]]}} if c["id"] in widths else c
            for c in columns]


def _hinted(columns, under, hidden=()):
    if not SERVE_UNDER_HINTS:
        return columns
    out = []
    for c in columns:
        hint = {k: v for k, v in c.get("hint", {}).items() if k != "default_hidden"} if c["id"] in under else dict(c.get("hint", {}))
        if c["id"] in under:
            hint["under"], tone = under[c["id"]]
            if tone:
                hint["tone"] = dict(tone)
        elif c["id"] in hidden:
            hint["default_hidden"] = True
        out.append({**c, "hint": hint} if hint else {k: v for k, v in c.items() if k != "hint"})
    return out


def _trip_columns():
    return _widths(_hinted(TRIP_COLUMNS, UNDER, HIDDEN_WHEN_HINTED), TRIP_WIDTHS)


def _correction_columns():
    cols = [{**c, "options": _kind_options()} if c["id"] == "kind" else c for c in CORRECTION_COLUMNS]
    return _widths(_hinted(cols, CORRECTION_UNDER, CORRECTION_HIDDEN), CORRECTION_WIDTHS)
# Descriptor.description (contract 0.4.0): one sentence a host may show under the title, in the canvas's voice.
TRIPS_DESCRIPTION = ("every trip the engine can assemble from my flights, stays, rentals and drives. where it gets one wrong, "
                     "i don't edit the trip. i leave a correction, and the trip is derived again.")
CORRECTIONS_DESCRIPTION = ("the corrections i left on trips, each with its reason. a retired one stays listed, "
                           "and its trip goes back to what the records say.")
# Param.label (contract 0.6.0, lane 2H): how a host labels the parameter, lowercase by origin.
PARAM_LABELS = {"today": "today", "near_home_km": "near home, km"}
SERVE_PARAM_LABELS = True


def _params_served(params):
    return [{**p, "label": PARAM_LABELS[p["id"]]} if SERVE_PARAM_LABELS else p for p in params]


_NEAR_HOME_DEFAULT = inspect.signature(trip_engine.compute_trips).parameters["near_home_km"].default


def _lane():
    mod = sys.modules.get("lane_3a_trips")
    if mod is None:
        import lane_3a_trips as mod  # noqa: F401
    return mod


def descriptors() -> dict:
    today = _lane()._today().isoformat()
    return {
        TRIPS: {"id": TRIPS, "title": "trips", "description": TRIPS_DESCRIPTION, "key": "key", "class": "derived", "capabilities": [], "reason": "none",
                "collection": "client", "order": "fixed", "inputs": [{"external": SOURCE_SET, "label": "travel records"}, CORRECTIONS],
                "params": _params_served([{"id": "today", "type": "date", "options_from": None, "default": today},
                                          {"id": "near_home_km", "type": "number", "options_from": None,
                                           "default": _NEAR_HOME_DEFAULT}]),
                "columns": _trip_columns()},
        CORRECTIONS: {"id": CORRECTIONS, "title": "trip corrections", "description": CORRECTIONS_DESCRIPTION, "key": "correction_id", "class": "amend_with_audit",
                      "capabilities": ["create", "retire"], "reason": "required", "collection": "client", "order": "free",
                      "columns": _correction_columns()},
        RECORDS: records_travel.descriptor(),
    }


# --------------------------------------------------------------------------- responses
def _resp(status, body, ctype=JSON, extra=None):
    headers = {"content-type": ctype, "cache-control": "no-store"}
    headers.update(extra or {})
    return {"statusCode": status, "headers": headers, "body": json.dumps(body), "isBase64Encoded": False}


def problem(status, title, detail=None, field=None, extra=None):
    body = {"type": f"about:blank#{title.lower().replace(' ', '-')}", "title": title, "status": status}
    if detail:
        body["detail"] = detail
    if field is not None:
        body["field"] = field
    return _resp(status, body, PROBLEM, extra)


def unauthorized():
    """One answer for every refusal (no token, an API key, a connector bearer, a wrong issuer or audience, expired)."""
    return problem(401, "Unauthorized", "A human sign-in token is required.", extra={"www-authenticate": "Bearer"})


# --------------------------------------------------------------------------- rows
def _vintage(*parts) -> str:
    return hashlib.sha256(json.dumps(parts, sort_keys=True, default=str).encode()).hexdigest()[:16]


def _version(values) -> str:
    return _vintage(values)


# RowSourceRef.label (kit lane 2Y, the W2b kit release; FLY-TSK-093): the chip text for each record a trip came from,
# in canvas A7.7's readable words ("flight · 2026-11-06", "stay · 3 nights", "car rental · 2 days", "drive · <date>"; never
# a place, which the trip label carries), from the trip's own legs, stays and rentals. A record the trip lists with none
# of them is served without a label. On since think went live on W2b (intelligence 958).
SERVE_SOURCE_LABELS = True
_KIND_WORDS = {"flight": "flight", "drive": "drive"}  # movements; stays and rentals are counted below


def _count(n, one, many):
    return f"{n} {one if n == 1 else many}"


def _days_between(a, b):
    try:
        return (date.fromisoformat(str(b)[:10]) - date.fromisoformat(str(a)[:10])).days
    except (TypeError, ValueError):
        return None


def source_labels(t) -> dict:
    out = {}
    for leg in t.get("legs") or []:
        if leg.get("record_id") and leg.get("date"):
            out[str(leg["record_id"])] = f"{_KIND_WORDS.get(leg.get('kind'), leg.get('kind'))} · {leg['date']}"
    for stay in t.get("stays") or []:
        n = _days_between(stay.get("first_night"), stay.get("checkout"))
        if stay.get("record_id") and n is not None:
            out[str(stay["record_id"])] = f"stay · {_count(n, 'night', 'nights')}"
    for car in t.get("rentals") or []:
        n = _days_between(car.get("pickup_date"), car.get("dropoff_date"))
        if car.get("record_id") and n is not None:
            out[str(car["record_id"])] = f"car rental · {_count(max(n, 1), 'day', 'days')}"
    return out


def _trip_row(t) -> dict:
    values = {c["id"]: t.get(c["id"]) for c in TRIP_COLUMNS}
    values["place"] = t.get("place") or PLACE_UNKNOWN
    values["first_hint"] = date_hint(t.get("first_basis"), t.get("first_rule"), t.get("first_by"))
    values["last_hint"] = date_hint(t.get("last_basis"), t.get("last_rule"), t.get("last_by"))
    values["nights_hint"] = NIGHTS_HINT[bool(t.get("nights_exact"))]
    # Contract amendment 1: `sources` names every travel record the trip was built from, one {recordset, key} per record;
    # `source` is the deprecated alias for the first of them (null when the trip has no lineage).
    labels = source_labels(t) if SERVE_SOURCE_LABELS else {}
    sources = [{"recordset": SOURCE_SET, "key": str(rid), **({"label": labels[str(rid)]} if str(rid) in labels else {})}
               for rid in (t.get("record_ids") or [])]
    return {"key": t["key"], "version": _version(values), "values": values,
            "sources": sources, "source": sources[0] if sources else None}


def correction_meta(c) -> str:
    """Canvas A6.7 as amended by A14 (DOC-E97012DCAC20 v33): the created time alone, YYYY-MM-DD HH:MM. The session is
    id text, so it stays served in its own hidden column and never joins this line; who wrote it is in the ledger."""
    created = str(c.get("created_at") or "")
    return created[:16].replace("T", " ") if len(created) >= 16 else created


def correction_label(c) -> str:
    """Lane 2AS: "<kind word> · <date>"; a kind with no date carries the day it was made (date_iso already is that)."""
    kind = c.get("kind")
    day = str(c.get("date_iso") or c.get("date") or str(c.get("created_at") or "")[:10])
    return " · ".join(p for p in (KIND_LABELS.get(kind, kind or ""), day) if p)


_UNVERSIONED = ("label",)


def _correction_row(c) -> dict:
    values = {col["id"]: c.get(col["id"]) for col in CORRECTION_COLUMNS if col["id"] not in _UNVERSIONED}
    values["meta"] = correction_meta(c)
    row = {"key": c["correction_id"], "version": _version(values), "values": values, "sources": [], "source": None}
    if c.get("status") == "retired":  # listed, dimmed by the view; the values stay as they were, the version moves
        row["retired"] = True
        row["version"] = _version({"values": values, "retired": True})
    values["label"] = correction_label(c)  # after the version: a name for people, not part of what changed
    return row


# One finding per code, its message a short summary (lead ruling 18:09Z, BRD canvas "Trips"): a panel shows the
# summary, not one line per record. Finding.rows names keys of THIS response only (REC-C44), and the records a trips
# finding speaks of are not trip rows, so they go in Finding.refs (contract 0.6.0) as {recordset, key}: the travel
# records behind an exclusion or a duplicate, and the corrections that changed no trip.
_KIND_PLURAL = {"flight": "flights", "lodging": "stays", "car_rental": "car rentals", "drive": "drives"}
_BEFORE = {"cancelled": "cancelled", "unreadable": "unreadable", "left_out": "left-out"}
_AFTER = {"at_home": "at home", "a_move": "in a move", "day_out_and_back": "out and back in a day"}


def _plural(n, word, many):
    return f"{n} {word if n == 1 else many}"


def _excluded_part(n, kind, disposition):
    noun = _KIND_PLURAL.get(kind, f"{kind} records") if n != 1 else {"car_rental": "car rental", "lodging": "stay"}.get(kind, kind)
    if disposition in _BEFORE:
        return f"{n} {_BEFORE[disposition]} {noun}"
    return f"{n} {noun} {_AFTER.get(disposition, disposition.replace('_', ' '))}"


def _findings(result) -> list:
    out = []
    excluded = result["excluded"]
    if excluded:
        groups = {}
        for e in excluded:
            groups[(e["disposition"], e["kind"])] = groups.get((e["disposition"], e["kind"]), 0) + 1
        parts = [_excluded_part(n, kind, disp) for (disp, kind), n in sorted(groups.items(), key=lambda g: (-g[1], g[0]))]
        msg = f"{parts[0]} {'is' if len(excluded) == 1 else 'are'} in no trip" if len(parts) == 1 else \
            f"{_plural(len(excluded), 'record is', 'records are')} in no trip: {', '.join(parts)}"
        out.append({"code": "excluded_record", "severity": "info", "message": msg,
                    "refs": [{"recordset": SOURCE_SET, "key": str(e["record_id"])} for e in excluded]})
    unapplied = result["unapplied_corrections"]
    if unapplied:
        unknown = sum(1 for c in unapplied if c.get("unknown_record_ids"))
        msg = f"{_plural(len(unapplied), 'correction', 'corrections')} changed no trip"
        if unknown:
            msg += f"; {unknown} {'names' if unknown == 1 else 'name'} records that are not held"
        out.append({"code": "unapplied_correction", "severity": "warn", "message": msg,
                    "refs": [{"recordset": CORRECTIONS, "key": str(c["correction_id"])} for c in unapplied if c.get("correction_id")]})
    dup = result["duplicate_inputs"]
    if dup:
        out.append({"code": "duplicate_input", "severity": "warn",
                    "message": f"{_plural(len(dup), 'record was', 'records were')} supplied twice and counted once",
                    "refs": [{"recordset": SOURCE_SET, "key": str(rid)} for rid in dup]})
    return out


class _Bad(Exception):
    def __init__(self, detail, field=None):
        super().__init__(detail)
        self.detail, self.field = detail, field


def _params(query):
    today = near = None
    if query.get("today"):
        try:
            today = date.fromisoformat(query["today"])
        except ValueError:
            raise _Bad("today must be an ISO date (YYYY-MM-DD)", "today")
    if query.get("near_home_km"):
        try:
            near = float(query["near_home_km"])
        except ValueError:
            raise _Bad("near_home_km must be a number", "near_home_km")
        if not near >= 0 or near == float("inf"):
            raise _Bad("near_home_km must be a non-negative number", "near_home_km")
    return today, near


def _day(query, name):
    """An optional ISO date parameter, as its text."""
    if not query.get(name):
        return None
    try:
        return date.fromisoformat(query[name]).isoformat()
    except ValueError:
        raise _Bad(f"{name} must be an ISO date (YYYY-MM-DD)", name)


def _trips_rows(query):
    today, near = _params(query)
    before = _day(query, "ended_before")
    result, used = asyncio.run(_lane()._compute(today, near))
    if query.get("key"):
        result = {**result, "trips": [t for t in result["trips"] if t["key"] == query["key"]]}
    if before:  # INT-PLN-044, "earlier": past trips only, newest first, which is the order past trips are listed in
        result = {**result, "trips": [t for t in result["trips"] if t["state"] == "past" and t["last_date"] < before]}
    return _trips_from(result, used, near)


def _trips_from(result, used, near):
    trips = trip_engine.order_trips_for_listing(result["trips"])
    return [_trip_row(t) for t in trips], _findings(result), _vintage(TRIPS, used.isoformat(), near, [r for r in map(_trip_row, trips)])


def _correction_rows(query):
    return _corrections_from(lane_2e_corrections.load_corrections(None, include_retired=True))


def _corrections_from(every):
    rows = [_correction_row(c) for c in every]
    return rows, [], _vintage(CORRECTIONS, rows)


def _cursor_offset(set_id, token):
    try:
        raw = json.loads(base64.urlsafe_b64decode(token + "=" * (-len(token) % 4)))
        if raw["s"] != set_id or not isinstance(raw["o"], int) or isinstance(raw["o"], bool) or raw["o"] < 0:
            raise ValueError
        return raw["o"]
    except Exception:  # noqa: BLE001 - every bad cursor reads the same
        raise _Bad("The cursor is not valid for this set.", "cursor")


def _cursor(set_id, offset):
    return base64.urlsafe_b64encode(json.dumps({"s": set_id, "o": offset}, separators=(",", ":")).encode()).decode().rstrip("=")


def _rows_response(set_id, query):
    rows, findings, vintage = {TRIPS: _trips_rows, CORRECTIONS: _correction_rows, RECORDS: records_travel.rows}[set_id](query)
    body = _response(set_id, query, rows, findings, vintage)
    if set_id == RECORDS and query.get("trip") == "none":  # INT-PLN-044: how many of each kind, over every page
        body["counts"] = {k: sum(r["values"]["kind"] == k for r in rows) for k in records_travel.KINDS}
    return body


def _response(set_id, query, rows, findings, vintage):
    start = _cursor_offset(set_id, query["cursor"]) if query.get("cursor") else 0
    end = len(rows)
    if query.get("limit"):
        if not re.fullmatch(r"[0-9]{1,6}", query["limit"]) or int(query["limit"]) < 1:
            raise _Bad("limit must be a positive integer", "limit")
        end = min(len(rows), start + int(query["limit"]))
    if start > len(rows):
        raise _Bad("The cursor is not valid for this set.", "cursor")
    return {"rows": rows[start:end], "vintage": vintage, "stale": None, "findings": findings,
            "next_cursor": _cursor(set_id, end) if end < len(rows) else None}


def _timed_part(ms, name, make, *args):
    began = time.perf_counter()
    out = make(*args)
    ms[name] = round((time.perf_counter() - began) * 1000)
    return out


def _page(query):
    """INT-PLN-044: the trips page's answer and one log line of where its time went: milliseconds, nothing else."""
    began, ms = time.perf_counter(), {}
    body = _page_response(query, ms)
    out = _timed_part(ms, "encode", _resp, 200, body)
    ms["all"] = round((time.perf_counter() - began) * 1000)
    print(json.dumps({"trips_page_ms": ms}), file=sys.stderr)
    return out


def _page_response(query, ms=None):
    """FLY-TSK-107: the three sets the trips page reads, each as its own rows route answers with no query, over one
    read of the sources."""
    if any(k in query for k in ("date_from", "date_to", "trip")):
        return _window_response(query, ms)
    ms = {} if ms is None else ms
    near = _params({})[1]
    records, result, every, used = asyncio.run(_lane().page(near, ms))
    return {TRIPS: _response(TRIPS, {}, *_timed_part(ms, "trip_rows", _trips_from, result, used, near)),
            RECORDS: _response(RECORDS, {}, *_timed_part(ms, "record_rows", records_travel.rows_from, records, result)),
            CORRECTIONS: _response(CORRECTIONS, {}, *_timed_part(ms, "correction_rows", _corrections_from, every))}


def _window_response(query, ms=None):
    """INT-PLN-044: trips home. The trips that overlap [date_from, date_to], the records of one of them only, and how
    many records are in no trip. The trip is the one `trip` names, else the first in the window that is not past (the
    one under way, else the soonest ahead)."""
    lo, hi = _day(query, "date_from"), _day(query, "date_to")
    if not lo or not hi:
        raise _Bad("date_from and date_to are both needed", "date_from" if not lo else "date_to")
    ms = {} if ms is None else ms
    near = _params({})[1]
    records, result, _, used = asyncio.run(_lane().page(near, ms))
    window = trip_engine.order_trips_for_listing(trip_engine.trips_in_range(result["trips"], lo, hi))
    selected = next((t for t in result["trips"] if t["key"] == query.get("trip")), None) \
        or next((t for t in window if t["state"] != "past"), None)
    every_row = _timed_part(ms, "record_rows", records_travel.rows_from, records, result)[0]
    rows = records_travel.of_trip(every_row, set(selected["record_ids"]) if selected else set())
    trips, findings, vintage = _timed_part(ms, "trip_rows", _trips_from, {**result, "trips": window}, used, near)
    return {TRIPS: _response(TRIPS, {}, trips, findings, vintage),
            RECORDS: _response(RECORDS, {}, rows, [], records_travel._vintage(rows)),
            "selected": selected["key"] if selected else None,
            "no_trip_count": len(result["excluded"])}


# --------------------------------------------------------------------------- entry
def _query(event) -> dict:
    qs = event.get("rawQueryString")
    if isinstance(qs, str) and qs:
        return {k: v[-1] for k, v in urllib.parse.parse_qs(qs, keep_blank_values=True).items()}
    return {k: str(v) for k, v in (event.get("queryStringParameters") or {}).items()}


def _path(event) -> str:
    rc = (event.get("requestContext") or {}).get("http") or {}
    path = str(rc.get("path") or event.get("rawPath") or "/")
    return path[len("/default"):] or "/" if path.startswith("/default") else path


def is_records_path(event) -> bool:
    p = _path(event)
    return p == PREFIX or p.startswith(PREFIX + "/")


def handle(event, environ=None):
    """The response for a /records request, or None when the event is not one."""
    if not is_records_path(event):
        return None
    method = str(((event.get("requestContext") or {}).get("http") or {}).get("method") or event.get("httpMethod") or "GET").upper()
    if method == "OPTIONS":  # CORS preflight carries no credential
        return {"statusCode": 204, "headers": {}, "body": "", "isBase64Encoded": False}
    try:
        claims = records_door.authenticate(event.get("headers"), environ)
    except records_door.DoorTokenError as exc:
        print(json.dumps({"records_door_refused": exc.reason}), file=sys.stderr)
        return unauthorized()
    parts = _path(event)[len(PREFIX):].strip("/").split("/")
    sets = descriptors()
    if method == "POST" and len(parts) == 3 and parts[0] == "recordsets" and parts[1] in sets and parts[2] == "intents":
        try:
            return records_writes.intent(sys.modules[__name__], parts[1], event, claims)
        except Exception as exc:  # noqa: BLE001 - a store outage: a problem, never a stack
            print(json.dumps({"records_write_error": type(exc).__name__}), file=sys.stderr)
            return problem(503, "Records unavailable", "The write could not be made.")
    if method == "POST" and parts == [HOME_CHECK]:
        try:
            return _resp(200, _lane().check_home())
        except Exception as exc:  # noqa: BLE001 - the page says nothing about a check that could not be made
            print(json.dumps({"records_route_error": type(exc).__name__}), file=sys.stderr)
            return _resp(200, {"checked": False, "changed": False})
    if method != "GET":
        return problem(405, "Method not allowed", extra={"allow": "GET, POST" if parts[-1:] == ["intents"] else "GET"})
    try:
        if parts == [PAGE]:
            return _page(_query(event))
        if len(parts) == 3 and parts[0] == "recordsets" and parts[1] in sets and parts[2] == "writes":  # trips: an empty log
            return _resp(200, records_writes.writes(sys.modules[__name__], parts[1], claims))
        if parts == ["recordsets"]:
            return _resp(200, [{"id": d["id"], "title": d["title"]} for d in sets.values() if d["id"] not in UNLISTED])
        if len(parts) == 3 and parts[0] == "recordsets" and parts[1] in sets and parts[2] == "descriptor":
            return _resp(200, sets[parts[1]])
        if parts == ["recordsets", CORRECTIONS, "rows"] and _query(event).get("preview"):
            try:
                would = records_writes.preview(_query(event), str(claims.get("sub") or ""))
            except records_writes.Refusal as exc:
                return problem(exc.status, exc.title, exc.detail, exc.field)
            return _resp(200, {"rows": [], "vintage": "", "stale": None, "findings": [], "next_cursor": None, "preview": would})
        if len(parts) == 3 and parts[0] == "recordsets" and parts[1] in sets and parts[2] == "rows":
            return _resp(200, _rows_response(parts[1], _query(event)))
    except _Bad as exc:
        return problem(400, "Invalid request", exc.detail, exc.field)
    except Exception as exc:  # noqa: BLE001 - a lane refusal or a store outage: a problem, never a stack
        code = getattr(exc, "code", None) or type(exc).__name__
        retry = bool(getattr(exc, "retryable", True))
        print(json.dumps({"records_route_error": code}), file=sys.stderr)
        return problem(503 if retry else 409, "Records unavailable", f"The set could not be computed ({code}).")
    return problem(404, "Not found")
