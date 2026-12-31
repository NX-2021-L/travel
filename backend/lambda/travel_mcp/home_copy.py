"""INT-PLN-044: travel's own copy of the home dates, so the trips page does not wait on finance.

One item in the records table. Per residence period it holds the id, the first night and the last night, and nothing else:
no address, city, state, country or tenure. `_entry` is the only way into the item and `load` refuses an item that has
anything more. The trips page reads it; `check` (the page's POST /records/home-check, sent after it has drawn) asks
finance and brings it up to date. Nothing else writes it.
"""
from datetime import date, timedelta

import home_service

KEY = {"pk": "home_copy#periods", "sk": "rec"}
KIND = "home_copy"  # no scan of the records table asks for this kind
_ITEM = {"pk", "sk", "kind", "periods"}
_PERIOD = {"id", "first_night", "last_night"}


def _entry(p):
    """A HomePeriod's three fields. last_night None is ongoing; a period whose end is unknown is its first night."""
    if p.end_status == "ended":
        last = p.effective_to - timedelta(days=1)
    else:
        last = p.effective_from if p.end_status == "end_unknown" else None
    return {"id": p.residence_uid, "first_night": p.effective_from.isoformat(), "last_night": last and last.isoformat()}


def _period(e):
    """The HomePeriod an entry stands for, with everything the copy does not hold left empty."""
    first = date.fromisoformat(e["first_night"])
    if e["last_night"] is None:
        status, end = "ongoing", None
    elif e["last_night"] == e["first_night"]:
        status, end = "end_unknown", None
    else:
        status, end = "ended", date.fromisoformat(e["last_night"]) + timedelta(days=1)
    return home_service.HomePeriod(first, end, status, e["id"], "", None, None)


def _stored(table):
    """The entries in the table, or None when there is no item or it is not exactly what `save` writes."""
    item = table.get_item(Key=KEY, ConsistentRead=True).get("Item")
    if not item or set(item) != _ITEM or not isinstance(item["periods"], list):
        return None
    for e in item["periods"]:
        if not isinstance(e, dict) or set(e) != _PERIOD:
            return None
    return item["periods"]


def load(table, window):
    """The copy as finance's answer for `window` (two ISO dates), or None when finance has to be asked."""
    try:
        entries = _stored(table)
        if not entries:
            return None
        periods = tuple(_period(e) for e in entries)
    except Exception:  # noqa: BLE001 - a copy that cannot be read is no copy
        return None
    return home_service.HomeRead(tuple(date.fromisoformat(d) for d in window), periods)


def check(table, ask):
    """Ask finance (`ask` returns its HomeRead) and write the copy if it differs. {"checked", "changed"}: changed is true
    only when there was a copy and it was out of date, so the page that was drawn from it should be read again."""
    try:
        try:
            entries = [_entry(p) for p in ask().periods]
        except home_service.HomeError as exc:
            if exc.code != "NO_HOME_RECORDED":
                raise
            entries = []
        before = _stored(table)
        if entries != before:
            table.put_item(Item={**KEY, "kind": KIND, "periods": entries})
        return {"checked": True, "changed": bool(before) and entries != before}
    except Exception as exc:  # noqa: BLE001 - home could not be checked: the page says nothing about it
        print('{"home_check_failed": "%s"}' % type(exc).__name__)
        return {"checked": False, "changed": False}
