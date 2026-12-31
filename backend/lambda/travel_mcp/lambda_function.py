"""travel MCP Server — Agent-accessible flight data management.

Exposes 5 tools via MCP streamable HTTP transport:
  - search_flights: filter and paginate flight records
  - get_flight: retrieve a single flight by ID
  - update_flight: modify mutable booking fields
  - cancel_flight: soft-cancel a flight (no hard deletes)

Architecture: Lambda Function URL → ASGI adapter → MCP StreamableHTTPSessionManager
Auth: Cognito OAuth 2.1 (shared User Pool with Enceladus) or static bearer token fallback
Data: the DynamoDB flights table named by TABLE_NAME, with 3 GSIs
"""

import asyncio
import base64 as b64
import hashlib
import hmac
import json
import logging
import os
import re
import ssl
import sys
import time
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any, Dict, List, Optional

import anyio
import boto3
from boto3.dynamodb.conditions import Attr, Key
from botocore.config import Config as BotoConfig
from botocore.exceptions import ClientError
from mcp.server import Server
from mcp.types import TextContent, Tool, ToolAnnotations

from io_kit_mcp_edge import BearerError, EdgeConfig, JwksUnavailable, validate_bearer, wrap
from io_kit_mcp_edge.jwks import fetch_https

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

# FLY-TSK-028-0B (A-2): fail closed. Every deployment-naming value is a supplied setting (contract.SETTINGS);
# with any required one absent this import raises SettingsError and the function refuses to start.
import settings as _settings  # noqa: E402

_S = _settings.load()
import records_routes as _records_routes  # noqa: E402  FLY-TSK-083: ui_only read routes (not in tools/list or caps)
import door as _door  # noqa: E402  FLY-TSK-028-0D: which door this deployment answers through; absent mode refuses to start

DOOR_MODE, INTERNAL_INVOKER_ROLE = _door.load()
INTERNAL_DEPLOY_ROLE = _door.deploy_role()
TABLE_NAME = _S["TABLE_NAME"]
RECORDS_TABLE_NAME = _S["RECORDS_TABLE_NAME"]
SURFACE_NAME = _S["SURFACE_NAME"]
FINANCE_READ_FUNCTION = _S["FINANCE_READ_FUNCTION"]
REGION = _S["AWS_REGION"]
MCP_TRANSPORT = os.environ.get("MCP_TRANSPORT", "streamable_http")

# Enceladus-pool internal door (DVP-TSK-903 dual issuer). Validated with
# io_kit_mcp_edge.validate_bearer; the pool's client is bound by COGNITO_CLIENT_ID.
COGNITO_USER_POOL_ID = _S["COGNITO_USER_POOL_ID"]
COGNITO_CLIENT_ID = _S["COGNITO_CLIENT_ID"]
COGNITO_REGION = _S["COGNITO_REGION"]

# FLY-TSK-022 (DVP-PLN-016 W2.1): Pattern B on the io-kit MCP edge. The edge fronts the public PKCE client of the
# sign-in pool named by the shipped fleet manifest entry for SURFACE_NAME; there is no client secret anywhere here.
# The edge's own pool, client and sign-in service come from that manifest; nothing here names them.
# Optional: the public edge base URL. Absent behind the internal door.
PUBLIC_BASE_URL = _S["PUBLIC_BASE_URL"]

# Fail-closed human principal (orchestrator ruling E2-R10): the Cognito pool also
# holds other users, so pool membership grants nothing. Only subs in this
# allow-list may use the Cognito path (reads and writes); empty/unset = denied.
COGNITO_ALLOWED_SUBS = [
    x.strip() for x in _S["COGNITO_ALLOWED_SUBS"].split(",") if x.strip()
]

# Second issuer (the manifest's pool, DVP-TSK-903): own owner allow-list, SECOND_ISSUER_ALLOWED_SUBS (optional), else the earlier
# name IOGRAPH_ALLOWED_SUBS (MOM-TSK-028: a deployment that still carries it keeps working).
def _csv_env(name: str) -> List[str]:
    return [x.strip() for x in os.environ.get(name, "").split(",") if x.strip()]


def _cors_origins() -> List[str]:
    return _csv_env("CORS_ORIGINS")  # supplied setting; unset = no browser origin is allowed


# Optional additional write requirement: a Cognito group. Empty (default) means
# allow-listed subs may write.
TRAVEL_WRITE_GROUPS = [
    g.strip() for g in os.environ.get("TRAVEL_WRITE_GROUPS", "").split(",") if g.strip()
]

logger = logging.getLogger("travel-mcp")

# ---------------------------------------------------------------------------
# DynamoDB client
# ---------------------------------------------------------------------------

_dynamo_resource = None


def _get_table():
    global _dynamo_resource
    if _dynamo_resource is None:
        _dynamo_resource = boto3.resource(
            "dynamodb",
            region_name=REGION,
            config=BotoConfig(retries={"max_attempts": 3, "mode": "adaptive"}),
        )
    return _dynamo_resource.Table(TABLE_NAME)


# ---------------------------------------------------------------------------
# MCP edge (io_kit_mcp_edge): protected-resource metadata and the bearer gate.
# The gate covers every path, so MCP answers at /mcp (canonical) and still at / (old URL, until io reconnects).
# ---------------------------------------------------------------------------

def _fetch_jwks(uri: str) -> Dict[str, Any]:
    return fetch_https(uri)


def _edge_config() -> EdgeConfig:
    # 0.2: base URL, mount (/mcp), issuer, client id, claim profile, JWKS and the sign-in service
    # all come from the shipped fleet manifest. The edge no longer serves /register or /authorize (they answer 401).
    return EdgeConfig(connector=SURFACE_NAME, fetch_jwks=lambda uri: _fetch_jwks(uri), logger=logger)


_EDGE = None
_ENC_CFG = None


def _get_edge():
    global _EDGE
    if _EDGE is None:
        _EDGE = wrap(_edge_inner, _edge_config())
    return _EDGE


def _enceladus_config() -> Optional[EdgeConfig]:
    """Edge config for the Enceladus-pool internal door; None when that pool is not configured."""
    global _ENC_CFG
    if not (COGNITO_USER_POOL_ID and COGNITO_CLIENT_ID):
        return None
    region = COGNITO_REGION or COGNITO_USER_POOL_ID.split("_", 1)[0]
    iss = f"https://cognito-idp.{region}.amazonaws.com/{COGNITO_USER_POOL_ID}"
    if _ENC_CFG is None or _ENC_CFG.issuer != iss or _ENC_CFG.client_id != COGNITO_CLIENT_ID:
        _ENC_CFG = EdgeConfig(
            base_url=PUBLIC_BASE_URL or iss, issuer=iss, client_id=COGNITO_CLIENT_ID,
            sign_in_service=PUBLIC_BASE_URL or iss,
            jwks_uri=f"{iss}/.well-known/jwks.json", mount_path="/",
            fetch_jwks=lambda uri: _fetch_jwks(uri), logger=logger,
        )
    return _ENC_CFG


def _enceladus_door(event: Dict[str, Any]):
    """Validate an Enceladus-pool bearer with validate_bearer (full RS256/iss/exp/client check).

    Returns a ValidatedToken, or None to fall through to the edge (which then answers 401).
    Never serves discovery or /register paths. Fail-closed on every error.
    """
    cfg = _enceladus_config()
    if cfg is None:
        return None
    hdrs = {str(k).lower(): str(v) for k, v in (event.get("headers") or {}).items() if v is not None}
    m = re.match(r"^bearer[ \t]+(\S+)[ \t]*$", hdrs.get("authorization", ""), re.I)
    path = str((event.get("requestContext", {}).get("http", {}) or {}).get("path") or event.get("rawPath") or "/")
    if not m or path.startswith("/.well-known") or path == "/register":
        return None
    try:
        parts = m.group(1).split(".")
        peek = json.loads(b64.urlsafe_b64decode(parts[1] + "=" * (-len(parts[1]) % 4)))
        if peek.get("iss") != cfg.issuer:
            return None
        return validate_bearer(m.group(1), cfg)
    except (BearerError, JwksUnavailable, ValueError, IndexError, AttributeError):
        return None


class _RequestHolder:
    """Per-invocation request state (principal, idempotency key).

    A ContextVar is NOT safe here: the MCP session manager runs tool handlers in
    tasks whose context was copied before the request principal was set, so the
    handler saw None (travel incident 2026-10-10, E2-R12).  A Lambda container
    serves one request at a time, so a module-level holder that
    _handle_lambda_event resets in a finally block is correct.  The ContextVar
    get/set/reset API is kept.
    """

    def __init__(self, default=None):
        self._default = default
        self._value = default

    def get(self):
        return self._value

    def set(self, value):
        old, self._value = self._value, value
        return old

    def reset(self, token=None):
        self._value = self._default if token is None else token


_PRINCIPAL = _RequestHolder(None)
_IDEMPOTENCY_KEY = _RequestHolder("")
_ACTING_SESSION = _RequestHolder("")  # internal door only: the event's session (FLY-TSK-032-0B); "" elsewhere
# True only while lambda_handler serves an event door.admit admitted as "direct": a forged io_kit_mcp block on any other
# event never makes it the internal-role principal, in either door mode (FLY-TSK-098 dual mode)
_DIRECT_ADMITTED = _RequestHolder(False)


def stamp_session(args: Dict[str, Any]) -> str:
    """The session for an author stamp: the tool argument wins; else the internal door's event session; else "".
    The one seam every stamping path uses (lane 2A creates, lane 2B set_home_places, lane 2E corrections)."""
    return str(args.get("session") or _ACTING_SESSION.get() or "")


def _principal_from_claims(claims: Dict[str, Any]) -> Dict[str, Any]:
    groups = claims.get("cognito:groups") or []
    if isinstance(groups, str):
        groups = [groups]
    return {
        "kind": "cognito",
        "id": str(claims.get("email") or claims.get("username") or claims.get("sub") or "unknown"),
        "sub": str(claims.get("sub") or ""),
        "groups": [str(g) for g in groups],
        "allowed": bool(claims.get("sub")) and str(claims.get("sub")) in (
            (_csv_env("SECOND_ISSUER_ALLOWED_SUBS") or _csv_env("IOGRAPH_ALLOWED_SUBS")) if claims.get("_pool") == "iograph" else COGNITO_ALLOWED_SUBS
        ),
        "pool": claims.get("_pool", "iograph"),
    }


INTERNAL_PRINCIPAL = {"kind": "internal-key", "id": "internal-key", "sub": "", "groups": [], "allowed": True}


def _decimal_to_native(obj):
    """Convert DynamoDB Decimal types to Python native for JSON serialization."""
    if isinstance(obj, Decimal):
        if obj == int(obj):
            return int(obj)
        return float(obj)
    if isinstance(obj, dict):
        return {k: _decimal_to_native(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_decimal_to_native(i) for i in obj]
    return obj


def _now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


import contract  # FLY-TSK-028-0B: hard import (settings imports it too); a package without it refuses to start


MUTABLE_FIELDS = {
    "cost_type", "trip_city", "booked_class", "confirmation_code",
    "base_fare", "extra_fees", "total_paid", "funding_source",
    "flight_number", "website",
}

# FLY: the two local clock times and the arrival date, checked by the rules of the page's form (records_travel). The
# flight tools answer with them; every other tool leaves them out, as it does the rest of what only the door writes.
FLIGHT_WHEN = ("depart_time", "arrive_time", "arrive_date")
MUTABLE_FIELDS |= set(FLIGHT_WHEN)

IMMUTABLE_FIELDS = {
    "flight_id", "date_iso", "date_yyyy_mm", "origin", "dest",
    "sequence", "source_year", "source_sheet", "status",
    "created_at", "international",
}


# ---------------------------------------------------------------------------
# Tool result helpers
# ---------------------------------------------------------------------------

def _without_door_only(obj, keep=()):
    """A record as a tool answers it: never what only the records door writes on it (FLY-TSK-102), except `keep`."""
    if isinstance(obj, dict):
        return {k: _without_door_only(v, keep) for k, v in obj.items()
                if k in keep or k not in _records_routes.records_travel.DOOR_ONLY}
    if isinstance(obj, list):
        return [_without_door_only(i, keep) for i in obj]
    return obj


def _success(data: Any, keep=()) -> list:
    return [TextContent(type="text", text=json.dumps(
        {"success": True, "result": _without_door_only(_decimal_to_native(data), keep)}, indent=2, default=str
    ))]


def _flight_success(data: Any) -> list:
    """A flight tool's answer: a flight's two clock times and its arrival date are part of it, where it holds them."""
    return _success(data, FLIGHT_WHEN)


def _error(code: str, message: str, status: int = 400, retryable: bool = False) -> list:
    return [TextContent(type="text", text=json.dumps({
        "success": False,
        "error": message,
        "error_envelope": {"code": code, "message": message, "retryable": retryable},
    }))]



# ---------------------------------------------------------------------------
# dry_run -> ResolvedCall v1 (DVP-TSK-900, DOC-3724FD572867 s1.3 Contract B)
# ---------------------------------------------------------------------------

_CONTROL_ARGS = ("dry_run", "idempotency_key")


def _split_control(args: dict) -> tuple:
    """Return (business args, dry_run flag, idempotency key). Key may come from the Idempotency-Key header."""
    clean = {k: v for k, v in args.items() if k not in _CONTROL_ARGS}
    key = str(args.get("idempotency_key") or _IDEMPOTENCY_KEY.get() or "")
    return clean, args.get("dry_run") is True, key


def _resolved_call(action: str, args: dict, key: str, underlying: list, kinds: list,
                   placeholders: Optional[list] = None, diff: Optional[list] = None,
                   sentence: str = "", warnings: Optional[list] = None) -> list:
    principal = _PRINCIPAL.get() or {}
    schema = next((t.inputSchema for t in _tool_specs() if t.name == action), {})
    call = {
        "v": 1, "surface": SURFACE_NAME, "action": action, "arguments": args,
        "schemaHash": _schema_hash(schema),
        "principal": principal.get("id"),
        "underlying": underlying,
        "sideEffects": {"writeCount": 0 if not kinds else len(underlying), "kinds": kinds},
        "sentence": sentence,
        "placeholders": placeholders or [],
        "annotations": dict(_ANNOTATIONS[action]),
        "idempotencyKey": key,
        "source": "server-dry-run",
    }
    if diff is not None:
        call["diff"] = diff
    if warnings:
        call["warnings"] = warnings
    keep = FLIGHT_WHEN if action.endswith("_flight") else ()
    return _success({"dry_run": True, "resolved_call": call}, keep)

# ---------------------------------------------------------------------------
# Tool handlers
# ---------------------------------------------------------------------------

# DynamoDB's ``Limit`` bounds the items *evaluated*, before any FilterExpression
# runs, so one filtered call can return fewer rows than asked for -- even none --
# while matches remain (FLY-ISS-001).  _read_page keeps reading until it holds a
# full page or the key space is exhausted, within these bounds.
SEARCH_EVAL_CHUNK = 200    # items evaluated per DynamoDB call when a filter applies
SEARCH_MAX_DDB_CALLS = 20  # DynamoDB calls per tool call; once spent, a cursor carries on

# Key attributes of a resume cursor (ExclusiveStartKey), by access path.
_INDEX_KEY_ATTRS = {
    None: ("flight_id",),
    "route-index": ("flight_id", "origin", "dest"),
    "trip-city-index": ("flight_id", "trip_city", "date_iso"),
}


def _date_upper_bound(date_to: str) -> str:
    """A date-only upper bound means "through the end of that day"."""
    return f"{date_to}T23:59:59Z" if len(date_to) == 10 else date_to


def _build_search_query(args: dict) -> tuple:
    """Choose the access path; whatever the path cannot cover becomes a filter.

    Returns (kwargs, use_query) for table.query / table.scan, without Limit or
    ExclusiveStartKey.
    """
    date_from = args.get("date_from")
    date_to = _date_upper_bound(args["date_to"]) if args.get("date_to") else None
    origin = args.get("origin")
    dest = args.get("dest")
    trip_city = args.get("trip_city")

    kwargs: Dict[str, Any] = {}
    key_attrs: set = set()
    dates_in_key = False

    if origin and dest:
        kwargs["IndexName"] = "route-index"
        kwargs["KeyConditionExpression"] = Key("origin").eq(origin) & Key("dest").eq(dest)
        key_attrs = {"origin", "dest"}
    elif trip_city:
        kwargs["IndexName"] = "trip-city-index"
        kce = Key("trip_city").eq(trip_city)
        if date_from and date_to:
            kce = kce & Key("date_iso").between(date_from, date_to)
        elif date_from:
            kce = kce & Key("date_iso").gte(date_from)
        elif date_to:
            kce = kce & Key("date_iso").lte(date_to)
        kwargs["KeyConditionExpression"] = kce
        key_attrs = {"trip_city"}
        dates_in_key = True
    elif origin:
        kwargs["IndexName"] = "route-index"
        kwargs["KeyConditionExpression"] = Key("origin").eq(origin)
        key_attrs = {"origin"}
    # else: no usable key (dest alone, dates alone, or nothing) -> filtered scan

    filters = []
    for name, value in (("origin", origin), ("dest", dest), ("trip_city", trip_city)):
        if value and name not in key_attrs:
            filters.append(Attr(name).eq(value))
    if not dates_in_key:
        if date_from and date_to:
            filters.append(Attr("date_iso").between(date_from, date_to))
        elif date_from:
            filters.append(Attr("date_iso").gte(date_from))
        elif date_to:
            filters.append(Attr("date_iso").lte(date_to))
    for name in ("airline", "booked_class", "status", "cost_type"):
        if args.get(name):
            filters.append(Attr(name).eq(args[name]))
    if args.get("international") is not None:
        filters.append(Attr("international").eq(bool(args["international"])))

    if filters:
        expr = filters[0]
        for extra in filters[1:]:
            expr = expr & extra
        kwargs["FilterExpression"] = expr

    return kwargs, "IndexName" in kwargs


def _item_key(item: dict, index_name: Optional[str]) -> dict:
    """The ExclusiveStartKey that resumes immediately after ``item``."""
    return {attr: item[attr] for attr in _INDEX_KEY_ATTRS[index_name]}


def _read_page(table, kwargs: dict, use_query: bool, limit: int, start_key: Optional[dict]) -> tuple:
    """Read up to ``limit`` matching items; returns (items, resume_key).

    resume_key is None only when the search is exhausted.  It is also returned,
    possibly with a short page, if the DynamoDB call budget runs out first.
    """
    read = table.query if use_query else table.scan
    index_name = kwargs.get("IndexName")
    filtered = "FilterExpression" in kwargs
    items: List[dict] = []
    resume = start_key
    for _ in range(SEARCH_MAX_DDB_CALLS):
        call_kwargs = dict(kwargs)
        # Unfiltered, every evaluated item is returned, so one extra item tells
        # us whether a next page exists without issuing a cursor to an empty one.
        call_kwargs["Limit"] = SEARCH_EVAL_CHUNK if filtered else limit + 1
        if resume:
            call_kwargs["ExclusiveStartKey"] = resume
        response = read(**call_kwargs)
        items.extend(response.get("Items", []))
        resume = response.get("LastEvaluatedKey")
        if len(items) > limit:
            # A further match exists: resume right after the last item returned.
            return items[:limit], _item_key(items[limit - 1], index_name)
        if not resume:
            return items, None
    return items, resume


async def _search_flights(args: dict) -> list:
    """Search flights with optional filters and pagination."""
    table = _get_table()
    limit = max(1, min(int(args.get("limit", 50)), 50))

    start_key = None
    if args.get("next_token"):
        try:
            start_key = json.loads(b64.b64decode(args["next_token"]).decode())
        except ValueError:
            start_key = None
        if not isinstance(start_key, dict):
            return _error("invalid_next_token", "next_token is not a cursor issued by search_flights")

    kwargs, use_query = _build_search_query(args)
    try:
        items, last_key = _read_page(table, kwargs, use_query, limit, start_key)
    except ClientError as exc:
        if start_key and exc.response.get("Error", {}).get("Code") == "ValidationException":
            return _error(
                "invalid_next_token",
                "next_token does not belong to this search; repeat the search without it",
            )
        raise

    # Build summary records
    summaries = []
    for item in items:
        summaries.append({
            "flight_id": item.get("flight_id"),
            "date_iso": item.get("date_iso"),
            "origin": item.get("origin"),
            "dest": item.get("dest"),
            "trip_city": item.get("trip_city"),
            "airline": item.get("airline"),
            "status": item.get("status"),
            "total_paid": item.get("total_paid"),
            "booked_class": item.get("booked_class"),
            "cost_type": item.get("cost_type"),
            **{f: item[f] for f in FLIGHT_WHEN if item.get(f)},
        })

    result: Dict[str, Any] = {"flights": summaries, "count": len(summaries)}

    if last_key:
        result["next_token"] = b64.b64encode(json.dumps(
            _decimal_to_native(last_key), default=str
        ).encode()).decode()

    return _flight_success(result)


async def _get_flight(args: dict) -> list:
    """Get a single flight by ID."""
    flight_id = args.get("flight_id")
    if not flight_id:
        return _error("missing_param", "flight_id is required")

    table = _get_table()
    response = table.get_item(Key={"flight_id": flight_id}, ConsistentRead=True)
    item = response.get("Item")
    if not item:
        return _error("not_found", f"Flight {flight_id} not found", status=404)

    return _flight_success(item)


def _flight_when(args: dict, held: dict) -> tuple:
    """(the times and arrival date the call gives, None), or (None, the refusal). One left out, or null, is not written."""
    rt = _records_routes.records_travel
    given = {f: args[f] for f in FLIGHT_WHEN if args.get(f) is not None}
    try:
        given = {f: rt._checked(rt.FLIGHT, f, v) for f, v in given.items()}
        if rt.ARRIVE_DATE in given:
            rt._in_order({**held, **given})
    except rt.Refusal as exc:
        return None, _error("invalid_value", exc.detail)
    return given, None


async def _update_flight(args: dict) -> list:
    """Update mutable fields on a flight record."""
    args, dry_run, idem_key = _split_control(args)
    flight_id = args.get("flight_id")
    if not flight_id:
        return _error("missing_param", "flight_id is required")

    updates = {k: v for k, v in args.items() if k != "flight_id"}
    if not updates:
        return _error("no_updates", "No fields provided to update")

    # Reject immutable field changes
    immutable_attempted = set(updates.keys()) & IMMUTABLE_FIELDS
    if immutable_attempted:
        return _error(
            "immutable_field",
            f"Cannot modify immutable field(s): {', '.join(sorted(immutable_attempted))}",
        )

    # Reject unknown fields
    unknown = set(updates.keys()) - MUTABLE_FIELDS
    if unknown:
        return _error(
            "unknown_field",
            f"Unknown field(s): {', '.join(sorted(unknown))}. Mutable fields: {', '.join(sorted(MUTABLE_FIELDS))}",
        )

    table = _get_table()

    # Verify flight exists
    existing = table.get_item(Key={"flight_id": flight_id}, ConsistentRead=True)
    if not existing.get("Item"):
        return _error("not_found", f"Flight {flight_id} not found", status=404)

    when, refused = _flight_when(updates, existing["Item"])
    if refused:
        return refused
    updates = {**{k: v for k, v in updates.items() if k not in FLIGHT_WHEN}, **when}
    if not updates:
        return _error("no_updates", "No fields provided to update")

    if dry_run:
        before = existing["Item"]
        diff = [{"pointer": f"/{k}", "before": _decimal_to_native(before.get(k)), "after": v} for k, v in updates.items()]
        return _resolved_call(
            "update_flight", args, idem_key,
            [{"handler": "dynamodb", "method": "UpdateItem", "path": f"{TABLE_NAME}/{flight_id}", "body": {"set": updates}}],
            ["dynamodb:UpdateItem"], placeholders=[], diff=diff,
            sentence=f"Update {len(updates)} field(s) on flight {flight_id}",
        )

    # Build update expression
    expr_parts = ["#updated_at = :updated_at"]
    attr_names = {"#updated_at": "updated_at"}
    attr_values: Dict[str, Any] = {":updated_at": _now_iso()}

    for i, (field, value) in enumerate(updates.items()):
        placeholder_name = f"#f{i}"
        placeholder_val = f":v{i}"
        expr_parts.append(f"{placeholder_name} = {placeholder_val}")
        attr_names[placeholder_name] = field
        # Convert float values to Decimal for DynamoDB
        if isinstance(value, float):
            attr_values[placeholder_val] = Decimal(str(round(value, 2)))
        else:
            attr_values[placeholder_val] = value

    response = table.update_item(
        Key={"flight_id": flight_id},
        UpdateExpression="SET " + ", ".join(expr_parts),
        ExpressionAttributeNames=attr_names,
        ExpressionAttributeValues=attr_values,
        ReturnValues="ALL_NEW",
    )

    return _flight_success(response["Attributes"])


async def _cancel_flight(args: dict) -> list:
    """Cancel a flight (soft delete — sets status to 'cancelled')."""
    args, dry_run, idem_key = _split_control(args)
    flight_id = args.get("flight_id")
    if not flight_id:
        return _error("missing_param", "flight_id is required")

    table = _get_table()

    # Verify flight exists
    existing = table.get_item(Key={"flight_id": flight_id}, ConsistentRead=True)
    item = existing.get("Item")
    if not item:
        return _error("not_found", f"Flight {flight_id} not found", status=404)

    # Idempotent: already cancelled
    if item.get("status") == "cancelled":
        if dry_run:
            return _resolved_call("cancel_flight", args, idem_key, [], [],
                                  sentence=f"Flight {flight_id} is already cancelled; no change",
                                  warnings=["already cancelled"])
        return _flight_success(item)

    if dry_run:
        return _resolved_call(
            "cancel_flight", args, idem_key,
            [{"handler": "dynamodb", "method": "UpdateItem", "path": f"{TABLE_NAME}/{flight_id}",
              "body": {"set": {"status": "cancelled"}}}],
            ["dynamodb:UpdateItem"],
            diff=[{"pointer": "/status", "before": item.get("status"), "after": "cancelled"}],
            sentence=f"Cancel flight {flight_id}",
        )

    now = _now_iso()
    response = table.update_item(
        Key={"flight_id": flight_id},
        UpdateExpression="SET #status = :status, #cancelled_at = :cancelled_at, #updated_at = :updated_at",
        ExpressionAttributeNames={
            "#status": "status",
            "#cancelled_at": "cancelled_at",
            "#updated_at": "updated_at",
        },
        ExpressionAttributeValues={
            ":status": "cancelled",
            ":cancelled_at": now,
            ":updated_at": now,
        },
        ReturnValues="ALL_NEW",
    )

    return _flight_success(response["Attributes"])


def _flight_item(args: dict) -> tuple:
    """(the whole new flight record, None), or (None, the refusal). Writes nothing."""
    # Enforce required fields
    date_str = args.get("date")
    origin = args.get("origin")
    dest = args.get("dest")

    missing = []
    if not date_str:
        missing.append("date")
    if not origin:
        missing.append("origin")
    if not dest:
        missing.append("dest")
    if missing:
        return None, _error("missing_param", f"Required field(s) missing: {', '.join(missing)}")

    # Parse and validate date
    try:
        dt = datetime.fromisoformat(date_str.replace("Z", "+00:00"))
        date_iso = dt.strftime("%Y-%m-%dT%H:%M:%SZ")
        date_yyyy_mm = dt.strftime("%Y-%m")
    except (ValueError, AttributeError):
        return None, _error("invalid_date", f"Invalid date format: {date_str}. Use ISO 8601 (e.g. 2025-06-15).")

    # Deterministic flight_id (row_index=0 for manually created records)
    seq = str(args.get("sequence", "0")) if args.get("sequence") is not None else "0"
    flight_id = hashlib.sha256(f"{date_iso}|{origin}|{dest}|{seq}|0".encode()).hexdigest()[:12]

    now = _now_iso()
    item: Dict[str, Any] = {
        "flight_id": flight_id,
        "date_iso": date_iso,
        "date_yyyy_mm": date_yyyy_mm,
        "origin": origin.upper(),
        "dest": dest.upper(),
        "status": "active",
        "created_at": now,
        "updated_at": now,
    }

    # Optional fields
    OPTIONAL_FIELDS = {
        "cost_type": str, "trip_city": str, "airline": str,
        "booked_class": str, "international": bool,
        "eqm_miles": Decimal, "base_fare": Decimal,
        "extra_fees": Decimal, "total_paid": Decimal,
        "funding_source": str, "confirmation_code": str,
        "flight_number": str, "website": str, "sequence": Decimal,
    }

    for field, field_type in OPTIONAL_FIELDS.items():
        val = args.get(field)
        if val is not None:
            if field_type == Decimal:
                item[field] = Decimal(str(round(float(val), 2)))
            elif field_type == bool:
                item[field] = bool(val)
            else:
                item[field] = str(val)
    when, refused = _flight_when(args, item)
    if refused:
        return None, refused
    item.update(when)
    return item, None


async def _create_flight(args: dict) -> list:
    """Create a new flight record."""
    args, dry_run, idem_key = _split_control(args)
    item, refused = _flight_item(args)
    if refused:
        return refused
    flight_id, date_iso, origin, dest = item["flight_id"], item["date_iso"], item["origin"], item["dest"]

    table = _get_table()

    if dry_run:
        dup = table.get_item(Key={"flight_id": flight_id}, ConsistentRead=True).get("Item")
        return _resolved_call(
            "create_flight", args, idem_key,
            [{"handler": "dynamodb", "method": "PutItem", "path": f"{TABLE_NAME}/{flight_id}",
              "body": _decimal_to_native(item)}],
            ["dynamodb:PutItem"],
            placeholders=[{"pointer": "/result/flight_id", "label": "server-minted flight id"},
                          {"pointer": "/result/created_at", "label": "server-minted timestamp"}],
            sentence=f"Create flight {origin.upper()} to {dest.upper()} on {date_iso}",
            warnings=["flight already exists; execute would be rejected as duplicate"] if dup else None,
        )

    # Reject duplicates with ConditionExpression
    try:
        table.put_item(
            Item=item,
            ConditionExpression="attribute_not_exists(flight_id)",
        )
    except table.meta.client.exceptions.ConditionalCheckFailedException:
        return _error(
            "duplicate",
            f"Flight {flight_id} already exists (same date/origin/dest/sequence). Use update_flight to modify it.",
            status=409,
        )

    return _flight_success(item)


# ---------------------------------------------------------------------------
# MCP Server setup
# ---------------------------------------------------------------------------

app = Server(SURFACE_NAME)

_TOOL_HANDLERS = {
    "search_flights": _search_flights,
    "get_flight": _get_flight,
    "create_flight": _create_flight,
    "update_flight": _update_flight,
    "cancel_flight": _cancel_flight,
}


def _not_implemented(name: str, lane: str):
    async def handler(arguments: dict) -> list:
        return _error("not_implemented", f"{name} is registered by the contract (FLY-TSK-028-0A) but not implemented in this lane; lane {lane} implements it.",
                      status=501)
    return handler


def _register_contract_handlers() -> None:
    """Register the contract's new tools: a structured not_implemented stub each, then any lane module's HANDLERS.

    A lane adds travel_mcp/<contract.LANE_MODULES[lane]>.py exposing HANDLERS = {tool: async handler}; no edit here.
    """
    if contract is None:
        return
    import importlib
    for name, lane in contract.TOOL_LANES.items():
        _TOOL_HANDLERS[name] = _not_implemented(name, lane)
    for lane, module_name in contract.LANE_MODULES.items():
        try:
            mod = importlib.import_module(module_name)
        except ModuleNotFoundError as exc:
            if exc.name != module_name:
                raise
            continue
        for name, handler in getattr(mod, "HANDLERS", {}).items():
            if name in contract.TOOL_LANES:
                _TOOL_HANDLERS[name] = handler


_register_contract_handlers()


def _base_tools() -> list[Tool]:
    return [
        Tool(
            name="search_flights",
            description="Search flight records with optional filters. Returns paginated summaries.",
            inputSchema={
                "type": "object",
                "properties": {
                    "date_from": {"type": "string", "description": "Start date (ISO 8601, e.g. 2025-01-01)"},
                    "date_to": {"type": "string", "description": "End date (ISO 8601); a date-only value includes that whole day"},
                    "origin": {"type": "string", "description": "Origin airport code (e.g. SEA)"},
                    "dest": {"type": "string", "description": "Destination airport code (e.g. SFO)"},
                    "airline": {"type": "string", "description": "Airline name (Alaska, Partner)"},
                    "booked_class": {"type": "string", "description": "Booking class (First, Economy, K, D, Business)"},
                    "trip_city": {"type": "string", "description": "Trip city name"},
                    "status": {"type": "string", "description": "Flight status (active, cancelled)"},
                    "cost_type": {"type": "string", "description": "Cost type (Air, Car, Airfare, Hotel)"},
                    "international": {"type": "boolean", "description": "International flight filter"},
                    "limit": {"type": "integer", "description": "Max results (1-50, default 50)"},
                    "next_token": {"type": "string", "description": "Pagination cursor from previous response; absent means no more results"},
                },
            },
        ),
        Tool(
            name="get_flight",
            description="Get full details of a single flight by its ID.",
            inputSchema={
                "type": "object",
                "properties": {
                    "flight_id": {"type": "string", "description": "The flight record ID"},
                },
                "required": ["flight_id"],
            },
        ),
        Tool(
            name="create_flight",
            description="Create a new flight record. Requires date, origin, and destination airport codes. Generates a unique flight ID. Rejects duplicates.",
            inputSchema={
                "type": "object",
                "properties": {
                    "date": {"type": "string", "description": "Flight date (ISO 8601, e.g. 2025-06-15 or 2025-06-15T08:30:00Z)"},
                    "origin": {"type": "string", "description": "Origin airport code (e.g. SEA)"},
                    "dest": {"type": "string", "description": "Destination airport code (e.g. SFO)"},
                    "cost_type": {"type": "string", "description": "Cost type (Air, Car, Airfare, Hotel)"},
                    "trip_city": {"type": "string", "description": "Trip city name"},
                    "airline": {"type": "string", "description": "Airline name (e.g. Alaska)"},
                    "booked_class": {"type": "string", "description": "Booking class (First, Economy, Business, etc.)"},
                    "international": {"type": "boolean", "description": "International flight flag"},
                    "eqm_miles": {"type": "number", "description": "Elite qualifying miles"},
                    "base_fare": {"type": "number", "description": "Base fare amount"},
                    "extra_fees": {"type": "number", "description": "Extra fees amount"},
                    "total_paid": {"type": "number", "description": "Total paid amount"},
                    "funding_source": {"type": "string", "description": "Payment source (e.g. AMEX 0308)"},
                    "confirmation_code": {"type": "string", "description": "Booking confirmation code"},
                    "flight_number": {"type": "string", "description": "Flight number (e.g. AS123)"},
                    "website": {"type": "string", "description": "Booking website"},
                    "sequence": {"type": "number", "description": "Trip leg sequence number"},
                    "depart_time": {"type": "string", "description": "Departure, local clock time at the origin airport, HH:MM 24 hours"},
                    "arrive_time": {"type": "string", "description": "Arrival, local clock time at the destination airport, HH:MM 24 hours"},
                    "arrive_date": {"type": "string", "description": "Arrival date, YYYY-MM-DD; give it when it differs from the flight's date"},
                },
                "required": ["date", "origin", "dest"],
            },
        ),
        Tool(
            name="update_flight",
            description="Update mutable booking fields on a flight record. Immutable fields (date, origin, dest, status) cannot be changed.",
            inputSchema={
                "type": "object",
                "properties": {
                    "flight_id": {"type": "string", "description": "The flight record ID to update"},
                    "cost_type": {"type": "string"},
                    "trip_city": {"type": "string"},
                    "booked_class": {"type": "string"},
                    "confirmation_code": {"type": "string"},
                    "base_fare": {"type": "number"},
                    "extra_fees": {"type": "number"},
                    "total_paid": {"type": "number"},
                    "funding_source": {"type": "string"},
                    "flight_number": {"type": "string"},
                    "website": {"type": "string"},
                    "depart_time": {"type": "string", "description": "Departure, local clock time at the origin airport, HH:MM 24 hours"},
                    "arrive_time": {"type": "string", "description": "Arrival, local clock time at the destination airport, HH:MM 24 hours"},
                    "arrive_date": {"type": "string", "description": "Arrival date, YYYY-MM-DD; give it when it differs from the flight's date"},
                },
                "required": ["flight_id"],
            },
        ),
        Tool(
            name="cancel_flight",
            description="Cancel a flight reservation. Sets status to 'cancelled' with a timestamp. Idempotent — re-cancelling returns success. No hard deletes.",
            inputSchema={
                "type": "object",
                "properties": {
                    "flight_id": {"type": "string", "description": "The flight record ID to cancel"},
                },
                "required": ["flight_id"],
            },
        ),
    ] + _contract_tools()


def _contract_tools() -> list[Tool]:
    if contract is None:
        return []
    return [
        Tool(name=n, description=contract.NEW_TOOL_DESCRIPTIONS[n],
             inputSchema=json.loads(json.dumps(contract.NEW_TOOL_SCHEMAS[n])))
        for n in contract.NEW_TOOL_NAMES
    ]


# ---------------------------------------------------------------------------
# Capabilities (caps.json), annotations, x-io-minted, policy table (DVP-TSK-889)
# ---------------------------------------------------------------------------

WRITE_TOOLS = ("create_flight", "update_flight", "cancel_flight")
if contract is not None:
    WRITE_TOOLS = WRITE_TOOLS + contract.NEW_WRITE_TOOLS

_ANNOTATIONS = {
    "search_flights": dict(readOnlyHint=True, destructiveHint=False, idempotentHint=True, openWorldHint=False),
    "get_flight": dict(readOnlyHint=True, destructiveHint=False, idempotentHint=True, openWorldHint=False),
    "create_flight": dict(readOnlyHint=False, destructiveHint=False, idempotentHint=False, openWorldHint=False),
    "update_flight": dict(readOnlyHint=False, destructiveHint=False, idempotentHint=True, openWorldHint=False),
    "cancel_flight": dict(readOnlyHint=False, destructiveHint=True, idempotentHint=True, openWorldHint=False),
}

if contract is not None:
    _ANNOTATIONS.update({n: dict(a) for n, a in contract.NEW_TOOL_ANNOTATIONS.items()})

# JSON Pointers into the tool result (the {"success","result"} envelope) minted server-side.
_X_IO_MINTED = {"create_flight": ["/result/flight_id", "/result/created_at"]}

# Per-tool authorisation: read tools need any valid principal, write tools need
# the internal key or a Cognito group in TRAVEL_WRITE_GROUPS.
POLICY_TABLE = {
    name: {"access": "write" if name in WRITE_TOOLS else "read"} for name in _ANNOTATIONS
}


def _schema_hash(schema: Dict[str, Any]) -> str:
    return hashlib.sha256(
        json.dumps(schema, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()


def _tool_specs() -> list[Tool]:
    tools = []
    for t in _base_tools():
        meta = {}
        if t.name in _X_IO_MINTED:
            meta["x-io-minted"] = list(_X_IO_MINTED[t.name])
        if t.name in WRITE_TOOLS:
            schema = json.loads(json.dumps(t.inputSchema))
            schema["properties"]["dry_run"] = {
                "type": "boolean",
                "description": "Resolve and preview the call (ResolvedCall v1) without writing anything",
            }
            schema["properties"]["idempotency_key"] = {
                "type": "string",
                "description": "Idempotency key echoed in the resolved call and audit log (or send the Idempotency-Key header)",
            }
            t = t.model_copy(update={"inputSchema": schema})
        if t.name in _X_IO_MINTED:
            schema = json.loads(json.dumps(t.inputSchema))
            for ptr in _X_IO_MINTED[t.name]:
                schema["properties"][ptr.rsplit("/", 1)[-1]] = {
                    "type": "string", "x-io-minted": True,
                    "description": "Server-minted; read-only, ignored if supplied",
                }
            t = t.model_copy(update={"inputSchema": schema})
        tools.append(t.model_copy(update={
            "annotations": ToolAnnotations(**_ANNOTATIONS[t.name]),
            "meta": meta or None,
        }))
    return tools


_DRY_RUN_TOOLS: tuple = WRITE_TOOLS  # tools with server-side dry_run (DVP-TSK-900)


def build_caps() -> Dict[str, Any]:
    """The BUILD's capabilities document: the tool list and schemas, parity caps.schema 1.1.0 (ruling E2-R11).

    FLY-TSK-031-0A (A-14): a function of the code alone. It reads no setting, so every deployment of one build
    holds the same bytes (the committed caps.json IS this, rendered by scripts/emit_caps.py). What a deployment
    adds when it serves it (its surface, a timestamp) is served_caps()."""
    actions = []
    for t in _tool_specs():
        actions.append({
            "name": t.name,
            "title": t.name.replace("_", " ").title(),
            "inputSchema": t.inputSchema,
            "outputSchema": None,
            "annotations": dict(_ANNOTATIONS[t.name]),
            "requiresGovernanceHash": False,
            "via": "top-level",
            "dryRun": t.name in _DRY_RUN_TOOLS,
        })
    return {"schemaVersion": "1.1.0", "actions": actions}


def served_caps() -> Dict[str, Any]:
    """What /caps.json answers: the build's document unchanged, plus this deployment's surface and a timestamp."""
    return {**build_caps(), "surface": SURFACE_NAME, "generatedAt": _now_iso()}


def build_permission_manifest() -> Dict[str, Any]:
    """The BUILD's permission manifest: settings-free, like build_caps (A-14). Names the settings that
    supply the allow-list and the write groups; never their values."""
    return {
        "v": 1,
        "principals": {
            "internal-key": {"access": "all"},
            "cognito": {
                "default": "deny",
                "allow_list_env": "COGNITO_ALLOWED_SUBS",
                "applies_to": ["read", "write"],
                "write_groups_env": "TRAVEL_WRITE_GROUPS",
            },
        },
        "tools": {name: dict(rule) for name, rule in POLICY_TABLE.items()},
    }


def served_permission_manifest() -> Dict[str, Any]:
    """What /permission-manifest.json answers: the build's manifest plus this deployment's surface and write groups."""
    doc = build_permission_manifest()
    doc["principals"]["cognito"]["write_groups"] = list(TRAVEL_WRITE_GROUPS)
    return {**doc, "surface": SURFACE_NAME}


def _authorize(principal: Optional[Dict[str, Any]], tool: str) -> Optional[str]:
    """Return None if allowed, else a refusal message."""
    rule = POLICY_TABLE.get(tool)
    if rule is None or principal is None:
        return "No principal or unknown tool"
    if principal.get("kind") == "internal-key":
        return None
    if not principal.get("allowed"):
        return "principal is not in the COGNITO_ALLOWED_SUBS allow-list"
    if principal.get("kind") == "internal-role":
        # INF GUARD (FLY-TSK-032-0B, A-30; rests on ND-27 of DOC-737372B246E9, which io has not accepted). Behind the
        # internal door a write needs an acting person and NO group; only its presence is tested, never its value.
        # To drop the rule if io rules otherwise: delete the two lines of the `if rule[...]` test below (the `return None`
        # that follows stays, so TRAVEL_WRITE_GROUPS still never applies here).
        if rule["access"] == "write" and not principal.get("acting_principal"):
            return f"{tool} behind the internal door needs an acting_principal on the event"
        return None  # TRAVEL_WRITE_GROUPS applies to signed-in principals only (A-31)
    if rule["access"] == "write" and TRAVEL_WRITE_GROUPS and not (
        set(principal.get("groups") or []) & set(TRAVEL_WRITE_GROUPS)
    ):
        return f"{tool} requires membership of one of: {', '.join(TRAVEL_WRITE_GROUPS)}"
    return None


@app.list_tools()
async def list_tools() -> list[Tool]:
    return _tool_specs()


@app.call_tool()
async def call_tool(name: str, arguments: dict) -> list[TextContent]:
    handler = _TOOL_HANDLERS.get(name)
    if handler is None:
        return _error("unknown_tool", f"Unknown tool: {name}")
    principal = _PRINCIPAL.get()
    denied = _authorize(principal, name)
    audit = {
        "audit": "travel_tool_call", "tool": name,
        "principal": (principal or {}).get("id"), "principal_kind": (principal or {}).get("kind"),
        "idempotency_key": _IDEMPOTENCY_KEY.get() or None,
        "allowed": denied is None, "ts": _now_iso(),
    }
    if (principal or {}).get("kind") == "internal-role":  # who acted, for the tools that store no person (A-31)
        audit.update({"invoker_role": principal.get("role"), "acting_principal": principal.get("acting_principal") or None,
                      "session": _ACTING_SESSION.get() or None})
    logger.info(json.dumps(audit))
    if denied:
        return _error("forbidden", denied, status=403)
    try:
        return await handler(arguments or {})
    except Exception as exc:
        logger.exception(f"Tool {name} failed")
        return _error("internal_error", str(exc), status=500, retryable=True)


# ---------------------------------------------------------------------------
# Lambda handler + ASGI adapter
# ---------------------------------------------------------------------------

_http_session_manager = None


def _get_http_session_manager():
    global _http_session_manager
    if _http_session_manager is None:
        from mcp.server.streamable_http_manager import StreamableHTTPSessionManager
        _http_session_manager = StreamableHTTPSessionManager(
            app=app, json_response=True, stateless=True,
        )
    return _http_session_manager


def _json_response(doc: Dict[str, Any]) -> Dict[str, Any]:
    return {
        "statusCode": 200,
        "headers": {"content-type": "application/json"},
        "body": json.dumps(doc),
        "isBase64Encoded": False,
    }


async def _handle_lambda_event(event: Dict[str, Any]) -> Dict[str, Any]:
    try:
        return await _handle_lambda_event_inner(event)
    finally:
        _PRINCIPAL.reset()
        _IDEMPOTENCY_KEY.reset()
        _ACTING_SESSION.reset()


async def _handle_lambda_event_inner(event: Dict[str, Any]) -> Dict[str, Any]:
    req_ctx = event.get("requestContext", {}).get("http", {})
    method = req_ctx.get("method", event.get("httpMethod", "POST")).upper()
    path = req_ctx.get("path", event.get("rawPath", "/"))

    # Strip stage prefix if present
    if path.startswith("/default"):
        path = path[len("/default"):]
    if not path:
        path = "/"

    if method == "OPTIONS":  # CORS preflight, no auth (DVP-TSK-903)
        return {"statusCode": 204, "headers": {}, "body": "", "isBase64Encoded": False}

    # The edge (io_kit_mcp_edge) has already validated the bearer and handed over the principal.
    # Anything without it never reaches a tool (defence in depth).
    ctx = event.get("io_kit_mcp") or {}
    edge_principal = ctx.get("principal")
    internal_door = _DIRECT_ADMITTED.get() is True and ctx.get("pool") == "internal-door"
    if not isinstance(edge_principal, dict) or not edge_principal.get("sub"):
        return {
            "statusCode": 401,
            "headers": {"content-type": "application/json"},
            "body": json.dumps({"error": "unauthorized"}),
            "isBase64Encoded": False,
        }
    principal = _principal_from_claims({
        "sub": edge_principal.get("sub"),
        "cognito:groups": edge_principal.get("groups") or [],
        "_pool": ctx.get("pool") or "iograph",
    })
    if internal_door:  # admitted by door.admit as the named role; not a Cognito sub
        # the two keys are read ONLY here, from the block door.direct_to_http built; an HTTP event never gets here
        person = edge_principal.get("acting_principal") or ""
        principal = {"kind": "internal-role", "id": person or edge_principal["sub"], "role": edge_principal["sub"],
                     "sub": edge_principal["sub"], "acting_principal": person, "groups": [], "allowed": True,
                     "pool": "internal-door"}
        _ACTING_SESSION.set(edge_principal.get("session") or "")
    if not principal.get("allowed"):
        return {
            "statusCode": 403,
            "headers": {"content-type": "application/json"},
            "body": json.dumps({"error": "forbidden", "error_description": "principal is not in the allow-list"}),
            "isBase64Encoded": False,
        }
    _PRINCIPAL.set(principal)
    _hdrs = {k.lower(): v for k, v in (event.get("headers") or {}).items()}
    _IDEMPOTENCY_KEY.set(_hdrs.get("idempotency-key", ""))
    if path == "/caps.json" and method == "GET":
        return _json_response(served_caps())
    if path == "/permission-manifest.json" and method == "GET":
        return _json_response(served_permission_manifest())

    # Build ASGI scope
    raw_headers = event.get("headers") or {}
    asgi_headers = [(k.lower().encode(), v.encode()) for k, v in raw_headers.items()]

    body_raw = event.get("body") or ""
    if event.get("isBase64Encoded"):
        body_bytes = b64.b64decode(body_raw)
    else:
        body_bytes = body_raw.encode("utf-8") if isinstance(body_raw, str) else body_raw

    scope = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": method,
        "path": path,
        "raw_path": event.get("rawPath", path).encode(),
        "query_string": event.get("rawQueryString", "").encode(),
        "root_path": "",
        "scheme": "https",
        "server": ("lambda", 443),
        "headers": asgi_headers,
    }

    body_consumed = False

    async def receive():
        nonlocal body_consumed
        if not body_consumed:
            body_consumed = True
            return {"type": "http.request", "body": body_bytes, "more_body": False}
        await anyio.sleep_forever()

    resp_status = 200
    resp_headers: Dict[str, str] = {}
    resp_body = b""

    async def send(message):
        nonlocal resp_status, resp_headers, resp_body
        if message["type"] == "http.response.start":
            resp_status = int(message["status"])
            for k, v in message.get("headers", []):
                resp_headers[k.decode()] = v.decode()
        elif message["type"] == "http.response.body":
            resp_body += message.get("body", b"")

    manager = _get_http_session_manager()
    async with anyio.create_task_group() as tg:
        manager._task_group = tg
        manager._has_started = True
        await manager.handle_request(scope, receive, send)
        tg.cancel_scope.cancel()

    return {
        "statusCode": resp_status,
        "headers": resp_headers,
        "body": resp_body.decode("utf-8", errors="replace"),
        "isBase64Encoded": False,
    }


def _edge_inner(event: Dict[str, Any], context: Any = None) -> Dict[str, Any]:
    return asyncio.run(_handle_lambda_event(event))


def lambda_handler(event: Dict[str, Any], context: Any) -> Dict[str, Any]:
    logging.basicConfig(level=logging.INFO, stream=sys.stderr)
    if MCP_TRANSPORT != "streamable_http":
        return {
            "statusCode": 400,
            "headers": {"content-type": "application/json"},
            "body": json.dumps({"error": "Requires MCP_TRANSPORT=streamable_http"}),
            "isBase64Encoded": False,
        }
    try:  # A-4: the other door's events are refused in both modes
        shape = _door.admit(event, DOOR_MODE, INTERNAL_INVOKER_ROLE, INTERNAL_DEPLOY_ROLE)
    except (_door.NonHttpEventRefused, _door.HttpEventRefused, _door.InvokerRefused) as exc:
        return _door.refusal(exc)
    if shape == "health":  # LD-39: one read-only liveness answer; touches no tool, table or network
        return _door.health(event, SURFACE_NAME)
    if shape == "direct":  # the named role, either door, straight to the tools (no bearer; IAM is the gate)
        _DIRECT_ADMITTED.set(True)
        try:
            return _edge_inner(_door.direct_to_http(event, INTERNAL_INVOKER_ROLE, INTERNAL_DEPLOY_ROLE), context)
        finally:
            _DIRECT_ADMITTED.reset()
    if _records_routes.is_records_path(event):  # FLY-TSK-083: read-only records routes, human-door token only, never a tool
        return _with_cors(event, _records_routes.handle(event))
    door = _enceladus_door(event)
    if door is not None:  # Enceladus-pool internal door: validated by validate_bearer, then straight to the tools
        event.setdefault("io_kit_mcp", {}).update(
            {"principal": door.principal, "token_use": door.token_use, "pool": "enceladus"})
        return _with_cors(event, _edge_inner(event, context))
    return _with_cors(event, _get_edge()(event, context))


def _with_cors(event: Dict[str, Any], resp: Dict[str, Any]) -> Dict[str, Any]:
    """Echo ACAO only for allow-listed browser origins (CORS_ORIGINS).

    The only source of CORS headers, preflight included: the Function URL carries no CORS config (FLY-ISS-005),
    since a second source doubles access-control-allow-origin and browsers reject the response."""
    origin = ({k.lower(): v for k, v in (event.get("headers") or {}).items()}).get("origin", "")
    if origin and origin in _cors_origins() and isinstance(resp, dict):
        hdrs = dict(resp.get("headers") or {})
        hdrs.update({
            "Access-Control-Allow-Origin": origin,
            "Access-Control-Allow-Methods": "POST, GET, OPTIONS",
            "Access-Control-Allow-Headers": "Content-Type, Authorization, Accept, Mcp-Session-Id, Mcp-Protocol-Version, Idempotency-Key",
            "Access-Control-Expose-Headers": "Mcp-Session-Id",
            "Access-Control-Max-Age": "3600",
            "Vary": "Origin",
        })
        resp = {**resp, "headers": hdrs}
    return resp
