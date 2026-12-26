"""FLY-TSK-103: think's actions page calls travel's tools with a token issued to think's own sign-in client.

The setting under test is the committed one (deploy/settings.env, through conftest). The client says which app the token was
issued to; who may call is still the function's allow-list."""
import time

import jwt
import pytest

pytest.importorskip("io_kit_mcp_edge")
from test_e2e_lambda_handler import env, lf, payload, rpc  # noqa: E402,F401
from test_mcp_edge_adoption import IOG_CLIENT, IOG_ISS, KID, _hdr, edge  # noqa: E402,F401

THINK_CLIENT = "2mvnpft2mhqa2rjer8179bca8c"
ARGS = {"flight_id": "abc"}


def _tok(priv, use, client=THINK_CLIENT, sub="io-owner"):
    now = int(time.time())
    return jwt.encode({"sub": sub, "iss": IOG_ISS, "token_use": use, "aud" if use == "id" else "client_id": client,
                       "iat": now, "exp": now + 600}, priv, algorithm="RS256", headers={"kid": KID})


@pytest.mark.parametrize("use", ["id", "access"])  # think sends the ID token
def test_a_think_token_reaches_the_tools(edge, use):  # noqa: F811
    out = payload(rpc(_tok(edge, use), "get_flight", ARGS))
    assert out["success"] is True and out["result"]["flight_id"] == "abc"


@pytest.mark.parametrize("use", ["id", "access"])
def test_any_other_client_is_refused(edge, use):  # noqa: F811
    r = rpc(_tok(edge, use, client="someone-else"), "get_flight", ARGS)
    assert r["statusCode"] == 401 and "not issued for this client" in _hdr(r, "www-authenticate")


@pytest.mark.parametrize("use", ["id", "access"])
def test_a_person_off_the_allow_list_is_refused_through_think_too(edge, use):  # noqa: F811
    assert rpc(_tok(edge, use, sub="coach9"), "get_flight", ARGS)["statusCode"] == 403


def test_the_accepted_clients_are_exactly_these_two(edge):  # noqa: F811
    cfg = lf._edge_config()
    assert {cfg.client_id, *(cfg.client_ids or [])} == {IOG_CLIENT, THINK_CLIENT}
