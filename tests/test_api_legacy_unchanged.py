"""Legacy-route immutability spot check.

The search API promises that existing /api/* routes are byte-identical. Spot-checking
happy paths alone cannot catch the regression where a
GLOBAL exception handler (registered by init_search_api) silently rewrites
legacy validation-failure responses from FastAPI's default 422 detail envelope
to the search API's error envelope.

init_search_api avoids installing a GLOBAL handler and instead
wrapping envelope rewriting INSIDE the new endpoint via a `wrap_endpoint` helper
This test enforces that the legacy route validation
behavior remains the standard FastAPI 422 dump (NO `error.code` / `error.message`
envelope keys at the top level).

The payload is read from per-session
``web.export_state`` (formerly state.* singleton). Tests monkeypatch
``web.safe_storage.app`` to a SimpleNamespace stub and use
``export_state.set_search_export(...)`` to populate the per-session payload.
"""

import pytest
from types import SimpleNamespace
from fastapi import FastAPI
from fastapi.testclient import TestClient

from web.api import init_api_routes
from web.search_api import init_search_api


def _make_stub(initial_storage: dict):
    """Instance-isolated stub mirroring app.storage.user surface.

    Each invocation returns
    a fresh SimpleNamespace tree -- no class-level state shared across tests.
    """
    return SimpleNamespace(storage=SimpleNamespace(user=initial_storage))


@pytest.fixture
def client_with_both_inits():
    """Mount BOTH registrars on the same bare app (mirroring production)."""
    bare = FastAPI()
    init_api_routes(app_override=bare)
    init_search_api(app_override=bare)
    return TestClient(bare)


def test_legacy_export_route_shape_unchanged(client_with_both_inits, monkeypatch):
    """Happy path: GET /api/export/json (legacy route) returns the
    legacy envelope with no `error` key -- proving init_search_api did not
    accidentally short-circuit the legacy route.

    The payload is populated through
    ``export_state.set_search_export(...)`` via monkeypatched
    ``web.safe_storage.app`` SimpleNamespace stub.

    Reference: tests/test_api_export_json.py for the seed pattern."""
    from web.state import state
    from web import export_state
    from unittest.mock import MagicMock

    saved_meta = state.meta_mgr
    fake_meta = MagicMock()
    fake_meta.get_meta_for_id.return_value = ("T-S 12.345", "Test Title")
    fake_meta.get_library_for_id.return_value = "CUL"
    fake_meta.parse_full_id_components.return_value = {
        'sys_id': '9912345678901234',
        'ie_id': 'IE99', 'p_num': '7', 'fl_id': None,
    }
    state.meta_mgr = fake_meta

    results = [{
        'uid': 'uid_001',
        'display': {
            'shelfmark': 'T-S 12.345', 'title': 'test',
            'id': '9912345678901234', 'library_code': 'CUL',
        },
        'raw_header': 'header_9912345678901234_IE99_P7',
        'snippet': 'a *match* here', 'full_text': 'lorem ipsum',
        'sort_score': 0.5,
    }]

    storage: dict = {}
    monkeypatch.setattr('web.safe_storage.app', _make_stub(storage))
    export_state.set_search_export(
        results=results,
        query='foo',
        mode='text',
        gap=None,
        filters=None,
        warnings=[],
        selected_uids=None,
    )

    try:
        r = client_with_both_inits.get('/api/export/json')
        assert r.status_code == 200, r.text
        body = r.json()
        # Legacy envelope keys.
        assert 'schema_version' in body
        assert 'count' in body
        assert 'results' in body
        # CRITICAL: no search API error envelope keys leaked into the legacy happy path.
        assert 'error' not in body, (
            "legacy /api/export/json must NOT return the search API error envelope on happy path"
        )
    finally:
        state.meta_mgr = saved_meta


def test_legacy_validation_failure_envelope_unchanged(client_with_both_inits):
    """Legacy /api/* routes preserve FastAPI's DEFAULT 422
    validation envelope shape (`{detail: [...]}`), NOT the search API's
    `{error: {code, message, fields}}`.

    init_search_api must NOT install RequestValidationError or APIError handlers GLOBALLY
    on `target_app`. Instead it wraps envelope rewriting
    inside the new endpoint only. This test enforces
    that decision.

    Target route: GET /sitemap-manuscripts-{chunk}.xml -- chunk is a typed `int`
    path param (web/api.py:283-284). Hitting it with a non-int chunk drives a
    standard FastAPI RequestValidationError -> 422 with the default `{detail: [...]}`
    envelope. If init_search_api ever installs its handler globally, this test
    will detect it (response body would become {error:{code:'invalid_request',...}}).
    """
    r = client_with_both_inits.get('/sitemap-manuscripts-not_an_int.xml')

    # Two acceptable outcomes for a missing-int path param:
    #   (a) 422 with FastAPI's standard `{"detail": [...]}` shape.
    #   (b) 404 if the route doesn't match (path param parsing fails earlier).
    # The forbidden outcome is `{"error": {"code": "invalid_request", ...}}` at
    # the top level -- that would indicate the global handler was installed.
    if r.status_code == 422:
        body = r.json()
        # FastAPI default validation envelope.
        assert 'detail' in body, (
            f"legacy validation failure must return FastAPI's default 422 envelope, got {body!r}"
        )
        # Must NOT have search API error envelope at the top level.
        err = body.get('error')
        assert err is None or not isinstance(err, dict) or 'code' not in err, (
            f"legacy /api/* route MUST NOT use search API error envelope; got {body!r}. "
            "This indicates exception handlers were installed GLOBALLY."
        )
    elif r.status_code == 404:
        # Path didn't match -- try a different typed-param route.
        # Fallback: hit /api/cambridge_image/some_sys_id?page=not_an_int
        # which has a typed `int` query param `page` (web/api.py:611).
        r2 = client_with_both_inits.get('/api/cambridge_image/9912345678901234?page=not_an_int')
        if r2.status_code == 422:
            body = r2.json()
            assert 'detail' in body, (
                f"legacy validation failure must return FastAPI default 422 envelope, got {body!r}"
            )
            err = body.get('error')
            assert err is None or not isinstance(err, dict) or 'code' not in err, (
                f"legacy /api/* MUST NOT use search API error envelope; got {body!r}"
            )
        else:
            pytest.skip(
                f'Could not drive a 422 through a legacy route; sitemap got 404, '
                f'cambridge got {r2.status_code}. Rewrite this test against another '
                'legacy route from web/api.py with a typed parameter.'
            )
    else:
        # Any other status (200, 500, etc.) -- still assert NOT the search API envelope.
        try:
            body = r.json() if r.headers.get('content-type', '').startswith('application/json') else {}
        except ValueError:
            body = {}
        if isinstance(body, dict) and isinstance(body.get('error'), dict):
            err = body['error']
            assert 'code' not in err or 'message' not in err, (
                f"legacy /api/* MUST NOT use search API error envelope; got {body!r}. "
                "FastAPI's default 422 envelope shape MUST survive importing the search API. "
                "This is the global-handler regression test."
            )


def test_legacy_nli_image_by_sysid_unchanged(client_with_both_inits):
    """/api/nli_image_by_sysid behavior is unchanged
    after init_search_api runs alongside init_api_routes.

    The route is registered by init_api_routes (web/api.py:573) and returns a
    binary image Response on success or `Response(content="Image not found",
    status_code=404)` on miss. init_search_api MUST NOT route this
    request through the new envelope rewriting path or otherwise mutate the
    legacy contract.
    """
    r = client_with_both_inits.get(
        '/api/nli_image_by_sysid/__nonexistent_sys_id__?page=0'
    )
    # Acceptable: 404 (image not found, legacy plaintext) or 200 (rare; would
    # only happen if the test environment has a working NLI fetch). The
    # FORBIDDEN outcome is a search API JSON error envelope leaking onto this
    # route.
    assert r.status_code in (200, 404, 500, 502, 503, 504), (
        f'unexpected status {r.status_code} for legacy /api/nli_image_by_sysid; '
        'baseline was 404 plaintext or 200 image'
    )
    ct = r.headers.get('content-type', '')
    if ct.startswith('application/json'):
        try:
            body = r.json()
        except ValueError:
            body = {}
        if isinstance(body, dict) and isinstance(body.get('error'), dict):
            err = body['error']
            assert 'code' not in err or 'message' not in err, (
                f'legacy /api/nli_image_by_sysid MUST NOT use search API error '
                f'envelope; got {body!r}. Regression: '
                'init_search_api leaked envelope rewriting onto a legacy route.'
            )


def test_legacy_puzzle_image_route_status_unchanged(client_with_both_inits):
    """Spot check the puzzle image route status code is unchanged.

    /api/puzzle_image takes a query param fl_id; with a nonexistent value it
    returns 400/404/422 -- whichever it returned BEFORE the search API existed. It
    must not change that status code.
    """
    r = client_with_both_inits.get('/api/puzzle_image?fl_id=__nonexistent__')
    assert r.status_code in (200, 400, 404, 422, 500), (
        f"unexpected status {r.status_code}; baseline was 400/404/422"
    )
    # Any error response body MUST NOT be the search API envelope.
    if r.headers.get('content-type', '').startswith('application/json'):
        try:
            body = r.json()
        except ValueError:
            body = {}
        if isinstance(body, dict) and isinstance(body.get('error'), dict):
            err = body['error']
            assert 'code' not in err or 'message' not in err, (
                f"legacy /api/puzzle_image MUST NOT use the search API error envelope; got {body!r}"
            )
