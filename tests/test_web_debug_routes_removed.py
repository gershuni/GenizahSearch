# -*- coding: utf-8 -*-
"""The two diagnostic routes `/api/oxford_debug` and `/api/browse_debug/{sys_id}` are gone.

They answered anyone with internal mapping counts and catalogue rows, and nothing in the
repository called them (code, tests, desktop, static JavaScript: grep 2026-12-05).
"""
from __future__ import annotations

from fastapi import FastAPI
from fastapi.testclient import TestClient

from web.api import init_api_routes


def _app():
    bare = FastAPI()
    init_api_routes(app_override=bare)
    return bare


def test_no_debug_route_is_registered():
    paths = [getattr(r, 'path', '') for r in _app().routes]
    assert '/api/puzzle_image' in paths          # the registrar ran
    assert not [p for p in paths if 'debug' in p.lower()], paths


def test_the_debug_addresses_answer_not_found():
    client = TestClient(_app())
    assert client.get('/api/oxford_debug').status_code == 404
    assert client.get('/api/browse_debug/990012345670205171').status_code == 404
