# -*- coding: utf-8 -*-
"""The ``<html>`` tag of NiceGUI's page template says the page's own language (web/site_head.py).

``web/framework_patches.py::_patch_html_lang_attribute`` rewrites the installed template at
start. Until 2026-12 it wrote ``lang="he"`` for every page; production's template was patched in
place by an earlier boot, so the current patch moves that tag on too, and rendering it gives the
language and direction ``page_meta`` recorded on the request.
"""
from __future__ import annotations

from types import SimpleNamespace

import pytest
from jinja2 import Environment

import web.framework_patches as fp
from web import site_head


def _template(tmp_path, tag):
    folder = tmp_path / 'nicegui'
    (folder / 'templates').mkdir(parents=True)
    page = folder / 'templates' / 'index.html'
    page.write_text(f'<!doctype html>\n{tag}\n  <head>\n', encoding='utf-8')
    return folder, page


@pytest.mark.parametrize('tag', [fp._UPSTREAM_HTML_TAG, fp._OLD_PATCHED_HTML_TAG, fp._PATCHED_HTML_TAG])
def test_every_known_tag_becomes_the_current_one(tmp_path, monkeypatch, tag):
    folder, page = _template(tmp_path, tag)
    monkeypatch.setattr(fp, '_nicegui', SimpleNamespace(__file__=str(folder / '__init__.py')))
    fp._patch_html_lang_attribute()
    fp._patch_html_lang_attribute()   # idempotent
    text = page.read_text(encoding='utf-8')
    assert text.count(fp._PATCHED_HTML_TAG) == 1
    assert fp._OLD_PATCHED_HTML_TAG not in text and fp._UPSTREAM_HTML_TAG not in text


def _render(state):
    return Environment().from_string(fp._PATCHED_HTML_TAG).render(
        html_lang=None, request=SimpleNamespace(state=state))


def test_the_tag_says_what_the_request_recorded():
    assert f'{site_head.HTML_LANG_ATTR}' in fp._PATCHED_HTML_TAG and site_head.HTML_DIR_ATTR in fp._PATCHED_HTML_TAG
    state = SimpleNamespace()
    request = SimpleNamespace(state=state)
    token = site_head.request_contextvar.set(request)
    try:
        site_head.set_document_language('en')
        assert _render(state) == '<html lang="en" dir="ltr">'
        site_head.set_document_language('he')
        assert _render(state) == '<html lang="he" dir="rtl">'
        site_head.set_document_language('<script>')   # anything else is the default language
        assert _render(state) == '<html lang="he" dir="rtl">'
    finally:
        site_head.request_contextvar.reset(token)


def test_a_request_that_recorded_nothing_keeps_the_old_tag():
    from starlette.datastructures import State
    assert _render(State()) == '<html lang="he">'


def test_a_configured_language_still_wins():
    rendered = Environment().from_string(fp._PATCHED_HTML_TAG).render(
        html_lang='de', request=SimpleNamespace(state=SimpleNamespace(genizah_html_lang='en')))
    assert rendered == '<html lang="de">'
