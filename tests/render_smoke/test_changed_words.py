# -*- coding: utf-8 -*-
"""A correction drawn as what it changed (web/components/changed_words.py): the two readings side by side with
the words that differ marked, on a test page in a NiceGUI User simulation. The texts are made up."""
from __future__ import annotations

import re

import pytest
from nicegui import ui

from tests.render_smoke.test_community_share_form import _go
from tests.render_smoke.test_shelf_pick_discovery_comment_hosts import _all, _by_testid, _open, _until, served  # noqa: F401

TEXTS = {
    'one': ('שלום רב <לך>\nוברכה', 'שלום רב <לכם>\nוברכה'),
    'anew': ('א ב ג ד', 'ה ו ז ד'),
    'lines': ('א ב\nג', 'א\nב ג'),
}


@ui.page('/_test/changed/{which}')
def _page(which: str):
    from web.components.changed_words import draw_changes
    draw_changes(*TEXTS[which])


def _whole(user):
    [sides] = [e for e in _all(user) if isinstance(e, ui.html) and 'cw-sides' in e.classes]
    return sides


def _marks(user):
    return re.findall('<span class="(cw-was|cw-now)">(.*?)</span>', _whole(user).content)


def _view(user):
    [view] = [e for e in _all(user) if isinstance(e, ui.toggle)]
    return view


def test_side_by_side_marks_the_words_and_the_marks_can_be_taken_off(served):  # noqa: F811
    async def steps(user):
        await _open(user, '/_test/changed/one')
        assert await _until(lambda: _by_testid(user, 'cw-pale'))
        [tick] = _by_testid(user, 'cw-pale')
        assert _view(user).value == 'marked' and not tick.visible and not _whole(user).visible
        _view(user).set_value('both')
        assert await _until(lambda: _whole(user).visible and tick.visible)
        assert _marks(user) == [('cw-was', '&lt;לך&gt;'), ('cw-now', '&lt;לכם&gt;')], 'marked, and escaped'
        assert tick.value and 'is-unmarked' not in _whole(user).classes
        tick.set_value(False)
        assert 'is-unmarked' in _whole(user).classes
        tick.set_value(True)
        assert 'is-unmarked' not in _whole(user).classes
    _go(steps)


@pytest.mark.parametrize('which,ticks', [('anew', 1), ('lines', 0)])
def test_a_page_read_anew_opens_side_by_side_without_marks(served, which, ticks):  # noqa: F811
    """Marks on almost every word would cover it; where only the line breaks moved there is nothing to mark."""
    async def steps(user):
        await _open(user, f'/_test/changed/{which}')
        assert await _until(lambda: _view(user).value == 'both' and _whole(user).visible)
        assert [t.value for t in _by_testid(user, 'cw-pale')] == [False] * ticks
        assert ('is-unmarked' in _whole(user).classes) == bool(ticks) == bool(_marks(user))
    _go(steps)


def test_taking_the_marks_off_is_drawn_by_the_stylesheet():
    """The class the tick sets does something: the marks' ground and line go."""
    css = open('web/static/common.css', encoding='utf-8').read()
    assert re.search(r'\.is-unmarked \.cw-was, \.is-unmarked \.cw-now \{ background: none; box-shadow: none; \}', css)
