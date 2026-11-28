# -*- coding: utf-8 -*-
"""Render-smoke: Browse opens a loosely written shelfmark (AI traffic PR 3b).

``/browse?shelfmark=L-G Bible 7.37`` found nothing, as did the agent's other spellings of
`L-G Bib.VII.37`. The page's lookup is ``GenizahService.search_by_shelfmark``, which now asks
the alias step (``web/services.py::resolve_shelfmark``) before it keeps suggestions. Here the
real ``/browse`` page runs over the real lookup and a small catalogue
(tests/test_shelfmark_alias_wiring.py's ``ROWS``); only the page store is a stub, recording
which manuscript Browse opened.
"""
from __future__ import annotations

from unittest.mock import AsyncMock, MagicMock, patch
from urllib.parse import quote

import pytest

import shared.shelfmark_bridge as bridge
from tests import record_page_fixture as fx
from tests.render_smoke.test_browse_button_icons_render_smoke import _run_home_smoke, _wait_until
from tests.test_shelfmark_alias import LOGGED_ALIAS_SPELLINGS
from tests.test_shelfmark_alias_wiring import NEAR, ROWS
from web.pages import browse
from web.services import BrowsePage, GenizahService
from web.state import state


def _opened(shelfmark):
    """The manuscripts Browse asked for, in order, after opening ``/browse?shelfmark=``."""
    asked = []

    def page(sys_id, p_num=None, direction=0, volume_ie=None, **_kw):
        asked.append(sys_id)
        row = state.meta_mgr.csv_bank[sys_id]
        return BrowsePage(uid='', p_num=1, text='', full_header='', total_pages=1, current_idx=1,
                          sys_id=sys_id, shelfmark=row['shelfmark'], library_code='CUL')

    service = MagicMock()
    service.is_ready.return_value = True
    service.search_by_shelfmark.side_effect = GenizahService().search_by_shelfmark
    service.get_browse_page.side_effect = page
    service.get_browse_page_by_fl.return_value = None
    crossref = MagicMock()
    crossref.is_available.return_value = False

    async def driver(user):
        await user.open('/browse?shelfmark=' + quote(shelfmark, safe=''))
        await _wait_until(lambda: asked)

    with patch.object(state, 'meta_mgr', fx.manager(ROWS)), patch.object(state, 'searcher', fx.searcher()), \
            patch.object(bridge, 'lookup_cudl', lambda text: None), \
            patch.object(browse, 'get_service', return_value=service), \
            patch('web.components.image_resolution.resolve_external_images',
                  return_value={'cambridge_images': [], 'external_provider': '', 'cambridge_alignment': None}), \
            patch('shared.nli_crossref_service.get_nli_crossref_service', return_value=crossref), \
            patch('web.page_count.manuscript_image_count', return_value=1), \
            patch.object(browse, 'load_connected_fragments_into', AsyncMock()), \
            patch.object(browse.GlobalAuthState, 'is_logged_in', return_value=False):
        _run_home_smoke(driver, lang='en')
    return asked


@pytest.mark.parametrize('spelling', LOGGED_ALIAS_SPELLINGS)
def test_browse_opens_each_logged_spelling(spelling):
    assert _opened(spelling)[:1] == [fx.SYS]


def test_a_lone_suggestion_still_opens_as_before():
    """`L-G Bible 7.3` names no record by the alias: Browse opens its lone similar shelfmark,
    as it always has."""
    assert _opened('L-G Bible 7.3')[:1] == [NEAR]
