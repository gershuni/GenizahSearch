# -*- coding: utf-8 -*-
"""Render-smoke: the scale of the images in the Joins Lab: the lab's own image and Compare's two each have
their Measure button, their row and an image the script finds; Compare is a pair with its switches, "Extend the lines" among them where there is a file of the lines; and none
of it is there while ``IMAGE_SCALE_ENABLED`` is off. What the browser does with them:
``tests/test_image_scale_pair_browser.py``.
"""
from __future__ import annotations

import asyncio
from types import SimpleNamespace
from unittest.mock import patch

import pytest
from nicegui import ElementFilter, ui

from shared.image_scale import PhotoSize
from tests.render_smoke.test_joins_lab_render_smoke import _click_element, _load_anchor_and_search, _result_images
from web.components import anchor_viewer, image_scale, line_guides
from web.services import get_service

_UPDATE = anchor_viewer.AnchorViewer.update_content     # the fixture puts a stand-in for it
_IMAGE = {'has_image': True, 'img_url': '/api/page_image/1', 'active_source': 'nli'}


def _page(_service, sys_id, p_num=None, **kwargs):
    return SimpleNamespace(
        sys_id=sys_id, p_num=p_num or 1, total_pages=2, current_idx=1, text='שורה', shelfmark='T-S 1.1', title='', library_name='',
        library_code='CUL', is_oxford=False, volume_ie=None, volume_suffix=1, volumes=[], fl_id=None, metadata_only=False,
        cambridge_images=[], external_provider='', cambridge_alignment=None)


def _drawn(user) -> dict:
    with user._client:
        elements = list(ElementFilter())
    html = [e.content for e in elements if isinstance(e, ui.html)]
    return {
        'measure': [e.props.get('aria-label') for e in elements if e.props.get('data-action') == 'measure'],
        'rows': sum('class="image-scale-row' in text for text in html),
        'strips': sum('class="image-scale-pair' in text for text in html),
        'pairs': sum(image_scale.PAIR_ATTR in e.props for e in elements),
        'same': [e.props.get('aria-label') for e in elements if e.props.get('data-scale-do') == 'same'],
        'guides': (sum('data-scale-do="guides"' in text for text in html),
                   [e.props.get('aria-label') for e in elements if e.props.get('data-scale-do') == 'guides']),
        'images': [text for text in html if 'zoomable-image' in text],
        'server zoom': sum(any(l.type == 'click' and l.handler for l in e._event_listeners.values())
                           for e in elements if e.props.get('aria-label') in ('Zoom in', 'Zoom out')),
    }


def _run(runner, check, *, size=PhotoSize(200.0, 150.0)):
    asked, told = [], []

    def find(sys_id, p_num, total_pages, **kwargs):
        asked.append(sys_id)
        return size

    def send(_client, said):
        told.append((said['page'], said['size'], said['root']))

    async def driver(user):
        with patch.object(anchor_viewer.AnchorViewer, 'update_content', _UPDATE), \
                patch.object(type(get_service()), 'get_browse_page', _page), \
                patch.object(anchor_viewer, 'resolve_external_images', lambda sid: {}), \
                patch.object(anchor_viewer, 'resolve_image_url', lambda **kw: dict(_IMAGE)), \
                patch.object(image_scale, 'page_photo_size', side_effect=find), \
                patch.object(image_scale, '_send', side_effect=send):
            await user.open('/joins-lab')
            await _load_anchor_and_search(user)
            _click_element(user, _result_images(user)[0])
            await asyncio.sleep(0.3)
            with user._client:
                [compare] = [d for d in ElementFilter(kind=ui.dialog) if hasattr(d, '_on_show')]
                await compare._on_show()            # the browser's "show", which the simulation does not send
            await asyncio.sleep(0.3)
            check(_drawn(user), asked, told)

    runner(driver)


def test_each_image_has_its_own_tool_and_compare_is_a_pair(joins_lab_smoke_runner, monkeypatch):
    monkeypatch.setenv('IMAGE_SCALE_ENABLED', '1')

    def check(drawn, asked, told):
        assert drawn['measure'] == ['Measure'] * 3
        assert (drawn['rows'], drawn['strips'], drawn['pairs']) == (3, 1, 1)
        assert drawn['same'] == ['Same scale'], 'the phone\'s switch, in the head of Compare'
        assert drawn['server zoom'] == 0, 'the zoom is the browser\'s: a pair is zoomed there'
        named = [[(page, root, found) for page, found, root in told if f"'{root}'" in text] for text in drawn['images']]
        assert len({one[0][1] for one in named}) == 3, 'each viewer names its own image'
        for text, [(page, _root, found)] in zip(drawn['images'], named):
            assert found == {'w': 200.0, 'h': 150.0} and f'data-scale-page="{page}"' in text

    _run(joins_lab_smoke_runner, check)


def test_nothing_of_it_while_the_switch_is_off(joins_lab_smoke_runner, monkeypatch):
    monkeypatch.delenv('IMAGE_SCALE_ENABLED', raising=False)

    def check(drawn, asked, told):
        assert (drawn['measure'], drawn['rows'], drawn['strips'], drawn['pairs'], drawn['same']) == ([], 0, 0, 0, [])
        assert (asked, told) == ([], [])
        assert len(drawn['images']) == 3 and not any('data-scale' in text for text in drawn['images'])
        assert drawn['server zoom'] == 6

    _run(joins_lab_smoke_runner, check)


@pytest.mark.parametrize('on', [True, False])
def test_the_script_is_in_the_labs_head_only_while_it_is_on(joins_lab_smoke_runner, monkeypatch, on):
    monkeypatch.setenv('IMAGE_SCALE_ENABLED', '1' if on else '0')

    async def driver(user):
        await user.open('/joins-lab')
        assert ('/static/js/image_scale.js' in user._client._head_html) is on

    joins_lab_smoke_runner(driver)


class _Places:
    """The file of the lines, and who asked it for a page."""
    def __init__(self, there=True):
        self.there, self.asked = there, []

    def is_available(self):
        return self.there

    def lines(self, sys_id, ie, p_num):
        self.asked.append(sys_id)
        return []


@pytest.mark.parametrize('scale, there', [('1', True), ('1', False), ('0', True)])
def test_compare_can_draw_the_lines_on_where_they_are_known(joins_lab_smoke_runner, monkeypatch, scale, there):
    """Compare's two images ask for their lines, the lab's own does not; without the file nothing is there."""
    monkeypatch.setenv('IMAGE_SCALE_ENABLED', scale)
    places, sent = _Places(there), []
    monkeypatch.setattr(line_guides, 'get_word_positions_service', lambda: places)
    monkeypatch.setattr(line_guides, 'payload', lambda page, image, lines: sent.append(image) or {})

    def check(drawn, asked, told):
        on = scale == '1' and there
        assert drawn['guides'] == ((1, ['Extend the lines']) if on else (0, []))
        assert (len(places.asked), len(set(places.asked))) == ((2, 2) if on else (0, 0))
        assert sent == [{'src': _IMAGE['img_url'], 'from': 'nli'}] * len(places.asked)

    _run(joins_lab_smoke_runner, check)
