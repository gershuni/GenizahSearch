# -*- coding: utf-8 -*-
"""The web shelf picker's thumbnails with every image of each manuscript: the switch and its keeping,
the tiles once their manuscripts are in sight, "+42 more", the pane on the image clicked (the set-up of
test_shelf_picker_quicklook_render_smoke.py, on a test page of its own).
"""
from __future__ import annotations

import re

from nicegui import ui

from shared.shelfmark_tree_rows import STORAGE_KEY
from tests.render_smoke.test_search_url_open_dispatch import _app, _connect, _get_page, _run
from tests.render_smoke.test_shelf_picker_quicklook_render_smoke import (
    FIRST, SECOND, _els, _setup, _testid, _until,
)

SERVICE: dict = {}
PICKED: list = []
COUNTS = {FIRST: 2, SECOND: 50}


@ui.page('/_test/shelf-every-open')
def _open_page(start: str = ''):
    from web.components.shelfmark_tree_picker import open_shelf_picker
    open_shelf_picker(ui.column(), SERVICE['svc'], PICKED.append, start=start or None, pick_label='Open',
                      switch_label='Open more than one', purpose='test', on_confirm=lambda *_a: None,
                      add_to=True, lists_mgr='the lists')


def _fire(element, event, args):
    from nicegui import events, helpers
    [listener] = [x for x in element._event_listeners.values() if x.type == helpers.event_type_to_camel_case(event)]
    with element.client:
        events.handle_event(listener.handler, events.GenericEventArguments(
            sender=element, client=element.client, args=args))


def _others(user, sid):
    """The holder of a manuscript's other tiles, and their HTML."""
    for el in _els(user, 'data-leaf'):
        if el.props['data-sys-id'] == sid:
            kids = el.parent_slot.children
            holder = kids[kids.index(el) + 1]
            return holder, holder.default_slot.children[0].content
    return None, ''


def _cells(user, sid):
    """The HTML of a manuscript's own tile."""
    [own] = [e for e in _els(user, 'data-leaf') if e.props['data-sys-id'] == sid]
    return ' '.join(getattr(k, 'content', '') or '' for k in own.default_slot.children)


def _drive(tmp_path, monkeypatch, driver, stored, microfilm=False):
    from web.components import shelfmark_tree_picker as picker
    svc = SERVICE['svc'] = _setup(tmp_path, monkeypatch, [])
    PICKED.clear()
    monkeypatch.setattr(picker, '_image_total', lambda sid: COUNTS.get(sid, 1))
    monkeypatch.setattr(picker, '_page_src', lambda sid, _n, page, width, **_k: f'/img/{sid}/{page}?width={width}')
    monkeypatch.setattr(picker, 'row_details', lambda sids, _lang, thumb_of=None, **_k: {
        s: {'pages': 3, 'thumb': thumb_of(s) if microfilm else f'/img/{s}/1'} for s in sids})
    if microfilm:                                      # microfilms: the one thumbnail is the middle image
        monkeypatch.setattr(picker, '_code_of', lambda _sid: 'RNL')
        monkeypatch.setattr(picker, '_thumbnail_src', lambda sid, _n, width=320: f'/img/{sid}/middle')
    monkeypatch.setattr(picker, '_every_choice', lambda: stored)
    monkeypatch.setattr(picker, '_view_choice', lambda: ('gallery', 'm'))

    async def go():
        async with _app(object()) as user:
            await _get_page(user, f'/_test/shelf-every-open?start={FIRST}')
            await _connect(user)
            assert await _until(lambda: _els(user, 'data-leaf'))
            await driver(user, picker)
    try:
        _run(go)
    finally:
        svc.close()


def _grid(user):
    [grid] = [e for e in _els(user, 'data-col') if 'stp-gallery' in e.classes]
    return grid


async def _seen(user, *sids):
    _fire(_grid(user), 'stp-seen', {'detail': list(sids)})
    assert await _until(lambda: all('data-image' in _others(user, s)[1] for s in sids))


def test_the_switch_shows_every_image_and_is_kept(tmp_path, monkeypatch):
    async def driver(user, _picker):
        from web.safe_storage import safe_user_get
        assert 'stp-every' not in _grid(user).classes
        [switch] = _testid(user, 'shelf-thumb-images')
        with user.client:
            switch.value = True
        assert await _until(lambda: 'stp-every' in _grid(user).classes)
        with user.client:
            assert safe_user_get(STORAGE_KEY) == {'view': 'gallery', 'size': 'm', 'images': 'all'}
        # until its list is read: the places of the index's three pages, no address, nothing to click
        assert await _until(lambda: _others(user, FIRST)[1].count('class="stp-tile"') == 2)
        assert 'data-src' not in _others(user, FIRST)[1]
        assert _others(user, FIRST)[1].count('data-wait="1"') == 2      # each asks for the list once in sight
    _drive(tmp_path, monkeypatch, driver, stored=False)


def test_in_sight_a_manuscript_s_images_come_and_a_long_one_s_first_eight(tmp_path, monkeypatch):
    async def driver(user, _picker):
        await _seen(user, FIRST, SECOND)
        two, many = _others(user, FIRST)[1], _others(user, SECOND)[1]
        assert re.findall(r'data-image="(\d+)"', two) == ['1'] and '2/2' in two and 'data-more' not in two
        assert f'/img/{FIRST}/2?width=300' in two
        assert re.findall(r'data-image="(\d+)"', many) == [str(n) for n in range(1, 9)]
        assert many.count('data-src') == 7 and '+42 more' in many
        assert 'data-wait' not in two + many
        [own] = [e for e in _els(user, 'data-leaf') if e.props['data-sys-id'] == FIRST]
        assert '1/2' in own.style['--stp-nth']
    _drive(tmp_path, monkeypatch, driver, stored=True)


def test_a_click_on_an_image_chooses_the_shelfmark_and_opens_the_pane_there(tmp_path, monkeypatch):
    def where(user):
        nav = _testid(user, 'shelf-details-pages')
        return [c.text for c in nav[0].default_slot.children if isinstance(c, ui.label)][0] if nav else None

    async def driver(user, _picker):
        await _seen(user, SECOND)
        _fire(_others(user, SECOND)[0], 'click', {'image': '4', 'more': False})
        assert await _until(lambda: where(user) == 'Image 5 of 50')
        assert [e.props['data-sys-id'] for e in _els(user, 'data-leaf') if 'stp-on' in e.classes] == [SECOND]
        _fire(_others(user, SECOND)[0], 'click', {'image': '2', 'more': False})      # another of the same one
        assert await _until(lambda: where(user) == 'Image 3 of 50')
        from nicegui.testing.user_interaction import UserInteraction
        [own] = [e for e in _els(user, 'data-leaf') if e.props['data-sys-id'] == SECOND]
        UserInteraction(user, {own}, None).click()                                   # its own tile: its first
        assert await _until(lambda: where(user) == 'Image 1 of 50')
    _drive(tmp_path, monkeypatch, driver, stored=True)


def test_a_microfilm_s_images_are_all_there_in_order_from_the_first(tmp_path, monkeypatch):
    """Its one thumbnail is its middle image; every image began there, and the ones before it were missed."""
    async def driver(user, _picker):
        await _seen(user, SECOND)
        assert await _until(lambda: f'/img/{SECOND}/1?width=300' in _cells(user, SECOND))
        assert 'middle' not in _cells(user, SECOND)
        assert re.findall(r'data-image="(\d+)"', _others(user, SECOND)[1]) == [str(n) for n in range(1, 9)]
        [own] = [e for e in _els(user, 'data-leaf') if e.props['data-sys-id'] == SECOND]
        assert '1/50' in own.style['--stp-nth']
        from nicegui.testing.user_interaction import UserInteraction
        UserInteraction(user, {own}, None).click()                 # the tile says 1/50: the pane opens on it
        assert await _until(lambda: any(c.text == 'Image 1 of 50' for nav in _testid(user, 'shelf-details-pages')
                                        for c in nav.default_slot.children if isinstance(c, ui.label)))
        _fire(_others(user, SECOND)[0], 'click', {'image': '8', 'more': True})
        assert await _until(lambda: re.findall(r'data-image="(\d+)"', _others(user, SECOND)[1])
                            == [str(n) for n in range(1, 50)])
        [toggle] = _testid(user, 'shelf-thumb-images')             # one image each again: its middle one
        with user.client:
            toggle.value = False
        assert await _until(lambda: f'/img/{SECOND}/middle' in _cells(user, SECOND))
        assert f'/img/{SECOND}/1?' not in _cells(user, SECOND)
        [toggle] = _testid(user, 'shelf-thumb-images')             # drawn again with the pane
        with user.client:
            toggle.value = True
        assert await _until(lambda: f'/img/{SECOND}/1?' in _cells(user, SECOND))
    _drive(tmp_path, monkeypatch, driver, stored=True, microfilm=True)


def test_the_rest_come_in_place_and_stay_while_the_picker_is_open(tmp_path, monkeypatch):
    def images(user):
        return re.findall(r'data-image="(\d+)"', _others(user, SECOND)[1])

    async def driver(user, _picker):
        await _seen(user, FIRST, SECOND)
        two = _others(user, FIRST)[1]
        _fire(_others(user, SECOND)[0], 'click', {'image': '8', 'more': True})
        assert await _until(lambda: images(user) == [str(n) for n in range(1, 50)])
        many = _others(user, SECOND)[1]
        assert 'data-more' not in many and '50/50' in many and f'/img/{SECOND}/50?width=300' in many
        assert _others(user, FIRST)[1] == two                                         # its neighbour as before
        # and it is a click on the image now there: its shelfmark is chosen, the pane on it
        assert await _until(lambda: [e.props['data-sys-id'] for e in _els(user, 'data-leaf')
                                     if 'stp-on' in e.classes] == [SECOND])
        assert await _until(lambda: any(c.text == 'Image 9 of 50' for nav in _testid(user, 'shelf-details-pages')
                                        for c in nav.default_slot.children if isinstance(c, ui.label)))
        [size] = _testid(user, 'shelf-thumb-size')                                    # another size: still all
        with user.client:
            size.value = 'l'
        assert await _until(lambda: 'stp-size-l' in _grid(user).classes)
        _fire(_grid(user), 'stp-seen', {'detail': [SECOND]})
        assert await _until(lambda: len(images(user)) == 49 and 'width=300' not in _others(user, SECOND)[1])
    _drive(tmp_path, monkeypatch, driver, stored=True)


def test_several_at_once_the_rest_come_and_nothing_is_ticked(tmp_path, monkeypatch):
    async def driver(user, _picker):
        [switch] = [e for e in user.client.elements.values() if isinstance(e, ui.switch)]
        with user.client:
            switch.value = True
        assert await _until(lambda: any('stp-box' in e.classes for e in user.client.elements.values()))
        await _seen(user, SECOND)
        _fire(_others(user, SECOND)[0], 'click', {'image': '8', 'more': True})
        assert await _until(lambda: _others(user, SECOND)[1].count('data-image=') == 49)
        _fire(_others(user, FIRST)[0], 'click', {'image': '1', 'more': False})         # an image: ticked
        assert await _until(lambda: [e.props['data-sys-id'] for e in _els(user, 'data-leaf')
                                     if 'stp-ticked' in e.classes] == [FIRST])
    _drive(tmp_path, monkeypatch, driver, stored=True)


def test_a_list_that_does_not_come_leaves_its_own_tile_and_is_asked_once_more(tmp_path, monkeypatch):
    async def driver(user, picker):
        asked, read = [], picker._every_image
        monkeypatch.setattr(picker, '_LIST_RETRY_S', 0.05)
        # the tiles' own requests: the details pane, open on the same manuscript, asks for its count too
        monkeypatch.setattr(picker, '_every_image', lambda sid, *rest: asked.append(sid) or read(sid, *rest))
        monkeypatch.setattr(picker, '_image_total', lambda _sid: 0 if len(asked) < 2 else 2)
        _fire(_grid(user), 'stp-seen', {'detail': [FIRST]})
        assert await _until(lambda: 'data-image="1"' in _others(user, FIRST)[1])
        assert asked == [FIRST, FIRST]
    _drive(tmp_path, monkeypatch, driver, stored=True)


# -- the text and the act buttons follow the image chosen --------------------------------------------------------------

def _text(user):
    [box] = _testid(user, 'shelf-details-text') or [None]
    none = _testid(user, 'shelf-details-no-text')
    return ' '.join(d.text for d in box.descendants() if isinstance(d, ui.label)) if box else none[0].text if none else ''


def _own_texts(monkeypatch, picker, without=()):
    """Every image has its own text, but those in *without*."""
    monkeypatch.setattr(picker, '_text_of_image', lambda sid, image, _lang: [] if image in without else [
        {'page': image, 'text': f'text of {image} of {sid[-4:]}', 'credit': None}])


def _click(user, element):
    from nicegui.testing.user_interaction import UserInteraction
    UserInteraction(user, {element}, None).click()


def _press(user, testid):
    _click(user, _testid(user, testid)[0])


def test_the_text_and_open_follow_the_image(tmp_path, monkeypatch):
    async def driver(user, picker):
        _own_texts(monkeypatch, picker, without=(6,))
        await _seen(user, SECOND)
        _fire(_others(user, SECOND)[0], 'click', {'image': '4', 'more': False})       # the fifth image
        assert await _until(lambda: f'text of 5 of {SECOND[-4:]}' in _text(user))
        assert await _until(lambda: _testid(user, 'shelf-page-next'))
        _press(user, 'shelf-page-next')                                              # one without a transcription
        assert await _until(lambda: 'No text for this page' in _text(user)) and 'Page 6' in _text(user)
        _press(user, 'shelf-page-next')
        assert await _until(lambda: 'text of 7' in _text(user))
        _press(user, 'shelf-picker-confirm')
        assert await _until(lambda: PICKED)
        assert PICKED[0]['sys_id'] == SECOND and PICKED[0]['image'] == 7
    _drive(tmp_path, monkeypatch, driver, stored=True)


def test_add_to_list_and_to_the_puzzle_take_the_image(tmp_path, monkeypatch):
    from unittest.mock import patch

    from web import joins_lab_storage
    from web.components import add_to_list_dialog
    staged, asked = [], []
    monkeypatch.setattr(joins_lab_storage, 'stage_fragments_for_puzzle',
                        lambda ids, source='join': staged.append((list(ids), source)) or len(ids))
    monkeypatch.setattr(add_to_list_dialog, 'show_add_to_list_dialog',
                        lambda sid, name, mgr, **more: asked.append((sid, name.rsplit(' - ')[-1], mgr, more)))

    async def driver(user, picker):
        _own_texts(monkeypatch, picker)
        monkeypatch.setattr(picker, '_file_of_image', lambda _sid, image: '77' if image == 5 else None)
        await _seen(user, SECOND)
        for image in ('4', '2'):                                   # the fifth; the third, which has no page
            _fire(_others(user, SECOND)[0], 'click', {'image': image, 'more': False})
            assert await _until(lambda: f'text of {int(image) + 1} of' in _text(user))
            [save] = [e for e in user.client.elements.values() if 'stp-save' in e.classes]
            before = len(asked)
            _click(user, save)
            assert await _until(lambda: len(asked) > before)
        [puzzle] = [e for e in user.client.elements.values() if 'stp-puzzle' in e.classes]
        with patch('nicegui.ui.navigate.to') as navigate:
            _click(user, puzzle)
            assert await _until(lambda: navigate.called)
    _drive(tmp_path, monkeypatch, driver, stored=True)
    assert asked[0] == (SECOND, 'Page 5', 'the lists', {'fl_id': '77'})
    assert asked[1][0] == SECOND and 'Page' not in asked[1][1] and asked[1][3] == {}
    assert staged == [([f'{SECOND},page:2'], 'shelf')]


def test_no_image_chosen_opens_the_manuscript_as_before(tmp_path, monkeypatch):
    async def driver(user, picker):
        _own_texts(monkeypatch, picker)
        from nicegui.testing.user_interaction import UserInteraction
        [own] = [e for e in _els(user, 'data-leaf') if e.props['data-sys-id'] == SECOND]
        UserInteraction(user, {own}, None).click()
        assert await _until(lambda: 'stp-on' in own.classes)
        _press(user, 'shelf-picker-confirm')
        assert await _until(lambda: PICKED)
        assert PICKED[0]['sys_id'] == SECOND and 'image' not in PICKED[0]
    _drive(tmp_path, monkeypatch, driver, stored=False)
