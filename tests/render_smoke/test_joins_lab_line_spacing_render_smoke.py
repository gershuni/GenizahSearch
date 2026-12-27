# -*- coding: utf-8 -*-
"""Render-smoke: the line spacing of the Joins Lab's results beside the fragment's: its mark on each result, its
sort, its filter in the bar over them with the count of what it hides, its line in Compare; what is said where the
fragment was not measured; and none of it while ``IMAGE_SCALE_ENABLED`` is off. The rule and its words:
``tests/test_line_spacing.py``."""
from __future__ import annotations

import asyncio
from unittest.mock import AsyncMock, patch

from nicegui import ElementFilter, ui

from tests.render_smoke.conftest import STUB_ANCHOR_SID, STUB_CAND_TEXT, STUB_CAND_VS
from tests.render_smoke.test_joins_lab_render_smoke import (
    _click_element, _find_table_elements, _load_anchor_and_search, _result_images,
)
from web.components.line_spacing import PAGE_NOTE, SPACING_NOTE
from web.pages.joins_lab import CatalogueUnavailable

TEXT, VS = STUB_CAND_TEXT.sys_id, STUB_CAND_VS.sys_id
FAR, NEAR = 'Different line spacing: 14.0 mm, yours 8.0', 'Similar line spacing: 8.2 mm, yours 8.0'
NOT_MEASURED = 'Line spacing was not measured on your fragment.'


def _marked(user, marker: str, kind=ui.element) -> list:
    with user._client:
        return [e for e in ElementFilter(kind=kind, marker=marker) if e.visible]


def _texts(user, marker: str) -> list:
    found = []
    for element in _marked(user, marker):
        with user._client:
            labels = [element] if isinstance(element, ui.label) else list(ElementFilter(kind=ui.label).within(instance=element))
        found += [label.text.replace('\u00a0', ' ') for label in labels]
    return found


def _order(user) -> list:
    return [text.split(':')[0].split()[0] for text in _texts(user, 'joins-spacing')]


def _run(runner, driver, spacings: dict, **stubs) -> None:
    enrichment = {sys_id: {'line_spacings': found, 'whole_pages': [[mm, 3.0, 100.0, 155.0, 20.0] for mm in found]}
                  for sys_id, found in spacings.items()}

    async def opened(user):
        with patch('web.pages.joins_lab._enrich_candidates', AsyncMock(side_effect=lambda ids: dict(enrichment))):
            await user.open('/joins-lab')
            await _load_anchor_and_search(user)
            await asyncio.sleep(0.3)
            await driver(user)

    runner(opened, **stubs)


def _box(user) -> tuple:
    """The filter's one box, and its tooltip."""
    [box] = _marked(user, 'joins-hide-spacing')
    with user._client:
        [tip] = list(ElementFilter(kind=ui.tooltip).within(instance=box))
    return box, tip.text


async def _check(user, on: bool = True) -> None:
    with user._client:
        _box(user)[0].value = on
    await asyncio.sleep(0.3)


def test_marks_sort_and_filter(joins_lab_smoke_runner, monkeypatch):
    monkeypatch.setenv('IMAGE_SCALE_ENABLED', '1')

    async def driver(user):
        assert sorted(_texts(user, 'joins-spacing')) == [FAR, NEAR]
        assert _texts(user, 'joins-filter-notice') == []

        [sort] = _marked(user, 'joins-order')
        assert sort.options['spacing'] == 'Line spacing'
        with user._client:
            sort.value = 'spacing'
        await asyncio.sleep(0.2)
        assert _order(user) == ['Similar', 'Different']
        assert _texts(user, 'joins-filter-notice') == [SPACING_NOTE]

        _click_element(user, _marked(user, 'joins-view-table')[0])
        await asyncio.sleep(0.2)
        [table] = _find_table_elements(user)
        assert [row['spacing'].split(':')[0] for row in table.rows] == ['Similar', 'Different']
        _click_element(user, _marked(user, 'joins-view-cards')[0])
        await asyncio.sleep(0.2)

        assert _texts(user, 'joins-same-book') == ['Similar page: perhaps the same book']
        [sort] = _marked(user, 'joins-order')
        assert sort.options['book'] == 'Similar page'
        with user._client:
            sort.value = 'book'
        await asyncio.sleep(0.2)
        assert _order(user) == ['Similar', 'Different']

        box, tip = _box(user)
        assert (box.text, box.value, box.enabled) == ('Hide a different line spacing (1)', False, True)
        assert tip == 'Hide fragments with a different line spacing. Fragments that were not measured stay.'
        assert 'jl-bar-filters' not in box.parent_slot.parent.classes and 'jl-bar' in box.parent_slot.parent.classes
        await _check(user)
        assert _texts(user, 'joins-spacing') == [NEAR]
        assert _texts(user, 'joins-filter-notice') == [PAGE_NOTE, SPACING_NOTE, 'Hidden for a different line spacing: 1']
        assert _marked(user, 'joins-more-filters')[0].text == 'More filters…', 'it is not one of them'
        box, _ = _box(user)
        assert (box.text, box.value, box.enabled) == ('Hide a different line spacing (1)', True, True)

        [image] = _result_images(user)
        _click_element(user, image)
        await asyncio.sleep(0.3)
        assert _texts(user, 'joins-spacing') == [NEAR, NEAR], 'on the result, and in Compare'
        assert len(_texts(user, 'joins-same-book')) == 2

    _run(joins_lab_smoke_runner, driver, {STUB_ANCHOR_SID: [8.0], TEXT: [14.0], VS: [8.2]})


def test_a_fragment_not_measured_says_so(joins_lab_smoke_runner, monkeypatch):
    monkeypatch.setenv('IMAGE_SCALE_ENABLED', '1')

    async def driver(user):
        assert _texts(user, 'joins-spacing') == []
        assert _texts(user, 'joins-filter-notice') == [NOT_MEASURED]
        box, tip = _box(user)
        assert (box.text, box.enabled, tip) == ('Hide a different line spacing (0)', False, NOT_MEASURED)
        await _check(user)          # as kept from another fragment
        assert _box(user)[0].enabled, 'it can be unchecked'
        assert len(_result_images(user)) == 2, 'nothing is hidden'
        assert _texts(user, 'joins-filter-notice') == [NOT_MEASURED]
        _click_element(user, _result_images(user)[0])
        await asyncio.sleep(0.3)
        assert _texts(user, 'joins-spacing') == [NOT_MEASURED], 'in Compare'

    _run(joins_lab_smoke_runner, driver, {STUB_ANCHOR_SID: [], TEXT: [14.0], VS: [8.2]})


def test_no_number_before_the_measurements_come(joins_lab_smoke_runner, monkeypatch):
    """On their way they are not 0; and where they could not be read the box says so."""
    monkeypatch.setenv('IMAGE_SCALE_ENABLED', '1')
    asked = asyncio.Event()

    async def slow(_ids):
        await asked.wait()
        raise CatalogueUnavailable('test')

    async def driver(user):
        with patch('web.pages.joins_lab._enrich_candidates', AsyncMock(side_effect=slow)):
            await user.open('/joins-lab')
            await _load_anchor_and_search(user)
            box, tip = _box(user)
            assert (box.text, box.enabled) == ('Hide a different line spacing', False)
            assert tip.startswith('Hide fragments with a different line spacing. ')
            asked.set()
            await asyncio.sleep(0.4)
            box, tip = _box(user)
            assert (box.text, box.enabled) == ('Hide a different line spacing', False)
            assert tip == 'The catalogue data could not be read: the filters that need it are not applied.'

    joins_lab_smoke_runner(driver)


def test_the_look_alikes_have_the_box_too_and_starting_over_unchecks_it(joins_lab_smoke_runner, monkeypatch):
    monkeypatch.setenv('IMAGE_SCALE_ENABLED', '1')

    async def driver(user):
        await _check(user)
        _click_element(user, _marked(user, 'joins-start-over')[0])
        await asyncio.sleep(0.5)
        _click_element(user, _marked(user, 'joins-way-vs')[0])
        await asyncio.sleep(0.8)
        assert not _marked(user, 'joins-only-look-alikes', ui.checkbox)
        box, _ = _box(user)
        assert (box.text, box.value) == ('Hide a different line spacing (1)', False)

    _run(joins_lab_smoke_runner, driver, {STUB_ANCHOR_SID: [8.0], TEXT: [14.0], VS: [8.2]}, mock_vs_raw=[
        {'alma_id': TEXT, 'rank': 1, 'svm_score': 0.92}, {'alma_id': VS, 'rank': 2, 'svm_score': 0.9}])


def test_the_reader_measures_the_fragment(joins_lab_smoke_runner, monkeypatch):
    monkeypatch.setenv('IMAGE_SCALE_ENABLED', '1')

    def say(user, mm):
        """What the browser sends once a line was drawn over the gaps."""
        with user._client:
            [listener] = [one for one in user._client.layout._event_listeners.values() if one.type == 'line_spacing']
        user._client.layout._handle_event({'listener_id': listener.id, 'args': {'page': f'{STUB_ANCHOR_SID}/IE1/1', 'mm': mm}})

    async def driver(user):
        assert _marked(user, 'joins-measure-spacing') and not _marked(user, 'joins-forget-spacing')
        say(user, 8.0)
        await asyncio.sleep(0.3)
        assert sorted(_texts(user, 'joins-spacing')) == [FAR, NEAR]
        assert _texts(user, 'joins-filter-notice') == ["Your fragment's line spacing: 8.0 mm, measured by you."]
        _click_element(user, _marked(user, 'joins-forget-spacing')[0])
        await asyncio.sleep(0.3)
        assert _texts(user, 'joins-spacing') == [] and _texts(user, 'joins-filter-notice') == [NOT_MEASURED]

    _run(joins_lab_smoke_runner, driver, {STUB_ANCHOR_SID: [], TEXT: [14.0], VS: [8.2]})


def test_nothing_of_it_while_the_switch_is_off(joins_lab_smoke_runner, monkeypatch):
    monkeypatch.delenv('IMAGE_SCALE_ENABLED', raising=False)

    async def driver(user):
        assert _texts(user, 'joins-filter-notice') == []
        assert 'spacing' not in _marked(user, 'joins-order')[0].options
        assert _marked(user, 'joins-measure-spacing') == []
        assert _marked(user, 'joins-hide-spacing') == []
        _click_element(user, _result_images(user)[0])
        await asyncio.sleep(0.3)
        assert _texts(user, 'joins-spacing') == []

    _run(joins_lab_smoke_runner, driver, {STUB_ANCHOR_SID: [8.0], TEXT: [14.0], VS: [8.2]})
