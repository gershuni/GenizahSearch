# -*- coding: utf-8 -*-
"""Joins Lab, "Fill in the missing words" (web/pages/joins_fill.py): the words typed at the tear become the
places the search (shared/torn_lines.py) looks for."""
from __future__ import annotations

import pytest
from nicegui import ui

from web.pages.joins_fill import (BEYOND, GAP, OTHER_SIDE, FillForm, FillOptions, fill_sentence, line_of, other_page,
                                  page_lines, torn_sides)

PAGE = 'one two\n\nthree four\nfive\nsix'


def _form(**kw):
    changes = []

    async def _fetch(page):
        return f'back of {page}'
    with ui.column() as root:
        form = FillForm(on_submit=lambda: None, on_change=lambda: changes.append(1), fetch_text=_fetch)
    form.show_page(kw.pop('page', 1), kw.pop('pages', 2), kw.pop('text', PAGE))
    return form, root, changes


def _marked(root, marker):
    out, todo = [], [root]
    while todo:
        el = todo.pop(0)
        if marker in getattr(el, '_markers', []):
            out.append(el)
        todo[:0] = [child for slot in el.slots.values() for child in slot.children]
    return out


def _boxes(root):
    return _marked(root, 'joins-fill-box')


@pytest.fixture(autouse=True)
def _no_loop(monkeypatch):
    """The leaf's other page is read in the background; here nothing runs it."""
    from web.pages import joins_fill
    monkeypatch.setattr(joins_fill.background_tasks, 'create', lambda coro, **_kw: coro.close())


# ---- words -> places ------------------------------------------------------------------

def test_each_side_says_where_its_words_stood():
    form, root, _changes = _form()
    form._toggle_side('right')
    form._toggle_side('bottom')
    form._words[(1, 'left')] = {1: 'aa'}
    form._words[(1, 'right')] = {0: 'bb cc'}
    form._words[(1, 'bottom')] = {0: 'dd', 1: ' '}
    assert sorted((p['side'], p['line'], p['words']) for p in form.places()) == [
        ('below', 4, 'dd'), ('left', 1, 'aa'), ('right', 0, 'bb cc')]


def test_the_lines_beyond_the_fragments_own():
    assert [line_of('top', i, 9) for i in range(BEYOND)] == [-3, -2, -1]
    assert line_of('bottom', 0, 9) == 9 and line_of('left', 4, 9) == 4


def test_the_marks_come_out_of_every_box():
    form, root, _changes = _form()
    form._words[(1, 'left')] = {0: '|aa bb', 1: 'cc|', 2: 'dd'}
    assert form.signs() == '|'
    form.drop_signs()
    assert [p['words'] for p in form.places()] == ['aa bb', 'cc', 'dd'] and not form.signs()
    assert [box.value for box in _boxes(root)][:3] == ['aa bb', 'cc', 'dd']


def test_several_sides_at_once_and_never_none():
    form, root, _changes = _form()
    assert form.sides == ['left'] and len(_boxes(root)) == 4
    form._toggle_side('left')
    assert form.sides == ['left']                        # it is torn somewhere
    form._toggle_side('top')
    form._toggle_side('right')
    assert form.sides == ['left', 'right', 'top'] and len(_boxes(root)) == 4 + 4 + BEYOND


def test_a_transcription_shows_where_the_leaf_breaks_off():
    assert torn_sides('aa [\nbb[\ncc') == ['left']
    assert torn_sides(']aa\nb] cc\ndd') == ['right']
    assert torn_sides(']aa[\n]bb[') == ['left', 'right']
    assert torn_sides('a [b] c\nd [ ] e') == ['left'] == torn_sides('')       # holes, not a torn side
    form, _root, _changes = _form(text=']aa\n]bb')
    assert form.sides == ['right']
    form._toggle_side('left')
    form.show_page(2, 2, ']cc\n]dd')
    assert form.sides == ['left', 'right']               # the reader's own choice stays


# ---- the leaf -------------------------------------------------------------------------

def test_the_back_of_a_leaf():
    assert [other_page(p, 5) for p in (1, 2, 3, 4, 5)] == [2, 1, 4, 3, None]
    assert other_page(0, 2) is None and other_page(1, 1) is None and other_page(1, 0) == 2
    assert OTHER_SIDE == {'left': 'right', 'right': 'left', 'top': 'top', 'bottom': 'bottom'}


def test_lines_are_numbered_as_the_text_tab_numbers_them():
    assert page_lines(PAGE) == [(1, 'one two'), (3, 'three four'), (4, 'five'), (5, 'six')]


# ---- the form -------------------------------------------------------------------------

def test_a_box_for_each_line_and_typing_is_told():
    form, root, changes = _form()
    boxes = _boxes(root)
    assert len(boxes) == 4 and form.is_empty()
    boxes[1].set_value('aa')
    assert form.words() == {'left': {1: 'aa'}} and changes and not form.is_empty()


def test_a_page_without_a_transcription_still_has_boxes():
    form, root, _changes = _form(text='')
    assert _boxes(root)


def test_the_form_says_what_the_search_leaves_out():
    from shared.torn_lines import MAX_PLACES, MAX_WORDS
    form, root, _changes = _form(text='\n'.join(['word'] * (MAX_PLACES + 1)))
    note, = _marked(root, 'joins-fill-limits')
    assert not note.visible
    boxes = _boxes(root)
    boxes[0].set_value(' '.join(['aa'] * MAX_WORDS))
    assert not note.visible
    boxes[0].set_value(' '.join(['aa'] * (MAX_WORDS + 1)))
    assert note.visible and str(MAX_WORDS) in note.text
    boxes[0].set_value('aa')
    assert not note.visible
    for box in boxes[1:]:
        assert not note.visible
        box.set_value('aa')
    assert note.visible and str(MAX_PLACES) in note.text and str(MAX_WORDS) not in note.text
    form._toggle_side('right')
    form._toggle_side('left')               # a side that was taken off is not searched
    assert not note.visible


def test_words_stay_with_their_page_and_side():
    form, root, _changes = _form()
    _boxes(root)[0].set_value('aa')
    form._toggle_side('right')
    form._toggle_side('left')
    assert form.sides == ['right'] and form.is_empty()
    form._toggle_side('left')
    assert form.words() == {'left': {0: 'aa'}}
    form.show_page(2, 2, 'x\ny')
    assert form.is_empty()
    form.show_page(1, 2, PAGE)
    assert form.words() == {'left': {0: 'aa'}}


def test_a_new_fragment_starts_empty():
    form, root, _changes = _form()
    _boxes(root)[0].set_value('aa')
    form.new_fragment()
    form.show_page(1, 2, PAGE)
    assert form.is_empty() and form.sides == ['left']


def test_the_other_side_stays_on_for_a_new_fragment(monkeypatch):
    """Its box beside Find stays ticked, so the form must keep searching it -- and with the new fragment's own text."""
    import asyncio

    from web.pages import joins_fill
    reads = []
    monkeypatch.setattr(joins_fill.background_tasks, 'create', lambda coro, **_kw: reads.append(coro))
    form, _root, _changes = _form()
    form.set_both(True)
    form.new_fragment()
    assert form.both and len(reads) == 1        # nothing is read before the new fragment's page is on show
    form.show_page(1, 0, '')                    # one with no text, its pages not counted: still a page on show
    assert len(reads) == 2
    old, new = reads
    asyncio.run(old)                            # the first fragment's other side, late
    assert form._other_text is None
    asyncio.run(new)
    assert form._other_text == 'back of 2'
    form._words[(2, 'right')] = {0: 'bb'}
    assert [(p['side'], p['words'], p['back']) for p in form.places()] == [('right', 'bb', True)]


def test_a_search_waits_for_the_other_sides_lines():
    """A link's search starts before they are read: a word below them stands under their own last line, not under
    the empty lines of a page without a transcription."""
    import asyncio
    form, _root, _changes = _form()

    async def _twenty(_page):
        await asyncio.sleep(0)
        return '\n'.join(['word'] * 20)
    form._fetch = _twenty
    form.restore({'sides': ['bottom'], 'page': 1, 'words': {'bottom': {'0': 'aa'}}, 'both': True,
                  'other': {'bottom': {'0': 'bb'}}})
    asyncio.run(form.ready())
    assert [(p['line'], p['words']) for p in form.places()] == [(4, 'aa'), (20, 'bb')]


def test_the_other_side_of_the_leaf_is_missing_on_its_other_side():
    form, _root, _changes = _form()
    form.restore({'sides': ['left'], 'page': 1, 'words': {'left': {'0': 'aa'}}, 'both': True,
                  'other': {'right': {'1': 'bb'}}})
    assert [(p['side'], p['line'], p['words'], p['back']) for p in form.places()] == [
        ('left', 0, 'aa', False), ('right', 1, 'bb', True)]
    form.set_both(False)
    assert [p['back'] for p in form.places()] == [False]


def test_what_it_keeps_comes_back():
    form, _root, _changes = _form()
    kept = {'sides': ['left', 'top'], 'page': 1, 'words': {'left': {'0': 'cc'}, 'top': {'2': 'aa'}}, 'both': True,
            'other': {'right': {'0': 'bb'}}, 'variants': False}
    form.restore(kept)
    assert form.state({'variants': False}) == kept
    assert form.restore({'words': {}}) == {} and form.state({'variants': False}) == kept
    kept = {**kept, 'edges': ['first'], 'variants': True, 'gap': True}
    form.restore(kept)
    assert form.state({'variants': True, 'gap': True}) == kept and form.edges() == ['first']


def test_the_edges_of_the_page_say_how_high_the_words_stand():
    form, root, changes = _form()
    for side in ('top', 'bottom'):
        form._toggle_side(side)
    form._words.update({(1, 'left'): {1: 'aa'}, (1, 'top'): {2: 'bb'}, (1, 'bottom'): {0: 'cc'}})

    def heights():
        return {p['side']: (p.get('from_top'), p.get('from_end')) for p in form.places()}
    assert heights() == dict.fromkeys(('left', 'above', 'below'), (None, None))
    before = [title.text for _side, title in form._titles]
    _marked(root, 'joins-edge-first')[0].set_value(True)
    assert heights() == {'left': (1, None), 'above': (None, 0), 'below': (None, None)} and changes
    _marked(root, 'joins-edge-last')[0].set_value(True)
    assert heights() == {'left': (1, 2), 'above': (None, 0), 'below': (0, None)}
    assert all(a != b.text for a, (_side, b) in zip(before, form._titles)) and form.edges() == ['first', 'last']
    assert fill_sentence(form.places(), form.edges()) != fill_sentence(form.places())
    form.show_page(2, 2, 'x\ny')
    assert form.edges() == []           # each leaf's own
    form.show_page(1, 2, '')
    assert not _marked(root, 'joins-edge-last') and heights()['left'] == (1, None)     # no lines to count


def test_when_nothing_is_found_it_offers_to_ask_for_less():
    form, _root, _changes = _form()
    form._words[(1, 'left')] = {0: '|aa', 1: ']bb'}
    assert len(form.none_found()[1]) == 1
    form._edges[1] = {'first'}
    said, ways = form.none_found()
    assert len(ways) == 2 and said != form.none_found.__func__(_form()[0])[0]
    for _label, drop in ways:
        drop()
    assert form.words() == {'left': {0: 'aa', 1: 'bb'}} and form.edges() == [] and form.none_found()[1] == []


def test_the_options_beside_find():
    changes = []
    with ui.column():
        options = FillOptions(lambda: changes.append(1))
    assert options.state() == {'variants': False}
    assert options.asked() == {'variants': False, 'prefixes': False, 'suffixes': False, 'gap': 0}
    options.restore({'prefixes': True, 'gap': True})
    assert changes and options.state() == {'variants': False, 'prefixes': True, 'gap': True}
    assert options.asked() == {'variants': False, 'prefixes': True, 'suffixes': False, 'gap': GAP}


# ---- in words -------------------------------------------------------------------------

def test_the_search_in_words():
    said = fill_sentence([{'side': 'left', 'line': 0, 'words': '<i>'}, {'side': 'left', 'line': 1, 'words': 'bb'},
                          {'side': 'below', 'line': 4, 'words': 'cc'}])
    assert '&lt;i&gt;' in said and said.index('bb') < said.index('cc') and fill_sentence([]) == ''
