"""The kinds of matching ("Matching") in the Joins Lab's search form.

Exact (the first), Variants and Advanced take lines of words; Fuzzy and Regex take one text, which runs the
STANDARD search path (so Fuzzy is real edit-distance and Regex a real regex), and so does one plain line of
Exact or Variants. build_query() returns a unified descriptor the page consumes.
"""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from web.components.joins_builder import create_joins_builder
from web.translations import tr


@pytest.fixture(autouse=True)
def _storage_secret():
    from nicegui import app
    try:
        app.storage.secret = 'test-secret'  # noqa: S105 (test-only)
    except Exception:
        pass
    yield


def _walk(el):
    for slot in el.slots.values():
        for child in slot.children:
            yield child
            yield from _walk(child)


def _has_class(el, cls):
    return cls in ' '.join(getattr(el, '_classes', []) or [])


def _build(show_search_type=True):
    from nicegui import ui
    col = ui.column()
    with col:
        handle = create_joins_builder(
            allow_page_position=True, show_search_type=show_search_type
        )
    return handle, col


def _type_button(root, label_key):
    from nicegui import ui
    want = tr(label_key)
    return [el for el in _walk(root) if isinstance(el, ui.button) and el.text == want]


def _fire_click(btn):
    for listener in list(btn._event_listeners.values()):
        if getattr(listener, 'type', None) == 'click':
            handler = listener.handler
            handler(*[None] * (handler.__code__.co_argcount - len(handler.__defaults__ or ())))
            return True
    return False


def _single_input(root):
    from nicegui import ui
    return [el for el in _walk(root) if isinstance(el, ui.input) and _has_class(el, 'jl-single-rtl')]


def _word_inputs(root):
    from nicegui import ui
    return [el for el in _walk(root) if isinstance(el, ui.input) and _has_class(el, 'jl-word-rtl')]


def _fire_model_change(el, value):
    for listener in list(el._event_listeners.values()):
        if 'modelValue' in (getattr(listener, 'type', '') or ''):
            listener.handler(SimpleNamespace(args=value))
            return True
    return False


# ---------------------------------------------------------------------------

def test_the_first_type_is_exact():
    handle, root = _build()
    assert handle['get_search_type']() == 'exact'
    assert handle['is_empty']() is True


def test_one_plain_line_runs_the_standard_search():
    handle, root = _build()
    assert _fire_model_change(_word_inputs(root)[0], 'אמר רבי')
    assert handle['is_empty']() is False
    assert handle['build_query']() == {'kind': 'simple', 'mode': 'exact', 'query': 'אמר רבי'}
    # Variants is the same line, other spellings too.
    assert _fire_click(_type_button(root, 'Variants')[0])
    assert handle['build_query']()['query'] == 'אמר רבי'
    assert handle['build_query']()['mode'] == 'variants'
    # Flexible spacing and Bidirectional are the lines' own, so the page asks for lines.
    assert handle['build_query'](plain=False)['kind'] == 'responsa'


def test_two_lines_run_as_lines_of_words():
    handle, root = _build()
    word = {'mods': {}, 'gap_to_next_word': 0}
    handle['set_state']({'search_type': 'exact', 'lines_state': [
        {'words': [{'term': 'לא אמרתי', **word}], 'line_end': True, 'gap_to_next_line': 0},
        {'words': [{'term': 'לפניך', **word}], 'line_end': True}]})
    q = handle['build_query']()
    assert q['kind'] == 'responsa' and len(q['side'].rows) == 2


def test_the_words_come_along_to_fuzzy():
    handle, root = _build()
    assert _fire_model_change(_word_inputs(root)[0], 'אמר רבי')
    assert _fire_click(_type_button(root, 'Fuzzy')[0])
    assert handle['build_query']() == {'kind': 'simple', 'mode': 'fuzzy', 'query': 'אמר רבי'}


def test_exact_takes_the_words_without_their_signs():
    """Signs are Advanced's: typed in Exact they would be searched for as letters."""
    handle, root = _build()
    word = {'mods': {}, 'gap_to_next_word': 0}
    lines = [{'words': [{'term': '#שלום', **word}]}, {'words': [{'term': 'רב', **word}]}]
    handle['set_state']({'search_type': 'exact', 'lines_state': lines})
    assert '#' not in str(handle['build_query']()['side'])


def test_regex_type_maps_to_engine_Regex():
    handle, root = _build()
    assert _fire_click(_type_button(root, 'Regex')[0])
    si = _single_input(root)
    assert _fire_model_change(si[0], 'אמ.*רבי')
    q = handle['build_query']()
    assert q['kind'] == 'simple'
    assert q['mode'] == 'Regex'  # capital R — the engine checks the literal


def test_fuzzy_type_is_simple_not_responsa():
    handle, root = _build()
    assert _fire_click(_type_button(root, 'Fuzzy')[0])
    si = _single_input(root)
    assert _fire_model_change(si[0], 'עקיבא')
    q = handle['build_query']()
    assert q == {'kind': 'simple', 'mode': 'fuzzy', 'query': 'עקיבא'}


def test_set_variants_sets_side_variants():
    # Variants moved to the page's options area; the builder exposes set_variants().
    handle, root = _build()
    assert _fire_click(_type_button(root, 'Advanced')[0])
    wi = _word_inputs(root)
    assert _fire_model_change(wi[0], 'אמר')
    handle['set_variants'](True)
    q = handle['build_query']()
    assert q['kind'] == 'responsa'
    assert q['side'] is not None and q['side'].variants is True
    handle['set_variants'](False)
    assert handle['build_query']()['side'].variants is False


def test_builder_has_no_inline_variants_checkbox():
    from nicegui import ui
    handle, root = _build()
    cbs = [el for el in _walk(root) if isinstance(el, ui.checkbox) and el.text == tr('Variants')]
    assert not cbs, 'Variants checkbox must live in the page options, not the builder'


def test_on_type_change_callback_fires():
    from nicegui import ui
    seen = []
    col = ui.column()
    with col:
        h = create_joins_builder(allow_page_position=True, on_type_change=seen.append)
    # construction reports the initial type
    assert seen and seen[-1] == 'exact'
    btns = [el for el in _walk(col) if isinstance(el, ui.button) and el.text == tr('Fuzzy')]
    assert _fire_click(btns[0])
    assert seen[-1] == 'fuzzy'


def test_single_input_distinct_class_from_word_boxes():
    handle, root = _build()
    si = _single_input(root)
    assert len(si) == 1
    # the single-line box must NOT carry jl-word-rtl (keeps structured-box helpers clean)
    assert not _has_class(si[0], 'jl-word-rtl')


def test_other_side_has_no_type_selector():
    handle, root = _build(show_search_type=False)
    assert handle['get_search_type']() == 'responsa'
    # none of the single-line type buttons should be present
    for key in ('Exact', 'Fuzzy', 'Regex'):
        assert not _type_button(root, key), f'{key} button must be absent on the other side'


def test_single_line_input_uses_main_search_placeholder():
    # The single-line modes mirror the main /search box, so they carry the same
    # placeholder text in every simple mode.
    handle, root = _build()
    si = _single_input(root)[0]
    want = tr('Enter Hebrew text to search')
    for mode in ('Fuzzy', 'Regex'):
        assert _fire_click(_type_button(root, mode)[0])
        assert (si._props.get('placeholder') or '') == want, \
            f'single-line box should use the main-search placeholder in {mode} mode'


def test_other_side_builder_has_text_position():
    from nicegui import ui
    col = ui.column()
    with col:
        other = create_joins_builder(allow_page_position=True, show_search_type=False)
    assert _fire_click(_type_button(col, 'Bottom')[0])
    assert other['get_text_position']() == 'end'


def test_reset_from_single_line_restores_exact():
    handle, root = _build()
    assert _fire_click(_type_button(root, 'Fuzzy')[0])
    assert _fire_model_change(_single_input(root)[0], 'עקיבא')
    assert handle['is_empty']() is False

    handle['reset']()
    assert handle['get_search_type']() == 'exact'
    assert handle['is_empty']() is True


def _help_buttons(root):
    """The "?" buttons of shared/option_help.py in *root*, by key."""
    return {m[len('option-help-'):]: el for el in _walk(root)
            for m in getattr(el, '_markers', []) if m.startswith('option-help-')}


def _menu_texts(btn):
    from nicegui import ui
    return [getattr(el, 'content', '') or getattr(el, 'text', '')
            for el in _walk(btn) if isinstance(el, (ui.html, ui.label))]


def test_advanced_and_regex_have_the_search_pages_help():
    """Advanced and Regex carry the Search page's "?" (the same entries), each right after its
    button; Advanced's leaves out Tabular Search, which Joins Lab does not have."""
    from nicegui import ui
    from shared import option_help as oh
    handle, root = _build()
    helps = _help_buttons(root)
    assert set(helps) == {'standard_syntax', 'regex'}
    row = [el for el in _walk(root) if isinstance(el, ui.button)]
    for key, label in (('standard_syntax', 'Advanced'), ('regex', 'Regex')):
        assert row.index(helps[key]) == row.index(_type_button(root, label)[0]) + 1
    texts = ' '.join(_menu_texts(helps['standard_syntax']))
    assert tr(oh.entry('standard_syntax').lead) in texts
    assert tr('Tabular Search') not in texts
    assert tr(oh.entry('regex').lead) in ' '.join(_menu_texts(helps['regex']))


def test_other_side_has_no_syntax_help():
    _, root = _build(show_search_type=False)
    assert _help_buttons(root) == {}
