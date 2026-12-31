"""Search with an empty box, or PGP Tags with no tag, said nothing and did nothing.
It now says what to give and puts the cursor where to give it, in both languages."""

import ast

import pytest
from pathlib import Path

from shared.genizah_translations import TRANSLATIONS

_SRC = (Path(__file__).resolve().parent.parent / "web" / "pages" / "search.py").read_text(encoding="utf-8")


def _execute_search():
    tree = ast.parse(_SRC)
    fn = next(f for f in ast.walk(tree)
              if isinstance(f, ast.AsyncFunctionDef) and f.name == "execute_search")
    return ast.unparse(fn)


def test_an_empty_box_asks_for_words_at_the_box():
    src = _execute_search()
    empty = src.index("if not query:")
    ready = src.index("if not state.is_ready():")
    branch = src[empty:ready]
    assert "ui.notify(tr('Type words to search'), type='info')" in branch
    assert "query_input.run_method('focus')" in branch
    assert branch.rstrip().endswith("return")


def test_pgp_tags_with_no_tag_asks_for_a_tag_at_the_tag_list():
    src = _execute_search()
    tags = src[src.index("if mode_select.value == 'pgp_tags':"):src.index("query = clean_search_query(")]
    assert "ui.notify(tr('Choose a tag to search'), type='info')" in tags
    assert "tag_select.run_method('focus')" in tags
    assert "Type words to search" not in tags


def test_both_messages_have_hebrew():
    for key in ("Type words to search", "Choose a tag to search"):
        he = TRANSLATIONS.get(key)
        assert he and any("֐" <= ch <= "׿" for ch in he), key


def test_the_ask_opens_the_form_first():
    src = _execute_search()
    for focus in ("query_input.run_method('focus')", "tag_select.run_method('focus')"):
        at = src.index(focus)
        assert src.rfind("expand_panel()", 0, at) > src.rfind("return", 0, at), focus


# Built for real: from the collapsed strip, the field the message asks for was hidden
# (display: none !important) when it was focused, so the cursor went nowhere.

_SIM_READY = False


def _build_search_page(monkeypatch):
    global _SIM_READY
    import asyncio

    import web.pages.search as sp
    if not _SIM_READY:
        from nicegui.testing.general import prepare_simulation
        prepare_simulation()
        _SIM_READY = True
    from nicegui import core, ui
    from nicegui.client import Client

    async def _run():
        core.loop = asyncio.get_running_loop()
        with Client(ui.page('/_search_empty_probe')) as client:
            with client:
                sp.create_search_page()
        return client

    return sp, asyncio.run(_run())


@pytest.mark.parametrize('tags', [False, True], ids=['words', 'pgp-tags'])
def test_from_the_collapsed_strip_the_field_is_shown_and_focused(tags, monkeypatch):
    import asyncio

    from nicegui.element import Element
    from web.translations import set_language

    set_language('en')
    try:
        sp, client = _build_search_page(monkeypatch)
        els = list(client.elements.values())
        expanded = next(e for e in els if 'search-panel-expanded' in e.classes)

        def button(icon, label=None):
            found = [e for e in els if type(e).__name__ == 'Button' and e._props.get('icon') == icon
                     and (label is None or e._props.get('label') == label)]
            return found

        collapse = button('expand_less')[0]
        strip_search = button('search', 'Search')[0]          # the collapsed strip's own button
        if tags:
            mode = next(e for e in els if type(e).__name__ == 'Select'
                        and 'pgp_tags' in (e.options or {}))
            mode.value = 'pgp_tags'
            field = next(e for e in els if type(e).__name__ == 'Select'
                         and 'data-gs-primary-search' in str(e._props) and e is not mode)
            want = 'Choose a tag to search'
        else:
            field = next(e for e in els if type(e).__name__ == 'Input'
                         and 'data-gs-primary-search' in str(e._props))
            field.value = ''
            want = 'Type words to search'

        from nicegui import background_tasks, core
        pending = []
        monkeypatch.setattr(background_tasks, 'create_or_defer', lambda coro, **kw: pending.append(coro))

        def _raise(exc):
            raise exc

        monkeypatch.setattr(core.app, 'handle_exception', _raise)

        def click(el):
            """What a click does: its handlers, and the coroutine one of them starts, run here."""
            with client:
                for listener in list(el._event_listeners.values()):
                    if listener.type == 'click':
                        listener.handler(None)
                while pending:
                    asyncio.run(pending.pop(0))

        notes, focused = [], []
        monkeypatch.setattr(sp.ui, 'notify', lambda msg, **kw: notes.append(msg))
        real_run_method = Element.run_method

        def run_method(self, name, *args, **kw):
            if name == 'focus':
                focused.append((self.id, expanded._style.get('display')))
            return real_run_method(self, name, *args, **kw)

        monkeypatch.setattr(Element, 'run_method', run_method)

        click(collapse)
        assert 'none' in expanded._style.get('display', ''), 'the form is collapsed'
        click(strip_search)
        assert notes == [want]
        assert focused and focused[-1][0] == field.id
        assert 'none' not in focused[-1][1], 'focused while the form was hidden'
    finally:
        set_language('he')


def test_a_press_on_the_folded_searchs_words_opens_the_form_as_its_arrow_does(monkeypatch):
    """On a phone the form folds to one line when a search starts; a press on its words did nothing."""
    from nicegui import events
    from web.translations import set_language

    set_language('en')
    try:
        _sp, client = _build_search_page(monkeypatch)
        els = list(client.elements.values())
        expanded, strip = (next(e for e in els if f'search-panel-{name}' in e.classes) for name in ('expanded', 'collapsed'))
        words = next(e for e in els if 'search-collapsed-query' in e.classes)
        icons = {icon: next(e for e in els if type(e).__name__ == 'Button' and e._props.get('icon') == icon)
                 for icon in ('expand_less', 'expand_more')}
        assert any(e.parent_slot.parent is words for e in els if type(e).__name__ == 'Label' and e.parent_slot)

        def press(el):
            with client:
                heard = [listener for listener in el._event_listeners.values() if listener.type == 'click']
                assert heard
                for listener in heard:
                    events.handle_event(listener.handler, events.GenericEventArguments(sender=el, client=client, args={}))
            return expanded._style.get('display', ''), strip._style.get('display', '')

        folded = press(icons['expand_less'])
        assert 'none' in folded[0] and 'block' in folded[1]
        opened = press(icons['expand_more'])
        assert 'block' in opened[0] and 'none' in opened[1]
        assert press(icons['expand_less']) == folded and press(words) == opened
    finally:
        set_language('he')
