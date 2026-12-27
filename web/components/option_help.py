"""The "?" beside a search option, and the short menu it opens (web).

The text is `shared/option_help.py`, the same as the desktop's. The menu is Quasar's QMenu: it
opens on a click or a tap and stays open (a tooltip on a phone shows only while the finger is
down), closes on Escape or a click outside, and gives focus back to the "?". It names the
option, says what it decides, gives one line per choice with the current one ticked, and links
to the option's section of Help in a new tab, so the search page keeps what was typed.

Counted (PostHog, through ``web/analytics.py::posthog_capture`` and the consent it applies):
``option_help_opened`` (``key``, ``page``: the route) when the menu opens, and
``option_help_learn_more`` (``key``) on its "Learn more ›" link.
"""
from __future__ import annotations

import html

from nicegui import ui

from shared import option_help as oh
from web.components.help_address import help_url
from web.components.typography import h3
from web.language_address import localized_href
from web.translations import tr

_TICK = '✓'

#: The Search page's Variants levels, each a mode of its list where the level is not a slider,
#: and Fuzzy, Variants' fourth choice: one choice, Variants, in its "?" (`for_select`'s aliases).
VARIANT_LEVELS = {'variants_extended': 'variants', 'variants_maximum': 'variants',
                  'fuzzy': 'variants'}


# A sign's code box in the popup: a shade of grey that suits the light and the dark theme.
_SIGN_BOX = ('background: rgba(128, 128, 128, .2); padding: 0 .3em; border-radius: 4px; '
             'font-family: monospace;')


def _line_html(ln: oh.Line) -> str:
    text = html.escape(tr(ln.text))
    if ln.label:
        text = f'{oh.label_html(ln, tr, _SIGN_BOX)} {text}'
    return text


def help_link(anchor: str):
    """The "?" of a dialog or a page's title: Help at its section or topic, in a new tab, so that
    what is open stays as it is. (The browser keeps F1 for its own help.)"""
    return ui.button(icon='help_outline').props(
        f'flat round dense href="{localized_href(help_url(anchor))}" target="_blank" aria-label="{tr("Help")}"'
    ).tooltip(tr('Help'))


def _page_route(client) -> str:
    """The route of the page *client* shows (``/search``), or '' when it has none."""
    try:
        return str(client.page.path)
    except Exception:
        return ''


def button(key: str, current=None, offered=None, omit=()):
    """The "?" and its menu. `current`, if given, returns the control's value, to tick it;
    `offered`, the choices the control has, in its order (`oh.Entry.lines_for`); `omit`, the
    labels of lines about something the page does not have (Joins Lab has no Tabular Search)."""
    from web.analytics import posthog_capture
    entry = oh.entry(key)
    client = ui.context.client
    name = tr(oh.HELP_BUTTON).format(name=tr(entry.name))
    # No hover tooltip: it would cover the open menu's title. The name is the aria-label.
    btn = ui.button(icon='help_outline').props('flat dense round size=sm').style(
        'color: var(--text-muted);')
    btn._props['aria-label'] = name
    btn.mark(f'option-help-{key}')
    ticks = {}
    with btn:
        menu = ui.menu()
        with menu, ui.card().classes('p-3 gap-1').style('max-width: min(360px, 92vw);'):
            ui.label(tr(entry.name)).classes('text-sm font-bold')
            ui.label(tr(entry.lead)).classes('text-sm')
            for ln in entry.lines_for(oh.WEB, offered):
                if ln.label and ln.label in omit:
                    continue
                with ui.row().classes('no-wrap items-start gap-1 w-full'):
                    if ln.value is not None:
                        ticks[ln.value] = ui.label('').classes('text-sm').style(
                            'min-width: 1em; color: var(--primary-600);')
                    ui.html(_line_html(ln)).classes('text-sm')
            learn_more = ui.link(tr(oh.LEARN_MORE) + ' ›', localized_href(help_url(entry.anchor)),
                                 new_tab=True).classes('text-sm self-end')
    learn_more.on('click', lambda: posthog_capture('option_help_learn_more', {'key': key}, client=client))

    def _tick(_event=None):
        value = current() if current is not None else None
        for v, mark in ticks.items():
            mark.set_text(_TICK if v == value else '')

    _tick()
    def _opened(event):
        if not event.value:
            return
        _tick()
        posthog_capture('option_help_opened', {'key': key, 'page': _page_route(client)}, client=client)

    menu.on_value_change(_opened)
    return btn


def for_select(select, key: str, *, aliases=None):
    """A "?" in the select's `after` slot, describing the choices the select has, and the lead
    line as its tooltip. `aliases` maps a value of the select to the choice it is described
    under."""
    aliases = aliases or {}
    known = set(oh.entry(key).values())
    offered = list(dict.fromkeys(aliases.get(v, v) for v in select.options
                                 if aliases.get(v, v) in known)) or None
    select.tooltip(tr(oh.entry(key).lead))
    with select.add_slot('after'):
        button(key, lambda: aliases.get(select.value, select.value), offered)
    return select


def heading(key: str, current=None):
    """The option's name as a small heading, with its "?" beside it."""
    with ui.row().classes('items-center gap-1 no-wrap'):
        h3(tr(oh.entry(key).name), classes='text-sm font-medium', style='color: var(--text-secondary);')
        button(key, current)


def lead(key: str) -> str:
    """The option's one line (what it decides), translated."""
    return tr(oh.entry(key).lead)


def line(key: str, match: str) -> str:
    """One line of the option's menu, translated (`oh.Entry.find`): the tooltip of the
    control it describes."""
    return tr(oh.entry(key).find(oh.WEB, match).text)


def choice_lines(key: str) -> dict:
    """Each choice's own line, translated, by value."""
    return {ln.value: tr(ln.text) for ln in oh.entry(key).lines if ln.value is not None}
