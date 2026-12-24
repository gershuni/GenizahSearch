# -*- coding: utf-8 -*-
"""A button that says what is chosen and opens the choices: "PGP: all" and an arrow down.

``choice_button`` is the button alone, for one that opens a window of its own (the libraries, the
manuscript features); ``Choice`` is one with a menu of its states. Their look is common.css's
``.gs-choice``: flat, and in the main colour while it narrows something (``say``).
"""
from __future__ import annotations

from typing import Callable

from nicegui import ui

from web.translations import tr


def choice_button(on_click: Callable | None = None, *, mark: str = '') -> ui.button:
    """The button, with nothing said yet (``say``)."""
    button = ui.button('', on_click=on_click, color=None).props(
        'flat dense no-caps icon-right=arrow_drop_down').classes('gs-choice')
    return button.mark(mark) if mark else button


def say(button: ui.button, text: str, on: bool) -> None:
    """*text* on the button, and whether it narrows something now."""
    button.set_text(text)
    button.classes(add='is-on') if on else button.classes(remove='is-on')


class Choice:
    """The button and its menu.

    Args:
        states: value -> what the button says of it ("PGP: with a record"); the first one narrows
            nothing. The menu has the part after the colon: the button has said what of.
        get: returns the value that is set.
        choose: called with the value picked (may be async), the one already set left out.
    """

    def __init__(self, states: dict, *, get: Callable, choose: Callable, mark: str):
        self._states, self._get, self._choose = states, get, choose
        self._items = {}
        self.button = choice_button(mark=mark)
        with self.button, ui.menu().classes('gs-choice-menu'):
            for value, name in states.items():
                said = tr(name).partition(': ')[2]
                self._items[value] = ui.menu_item(
                    said[:1].upper() + said[1:], on_click=lambda v=value: self._picked(v),
                ).props('role=menuitemradio').mark(f'{mark}-{value}')
        self.say()

    def _picked(self, value):
        if value != self._get():
            return self._choose(value)      # NiceGUI awaits what a handler returns

    def say(self) -> None:
        """What is set now, on the button and in the menu."""
        value = self._get()
        say(self.button, tr(self._states[value]), value != next(iter(self._states)))
        for of, item in self._items.items():
            chosen = of == value
            item.props(f'aria-checked={"true" if chosen else "false"}')
            item.classes(add='is-chosen') if chosen else item.classes(remove='is-chosen')
