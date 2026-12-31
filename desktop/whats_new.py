# -*- coding: utf-8 -*-
"""What is new to this user: the version they come from, the stops this copy can show and what they
have seen of them. The rules are ``shared/whats_new_tour.py``'s; this module keeps their state in the
program's settings and answers for this computer's data. It draws nothing
(``desktop/whats_new_tour.py``: the bar and the tour; ``desktop/whats_new_window.py``: the window).

``reader_state`` finds the version once, at the first start that has this module, and keeps it. It
is called before anything at startup asks the user something: a later step writes the running
version over one of the settings it reads.
"""
from __future__ import annotations

import logging
from datetime import date

from genizah_core import _read_app_config, save_app_config
from shared.whats_new_history import releases, version_key
from shared.whats_new_tour import (
    ReaderState, Stop, acknowledge, begin, by_readiness, count_day, first_state, fresh, preview_version,
    returning_state, sign, start_version, stops,
)
from version import APP_VERSION

logger = logging.getLogger("genizah." + __name__)

#: The settings key that holds ``ReaderState.to_dict()``.
STATE_KEY = 'whats_new_state'
#: Settings that only an earlier run of the program has written.
EARLIER_RUN = ('whats_new_seen', 'tips_starts', 'citation_reminder_seen', 'telemetry_first_run_shown')
#: Settings that name a version this user has had. Not ``last_dismissed_version``: it names one that
#: was offered to them.
NAMES_A_VERSION = ('whats_new_seen', 'telemetry_consent_version', 'telemetry_last_asked_version')
#: The version of a returning user whose settings name none: the desktop release before the first
#: one that keeps this state.
OTHERWISE = '12.7.0'

#: What a stop may need, each answered for this computer now.
GATES = ('passage', 'shelf', 'catalogue', 'word_positions', 'readings', 'lookalikes', 'image_scale', 'gap_tool',
         'reading_differences')


def reader_state() -> ReaderState | None:
    """The state kept in the settings; at the first call ever, the one this user begins with, kept
    from then on. A preview (``GENIZAH_WHATS_NEW_PREVIEW``) is of the coming release to a user of
    this one, whatever the settings say, and writes nothing to them.

    None while the settings file cannot be read (another program holds it): nothing is known then,
    and nothing is decided or kept. A damaged one is an earlier run's, and names no version."""
    if preview_version():
        return ReaderState(seen=APP_VERSION, since=APP_VERSION)
    cfg, problem = _read_app_config()
    if problem == 'busy':
        return None
    state = ReaderState.from_dict(cfg.get(STATE_KEY))
    if state is None:
        if problem or any(key in cfg for key in EARLIER_RUN):
            state = returning_state((cfg.get(key) for key in NAMES_A_VERSION), APP_VERSION, OTHERWISE)
        else:
            state = first_state(APP_VERSION)
        logger.info("What's New: counted from version %s", state.seen)
        save_app_config({STATE_KEY: state.to_dict()})
    return state


def is_ready(window, gate: str) -> bool:
    """Whether the data that *gate* names is in use now."""
    if gate == 'passage':
        from desktop import passage_lifecycle
        return passage_lifecycle.passage_available()
    if gate == 'shelf':
        from desktop.widgets import shelfmark_tree_picker
        return shelfmark_tree_picker.shelf_tree_service() is not None
    if gate == 'catalogue':
        return bool(getattr(window, '_catalog_offered', False))
    if gate == 'reading_differences':
        from shared.reading_differences import reading_differences_enabled
        return reading_differences_enabled() and is_ready(window, 'word_positions')
    if gate == 'word_positions':
        from shared import word_positions_service as positions
        # The service is not opened without its file: it would answer for the file that comes later.
        return positions.file_is_here() and positions.get_word_positions_service().is_available()
    if gate == 'readings':
        from shared.new_readings import open_readings
        return open_readings() is not None
    if gate == 'lookalikes':
        from shared.visual_similarity_service import get_vs_service
        return get_vs_service().is_available()
    if gate == 'image_scale':
        from shared.image_scale import image_scale_enabled
        return image_scale_enabled()
    if gate == 'gap_tool':
        from shared.gap_tool import gap_tool_enabled
        return gap_tool_enabled()
    raise ValueError(f'not a gate: {gate!r}')


class News:
    """The news for one main window, and what its user has seen of it."""

    def __init__(self, window):
        self._window = window
        self._preview = preview_version()
        self._state: ReaderState | None = None

    @property
    def running(self) -> str:
        return self._preview or APP_VERSION

    @property
    def state(self) -> ReaderState:
        """The user's state. While it cannot be read, that of a user with no news, asked for again
        the next time."""
        if self._state is None:
            self._state = reader_state()
        return self._state or first_state(self.running)

    def _keep(self, state: ReaderState) -> None:
        if self._state is None or state == self._state:
            return
        self._state = state
        if not self._preview:
            save_app_config({STATE_KEY: state.to_dict()})

    def _stops(self) -> tuple[list[Stop], list[Stop]]:
        """The stops this copy can show now, and those whose data is not here."""
        return by_readiness(stops('desktop', APP_VERSION, self._preview),
                            lambda gate: is_ready(self._window, gate))

    def shown(self) -> list[Stop]:
        return self._stops()[0]

    def fresh(self) -> list[Stop]:
        """What this user has not seen yet."""
        return fresh(self.state, self.shown())

    def for_the_bar(self) -> list[Stop]:
        """What the bar offers today, [] when it is not to show."""
        state = self.state
        if self._state is None:             # it cannot be read now
            return []
        news, today = fresh(state, self.shown()), date.today()
        self._keep(begin(state, news, today))
        return news if sign(self.state, news, today).line else []

    def bar_was_shown(self) -> None:
        self._keep(count_day(self.state, date.today()))

    def acknowledge(self) -> None:
        """The user opened the news, took the tour or closed the bar."""
        self._keep(acknowledge(self.state, self.running, *self._stops()))

    def since(self) -> str:
        """The version What's New counts from for this user: a release of the desktop, the newest
        one not above what they had (their version may be one with no news of its own)."""
        start = version_key(start_version(self.state, self.shown()))
        named = [release['version'] for release in releases('desktop')]
        return next((version for version in named if version_key(version) <= start), named[-1])
