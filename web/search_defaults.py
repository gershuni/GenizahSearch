# -*- coding: utf-8 -*-
"""What a new search opens with, as a visitor sets it on the Settings page.

Each default has its own key in the visitor's storage. The keys the pages keep as they are used
(``search_mode``, ``search_preset``, ``search_sources``) are never written here. A default never
set is absent, and the page then opens as it did before Settings had defaults: the last search's
mode, all the transcriptions, and Parallels Search's own choices.

* ``default_search_mode``: a page mode of /search (``web/search_bootstrap.py`` decides when it
  applies: a page with nothing to restore, a ``q=`` link without ``mode=``, and New Search). The
  levels and Fuzzy are page modes (``web/pages/search_variant_choice.py``). With the slider, the
  three levels are the one Variants mode, at the slider's last position.
* ``default_search_sources``: the Transcriptions selector on a new search, where the scholarly
  transcriptions are served to the visitor (``web/editions_assets.py``).
* ``default_parallels_method`` and ``default_passage_width|length|depth``: Parallels Search's
  method and letter-level options on a page that does not restore a search's own.

No NiceGUI import: ``tests/test_search_defaults.py`` checks it directly.
"""
from __future__ import annotations

from typing import Callable, Dict, Iterable, Optional

#: The Settings choice that sets nothing: the page opens as it does without a default.
LAST = 'last'

#: The Search mode choices, in their order (English; the page translates them). LAST is
#: "As last used". The levels are Variants' three; Fuzzy and Advanced (& ) as the list names them.
SEARCH_MODES = (
    (LAST, 'As last used'),
    ('exact', 'Exact'),
    ('variants', 'Variants · Basic'),
    ('variants_extended', 'Variants · Extended'),
    ('variants_maximum', 'Variants · Maximum'),
    ('fuzzy', 'Fuzzy'),
    ('responsa', 'Advanced'),
)
#: The same with the slider: one Variants choice, at the slider's last position.
SEARCH_MODES_SLIDER = (
    (LAST, 'As last used'),
    ('exact', 'Exact'),
    ('variants', 'Variants'),
    ('fuzzy', 'Fuzzy'),
    ('responsa', 'Advanced'),
)
_LEVELS_UNDER_SLIDER = ('variants_extended', 'variants_maximum')

#: Parallels Search's choices, value -> English label, in its page's order
#: (``web/pages/parallels.py``), and the value each starts with there (``PAGE_START``).
PARALLELS_METHODS = (('passage', 'Letter-level search'), ('chunk', 'Chunk search (slower)'))
PASSAGE_AXES = (
    ('width', 'Match width', 'match_width',
     (('standard-40', 'Narrow (near-exact)'), ('wide-40', 'Medium width'), ('wider-40', 'Wide width'),
      ('widest-40', 'Very wide'), ('max-40', 'Maximal (may add noise)'))),
    ('length', 'Passage length', 'passage_length',
     (('normal', 'Normal passages'), ('short', 'Also short passages'),
      ('very_short', 'Also very short passages'), ('long', 'Only long passages'))),
    ('depth', 'Search depth', 'search_depth',
     (('normal', 'Normal (fast)'), ('deep', 'Deep (slower, more witnesses)'),
      ('deepest', 'Deepest (slowest, most)'))),
)

PAGE_START = {'method': 'passage', 'width': 'widest-40', 'length': 'normal', 'depth': 'normal'}

MODE_KEY = 'default_search_mode'
SOURCES_KEY = 'default_search_sources'
METHOD_KEY = 'default_parallels_method'
AXIS_KEYS = {axis: f'default_passage_{axis}' for axis, *_rest in PASSAGE_AXES}
#: Every key this module keeps ("Restore default settings" removes them).
KEYS = (MODE_KEY, SOURCES_KEY, METHOD_KEY) + tuple(AXIS_KEYS.values())


def _storage():
    from web.safe_storage import safe_user_get, safe_user_set
    return safe_user_get, safe_user_set


def mode_choices(use_slider: bool) -> Dict[str, str]:
    """The Search mode choices, value -> English label."""
    return dict(SEARCH_MODES_SLIDER if use_slider else SEARCH_MODES)


def checked_mode(value, *, use_slider: bool) -> Optional[str]:
    """*value* as a page mode to open with, or None (nothing set, or not a choice). A level saved
    while the levels were shown is Variants under the slider."""
    if use_slider and value in _LEVELS_UNDER_SLIDER:
        value = 'variants'
    if value == LAST or value not in mode_choices(use_slider):
        return None
    return value


def default_mode(*, use_slider: bool, get: Optional[Callable] = None) -> Optional[str]:
    """This visitor's default Search mode, or None when they have not set one."""
    get = get or _storage()[0]
    return checked_mode(get(MODE_KEY, None), use_slider=use_slider)


def default_sources(offered: Iterable[str], get: Optional[Callable] = None) -> str:
    """This visitor's default Transcriptions choice among *offered*, else 'all'."""
    get = get or _storage()[0]
    value = get(SOURCES_KEY, None)
    return value if value in set(offered) else 'all'


def parallels_defaults(get: Optional[Callable] = None) -> Dict[str, str]:
    """Parallels Search's defaults this visitor has set, by name: ``method`` and each
    letter-level axis (``width``, ``length``, ``depth``), only those set and valid."""
    get = get or _storage()[0]
    out = {}
    method = get(METHOD_KEY, None)
    if method in dict(PARALLELS_METHODS):
        out['method'] = method
    for axis, _label, _help, choices in PASSAGE_AXES:
        value = get(AXIS_KEYS[axis], None)
        if value in dict(choices):
            out[axis] = value
    return out


def set_default(key: str, value, put: Optional[Callable] = None) -> bool:
    """Keep *value* under *key* (one of ``KEYS``). LAST, None, All for the transcriptions and a
    Parallels choice the page starts with anyway remove the default, so a visitor who keeps what
    the page offers follows the page if it changes."""
    if key not in KEYS:
        raise KeyError(key)
    put = put or _storage()[1]
    unset = value in (None, LAST) or (key == SOURCES_KEY and value == 'all')
    if key == METHOD_KEY:
        unset = unset or value == PAGE_START['method']
    for axis, axis_key in AXIS_KEYS.items():
        if key == axis_key:
            unset = unset or value == PAGE_START[axis]
    return put(key, None if unset else value)


def clear_defaults(put: Optional[Callable] = None) -> None:
    """Remove every default (Settings' "Restore default settings")."""
    put = put or _storage()[1]
    for key in KEYS:
        put(key, None)
