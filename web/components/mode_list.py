"""The search-mode list's open menu on /search: Quasar's own items, with what this list adds.

The Catalog item's tooltip says what it searches (the desktop's is its line of the list's "?",
shared/option_help.py); the levels, Fuzzy and Regex are left out of the menu (chosen beside it);
Variants and Advanced name what is in them in smaller lines; a line above Title.
"""
from __future__ import annotations

import html
import json

#: What the Catalog item searches: its tooltip.
CATALOG_MODE_TIP = 'Search the catalogue information'


def _script_string(text: str) -> str:
    """*text* for a single-quoted script string inside a double-quoted template attribute."""
    return text.replace('\\', '\\\\').replace("'", "\\'").replace('"', '&quot;')


#: The line above the item *divider_before* names (option_slot): one item, no element of its own.
DIVIDER_STYLE = 'border-top: 1px solid rgba(128, 128, 128, .35); margin-top: 4px'


def option_slot(catalog_label: str = '', tip: str = '', hidden=(),
                captions: dict | None = None, divider_before: str = '') -> str:
    """The mode list's option slot: Quasar's own item. The item labelled *catalog_label* has *tip*
    as its tooltip (what it searches); without a label (the catalogue is not served) no item has
    one. The items at the positions *hidden* are left out of the menu (the levels, Fuzzy and
    Regex, chosen beside the list: web/pages/search_variant_choice.py::hide_choices). *captions*
    maps an item's label to smaller lines under it, split at \\n (Variants' and Advanced's: what
    is in them). The item labelled *divider_before* has a line above it (Title's: the catalogue's
    modes below it)."""
    catalog_q, divider_q = (_script_string(s) for s in (catalog_label, divider_before))
    lines = ''.join(f"<q-item-label caption v-if=\"props.opt.label === '{_script_string(label)}'\">"
                    + '<br>'.join(html.escape(line) for line in caption.split('\n'))
                    + '</q-item-label>' for label, caption in (captions or {}).items())
    return (f"<q-item v-if=\"!{json.dumps(list(hidden))}.includes(props.opt.value)\" v-bind=\"props.itemProps\""
            + (f" :style=\"props.opt.label === '{divider_q}' ? '{DIVIDER_STYLE}' : ''\""
               if divider_before else '')
            + '><q-item-section><q-item-label>{{ props.opt.label }}</q-item-label>' + lines
            + '</q-item-section>'
            + (f"<q-tooltip v-if=\"props.opt.label === '{catalog_q}'\">{html.escape(tip)}</q-tooltip>"
               if catalog_label else '')
            + '</q-item>')
