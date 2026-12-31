# -*- coding: utf-8 -*-
"""Every string of the desktop Joins Lab is bilingual, and so are the ones that lead to it.

1. Every tr() of the lab's modules (desktop/join_workbench.py and desktop/joins_*.py) has its key in
   genizah_translations.TRANSLATIONS, and no file is left out.
2. The words of the buttons elsewhere that open it: in TRANSLATIONS, and tr()-wrapped in the host files
   (genizah_app.py / desktop/result_dialog.py / desktop/corrections_ui.py). Only those keys: the host files hold
   hundreds of older tr() calls.
"""
import ast
import pathlib

DESKTOP = pathlib.Path(__file__).parent.parent / "desktop"
LAB = [DESKTOP / "join_workbench.py", *sorted(DESKTOP.glob("joins_*.py"))]

#: The words that lead to the lab, and the file each stands in.
HOST_KEYS = {"Find joins": ("genizah_app.py", "desktop/viewer_bars.py"),
             "find joins in joins lab": ("desktop/corrections_ui.py",)}


def _extract_tr_keys(source: str) -> list:
    """Return [(key_string, lineno), ...] for every tr("...") literal call in source."""
    tree = ast.parse(source)
    keys = []
    for node in ast.walk(tree):
        if (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id == "tr"
            and node.args
            and isinstance(node.args[0], ast.Constant)
            and isinstance(node.args[0].value, str)
        ):
            keys.append((node.args[0].value, node.lineno))
    return keys


def test_the_labs_files_are_all_read():
    names = {path.stem for path in LAB}
    assert {"join_workbench", "joins_pane", "joins_find", "joins_fill_form", "joins_search_form", "joins_results", "joins_filters",
            "joins_compare", "joins_fragment_panel", "joins_page_pane", "joins_start", "joins_parts", "joins_sentence"} <= names


def test_every_string_of_the_lab_is_translated():
    from shared.genizah_translations import TRANSLATIONS
    missing = [f"{path.name}:{lineno} {key!r}" for path in LAB
               for key, lineno in _extract_tr_keys(path.read_text(encoding="utf-8")) if key not in TRANSLATIONS]
    assert not missing, "tr() keys that TRANSLATIONS does not have:\n" + "\n".join(missing)


def test_the_words_kept_in_tables_are_translated():
    """The names of buttons and ticks that stand in a table and are translated when they are drawn."""
    from desktop import joins_fill_form, joins_pane, joins_parts, joins_start
    from shared import torn_lines
    from shared.genizah_translations import TRANSLATIONS
    words = {word for _value, word in joins_parts.MarkButtons.MARKS}
    words |= {name for _side, name in joins_fill_form.SIDES}
    words |= {word for _key, name, tip in joins_fill_form.OPTIONS for word in (name, tip)}
    words |= {note for _shelf, _sid, note in joins_start.EXAMPLES}
    words |= set(joins_pane.ORDER_NAMES.values()) | set(joins_fill_form.EDGES.values())
    words |= {torn_lines.WORDS_LIMIT, torn_lines.PLACES_LIMIT}
    assert sorted(word for word in words if word not in TRANSLATIONS) == []


def test_the_buttons_that_open_the_lab_are_translated():
    from shared.genizah_translations import TRANSLATIONS
    for key, files in HOST_KEYS.items():
        assert key in TRANSLATIONS, key
        for name in files:
            source = (DESKTOP.parent / name).read_text(encoding="utf-8")
            assert f'tr("{key}")' in source or f"tr('{key}')" in source, (key, name)
