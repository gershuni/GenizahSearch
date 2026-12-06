# -*- coding: utf-8 -*-
"""
The translation table against its callers.

1. A Hebrew value names the same placeholders as its English key. Callers fill a
   placeholder by `.format(...)` or `.replace('{N}', ...)` on whatever `tr()` returned, so a
   value that spells `{N}` as a bare `N` showed Hebrew readers a literal "N" (the Joins Lab's
   "{N} candidates added to ..."), and one that drops a placeholder loses the number.
2. Every literal `tr('...')` in web/ has an entry: a key with none shows English on the
   Hebrew site.
"""
import ast
import re
from pathlib import Path

from shared.genizah_translations import TRANSLATIONS

ROOT = Path(__file__).resolve().parent.parent
PLACEHOLDER = re.compile(r'\{[^{}\s]*\}')

#: Entries whose value names other placeholders than its key, on purpose. Each says why.
PLACEHOLDER_EXCEPTIONS = {
    # The singular: the caller picks this key only for n == 1, and Hebrew says "one line"
    # in words ("שורה אחת"), never "1 שורה".
    '{n} line',
}


def _placeholders(text: str) -> list:
    return sorted(PLACEHOLDER.findall(text))


def test_every_value_names_the_placeholders_of_its_key():
    bad = {key: value for key, value in TRANSLATIONS.items()
           if key not in PLACEHOLDER_EXCEPTIONS
           and _placeholders(key) != _placeholders(value)}
    assert not bad, bad


def test_the_exceptions_are_still_entries_that_differ():
    for key in PLACEHOLDER_EXCEPTIONS:
        assert key in TRANSLATIONS, key
        assert _placeholders(key) != _placeholders(TRANSLATIONS[key]), (
            f'{key!r} now matches its key: take it out of PLACEHOLDER_EXCEPTIONS')


def _literal_tr_keys():
    """(path, line, key) for each `tr('literal')` in web/ (adjacent literals are one)."""
    for path in sorted((ROOT / 'web').rglob('*.py')):
        tree = ast.parse(path.read_text(encoding='utf-8'), filename=str(path))
        for node in ast.walk(tree):
            if (isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
                    and node.func.id == 'tr' and node.args
                    and isinstance(node.args[0], ast.Constant)
                    and isinstance(node.args[0].value, str)):
                yield path.relative_to(ROOT).as_posix(), node.lineno, node.args[0].value


def test_the_scan_finds_the_web_strings():
    keys = {key for _path, _line, key in _literal_tr_keys()}
    assert len(keys) > 1000, len(keys)
    assert 'Leave Full Manuscript View or finish editing to print one page' in keys


def test_every_literal_tr_key_in_web_has_an_entry():
    missing = [f'{path}:{line}: {key!r}' for path, line, key in _literal_tr_keys()
               if key not in TRANSLATIONS]
    assert not missing, '\n'.join(missing)
