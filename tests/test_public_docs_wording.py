"""The outward-facing documents read as documentation, not as a planning log.

Everything in this repository is published. The research skill, the integrations, the Search API
reference and the front-page documents are read by researchers, outside developers and AI agents,
who get nothing from a planning label ("D-09", "Phase 81B", "SEED-029"), a pointer into the planning
records, a history note ("as this section claimed until ..."), a list of the team's deferred
follow-ups, or a mention of "the owner". These were cleaned out on 2026-11-30; this test keeps them
from coming back.

When it fails, rewrite the sentence so the fact survives without the label: state the current
behaviour, in the present tense. A planning label belongs in the private planning records, never here.
"""
from __future__ import annotations

import re
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parent.parent

# The documents an outside reader opens: files, or folders read recursively.
OUTWARD = (
    'skills/cairo-genizah-research',
    'integrations',
    'docs/SEARCH_API.md',
    'README.md',
    'CONTRIBUTING.md',
    'AGENTS.md',
)
TEXT_SUFFIXES = {'.md', '.py', '.json', '.txt', '.toml', '.yaml', '.yml'}

FORBIDDEN = {
    'a decision id': re.compile(r'\bD-\d{1,3}[a-z]?\b'),
    'a phase, plan or wave number': re.compile(r'\b(?:Phase|Plan|Wave) \d+(?:\.\d+)?[A-Z]?\b'),
    'a planning-record id': re.compile(r'\b(?:SEED|CERT|REL)-\d+\b'),
    'a pointer into the planning records': re.compile(r'\.planning/|\b\d{2,3}-CONTEXT\.md\b'),
    'a history note': re.compile(r'as this (?:section|document|file) (?:claimed|said)', re.I),
    'a deferred follow-ups list': re.compile(r'deferred follow-?ups?', re.I),
    'a mention of the owner': re.compile(r'\bthe owner\b|\bowner ruling', re.I),
}


def _outward_files() -> list[Path]:
    files: list[Path] = []
    for rel in OUTWARD:
        path = REPO / rel
        if path.is_file():
            files.append(path)
        elif path.is_dir():
            files.extend(p for p in sorted(path.rglob('*'))
                         if p.is_file() and p.suffix in TEXT_SUFFIXES and '__pycache__' not in p.parts)
    return files


def find_labels(text: str) -> list[tuple[int, str, str]]:
    """(line number, kind, matched text) for every forbidden label in ``text``."""
    found = []
    for n, line in enumerate(text.splitlines(), start=1):
        for kind, pattern in FORBIDDEN.items():
            for m in pattern.finditer(line):
                found.append((n, kind, m.group(0)))
    return found


def test_the_outward_set_is_not_empty():
    files = _outward_files()
    assert len(files) > 20, f'only {len(files)} outward files found: a path in OUTWARD moved?'
    for rel in OUTWARD:
        assert (REPO / rel).exists(), f'{rel} no longer exists: update OUTWARD'


@pytest.mark.parametrize('sample, kind', [
    ('## Configuration (D-09 — env wins over CLI)', 'a decision id'),
    ('Per Phase 80 D-04, the array is always present', 'a phase, plan or wave number'),
    ('closed by SEED-029', 'a planning-record id'),
    ('see .planning/phases/81B', 'a pointer into the planning records'),
    ('as this section claimed until 2026-09-08', 'a history note'),
    ('## Deferred follow-ups', 'a deferred follow-ups list'),
    ('the owner decided', 'a mention of the owner'),
])
def test_each_label_kind_is_caught(sample, kind):
    assert kind in {k for _, k, _ in find_labels(sample)}


def test_ordinary_wording_is_not_caught():
    clean = ('The GENIZAH_API_BASE environment variable overrides --base-url. '
             'T-S 12.123 is a Cambridge fragment; UTF-8 text; ISO-8601 dates; a two-phase build.')
    assert find_labels(clean) == []


def test_outward_documents_carry_no_planning_labels():
    problems = []
    for path in _outward_files():
        text = path.read_text(encoding='utf-8-sig')
        for n, kind, match in find_labels(text):
            problems.append(f'{path.relative_to(REPO).as_posix()}:{n}: {kind} ({match!r})')
    assert not problems, (
        'Planning labels in outward documents; rewrite the sentence so the fact stands without '
        'them:\n' + '\n'.join(problems))
