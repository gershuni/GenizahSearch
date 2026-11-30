"""The code's comments, docstrings and test text read as documentation, not as a planning log.

Every tracked file here is published. A comment that says "D-09", "Phase 81B", "SEED-029", "Codex
round 3", "see .planning/phases/..." or "the owner ruled" tells an outside reader nothing about
what the code does, and points into records they cannot open. This test keeps such labels from
coming back into the application code and the tests.

The rule is a ratchet. `tests/code_wording_baseline.json` holds, per file, how many labels it
still carries (data, a source-text pin, or a line not yet rewritten). A file may never carry more
than its baseline, a file not in the baseline carries none, and the outward code (the
integrations and the CI workflows) carries none at all. When a file loses labels, lower its
baseline in the same change: `python tests/test_code_wording_ratchet.py --lower` lowers every
entry to today's count and refuses to raise one.

When this fails, rewrite the sentence so the fact survives without the label: state the current
behaviour, in the present tense. A planning label belongs in the private planning records.
"""
from __future__ import annotations

import json
import re
import subprocess
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parent.parent
BASELINE_PATH = REPO / 'tests' / 'code_wording_baseline.json'

# Where the rule applies: the application code, the tests, the integrations' code and the CI
# workflows. The documents are covered by tests/test_public_docs_wording.py.
SCOPE_DIRS = ('shared/', 'web/', 'desktop/', 'tests/', 'integrations/', '.github/workflows/')
TEXT_SUFFIXES = {'.py', '.js', '.mjs', '.css', '.html', '.json', '.yml', '.yaml', '.txt', '.toml',
                 '.sql', '.ps1', '.sh', '.bat', '.cfg', '.ini', '.svg'}
# Code an outside reader or client runs or reads directly: no labels at all, no baseline.
OUTWARD = ('integrations/', '.github/workflows/')
# The tests that define the labels must spell them.
EXEMPT = {
    'tests/test_code_wording_ratchet.py',
    'tests/test_public_docs_wording.py',
    'tests/code_wording_baseline.json',
}

KINDS = {
    'a decision id': re.compile(
        r'\bD-(?:\d{1,3}[a-z]?|[A-Z]{1,6}-?\d{1,2})\b|\b[Rr]uling [A-Z]\b'),
    'a phase, plan or wave number': re.compile(
        r'\b(?:Phase|Plan|Wave)[ -]\d+(?:\.\d+)?[A-Z]?\b'
        r'|\bphase \d{2,3}(?:\.\d+)?\b'
        r'|\bplans? \d{2,3}(?:\.\d+)?-\d{2}\b'),
    'a planning-record id': re.compile(r'\b(?:SEED|CERT|REL)-\d+\b|\bT-\d{2,3}-\w+'),
    'a pointer into the planning records': re.compile(
        r'\.planning/|\bdocs/plans/|\b[\w.-]*CONTEXT\.md\b|\bplan §\d'
        r'|\b(?:RESEARCH|REVIEWS|VALIDATION|VERIFICATION|UAT|ROADMAP|REQUIREMENTS|STATE|PLAN|SUMMARY)\.md\b'),
    'a history note': re.compile(
        r'as this (?:section|document|file|comment|docstring|test) (?:claimed|said)', re.I),
    'a deferred follow-ups list': re.compile(r'deferred follow-?ups?', re.I),
    'a mention of the owner': re.compile(
        r"\bthe owner\b(?!'?s? (?:column|field|id|row)\b)(?! of\b)"
        r'|\bowner ruling|\bowner-(?:reported|graded|approved|requested)\b'
        r'|(?<![\w.])\(owner(?:\)|, 20\d\d)', re.I),
    'a review round': re.compile(
        r'\b[Rr]ound[- ]\d+\b'
        r'|\bCodex (?:P[0-3]\b|HIGH|MEDIUM|LOW|review|round|finding|[Cc]ritique|R\d|#\d)'
        r'|\bR\d{1,2} (?:mitigation|BLOCKER|blocker)\b|\bMUST-FIX\b'),
}


def find_labels(text: str) -> list[tuple[int, str, str]]:
    """(line number, kind, matched text) for every planning label in ``text``."""
    found = []
    for n, line in enumerate(text.splitlines(), start=1):
        for kind, pattern in KINDS.items():
            for m in pattern.finditer(line):
                found.append((n, kind, m.group(0)))
    return found


def in_scope(path: str) -> bool:
    if path in EXEMPT:
        return False
    if '/' not in path:
        return path.endswith('.py')
    if not path.startswith(SCOPE_DIRS):
        return False
    if path.startswith('integrations/') and path.endswith('.md'):
        return False
    return Path(path).suffix.lower() in TEXT_SUFFIXES


def scope_files() -> list[str]:
    """The tracked files the rule covers (untracked scratch never counts)."""
    out = subprocess.run(['git', 'ls-files'], cwd=REPO, capture_output=True, text=True,
                         encoding='utf-8', check=True).stdout
    return sorted(p for p in out.splitlines() if in_scope(p) and (REPO / p).is_file())


def count_file(path: str) -> int:
    try:
        text = (REPO / path).read_text(encoding='utf-8-sig')
    except UnicodeDecodeError:
        return 0
    return len(find_labels(text))


def current_counts() -> dict[str, int]:
    counts = {}
    for path in scope_files():
        n = count_file(path)
        if n:
            counts[path] = n
    return counts


def load_baseline() -> dict[str, int]:
    return json.loads(BASELINE_PATH.read_text(encoding='utf-8'))['files']


def ratchet_problems(counts: dict[str, int], baseline: dict[str, int],
                     existing: set[str]) -> list[str]:
    """What breaks the ratchet: growth, a new labelled file, a label in outward code, or a
    baseline left above today's count."""
    problems = []
    for path, n in sorted(counts.items()):
        allowed = baseline.get(path, 0)
        if path.startswith(OUTWARD):
            problems.append(f'{path}: {n} planning label(s) in outward code, which allows none')
        elif n > allowed:
            problems.append(f'{path}: {n} planning label(s), baseline allows {allowed}')
    for path, allowed in sorted(baseline.items()):
        if path.startswith(OUTWARD):
            problems.append(f'{path}: outward code may not have a baseline entry')
        elif path not in existing:
            problems.append(f'{path}: in the baseline but no longer a tracked file in scope; '
                            f'remove the entry')
        elif counts.get(path, 0) < allowed:
            problems.append(f'{path}: down to {counts.get(path, 0)} from {allowed}; lower the '
                            f'baseline (python tests/test_code_wording_ratchet.py --lower)')
    return problems


# --- the guard can fail ----------------------------------------------------------------------

@pytest.mark.parametrize('sample, kind', [
    ('# Resolution report table (D-04)', 'a decision id'),
    ('# per D-NEW-7 the fan-out stays bounded', 'a decision id'),
    ('of the SAME work, ruling F) and needs', 'a decision id'),
    ('# Validate fail-closed (T-110-06).', 'a planning-record id'),
    ('# (the tree never holds a LOCAL id, plan §10.4)', 'a pointer into the planning records'),
    ('# MUST-FIX 94-04-D: optional hydration', 'a review round'),
    ('# Phase 115: emit the signal on the success path only', 'a phase, plan or wave number'),
    ('Sites enumerated per the phase 85 audit (plan 85-04).', 'a phase, plan or wave number'),
    ('# SEED-008 guard', 'a planning-record id'),
    ('see .planning/phases/81B', 'a pointer into the planning records'),
    ('(docs/plans/BLAU_DICTIONARY_PLAN.md, section 6.3)', 'a pointer into the planning records'),
    ('Design intent (per 136-CONTEXT.md)', 'a pointer into the planning records'),
    ('as this comment said until 2026-09-08', 'a history note'),
    ('## Deferred follow-ups', 'a deferred follow-ups list'),
    ('# Wording approved by the owner (2026-10-18).', 'a mention of the owner'),
    ('# Sorted by a column (owner ruling D4).', 'a mention of the owner'),
    ('(owner, 2026-09-06: the menu has two entries)', 'a mention of the owner'),
    ('# sorted by the folio (owner)', 'a mention of the owner'),
    ('# Codex round 4: a timed-out wait keeps its reference', 'a review round'),
    ('(Codex P2, PR #334)', 'a review round'),
    ('# R9 mitigation: cap the batch', 'a review round'),
])
def test_each_label_kind_is_caught(sample, kind):
    assert kind in {k for _, k, _ in find_labels(sample)}


def test_ordinary_wording_is_not_caught():
    clean = ('# The owner of the list may edit it; the owner column is a uuid. GS-312 is open.\n'
             '# phase 1 of startup reads the catalogue; round(x, 2); UTF-8; ISO-8601; T-S 12.123.\n'
             'x = D - 1  # a two-phase build; D-Bus; d-b; r2 = r1 + 1; ENA 2.1; Codex as a client\n'
             'getattr(getattr(owner, "meta_mgr", None), "ids", None); f(owner)\n'
             '"""Rounds to 2 places. The plan is a dict; the wave of requests is bounded."""\n')
    assert find_labels(clean) == []


@pytest.mark.parametrize('counts, baseline, existing, expect', [
    ({'web/a.py': 3}, {'web/a.py': 3}, {'web/a.py'}, None),
    ({'web/a.py': 4}, {'web/a.py': 3}, {'web/a.py'}, 'baseline allows 3'),
    ({'web/new.py': 1}, {}, {'web/new.py'}, 'baseline allows 0'),
    ({'web/a.py': 2}, {'web/a.py': 3}, {'web/a.py'}, 'lower the baseline'),
    ({}, {'web/gone.py': 2}, set(), 'no longer a tracked file'),
    ({'integrations/mcp/smoke_test.py': 1}, {'integrations/mcp/smoke_test.py': 1},
     {'integrations/mcp/smoke_test.py'}, 'outward code'),
])
def test_the_ratchet_logic(counts, baseline, existing, expect):
    problems = ratchet_problems(counts, baseline, existing)
    if expect is None:
        assert problems == []
    else:
        assert any(expect in p for p in problems), problems


# --- the guard itself ------------------------------------------------------------------------

def test_the_scope_is_not_empty():
    files = scope_files()
    assert len(files) > 800, f'only {len(files)} files in scope: did a directory move?'
    for d in ('shared/', 'web/', 'desktop/', 'tests/'):
        assert any(f.startswith(d) for f in files), f'no tracked files under {d}'


def test_no_file_gains_planning_labels():
    counts = current_counts()
    baseline = load_baseline()
    problems = ratchet_problems(counts, baseline, set(scope_files()))
    if problems:
        detail = []
        for path, n in sorted(counts.items()):
            if n > baseline.get(path, 0) or path.startswith(OUTWARD):
                text = (REPO / path).read_text(encoding='utf-8-sig')
                detail += [f'  {path}:{ln}: {kind} ({m!r})' for ln, kind, m in find_labels(text)]
        pytest.fail('Planning labels in code or tests; rewrite each sentence so the fact stands '
                    'without the label:\n' + '\n'.join(problems + detail[:200]))


def _lower() -> int:
    """Lower every baseline entry to today's count; never raise one."""
    counts = current_counts()
    data = json.loads(BASELINE_PATH.read_text(encoding='utf-8'))
    old = data['files']
    raised = sorted(p for p, n in counts.items() if n > old.get(p, 0))
    if raised:
        print('refusing: these files carry more labels than their baseline:\n  '
              + '\n  '.join(f'{p}: {counts[p]} > {old.get(p, 0)}' for p in raised))
        return 1
    data['files'] = {p: n for p, n in sorted(counts.items()) if n}
    BASELINE_PATH.write_text(json.dumps(data, indent=1, ensure_ascii=False) + '\n',
                             encoding='utf-8', newline='\n')
    print(f'baseline: {sum(old.values())} -> {sum(data["files"].values())} labels in '
          f'{len(data["files"])} files')
    return 0


if __name__ == '__main__':
    if sys.argv[1:] == ['--lower']:
        raise SystemExit(_lower())
    print(__doc__)
    raise SystemExit(2)
