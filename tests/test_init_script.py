# -*- coding: utf-8 -*-
"""scripts/init.py, the cross-platform twin of scripts/init.ps1: it runs, prints every
section, exits 0, and its pure helpers do what the PowerShell version's lines did."""
from __future__ import annotations

import importlib.util
import os
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
SCRIPT = ROOT / 'scripts' / 'init.py'

_spec = importlib.util.spec_from_file_location('init_script', SCRIPT)
init = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(init)


def test_runs_without_gates_and_prints_every_section():
    p = subprocess.run([sys.executable, str(SCRIPT), '--no-gates'], cwd=ROOT, capture_output=True,
                       text=True, encoding='utf-8', errors='replace', timeout=60,
                       env=dict(os.environ, PYTHONUTF8='1'))
    assert p.returncode == 0, p.stderr
    for header in ('== Repo', '== Milestone', '== Open issues tracker', '== Security alerts',
                   '== Most recent working notes', '== Gates'):
        assert header in p.stdout, header
    assert 'skipped (--no-gates)' in p.stdout
    assert 'section failed' not in p.stdout


SAMPLE = (
    '# Open issues\n'
    '> **Last Updated**: 2026-12-05   one   two\n'
    '| ID | Status |\n'
    '| [GS-1] | ❌ Open |\n'
    '| [GS-2] | ⏳ check |\n'
    '| [GS-3] | ✅ Fixed |\n'
    '| [GS-4] | ❌ Open |\n'
    'legend: ❌ means open\n'
)


def test_tracker_parsing():
    t = init.parse_tracker(SAMPLE)
    assert (t['rows'], t['open'], t['pending']) == (4, 2, 1)
    assert t['newest'] == '**Last Updated**: 2026-12-05 one two'
    assert init.parse_tracker('nothing here')['newest'] is None


def test_tracker_ceiling_is_read_from_check_docs(tmp_path):
    assert init.tracker_ceiling() == 80_000 or init.tracker_ceiling() > 0
    (tmp_path / 'scripts').mkdir()
    (tmp_path / 'scripts' / 'check_docs.py').write_text("X = [('docs/OPEN_ISSUES.md', 12_345),]\n")
    assert init.tracker_ceiling(str(tmp_path)) == 12_345
    assert init.tracker_ceiling(str(tmp_path / 'nope')) == init.TRACKER_CEILING_FALLBACK


def test_private_dir_from_environment_variable():
    assert init.private_dir({'GENIZAH_PRIVATE_DIR': '/somewhere/else'}) == '/somewhere/else'


def test_private_dir_finds_a_lower_case_sibling(tmp_path, monkeypatch):
    main = tmp_path / 'GenizahSearch'
    main.mkdir()
    monkeypatch.setattr(init, 'main_checkout', lambda root=init.ROOT: str(main))
    default = tmp_path / 'GenizahSearch-private'
    assert init.private_dir({}) == str(default)          # absent: the usual name, for the "(no ...)" line
    lower = tmp_path / 'genizahsearch-private'
    lower.mkdir()
    if (tmp_path / 'GenizahSearch-private').exists():    # case-insensitive file system
        pytest.skip('case-insensitive file system')
    assert init.private_dir({}) == str(lower)
    default.mkdir()
    assert init.private_dir({}) == str(default)


def test_frontmatter_lines():
    text = ('---\nmilestone: v1\nname: x\nstatus: ok\nprogress:\n  total_phases: 3\n  other: 1\n---\n'
            'status: not frontmatter\n')
    assert init.frontmatter_lines(text) == ['milestone: v1', 'status: ok', '  total_phases: 3']


def test_link_scan_finds_a_symlink_two_levels_down(tmp_path):
    target = tmp_path / 'target'
    target.mkdir()
    (target / 'secret.txt').write_text('x')
    wt = tmp_path / 'wt'
    (wt / 'a' / 'b').mkdir(parents=True)
    try:
        os.symlink(target, wt / 'a' / 'b' / 'nli_data', target_is_directory=True)
    except (OSError, NotImplementedError):
        pytest.skip('symlinks cannot be created here')
    found, unscanned = init.scan_links(str(wt))
    assert unscanned == []
    assert len(found) == 1 and 'nli_data' in found[0] and 'SymbolicLink' in found[0]
    assert (target / 'secret.txt').exists()               # nothing followed or deleted


def test_link_scan_of_a_clean_folder_and_a_missing_one(tmp_path):
    (tmp_path / 'x').mkdir()
    assert init.scan_links(str(tmp_path)) == ([], [])
    found, unscanned = init.scan_links(str(tmp_path / 'missing'))
    assert found == [] and unscanned and 'not a folder' in unscanned[0]


def test_link_scan_reports_a_junction_at_the_root_and_never_enters_it(tmp_path, monkeypatch):
    # A Windows junction is a directory to os.path.isdir and not a link to os.path.islink;
    # only its reparse attribute tells. Simulated here through os.lstat.
    root = tmp_path / 'wt'
    (root / 'inside').mkdir(parents=True)
    real_lstat = os.lstat

    class _Junction:
        def __init__(self, st):
            self._st = st
            self.st_file_attributes = init.REPARSE_FLAG | 0x10

        def __getattr__(self, name):
            return getattr(self._st, name)

    def fake_lstat(path, *a, **kw):
        st = real_lstat(path, *a, **kw)
        return _Junction(st) if os.fspath(path) == str(root) else st

    entered = []
    real_scandir = os.scandir
    monkeypatch.setattr(init.os, 'lstat', fake_lstat)
    monkeypatch.setattr(init.os, 'scandir', lambda p='.': entered.append(os.fspath(p)) or real_scandir(p))
    found, unscanned = init.scan_links(str(root))
    assert len(found) == 1 and str(root) in found[0], (found, unscanned)
    assert 'Junction' in found[0] or 'ReparsePoint' in found[0]
    assert entered == [], 'the scan walked into the junction'


def test_worktree_roots_lists_the_worktree_folders(tmp_path):
    (tmp_path / '.git').mkdir()
    assert init.worktree_roots(str(tmp_path)) == ([], [])
    (tmp_path / '.claude' / 'worktrees' / 'one').mkdir(parents=True)
    assert init.worktree_roots(str(tmp_path)) == ([str(tmp_path / '.claude' / 'worktrees' / 'one')], [])
    (tmp_path / '.git').rmdir()
    (tmp_path / '.git').write_text('gitdir: elsewhere\n')
    assert init.worktree_roots(str(tmp_path)) == ([str(tmp_path)], [])


def test_an_unreadable_worktrees_folder_is_not_reported_as_clean(tmp_path, monkeypatch, capsys):
    (tmp_path / '.git').mkdir()
    wt = tmp_path / '.claude' / 'worktrees'
    (wt / 'one').mkdir(parents=True)
    real_scandir = os.scandir

    def denied(p='.'):
        if os.fspath(p) == str(wt):
            raise PermissionError(13, 'Access is denied', str(wt))
        return real_scandir(p)

    monkeypatch.setattr(init.os, 'scandir', denied)
    roots, unscanned = init.worktree_roots(str(tmp_path))
    assert roots == [] and len(unscanned) == 1 and str(wt) in unscanned[0]
    monkeypatch.setattr(init, 'ROOT', str(tmp_path))
    init.sec_worktree()
    printed = capsys.readouterr().out
    assert 'could not scan' in printed and 'no reparse points' not in printed


def test_a_root_whose_own_metadata_cannot_be_read_is_unscanned_and_not_entered(tmp_path, monkeypatch):
    # Unknown is not "not a link": a root that cannot be classified is never walked.
    root = tmp_path / 'wt'
    (root / 'inside').mkdir(parents=True)
    real_lstat, real_scandir = os.lstat, os.scandir
    entered = []

    def fake_lstat(path, *a, **kw):
        if os.fspath(path) == str(root):
            raise PermissionError(13, 'Access is denied', str(root))
        return real_lstat(path, *a, **kw)

    monkeypatch.setattr(init.os, 'lstat', fake_lstat)
    monkeypatch.setattr(init.os, 'scandir', lambda p='.': entered.append(os.fspath(p)) or real_scandir(p))
    found, unscanned = init.scan_links(str(root))
    assert found == [] and len(unscanned) == 1 and str(root) in unscanned[0]
    assert entered == []


def test_an_entry_whose_metadata_cannot_be_read_is_unscanned_and_not_entered(tmp_path, monkeypatch):
    import contextlib
    root = tmp_path / 'wt'
    (root / 'locked' / 'inner').mkdir(parents=True)
    (root / 'plain').mkdir()
    real_scandir = os.scandir
    entered = []

    class _Entry:
        def __init__(self, e):
            self._e, self.path, self.name = e, e.path, e.name

        def is_symlink(self):
            return self._e.is_symlink()

        def is_dir(self, follow_symlinks=True):
            return self._e.is_dir(follow_symlinks=follow_symlinks)

        def stat(self, follow_symlinks=True):
            if self.name == 'locked':
                raise PermissionError(13, 'Access is denied', self.path)
            return self._e.stat(follow_symlinks=follow_symlinks)

    @contextlib.contextmanager
    def fake_scandir(p='.'):
        entered.append(os.fspath(p))
        with real_scandir(p) as it:
            yield [_Entry(e) for e in it]

    monkeypatch.setattr(init.os, 'scandir', fake_scandir)
    found, unscanned = init.scan_links(str(root))
    assert found == []
    assert len(unscanned) == 1 and str(root / 'locked') in unscanned[0]
    assert str(root / 'locked') not in entered and str(root / 'plain') in entered
