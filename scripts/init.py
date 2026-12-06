# -*- coding: utf-8 -*-
"""Session-start orientation for GenizahSearch, for any platform. Run this instead of reading docs.

Prints, in one screen: repo state, the worktree-link check, milestone state (from the
private repository, when it is checked out), the open-issues tracker's size and newest entry,
the security alerts of the public repository, the most recent working notes, and the exit
code of every gate. Stdlib only; runs on Linux, macOS and Windows.

Its twin is scripts/init.ps1 (PowerShell): change both together.

    python scripts/init.py
    python scripts/init.py --no-gates     # skip the alerts and the gate run (faster)

It reports; it does not gate. The exit code is 0 even when a gate fails, and no section
raises on a missing file: each degrades to a one-line note.
"""
from __future__ import annotations

import argparse
import datetime as _dt
import importlib.util
import os
import re
import shutil
import subprocess
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

# scripts/check_docs.py CONTEXT_BUDGET holds the ceiling; this literal is the fallback
# for when that file cannot be read.
TRACKER_CEILING_FALLBACK = 80_000
ALERTS_TIMEOUT = 20      # seconds; a timeout is "NOT CHECKED", never a pass
GATE_TIMEOUT = 600

FRONTMATTER_KEYS = re.compile(
    r'^(milestone|milestone_name|status|stopped_at|last_activity'
    r'|  (total_phases|completed_phases|total_plans|completed_plans|percent))'
)
ROW_RE = re.compile(r'^\| \[GS-\d+\]')           # rows, not the status legend
LAST_UPDATED_RE = re.compile(r'^>\s*\*\*Last Updated')
OPEN_MARK = '❌'
PENDING_MARK = '⏳'
REPARSE_FLAG = 0x400                             # FILE_ATTRIBUTE_REPARSE_POINT

_COLORS = {'cyan': '36', 'white': '97', 'red': '31', 'green': '32', 'yellow': '33',
           'gray': '90', 'darkgray': '90'}
_use_color = False


def out(text: str = '', color: str | None = None) -> None:
    if color and _use_color:
        text = '\033[%sm%s\033[0m' % (_COLORS[color], text)
    print(text)


def section(title: str) -> None:
    out()
    out('== ' + title + ' ' + '=' * max(0, 58 - len(title)), 'cyan')


def run(cmd: list[str], cwd: str = ROOT, timeout: float | None = 30) -> tuple[int | None, str]:
    """Run a command; (exit code, stdout+stderr). Exit code None: it could not run or timed out."""
    env = dict(os.environ, PYTHONUTF8='1')
    try:
        p = subprocess.run(cmd, cwd=cwd, capture_output=True, text=True, encoding='utf-8',
                           errors='replace', timeout=timeout, env=env)
    except subprocess.TimeoutExpired:
        return None, 'timed out after %s s' % timeout
    except OSError as e:
        return None, str(e)
    return p.returncode, (p.stdout or '') + (p.stderr or '')


def git(*args: str) -> str | None:
    code, text = run(['git', *args], timeout=30)
    return text.strip() if code == 0 else None


# ---------------------------------------------------------------- helpers ----

def tracker_ceiling(root: str = ROOT) -> int:
    """The tracker's byte ceiling from scripts/check_docs.py (parsed, not imported)."""
    try:
        with open(os.path.join(root, 'scripts', 'check_docs.py'), encoding='utf-8') as fh:
            m = re.search(r"\(\s*'docs/OPEN_ISSUES\.md'\s*,\s*([\d_]+)\s*\)", fh.read())
        if m:
            return int(m.group(1).replace('_', ''))
    except (OSError, ValueError):
        pass
    return TRACKER_CEILING_FALLBACK


def parse_tracker(text: str) -> dict:
    """Open marks, checks needed, rows and the newest ('Last Updated') entry from tracker text."""
    lines = text.splitlines()
    rows = [ln for ln in lines if ROW_RE.match(ln)]
    newest = None
    for ln in lines:
        if LAST_UPDATED_RE.match(ln):
            newest = re.sub(r'\s+', ' ', re.sub(r'^>\s*', '', ln))
            if len(newest) > 400:
                newest = newest[:400] + ' ...'
            break
    return {
        'rows': len(rows),
        'open': sum(OPEN_MARK in r for r in rows),
        'pending': sum(PENDING_MARK in r for r in rows),
        'newest': newest,
    }


def main_checkout(root: str = ROOT) -> str:
    """The main checkout: the parent of the git common dir (same answer from a worktree)."""
    common = git('rev-parse', '--path-format=absolute', '--git-common-dir')
    if common:
        return os.path.dirname(os.path.normpath(common))
    return root


def private_dir(env: dict | None = None, root: str = ROOT) -> str:
    """GENIZAH_PRIVATE_DIR, else the GenizahSearch-private sibling of the main checkout
    (a lower-case sibling too: case-sensitive file systems)."""
    env = os.environ if env is None else env
    if env.get('GENIZAH_PRIVATE_DIR'):
        return env['GENIZAH_PRIVATE_DIR']
    parent = os.path.dirname(main_checkout(root))
    for name in ('GenizahSearch-private', 'genizahsearch-private'):
        cand = os.path.join(parent, name)
        if os.path.isdir(cand):
            return cand
    return os.path.join(parent, 'GenizahSearch-private')


def frontmatter_lines(text: str) -> list[str]:
    """The milestone keys from the first 40 lines' '---' frontmatter."""
    found, in_fm = [], False
    for ln in text.splitlines()[:40]:
        if re.match(r'^---\s*$', ln):
            if in_fm:
                break
            in_fm = True
            continue
        if in_fm and FRONTMATTER_KEYS.match(ln):
            found.append(ln)
    return found


def _is_link(entry: 'os.DirEntry') -> str | None:
    """'SymbolicLink', 'Junction' / 'ReparsePoint' or None; never follows the entry.

    Raises OSError when the entry's own metadata cannot be read: unknown is not "not a link",
    and the caller records it as unscanned."""
    if entry.is_symlink():
        return 'SymbolicLink'
    attrs = getattr(entry.stat(follow_symlinks=False), 'st_file_attributes', 0)
    if attrs & REPARSE_FLAG:
        return 'Junction' if getattr(os.path, 'isjunction', lambda p: False)(entry.path) else 'ReparsePoint'
    return None


def _root_link_kind(path: str) -> str | None:
    """The same answer as `_is_link`, for a path that is not a scandir entry.

    A Windows junction is a directory to `os.path.isdir` and not a link to `os.path.islink`;
    only the reparse attribute of its own (unfollowed) stat tells. Raises OSError when that
    stat cannot be read."""
    if os.path.islink(path):
        return 'SymbolicLink'
    attrs = getattr(os.lstat(path), 'st_file_attributes', 0)
    if attrs & REPARSE_FLAG:
        return 'Junction' if getattr(os.path, 'isjunction', lambda p: False)(path) else 'ReparsePoint'
    return None


def scan_links(root: str) -> tuple[list[str], list[str]]:
    """Every symlink / junction / reparse point under `root`, to any depth, never entered.

    Returns (findings, unscanned). A folder that cannot be read goes to `unscanned`:
    an incomplete scan is never a clean one. Reads only; changes nothing."""
    found: list[str] = []
    unscanned: list[str] = []
    if not os.path.isdir(root) and not os.path.islink(root):
        return found, ['%s: not a folder' % root]
    try:
        kind = _root_link_kind(root)
    except OSError as e:                         # cannot tell what the root is: do not walk it
        return found, ['%s: %s' % (root, e)]
    if kind:                                     # the root itself is a link: report it, never enter it
        try:
            target = os.readlink(root)
        except OSError:
            target = '(target unknown)'
        return ['  %s  [%s] -> %s' % (root, kind, target)], unscanned
    stack = [root]
    while stack:
        d = stack.pop()
        try:
            with os.scandir(d) as it:
                entries = list(it)
        except OSError as e:
            unscanned.append('%s: %s' % (d, e))
            continue
        for e in entries:
            try:
                kind = _is_link(e)
            except OSError as err:               # unclassified: neither reported clean nor entered
                unscanned.append('%s: %s' % (e.path, err))
                continue
            if kind:
                try:
                    target = os.readlink(e.path)
                except OSError:
                    target = '(target unknown)'
                found.append('  %s  [%s] -> %s' % (e.path, kind, target))
            else:
                try:
                    if e.is_dir(follow_symlinks=False):
                        stack.append(e.path)
                except OSError as err:
                    unscanned.append('%s: %s' % (e.path, err))
    return sorted(found), unscanned


def worktree_roots(root: str = ROOT) -> tuple[list[str], list[str]]:
    """(roots, unscanned): this folder in a linked worktree (its .git is a FILE), else each
    folder under .claude/worktrees. No such folder is no roots; one that cannot be listed goes
    to `unscanned`, because worktrees nobody looked at are not clean ones."""
    if os.path.isfile(os.path.join(root, '.git')):
        return [root], []
    wt = os.path.join(root, '.claude', 'worktrees')
    try:
        with os.scandir(wt) as it:
            return sorted(e.path for e in it if e.is_dir(follow_symlinks=False) or e.is_symlink()), []
    except FileNotFoundError:
        return [], []
    except OSError as e:
        return [], ['%s: %s' % (wt, e)]


# --------------------------------------------------------------- sections ----

def sec_repo() -> None:
    section('Repo')
    branch = git('rev-parse', '--abbrev-ref', 'HEAD') or '(unknown: not a git checkout?)'
    status = git('status', '--porcelain')
    dirty = status.splitlines() if status else []
    out('branch      : %s' % branch)
    out('uncommitted : %d file(s)' % len(dirty))
    if 0 < len(dirty) <= 12:
        for ln in dirty:
            out('              ' + ln)
    out('recent commits:')
    for ln in (git('log', '--oneline', '-5') or '').splitlines():
        out('  ' + ln)


def sec_worktree() -> None:
    is_wt = os.path.isfile(os.path.join(ROOT, '.git'))
    wt_dir = os.path.join(ROOT, '.claude', 'worktrees')
    if not (is_wt or os.path.isdir(wt_dir)):
        return
    section('Worktree links')
    found: list[str] = []
    roots, unscanned = worktree_roots(ROOT)
    for r in roots:
        f, u = scan_links(r)
        found += f
        unscanned += u
    if is_wt:
        out('  linked worktree: ' + ROOT)
    else:
        out('  main checkout; scanned .claude/worktrees/*')
    if found or unscanned:
        out()
        for text in (
            "  !!! WARNING: reparse point(s) in a worktree, or folder(s) the scan could not read.",
            "  !!! Do NOT 'git worktree remove --force' or 'rm -rf' the worktree that holds them: both",
            "  !!! walk a junction INTO ITS TARGET (2026-11-04: the main checkout's nli_data/ and",
            "  !!! fgp_data/ were emptied that way). Remove each link with 'cmd /c rmdir <path>' (no /S),",
            "  !!! then copy the sidecar under %LOCALAPPDATA%\\GenizahSearchPro\\data\\<dir>\\ instead",
            "  !!! (CLAUDE.md, How to work here). A 'could not scan' line = unchecked until it is fixed.",
        ):
            out(text, 'red')
        for ln in found:
            out(ln, 'red')
        for u in unscanned:
            out('  could not scan ' + u, 'red')
    else:
        out("  no reparse points. A worktree never links to the main checkout's data: copy a sidecar", 'darkgray')
        out('  under %LOCALAPPDATA%\\GenizahSearchPro\\data\\<dir>\\ or set GENIZAH_FJMS_DB_PATH (ENV_VARS.md).',
            'darkgray')


def sec_milestone() -> None:
    state_md = os.path.join(private_dir(), '.planning', 'STATE.md')
    section('Milestone (private repository: .planning/STATE.md frontmatter)')
    try:
        with open(state_md, encoding='utf-8', errors='replace') as fh:
            head = ''.join(fh.readlines()[:40])
    except OSError:
        out('  (no %s)' % state_md)
        return
    for ln in frontmatter_lines(head):
        out('  ' + ln)


def sec_tracker() -> None:
    section('Open issues tracker')
    path = os.path.join(ROOT, 'docs', 'OPEN_ISSUES.md')
    try:
        with open(path, encoding='utf-8', errors='replace') as fh:
            text = fh.read()
        size = os.path.getsize(path)
    except OSError:
        out('  (no docs/OPEN_ISSUES.md)')
        return
    ceiling = tracker_ceiling()
    t = parse_tracker(text)
    out('  size        : {:,} bytes / {:,} ceiling  ({:.0f}%)'.format(size, ceiling, 100 * size / ceiling))
    out('  open marks  : %d open, %d needing a check' % (t['open'], t['pending']))
    if t['newest']:
        out('  newest entry:')
        out('    ' + t['newest'], 'gray')
    out("  (read the Summary + your area's rows. Grep docs/ISSUE_DETAILS.md for GS-<n>,", 'darkgray')
    out('   docs/BACKLOG.md for debt/ideas; closed rows are in the private repository\'s', 'darkgray')
    out('   docs/archive/OPEN_ISSUES_ARCHIVE.md.)', 'darkgray')
    # New rows wait as fragments until scripts/collect_open_issues.py folds them in.
    try:
        frags = sorted(n for n in os.listdir(os.path.join(ROOT, 'docs', 'open_issues.d'))
                       if n.endswith('.md') and n != 'README.md')
    except OSError:
        frags = []
    if frags:
        out('  not yet in the tracker: %d fragment(s) in docs/open_issues.d/' % len(frags))
        for n in frags:
            out('    ' + n, 'gray')


def sec_alerts(no_gates: bool) -> None:
    # The alerts live on the public repository, where no session works, so they are read here
    # (scripts/check_security_alerts.py). "NOT CHECKED" is not a pass.
    section('Security alerts (public repository)')
    if no_gates:
        out('  skipped (--no-gates)')
        return
    code, text = run([sys.executable, os.path.join('scripts', 'check_security_alerts.py')],
                     timeout=ALERTS_TIMEOUT)
    if code is None:
        out('  NOT CHECKED: %s' % text, 'yellow')
        color = 'yellow'
    else:
        color = 'green' if code == 0 else 'yellow' if code == 2 else 'red'
        for ln in text.splitlines():
            out(ln, color)
    if code != 0:
        out('  Flag this to a maintainer, whatever this session is about: nothing else reports these.', color)


def sec_notes() -> None:
    section('Most recent working notes (_tmp/, untracked)')
    tmp = os.path.join(ROOT, '_tmp')
    if not os.path.isdir(tmp):
        out('  (no _tmp/)')
        return
    notes = []
    try:
        for e in os.scandir(tmp):
            if e.is_file() and e.name.lower().endswith('.md'):
                notes.append((e.stat().st_mtime, e.name))
    except OSError:
        pass
    for mtime, name in sorted(notes, reverse=True)[:6]:
        out('  %s  %s' % (_dt.datetime.fromtimestamp(mtime).strftime('%Y-%m-%d %H:%M'), name))


def _ruff_command() -> list[str] | None:
    exe = shutil.which('ruff')
    if exe:
        return [exe, 'check', '.']
    if importlib.util.find_spec('ruff') is not None:
        return [sys.executable, '-m', 'ruff', 'check', '.']
    return None


def sec_gates(no_gates: bool) -> None:
    section('Gates')
    if no_gates:
        out('  skipped (--no-gates)')
        return
    results: list[tuple[str, object, str]] = []
    code, text = run([sys.executable, os.path.join('scripts', 'check_docs.py')], timeout=GATE_TIMEOUT)
    results.append(('check_docs.py', code, '' if code is not None else text))
    ruff = _ruff_command()
    if ruff:
        code, text = run(ruff, timeout=GATE_TIMEOUT)
        results.append(('ruff check', code, '' if code is not None else text))
    else:
        results.append(('ruff check', 'SKIPPED', 'ruff not on PATH'))
    for name, code, note in results:
        if code == 0:
            out('  [ ok ] {:<22} exit 0 {}'.format(name, note), 'green')
        elif code == 'SKIPPED':
            out('  [skip] {:<22}        {}'.format(name, note), 'yellow')
        else:
            out('  [FAIL] {:<22} exit {} {}'.format(name, 'n/a' if code is None else code, note), 'red')


def main(argv: list[str] | None = None) -> int:
    global _use_color
    ap = argparse.ArgumentParser(description='Session-start orientation for GenizahSearch.')
    ap.add_argument('--no-gates', action='store_true', help='skip the alerts and the gate run (faster)')
    args = ap.parse_args(argv)
    try:
        sys.stdout.reconfigure(encoding='utf-8')     # tracker lines hold Hebrew and emoji
    except (AttributeError, OSError):
        pass
    _use_color = sys.stdout.isatty()
    os.chdir(ROOT)

    out()
    out('GenizahSearch - session start  (%s)' % _dt.datetime.now().strftime('%Y-%m-%d %H:%M'), 'white')
    steps = (sec_repo, sec_worktree, sec_milestone, sec_tracker,
             lambda: sec_alerts(args.no_gates), sec_notes, lambda: sec_gates(args.no_gates))
    for step in steps:
        try:
            step()
        except Exception as e:      # a report must not die on one section
            out('  (section failed: %s: %s)' % (type(e).__name__, e), 'yellow')
    out()
    out('Do NOT read whole: CHANGELOG.md (~227 KB), and in the private repository', 'darkgray')
    out('docs/archive/OPEN_ISSUES_ARCHIVE.md (~320 KB) and .planning/STATE.md (~106 KB). Grep them.', 'darkgray')
    out()
    return 0


if __name__ == '__main__':
    sys.exit(main())
