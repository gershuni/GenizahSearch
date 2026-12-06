# -*- coding: utf-8 -*-
"""requirements.txt and the per-app files must ask for what CI tested.

deploy.sh installs requirements-web.txt; every CI job installs
requirements-lock.txt. A requirement the lock's pin does not satisfy means
the server resolves a version CI never ran. A package requirements.txt leaves
out is worse: it floats on every deploy to the newest release its dependents
allow. NiceGUI 3.18 puts only floors on Starlette and python-socketio, so they
moved with each deploy while web/framework_patches.py's session patch was
audited against Starlette 1.9.0 alone (finding 2c-06).

Containment, not string equality: several lines in requirements.txt are
ranges (pymupdf, zstandard, defusedxml, lxml) and the lock pins one version
inside each.
"""
from __future__ import annotations

import os
import re

from packaging.requirements import Requirement
from packaging.utils import canonicalize_name

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

# Reached only through nicegui's floors, so unpinned they float on deploy.
MUST_PIN = ('starlette', 'python-socketio', 'python-engineio')


def _read(name):
    with open(os.path.join(ROOT, name), encoding='utf-8') as f:
        return f.read().splitlines()


def _parse(lines):
    """{canonical name: Requirement}, skipping comments, blank lines and pip
    options (-r, -c, --index-url, ...)."""
    out = {}
    for line in lines:
        line = line.split('#', 1)[0].strip()
        if not line or line.startswith('-'):
            continue
        req = Requirement(line)
        out[canonicalize_name(req.name)] = req
    return out


def _mismatches(required, locked):
    """Every requirement the lock does not pin to a version satisfying it."""
    problems = []
    for name, req in sorted(required.items()):
        pin = locked.get(name)
        if pin is None:
            problems.append('%s: not in the lock' % req)
            continue
        versions = [s.version for s in pin.specifier if s.operator == '==']
        if len(versions) != 1:
            problems.append('%s: the lock does not pin it (%s)' % (req, pin))
            continue
        if not req.specifier.contains(versions[0], prereleases=True):
            problems.append('%s: the lock pins %s' % (req, versions[0]))
        # A lock pin that applies on fewer platforms than the requirement
        # leaves it floating everywhere else.
        if pin.marker is not None and str(pin.marker) != str(req.marker):
            problems.append('%s: the lock pins it only where %s' % (req, pin.marker))
    return problems


def test_the_check_flags_a_requirement_its_lock_pin_does_not_satisfy():
    required = _parse([
        '# a comment line',
        'Brotli==1.2.0   # case and spelling differ from the lock',
        'lxml>=5.0,<7.0',
        'starlette>=1.10',
        'pywin32==312; sys_platform == "win32"',
        'colorama==0.4.6',
        'missing-pkg==1.0',
    ])
    locked = _parse([
        'brotli==1.2.0',
        'lxml==6.0.2',
        'starlette==1.9.0',
        'pywin32==312; sys_platform == "win32"',
        'colorama==0.4.6; sys_platform == "win32"',
    ])

    assert _mismatches(required, locked) == [
        'colorama==0.4.6: the lock pins it only where sys_platform == "win32"',
        'missing-pkg==1.0: not in the lock',
        'starlette>=1.10: the lock pins 1.9.0',
    ]


# One file per app over a shared base; requirements.txt includes both apps (and the
# packages only scripts/ use), so `pip install -r requirements.txt` installs what it always did.
APP_FILES = ('requirements-base.txt', 'requirements-web.txt', 'requirements-desktop.txt')
ALL_FILES = APP_FILES + ('requirements.txt',)


def _includes(name):
    return [ln.split(None, 1)[1].strip() for ln in _read(name)
            if ln.strip().startswith('-r ')]


def _parse_with_includes(name, _seen=None):
    """Like _parse, with each `-r` include followed (the paths are relative to the root)."""
    seen = set() if _seen is None else _seen
    if name in seen:
        return {}
    seen.add(name)
    out = {}
    for include in _includes(name):
        out.update(_parse_with_includes(include, seen))
    out.update(_parse(_read(name)))
    return out


def test_every_requirement_is_satisfied_by_its_lock_pin():
    locked = _parse(_read('requirements-lock.txt'))
    for name in ALL_FILES:
        problems = _mismatches(_parse_with_includes(name), locked)

        assert not problems, (
            '%s asks for versions CI (requirements-lock.txt) never '
            'tested:\n  %s' % (name, '\n  '.join(problems)))


def test_requirements_txt_still_installs_both_apps():
    assert _includes('requirements.txt') == ['requirements-web.txt', 'requirements-desktop.txt']
    assert _includes('requirements-web.txt') == ['requirements-base.txt']
    assert _includes('requirements-desktop.txt') == ['requirements-base.txt']
    assert _includes('requirements-base.txt') == []


def test_each_package_is_named_in_exactly_one_file():
    """A package in two files can be given two versions; one in none is installed by nobody."""
    where = {}
    for name in ALL_FILES:
        for pkg in _parse(_read(name)):
            where.setdefault(pkg, []).append(name)
    doubled = {pkg: files for pkg, files in where.items() if len(files) > 1}
    assert not doubled, doubled
    assert 'pyqt6' in _parse(_read('requirements-desktop.txt'))
    assert 'nicegui' in _parse(_read('requirements-web.txt'))


def test_deploy_installs_the_web_requirements_under_the_lock_as_constraints():
    """The server installs the web app's file, not the desktop stack; the lock as constraints
    holds every transitive package (httpx, anyio, ...) to the version CI ran. A target from
    before the split has no requirements-web.txt and gets requirements.txt, as before."""
    installs = [ln.strip() for ln in _read('deploy.sh')
                if re.match(r'\s*(if ! )?pip install ', ln)]

    assert installs, 'deploy.sh no longer installs requirements'
    for ln in installs:
        assert '-r "$REQS"' in ln and '-c "$TMP/requirements-lock.txt"' in ln, ln
    text = '\n'.join(_read('deploy.sh'))
    assert 'REQS="$TMP/requirements-web.txt"' in text
    assert 'REQS="$TMP/requirements.txt"' in text


def test_packages_nicegui_bounds_only_from_below_are_pinned():
    required = _parse_with_includes('requirements-web.txt')

    unpinned = [name for name in MUST_PIN
                if name not in required
                or [s.operator for s in required[name].specifier] != ['==']]

    assert not unpinned, (
        'requirements.txt must pin these to the lock, or each deploy installs '
        'whatever is newest: %s' % ', '.join(unpinned))
