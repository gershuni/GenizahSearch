# -*- coding: utf-8 -*-
"""The Reading Desk's image viewer, a static file since All pages uses it too (2026-12-21).

``tests/js/reading_desk_viewer_check.js`` runs the real ``web/static/reading_desk_viewer.js``
under node with a small fake DOM: its window listeners are installed once, a drawing forgets
the views of the images it replaced, and an image drawn smaller first (All pages) gets its full
image when the reader zooms in. The rest checks that the page loads the script and that the
desk and All pages call it after each drawing. GitHub-hosted runners ship node, so on CI a
missing node is a broken gate and fails; a machine without node skips.
"""
from __future__ import annotations

import os
import re
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[1]
CHECK = REPO / 'tests' / 'js' / 'reading_desk_viewer_check.js'


def _node() -> str:
    node = shutil.which('node')
    if node:
        return node
    if os.environ.get('CI'):
        pytest.fail('node is not on PATH: GitHub-hosted runners ship it, so the viewer check cannot run')
    pytest.skip('node is not installed here; CI runs this check')


def test_the_viewer_checks_pass_under_node():
    run = subprocess.run([_node(), str(CHECK)], capture_output=True, text=True, cwd=str(REPO), timeout=120)
    sys.stdout.write(run.stdout)
    sys.stderr.write(run.stderr)
    assert run.returncode == 0, run.stdout + run.stderr
    assert 'all 9 checks passed' in run.stdout


def test_the_browse_page_loads_the_viewer_and_each_drawing_calls_it():
    from web.pages import browse
    assert re.search(r'<script src="/static/reading_desk_viewer\.js\?v=[0-9a-f]{10}"></script>', browse.VIEWER_STYLES)
    source = (REPO / 'web' / 'pages' / 'browse.py').read_text(encoding='utf-8')
    # the desk, and All pages
    assert source.count("ui.run_javascript('window.rdViewerDrawn && window.rdViewerDrawn();')") == 2
    # The script is the static file's alone: no second copy sent with a drawing.
    assert 'window.rdViewers = {}' not in source
    assert 'window.rdZoom = function' not in source
