# -*- coding: utf-8 -*-
"""The desktop app's desktop/ and shared/ modules write to genizah.log.

Most of those modules log through ``logging.getLogger(__name__)`` ('desktop.passage_workers',
'shared.passage_builder'). Only the 'genizah' logger had a handler, and those names are not its
children, so their records reached the root logger, which has none: Python's last resort printed
WARNING and above to stderr, which the windowed build does not show. A user's failed letter-level
build left only the one-line 'passage index build failed: ...' from genizah_app.py in the log; the
traceback that desktop/passage_workers.py logged was lost.

genizah_app.py now calls genizah_core.send_app_packages_to_log() at startup. Each check runs in a
process of its own, with GENIZAH_INDEX_DIR naming a temporary folder, so logging starts from
nothing, as in the app, and Config.LOG_FILE is a file this test owns.
"""
from __future__ import annotations

import ast
import os
import subprocess
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent

# Runs in the child process. argv[1] is 'desktop' (the app's startup) or 'import-only' (what a
# process that only imports genizah_core gets, as the web app and the scripts do).
CHILD = r'''
import logging
import sys

import genizah_core
from genizah_core import Config

if sys.argv[1] == 'desktop':
    genizah_core.send_app_packages_to_log()
    genizah_core.send_app_packages_to_log()           # a second call adds nothing

logging.getLogger('desktop.passage_workers').error('x desktop error')
logging.getLogger('shared.passage_builder').warning('y shared warning')
logging.getLogger('shared.passage_builder').info('i shared info')
logging.getLogger('shared.passage_builder').debug('d shared debug')
logging.getLogger('genizah.some_module').info('g genizah info')
logging.getLogger('urllib3.connectionpool').debug('t third-party debug')
logging.getLogger('urllib3.connectionpool').info('t third-party info')
try:
    raise MemoryError()
except MemoryError:
    logging.getLogger('desktop.passage_workers').exception('passage index build failed')
for handler in logging.getLogger('genizah').handlers:
    handler.flush()
print(Config.LOG_FILE)
'''


def _log_after(mode, tmp_path):
    """Run CHILD in a fresh process; returns (genizah.log's text, the process's stderr)."""
    index_dir = tmp_path / 'index'
    env = dict(os.environ)
    env.update(GENIZAH_INDEX_DIR=str(index_dir), PYTHONIOENCODING='utf-8',
               PYTHONPATH=os.pathsep.join(filter(None, [str(REPO), env.get('PYTHONPATH')])))
    proc = subprocess.run([sys.executable, '-c', CHILD, mode], cwd=str(REPO), env=env,
                          capture_output=True, text=True, encoding='utf-8', errors='replace',
                          timeout=300)
    assert proc.returncode == 0, proc.stdout + proc.stderr
    log_file = Path(proc.stdout.strip().splitlines()[-1])
    assert log_file == index_dir / 'genizah.log', proc.stdout     # the temporary folder's
    return log_file.read_text(encoding='utf-8'), proc.stderr


def test_desktop_and_shared_records_reach_the_log_file(tmp_path):
    text, _ = _log_after('desktop', tmp_path)
    assert '[ERROR] desktop.passage_workers - x desktop error' in text, text
    assert '[WARNING] shared.passage_builder - y shared warning' in text, text
    assert '[INFO] shared.passage_builder - i shared info' in text, text


def test_a_logged_traceback_reaches_the_log_file(tmp_path):
    """What desktop/passage_workers.py logs when a build raises."""
    text, _ = _log_after('desktop', tmp_path)
    assert '[ERROR] desktop.passage_workers - passage index build failed' in text, text
    assert 'Traceback (most recent call last)' in text and 'MemoryError' in text, text


def test_no_debug_and_no_third_party_records(tmp_path):
    """INFO and above from the app's own packages; the root logger, and so urllib3, PIL and the
    rest, stay out."""
    text, _ = _log_after('desktop', tmp_path)
    assert 'd shared debug' not in text, text
    assert 'third-party' not in text, text


def test_each_record_is_written_once(tmp_path):
    """The package loggers share the 'genizah' logger's handler objects rather than opening
    genizah.log a second time, and calling the setup twice adds nothing."""
    text, _ = _log_after('desktop', tmp_path)
    for line in ('x desktop error', 'y shared warning', 'i shared info', 'g genizah info'):
        assert text.count(line) == 1, (line, text)


def test_importing_genizah_core_alone_changes_nothing(tmp_path):
    """The web app imports genizah_core and shared/ and never calls the setup: shared/ records
    are not sent to genizah.log, and the 'genizah' loggers write there as before."""
    text, stderr = _log_after('import-only', tmp_path)
    assert 'g genizah info' in text, text
    for line in ('x desktop error', 'y shared warning', 'i shared info'):
        assert line not in text, (line, text)
    assert 'x desktop error' in stderr                         # Python's last resort, as before


def _main_block_calls():
    """Names called in genizah_app.py's ``if __name__ == "__main__":`` block, in order."""
    tree = ast.parse((REPO / 'genizah_app.py').read_text(encoding='utf-8-sig'))
    for node in tree.body:
        if (isinstance(node, ast.If) and isinstance(node.test, ast.Compare)
                and isinstance(node.test.left, ast.Name) and node.test.left.id == '__name__'
                and any(isinstance(c, ast.Constant) and c.value == '__main__'
                        for c in node.test.comparators)
                and any(isinstance(n, ast.Call) and getattr(n.func, 'id', '') == 'QApplication'
                        for n in ast.walk(node))):
            return [n.func.id for n in ast.walk(node)
                    if isinstance(n, ast.Call) and isinstance(n.func, ast.Name)]
    raise AssertionError("genizah_app.py has no __main__ block that makes the QApplication")


def test_the_desktop_app_sets_it_up_before_its_window():
    calls = _main_block_calls()
    assert 'send_app_packages_to_log' in calls, calls
    assert calls.index('send_app_packages_to_log') < calls.index('QApplication'), calls


def test_the_web_app_never_sets_it_up():
    named = [str(p.relative_to(REPO)) for p in (REPO / 'web').rglob('*.py')
             if 'send_app_packages_to_log' in p.read_text(encoding='utf-8', errors='replace')]
    assert named == []
