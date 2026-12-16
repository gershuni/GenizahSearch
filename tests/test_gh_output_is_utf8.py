"""What ``gh`` prints is read as UTF-8, whatever the machine's locale.

gh writes UTF-8. A script that captures its output with ``text=True`` and no encoding decodes it
with the locale's code page instead: on a Hebrew Windows (cp1255) reading the offline release's
Hebrew notes crashed ``publish_data_release.py --offline`` before it changed anything; under
cp1252 the notes would come back garbled and be rewritten on every publish."""
import ast
import json
import os
import subprocess
import sys
import warnings
from pathlib import Path

from scripts import data_release_client as drc

ROOT = Path(__file__).resolve().parents[1]

# Runs in a child Python that decodes as the publisher's machine did. Started with -X utf8=0,
# subprocess takes its default encoding from locale.getencoding(), which the child sets to cp1255
# itself: the machine's own code page (UTF-8 on a Windows with the system-wide UTF-8 setting) does
# not decide whether this test can fail. It sends the client's ``gh`` to fake_gh.py and lets the
# real subprocess.run decode what comes back.
CHILD = r'''
import locale, subprocess, sys
root, fake, notes_file = sys.argv[1:4]
sys.path.insert(0, root)
locale.getencoding = lambda: 'cp1255'
_real_run = subprocess.run
def _run(argv, *a, **kw):
    assert argv[0] == 'gh', argv
    return _real_run([sys.executable, fake, *argv[1:]], *a, **kw)
subprocess.run = _run
print(subprocess._text_encoding())
from scripts.data_release_client import GhClient
with open(notes_file, encoding='utf-8') as f:
    notes = f.read()
GhClient('owner/repo').ensure_release('offline-3', notes=notes)
'''

# Stands in for gh: answers ``gh api`` with the release (its UTF-8 bytes, as gh writes them) and
# records every other command.
FAKE_GH = r'''
import json, sys
here = sys.argv[0].rsplit('fake_gh.py', 1)[0]
if sys.argv[1] == 'api':
    with open(here + 'release.json', 'rb') as f:
        sys.stdout.buffer.write(f.read())
else:
    with open(here + 'writes.log', 'a', encoding='utf-8') as f:
        f.write(json.dumps(sys.argv[1:3]) + '\n')
'''


def _child_env():
    env = dict(os.environ)
    for name in ('PYTHONUTF8', 'PYTHONIOENCODING'):
        env.pop(name, None)
    return env


def test_the_offline_release_notes_are_read_back_as_written(tmp_path):
    notes = drc.offline_release_notes('GenizahSearchPro_V12.6.0_Setup.exe')
    assert 'בלי אינטרנט' in notes
    (tmp_path / 'notes.md').write_text(notes, encoding='utf-8', newline='\n')
    (tmp_path / 'release.json').write_bytes(json.dumps({'body': notes}, ensure_ascii=False).encode('utf-8'))
    (tmp_path / 'fake_gh.py').write_text(FAKE_GH, encoding='utf-8', newline='\n')

    done = subprocess.run(
        [sys.executable, '-X', 'utf8=0', '-c', CHILD, str(ROOT), str(tmp_path / 'fake_gh.py'),
         str(tmp_path / 'notes.md')],
        capture_output=True, encoding='utf-8', errors='replace', env=_child_env(), cwd=str(tmp_path))

    default = done.stdout.strip().splitlines()[0] if done.stdout.strip() else ''
    assert default == 'cp1255', (
        f"subprocess's default encoding in the child must be cp1255, or this test cannot fail: {default!r}\n"
        f"{done.stderr}")
    assert done.returncode == 0, done.stderr
    writes = tmp_path / 'writes.log'
    assert not writes.exists(), (
        "the notes came back garbled, so the release was rewritten: "
        + writes.read_text(encoding='utf-8'))


def _decodes_text(call):
    kw = {k.arg: k.value for k in call.keywords if k.arg}
    flag = lambda name: isinstance(kw.get(name), ast.Constant) and kw[name].value is True  # noqa: E731
    return flag('text') or flag('universal_newlines') or 'encoding' in kw


def _gh_argv_names(tree):
    """Names assigned a list or tuple that starts with "gh"."""
    names = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Assign) and _starts_with_gh(node.value):
            names.update(t.id for t in node.targets if isinstance(t, ast.Name))
    return names


def _starts_with_gh(node):
    return (isinstance(node, (ast.List, ast.Tuple)) and node.elts
            and isinstance(node.elts[0], ast.Constant) and node.elts[0].value == 'gh')


def test_every_script_that_reads_gh_output_as_text_says_utf_8():
    offenders = []
    for path in sorted((ROOT / 'scripts').glob('*.py')):
        with warnings.catch_warnings():
            warnings.simplefilter('ignore')     # an old script's invalid escapes are not this test's
            tree = ast.parse(path.read_text(encoding='utf-8'), filename=str(path))
        gh_names = _gh_argv_names(tree)
        for call in ast.walk(tree):
            if not (isinstance(call, ast.Call) and call.args):
                continue
            func = call.func
            name = func.attr if isinstance(func, ast.Attribute) else getattr(func, 'id', '')
            if name not in ('run', 'check_output', 'Popen'):
                continue
            argv = call.args[0]
            is_gh = _starts_with_gh(argv) or (isinstance(argv, ast.Name) and argv.id in gh_names)
            if not (is_gh and _decodes_text(call)):
                continue
            encoding = next((k.value for k in call.keywords if k.arg == 'encoding'), None)
            if not (isinstance(encoding, ast.Constant) and str(encoding.value).lower() in ('utf-8', 'utf8')):
                offenders.append(f"{path.relative_to(ROOT).as_posix()}:{call.lineno}")
    assert not offenders, "gh output decoded without encoding='utf-8': " + ", ".join(offenders)
