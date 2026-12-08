# -*- coding: utf-8 -*-
"""shared/data_location.py: one home for every path under the program's per-user folder.

Moving the paths there changed none of them. Each caller's path is pinned here in the three
cases that matter: ``LOCALAPPDATA`` set (every Windows install), not set (a Linux machine, the
web server) and set but empty. Without ``LOCALAPPDATA`` the callers disagree, and each keeps its
own fallback (``data_location.HOME``, ``RELATIVE``, ``NONE``).

A guard keeps it that way: no code outside shared/data_location.py reads ``LOCALAPPDATA`` or
``APPDATA``, or joins the program's folder to one of its parts by hand.
"""
import ast
import json
import os
import pathlib
import subprocess
import sys
import warnings

import pytest

from shared import data_location as dl

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent
APP = dl.APP_FOLDER


@pytest.fixture
def env(tmp_path, monkeypatch):
    """A home, a LOCALAPPDATA, an APPDATA and a working folder, all under tmp_path; the
    environment variables cleared. Returns their paths."""
    places = {name: tmp_path / name for name in ('home', 'local', 'appdata', 'cwd')}
    for p in places.values():
        p.mkdir()
    for var in ('LOCALAPPDATA', 'APPDATA', 'GENIZAH_INDEX_DIR', 'GENIZAH_FJMS_DB_PATH',
                'GENIZAH_BLAU_DB_PATH', 'GENIZAH_FRIEDMAN_DB_PATH'):
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setenv('HOME', str(places['home']))
    monkeypatch.setenv('USERPROFILE', str(places['home']))
    monkeypatch.chdir(places['cwd'])
    return places


# ── The module's own answers ─────────────────────────────────────────────


def test_with_localappdata_every_folder_is_under_it(env, monkeypatch):
    local = str(env['local'])
    monkeypatch.setenv('LOCALAPPDATA', local)
    base = os.path.join(local, APP)
    assert dl.base_dir() == base == dl.root()
    assert dl.index_dir() == os.path.join(base, 'Index')
    for mode in (dl.HOME, dl.RELATIVE, dl.NONE):
        assert dl.data_dir(without_localappdata=mode) == os.path.join(base, 'data')
    assert dl.data_path('pgp_data', 'pgp.db') == os.path.join(base, 'data', 'pgp_data', 'pgp.db')
    assert dl.cache_dir('puzzle') == os.path.join(base, 'cache', 'puzzle')
    assert dl.joins_dir() == os.path.join(base, 'joins_data')
    assert dl.update_floor_path() == os.path.join(base, 'update-floor.json')


def test_without_localappdata_each_mode_keeps_its_callers_fallback(env, monkeypatch):
    monkeypatch.setenv('APPDATA', str(env['appdata']))
    home_base = os.path.join(str(env['home']), APP)
    assert dl.base_dir() == home_base
    assert dl.index_dir() == os.path.join(home_base, 'Index')
    assert dl.data_dir() == os.path.join(home_base, 'data')
    assert dl.data_dir(without_localappdata=dl.RELATIVE) == os.path.join(APP, 'data')
    assert dl.data_dir(without_localappdata=dl.NONE) is None
    assert dl.data_path('x', without_localappdata=dl.NONE) is None
    assert dl.cache_dir('puzzle') is None
    assert dl.joins_dir() == os.path.join(str(env['appdata']), APP, 'joins_data')
    monkeypatch.delenv('APPDATA')
    assert dl.joins_dir() == os.path.join(str(env['home']), '.genizahsearch', 'joins_data')


def test_an_empty_localappdata_behaves_as_before(env, monkeypatch):
    """os.environ.get('LOCALAPPDATA', home) gave '' for an empty value: the folder name alone."""
    monkeypatch.setenv('LOCALAPPDATA', '')
    assert dl.base_dir() == APP
    assert dl.data_dir() == os.path.join(APP, 'data')
    assert dl.data_dir(without_localappdata=dl.RELATIVE) == os.path.join(APP, 'data')
    assert dl.data_dir(without_localappdata=dl.NONE) is None
    assert dl.cache_dir('puzzle') is None
    assert dl.joins_dir() == os.path.join(str(env['home']), '.genizahsearch', 'joins_data')


def test_an_unknown_mode_is_refused():
    with pytest.raises(ValueError):
        dl.data_dir(without_localappdata='elsewhere')


# ── Every caller's path, unchanged ───────────────────────────────────────

# name: (the file under the data folder, what the caller does without LOCALAPPDATA)
SIDECARS = {
    'pgp': (('pgp_data', 'pgp.db'), dl.RELATIVE),
    'fjms': (('fist_data', 'fjms_enrichment.db'), dl.RELATIVE),
    'nli_crossref': (('nli_data', 'nli_crossref.db'), dl.RELATIVE),
    'fgp': (('fgp_data', 'fgp_transcriptions.db'), dl.RELATIVE),
    'visual_similarity': (('fist_data', 'visual_similarity.db'), dl.RELATIVE),
    'translation_pgp': (('pgp_data', 'pgp.db'), dl.RELATIVE),
    'translation_titles': (('libraries_translations.db',), dl.RELATIVE),
    'translation_fjms': (('fist_data', 'fjms_enrichment.db'), dl.RELATIVE),
    'arabic': (('arabic_data', 'arabic.db'), dl.NONE),
    'blau': (('blau_data', 'blau.db'), dl.NONE),
    'friedman': (('friedman_data', 'friedman.db'), dl.NONE),
    'catalog_text': (('catalog_data', 'catalog_text.db'), dl.NONE),
    'shelfmark_tree': (('shelfmark_tree_data', 'shelfmark_tree.db'), dl.NONE),
}


def _resolve(name, monkeypatch):
    """The path the caller reads, with no copy beside the code for the services that look there
    after the user's copy (so only the user's copy can be chosen)."""
    from shared import (arabic_service, blau_service, catalog_text_service, document_service,
                        fgp_service, fjms_service, friedman_service, nli_crossref_service,
                        shelfmark_tree_service, translation_service, visual_similarity_service)
    for mod in (document_service, fjms_service, nli_crossref_service, fgp_service,
                visual_similarity_service, translation_service):
        monkeypatch.setattr(mod, '_find_project_root', lambda: None)
    return {
        'pgp': lambda: document_service.PgpService()._db_path,
        'fjms': lambda: fjms_service.FjmsService()._db_path,
        'nli_crossref': lambda: nli_crossref_service.NliCrossrefService()._db_path,
        'fgp': lambda: fgp_service.FgpService()._db_path,
        'visual_similarity': lambda: visual_similarity_service.VisualSimilarityService()._db_path,
        'translation_pgp': translation_service.TranslationService._find_pgp_db,
        'translation_titles': translation_service.TranslationService._find_titles_db,
        'translation_fjms': translation_service.TranslationService._find_fjms_db,
        'arabic': arabic_service.default_sidecar_path,
        'blau': blau_service.default_sidecar_path,
        'friedman': friedman_service.default_sidecar_path,
        'catalog_text': catalog_text_service.default_sidecar_path,
        'shelfmark_tree': shelfmark_tree_service.default_sidecar_path,
    }[name]()


def _plant(folder, parts):
    path = os.path.join(folder, *parts)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    open(path, 'wb').close()
    return path


@pytest.mark.parametrize('name', sorted(SIDECARS))
def test_with_localappdata_each_service_reads_the_users_copy(name, env, monkeypatch):
    parts, _mode = SIDECARS[name]
    monkeypatch.setenv('LOCALAPPDATA', str(env['local']))
    expected = _plant(os.path.join(str(env['local']), APP, 'data'), parts)
    _plant(os.path.join(str(env['home']), APP, 'data'), parts)        # never read
    _plant(os.path.join(APP, 'data'), parts)                          # never read
    assert _resolve(name, monkeypatch) == expected


@pytest.mark.parametrize('name', sorted(SIDECARS))
@pytest.mark.parametrize('localappdata', [None, ''])
def test_without_localappdata_each_service_keeps_its_own_fallback(name, localappdata, env, monkeypatch):
    parts, mode = SIDECARS[name]
    if localappdata is not None:
        monkeypatch.setenv('LOCALAPPDATA', localappdata)
    _plant(os.path.join(str(env['home']), APP, 'data'), parts)        # read by no service
    relative = _plant(os.path.join(APP, 'data'), parts)               # in the working folder
    got = _resolve(name, monkeypatch)
    if mode == dl.RELATIVE:
        assert got == relative
    else:
        assert got == str(REPO_ROOT / parts[0] / parts[-1])


@pytest.mark.parametrize('localappdata', ['set', None, ''])
def test_the_data_managers_folder_and_the_vs_cache_fallback_to_home(localappdata, env, monkeypatch):
    from shared import data_catalog
    if localappdata == 'set':
        monkeypatch.setenv('LOCALAPPDATA', str(env['local']))
        expected = os.path.join(str(env['local']), APP, 'data')
    elif localappdata is None:
        expected = os.path.join(str(env['home']), APP, 'data')
    else:
        monkeypatch.setenv('LOCALAPPDATA', '')
        expected = os.path.join(APP, 'data')
    assert data_catalog.user_data_dir() == expected
    # desktop/vs_cache.py and desktop/settings_dialogs.py's download folder are this folder too
    assert dl.data_dir() == expected


@pytest.mark.parametrize('localappdata', ['set', None])
def test_the_puzzle_image_cache_and_the_per_user_joins(localappdata, env, monkeypatch):
    from shared import puzzle_image_service, puzzle_service
    if localappdata == 'set':
        monkeypatch.setenv('LOCALAPPDATA', str(env['local']))
        base = os.path.join(str(env['local']), APP)
        assert str(puzzle_image_service._get_default_cache_dir()) == os.path.join(base, 'cache', 'puzzle')
        assert puzzle_service._user_data_db_path() == os.path.join(base, 'joins_data', 'joins.db')
    else:
        cache = puzzle_image_service._get_default_cache_dir()
        assert cache == REPO_ROOT / 'cache' / 'puzzle'
        assert puzzle_service._user_data_db_path() == os.path.join(
            str(env['home']), '.genizahsearch', 'joins_data', 'joins.db')


_CONFIG_PROBE = """
import json, sys
sys.path.insert(0, sys.argv[1])
from shared.config import Config
print(json.dumps({'appdata': Config._APPDATA_PATH, 'corpus': Config.DOWNLOADED_CORPUS,
                  'index': Config.INDEX_DIR}))
"""


@pytest.mark.parametrize('localappdata', ['set', None])
def test_config_resolves_as_before_in_a_fresh_process(localappdata, env):
    """Config resolves its folders once, at import: a fresh process, not a reload."""
    child = {k: v for k, v in os.environ.items()
             if k not in ('LOCALAPPDATA', 'APPDATA', 'GENIZAH_INDEX_DIR')}
    if localappdata == 'set':
        child['LOCALAPPDATA'] = str(env['local'])
        base = os.path.join(str(env['local']), APP)
    else:
        base = os.path.join(str(env['home']), APP)
    out = subprocess.run([sys.executable, '-c', _CONFIG_PROBE, str(REPO_ROOT)], env=child,
                         cwd=str(env['cwd']), capture_output=True, text=True, check=True)
    got = json.loads(out.stdout.strip().splitlines()[-1])
    assert got['appdata'] == os.path.join(base, 'Index')
    assert got['corpus'] == os.path.join(base, 'data', 'corpus', 'Transcriptions.txt')
    if not (REPO_ROOT / 'Genizah_Index').exists():          # the portable folder wins over it
        assert got['index'] == os.path.join(base, 'Index')


# ── The folders the program owns ─────────────────────────────────────────


def test_owned_entries_lists_the_four_folders_that_exist(env, monkeypatch):
    monkeypatch.setenv('LOCALAPPDATA', str(env['local']))
    base = pathlib.Path(env['local']) / APP
    for sub in ('Index', 'data', os.path.join('cache', 'puzzle'), 'joins_data', 'publish-work'):
        (base / sub).mkdir(parents=True)
    got = dl.owned_entries(str(base / 'Index'))
    assert [(e.name, e.source) for e in got] == [
        ('Index', str(base / 'Index')),
        ('data', str(base / 'data')),
        (os.path.join('cache', 'puzzle'), str(base / 'cache' / 'puzzle')),
        ('joins_data', str(base / 'joins_data')),
    ]                                       # 'publish-work' is not the program's


def test_owned_entries_skips_what_does_not_exist_and_takes_a_legacy_index(env, monkeypatch):
    """A legacy install keeps its index in ~/Genizah_Tantivy_Index; joins.db beside the code
    leaves no joins_data entry."""
    monkeypatch.setenv('LOCALAPPDATA', str(env['local']))
    legacy = pathlib.Path(env['home']) / 'Genizah_Tantivy_Index'
    legacy.mkdir()
    (pathlib.Path(env['local']) / APP / 'data').mkdir(parents=True)
    got = dl.owned_entries(str(legacy))
    assert [(e.name, e.source) for e in got] == [
        ('Index', str(legacy)),
        ('data', os.path.join(str(env['local']), APP, 'data')),
    ]


def test_owned_entries_without_localappdata_has_no_cache_or_joins(env):
    base = pathlib.Path(env['home']) / APP
    for sub in ('Index', 'data', os.path.join('cache', 'puzzle'), 'joins_data'):
        (base / sub).mkdir(parents=True)
    assert [e.name for e in dl.owned_entries(str(base / 'Index'))] == ['Index', 'data']


def test_walk_entries_lists_files_and_folders_relative_to_each_entry(tmp_path):
    index, data = tmp_path / 'Index', tmp_path / 'data'
    (index / 'Lab').mkdir(parents=True)
    (data / 'pgp_data').mkdir(parents=True)
    (index / 'Lab' / 'lab.log').write_bytes(b'x')
    (data / 'pgp_data' / 'pgp.db').write_bytes(b'x')
    got = sorted((e.name, rel, os.path.isdir(os.path.join(e.source, rel)))
                 for e, rel, _st in dl.walk_entries([dl.Entry('Index', str(index)), dl.Entry('data', str(data))]))
    assert got == [('Index', 'Lab', True), ('Index', os.path.join('Lab', 'lab.log'), False),
                   ('data', 'pgp_data', True), ('data', os.path.join('pgp_data', 'pgp.db'), False)]


def test_entries_size_counts_the_files_of_every_entry_and_follows_no_link(tmp_path):
    """What Settings says the data uses: the files under each entry, at any depth; a link
    inside an entry is neither followed nor counted."""
    index, data, outside = tmp_path / 'Index', tmp_path / 'data', tmp_path / 'elsewhere'
    (index / 'Lab').mkdir(parents=True)
    (data / 'pgp_data').mkdir(parents=True)
    outside.mkdir()
    (index / 'meta.json').write_bytes(b'x' * 100)
    (index / 'Lab' / 'lab.log').write_bytes(b'x' * 20)
    (data / 'pgp_data' / 'pgp.db').write_bytes(b'x' * 3000)
    (outside / 'big.bin').write_bytes(b'x' * 50000)
    entries = [dl.Entry('Index', str(index)), dl.Entry('data', str(data))]
    assert dl.entries_size(entries) == 3120
    try:
        os.symlink(str(outside), str(index / 'link'), target_is_directory=True)
        os.symlink(str(outside / 'big.bin'), str(data / 'big.bin'))
    except (OSError, NotImplementedError):
        pytest.skip('this account cannot make links')
    assert dl.entries_size(entries) == 3120
    assert dl.entries_size([]) == 0
    assert dl.entries_size([dl.Entry('data', str(tmp_path / 'gone'))]) == 0   # unreadable: skipped


# ── The guard ────────────────────────────────────────────────────────────

_PARTS = {'data', 'cache', 'Index', 'joins_data'}


def _tracked_code():
    out = subprocess.run(['git', 'ls-files', '-z', '*.py'], cwd=REPO_ROOT, capture_output=True,
                         check=True).stdout.decode('utf-8', 'surrogateescape')
    for rel in out.split('\0'):
        if rel.endswith('.py') and not rel.startswith('tests/') and rel != 'shared/data_location.py':
            yield rel


def _strings(nodes):
    return [n.value if isinstance(n, ast.Constant) and isinstance(n.value, str) else None
            for n in nodes]


def _div_operands(node):
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Div):
        return _div_operands(node.left) + [node.right]
    return [node]


def _hand_written(tree):
    """Lines that read LOCALAPPDATA or APPDATA, or join the program's folder to one of its parts."""
    found = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Constant) and node.value in ('LOCALAPPDATA', 'APPDATA'):
            found.append((node.lineno, f'reads {node.value}'))
        seqs = []
        if isinstance(node, ast.Call):
            seqs.append(_strings(node.args))
        if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Div):
            seqs.append(_strings(_div_operands(node)))
        for seq in seqs:
            for a, b in zip(seq, seq[1:]):
                if a == APP and b in _PARTS:
                    found.append((node.lineno, f"joins '{a}' and '{b}'"))
    return sorted(set(found))      # a chain of '/' is seen once for each of its parts


def test_the_guard_sees_each_hand_written_form():
    src = ("import os\n"
           "a = os.environ.get('LOCALAPPDATA', '')\n"
           "b = os.path.join(x, 'GenizahSearchPro', 'data')\n"
           "c = Path(x) / 'GenizahSearchPro' / 'cache' / 'puzzle'\n"
           "d = os.path.join(docs, 'GenizahSearchPro', 'Reports')\n")
    assert [line for line, _ in _hand_written(ast.parse(src))] == [2, 3, 4]


def test_no_hand_written_per_user_folder_outside_data_location():
    """Every path under %LOCALAPPDATA%\\GenizahSearchPro comes from shared/data_location.py, so the
    folder that holds the data can be chosen in one place. (Documents\\GenizahSearchPro\\Reports
    and the QSettings name are not that folder.)"""
    offences = []
    for rel in _tracked_code():
        try:
            with warnings.catch_warnings():
                warnings.simplefilter('ignore')     # a script's own escapes (Syntax- or DeprecationWarning)
                tree = ast.parse((REPO_ROOT / rel).read_text(encoding='utf-8'), filename=rel)
        except (SyntaxError, UnicodeDecodeError):
            continue
        offences += [f'{rel}:{line}: {what}' for line, what in _hand_written(tree)]
    assert not offences, (
        'Use shared/data_location.py for the per-user folder instead:\n  ' + '\n  '.join(offences))
