# -*- coding: utf-8 -*-
"""The installer carries the program and its core files, never the research data (decision 0013).

The research databases and the search index reach a user only through the signed update list, so
a build is refused until this checkout pins its keys and a floor (``scripts/check_thin_bundle.py
--source``, run by the spec before it builds), a built tree that still holds research data is
never packaged (``--dist``, run by ``build_app.bat`` and by the installer script), and before a
release the published list must serve this version's first run, online and from its offline data
pack (``--online``). Setup copies pack files found beside it into the program folder, for a
computer that never goes online, and the uninstaller removes them.

The uninstaller offers to delete what the program downloaded, or built from its downloads, for
the user running it, default No. Its list is compared here with the data catalogue and the index
layout, so the two cannot drift apart, and with the user's own files, which it never reaches. When
the data was moved to another drive, that drive's entries are added only after the identity check
of decision 0014, whose names and keys are compared here with ``shared/data_location.py``.
"""
from __future__ import annotations

import ast
import fnmatch
import importlib
import json
import os
import posixpath
import re
import types
from pathlib import Path

import pytest

from shared import data_catalog as dc
from shared import data_signing
from tests.data_release_fakes import DOWNLOAD, FakeRelease, manifest_bytes, new_key, sqlite_entry

REPO = Path(__file__).resolve().parent.parent
SPEC = REPO / 'GenizahSearchPro.spec'
BAT = REPO / 'build_app.bat'
ISS = REPO / 'CompileScriptGenizah.iss'

CORE = {'libraries.csv', 'oxford_full_db.json', 'ie_volume_map.json', 'Help.html', 'icon.ico', 'shared'}
RESEARCH = {s.filename for s in dc.SPECS if s.kind not in dc.INDEX_KINDS}
ALSO_LEFT = {'vs_manifest.txt', 'bodleian_master_index.csv'}


@pytest.fixture
def ctb():
    return importlib.import_module('scripts.check_thin_bundle')


def _spec_tree():
    return ast.parse(SPEC.read_text(encoding='utf-8'))


def _spec_literal(name):
    for node in _spec_tree().body:
        if isinstance(node, ast.Assign) and isinstance(node.value, ast.List) and \
                any(isinstance(t, ast.Name) and t.id == name for t in node.targets):
            return [ast.literal_eval(e) for e in node.value.elts]
    raise AssertionError(f"GenizahSearchPro.spec assigns no literal {name} list")


def _spec_data_names():
    return {posixpath.basename(src.replace('\\', '/')) for src, _dest in _spec_literal('datas')}


# ── The spec ────────────────────────────────────────────────────────


def test_the_spec_bundles_no_research_database():
    bundled = _spec_data_names() & (RESEARCH | ALSO_LEFT)
    assert not bundled, f"GenizahSearchPro.spec still bundles {sorted(bundled)}"


def test_the_spec_keeps_the_core_files():
    # libraries.csv is also the marker every service's lookup of a bundled copy walks up to.
    assert CORE <= _spec_data_names()


def test_the_dist_check_asks_for_exactly_the_core_files_the_spec_ships(ctb):
    assert set(ctb.CORE) == CORE
    assert ctb.left_the_bundle() == RESEARCH | ALSO_LEFT


def test_the_spec_runs_the_readiness_check_before_analysis():
    spec = SPEC.read_text(encoding='utf-8')
    gate = spec.index('"check_thin_bundle.py"')                 # the call, not the comment
    assert '"--source"' in spec[gate:gate + 80]
    analysis = spec.index('Analysis(')
    assert gate < analysis
    assert 'raise SystemExit' in spec[gate:analysis]
    for old in ('check_shipping_sidecar.py', 'verify_catalog_text_sidecar.py', 'verify_shelfmark_tree_sidecar.py',
                'GENIZAH_SKIP_SIDECAR_CHECK'):
        assert old not in spec, f"the spec still runs {old}: its gate moved to scripts/build_data_manifest.py"


def _run_spec_head(monkeypatch, returncode, dev):
    """The spec's statements from the readiness check to ``binaries = []``, run with a fake
    subprocess: what a build does with the check's answer."""
    body = _spec_tree().body
    first = next(i for i, n in enumerate(body) if isinstance(n, ast.Assign) and
                 any(isinstance(t, ast.Name) and t.id == '_DEV_THIN_BUILD' for t in n.targets))
    last = next(i for i, n in enumerate(body) if isinstance(n, ast.Assign) and
                any(isinstance(t, ast.Name) and t.id == 'binaries' for t in n.targets))
    code = compile(ast.Module(body=body[first:last], type_ignores=[]), 'GenizahSearchPro.spec', 'exec')
    calls = []
    fake = types.SimpleNamespace(run=lambda argv, **kw: calls.append(argv) or
                                 types.SimpleNamespace(returncode=returncode))
    if dev:
        monkeypatch.setenv('GENIZAH_DEV_THIN_BUILD', '1')
    else:
        monkeypatch.delenv('GENIZAH_DEV_THIN_BUILD', raising=False)
    import sys
    import tempfile
    namespace = {'os': os, 'sys': sys, 'subprocess': fake, 'tempfile': tempfile}
    exec(code, namespace)
    return namespace, calls


def test_a_refused_check_stops_the_build(monkeypatch):
    with pytest.raises(SystemExit, match='refusing to build'):
        _run_spec_head(monkeypatch, returncode=1, dev=False)


def test_a_dev_build_goes_on_and_carries_the_not_for_release_marker(monkeypatch, ctb):
    namespace, calls = _run_spec_head(monkeypatch, returncode=1, dev=True)
    assert calls and calls[0][-1] == '--source' and calls[0][-2].endswith('check_thin_bundle.py')
    markers = [src for src, dest in namespace['datas'] if os.path.basename(src) == ctb.DEV_MARKER]
    assert len(markers) == 1 and os.path.isfile(markers[0])
    assert 'Not for release' in Path(markers[0]).read_text(encoding='utf-8')


def test_a_release_build_carries_no_marker(monkeypatch, ctb):
    namespace, _ = _run_spec_head(monkeypatch, returncode=0, dev=False)
    assert ctb.DEV_MARKER not in {os.path.basename(src) for src, _ in namespace['datas']}


def test_the_spec_imports_truststore():
    # The data downloads trust the Windows certificate store (an institution's TLS inspection).
    assert 'truststore' in _spec_literal('hiddenimports')


# ── build_app.bat and the installer script ──────────────────────────


def _live_bat_lines():
    """build_app.bat's executable lines: a commented-out call must not count as one."""
    lines = []
    for raw in BAT.read_text(encoding='utf-8', errors='replace').splitlines():
        line = raw.strip()
        if line and not line.upper().startswith('REM') and not line.startswith('::'):
            lines.append(line)
    return lines


def test_build_app_checks_the_dist_after_pyinstaller():
    lines = _live_bat_lines()
    build = next(i for i, ln in enumerate(lines) if 'PyInstaller' in ln)
    checks = [i for i, ln in enumerate(lines) if 'check_thin_bundle.py' in ln]
    assert checks and all('--dist' in lines[i] for i in checks)
    assert checks[0] > build, "the built tree can only be checked after it is built"
    assert 'errorlevel 1' in lines[checks[0] + 1] and 'exit' in lines[checks[0] + 1]
    # Their gates moved to the publishing path (scripts/build_data_manifest.py).
    for gone in ('checkpoint_sidecars.py', 'check_shipping_sidecar.py', 'catalog_text.db', 'shelfmark_tree.db'):
        assert not any(gone in ln for ln in lines), f"build_app.bat still runs or needs {gone}"


def _iss_text():
    return ISS.read_text(encoding='utf-8')


def _iss_lines():
    return [ln.strip() for ln in _iss_text().splitlines() if ln.strip() and not ln.strip().startswith(';')]


def test_the_installer_script_checks_the_dist_before_files():
    lines = _iss_lines()
    calls = [i for i, ln in enumerate(lines) if 'check_thin_bundle.py' in ln and 'Exec(' in ln]
    assert calls, "CompileScriptGenizah.iss must INVOKE the check, not merely mention it"
    assert all('--dist' in lines[i] for i in calls)
    assert any('#error' in ln for ln in lines[calls[0]:calls[0] + 4]), "a failed check must stop the compile"
    assert calls[0] < next(i for i, ln in enumerate(lines) if ln == '[Files]')
    assert not any('check_shipping_sidecar.py' in ln and 'Exec(' in ln for ln in lines), \
        "the pgp guard on dist\\ fails a build that carries no pgp.db"


def test_the_installer_says_where_the_data_comes_from_in_both_languages():
    messages = _iss_text()
    for lang in ('english', 'hebrew'):
        line = next(ln for ln in messages.splitlines() if ln.startswith(f'{lang}.FinishedLabel='))
        assert ('search index' in line) if lang == 'english' else ('אינדקס החיפוש' in line)
    assert messages.index('[Messages]') < messages.index('english.FinishedLabel=')


def _iss_section(name):
    """The live lines of one ``[Section]`` of the installer script."""
    lines, inside = [], False
    for ln in _iss_lines():
        if ln.startswith('[') and ln.endswith(']'):
            inside = ln == f'[{name}]'
        elif inside:
            lines.append(ln)
    return lines


def _iss_entry(line):
    """``{parameter: value}`` of one ``Name: "value"; ...`` entry."""
    return {k.strip(): v.strip().strip('"') for k, v in (part.split(':', 1) for part in line.split(';') if ':' in part)}


def test_an_install_never_deletes_and_an_uninstall_deletes_only_through_its_question():
    # An upgrade must never hurt an older install: its bundled copies stay until it is uninstalled.
    sections = {ln for ln in _iss_lines() if ln.startswith('[') and ln.endswith(']')}
    assert '[InstallDelete]' not in sections
    # [UninstallDelete]: only what Setup itself put beside the program, the offline data pack files
    # it copied and its language file ([INI]). The user's downloaded data goes only through the
    # uninstaller's question ([Code]).
    assert [_iss_entry(ln) for ln in _iss_section('UninstallDelete')] == [
        {'Type': 'filesandordirs', 'Name': '{app}\\data-packs'},
        {'Type': 'files', 'Name': '{app}\\setup.ini'}]


def test_only_the_pack_folder_is_writable_for_users():
    """The app, run as a standard user, deletes the pack files Setup copied once all they hold is
    installed; in Program Files that needs this one folder writable. Nothing else is."""
    from shared import offline_pack as op
    assert [_iss_entry(ln) for ln in _iss_section('Dirs')] == [
        {'Name': '{app}\\' + op.BESIDE_DIRNAME, 'Permissions': 'users-modify'}]
    assert not [ln for ln in _iss_lines() if 'Permissions' in ln and op.BESIDE_DIRNAME not in ln]


def test_setup_copies_the_pack_files_beside_it_into_the_program_folder():
    """A computer that never goes online: pack files in one folder with Setup are copied beside the
    program at install time (never compiled in), and none there is not an error."""
    from shared import offline_pack as op
    copies = [_iss_entry(ln) for ln in _iss_section('Files') if '{src}' in ln]
    assert len(copies) == 1
    entry = copies[0]
    folder, pattern = entry['Source'].rsplit('\\', 1)
    assert folder == '{src}' and entry['DestDir'] == '{app}\\' + op.BESIDE_DIRNAME
    flags = set(entry['Flags'].split())
    assert {'external', 'skipifsourcedoesntexist'} <= flags
    assert not flags & {'uninsneveruninstall', 'deleteafterinstall', 'onlyifdoesntexist'}
    for s in op.SETS:                                      # every pack file name, and nothing else
        for name in (op.pack_name(17, s), op.pack_name(17, s, 2, 3)):
            assert fnmatch.fnmatchcase(name, pattern)
    assert not fnmatch.fnmatchcase('GenizahSearchPro_V11.7.0_Setup.exe', pattern)
    # After the program's own files: the folder is inside the program's.
    files = _iss_section('Files')
    assert files.index(next(ln for ln in files if '{src}' in ln)) > 0


# ── The uninstaller's offer ─────────────────────────────────────────


def _iss_code():
    text = _iss_text()
    return text[text.index('\n[Code]\n'):]


_ADD = re.compile(r"^\s*Add(Downloaded|Folder)\((DataDir|IndexDir) \+ '([^']+)'\);", re.M)


def _uninstall_lists():
    lists = {'Downloaded': set(), 'Folder': set()}
    for kind, root, rel in _ADD.findall(_iss_code()):
        lists[kind].add((root, rel.replace('\\', '/')))
    return lists


def _expected_downloaded(tmp_path):
    """What the program downloads, or builds from its downloads, as the code names it."""
    from desktop import editions_index, index_download
    from shared import index_package, index_swap
    from shared.config import Config
    from shared.editions_indexer import EDITIONS_DIRNAME
    from shared.fjms_service import FjmsService
    from shared.local_index_leases import index_leases
    data = set()
    for s in dc.SPECS:
        if s.kind in dc.INDEX_KINDS:          # folders under the index folder (below)
            continue
        rel = posixpath.join(s.subdir, s.filename) if s.subdir else s.filename
        data |= {rel, rel + '.tmp'}          # desktop/data_update.py: a download goes to <target>.tmp
    corpus = dc.spec(dc.CORPUS_NAME)
    data.add(posixpath.join(corpus.subdir, dc.CORPUS_ATTRIBUTION_NAME))   # the credit beside it
    from shared.offline_pack import UNPACK_DIRNAME
    data.add(UNPACK_DIRNAME)                         # a zip of the offline data, unpacked while it is read
    fjms = dc.spec('fjms_enrichment.db')
    data.add(FjmsService._browse_cache_path(types.SimpleNamespace(
        _db_path=posixpath.join(fjms.subdir, fjms.filename))))

    root = str(tmp_path / 'Index')
    os.makedirs(root)

    def rel(path):
        return os.path.relpath(path, root).replace(os.sep, '/')

    live = index_swap.live_index_path(root)
    index = {rel(live), rel(index_swap.staged_index_path(root)), rel(index_swap.old_index_path(root)),
             rel(live) + index_swap.DISCARD_INFIX + '*'}
    browse_map = os.path.join(root, os.path.basename(Config.BROWSE_MAP))
    index |= {rel(browse_map), rel(index_swap.staged_browse_map_path(browse_map))}
    index |= {rel(p) for p in index_package.staging_paths(root)}
    index.add(index_package.FILES_NAME + index_swap.DOWNLOAD_SUFFIX)
    index.add(rel(index_download.parts_dir(root, '*')))
    # The letter-level index, its download's parts and staging all under it (desktop/passage_download.py).
    index.add(os.path.relpath(Config.PASSAGE_INDEX_DIR, Config.INDEX_DIR).replace(os.sep, '/'))
    editions = os.path.join(root, EDITIONS_DIRNAME)
    index |= {rel(editions), rel(editions_index.staged_dir(editions)),
              rel(editions + editions_index.PREVIOUS_SUFFIX), rel(editions_index.inputs_cache_path(editions))}
    readings = os.path.join(root, 'Readings')      # desktop/readings_index.py: the same lifecycle
    index |= {rel(readings), rel(editions_index.staged_dir(readings)), rel(readings + editions_index.PREVIOUS_SUFFIX),
              rel(readings) + '.research-lease.sqlite3'}
    before = set(os.listdir(root))
    with index_leases([editions]):
        pass
    # The readers' lease file beside the generation. index_leases names it from the normcased
    # path, which Windows lower-cases; the uninstaller's deletes ignore case there, so the name
    # is compared without it.
    lease = rel(editions) + '.research-lease.sqlite3'
    assert {n.casefold() for n in set(os.listdir(root)) - before} == {lease.casefold()}
    index.add(lease)
    return ({('DataDir', p) for p in data} | {('IndexDir', p) for p in index},
            {('DataDir', s.subdir) for s in dc.SPECS if s.kind not in dc.INDEX_KINDS and s.subdir}
            | {('IndexDir', posixpath.dirname(rel(index_download.parts_dir(root, '*'))))})


def test_the_uninstall_list_is_the_catalogue_and_the_index_layout(tmp_path, monkeypatch):
    monkeypatch.delenv('GENIZAH_EDITIONS_DIR', raising=False)
    downloaded, folders = _expected_downloaded(tmp_path)
    lists = _uninstall_lists()
    assert lists['Downloaded'] == downloaded, (
        f"only in the .iss: {sorted(lists['Downloaded'] - downloaded)}; "
        f"missing from it: {sorted(downloaded - lists['Downloaded'])}")
    assert lists['Folder'] == folders


def _routine(code, name):
    """The text of the [Code] procedure or function ``name``, up to its closing ``end;``."""
    start = re.search(rf"^(procedure|function) {name}\b", code, re.M)
    assert start, f"{name} is not in the [Code] section"
    return code[start.start():code.index('\nend;\n', start.start()) + len('\nend;\n')]


def test_the_uninstaller_reads_only_its_own_users_local_app_data(monkeypatch):
    from shared.config import Config
    code = _iss_code()
    roots = dict(re.findall(r"(DataDir|IndexDir) := Root \+ '([^']*)';", code))
    assert roots == {'DataDir': 'data\\', 'IndexDir': 'Index\\'}
    assert code.count('ExpandConstant(') == 1, "no other folder is read or deleted"
    assert "Base := ExpandConstant('{localappdata}\\GenizahSearchPro\\');" in code
    # The lists are made only by ListDownloadedIn, of the base folder and of the folder the identity
    # check accepted (test_the_other_drive_is_touched_only_after_the_identity_check).
    assert code.count('DataDir :=') == 1 and code.count('IndexDir :=') == 1
    adds = [ln for ln in code.splitlines()
            if re.search(r'\bAdd(Downloaded|Folder)\(', ln) and not ln.startswith('procedure ')]
    assert all(_ADD.match(ln) for ln in adds), [ln for ln in adds if not _ADD.match(ln)]
    assert all(ln in _routine(code, 'ListDownloadedIn') for ln in adds)
    # The same folders as the program's (a portable or legacy index folder is not this user's data).
    assert Config._APPDATA_PATH.replace('\\', '/').endswith('/GenizahSearchPro/Index')
    monkeypatch.setenv('LOCALAPPDATA', os.environ.get('LOCALAPPDATA', os.path.expanduser('~')))
    assert dc.user_data_dir().replace('\\', '/').endswith('/GenizahSearchPro/data')
    for other in ('{userappdata}', '{commonappdata}', '{userdocs}', '{%', 'C:\\Users', '{app}'):
        assert other not in code
    # One deletion, of the listed entries only; folders removed only when empty.
    assert code.count('DelTree(') == 1 and 'DelTree(DownloadedData[I], False, True, True)' in code
    assert code.count('RemoveDir(') == 1 and 'RemoveDir(EmptiedFolders[I])' in code
    assert 'DeleteFile(' not in code


def _hits(pattern, path):
    parts = path.split('/')
    return any(fnmatch.fnmatchcase('/'.join(parts[:n]), pattern) for n in range(1, len(parts) + 1))


def test_the_uninstall_list_never_reaches_the_users_own_data():
    from shared import data_state
    from shared.config import Config
    from shared.joins_manager import JoinsManager
    from shared.lists_manager import ListsManager
    from shared.session_persistence import HISTORY_FILE

    def rel(path):
        return os.path.relpath(path, Config.INDEX_DIR).replace(os.sep, '/')

    own = {('IndexDir', rel(p)) for p in (
        Config.LOCAL_INDEX_DIR, Config.LOCAL_LAB_INDEX_DIR, Config.LOCAL_PASSAGE_INDEX_DIR,   # My Library
        Config.CONFIG_FILE, Config.SESSION_FILE, Config.LANGUAGE_FILE, Config.LAB_DIR,       # settings
        Config.LOG_FILE, Config.IMAGE_CACHE_DIR, ListsManager.LISTS_FILE, JoinsManager.JOINS_FILE,
        HISTORY_FILE)}
    own.add(('DataDir', data_state.STATE_FILENAME))           # the update list's rollback floor
    for root, pattern in _uninstall_lists()['Downloaded']:
        assert pattern and '..' not in pattern.split('/') and pattern.strip('*/')
        for own_root, path in own:
            assert not (root == own_root and _hits(pattern, path)), f"{pattern} would delete {path}"


def test_the_uninstall_list_never_names_what_finds_the_data_again():
    """The marker, the pointer, the locks and the saved puzzles stay, on the other drive too: a new
    installation finds the data by them, and the question promises the puzzles. Only folders the
    deletion emptied are removed, never a data folder itself."""
    from shared import data_location as dl
    keep = {dl.MARKER_FILENAME, dl.DATA_LOCK_FILENAME, dl.POINTER_FILENAME, dl.JOURNAL_FILENAME,
            dl.BASE_LOCK_FILENAME, dl.UPDATE_FLOOR_FILENAME, 'joins_data', 'cache'}
    lists = _uninstall_lists()
    for root, pattern in lists['Downloaded'] | lists['Folder']:
        assert root in ('DataDir', 'IndexDir') and pattern.strip('*/')
        assert not any(_hits(pattern, name) or fnmatch.fnmatchcase(name, pattern.split('/')[0])
                       for name in keep), pattern
    code = _iss_code()
    for name in ('MarkerFile', 'PointerFile', 'JournalFile'):
        assert not re.search(rf"(DelTree|RemoveDir|Add\w*)\([^)]*\b{name}\b", code)


def test_the_uninstaller_reads_the_pointer_and_the_marker_the_program_writes(tmp_path, monkeypatch):
    """The uninstaller's names and keys are the program's (shared/data_location.py): the pointer,
    the journal and the marker, their format, and the fields it compares."""
    import codecs
    from shared import data_location as dl
    code = _iss_code()
    names = dict(re.findall(r"^\s*(PointerFile|JournalFile|MarkerFile|FieldsFormat|ActiveState) = '([^']*)';",
                            code, re.M))
    assert names == {'PointerFile': dl.POINTER_FILENAME, 'JournalFile': dl.JOURNAL_FILENAME,
                     'MarkerFile': dl.MARKER_FILENAME, 'FieldsFormat': str(dl.FORMAT),
                     'ActiveState': dl.ACTIVE}
    read = {}
    for lines, key in re.findall(r"FieldValue\((PointerLines|MarkerLines), '([^']+)'\)", code):
        read.setdefault(lines, set()).add(key)
    assert read == {'PointerLines': {'root', 'dataset_id', 'copy_id'},
                    'MarkerLines': {'dataset_id', 'copy_id', 'state'}}
    assert "FieldValue(Lines, 'format') = FieldsFormat" in _routine(code, 'LoadFields')

    monkeypatch.setenv('LOCALAPPDATA', str(tmp_path / 'local'))
    folder = str(tmp_path / 'other' / 'Genizah data')
    os.makedirs(folder)
    marker = dl.new_marker()
    dl.write_marker(folder, marker)
    dl.write_pointer(dl.Pointer(root=folder, dataset_id=marker.dataset_id, copy_id=marker.copy_id))
    for path, lines in ((dl.pointer_path(), 'PointerLines'), (dl.marker_path(folder), 'MarkerLines')):
        raw = Path(path).read_bytes()
        # LoadStringsFromFile reads UTF-8 by its byte-order mark (a Hebrew folder name), and the
        # uninstaller skips the mark before the first key (FieldValue).
        assert raw.startswith(codecs.BOM_UTF8)
        rows = [ln for ln in raw[len(codecs.BOM_UTF8):].decode('utf-8').split('\r\n') if ln]
        fields = dict(ln.split('=', 1) for ln in rows)
        assert len(fields) == len(rows), "each key once: the uninstaller reads a key given twice as none"
        assert fields['format'] == str(dl.FORMAT)
        assert read[lines] <= set(fields)
    assert dl.read_marker(folder).state == dl.ACTIVE


def test_the_other_drive_is_touched_only_after_the_identity_check():
    """Decision 0014: the other drive's entries are listed only when no move is
    unfinished, the pointer names a folder other than the base, that folder's marker carries the
    pointer's data set and copy and is in use, and no link is on the way. The base folder's are
    listed as before."""
    code = _iss_code()
    check = _routine(code, 'CheckOtherFolder')
    accept = check.index('OtherFolder := Root;')
    assert check.count('OtherFolder := ') == 2 and check.index("OtherFolder := '';") < accept
    for condition in ("FileOrDirExists(Base + PointerFile)",
                      "LoadFields(Base + PointerFile, PointerLines)",
                      "OnALetterDrive(Root)",
                      "CompareText(Root, Base) = 0",
                      "FileOrDirExists(Base + JournalFile)",
                      "LoadFields(Root + MarkerFile, MarkerLines)",
                      "FieldValue(MarkerLines, 'dataset_id') <> DataSetId",
                      "FieldValue(MarkerLines, 'copy_id') <> CopyId",
                      "FieldValue(MarkerLines, 'state') <> ActiveState",
                      "LinkOnTheWay(Root)"):
        assert condition in check[:accept], condition
    # Each refusal ends the check: as many Exits as refusals, all before the folder is accepted.
    assert check[:accept].count('Exit;') == check.count('Exit;') == 8
    assert 'OtherFolder :=' not in code.replace(check, '')
    # The link check: the folder, every folder above it, data and Index and what is directly in them.
    way = _routine(code, 'LinkOnTheWay')
    for part in ("IsLink(Folder + 'data')", "IsLink(Folder + 'Index')", "LinkIn(Folder + 'data\\')",
                 "LinkIn(Folder + 'Index\\')", 'ExtractFileDir(Current)'):
        assert part in way, part
    loop = way[way.index('while not Result do'):]
    assert 'Result := IsLink(Current);' in loop and 'Current := Up;' in loop
    assert 'FileAttrReparsePoint' in _routine(code, 'IsLink') and 'FileAttrReparsePoint' in _routine(code, 'LinkIn')
    # A key given twice reads as none, as the program's reader refuses it; the byte-order mark before
    # the first key is skipped, whether or not LoadStringsFromFile keeps it.
    field = _routine(code, 'FieldValue')
    assert 'if Found <> 1 then' in field and field.index('if Found <> 1 then') > field.index('Found := Found + 1;')
    assert re.search(r"if Line\[1\] = #\$FEFF then\s+Delete\(Line, 1, 1\);", field)
    # The folder counts as not checked from the moment a pointer is found, until it is accepted or
    # found to be the base folder.
    found = check.index('if not FileOrDirExists(Base + PointerFile) then')
    assert check.index('OtherNotChecked := True;') > found
    assert check.index('OtherNotChecked := True;') < check.index('LoadFields(Base + PointerFile, PointerLines)')
    assert check.count('OtherNotChecked := False;') == 3
    assert check.index('OtherNotChecked := False;', accept) > accept

    step = _routine(code, 'CurUninstallStepChanged')
    assert step.count('ListDownloadedIn(') == 2 and step.count('CheckOtherFolder(') == 1
    order = [step.index(s) for s in ('RunsAsSignedInUser', 'ListDownloadedIn(Base);', 'CheckOtherFolder(Base);',
                                     "if OtherFolder <> '' then", 'ListDownloadedIn(OtherFolder);',
                                     'SuppressibleMsgBox(Question', 'DelTree(')]
    assert order == sorted(order)
    assert step[step.index("if OtherFolder <> '' then"):].split('\n', 2)[1].strip() == 'ListDownloadedIn(OtherFolder);'


def test_the_question_names_the_other_drive_and_what_was_not_checked():
    text = _iss_text()
    code = _iss_code()

    def message(lang, key):
        return next(ln for ln in text.splitlines() if ln.startswith(f'{lang}.{key}='))

    for lang in ('english', 'hebrew'):
        assert '%1' in message(lang, 'OtherDataIncluded')
        assert '%1' in message(lang, 'OtherDataNotChecked')
        assert '%1' not in message(lang, 'OtherDataNotCheckedNoFolder')
    step = _routine(code, 'CurUninstallStepChanged')
    # The other folder is named only when something there is counted; the folder not checked is
    # named whenever there is one, in the question or, with nothing to delete, alone.
    assert "FmtMessage(CustomMessage('OtherDataIncluded'), [LeftToRight(" in step
    assert 'if Total > BaseTotal then' in step
    nothing = step[step.index('if Total = 0 then'):step.index('SizeLabel :=')]
    assert 'SuppressibleMsgBox(NotCheckedText, mbInformation, MB_OK, IDOK)' in nothing and 'Exit;' in nothing
    assert re.search(r"if OtherNotChecked then\s+Question := Question \+ #13#10#13#10 \+ NotCheckedText;", step)
    texts = _routine(code, 'NotCheckedText')
    assert "FmtMessage(CustomMessage('OtherDataNotChecked'), [LeftToRight(NotCheckedFolder)])" in texts
    assert "CustomMessage('OtherDataNotCheckedNoFolder')" in texts
    # A folder and a size are left to right in a Hebrew sentence.
    assert "Result := #$200E + Text + #$200E;" in _routine(code, 'LeftToRight')
    assert 'SizeLabel := LeftToRight(SizeText(Total));' in step


def test_the_uninstaller_asks_first_with_no_as_the_default_and_names_the_size():
    code = _iss_code()
    assert 'procedure CurUninstallStepChanged(CurUninstallStep: TUninstallStep);' in code
    assert 'if CurUninstallStep <> usPostUninstall then' in code
    ask = code.index('SuppressibleMsgBox(Question, mbConfirmation, MB_YESNO or MB_DEFBUTTON2, IDNO) <> IDYES then')
    assert code[ask:].split('\n', 2)[1].strip() == 'Exit;'
    assert ask < code.index('DelTree(')
    # Nothing there: no question.
    assert code.index('if Total = 0 then') < ask
    # The size, through %1, in both languages.
    assert "FmtMessage(CustomMessage('DeleteDownloadedData'), [SizeLabel])" in code
    text = _iss_text()
    for lang in ('english', 'hebrew'):
        for key in ('DeleteDownloadedData', 'DownloadedDataKept'):
            line = next(ln for ln in text.splitlines() if ln.startswith(f'{lang}.{key}='))
            assert ('%1' in line) == (key == 'DeleteDownloadedData')
    assert 'הספרייה שלי' in next(ln for ln in text.splitlines() if ln.startswith('hebrew.DownloadedDataKept='))


# ── check_thin_bundle.py --source ───────────────────────────────────


def _keys(*ids):
    out = {}
    for key_id in ids:
        out.update(new_key(key_id)[2])
    return out


def test_source_check_refuses_without_two_pinned_keys(ctb):
    problems = ctb.source_problems(keys=_keys('gs-data-1'), revoked=(), floor=3, published=3)
    assert len(problems) == 1 and '1 usable signing key' in problems[0]
    assert ctb.source_problems(keys={}, revoked=(), floor=3, published=3)


def test_source_check_does_not_count_a_revoked_key(ctb):
    problems = ctb.source_problems(keys=_keys('gs-data-1', 'gs-data-2'), revoked={'gs-data-2'}, floor=3,
                                   published=3)
    assert len(problems) == 1 and 'gs-data-2 (revoked)' in problems[0]


def test_source_check_refuses_a_key_that_is_not_32_bytes(ctb):
    keys = dict(_keys('gs-data-1', 'gs-data-2'), **{'gs-data-3': data_signing.base64.b64encode(b'x' * 31).decode()})
    problems = ctb.source_problems(keys=keys, revoked=(), floor=3, published=3)
    assert len(problems) == 1 and 'gs-data-3' in problems[0]


def test_source_check_refuses_floor_zero(ctb):
    problems = ctb.source_problems(keys=_keys('a', 'b'), revoked=(), floor=0, published=0)
    assert problems == [p for p in problems if 'MIN_MANIFEST_SEQUENCE is 0' in p] and problems


def test_source_check_refuses_a_floor_below_the_fixture(ctb):
    problems = ctb.source_problems(keys=_keys('a', 'b'), revoked=(), floor=3, published=5)
    assert len(problems) == 1 and 'below the newest published list (5' in problems[0]


def test_source_check_passes_with_two_keys_and_a_floor(ctb):
    assert ctb.source_problems(keys=_keys('a', 'b'), revoked=(), floor=5, published=5) == []


def test_source_check_refuses_a_research_database_in_the_spec(ctb, tmp_path):
    spec = tmp_path / 'x.spec'
    spec.write_text("datas = [('libraries.csv', '.'), ('pgp_data\\\\pgp.db', 'pgp_data'), "
                    "('fist_data\\\\vs_manifest.txt', 'fist_data')]\n", encoding='utf-8')
    problems = ctb.source_problems(keys=_keys('a', 'b'), revoked=(), floor=5, published=5, spec=str(spec))
    assert len(problems) == 2 and 'pgp.db' in problems[0] and 'vs_manifest.txt' in problems[1]


def test_source_check_reads_this_checkouts_keys_floor_and_fixture(ctb, monkeypatch, capsys):
    from shared import data_signing_keys as pinned
    published = json.loads((REPO / 'tests' / 'fixtures' / 'data_manifest_latest.json').read_text())['sequence']
    monkeypatch.setattr(pinned, 'KEYS', _keys('gs-data-1', 'gs-data-2'))
    monkeypatch.setattr(pinned, 'REVOKED', frozenset())
    monkeypatch.setattr(pinned, 'MIN_MANIFEST_SEQUENCE', max(published, 1))
    assert ctb.main(['--source']) == 0
    monkeypatch.setattr(pinned, 'KEYS', {})
    assert ctb.main(['--source']) == 1
    assert 'usable signing key' in capsys.readouterr().err


# ── check_thin_bundle.py --dist ─────────────────────────────────────


def _dist(tmp_path):
    root = tmp_path / 'GenizahSearchPro'
    (root / '_internal' / 'shared').mkdir(parents=True)
    (root / 'GenizahSearchPro.exe').write_bytes(b'MZ')
    for name in CORE - {'shared'}:
        (root / '_internal' / name).write_bytes(b'x')
    (root / '_internal' / 'shared' / 'export_utils.py').write_text('', encoding='utf-8')
    return root


def test_dist_check_passes_a_clean_tree(ctb, tmp_path):
    root = _dist(tmp_path)
    assert ctb.dist_problems(str(root)) == []
    assert ctb.main(['--dist', str(root)]) == 0


@pytest.mark.parametrize('rel', ['_internal/pgp_data/pgp.db', '_internal/fist_data/vs_manifest.txt',
                                 '_internal/libraries_translations.db', '_internal/bodleian_master_index.csv',
                                 '_internal/catalog_data/CATALOG_TEXT.DB', '_internal/NOT_FOR_RELEASE.txt',
                                 'NOT_FOR_RELEASE.txt'])
def test_dist_check_refuses_a_database_vs_manifest_or_the_dev_marker(ctb, tmp_path, rel):
    root = _dist(tmp_path)
    (root / rel).parent.mkdir(parents=True, exist_ok=True)
    (root / rel).write_bytes(b'x')
    problems = ctb.dist_problems(str(root))
    assert len(problems) == 1 and problems[0].startswith(os.path.normpath(rel))
    assert ctb.main(['--dist', str(root)]) == 1


@pytest.mark.parametrize('rel', ['GenizahSearchPro.exe', '_internal/libraries.csv', '_internal/shared'])
def test_dist_check_refuses_a_missing_exe_or_core_file(ctb, tmp_path, rel):
    import shutil
    root = _dist(tmp_path)
    target = root / rel
    shutil.rmtree(target) if target.is_dir() else target.unlink()
    problems = ctb.dist_problems(str(root))
    assert len(problems) == 1 and os.path.basename(rel) in problems[0]


def test_dist_check_refuses_a_tree_that_is_not_there(ctb, tmp_path):
    assert 'no built program' in ctb.dist_problems(str(tmp_path / 'nothing'))[0]


# ── check_thin_bundle.py --online ───────────────────────────────────

KEY_ID, KEY, KEYS = new_key('gs-test-1')


def _matching_record():
    from shared import index_provenance as prov
    from shared.index_seams import INDEX_FORMAT_VERSION
    from shared.indexer import INDEX_BUILDER_VERSION
    return {'builder_version': INDEX_BUILDER_VERSION, 'analyzer_hash': prov.analyzer_hash(),
            'tantivy_version': prov.tantivy_version(), 'index_format': INDEX_FORMAT_VERSION,
            'schema_hash': prov.expected_schema_hash()}


def _index_entry(record):
    return {'kind': 'tantivy-index', 'version': '1.0', 'compression': 'zstd', 'format': 'tar', 'app': '',
            'files_sha256': '0' * 64, 'provenance_sha256': '0' * 64, 'provenance': record,
            'unpacked_bytes': 100,
            'parts': [{'url': DOWNLOAD + 'main-index-1.0.tar.zst', 'bytes': 10, 'sha256': '0' * 64}]}


def _complete_artifacts(ctb):
    artifacts = {}
    for s in dc.SPECS:
        if s.kind == dc.INDEX:
            artifacts[s.name] = _index_entry(_matching_record())
        elif ctb.recommended(s):
            artifacts[s.name] = sqlite_entry(b'data of ' + s.name.encode(), name=s.name, version='1.0.0')
    return artifacts


def _published(artifacts, sequence=5, key=(KEY_ID, KEY)):
    release = FakeRelease()
    release.put(data_signing.envelope_name(sequence),
                data_signing.make_envelope(manifest_bytes(sequence, artifacts), [key]))
    return release


def test_the_first_run_set_is_the_index_and_every_database_but_visual_similarity(ctb):
    """One that the list may gain later (``follows``) is not asked of every list."""
    assert {s.name for s in dc.SPECS if ctb.recommended(s)} == \
        {s.name for s in dc.SPECS if s.kind != dc.FILE and not s.follows} - {'visual_similarity.db'}


OFFLINE_PACK = ['GenizahSearch-data-5-index-1of2.zip', 'GenizahSearch-data-5-index-2of2.zip',
                'GenizahSearch-data-5-databases.zip', 'GenizahSearch-data-5-visual.zip']


def test_online_check_passes_a_list_that_serves_the_first_run(ctb):
    release = _published(_complete_artifacts(ctb))
    release.put_release('offline-5', OFFLINE_PACK)
    assert ctb.online_problems(release.get, keys=KEYS, revoked=(), floor=5, app_version='11.7.0') == []


def test_online_check_names_each_gap(ctb):
    artifacts = _complete_artifacts(ctb)
    del artifacts['pgp.db']
    artifacts['fjms_enrichment.db']['app'] = '>=99.0'
    artifacts['main-index']['provenance'] = dict(artifacts['main-index']['provenance'], analyzer_hash='other')
    release = _published(artifacts, sequence=5)
    problems = ctb.online_problems(release.get, keys=KEYS, revoked=(), floor=6, app_version='11.7.0')
    assert len(problems) == 5, problems
    assert 'below this build\'s floor' in problems[0]
    assert any(p.startswith('pgp.db') and 'not in list 5' in p for p in problems)
    assert any(p.startswith('fjms_enrichment.db') and '>=99.0' in p for p in problems)
    assert any(p.startswith('main-index 1.0') and 'analyzer_hash' in p for p in problems)
    assert any('offline data pack of list 5 is not published (offline-5)' in p for p in problems)


def test_online_check_requires_every_file_of_the_offline_packs_first_run_sets(ctb):
    release = _published(_complete_artifacts(ctb))
    release.put_release('offline-5', ['GenizahSearch-data-5-index-2of2.zip', 'GenizahSearch-data-5-visual.zip'])
    problems = ctb.online_problems(release.get, keys=KEYS, revoked=(), floor=5, app_version='11.7.0')
    assert problems == ['the offline data pack offline-5: the index set lacks file(s) 1of2',
                        'the offline data pack offline-5: no databases set for list 5']
    assert ctb.offline_release_url('https://api.github.com/repos/gershuni/GenizahSearch/releases/tags/data-test', 9) \
        == 'https://api.github.com/repos/gershuni/GenizahSearch/releases/tags/offline-9'


def test_online_check_refuses_a_list_this_build_cannot_verify(ctb):
    _, other, _ = new_key('not-pinned')
    release = _published(_complete_artifacts(ctb), key=('not-pinned', other))
    [problem] = ctb.online_problems(release.get, keys=KEYS, revoked=(), floor=5, app_version='11.7.0')
    assert 'cannot be used (unverified)' in problem
    [problem] = ctb.online_problems(release.get, keys={}, revoked=(), floor=5, app_version='11.7.0')
    assert data_signing.NO_KEY_PINNED in problem


def test_online_reads_only_this_repositorys_releases(ctb):
    assert ctb.release_url_allowed('https://api.github.com/repos/gershuni/GenizahSearch/releases/tags/data-test')
    assert not ctb.release_url_allowed('https://api.github.com/repos/someone/else/releases/tags/data-test')
    assert not ctb.release_url_allowed('http://api.github.com/repos/gershuni/GenizahSearch/releases/tags/x')
    with pytest.raises(SystemExit):
        ctb.main(['--online', '--release-url', 'https://example.com/repos/gershuni/GenizahSearch/releases/'])
    with pytest.raises(SystemExit):
        ctb.main(['--source', '--release-url', 'https://api.github.com/repos/gershuni/GenizahSearch/releases/x'])


def _procedure(code, header):
    start = code.index(header)
    return code[start:code.index('\nend;', start)]


def test_the_uninstaller_offers_the_deletion_only_to_the_signed_in_user():
    # A standard user who types an administrator's password runs the uninstaller as the
    # administrator: {localappdata} is then the administrator's, and the question would count and
    # delete their data in the signed-in user's name (seen 2026-12-07 on a test account).
    code = _iss_code()
    step = _procedure(code, 'procedure CurUninstallStepChanged(CurUninstallStep: TUninstallStep);')
    guard = step.index('if not RunsAsSignedInUser then')
    assert step.index('if CurUninstallStep <> usPostUninstall then') < guard < step.index('ListDownloadedIn(Base);')
    assert guard < step.index('CheckOtherFolder(Base);')
    assert guard < step.index('SuppressibleMsgBox(') < step.index('DelTree(')
    assert 'Exit;' in step[guard:step.index('ListDownloadedIn(Base);')]
    check = _procedure(code, 'function RunsAsSignedInUser: Boolean;')
    # The owner of this session's desktop against the uninstaller's own owner; unreadable is "no".
    assert check.split('begin', 1)[1].lstrip().startswith('Result := False;')
    assert "Name = ''explorer.exe'' AND SessionId = " in check
    assert 'ProcessId = ' in check and 'GetCurrentProcessId' in check
    assert check.count('ProcessOwner(') == 2 and 'Result := Desktop = Me;' in check
    assert 'except' in check and check.split('except', 1)[1].count('Result := False;') == 1
    owner = _procedure(code, 'function ProcessOwner(Proc: Variant): String;')
    assert "ExecMethod_('GetOwner')" in owner and "Result := ''" in owner


def test_the_size_in_the_question_uses_marks_the_message_box_can_draw():
    # U+2066/U+2069 (isolates) show as boxes in the Windows message box; U+200E (LRM) shows as nothing.
    text = _iss_text()
    assert '#$2066' not in text and '#$2069' not in text
    code = _iss_code()
    assert 'Result := #$200E + Text + #$200E;' in _routine(code, 'LeftToRight')
    assert 'SizeLabel := LeftToRight(SizeText(Total));' in code


def test_setup_leaves_its_language_for_the_programs_first_start():
    from shared import first_language
    lines = _iss_lines()
    ini = [ln for ln in lines if ln.startswith('Filename: "{app}\\' + first_language.SETUP_INI + '"')]
    assert ini == ['Filename: "{app}\\setup.ini"; Section: "Setup"; Key: "Language"; String: "{language}"; '
                   'Flags: uninsdeletesection']
    assert lines.index('[INI]') < lines.index(ini[0])
    assert 'Type: files; Name: "{app}\\setup.ini"' in lines
    # {language} is the [Languages] entry's name: the two names the program maps.
    names = set(re.findall(r'^Name: "(\w+)"; MessagesFile:', _iss_text(), re.M))
    assert names == set(first_language.SETUP_NAMES)


def test_the_last_page_offers_no_browser_download_of_the_transcriptions():
    """The program downloads, and checks, the transcriptions itself when it builds the index here
    (desktop/first_run_data.py); the old tick that opened Zenodo in a browser is gone."""
    run = _iss_section('Run')
    assert not [ln for ln in run if 'zenodo' in ln.lower()]
    assert 'DownloadTranscriptions' not in _iss_text()
    assert [_iss_entry(ln)['Description'] for ln in run] == [
        "{cm:LaunchProgram,{#StringChange(MyAppName, '&', '&&')}}", "{cm:VisitWebsite}"]
