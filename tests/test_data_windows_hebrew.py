# -*- coding: utf-8 -*-
"""The Data Manager and the research-data update window in Hebrew.

1. Every literal ``tr()`` key in desktop/data_manager.py, desktop/data_update.py,
   desktop/data_wording.py, desktop/first_run_data.py, desktop/index_download.py,
   desktop/offline_pack.py, the start gate (desktop/data_location_gate.py), the Settings box
   "Where the data is kept" (desktop/data_location_box.py), the folder checks
   (desktop/data_location_pick.py), the move (desktop/data_move.py) and its window
   (desktop/data_move_window.py), asking for a move in Settings (desktop/data_move_ask.py), the
   Settings data rows, the items of shared/data_catalog.py, its source words and its Remove
   templates, and the offline data pack's refusals (shared/offline_pack.py) has a Hebrew entry
   naming the same placeholders.
2. The Remove confirmation is Hebrew in Hebrew (its template is translated before it is
   filled; the English sentence it used to build matched no key).
3. A figure with its unit, or a version, sits in a left-to-right isolate in Hebrew, and
   nothing is added in English.
4. A ``requests`` error reads as a plain sentence; the raw exception is only in the log. A
   refused Remove shows no OS text or path.
"""
import ast
import logging
import re
import sqlite3
import sys
from pathlib import Path

import pytest
import requests

pytestmark = pytest.mark.gui  # imports PyQt6: gui bucket only

from PyQt6.QtWidgets import QApplication, QMessageBox, QWidget  # noqa: E402

APP = QApplication.instance() or QApplication(sys.argv)

import genizah_core  # noqa: E402
from desktop import data_manager as dmg  # noqa: E402
from desktop import data_update as du  # noqa: E402
from desktop import data_wording as dw  # noqa: E402
from desktop import first_run_data as fr  # noqa: E402
from desktop import index_download as idl  # noqa: E402
from shared import data_catalog as dc  # noqa: E402
from shared import data_manifest  # noqa: E402
from shared import offline_pack  # noqa: E402
from shared.genizah_translations import TRANSLATIONS  # noqa: E402
from tests.data_release_fakes import sqlite_entry  # noqa: E402

@pytest.fixture(autouse=True)
def _app_logger_reaches_caplog(monkeypatch):
    """Records of the 'genizah' loggers reach caplog, whatever ran before.

    The desktop modules log under 'genizah.desktop.*', so their lines reach genizah.log.
    Importing genizah_core anywhere earlier in the run configures the app's 'genizah' logger
    with propagate=False (genizah_core.configure_logger), and caplog listens on the root
    logger: the log assertions here would then depend on which test files share the process.
    """
    monkeypatch.setattr(logging.getLogger("genizah"), "propagate", True)


ROOT = Path(__file__).resolve().parent.parent
LRI, PDI = "⁦", "⁩"
HEBREW = re.compile(r"[֐-׿]")
PLACEHOLDER = re.compile(r"\{[^{}\s]*\}")
URL = "https://github.com/gershuni/GenizahSearch/releases/download/data-latest/"

#: The Settings window's data rows (desktop/settings_dialogs.py, "Data & Index" and "Updates").
SETTINGS_KEYS = ("Manage data...", "Install {label} data", "Version: {version}", "Research data",
                 "Download, update, check or remove each item, or install from a file.",
                 "Indexes built on this computer", "Letter-level index", "Letter-level index for My Library",
                 "Build / Rebuild",
                 "Usually downloaded. Building it here reads the transcriptions and takes a while.",
                 "Usually downloaded. Building it here reads the transcriptions: about 10 minutes, with about {} GB "
                 "free while it runs; the index is about 3.5 GB.", "Download...",
                 "For the texts in My Library. It does not update by itself: rebuild it after My Library changes.")


@pytest.fixture
def hebrew(monkeypatch):
    monkeypatch.setattr(genizah_core, 'CURRENT_LANG', 'he')


@pytest.fixture
def english(monkeypatch):
    monkeypatch.setattr(genizah_core, 'CURRENT_LANG', 'en')


def literal_tr_keys(path):
    tree = ast.parse((ROOT / path).read_text(encoding='utf-8'))
    return {n.args[0].value for n in ast.walk(tree)
            if isinstance(n, ast.Call) and getattr(n.func, 'id', None) == 'tr' and n.args
            and isinstance(n.args[0], ast.Constant) and isinstance(n.args[0].value, str)}


MODULES = ('desktop/data_manager.py', 'desktop/data_update.py', 'desktop/data_wording.py',
           'desktop/first_run_data.py', 'desktop/index_download.py', 'desktop/offline_pack.py',
           'desktop/passage_download.py', 'desktop/passage_offer.py', 'desktop/data_location_gate.py',
           'desktop/data_location_box.py', 'desktop/data_location_pick.py', 'desktop/data_move.py',
           'desktop/data_move_window.py', 'desktop/data_move_ask.py')


def all_keys():
    keys = set()
    for path in MODULES:
        keys |= literal_tr_keys(path)
    keys |= {c for c in dmg.COLUMNS if c}
    keys |= {k for s in dc.SPECS for k in (s.label, s.powers)}   # the Settings rows' names too
    keys |= set(dc.REMOVE_TEMPLATES.values()) | {dc.bundled_word(True), dc.bundled_word(False)}
    keys |= set(dw._FIXED) | {k for _, k in dw._FILLED} | {k for _, k in dw._PREFIXED}
    keys |= set(SETTINGS_KEYS) | {idl.NO_INDEX}
    keys |= set(offline_pack.MESSAGES)          # translated before they are filled
    from desktop import passage_download
    keys |= {idl.PART_MISMATCH, passage_download.PART_MISMATCH}   # fetch_part's words, per index
    from desktop import first_run_data
    keys.add(first_run_data.LETTER_CAPTION)
    from desktop import passage_offer
    keys |= {passage_offer.HEADING, passage_offer.BODY, passage_offer.DOWNLOAD_LINE, passage_offer.BUILD_LINE,
             passage_offer.BUILD_INSTEAD_LINE, passage_offer.CORPUS_FIRST, passage_offer.NOTHING}
    keys |= {dc.REPLACE_BUILT_V07, dc.REPLACE_BUILT_UNKNOWN, dc.REPLACE_BUILT_V08}
    return keys


def test_the_scan_finds_the_keys_it_is_meant_to_check():
    """The control: an empty scan would pass the test below."""
    keys = all_keys()
    assert {"Update all", "Open Data Manager", "PGP documents", "Data", "the connection was lost.",
            "Manage data...", "Set up the research data", "Do not ask again", "From a folder or zip file...",
            "No internet on this computer?", "MiDRASH transcriptions file", "Choose a zip file...",
            "from an earlier version of the app", "installed (version unknown)",
            "The search index is installed.", "Installing {name} from the file ({n} of {total})...",
            "The file could not be read: {detail}", "incomplete: part {n} is in another file of this pack",
            offline_pack.NOT_A_PACK} <= keys
    assert len(keys) > 120


def test_every_key_has_hebrew_with_the_same_placeholders():
    missing = sorted(k for k in all_keys() if k not in TRANSLATIONS)
    assert not missing, missing
    english = sorted(k for k in all_keys() if not HEBREW.search(TRANSLATIONS[k]))
    assert not english, english
    bad = {k: TRANSLATIONS[k] for k in all_keys()
           if sorted(PLACEHOLDER.findall(k)) != sorted(PLACEHOLDER.findall(TRANSLATIONS[k]))}
    assert not bad, bad


# ── Remove ──────────────────────────────────────────────────────────


@pytest.mark.parametrize('version, bundled_exists, bundled_version', [
    ('2.3.0', True, '2.1.0'), ('2.3.0', True, None), ('2.3.0', False, None),
    (None, True, '2.1.0'), (None, True, None), (None, False, None),
])
def test_the_remove_confirmation_is_hebrew(hebrew, version, bundled_exists, bundled_version):
    disk = dc.DiskState(status=dc.INSTALLED, source=dc.DOWNLOADED, version=version,
                        bundled_exists=bundled_exists, bundled_version=bundled_version)
    text = dc.remove_confirmation(dc.spec('pgp.db'), disk, tr=genizah_core.tr, value=dw.ltr)
    assert text.startswith("להסיר") and "מסמכי PGP" in text and "Remove" not in text
    for v in (version, bundled_version):
        if v:
            assert f"{LRI}{v}{PDI}" in text


@pytest.mark.parametrize('frozen, back', [
    (True, "בעותק שנשאר מגרסה קודמת של התוכנה"),
    (False, "בעותק שבתיקיית התוכנה"),
])
def test_the_dialog_asks_in_hebrew(hebrew, tmp_path, monkeypatch, frozen, back):
    data_dir, bundle = tmp_path / 'data', tmp_path / 'bundle'
    for folder, version in ((bundle, '1.0.0'), (data_dir, '2.3.0')):
        path = folder / 'pgp_data' / 'pgp.db'
        path.parent.mkdir(parents=True)
        conn = sqlite3.connect(str(path))
        conn.execute("CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT)")
        conn.execute("INSERT INTO meta VALUES ('version', ?)", (version,))
        conn.commit()
        conn.close()
    monkeypatch.setattr(dc, 'bundle_dir', lambda root='internal': str(bundle))
    monkeypatch.setattr(dc.sys, 'frozen', frozen, raising=False)
    dlg = dmg.DataManagerDialog(None, data_dir=str(data_dir))
    disk = dc.inspect_artifact(dc.spec('pgp.db'), str(data_dir), str(bundle))
    asked = []
    dlg.remove(dc.spec('pgp.db'), disk, confirm=lambda t: asked.append(t) and False)
    assert asked[0] == (f"להסיר את גרסה ⁦2.3.0⁩ של מסמכי PGP שהורדה? לאחר מכן התוכנה תשתמש "
                        f"{back}, גרסה ⁦1.0.0⁩.")


@pytest.mark.parametrize('frozen, word', [(True, "מגרסה קודמת של התוכנה"), (False, "בתיקיית התוכנה")])
def test_the_source_column_names_a_copy_an_earlier_version_left(hebrew, tmp_path, monkeypatch, frozen, word):
    monkeypatch.setattr(dc.sys, 'frozen', frozen, raising=False)
    dlg = dmg.DataManagerDialog(None, data_dir=str(tmp_path))
    dlg.disk = {s.name: dc.DiskState() for s in dc.SPECS}
    dlg.disk['pgp.db'] = dc.DiskState(status=dc.INSTALLED, source=dc.BUNDLED, version='1.0.0')
    dlg.refresh()
    assert dlg.table.item([s.name for s in dc.SPECS].index('pgp.db'), 2).text() == word


def test_the_first_run_box_is_hebrew_with_its_figures_isolated(hebrew, tmp_path, monkeypatch):
    from shared.data_manifest import Offer, Part
    monkeypatch.setattr(dc, 'bundle_dir', lambda root='internal': str(tmp_path / 'program'))
    mb = 1024 * 1024
    offers = {'pgp.db': Offer('pgp.db', 'sqlite', '2.0.0', [Part(URL + 'pgp', 3 * mb, 'a' * 64)], bytes=5 * mb,
                              sha256='b' * 64)}
    box = fr.FirstRunDialog(None, False, ['pgp.db'], data_dir=str(tmp_path / 'data'),
                            volume=lambda folder: ('v', 10 ** 12))
    box._on_listed(dmg.ListResult(data_manifest.VERIFIED, offers, sequence=2))
    assert box.windowTitle() == "הגדרת נתוני המחקר"
    assert box.heading.text() == "חלק ממאגרי המחקר עדיין אינם במחשב זה."
    # One database missing: its tickbox goes by its own name, not "the research databases (1)".
    assert box.checks['pgp.db'].text() == "מסמכי PGP" and box.checks['pgp.db'].isChecked()
    assert box.btn_download.text() == f"הורד ({LRI}3.0 MB{PDI})"
    assert box.findChild(QWidget, 'size:pgp.db').text() == f"{LRI}3.0 MB{PDI}"
    assert box.findChild(QWidget, 'line').text() == f"{LRI}3.0 MB{PDI} להורדה, כ-{LRI}5.0 MB{PDI} בכונן"
    assert box.db_link is None and box.dont_ask.text() == "אל תשאל שוב"   # one database: no list
    assert box.btn_from_file.text() == "אין אינטרנט במחשב הזה?"
    assert all(HEBREW.search(w.text()) for w in (box.status, box.btn_later, box.heading, box.subtitle))


def test_a_refused_remove_shows_no_os_text_or_path(english, tmp_path, monkeypatch, caplog):
    path = tmp_path / 'pgp_data' / 'pgp.db'
    path.parent.mkdir(parents=True)
    path.write_bytes(b'x')
    monkeypatch.setattr(du, 'release_sidecar_handles', lambda on_reset=None: None)

    def locked(p):
        raise PermissionError(32, "The process cannot access the file", str(path))

    monkeypatch.setattr(dmg.os, 'remove', locked)
    shown = []
    monkeypatch.setattr(QMessageBox, 'warning', lambda parent, title, text: shown.append(text))
    dlg = dmg.DataManagerDialog(None, data_dir=str(tmp_path))
    disk = dc.DiskState(status=dc.INSTALLED, source=dc.DOWNLOADED, path=str(path), version='2.0.0')
    with caplog.at_level(logging.WARNING, logger='genizah.desktop.data_manager'):
        assert not dlg.remove(dc.spec('pgp.db'), disk, confirm=lambda t: True)
    assert shown == ["The file is in use. Restart the app and remove it again."]
    assert "cannot access the file" in caplog.text


# ── Figures and units ───────────────────────────────────────────────


def test_a_figure_with_its_unit_is_isolated_in_hebrew_only(monkeypatch):
    monkeypatch.setattr(genizah_core, 'CURRENT_LANG', 'he')
    assert dw.size_text(2150 * 1024 * 1024) == f"{LRI}2.1 GB{PDI}"
    assert dw.size_text(0) == ""
    assert genizah_core.tr("{mb} to download").format(mb=dw.size_text(1024 * 1024)) == \
        f"{LRI}1.0 MB{PDI} להורדה"
    monkeypatch.setattr(genizah_core, 'CURRENT_LANG', 'en')
    assert dw.size_text(1024 * 1024) == "1.0 MB"
    assert dw.size_text(int(9.59 * 1024 ** 3)) == "9.6 GB" and dw.size_text(1023 * 1024 * 1024) == "1023.0 MB"


def test_the_size_column_keeps_its_figures_in_order(hebrew, tmp_path):
    dlg = dmg.DataManagerDialog(None, data_dir=str(tmp_path))
    dlg.disk = {s.name: dc.DiskState() for s in dc.SPECS}
    dlg.disk['pgp.db'] = dc.DiskState(status=dc.INSTALLED, source=dc.BUNDLED, version='1.0.0',
                                      size=1024 * 1024)
    offer = data_manifest.parse_offer('pgp.db', sqlite_entry(b'x' * (3 * 1024 * 1024), 'pgp.db', '2.0.0'))
    dlg._on_listed(dmg.ListResult(data_manifest.VERIFIED, {'pgp.db': offer}, '', sequence=3))
    row = [s.name for s in dc.SPECS].index('pgp.db')
    # Installed: its size on disk only (the update's download size is no longer beside it).
    assert dlg.table.item(row, 3).text() == f"{LRI}1.0 MB{PDI}"
    assert dlg.table.item(row, 1).text() == f"{LRI}1.0.0{PDI}"
    assert dlg.table.item(row, 0).text() == "מסמכי PGP"
    assert dlg.table.item(row, 4).toolTip() == f"גרסה {LRI}2.0.0{PDI} זמינה"
    assert dlg.windowTitle() == "מנהל הנתונים"
    # Not installed: what it downloads.
    missing = [s.name for s in dc.SPECS].index('fjms_enrichment.db')
    offer = data_manifest.parse_offer('fjms_enrichment.db', sqlite_entry(b'x' * (2 * 1024 * 1024),
                                                                         'fjms_enrichment.db', '2.0.0'))
    dlg._on_listed(dmg.ListResult(data_manifest.VERIFIED, {'fjms_enrichment.db': offer}, '', sequence=4))
    size = dlg.table.item(missing, 3).text()
    assert size.startswith(LRI) and size.endswith(f" MB{PDI} להורדה")


def test_the_update_window_isolates_its_megabytes(hebrew):
    dlg = du.DataUpdateDialog(None, [du.UpdateItem(name='a.db', subdir='x', url='')])
    dlg.show_progress(512 * 1024, 1024 * 1024)
    assert dlg.bytes_label.text() == f"{LRI}0.5 MB{PDI} מתוך {LRI}1.0 MB{PDI}"


# ── Network errors ──────────────────────────────────────────────────


class Resp:
    def __init__(self, error=None, data=b'x' * 5000):
        self.error, self.data, self.headers, self.status_code = error, data, {}, 200

    def raise_for_status(self):
        pass

    def iter_content(self, chunk_size=None):
        yield self.data[:1000]
        raise self.error

    def close(self):
        pass


RAW_RESET = ("('Connection broken: ConnectionResetError(10054, 'An existing connection was forcibly "
             "closed by the remote host', None, 10054, None)')")
RAW_TIMEOUT = "HTTPSConnectionPool(host='objects.example', port=443): Read timed out. (read timeout=60)"


def fetch(response_or_error, tmp_path):
    it = du.UpdateItem.from_dict({'name': 'pgp.db', 'subdir': 'pgp_data', 'url': URL + 'pgp.db',
                                  'current': '1.0.0', 'available': '2.0.0', 'size_mb': 1})

    def get(url, **kw):
        if isinstance(response_or_error, Exception):
            raise response_or_error
        return response_or_error

    with pytest.raises(du.UpdateError) as exc:
        du.fetch_verified(it, str(tmp_path / 'pgp.db.tmp'), get=get)
    return str(exc.value), exc.value.retryable


def test_a_connection_reset_reads_as_a_plain_sentence(english, tmp_path, caplog):
    with caplog.at_level(logging.WARNING, logger='genizah.desktop.data_wording'):
        text, retryable = fetch(Resp(requests.exceptions.ConnectionError(RAW_RESET)), tmp_path)
    assert text == "The download stopped: the connection was lost." and retryable
    assert "10054" in caplog.text


def test_a_read_timeout_reads_as_a_plain_sentence(english, tmp_path, caplog):
    with caplog.at_level(logging.WARNING, logger='genizah.desktop.data_wording'):
        text, _ = fetch(requests.exceptions.ReadTimeout(RAW_TIMEOUT), tmp_path)
    assert text == "Network error: the server did not answer in time."
    assert "Read timed out" in caplog.text


def test_a_timeout_mid_stream_is_a_timeout(english, tmp_path):
    """``requests`` reports a read timeout inside ``iter_content`` as a ConnectionError."""
    from urllib3.exceptions import ReadTimeoutError
    error = requests.exceptions.ConnectionError(ReadTimeoutError(None, URL, "Read timed out."))
    text, _ = fetch(Resp(error), tmp_path)
    assert text == "The download stopped: the server did not answer in time."


def test_no_connection_and_a_refusal(english, tmp_path):
    text, _ = fetch(requests.exceptions.ConnectionError("Max retries exceeded"), tmp_path)
    assert text == "Network error: could not connect to the server."
    refused = requests.exceptions.HTTPError("503 Server Error")
    refused.response = type('R', (), {'status_code': 503})()
    text, _ = fetch(refused, tmp_path)
    assert text == "Network error: the server refused the download (HTTP 503)."


def test_the_hebrew_reason_has_no_english(hebrew, tmp_path):
    text, _ = fetch(Resp(requests.exceptions.ConnectionError(RAW_RESET)), tmp_path)
    assert text == "ההורדה נעצרה: החיבור לשרת נותק."


def test_the_pack_window_is_hebrew_with_its_names_isolated(hebrew, tmp_path):
    from desktop import offline_pack as dop
    from shared.data_manifest import Offer, Part
    look = offline_pack.Look(True, pack=type('P', (), {'sequence': 4})(), rows=[
        offline_pack.Row('pgp.db', offline_pack.COMPLETE, dc.DOWNLOAD,
                         Offer('pgp.db', 'sqlite', '2.0.0', [Part(URL + 'p', 3 * 1024 * 1024, 'a' * 64)])),
        offline_pack.Row('nli_crossref.db', offline_pack.INCOMPLETE, missing_part=2,
                         holder='GenizahSearch-data-4-databases-2of2.zip'),
        offline_pack.Row('fjms_enrichment.db', offline_pack.NEWER_INSTALLED)])
    box = dop.PackDialog(None, [str(tmp_path / 'GenizahSearch-data-4-databases-1of2.zip')], data_dir=str(tmp_path))
    box._on_looked(look)
    assert box.windowTitle() == "מתיקייה או מקובץ zip" and box.btn_install.text() == "התקן"
    assert box.states['pgp.db'].text() == f"שלם בקבצים אלה: התקנת גרסה {LRI}2.0.0{PDI} ({LRI}3.0 MB{PDI})"
    assert box.states['nli_crossref.db'].text() == (
        f"לא שלם: חלק 2 נמצא בקובץ אחר של החבילה ({LRI}GenizahSearch-data-4-databases-2of2.zip{PDI})")
    assert box.states['fjms_enrichment.db'].text() == "הגרסה המותקנת חדשה יותר"
    assert box.status.text().startswith(f"רשימת העדכונים מס' {LRI}4{PDI} אומתה.")
    refused = dop.message(offline_pack.PackError(offline_pack.NOT_A_PACK, name='notes.zip'))
    assert refused == f"{LRI}notes.zip{PDI} אינו חבילת נתונים של GenizahSearch."


def test_three_items_have_plain_names_in_both_languages(hebrew):
    """Plain names (2026-12-06): the shelf map, the National Library's links and
    Friedberg's catalogue, instead of "shelf tree", "cross-reference" and "enrichment"."""
    specs = {s.name: s for s in dc.SPECS}
    expected = {'shelfmark_tree.db': ("Shelfmark map", "מפת מספרי המדף"),
                'nli_crossref.db': ("National Library of Israel links", "קישורים לספרייה הלאומית"),
                'fjms_enrichment.db': ("Friedberg catalogue details and joins", "פרטי קטלוג וצירופים מפרידברג")}
    for name, (english, hebrew_label) in expected.items():
        assert specs[name].label == english and genizah_core.tr(specs[name].label) == hebrew_label
    assert genizah_core.tr(specs['fjms_enrichment.db'].powers).startswith("מפרויקט הגניזה של פרידברג (FJMS)")
