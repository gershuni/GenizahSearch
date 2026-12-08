# -*- coding: utf-8 -*-
"""What the desktop says when a letter-level build ends without installing.

A rebuild that fails leaves the previous index in use, and the status line
says so. A FIRST build that fails leaves nothing, and saying "the previous
index is still in use" there names an index that never existed -- in a status
line the user can easily miss after a ten-minute wait. The answer is read from
the slot (is an index in use now?), not from the status name: a rebuild that
ends `readers_active` or `locked` also brings back no index, and still has its
old one installed.

The wording lives in `desktop/passage_build_end.py` (kept out of
genizah_app.py by tests/test_size_ratchet.py); it is driven here through the
window's own handlers, bound UNBOUND onto a stub class in the style of
`tests/test_passage_local_window.py`, so the wiring is tested with it. Qt-free:
the dialog is a recorder.
The first-build results are real: `run_build_and_swap` over a tiny corpus in
`tmp_path`, with the rename refused the way Windows refuses it while a
scanner holds a fresh file.
"""
from __future__ import annotations

import ast
import io
import logging
import os
import sys
from types import SimpleNamespace

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import desktop.passage_build_end as pbe       # noqa: E402
import desktop.passage_lifecycle as pl        # noqa: E402
import desktop.passage_local as pll           # noqa: E402
import genizah_app                            # noqa: E402
import genizah_core                           # noqa: E402

APP = genizah_app.GenizahGUI
REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
ALEF = 0x05D0

FIRST_BUILD = ('The letter-level index could not be built. Details have been '
               'written to the log.')
FIRST_BUILD_LOCKED = ('The letter-level index could not be built: another '
                      'window or program is working on it right now. Details '
                      'have been written to the log.')
PREVIOUS_IN_USE = ('The letter-level index could not be replaced. The '
                   'previous index is still in use.')
LOCAL_FIRST_BUILD = ('The My Library letter-level index could not be built. '
                     'Details have been written to the log.')
LOCAL_FIRST_BUILD_LOCKED = ('The My Library letter-level index could not be '
                            'built: another window or program is working on '
                            'it right now. Details have been written to the '
                            'log.')
LOCAL_PREVIOUS_IN_USE = ('The My Library letter-level index could not be '
                         'replaced. The previous index is still in use.')
EXISTING_UNCHANGED = ('The letter-level index could not be built. Details have '
                      'been written to the log. Your existing index was not '
                      'changed.')

# Every status `run_build_and_swap` can hand the finished handler with no
# index on a first build (`error` and a bare `cancelled` go to their own
# handlers; `release_timed_out` reloads).
FIRST_BUILD_STATUSES = ('locked', 'invalid_staging', 'corpus_changed',
                        'readers_active', 'rename_blocked',
                        'reload_failed_first_install')


@pytest.fixture(autouse=True)
def _app_logger_reaches_caplog(monkeypatch):
    """The warning these tests read reaches caplog.

    desktop/passage_build_end.py logs to a child of the app's 'genizah' logger, which
    genizah_core.configure_logger sets to propagate=False; caplog listens on the root logger.
    """
    monkeypatch.setattr(logging.getLogger("genizah"), "propagate", True)


@pytest.fixture(autouse=True)
def _english_and_empty_slots(monkeypatch):
    """English texts (`tr()` reads this machine's saved language), and both
    slots empty before and after: the handlers read them."""
    monkeypatch.setattr(genizah_core, 'CURRENT_LANG', 'en')

    def _close_both():
        for slot in (pl.SLOT_GENIZAH, pl.SLOT_LOCAL):
            if pl.passage_available(slot):
                pl.close_passage_state(slot=slot)
    _close_both()
    yield
    _close_both()


@pytest.fixture
def dialogs(monkeypatch):
    shown = []
    monkeypatch.setattr(genizah_app.QMessageBox, 'warning',
                        lambda parent, title, text, *a, **k:
                        shown.append((title, text)))
    return shown


class _Label:
    def __init__(self):
        self.text = None

    def setText(self, t):
        self.text = t


class _Win:
    _on_passage_build_finished = APP._on_passage_build_finished
    _on_passage_build_cancelled = APP._on_passage_build_cancelled
    _on_passage_build_error = APP._on_passage_build_error
    _on_local_passage_build_finished = APP._on_local_passage_build_finished
    _on_local_passage_build_cancelled = APP._on_local_passage_build_cancelled
    _on_local_passage_build_error = APP._on_local_passage_build_error

    def __init__(self):
        self._close_pending = False
        self.status_label = _Label()
        self.reloads = []

    def _finish_passage_build(self):
        pass

    def _finish_local_passage_build(self):
        pass

    def _honour_deferred_comp_method(self):
        pass

    def _apply_default_comp_method(self):
        pass

    def _revalidate_comp_method(self):
        pass

    def _start_passage_load(self):
        self.reloads.append(pl.SLOT_GENIZAH)

    def _start_local_passage_load(self):
        self.reloads.append(pl.SLOT_LOCAL)

    def _start_local_freshness_check(self):
        pass


# ---------------------------------------------------------------------------
# A real first build whose rename Windows refused.
# ---------------------------------------------------------------------------

def _records(n=20, length=200):
    return [(f'rec{r:04d}', ''.join(chr(ALEF + ((r + 1) * (i + 1)) % 22)
                                    for i in range(length)))
            for r in range(n)]


class _Corpus:
    def __init__(self, tmp_path):
        self.root = str(tmp_path / 'passage_index')
        self.corpus_path = str(tmp_path / 'corpus.txt')
        self.records = _records()
        with open(self.corpus_path, 'w', encoding='utf-8') as fh:
            for rid, text in self.records:
                fh.write(f'==> {rid} <==\n{text}\n')

    def build(self, slot=pl.SLOT_GENIZAH):
        return pl.run_build_and_swap(
            self.root, self.records, [self.corpus_path], self.corpus_path,
            partitions=2, slot=slot,
            release_live_state=lambda gen: pl.close_passage_state(gen,
                                                                  slot=slot))


def _block_promotion(monkeypatch, corpus):
    """Every rename of staging into place is refused, as Windows refuses it
    while a scanner holds a file the build just wrote."""
    staging = os.path.join(corpus.root, pl.STAGING_DIRNAME)
    real_rename = os.rename

    def _blocked(src, dst):
        if os.path.normpath(src) == os.path.normpath(staging):
            raise PermissionError('synthetic: staging -> current blocked')
        return real_rename(src, dst)

    monkeypatch.setattr(pl, 'RENAME_RETRY_DELAY_SECONDS', 0)
    monkeypatch.setattr(pl.os, 'rename', _blocked)


def _refuse_staging(monkeypatch, corpus):
    """The finished staging folder will not open: `invalid_staging`."""
    staging = os.path.join(corpus.root, pl.STAGING_DIRNAME)
    real_open = pl._open_with_retry

    def _open(path, *a, **k):
        if os.path.normpath(path) == os.path.normpath(staging):
            return None
        return real_open(path, *a, **k)

    monkeypatch.setattr(pl, '_open_with_retry', _open)


@pytest.mark.parametrize('local', [False, True])
@pytest.mark.parametrize('failure, status', [
    (_block_promotion, 'rename_blocked'),
    (_refuse_staging, pl.VALIDATION_INVALID_STAGING),
])
def test_a_failed_first_build_says_so_in_a_dialog(tmp_path, monkeypatch,
                                                  dialogs, local, failure,
                                                  status):
    corpus = _Corpus(tmp_path)
    slot = pl.SLOT_LOCAL if local else pl.SLOT_GENIZAH
    failure(monkeypatch, corpus)
    res = corpus.build(slot=slot)
    assert res.status == status
    assert res.index is None, 'a first build has nothing to fall back on'

    w = _Win()
    if local:
        w._on_local_passage_build_finished(res)
    else:
        w._on_passage_build_finished(res)

    assert dialogs == [('Build failed',
                        LOCAL_FIRST_BUILD if local else FIRST_BUILD)]
    assert w.status_label.text is None, (
        'the status line still claims a previous index: %r'
        % w.status_label.text)
    assert w.reloads == []


@pytest.mark.parametrize('local', [False, True])
def test_a_failed_rebuild_keeps_saying_the_previous_index_is_in_use(
        tmp_path, monkeypatch, dialogs, local):
    corpus = _Corpus(tmp_path)
    slot = pl.SLOT_LOCAL if local else pl.SLOT_GENIZAH
    first = corpus.build(slot=slot)
    assert first.status == 'installed'
    assert pl.install_passage_state(
        pl.PassageState(index=first.index, live_dir=first.live_dir),
        slot=slot)

    _block_promotion(monkeypatch, corpus)
    res = corpus.build(slot=slot)
    assert res.status == 'rename_blocked'
    assert res.index is not None, 'the restored previous index comes back'

    w = _Win()
    if local:
        w._on_local_passage_build_finished(res)
    else:
        w._on_passage_build_finished(res)

    assert dialogs == []
    assert w.status_label.text == (LOCAL_PREVIOUS_IN_USE if local
                                   else PREVIOUS_IN_USE)
    assert pl.passage_available(slot), 'the restored index was not installed'


# ---------------------------------------------------------------------------
# Every first-build status, and the rebuild that brings back no index.
# ---------------------------------------------------------------------------

def _finish(local, status, in_use, monkeypatch):
    monkeypatch.setattr(pl, 'passage_available', lambda *a, **k: in_use)
    monkeypatch.setattr(pll, 'local_passage_available', lambda: in_use)
    w = _Win()
    result = SimpleNamespace(status=status, index=None, live_dir='')
    if local:
        w._on_local_passage_build_finished(result)
    else:
        w._on_passage_build_finished(result)
    return w


@pytest.mark.parametrize('local', [False, True])
@pytest.mark.parametrize('status', FIRST_BUILD_STATUSES)
def test_every_first_build_status_gets_the_dialog(monkeypatch, caplog, dialogs,
                                                  local, status):
    w = _finish(local, status, False, monkeypatch)
    if status == 'locked':
        expected = LOCAL_FIRST_BUILD_LOCKED if local else FIRST_BUILD_LOCKED
    else:
        expected = LOCAL_FIRST_BUILD if local else FIRST_BUILD
    assert dialogs == [('Build failed', expected)]
    assert w.status_label.text is None
    # "Details have been written to the log": the status, and for `locked`
    # the lock file that was held.
    assert repr(status) in caplog.text
    assert (pl.LOCK_NAME in caplog.text) is (status == 'locked')


@pytest.mark.parametrize('local', [False, True])
@pytest.mark.parametrize('status', ['readers_active', 'locked'])
def test_a_rebuild_that_brings_back_no_index_still_has_its_old_one(
        monkeypatch, dialogs, local, status):
    """`readers_active` and `locked` return no index on a rebuild too: the
    old one was never released. Decided from `result.index` alone, this
    would tell a user whose index works that it could not be built."""
    w = _finish(local, status, True, monkeypatch)
    assert dialogs == []
    assert w.status_label.text == (LOCAL_PREVIOUS_IN_USE if local
                                   else PREVIOUS_IN_USE)


# ---------------------------------------------------------------------------
# The two other ends of a build: a cancel, and a build that raised.
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('local', [False, True])
@pytest.mark.parametrize('in_use', [False, True])
def test_a_cancel_names_an_existing_index_only_when_there_is_one(
        monkeypatch, dialogs, local, in_use):
    monkeypatch.setattr(pl, 'passage_available', lambda *a, **k: in_use)
    monkeypatch.setattr(pll, 'local_passage_available', lambda: in_use)
    w = _Win()
    if local:
        w._on_local_passage_build_cancelled()
    else:
        w._on_passage_build_cancelled()
    assert 'cancelled' in w.status_label.text
    assert ('existing index' in w.status_label.text) is in_use
    assert dialogs == []


@pytest.mark.parametrize('local', [False, True])
@pytest.mark.parametrize('in_use', [False, True])
def test_a_build_that_raised_names_an_existing_index_only_when_there_is_one(
        monkeypatch, dialogs, local, in_use):
    monkeypatch.setattr(pl, 'passage_available', lambda *a, **k: in_use)
    monkeypatch.setattr(pll, 'local_passage_available', lambda: in_use)
    w = _Win()
    if local:
        w._on_local_passage_build_error('boom')
    else:
        w._on_passage_build_error('boom')
    if in_use:
        expected = EXISTING_UNCHANGED
    else:
        expected = LOCAL_FIRST_BUILD if local else FIRST_BUILD
    assert dialogs == [('Build failed', expected)]


# ---------------------------------------------------------------------------
# The strings: every one the module says has Hebrew, and its block in the
# table holds nothing the module does not say.
# ---------------------------------------------------------------------------

_BLOCK_MARKER = "# --- What a letter-level build's end says"


def _module_tr_strings():
    src = io.open(pbe.__file__, encoding='utf-8').read()
    return {node.args[0].value for node in ast.walk(ast.parse(src))
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
            and node.func.id == 'tr' and node.args
            and isinstance(node.args[0], ast.Constant)}


def _block_keys():
    src = io.open(os.path.join(REPO_ROOT, 'shared', 'genizah_translations.py'),
                  encoding='utf-8').read()
    block = src[src.index(_BLOCK_MARKER):]
    call = ast.parse(block[block.index('TRANSLATIONS.update('):]).body[0].value
    return [(k.value, v.value) for k, v in zip(call.args[0].keys,
                                               call.args[0].values)]


def test_every_string_the_module_says_has_hebrew():
    from shared.genizah_translations import TRANSLATIONS
    said = _module_tr_strings()
    assert len(said) == 12, sorted(said)
    missing = sorted(s for s in said
                     if not any('\u0590' <= c <= '\u05FF'
                                for c in TRANSLATIONS.get(s, '')))
    assert missing == [], missing


def test_the_modules_block_holds_only_what_the_module_says():
    said = _module_tr_strings()
    dead = [en for en, _he in _block_keys() if en not in said]
    assert dead == [], (
        'nothing in desktop/passage_build_end.py says these any more; if one '
        'was reworded, its entry needs the same rewording: %r' % dead)


def test_the_wording_is_out_of_the_window():
    """The handlers only call the module: the wording and its rule stay in
    one place, out of genizah_app.py (tests/test_size_ratchet.py)."""
    import inspect
    for name, call in (('_on_passage_build_cancelled', 'passage_build_end.cancelled('),
                       ('_on_passage_build_error', 'passage_build_end.raised('),
                       ('_on_local_passage_build_cancelled', 'passage_build_end.cancelled('),
                       ('_on_local_passage_build_error', 'passage_build_end.raised('),
                       ('_on_passage_build_finished', 'passage_build_end.swap_failed('),
                       ('_on_local_passage_build_finished', 'passage_build_end.swap_failed(')):
        src = inspect.getsource(getattr(APP, name))
        assert call in src, name
        assert 'could not be built' not in src, name
        assert 'previous index is still in use' not in src, name
