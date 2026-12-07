# -*- coding: utf-8 -*-
"""desktop/passage_lifecycle.py::run_install_and_swap: a downloaded letter-level index is put in
place like a local build -- under the lock, proven to open, through the release seam and the
two-phase swap -- and anything else leaves the live index as it was. No Qt."""
from __future__ import annotations

import os
import time

import pytest

import desktop.passage_lifecycle as pl
from shared import passage_package as pp
from shared.passage_corpus import iter_records
from shared.passage_index import open_index
from tests import passage_package_fixture as fx


@pytest.fixture(autouse=True)
def _clean_slot():
    pl.close_passage_state()
    yield
    pl.close_passage_state()


@pytest.fixture(scope='module')
def package(tmp_path_factory):
    return fx.package(str(tmp_path_factory.mktemp('passage-dl')))


def staged(package, root) -> str:
    """The package unpacked and checked in ``root``, as the download thread leaves it."""
    pp.extract(package['parts'], root, max_bytes=package['entry']['unpacked_bytes'])
    pp.verify_staged(root, package['entry'])
    pp.write_source(root, package['entry'], sequence=5)
    return pp.staging_path(root)


def live_records(root) -> int:
    idx = open_index(os.path.join(root, pl.LIVE_DIRNAME))
    try:
        return idx.n_records
    finally:
        idx.close()


def install(res):
    if res.index is not None:
        pl.install_passage_state(pl.PassageState(index=res.index, live_dir=res.live_dir))
    return res


def test_a_first_install_becomes_current_with_its_source_record(package, tmp_path):
    root = str(tmp_path / 'passage_index')
    os.makedirs(root)
    res = install(pl.run_install_and_swap(root, staged(package, root), release_live_state=pl.close_passage_state))
    assert res.status == 'installed' and pl.passage_available()
    live = os.path.join(root, pl.LIVE_DIRNAME)
    assert pp.source_record(live)['version'] == '2026.12.7'
    assert set(os.listdir(root)) - {pl.LOCK_NAME} == {pl.LIVE_DIRNAME}      # the download folder became current/
    assert live_records(root) == 20


def test_it_replaces_a_live_index_built_here_through_the_release_seam(package, tmp_path):
    root = str(tmp_path / 'passage_index')
    corpus = fx.write_corpus(tmp_path / 'small.txt', n_records=7)
    built = pl.run_build_and_swap(root, iter_records(corpus), [corpus], corpus, partitions=2,
                                  release_live_state=pl.close_passage_state)
    install(built)
    assert live_records(root) == 7 and pp.source_record(os.path.join(root, pl.LIVE_DIRNAME)) is None
    asked = []

    def seam(generation):
        asked.append(generation)
        return pl.close_passage_state(generation)
    res = install(pl.run_install_and_swap(root, staged(package, root), release_live_state=seam))
    assert res.status == 'installed' and len(asked) == 1
    assert live_records(root) == 20
    time.sleep(0.5)                                                     # the old generation goes in the background
    assert not [n for n in os.listdir(root) if n.startswith(pl.PREV_PREFIX)]


def test_a_download_that_does_not_open_leaves_the_live_index(package, tmp_path):
    root = str(tmp_path / 'passage_index')
    os.makedirs(root)
    first = install(pl.run_install_and_swap(root, staged(package, root), release_live_state=pl.close_passage_state))
    assert first.status == 'installed'
    broken = staged(package, root)
    os.remove(os.path.join(broken, 'postings.bin'))
    called = []
    res = pl.run_install_and_swap(root, broken, release_live_state=lambda g: called.append(g))
    assert res.status == pl.VALIDATION_INVALID_STAGING and called == []    # never released
    assert not os.path.exists(os.path.join(root, pl.STAGING_DIRNAME)) and not os.path.exists(broken)
    res.index.close()
    assert live_records(root) == 20 and pl.passage_available()


def test_while_a_build_holds_the_lock_the_download_waits_where_it_is(package, tmp_path):
    root = str(tmp_path / 'passage_index')
    os.makedirs(root)
    download = staged(package, root)
    lock = pl.acquire_lock(root)
    try:
        res = pl.run_install_and_swap(root, download, release_live_state=pl.close_passage_state)
    finally:
        pl.release_lock(lock)
    assert res.status == 'locked' and os.path.isdir(download)
    assert not os.path.exists(os.path.join(root, pl.LIVE_DIRNAME))


def test_a_cancel_before_the_swap_installs_nothing(package, tmp_path):
    root = str(tmp_path / 'passage_index')
    os.makedirs(root)
    res = pl.run_install_and_swap(root, staged(package, root), release_live_state=pl.close_passage_state,
                                  cancel_check=lambda: True)
    assert res.status == 'cancelled' and res.index is None
    assert not os.path.exists(os.path.join(root, pl.LIVE_DIRNAME))
    assert not os.path.exists(os.path.join(root, pl.STAGING_DIRNAME))


def test_readers_that_do_not_let_go_keep_the_live_index_and_the_download_for_a_retry(package, tmp_path):
    root = str(tmp_path / 'passage_index')
    os.makedirs(root)
    install(pl.run_install_and_swap(root, staged(package, root), release_live_state=pl.close_passage_state))
    download = staged(package, root)
    res = pl.run_install_and_swap(root, download, release_live_state=lambda g: False)
    assert res.status == 'readers_active'
    assert not os.path.exists(os.path.join(root, pl.STAGING_DIRNAME)) and os.path.isdir(download)
    assert live_records(root) == 20 and pl.passage_available()
    again = install(pl.run_install_and_swap(root, download, release_live_state=pl.close_passage_state))
    assert again.status == 'installed' and not os.path.exists(download)


def test_a_build_refused_by_readers_still_drops_its_staging(tmp_path):
    """Only a download is kept for a retry: a build's staging goes, as before."""
    root = str(tmp_path / 'passage_index')
    corpus = fx.write_corpus(tmp_path / 'small.txt', n_records=7)
    install(pl.run_build_and_swap(root, iter_records(corpus), [corpus], corpus, partitions=2,
                                  release_live_state=pl.close_passage_state))
    res = pl.run_build_and_swap(root, iter_records(corpus), [corpus], corpus, partitions=2,
                                release_live_state=lambda g: False)
    assert res.status == 'readers_active'
    assert set(os.listdir(root)) - {pl.LOCK_NAME} == {pl.LIVE_DIRNAME}

