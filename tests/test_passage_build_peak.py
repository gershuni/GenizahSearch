# -*- coding: utf-8 -*-
"""The letter-level build's disk peak, and the free-space figure that bounds it.

`shared/passage_builder.py::estimate_build_peak_bytes` is the figure the
preflight refuses on and every dialog quotes. It is derived from the build's
phases: pass 1's files, then the spool (8 bytes a posting), then the
partitions written out one at a time and each spool file deleted after its
postings, then the offsets table. These tests run real builds and hold the
measured peak against both:

  * the phase arithmetic, exactly: if the builder changes what it writes or
    when it deletes, the estimate must be re-derived, and this is where that
    shows;
  * the estimate, phase by phase: never below what was measured.

Disk use in a spool build falls only when a file is deleted, so its peak is
measured exactly by reading the directory just before every deletion and once
at the end. The same measurement on larger corpora of real Hebrew and Aramaic
text is recorded in docs/specs/passage-index-build-measurements.md, section 8.
"""
from __future__ import annotations

import os
import random

import numpy as np
import pytest

import desktop.passage_lifecycle as pl
import shared.passage_builder as passage_builder
from shared.passage_builder import (
    BUILD_ALLOWANCE_BYTES, EXCLUDED_NAME, SPOOL_KEY_BYTES, build_peak_phases,
    estimate_build_peak_bytes,
)
from shared.passage_corpus import iter_records
from shared.passage_index import (
    GRAM_OFFSETS_NAME, MANIFEST_NAME, POSTING_BYTES, RECORD_IDS_NAME,
    RECORDS_NAME, STREAMS_NAME,
)
from shared.passage_normalize import GRAM_CODE_SPACE

# Hebrew letters by rough frequency, finals included: enough to give the gram
# histogram the long tail and the few heavy grams real text has.
_LETTERS = 'יוהאלמרבנשתדכעקפחסגצטזךםןףץ'
_WEIGHTS = [11, 10, 9, 8, 7, 6, 6, 5, 5, 5, 5, 4, 3, 3, 3, 2, 2, 2, 2, 2, 1,
            1, 1, 2, 2, 1, 1]


def _vocabulary(rng, size=4000):
    """Words and their cumulative weights: a flattened Zipf curve, the most
    common words short (as function words are), so no 5-gram holds more
    than about 1% of the postings (real Hebrew and Aramaic: at most 0.36%)."""
    words = []
    for r in range(size):
        n = rng.choice((2, 3)) if r < 20 else rng.choice((2, 3, 4, 4, 5, 5, 6, 7))
        words.append(''.join(rng.choices(_LETTERS, _WEIGHTS, k=n)))
    cum, total = [], 0.0
    for r in range(size):
        total += 1.0 / (r + 8)
        cum.append(total)
    return words, cum


def _text(rng, vocab, n_letters):
    """Words drawn from the vocabulary up to `n_letters` letters."""
    words, cum = vocab
    out, got = [], 0
    while got < n_letters:
        for w in rng.choices(words, cum_weights=cum, k=max(1, (n_letters - got) // 3)):
            out.append(w)
            got += len(w)
            if got >= n_letters:
                break
    return ' '.join(out)


def _record_id(n):
    """The corpus's id shape: sys_id, IE, page and file number."""
    return f'99{n:016d}_IE{n % 10**8:08d}_P{n % 997 + 1:06d}_FL{n * 7919 % 10**8:08d}'


def write_pages(path, n_pages, seed=7):
    """A transcriptions file: pages of 100 to 6,000 letters, a quarter of
    them short pages Stage 0 drops."""
    rng = random.Random(seed)
    vocab = _vocabulary(rng)
    with open(path, 'w', encoding='utf-8', newline='\n') as fh:
        for n in range(1, n_pages + 1):
            fh.write(f'==> {_record_id(n)} <==\n')
            short = rng.random() < 0.25
            fh.write(_text(rng, vocab, rng.randint(5, 60) if short
                           else rng.randint(100, 6000)) + '\n')


def write_tiny_pages(path, n_pages, seed=11):
    """The worst case for the per-page files: every page is either one Stage
    0 drops (a few letters) or the smallest it keeps (80-odd letters), under
    a long id. Some ids carry a byte that is not UTF-8, which the reader
    turns into a 3-byte replacement character."""
    rng = random.Random(seed)
    vocab = _vocabulary(rng)
    with open(path, 'wb') as fh:
        for n in range(1, n_pages + 1):
            rid = _record_id(n).encode('ascii')
            if n % 50 == 0:
                rid += b'\xff\xfe'
            fh.write(b'==> ' + rid + b' <==\n')
            text = _text(rng, vocab, 4 if n % 2 else 82)
            fh.write(text.encode('utf-8') + b'\n')


def _used(directory):
    total = 0
    for root, _dirs, files in os.walk(directory):
        for f in files:
            try:
                total += os.stat(os.path.join(root, f)).st_size
            except FileNotFoundError:
                pass
    return total


def build_and_measure(root, corpus, partitions):
    """Run the desktop's build function into `root` and return (outcome,
    pass 2's peak, the finished directory's size). Pass 2's peak is the most
    the directory held just before any deletion: the only moments its use can
    fall."""
    staging = os.path.join(root, pl.STAGING_DIRNAME)
    before_deletions = [0]
    real_remove = os.remove

    def _remove(path, *a, **k):
        if os.path.abspath(path).startswith(staging + os.sep):
            before_deletions.append(_used(staging))
        return real_remove(path, *a, **k)

    passage_builder.os.remove = _remove
    try:
        out = pl.execute_build(root, iter_records(corpus), [corpus],
                               construction='spool', partitions=partitions)
    finally:
        passage_builder.os.remove = real_remove
    assert out.status == 'built', out.error
    return out, max(before_deletions), _used(staging)


def phases_from_files(staging, partitions):
    """Each phase's size from what the build left: pass 1's files, the
    partition table read back from gram_offsets.bin, the finished files."""
    def size(name):
        return os.path.getsize(os.path.join(staging, name))

    pass1 = sum(size(n) for n in (STREAMS_NAME, RECORDS_NAME,
                                  RECORD_IDS_NAME, EXCLUDED_NAME))
    offsets = np.fromfile(os.path.join(staging, GRAM_OFFSETS_NAME),
                          dtype=np.uint64)
    n = int(offsets[-1])
    parts = passage_builder._mass_partitions(offsets, partitions)
    # Before deleting p{i}: the spool of partitions i.. plus postings of 0..i.
    worst = max(POSTING_BYTES * (o1 - o0) - (SPOOL_KEY_BYTES - POSTING_BYTES) * o0
                for (_c0, _c1, o0, o1) in parts)
    return {
        'pass1': pass1,
        'postings': n,
        'spool_peak': pass1 + SPOOL_KEY_BYTES * n + worst,
        'finished': (pass1 + POSTING_BYTES * n + size(GRAM_OFFSETS_NAME)
                     + size(MANIFEST_NAME)),
        'manifest': size(MANIFEST_NAME),
    }


@pytest.fixture(scope='module')
def pages(tmp_path_factory):
    path = str(tmp_path_factory.mktemp('corpus') / 'Transcriptions.txt')
    write_pages(path, 700)
    return path


@pytest.fixture(scope='module', params=[4, 16], ids=lambda p: f'P{p}')
def measured(request, tmp_path_factory, pages):
    """One real build per partition count, measured."""
    partitions = request.param
    root = str(tmp_path_factory.mktemp(f'build-p{partitions}'))
    out, spool_peak, finished = build_and_measure(root, pages, partitions)
    return partitions, out, spool_peak, finished


def test_the_measured_peak_is_the_phase_arithmetic(measured):
    partitions, out, spool_peak, finished = measured
    derived = phases_from_files(out.staging_dir, partitions)
    assert derived['postings'] == out.stats.n_postings
    assert spool_peak == derived['spool_peak']
    assert finished == derived['finished']


def test_the_estimate_bounds_each_phase_of_a_real_build(measured, pages):
    partitions, out, spool_peak, finished = measured
    derived = phases_from_files(out.staging_dir, partitions)
    st = out.stats

    # From the file's size, as the preflight sizes it.
    letters_ub = os.path.getsize(pages) // 2
    assert st.n_letters <= letters_ub
    est = build_peak_phases(letters_ub, partitions)
    assert spool_peak <= est['spool_peak'] + BUILD_ALLOWANCE_BYTES
    assert finished <= est['finished'] + BUILD_ALLOWANCE_BYTES
    assert pl.estimate_build_bytes(pages, partitions) >= max(spool_peak, finished)

    # Tighter, at the build's own counts and pass-1 files, with no allowance:
    # the spool at 8 bytes a posting and the largest partition at twice its
    # share hold by themselves.
    exact = build_peak_phases(st.n_letters, partitions,
                              record_bytes=derived['pass1'] - st.n_letters)
    assert spool_peak <= exact['spool_peak']
    assert finished - derived['manifest'] <= exact['finished']


def test_the_header_lines_pay_for_the_per_page_files(tmp_path):
    """A transcriptions file needs no `record_bytes`: `bytes // 2` counts each
    header line as letters it never yields, and the estimate charges each
    such letter at least 6 bytes (streams and postings; 9 in pass 2). Held on
    the worst case: tiny pages, long ids, some with bytes that are not UTF-8."""
    corpus = str(tmp_path / 'Transcriptions.txt')
    write_tiny_pages(corpus, 6000)
    out, spool_peak, finished = build_and_measure(str(tmp_path / 'root'), corpus, 16)
    st = out.stats
    assert st.n_records_indexed and st.excluded.get('short')
    derived = phases_from_files(out.staging_dir, 16)
    per_page_files = derived['pass1'] - st.n_letters
    letters_ub = os.path.getsize(corpus) // 2
    unused = letters_ub - st.n_letters            # header bytes, spaces, newlines
    first_grams = st.n_letters - st.n_postings    # K-1 letters a kept page
    assert per_page_files <= 6 * unused + POSTING_BYTES * first_grams
    assert per_page_files <= 9 * unused + SPOOL_KEY_BYTES * first_grams
    assert pl.estimate_build_bytes(corpus, 16) >= max(spool_peak, finished)


def _offsets(hist):
    return passage_builder._csr_offsets(hist)


@pytest.mark.parametrize('seed, heavy', [(1, 0), (2, 40_000), (3, 400_000)])
def test_a_partition_exceeds_its_share_by_at_most_its_heaviest_gram(seed, heavy):
    """The lemma the estimate's partition term rests on: a partition holds at
    most N // P + D postings (D the heaviest gram's), so twice the share
    covers any gram up to 1/P of all postings."""
    rng = np.random.default_rng(seed)
    hist = np.zeros(GRAM_CODE_SPACE, dtype=np.uint32)
    codes = rng.integers(GRAM_CODE_SPACE, size=200_000)
    hist[codes] = rng.zipf(1.6, size=codes.size).clip(1, 50_000).astype(np.uint32)
    if heavy:
        hist[int(rng.integers(GRAM_CODE_SPACE))] = heavy
    offsets = _offsets(hist)
    n, d = int(offsets[-1]), int(hist.max())
    for p in (1, 5, 16):
        parts = passage_builder._mass_partitions(offsets, p)
        assert sum(o1 - o0 for (_c0, _c1, o0, o1) in parts) == n
        assert max(o1 - o0 for (_c0, _c1, o0, o1) in parts) <= n // p + d


def test_the_full_corpus_figure_is_not_about_twice_its_peak():
    """For a 1,470,000,000-byte transcriptions file. The peak below is the
    same arithmetic applied to the counts of the 2026-08-20 full build
    (measurements doc, section 6), with pass 1 counted at its letters and
    rows only, so it understates the real peak."""
    corpus_bytes = 1_470_000_000
    need = pl.estimate_build_bytes_for(corpus_bytes)
    assert pl.build_need_gb(need) == '7.2'

    postings, kept = 593_785_092, 702_466
    letters = postings + 4 * kept
    peak_at_least = letters + 24 * kept + SPOOL_KEY_BYTES * postings + POSTING_BYTES * postings // 16
    assert need >= peak_at_least
    assert need <= 1.3 * peak_at_least

    # The figure it replaces: the finished index plus the whole spool, at the
    # same letter bound -- every posting counted twice at the peak.
    letters_ub = corpus_bytes // 2
    old = (POSTING_BYTES + 1 + SPOOL_KEY_BYTES) * letters_ub + (GRAM_CODE_SPACE + 1) * 8 + 64 * (1 << 20)
    assert old > 10e9 and need <= 0.7 * old


def test_the_estimate_is_the_larger_phase_plus_the_allowance():
    for letters, parts in ((0, 16), (1_000, 16), (40_000_000, 16), (735_000_000, 16), (735_000_000, 8),
                           (5_000_000_000, 48)):
        ph = build_peak_phases(letters, parts)
        assert estimate_build_peak_bytes(letters, parts) == max(ph['spool_peak'], ph['finished']) + \
            BUILD_ALLOWANCE_BYTES
    # Small: the fixed offsets table makes the finished index the peak; large: pass 2.
    small, large = build_peak_phases(1_000_000, 16), build_peak_phases(735_000_000, 16)
    assert small['finished'] > small['spool_peak'] and large['spool_peak'] > large['finished']
    # Fewer partitions, a larger one at pass 2's peak.
    assert estimate_build_peak_bytes(735_000_000, 8) > estimate_build_peak_bytes(735_000_000, 16)
    assert estimate_build_peak_bytes(10**6, 16, record_bytes=5000) == estimate_build_peak_bytes(10**6, 16) + 5000


@pytest.mark.parametrize('n, figure', [
    (0, '0.0'), (1, '0.1'), (7_100_000_000, '7.1'), (7_100_000_001, '7.2'), (7_141_483_874, '7.2'),
    (10_000_000_000, '10.0'),
])
def test_the_quoted_figure_rounds_up(n, figure):
    """Never smaller than what the preflight refuses on."""
    assert pl.build_need_gb(n) == figure
    assert float(figure) * 1e9 >= n


def test_the_quoted_figure_comes_from_the_transcriptions_here(tmp_path, monkeypatch):
    from shared.config import Config
    corpus = tmp_path / 'Transcriptions.txt'
    corpus.write_bytes(b'x' * 3_000_000)
    monkeypatch.setattr(Config, 'FILE_V8', str(corpus))
    assert pl.corpus_build_need_gb() == pl.build_need_gb(pl.estimate_build_bytes(str(corpus)))
    assert pl.corpus_build_need_gb(1_470_000_000) == '7.2'           # a size given wins
    monkeypatch.setattr(Config, 'FILE_V8', str(tmp_path / 'absent.txt'))
    assert pl.corpus_build_need_gb() == pl.build_need_gb(
        pl.estimate_build_bytes_for(pl.NOMINAL_CORPUS_BYTES))


# ---------------------------------------------------------------------------
# A gram above 1/P of the postings: the estimate's partition term does not
# hold, so the build checks the real partitions once pass 1 is on disk.
# ---------------------------------------------------------------------------

def test_the_real_partitions_figure_is_the_measured_peak(measured):
    """`pass2_peak_bytes`, what the build checks after pass 1, is the measured
    peak less pass 1's files, to the byte (the manifest aside)."""
    partitions, out, spool_peak, finished = measured
    derived = phases_from_files(out.staging_dir, partitions)
    offsets = np.fromfile(os.path.join(out.staging_dir, GRAM_OFFSETS_NAME),
                          dtype=np.uint64)
    parts = passage_builder._mass_partitions(offsets, partitions)
    assert (derived['pass1'] + passage_builder.pass2_peak_bytes(parts)
            == max(spool_peak, finished - derived['manifest']))


def test_one_letter_repeated_breaks_the_estimate_and_the_real_partitions_catch_it():
    """600 My Library pages of 50,000 alefs each: every posting is one gram,
    so one partition holds them all and pass 2 peaks at pass 1 + 8N + 5N,
    above the estimate (which allows a gram up to 1/48 of the postings).
    `pass2_peak_bytes` on the partitions the build cuts gives the real need."""
    from desktop import passage_local
    pages, letters_per_page = 600, 50_000
    letters = pages * letters_per_page
    n = pages * (letters_per_page - 4)
    hist = np.zeros(GRAM_CODE_SPACE, dtype=np.uint32)
    hist[0] = n
    parts = passage_builder._mass_partitions(_offsets(hist), passage_local.LOCAL_PARTITIONS)
    assert max(o1 - o0 for (_c0, _c1, o0, o1) in parts) == n       # the rest are empty
    assert passage_builder.pass2_peak_bytes(parts) == (SPOOL_KEY_BYTES + POSTING_BYTES) * n

    text_bytes = 2 * letters
    records_ub = pages + text_bytes // passage_local.SEGMENT_TEXT_BYTES
    estimate = estimate_build_peak_bytes(
        letters, passage_local.LOCAL_PARTITIONS,
        record_bytes=records_ub * passage_local.LOCAL_RECORD_BYTES)
    assert letters + passage_builder.pass2_peak_bytes(parts) > estimate


def _alef_pages(n_pages, n_letters):
    return [(f'99{i:016d}_LOCAL_P1_F{i}', 'א' * n_letters)
            for i in range(1, n_pages + 1)]


def test_a_build_without_room_for_its_real_partitions_stops_before_the_spool(tmp_path, monkeypatch):
    """The check runs after pass 1, before `_spool` is created, against the
    partitions actually cut (here one holds every posting); a drive with
    exactly that much free builds."""
    import collections
    import shutil
    n_pages, n_letters = 40, 2000
    n = n_pages * (n_letters - 4)
    need = (max((SPOOL_KEY_BYTES + POSTING_BYTES) * n,
                POSTING_BYTES * n + passage_builder.GRAM_OFFSETS_BYTES)
            + BUILD_ALLOWANCE_BYTES)
    usage = collections.namedtuple('usage', 'total used free')

    monkeypatch.setattr(shutil, 'disk_usage', lambda p: usage(1, 1, need - 1))
    short = str(tmp_path / 'short')
    with pytest.raises(passage_builder.IndexFormatError, match='need ~'):
        passage_builder.build_index(_alef_pages(n_pages, n_letters), short,
                                    partitions=48, apply_hygiene=False)
    assert os.path.exists(os.path.join(short, STREAMS_NAME))
    assert not os.path.exists(os.path.join(short, '_spool'))

    monkeypatch.setattr(shutil, 'disk_usage', lambda p: usage(1, 1, need))
    stats = passage_builder.build_index(_alef_pages(n_pages, n_letters),
                                        str(tmp_path / 'enough'),
                                        partitions=48, apply_hygiene=False)
    assert stats.n_postings == n and stats.scratch_bytes == SPOOL_KEY_BYTES * n
