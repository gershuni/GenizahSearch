"""The chunk method of Composition Search with the phrase-candidates switch off gives
exactly what it gave before the switch existed.

``tests/fixtures/composition_switch_off_golden.json`` holds the full output of
``search_composition_logic`` (canonical JSON) for every run below, recorded on the code
before the switch was added. The corpus is ``tests/composition_phrase_fixture.py``'s:
pages that rank above the phrase pages, a variant spelling, bracket tokens between two
words, a maximum-level variant, two copies of one page, a match across a page break in a
whole-manuscript and a part document, and a My Library index.
"""
import gc
import json
import os

import pytest

pytest.importorskip("tantivy")

from tests import composition_phrase_fixture as fx  # noqa: E402

GOLDEN = os.path.join(os.path.dirname(__file__), "fixtures", "composition_switch_off_golden.json")
MODES = ("literal", "variants", "fuzzy")
SCOPES = ("genizah", "local", "all")


def run_keys():
    for text_id in fx.TEXTS:
        for mode in MODES:
            for restrict in (None, "r"):
                for scope in SCOPES:
                    for max_freq in (3, 10 ** 9):
                        yield (text_id, mode, restrict, scope, max_freq)


def run(engine, key):
    text_id, mode, restrict, scope, max_freq = key
    restrict_ids = {fx.RESTRICT_SID, "99000011"} if restrict else None
    res = engine.search_composition_logic(fx.TEXTS[text_id], 3, max_freq, mode,
                                          restrict_sys_ids=restrict_ids, corpus_scope=scope)
    return fx.normalised(res)


def key_text(key):
    return "|".join(str(k) for k in key)


def record(root):
    """Every run's output, keyed by key_text (the recorder of the golden file)."""
    engine = fx.build_engine(root, fx.golden_docs(), fx.golden_local_docs(), fx.GOLDEN_BROWSE)
    return {key_text(k): run(engine, k) for k in run_keys()}


@pytest.fixture(scope="module")
def engine(tmp_path_factory):
    eng = fx.build_engine(tmp_path_factory.mktemp("comp_golden"), fx.golden_docs(),
                          fx.golden_local_docs(), fx.GOLDEN_BROWSE)
    yield eng
    eng = None
    gc.collect()


@pytest.fixture(scope="module")
def golden():
    with open(GOLDEN, encoding="utf-8") as fh:
        return json.load(fh)


@pytest.mark.parametrize("switch", [None, "0"])
@pytest.mark.parametrize("key", list(run_keys()), ids=key_text)
def test_switch_off_output_is_unchanged(engine, golden, monkeypatch, key, switch):
    if switch is None:
        monkeypatch.delenv("COMPOSITION_PHRASE_CANDIDATES_ENABLED", raising=False)
    else:
        monkeypatch.setenv("COMPOSITION_PHRASE_CANDIDATES_ENABLED", switch)
    assert run(engine, key) == golden[key_text(key)]
