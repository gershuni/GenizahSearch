# -*- coding: utf-8 -*-
"""The best text of a page and whose it is (shared/best_text.py): the version chooser's own choice, for
the lists that show a manuscript before it is opened, and the credits of their Excel file."""
import pytest

from shared import best_text as bt
from shared import document_service, fgp_service
from shared.best_text import BestText, BestTexts, TextCredit, credit_lines
from shared.shelfmark_tree_details import item_details, read_pages
from shared.shelfmark_tree_rows import beginning, row_details

SID = "990000000010205171"
ONE = "ויאמר משה אל העם זכור את היום הזה אשר יצאתם ממצרים מבית עבדים כי בחזק יד הוציא"
TWO = "והיה כי יביאך אל ארץ הכנעני והחתי והאמרי והחוי והיבוסי אשר נשבע לאבתיך לתת לך"
MARKS = "1 2 . ,"


class Engine:
    """The text index: one manuscript's pages."""

    def __init__(self, *texts):
        self.texts, self.asked = texts, 0

    def page_at(self, sys_id, at):
        return {"uid": f"{sys_id}_{at}", "p_num": at + 1, "total_pages": len(self.texts)} if at < len(self.texts) else None

    def page_texts(self, sys_id):
        self.asked += 1
        return iter(self.texts)

    def page_count(self, sys_id):
        return len(self.texts)


def _pgp(text, who="S. D. Goitein", **more):
    return {"source": "pgp", "doc_relation": "Digital Edition", "content": text, "source_scholar": who, **more}


def _fgp(text, who="Ezra Fleischer", **more):
    return {"source": "fgp", "is_fgp": True, "doc_relation": "Digital Edition", "content": text, "source_scholar": "FGP",
            "source_credit": who, "source_credit_en": who, "source_credit_he": who, "folio_num": None, "image_side": None,
            "fgp_c_number": None, **more}


@pytest.fixture
def sources(monkeypatch):
    """What each project has of the manuscript; a project may be made to fail."""
    has = {"pgp": [], "fgp": []}

    def of(kind):
        def get(sys_id, strict=False):
            if isinstance(has[kind], Exception):
                raise has[kind]
            return has[kind]
        return get
    monkeypatch.setattr(document_service, "get_all_sources_for_fragment", of("pgp"))
    monkeypatch.setattr(fgp_service, "get_fgp_sources_for_fragment", of("fgp"))
    monkeypatch.setattr(fgp_service, "displayed_images", lambda _sid: [])
    monkeypatch.setattr(bt, "open_readings", lambda: None)
    return has


@pytest.fixture
def newer(sources, monkeypatch):
    """The MiDRASH-Dicta texts, by page."""
    texts = {}

    class Readings:
        def get_many(self, uids):
            return {u: {"text": texts[u], "batch": "1", "added": "2026-11"} for u in uids if u in texts}
    monkeypatch.setattr(bt, "open_readings", Readings)
    return texts


def _best(*texts):
    engine = Engine(*texts)
    return BestTexts(lambda: engine)


def _begins(*texts):
    engine = Engine(*texts)
    return BestTexts(lambda: engine).beginnings({SID: beginning(engine.page_texts(SID), len(texts))}, "en").get(SID)


# -- which text ----------------------------------------------------------------------------------

def test_pgp_then_fgp_then_dicta_then_the_indexs_own(sources, newer):
    assert _begins(ONE) == BestText(ONE, TextCredit(bt.V08))
    newer[f"{SID}_0"] = ONE + " ב"
    assert _begins(ONE) == BestText(ONE + " ב", TextCredit(bt.DICTA, added="2026-11"))
    sources["fgp"] = [_fgp(ONE + " ג")]
    assert _begins(ONE) == BestText(ONE + " ג", TextCredit("fgp", "Ezra Fleischer"))
    sources["pgp"] = [_pgp(ONE + " ד")]
    assert _begins(ONE) == BestText(ONE + " ד", TextCredit("pgp", "S. D. Goitein"))


def test_an_edition_of_little_of_the_page_does_not_lead(sources):
    sources["fgp"] = [_fgp(ONE[:20])]
    assert _begins(ONE + " " + TWO).credit.source == bt.V08


def test_what_the_page_opens_on_is_what_is_shown(sources, newer):
    """One rule for both: each page's text is ``choose_default_source``'s where an edition leads it."""
    sources["fgp"] = [_fgp(ONE + " " + TWO)]
    best = _best(ONE, TWO).manuscript(SID, "en")
    for at, text in enumerate((ONE, TWO)):
        chosen = fgp_service.choose_default_source(sources["fgp"], text, full_htr_getter=lambda: ONE + TWO)
        assert chosen["eligible"] and best.page(at, text).text == chosen["source"]["content"]


def test_the_edition_of_a_page_before_the_one_that_reads_is_the_beginning(sources):
    sources["pgp"] = [_pgp(TWO)]
    assert _begins(MARKS, ONE).text == TWO                         # page 1 has an edition: it begins there


def test_a_newer_text_that_does_not_read_leaves_the_indexs_that_does(newer):
    newer[f"{SID}_0"] = MARKS
    assert _begins(MARKS, ONE) == BestText(ONE, TextCredit(bt.V08))
    newer[f"{SID}_0"] = TWO
    assert _begins(MARKS, ONE).text == TWO


def test_a_manuscript_with_no_text_is_left_out_and_one_the_index_lacks_has_its_edition(sources):
    assert _begins("", "") is None
    assert _begins() is None
    sources["pgp"] = [_pgp(TWO)]
    assert _begins() == BestText(TWO, TextCredit("pgp", "S. D. Goitein"))


def test_a_project_that_fails_leaves_the_others_text_under_its_own_name(sources, newer, caplog):
    sources["pgp"] = OSError("gone")
    assert _begins(ONE) == BestText(ONE, TextCredit(bt.V08))
    assert "could not be read" in caplog.text


@pytest.mark.parametrize("fails, stays, who", (("pgp", "fgp", "Ezra Fleischer"), ("fgp", "pgp", "S. D. Goitein")))
def test_an_edition_that_was_read_stays_when_the_other_project_fails(sources, newer, caplog, fails, stays, who):
    newer[f"{SID}_0"] = newer[f"{SID}_1"] = ONE + " ב"
    sources[fails] = OSError("gone")
    sources[stays] = [{"pgp": _pgp, "fgp": _fgp}[stays](ONE + " ד")]
    assert _begins(ONE) == BestText(ONE + " ד", TextCredit(stays, who))
    one = _best(ONE, ONE).manuscript(SID, "en")
    caplog.clear()
    assert one.page(0, ONE).credit.source == stays and one.page(1, ONE)
    assert sum("could not be read" in line for line in caplog.messages) == 1      # asked of once, not on every page


def test_the_fgp_switch_and_no_engine_yet(sources):
    sources["fgp"] = [_fgp(ONE)]
    engine = Engine(ONE)
    read = {SID: beginning(engine.page_texts(SID), 1)}
    assert BestTexts(lambda: engine, include_fgp=False).beginnings(read, "en")[SID].credit.source == bt.V08
    assert BestTexts(lambda: None).beginnings(read, "en")[SID].text == ONE


def test_the_whole_manuscript_is_read_once_for_all_its_pages(sources):
    sources["fgp"] = [_fgp(ONE[:20])]
    engine = Engine(*[ONE] * 6)
    one = BestTexts(lambda: engine).manuscript(SID, "en")
    assert [one.edition(at, ONE) for at in range(6)] == [None] * 6 and engine.asked == 1


# -- the lists that show it ----------------------------------------------------------------------

def _row(engine, best, monkeypatch, **more):
    return row_details([SID], "en", page_count=engine.page_count, page_texts=engine.page_texts, best=best, **more)[SID]


def test_a_row_has_the_best_text_and_its_credit(sources, monkeypatch):
    engine = Engine(ONE)
    monkeypatch.setattr("shared.document_service.get_sys_ids_with_editions", lambda ids, **_k: set(ids))
    sources["pgp"] = [_pgp("[.......]\n[...]\n" + TWO + "\n[...]")]
    row = _row(engine, BestTexts(lambda: engine), monkeypatch)
    assert row["credit"] == TextCredit("pgp", "S. D. Goitein")
    assert row["snippet"].startswith(TWO[:20])                     # from its first line with a letter
    without = _row(engine, None, monkeypatch)
    assert without["credit"] is None and without["snippet"].startswith(ONE[:20])


def test_the_box_has_each_page_with_its_own_credit(sources, newer):
    newer[f"{SID}_1"] = TWO + " ב"
    shown = read_pages([ONE, TWO], 2, _best(ONE, TWO).manuscript(SID, "en"))["text"]
    assert [(p["page"], p["credit"].name) for p in shown] == [(1, "MiDRASH-v0.8"), (2, "MiDRASH-Dicta")]
    assert "credit" not in read_pages([ONE, TWO], 2)["text"][0]


def test_the_box_has_an_edition_of_the_whole_document_once(sources):
    sources["fgp"] = [_fgp(ONE + "\n" + TWO)]
    shown = read_pages([ONE, TWO], 2, _best(ONE, TWO).manuscript(SID, "en"))["text"]
    assert [(p["page"], p["credit"].source) for p in shown] == [(1, "fgp")]


def test_the_box_goes_on_after_pages_that_are_the_same(sources, monkeypatch):
    """Automatic texts that are the same are each a page's own; an edition of the first pages is there
    once, and the page after them follows it."""
    pages = [ONE, ONE, TWO]
    of = _best(*pages).manuscript(SID, "en")
    assert [(p["page"], p["text"]) for p in read_pages(pages, 3, of)["text"]] == [(1, ONE), (2, ONE), (3, TWO)]
    whole, automatic = BestText(ONE + "\n" + TWO, TextCredit("fgp")), TextCredit(bt.V08)
    asked = []

    def page(at, text):
        asked.append(at)
        return whole if at < edited else BestText(text, automatic)
    monkeypatch.setattr(of, "page", page)
    edited = 2
    assert [(p["page"], p["credit"].source) for p in read_pages(pages, 3, of)["text"]] == [(1, "fgp"), (3, bt.V08)]
    asked.clear()
    edited = 500                                    # a long manuscript is not gone through to its end
    assert len(read_pages([TWO] * 500, 500, of)["text"]) == 1 and len(asked) < 20


def test_a_manuscript_the_index_lacks_shows_its_edition_with_no_page(sources):
    class Leaf:
        sys_id, label, shelfmark, part, aliases = SID, "T-S 1", "T-S 1", "", ""
    sources["fgp"] = [_fgp(ONE)]
    got = item_details(None, Leaf, "en", page_count=lambda _s: 0, page_texts=lambda _s: iter(()), best=_best())
    assert [(p["page"], p["credit"].source, p["text"]) for p in got["text"]] == [(None, "fgp", ONE)]


# -- the names and the credits -------------------------------------------------------------------

def test_a_credit_in_short_and_in_words():
    same = str
    assert (TextCredit("pgp", "S. D. Goitein").name, TextCredit("fgp").name) == ("PGP", "FGP")
    assert TextCredit("pgp", "S. D. Goitein").in_words(same) == "PGP edition (S. D. Goitein)"
    assert TextCredit("pgp", "S. D. Goitein").in_words(same, on_screen=True) == "PGP edition (\u2068S. D. Goitein\u2069)"
    assert TextCredit("fgp").in_words(same) == TextCredit("fgp").in_words(same, on_screen=True) == "FGP edition"
    assert TextCredit(bt.V08).in_words(same) == "Automatic transcription (MiDRASH-v0.8)"
    assert TextCredit(bt.DICTA).in_words(same) == "Automatic transcription (MiDRASH-Dicta)"


@pytest.mark.parametrize("lang", ("en", "he"))
def test_the_files_credits_name_every_source_used_and_no_other(lang):
    lines = lambda *credits: "\n".join(credit_lines(credits, lang, str, "App"))   # noqa: E731
    pgp, fgp, v08, dicta = TextCredit("pgp", "G"), TextCredit("fgp", "F"), TextCredit(bt.V08), TextCredit(bt.DICTA, added="2026-11")
    beside = 'Whose edition each text is stands beside it, under "Source".'
    only = lines(pgp, pgp, None)
    assert "10.5281/zenodo.17734473" not in only and "(2)" in only and beside in only
    auto = lines(v08, None)
    assert "10.5281/zenodo.17734473" in auto and beside not in auto and "Gemini" not in auto
    every = lines(pgp, fgp, v08, dicta)
    assert "10.5281/zenodo.17734473" in every and "Gemini" in every and every.count("(1)") == 2
    assert "10.5281/zenodo.17734473" in lines(None)                 # no text at all: the program's usual credits
