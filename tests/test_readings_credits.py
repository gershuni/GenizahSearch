# -*- coding: utf-8 -*-
"""Every download and page that hands on MiDRASH-Dicta's text names it and credits it, beside
MiDRASH's own citation; one that has none of it does not."""
import io
import json

import pytest

pytest.importorskip("tantivy")

from shared import new_readings as nr  # noqa: E402
from shared.export_dossier import credits_lines  # noqa: E402
from shared.transcription_credits import reading_credit_lines, served_reading_lines  # noqa: E402
from tests.test_new_readings import MS, P1, P2, P3, _row, served  # noqa: E402,F401

BASIS = "revised by Dicta against the manuscript images"


def _rows(served):  # noqa: F811
    """P1: the reading and V0.8; P2: the reading alone; P3: V0.8 alone, on a page with a reading."""
    from shared.editions_search import group_results
    rows = nr.merge([_row(P1), _row(P3)], [_row(P1), _row(P2)], served)
    for r in rows:
        r["display"] = {**r["display"], "shelfmark": "T-S 1.1", "title": "", "library_code": "CUL", "img": "1"}
    return group_results(rows, [])


def _kept(rows):
    """As the download reads them: compacted, and through the session's JSON file."""
    from web.export_state import _compact_search_result_row
    return json.loads(json.dumps([_compact_search_result_row(r)[0] for r in rows]))


def _cells(content):
    import openpyxl
    book = openpyxl.load_workbook(io.BytesIO(content))
    return {ws.title: [[c for c in row] for row in ws.iter_rows(values_only=True)] for ws in book}


def _by_uid(rows, uid):
    return next(r for r in rows if r["uid"] == uid)


def test_the_months_are_those_of_the_texts_that_matched(served):  # noqa: F811
    rows = _kept(_rows(served))
    assert reading_credit_lines(rows)[0].startswith("MiDRASH-Dicta (November 2026, December 2026): Based on MiDRASH")
    assert reading_credit_lines([_by_uid(rows, P1)], lang="he")[0].startswith("MiDRASH-Dicta (נובמבר 2026): ")
    # The page has a reading, and it is V0.8 that matched.
    assert reading_credit_lines([_by_uid(rows, P3)]) == [] == reading_credit_lines([])


def test_the_spreadsheet_names_each_text_and_credits_it(served):  # noqa: F811
    from web.export_service import get_export_service
    rows = _kept(_rows(served))
    sheets = _cells(get_export_service().export_search_results_excel(rows, "q")[0])
    main = sheets["Search Results"]
    column = main[0].index("Source")
    assert {row[column] for row in main[1:]} == {
        "Automatic transcription (MiDRASH-Dicta, MiDRASH-v0.8)", "Automatic transcription (MiDRASH-Dicta)",
        "Automatic transcription (MiDRASH-v0.8)"}
    credits = " ".join(str(row[0]) for row in sheets["Credits and Info"])
    assert BASIS in credits and "zenodo.17734473" in credits
    plain = _cells(get_export_service().export_search_results_excel([_by_uid(rows, P3)], "q")[0])
    credits = " ".join(str(row[0]) for row in plain["Credits and Info"])
    assert BASIS not in credits and "zenodo.17734473" in credits


def test_the_word_download_names_each_text_and_credits_it(served):  # noqa: F811
    from docx import Document
    from web.export_service import get_export_service
    text = "\n".join(p.text for p in Document(io.BytesIO(
        get_export_service().export_search_results_word(_kept(_rows(served)), "q")[0])).paragraphs)
    assert "Source: Automatic transcription (MiDRASH-Dicta)" in text and BASIS in text and "zenodo.17734473" in text


def test_the_json_items_name_the_texts_and_the_api_is_as_it_was(served):  # noqa: F811
    from shared.search_serializer import serialize_search_payload
    items = serialize_search_payload(_kept(_rows(served)), meta_mgr=None, result_domains={})["results"]
    both = _by_uid(items, P1)
    assert both["automatic_texts"] == ["MiDRASH-Dicta", "MiDRASH-v0.8"] == both["members"][0]["automatic_texts"]
    api = serialize_search_payload([_row(P1)], meta_mgr=None, result_domains={})["results"][0]
    assert "automatic_texts" not in api


def test_a_search_of_the_automatic_texts_alone_is_credited_too(served):  # noqa: F811
    """Its rows have no members."""
    from web.export_service import _source_cell
    rows = _kept(nr.merge([_row(P1)], [_row(P1), _row(P2)], served))
    assert _source_cell(_by_uid(rows, P1)) == "MiDRASH-Dicta, MiDRASH-v0.8"
    assert _source_cell(_by_uid(rows, P2)) == "MiDRASH-Dicta" and reading_credit_lines(rows)


def test_a_row_kept_from_before_is_named_as_readers_know_it():
    from web.export_service import _source_cell
    assert _source_cell({"uid": P1, "source": "V0.8"}) == "MiDRASH-v0.8"
    assert _source_cell({"uid": P1, "source": "V0.7"}) == "MiDRASH-v0.7"
    assert _source_cell({"uid": "", "sys_id": MS}) == ""


def test_the_joins_lab_downloads_credit_midrash(monkeypatch):
    from web.pages import joins_lab
    monkeypatch.setattr(joins_lab, "is_rtl", lambda: False)
    csv_text = joins_lab._candidates_csv(["Shelfmark"], [["T-S 1.1"]]).decode("utf-8-sig")
    assert csv_text.startswith("Shelfmark\r\nT-S 1.1\r\n") and "zenodo.17734473" in csv_text
    sheets = list(_cells(joins_lab._candidates_xlsx(["Shelfmark"], [["T-S 1.1"]])).values())
    assert sheets[0] == [["Shelfmark"], ["T-S 1.1"]] and "zenodo.17734473" in str(sheets[1])


def test_the_sites_pages_credit_it_while_it_is_served(served, monkeypatch):  # noqa: F811
    from web.pages import about, help as help_page
    for lang, start in (("en", "MiDRASH-Dicta (November 2026, December 2026): Based"), ("he", "MiDRASH-Dicta (נובמבר")):
        assert served_reading_lines(lang)[0].startswith(start) and start in about._reading_note(lang)
        assert "**MiDRASH-Dicta" in help_page._reading_note(lang)
    monkeypatch.delenv(nr.SWITCH_ENV)
    assert not served_reading_lines("en") and not about._reading_note("en") and not help_page._reading_note("he")


def test_the_desktops_downloads_name_and_credit_it(served):  # noqa: F811
    app = pytest.importorskip("genizah_app")
    rows = _rows(served)
    assert app._export_source_label(_by_uid(rows, P2)) == "Automatic transcription (MiDRASH-Dicta)"
    assert app._result_sources_cell(_by_uid(rows, P1))[0] == "MiDRASH-Dicta, MiDRASH-v0.8"
    sheets = _cells(app._build_search_results_xlsx_bytes(
        results=rows, headers_main=None, meta_resolver=lambda s: None, sanitize_fn=None, lang="en"))
    assert BASIS in str(sheets["Credits and Info"])
    assert BASIS in "\n".join(credits_lines("en", rows=rows))
    host = type("Host", (), {})()
    info = app.GenizahGUI._credit_version_info(host, {"source": nr.SOURCE, "added": "2026-11"}, pgp_url=None)
    assert info == {"source": nr.SOURCE, "added": "2026-11"}
