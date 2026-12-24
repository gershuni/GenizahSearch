"""Browse by Identification: the number beside an author or a work is the number of manuscripts
that choosing it lists, under every filter, and a row's domains keep the catalogue's order
(``shared/fjms_service.py``: ``get_browse_authors``, ``get_browse_works``, ``get_browse_results``)."""
import json
import sqlite3

import pytest

from shared.fjms_service import FjmsService

MAIMONIDES, SAADIAH, NAMELESS, ISAAC, NOBODY = 10, 20, 30, 40, 50
CODE, GUIDE, TAFSIR, FRAGMENT = 100, 101, 200, 300
#: Domains in an order that neither the alphabet nor a set gives.
ORDER = ["Responsa", "Bible", "Piyyut", "Halakhic", "Kabbalah", "Sciences", "Letters", "Lists"]

_CATALOG = [
    # AlmaId, title, author of the record itself, words
    ("M1", CODE, None, "laws of marriage"), ("M1", GUIDE, None, "guide"),      # two titles of one author
    ("M2", CODE, MAIMONIDES, "laws of marriage"), ("M2", CODE, MAIMONIDES, "laws again"),
    ("M3", TAFSIR, MAIMONIDES, "a bill of marriage"),                          # one by its title, one by its record
    ("M4", None, SAADIAH, "prayer"), ("M5", FRAGMENT, NAMELESS, "marriage"),   # no name, both ways
    ("M6", FRAGMENT, NAMELESS, "prayer"), ("M7", None, None, "marriage"), ("M8", None, ISAAC, "laws"),
    ("OUT", CODE, None, "laws of marriage"),                                   # not in the corpus
]
UNIVERSE = frozenset({f"M{n}" for n in range(1, 10)})                          # M9 has no catalogue record


@pytest.fixture
def svc(tmp_path):
    path = tmp_path / "names.db"
    con = sqlite3.connect(path)
    con.executescript("""
        CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT);
        INSERT INTO meta VALUES ('version', '5.0.0');
        CREATE TABLE catalog (AlmaId TEXT, UnitCatalogRecId INTEGER, Title TEXT, TitleHeb TEXT, AuthorText TEXT,
            CopyDate TEXT, TextualFrameHeb TEXT, TextualFrameEng TEXT, GenizahTitleId INTEGER, Author INTEGER);
        CREATE TABLE genizah_persons (GenizahPersonId INTEGER PRIMARY KEY, EngDesc TEXT, HebDesc TEXT);
        CREATE TABLE genizah_titles (GenizahTitleId INTEGER PRIMARY KEY, OrgTitle TEXT, EngTitle TEXT, AuthorId INTEGER);
        CREATE TABLE domains (AlmaId TEXT, Domain TEXT, DomainHeb TEXT, ParentDomain TEXT, ParentDomainHeb TEXT);
        CREATE VIRTUAL TABLE catalog_fts USING fts5(Title);
    """)
    con.executemany("INSERT INTO genizah_persons VALUES (?,?,?)", [
        (MAIMONIDES, "Moses b. Maimon", "משה בן מימון"), (SAADIAH, "Saadiah Gaon", "סעדיה גאון"),
        (NAMELESS, None, None), (ISAAC, "Isaac al-Fasi", None), (NOBODY, "Not in the catalogue", None)])
    con.executemany("INSERT INTO genizah_titles VALUES (?,?,?,?)", [
        (CODE, "משנה תורה", "Mishneh Torah", MAIMONIDES), (GUIDE, "מורה נבוכים", "Guide", MAIMONIDES),
        (TAFSIR, "תפסיר", "Tafsir", SAADIAH), (FRAGMENT, "קטע", "Fragment", None)])
    for n, (sid, title, author, words) in enumerate(_CATALOG, 1):
        con.execute("INSERT INTO catalog (AlmaId, UnitCatalogRecId, Title, GenizahTitleId, Author)"
                    " VALUES (?,?,?,?,?)", (sid, n, words, title, author))
        con.execute("INSERT INTO catalog_fts (rowid, Title) VALUES (?,?)", (n, words))
    con.executemany("INSERT INTO domains VALUES (?,?,?,?,?)",
                    [("M1", name, f"עברית {name}", None, None) for name in ORDER + ORDER[:2]]
                    + [("M2", "Halakhic", "הלכה", "Laws", "דין"), ("M3", "Bible", "מקרא", None, None),
                       ("M5", "Halakhic", "הלכה", "Laws", "דין"), ("OUT", "Halakhic", "הלכה", "Laws", "דין")])
    con.commit()
    con.close()
    service = FjmsService(str(path), thread_safe=True)
    yield service
    service.close()


FILTERS = {
    "nothing": {},
    "all of the words": dict(text_all=["marriage", "laws"]),
    "a phrase": dict(text_all=["bill of marriage"]),
    "any of the words": dict(text_any=["prayer", "guide"]),
    "without the words": dict(text_not=["marriage"]),
    "with PGP": dict(pgp_filter="has_pgp", pgp_sys_ids={"M1", "M3", "M4"}),
    "without PGP": dict(pgp_filter="no_pgp", pgp_sys_ids={"M1", "M3", "M4"}),
    "with an edition": dict(editions_filter="has_edition", edition_sys_ids={"M2", "M5"}),
    "only one library": dict(library_codes=["CUL"], library_sys_ids={"M1", "M2", "M5"}, library_mode="show_only"),
    "one library left out": dict(library_codes=["CUL"], library_sys_ids={"M1", "M2", "M5"}, library_mode="hide"),
    "several": dict(text_all=["marriage"], pgp_filter="has_pgp", pgp_sys_ids={"M1", "M3", "M4"},
                    library_codes=["CUL"], library_sys_ids={"M1", "M2", "M5"}, library_mode="hide"),
}


@pytest.mark.parametrize("domain", [None, "Halakhic", "Laws"])
@pytest.mark.parametrize("name", FILTERS)
def test_a_names_number_is_how_many_manuscripts_it_lists(svc, name, domain):
    filters = dict(FILTERS[name], universe=UNIVERSE)

    def listed(**chosen):
        return svc.get_browse_results(domain=domain, **chosen, **filters)["total"]

    people = (MAIMONIDES, SAADIAH, NAMELESS, ISAAC, NOBODY)
    said = {row["person_id"]: row["count"] for row in svc.get_browse_authors(domain, **filters)}
    assert said == {one: listed(author=one) for one in people if listed(author=one)}
    for author in (None, *people):
        said = {row["title_id"]: row["count"] for row in svc.get_browse_works(domain, author, **filters)}
        assert said == {one: listed(author=author, work=one) for one in (CODE, GUIDE, TAFSIR, FRAGMENT)
                        if listed(author=author, work=one)}, author


def test_the_numbers_themselves(svc):
    """Not only equal to each other: M1 once though it has two titles, M3 for both of its authors, and
    the manuscript that is not in the corpus left out where the corpus is given."""
    inside = {row["person_id"]: row["count"] for row in svc.get_browse_authors(universe=UNIVERSE)}
    assert inside == {MAIMONIDES: 3, SAADIAH: 2, NAMELESS: 2, ISAAC: 1}
    assert {row["person_id"]: row["count"] for row in svc.get_browse_authors()} == {**inside, MAIMONIDES: 4}
    works = svc.get_browse_works(universe=UNIVERSE)
    assert {row["title_id"]: row["count"] for row in works} == {CODE: 2, GUIDE: 1, TAFSIR: 1, FRAGMENT: 2}
    assert [row["count"] for row in works] == sorted((row["count"] for row in works), reverse=True)


def test_the_chosen_one_stays_in_the_list_with_nothing(svc):
    prayer = dict(text_all=["prayer"], universe=UNIVERSE)
    assert MAIMONIDES not in [row["person_id"] for row in svc.get_browse_authors(**prayer)]
    last = svc.get_browse_authors(chosen=str(MAIMONIDES), **prayer)[-1]
    assert (last["person_id"], last["eng_desc"], last["count"]) == (MAIMONIDES, "Moses b. Maimon", 0)
    last = svc.get_browse_works(None, str(MAIMONIDES), chosen=str(CODE), **prayer)[-1]
    assert (last["title_id"], last["eng_title"], last["count"]) == (CODE, "Mishneh Torah", 0)
    # One the filters leave is there once, and the whole list keeps its own numbers.
    assert [row["person_id"] for row in svc.get_browse_authors(chosen=str(SAADIAH), **prayer)].count(SAADIAH) == 1
    assert next(row["count"] for row in svc.get_browse_authors() if row["person_id"] == MAIMONIDES) == 4


def test_a_rows_domains_are_in_the_catalogues_order_each_once(svc):
    row = next(r for r in svc.get_browse_results(universe=UNIVERSE)["results"] if r["sys_id"] == "M1")
    assert row["domains"] == ORDER
    assert row["domains_heb"] == [f"עברית {name}" for name in ORDER]


@pytest.mark.parametrize("version", [2, 3])
def test_numbers_kept_from_before_are_counted_again(svc, version):
    """The lists are kept in a file beside the catalogue; one with the former numbers is not read."""
    old = {"version": version, "hierarchy": {"Bible": {"count": 99, "children": []}}, "unclassified": 0, "works": [],
           "authors": [{"person_id": MAIMONIDES, "eng_desc": "", "heb_desc": "", "count": 99}]}
    with open(svc._browse_cache_path(), "w", encoding="utf-8") as f:
        json.dump(old, f)
    svc.pre_warm_caches()
    assert svc.get_browse_authors()[0]["count"] == 4
    assert svc.get_domain_hierarchy()["Bible"]["count"] == 2
