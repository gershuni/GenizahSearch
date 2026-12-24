"""Browse by Identification: a domain lists everything that stands under it in the tree, and the
number beside it is how many manuscripts that is; Search's domain filter reads a domain the same
way (``shared/fjms_service.py``: ``_domains_rows``, ``domain_numbers``, ``get_domain_hierarchy``)."""
import sqlite3

import pytest

from shared.fjms_service import FjmsService, qualify_domain_name

_DOMAINS = [
    # AlmaId, domain, its parent
    ("M1", "Rabbinic", None), ("M1", "Midrash", "Rabbinic"), ("M1", "Halakhic Midrash", "Midrash"),
    ("M2", "Midrash", "Rabbinic"), ("M2", "Mishnah", "Rabbinic"),       # two parts of one domain
    ("M3", "Halakhic Midrash", "Midrash"),                              # by its third level only
    ("M4", "Piyyut", None),                                             # a part recorded without its parent
    ("M5", "Piyyut", "Piyut and more"), ("M5", "Other", "Rabbinic"),
    ("M6", "Other", "Piyut and more"), ("M7", "Stories", None),
    ("OUT", "Halakhic Midrash", "Midrash"),                             # not in the corpus
    ("GONE", "Midrash", "Rabbinic"),                                    # no catalogue record: in no list
    ("M8", "Halakhic Midrash", None),                                   # a third level without what is over it
    ("M1", "Mishnah", "Rabbinic"),                                      # not beside its other records
]
_HEBREW = {"Rabbinic": "חז\"ל", "Midrash": "מדרש", "Piyyut": "פיוט", "Other": "אחר"}
_ALONE = {"Piyyut": "פיוט (לבדו)"}                                       # as a record without a parent says it
UNIVERSE = frozenset(f"M{n}" for n in range(1, 10))
#: What each domain lists, of the corpus.
LISTS = {
    "Rabbinic": {"M1", "M2", "M3", "M5", "M8"}, "Midrash": {"M1", "M2", "M3", "M8"},
    "Halakhic Midrash": {"M1", "M3", "M8"}, "Mishnah": {"M1", "M2"}, "Other (Rabbinic)": {"M5"}, "Piyut and more": {"M4", "M5", "M6"}, "Piyyut": {"M4", "M5"},
    "Other (Piyut and more)": {"M6"}, "Stories": {"M7"},
}


def _service(tmp_path, domains):
    path = tmp_path / "domains.db"
    con = sqlite3.connect(path)
    con.executescript("""
        CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT);
        INSERT INTO meta VALUES ('version', '5.0.0');
        CREATE TABLE catalog (AlmaId TEXT, UnitCatalogRecId INTEGER, Title TEXT, TitleHeb TEXT, AuthorText TEXT,
            CopyDate TEXT, TextualFrameHeb TEXT, TextualFrameEng TEXT, GenizahTitleId INTEGER, Author INTEGER);
        CREATE TABLE genizah_persons (GenizahPersonId INTEGER PRIMARY KEY, EngDesc TEXT, HebDesc TEXT);
        CREATE TABLE genizah_titles (GenizahTitleId INTEGER PRIMARY KEY, OrgTitle TEXT, EngTitle TEXT, AuthorId INTEGER);
        CREATE TABLE domains (AlmaId TEXT, Domain TEXT, DomainHeb TEXT, ParentDomain TEXT, ParentDomainHeb TEXT);
    """)
    ids = [*sorted(UNIVERSE), "OUT"]                                    # M9 has no domain
    con.executemany("INSERT INTO catalog (AlmaId, UnitCatalogRecId) VALUES (?,?)",
                    [(one, n) for n, one in enumerate([*ids, "M1"])])   # M1 has two records
    con.executemany("INSERT INTO domains VALUES (?,?,?,?,?)", [
        (one, domain, (parent is None and _ALONE.get(domain)) or _HEBREW.get(domain), parent, _HEBREW.get(parent))
        for one, domain, parent in domains])
    con.commit()
    con.close()
    return FjmsService(str(path), thread_safe=True)


@pytest.fixture
def svc(tmp_path):
    service = _service(tmp_path, _DOMAINS)
    yield service
    service.close()


def _numbers(hierarchy):
    """``{domain, as it is asked for: its number}`` of a tree."""
    found, waiting = {}, [({"domain": name, **row}, None) for name, row in hierarchy.items()]
    while waiting:
        row, parent = waiting.pop()
        found[qualify_domain_name(row["domain"], parent)] = row["count"]
        waiting += [(part, row["domain"]) for part in row.get("children", [])]
    return found


def test_each_number_is_that_of_the_list_and_the_list_is_what_stands_under_the_domain(svc):
    assert _numbers(svc.get_domain_hierarchy(UNIVERSE)) == {name: len(ids) for name, ids in LISTS.items()}
    for name, ids in LISTS.items():
        listed = svc.get_browse_results(domain=name, universe=UNIVERSE)
        assert {row["sys_id"] for row in listed["results"]} == ids and listed["total"] == len(ids), name


def test_the_whole_catalogue_is_counted_where_no_corpus_is_given(svc):
    whole = _numbers(svc.get_domain_hierarchy())
    assert (whole["Rabbinic"], whole["Midrash"], whole["Halakhic Midrash"]) == (6, 5, 4)
    assert svc.get_domain_hierarchy(UNIVERSE) != svc.get_domain_hierarchy()        # its own copy ...
    assert _numbers(svc.get_domain_hierarchy()) == whole                           # ... and the kept one as it was
    assert svc.get_domain_hierarchy(UNIVERSE | {"OUT"}) is svc.get_domain_hierarchy()


@pytest.mark.parametrize("name", LISTS)
def test_searchs_filter_reads_a_domain_as_its_list_does(svc, name):
    found = svc.get_filter_sys_ids(domains=[name])
    assert found & UNIVERSE == LISTS[name]
    assert svc.get_filter_sys_ids(domains_exclude=[name]) == (UNIVERSE | {"OUT"}) - found
    assert svc.get_manuscripts_by_domain(name) & UNIVERSE == LISTS[name]


def test_several_domains_are_all_of_theirs(svc):
    assert svc.get_filter_sys_ids(domains=["Other (Rabbinic)", "Halakhic Midrash", "Stories"]) & UNIVERSE == {
        "M1", "M3", "M5", "M7", "M8"}
    assert svc.get_filter_sys_ids(domains=["Other"]) == {"M5", "M6"}               # the bare name: every one of them


def test_the_trees_shape(svc):
    tree = svc.get_domain_hierarchy(UNIVERSE)
    assert set(tree) == {"Rabbinic", "Piyut and more", "Stories"}
    assert tree["Stories"]["children"] == [] and tree["Rabbinic"]["parent_domain_heb"] == "חז\"ל"
    parts = {part["domain"]: part for part in tree["Rabbinic"]["children"]}
    assert set(parts) == {"Midrash", "Mishnah", "Other"} and "children" not in parts["Mishnah"]
    assert parts["Midrash"]["domain_heb"] == "מדרש"
    assert [part["domain"] for part in parts["Midrash"]["children"]] == ["Halakhic Midrash"]
    assert next(part["domain_heb"] for part in tree["Piyut and more"]["children"] if part["domain"] == "Piyyut") == "פיוט"


def test_two_domains_each_under_the_other_do_not_hang_the_tree(tmp_path):
    service = _service(tmp_path, [("M1", "A", "B"), ("M2", "B", "A"), ("M3", "A", "C"), ("M4", "D", None)])
    assert _numbers(service.get_domain_hierarchy()) == {"A": 3, "B": 3, "C": 3, "D": 1}
    assert service.get_filter_sys_ids(domains=["A"]) == service.get_filter_sys_ids(domains=["B"]) == {"M1", "M2", "M3"}
    service.close()
