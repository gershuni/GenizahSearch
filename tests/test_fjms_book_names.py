"""A catalogue record taken from a book names the book, not the category "Books".

FIST files such a record under source 600 ("Books") with the book's TitleId as its SubId. The
sidecar used to keep only the category, so the record page, the catalogue dialogs and the
"Catalog Records (N)" counts said "Books". These tests pin the name the owner approved on
2026-11-28 (surnames, title, volume, year), its use by the export, and the fixer that renames an
existing 5.1.0 file to 5.1.1.
"""
from __future__ import annotations

import sqlite3

import pytest

from scripts import fjms_book_names as bn


# ---------------------------------------------------------------------------
# The name
# ---------------------------------------------------------------------------


def _name(**kw):
    base = dict(title_eng=None, title_heb=None, year_eng=None, year_heb=None, volume=None,
                authors=())
    base.update(kw)
    return bn.format_book_name(**base)


def test_one_author_volume_and_year():
    eng, heb = _name(
        title_eng="The Hebrew Language Tradition as reflected in the Babylonian Vocalization ",
        title_heb="מסורת הלשון העברית המשתקפת בניקוד הבבלי",
        year_eng="1985", year_heb='תשמ"ה', volume=1,
        authors=[("Yeivin, Israel", "ייבין, ישראל")])
    assert eng == ("Yeivin, The Hebrew Language Tradition as reflected in the Babylonian "
                   "Vocalization, vol. 1 (1985)")
    assert heb == 'ייבין, מסורת הלשון העברית המשתקפת בניקוד הבבלי, כרך א (תשמ"ה)'


def test_a_trailing_full_stop_is_dropped():
    eng, _ = _name(title_eng="Palestine during the first Muslim period (634-1099).",
                   year_eng="1983", volume=2, authors=[("Gil, Moshe", "גיל, משה")])
    assert eng == "Gil, Palestine during the first Muslim period (634-1099), vol. 2 (1983)"


def test_two_authors_and_a_spaced_colon():
    eng, heb = _name(title_eng="India traders of the middle ages : documents from the Cairo Geniza",
                     year_eng="2008",
                     authors=[("Friedman, Mordechai Akiva", "פרידמן, מרדכי עקיבא"),
                              ("Goitein, Shelomo Dov", "גויטיין, שלמה דב")])
    assert eng == ("Friedman and Goitein, India traders of the middle ages: documents from the "
                   "Cairo Geniza (2008)")
    # No Hebrew title: the Hebrew name carries the English one, with Hebrew surnames.
    assert heb == ("פרידמן וגויטיין, India traders of the middle ages: documents from the "
                   "Cairo Geniza (2008)")


def test_three_authors():
    eng, heb = _name(title_eng="The Jews of Sicily 825-1068", title_heb="יהודי סיציליה 1068-825",
                     year_eng="1991", year_heb='תשנ"א',
                     authors=[("Ben-Sasson, Menahem", "בן-ששון, מנחם"),
                              ("Frenkel, Miriam", "פרנקל, מרים"),
                              ("Zeldes, Nadia", "זלדס, נדיה")])
    assert eng == "Ben-Sasson, Frenkel and Zeldes, The Jews of Sicily 825-1068 (1991)"
    assert heb == 'בן-ששון, פרנקל וזלדס, יהודי סיציליה 1068-825 (תשנ"א)'


def test_a_repeated_author_is_named_once():
    eng, _ = _name(title_eng="The Jews in Egypt and in Palestine under the Fatimid Caliphs",
                   year_eng="1922", volume=2,
                   authors=[("Mann, Jacob", None), ("Mann, Jacob", "מאן, יעקב")])
    assert eng == "Mann, The Jews in Egypt and in Palestine under the Fatimid Caliphs, vol. 2 (1922)"


def test_a_journal_with_no_author_or_year():
    assert _name(title_eng="Ginzei Qedem", title_heb="גנזי קדם (חדש)") == (
        "Ginzei Qedem", "גנזי קדם (חדש)")


def test_a_hebrew_only_title_names_the_english_side_too():
    eng, heb = _name(title_heb="ספר הודו ד (ב): חלפון הסוחר המשכיל והנוסע הגדול",
                     year_heb='תשע"ג', authors=[("Friedman, Mordechai Akiva", "פרידמן, מרדכי עקיבא")])
    assert eng == 'Friedman, ספר הודו ד (ב): חלפון הסוחר המשכיל והנוסע הגדול (תשע"ג)'
    assert heb == 'פרידמן, ספר הודו ד (ב): חלפון הסוחר המשכיל והנוסע הגדול (תשע"ג)'


def test_an_author_with_no_hebrew_name_keeps_the_english_surname():
    _, heb = _name(title_heb="כותר", authors=[("Cook, Edward M.", None)])
    assert heb == "Cook, כותר"


def test_an_author_with_only_a_hebrew_name_is_kept_on_both_sides():
    eng, heb = _name(title_eng="Title", year_eng="1990",
                     authors=[("Gil, Moshe", "גיל, משה"), (None, "כהן, יעקב"), ("  ", "לוי, דוד")])
    assert eng == "Gil, כהן and לוי, Title (1990)"
    assert heb == "גיל, כהן ולוי, Title (1990)"


@pytest.mark.parametrize("fields, expected", [
    # (running eng, running heb, full eng, acronym eng, acronym heb) -> (title eng, title heb)
    (("Run", "רץ", "Full", "Acr", "קצר"), ("Run", "רץ")),
    ((None, None, "Der Gaonaische Kommentar zur Ordnung Tohoroth", "Gaonaische Kommentar zur… Tohoroth", None),
     ("Der Gaonaische Kommentar zur Ordnung Tohoroth", None)),
    ((None, None, None, "Palestine", "ארץ-ישראל בתקופה המוסלמית"), ("Palestine", "ארץ-ישראל בתקופה המוסלמית")),
    (("  ", None, "Full", None, None), ("Full", None)),
    ((None, None, None, None, None), (None, None)),
])
def test_title_fields_fall_back_in_order(fields, expected):
    assert bn.pick_titles(*fields) == expected


def test_no_title_gives_no_name():
    assert _name(authors=[("Gil, Moshe", "גיל, משה")], year_eng="1983") is None


@pytest.mark.parametrize("n, letters", [(1, "א"), (2, "ב"), (9, "ט"), (10, "י"), (11, "יא"),
                                         (15, "טו"), (16, "טז"), (20, "כ"), (42, "מב")])
def test_hebrew_volume_numerals(n, letters):
    assert bn.hebrew_numeral(n) == letters


def test_a_volume_of_zero_or_none_is_not_a_volume():
    assert _name(title_eng="T", volume=0)[0] == "T"
    assert _name(title_eng="T", volume=None)[0] == "T"


# ---------------------------------------------------------------------------
# Reading the names from FIST
# ---------------------------------------------------------------------------


def _seed_titles(conn: sqlite3.Connection) -> None:
    conn.executescript("""
        CREATE TABLE IF NOT EXISTS CODE_Title (
            TitleId INTEGER PRIMARY KEY, FullTitleEng TEXT, FullTitleHeb TEXT,
            RunningTitleEng TEXT, RunningTitleHeb TEXT, AcronymEng TEXT, AcronymHeb TEXT,
            CityEng TEXT, TitleYearEng TEXT, TitleYearHeb TEXT, NumVolume INTEGER,
            PublisherEng TEXT
        );
        CREATE TABLE IF NOT EXISTS CODE_Author (
            AuthorId INTEGER PRIMARY KEY, EngDesc TEXT, HebDesc TEXT, IsCanceledCode INTEGER
        );
        CREATE TABLE IF NOT EXISTS CODE_TitleAuthor (
            TitleId INTEGER, AuthorId INTEGER, BibVarientAuthor TEXT, IsCanceledCode INTEGER
        );
        INSERT INTO CODE_Title (TitleId, RunningTitleEng, RunningTitleHeb, TitleYearEng,
                                TitleYearHeb, NumVolume) VALUES
            (4631, 'Babylonian Vocalization ', 'הניקוד הבבלי', '1985', 'תשמ"ה', 1),
            (8008, 'Jews in Egypt', NULL, '1922', NULL, 2),
            (7000, NULL, NULL, NULL, NULL, 0);
        -- no running title: the English full title names it; the Hebrew full title is a
        -- citation ("author: title. city, year") and is never used as a title
        INSERT INTO CODE_Title (TitleId, FullTitleEng, FullTitleHeb, AcronymEng, TitleYearEng)
            VALUES (3158, 'Der Gaonaische Kommentar zur Ordnung Tohoroth',
                    'אפשטיין, יעקב נחום: פירוש הגאונים לסדר טהרות. ברלין, 1915',
                    'Gaonaische Kommentar zur… Tohoroth', '1915');
        INSERT INTO CODE_Author VALUES
            (1, 'Yeivin, Israel', 'ייבין, ישראל', 0),
            (2, 'Gil, Moshe', 'גיל, משה', 0),
            (3, 'Mann, Jacob', 'מאן, יעקב', 0);
        INSERT INTO CODE_TitleAuthor VALUES
            (4631, 1, NULL, 0),
            (8008, 2, NULL, 1),
            (8008, 3, NULL, 0);
    """)


def test_read_book_names_skips_cancelled_authors_and_titles_without_a_name():
    conn = sqlite3.connect(":memory:")
    _seed_titles(conn)
    names = bn.read_book_names(conn)
    assert names[4631] == ("Yeivin, Babylonian Vocalization, vol. 1 (1985)",
                           'ייבין, הניקוד הבבלי, כרך א (תשמ"ה)')
    assert names[8008][0] == "Mann, Jews in Egypt, vol. 2 (1922)"
    assert names[3158] == ("Der Gaonaische Kommentar zur Ordnung Tohoroth (1915)",
                           "Der Gaonaische Kommentar zur Ordnung Tohoroth (1915)")
    assert 7000 not in names


def test_read_book_names_fails_loudly_without_the_author_tables():
    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE CODE_Title (TitleId INTEGER PRIMARY KEY, RunningTitleEng TEXT)")
    with pytest.raises(sqlite3.OperationalError):
        bn.read_book_names(conn)


# ---------------------------------------------------------------------------
# The export names the book
# ---------------------------------------------------------------------------


def _fist_with_one_book_record():
    from tests.test_export_fist_synthetic import _seed_fist_schema

    conn = sqlite3.connect(":memory:")
    _seed_fist_schema(conn)
    _seed_titles(conn)
    conn.executescript("""
        INSERT INTO dbo_Inventory VALUES (1);
        INSERT INTO dbo_InventoryAlma VALUES (1, '990053928670205171');
        INSERT INTO dbo_InventorySignature VALUES (1, 100), (1, 200), (1, 300);
        INSERT INTO dbo_Signature (SetSignatureId, SignatureId, Signature, SourceId, SubId) VALUES
            (100, 1000, 'L-G Bib. VII 37', 600, 4631),
            -- a catalogue whose id is also a book's: only the source tells them apart
            (200, 2000, 'L-G Bib. VII 37', 500, 4631),
            (300, 3000, 'L-G Bib. VII 37', 600, 999);
        INSERT INTO dbo_UnitCatalogRec (UnitCatalogRecId, SignatureId, Title) VALUES
            (10, 1000, 'from a book'), (20, 2000, 'from a catalogue'), (30, 3000, 'unknown book');
        INSERT INTO dbo_UnitFreeDescription VALUES (1000, 'free text from a book');
        INSERT INTO CODE_Catalog (CatalogId, CatAcronym) VALUES (4631, 'Davis II');
        INSERT INTO dbo_CodeSource (TeamCode, EngDesc, HebDesc) VALUES
            (600, 'Books', 'ספרים'), (500, 'Catalogs', 'קטלוגים');
    """)
    conn.commit()
    return conn


def test_the_export_names_the_book(tmp_path):
    from scripts import export_fist_enrichment as ef

    fist = _fist_with_one_book_record()
    target_conn = sqlite3.connect(tmp_path / "fjms_enrichment.db")
    ef.load_synthetic_manifest_into_temp_table(fist, None)
    ef.export_catalog(fist.cursor(), target_conn.cursor())
    ef.export_catalog_free_desc(fist.cursor(), target_conn.cursor())
    target_conn.commit()

    rows = dict(target_conn.execute(
        "SELECT UnitCatalogRecId, SourceName || ' | ' || SourceNameHeb FROM catalog"))
    assert rows[10] == ('Yeivin, Babylonian Vocalization, vol. 1 (1985) | '
                        'ייבין, הניקוד הבבלי, כרך א (תשמ"ה)')
    assert rows[20] == "Davis II Catalog | Davis II Catalog"
    assert rows[30] == "Books | ספרים"   # a TitleId FIST has no name for keeps the category
    fd = target_conn.execute("SELECT SourceName FROM catalog_free_desc").fetchall()
    assert fd == [("Yeivin, Babylonian Vocalization, vol. 1 (1985)",)]


# ---------------------------------------------------------------------------
# The fixer renames an existing file
# ---------------------------------------------------------------------------


def _sidecar(path, version="5.1.0"):
    conn = sqlite3.connect(path)
    conn.executescript(f"""
        CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
        INSERT INTO meta VALUES ('version', '{version}');
        CREATE TABLE catalog (AlmaId TEXT, UnitCatalogRecId INTEGER, SourceName TEXT,
                              SourceNameHeb TEXT);
        CREATE TABLE catalog_free_desc (AlmaId TEXT, SignatureId INTEGER, FreeDesc TEXT,
                                        SourceName TEXT, SourceNameHeb TEXT);
        INSERT INTO catalog VALUES
            ('990053928670205171', 10, 'Books', 'ספרים'),
            ('990053928670205171', 20, 'Davis II Catalog', 'Davis II Catalog'),
            ('990053928670205171', 30, 'Books', 'ספרים');
        INSERT INTO catalog_free_desc VALUES
            ('990053928670205171', 1000, 'x', 'Books', 'ספרים'),
            ('990053928670205171', 2000, 'y', 'Davis II Catalog', 'Davis II Catalog');
    """)
    conn.commit()
    conn.close()


def _fist_file(tmp_path):
    path = tmp_path / "FIST.db"
    disk = sqlite3.connect(path)
    _fist_with_one_book_record().backup(disk)
    disk.close()
    return path


def _rows(path):
    conn = sqlite3.connect(path)
    try:
        cat = dict(conn.execute("SELECT UnitCatalogRecId, SourceName FROM catalog"))
        fd = dict(conn.execute("SELECT SignatureId, SourceName FROM catalog_free_desc"))
        meta = dict(conn.execute("SELECT key, value FROM meta"))
        return cat, fd, meta
    finally:
        conn.close()


def test_the_fixer_renames_the_book_rows_and_stamps_5_1_1(tmp_path):
    from scripts import fix_fjms_source_names as fx

    db = tmp_path / "copy.db"
    _sidecar(db)
    assert fx.main(["--db", str(db), "--fist", str(_fist_file(tmp_path)), "--apply"]) == 0
    cat, fd, meta = _rows(db)
    assert cat == {10: "Yeivin, Babylonian Vocalization, vol. 1 (1985)",
                   20: "Davis II Catalog",
                   30: "Books"}   # FIST names no book 999: left as it was, and counted
    assert fd == {1000: "Yeivin, Babylonian Vocalization, vol. 1 (1985)", 2000: "Davis II Catalog"}
    assert meta["version"] == "5.1.1"
    assert meta.get("book_names_built_at")
    conn = sqlite3.connect(db)
    heb = conn.execute("SELECT SourceNameHeb FROM catalog WHERE UnitCatalogRecId = 10").fetchone()
    conn.close()
    assert heb == ('ייבין, הניקוד הבבלי, כרך א (תשמ"ה)',)


def test_a_books_row_whose_signature_is_not_a_book_is_left(tmp_path):
    from scripts import fix_fjms_source_names as fx

    db = tmp_path / "copy.db"
    _sidecar(db)
    conn = sqlite3.connect(db)
    conn.execute("UPDATE catalog SET SourceName = 'Books' WHERE UnitCatalogRecId = 20")
    conn.commit()
    conn.close()
    assert fx.main(["--db", str(db), "--fist", str(_fist_file(tmp_path)), "--apply"]) == 0
    assert _rows(db)[0][20] == "Books"   # its signature is source 500, a catalogue


def test_a_dry_run_changes_nothing(tmp_path):
    from scripts import fix_fjms_source_names as fx

    db = tmp_path / "copy.db"
    _sidecar(db)
    before = db.read_bytes()
    assert fx.main(["--db", str(db), "--fist", str(_fist_file(tmp_path))]) == 0
    assert db.read_bytes() == before


def test_the_fixer_is_idempotent(tmp_path):
    from scripts import fix_fjms_source_names as fx

    db = tmp_path / "copy.db"
    _sidecar(db)
    fist = str(_fist_file(tmp_path))
    assert fx.main(["--db", str(db), "--fist", fist, "--apply"]) == 0
    first = _rows(db)[:2]
    assert fx.main(["--db", str(db), "--fist", fist, "--apply"]) == 0
    assert _rows(db)[:2] == first
    assert _rows(db)[2]["version"] == "5.1.1"


@pytest.mark.parametrize("version", ["5.0.0", "4.2.0", "5.2.0"])
def test_the_fixer_refuses_a_file_that_is_not_5_1(tmp_path, version):
    from scripts import fix_fjms_source_names as fx

    db = tmp_path / "copy.db"
    _sidecar(db, version=version)
    before = db.read_bytes()
    assert fx.main(["--db", str(db), "--fist", str(_fist_file(tmp_path)), "--apply"]) == fx.EXIT_REFUSED
    assert db.read_bytes() == before


def test_the_fixer_refuses_when_fist_names_too_few_of_the_books(tmp_path):
    """A wrong or outdated FIST.db resolves almost nothing: the file must not become a 5.1.1
    that looks complete (Codex, PR #171)."""
    from scripts import fix_fjms_source_names as fx

    db = tmp_path / "copy.db"
    _sidecar(db)
    conn = sqlite3.connect(db)
    conn.executemany("INSERT INTO catalog VALUES ('990000000000000002', ?, 'Books', 'ספרים')",
                     [(900000 + i,) for i in range(fx.MAX_UNRESOLVED_ROWS + 1)])
    conn.commit()
    conn.close()
    before = db.read_bytes()
    fist = str(_fist_file(tmp_path))
    assert fx.main(["--db", str(db), "--fist", fist, "--apply"]) == fx.EXIT_REFUSED
    assert db.read_bytes() == before
    assert fx.main(["--db", str(db), "--fist", fist]) == fx.EXIT_REFUSED   # a dry run says so too


def test_a_few_books_fist_has_no_title_for_do_not_stop_it(tmp_path):
    """The real file keeps 5 such rows; a rerun on a 5.1.1 file has only those left."""
    from scripts import fix_fjms_source_names as fx

    db = tmp_path / "copy.db"
    _sidecar(db, version="5.1.1")
    conn = sqlite3.connect(db)
    conn.execute("DELETE FROM catalog WHERE UnitCatalogRecId = 10")
    conn.execute("DELETE FROM catalog_free_desc WHERE SignatureId = 1000")
    conn.commit()
    conn.close()
    assert fx.main(["--db", str(db), "--fist", str(_fist_file(tmp_path)), "--apply"]) == fx.EXIT_OK


def test_the_fixer_needs_both_files(tmp_path):
    from scripts import fix_fjms_source_names as fx

    db = tmp_path / "copy.db"
    _sidecar(db)
    assert fx.main(["--db", str(db), "--fist", str(tmp_path / "missing.db")]) == fx.EXIT_MISSING
    assert fx.main(["--db", str(tmp_path / "missing.db"),
                    "--fist", str(_fist_file(tmp_path))]) == fx.EXIT_MISSING
    assert not (tmp_path / "missing.db").exists()   # never created by a probe


# ---------------------------------------------------------------------------
# The Hebrew names of Cambridge's sources name Cambridge (owner, 2026-11-28)
# ---------------------------------------------------------------------------

DASH = "–"   # the en dash the sidecar's label holds
GRU = f"GRU {DASH} Cambridge"
CAMBRIDGE_LABELS = [
    # (SourceName, Hebrew as the sidecar has it, Hebrew as it should read)
    ("CUL Genizah Research Unit (10/2015) Catalog",
     "קטלוג יחידת המחקר לגניזה (10/2015)", "קטלוג יחידת המחקר לגניזה, קיימברידג' (10/2015)"),
    ("CUL Genizah Research Unit (2018) Catalog",
     "קטלוג יחידת המחקר לגניזה (2018)", "קטלוג יחידת המחקר לגניזה, קיימברידג' (2018)"),
    (GRU, f"יחידת הגניזה {DASH} קמברידג", f"יחידת הגניזה {DASH} קיימברידג'"),
]
UNTOUCHED = [
    ("CUL Genizah Research Unit Catalog", "קטלוג יחידת המחקר לגניזה, קיימברידג'"),
    ("Uri Ehrlich, as displayed in CUL website", "אורי ארליך, כפי שמופיע באתר הגניזה של קמברידג'"),
    # the old Hebrew under another source name is not this label
    ("Some Other Catalog", "קטלוג יחידת המחקר לגניזה (2018)"),
]


def _sidecar_with_cambridge_labels(path, version="5.1.0"):
    _sidecar(path, version=version)
    conn = sqlite3.connect(path)
    rows = [(sn, old) for sn, old, _ in CAMBRIDGE_LABELS] + UNTOUCHED
    for i, (sn, heb) in enumerate(rows):
        conn.execute("INSERT INTO catalog VALUES ('990000000000000001', ?, ?, ?)", (100 + i, sn, heb))
        conn.execute("INSERT INTO catalog_free_desc VALUES ('990000000000000001', ?, 'd', ?, ?)",
                     (5000 + i, sn, heb))
    conn.commit()
    conn.close()


def _hebrew_labels(path):
    conn = sqlite3.connect(path)
    try:
        return {t: sorted(conn.execute(f"SELECT DISTINCT SourceName, SourceNameHeb FROM {t}"))
                for t in ("catalog", "catalog_free_desc")}
    finally:
        conn.close()


def test_the_hebrew_names_of_cambridge_sources_name_cambridge(tmp_path):
    from scripts import fix_fjms_source_names as fx

    db = tmp_path / "copy.db"
    _sidecar_with_cambridge_labels(db)
    assert fx.main(["--db", str(db), "--fist", str(_fist_file(tmp_path)), "--apply"]) == 0
    for table, labels in _hebrew_labels(db).items():
        for sn, old, new in CAMBRIDGE_LABELS:
            assert (sn, new) in labels, (table, sn)
            assert (sn, old) not in labels, (table, sn)
        for sn, heb in UNTOUCHED:
            assert (sn, heb) in labels, (table, sn)


def test_the_corrected_hebrew_names_are_exact():
    from scripts import fix_fjms_source_names as fx

    assert fx.HEBREW_LABEL_FIXES == {(sn, old): new for sn, old, new in CAMBRIDGE_LABELS}
    for (_, _), new in fx.HEBREW_LABEL_FIXES.items():
        assert "׳" not in new and "'" in new   # the plain apostrophe the sidecar already uses


def test_the_hebrew_fixes_are_idempotent_and_dry_runs_change_nothing(tmp_path):
    from scripts import fix_fjms_source_names as fx

    db = tmp_path / "copy.db"
    _sidecar_with_cambridge_labels(db)
    fist = str(_fist_file(tmp_path))
    before = db.read_bytes()
    assert fx.main(["--db", str(db), "--fist", fist]) == 0
    assert db.read_bytes() == before
    assert fx.main(["--db", str(db), "--fist", fist, "--apply"]) == 0
    first = _hebrew_labels(db)
    assert fx.main(["--db", str(db), "--fist", fist, "--apply"]) == 0
    assert _hebrew_labels(db) == first


def test_a_file_with_only_hebrew_labels_to_fix_is_stamped_5_1_1(tmp_path):
    from scripts import fix_fjms_source_names as fx

    db = tmp_path / "copy.db"
    _sidecar_with_cambridge_labels(db, version="5.1.1")
    conn = sqlite3.connect(db)
    conn.execute("DELETE FROM catalog WHERE SourceName = 'Books'")
    conn.execute("DELETE FROM catalog_free_desc WHERE SourceName = 'Books'")
    conn.commit()
    conn.close()
    assert fx.main(["--db", str(db), "--fist", str(_fist_file(tmp_path)), "--apply"]) == 0
    labels = _hebrew_labels(db)["catalog"]
    assert (GRU, f"יחידת הגניזה {DASH} קיימברידג'") in labels
