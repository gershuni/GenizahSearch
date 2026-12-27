# -*- coding: utf-8 -*-
"""Word positions: the text matching, the photograph-to-screen mapping and the sidecar's rules."""
import sqlite3
import struct

import pytest

from shared import word_positions as wp
from shared import word_positions_service as wps

RIGHT = ["ואמר רבי יוחנן משום רבי שמעון", "בן יוחאי כל המקיים את התורה", "מעוני סופו לקיימה מעושר וכל",
         "המבטל את התורה מעושר סופו", "לבטלה מעוני ומה ראו לומר כן"]
LEFT = ["אלה תולדות השמים והארץ בהבראם", "ביום עשות ארץ ושמים וכל שיח", "השדה טרם יהיה בארץ וכל עשב",
        "השדה טרם יצמח כי לא המטיר", "על הארץ ואדם אין לעבד האדמה"]
OTHER = ["קבלת מנחם הסוחר בפסטאט מאת", "אברהם דינרים שמונה ועשרים", "ונשאר עליו חוב קטן לשנה",
         "הבאה בעזרת צורנו וגואלנו", "כתבתי וחתמתי בחודש סיון"]


def box(x, y, w, h):
    return ((x, y), (x + w, y), (x + w, y + h), (x, y + h))


def reading(lines, origin="kraken", x0=100, drop=()):
    """A reading of *lines* laid out right to left, one 100-pixel band a line, ten pixels a letter."""
    text = "\n".join(lines)
    placed, words, at = [], [], 0
    for n, line in enumerate(lines):
        placed.append(wp.PlacedLine(at, at + len(line), box(x0, 100 * n, 400, 80)))
        inside = 0
        for word in line.split(" "):
            if (n, word) not in drop:
                words.append(wp.PlacedWord(at + inside, at + inside + len(word), n,
                                           box(x0 + 400 - 10 * (inside + len(word)), 100 * n, 10 * len(word), 80)))
            inside += len(word) + 1
        at += len(line) + 1
    return wp.Reading(origin, text, tuple(placed), tuple(words))


def places(text, marks):
    return {text[m.start:m.end]: (m.level, m.polygon) for m in marks}


# ------------------------------------------------------------------ text matching

def test_own_text_gets_its_own_places():
    r = reading(RIGHT)
    marks = wp.marks_for(r.text, r)
    assert len(marks) == len(r.words)
    assert [(m.start, m.end, m.polygon) for m in marks] == [(w.start, w.end, w.polygon) for w in r.words]


def test_another_versions_words_find_the_same_places():
    """Letters misread, pointed, bracketed: the same words, at other offsets."""
    r = reading(RIGHT)
    shown = "\n".join(["[וא]מר רַבִּי יוחנן משום רבי שמעון", "בן יוחי כל המקיים את התורה",
                       "מעוני סופו לקיימה מעושר וכל", "המבטל את התורה מעשר סופו", "לבטלה מעוני ומה ראו לומר כן"])
    marks = wp.marks_for(shown, r)
    at = places(shown, marks)
    own = {r.text[w.start:w.end]: w.polygon for w in r.words}
    assert at["רַבִּי"][0] == wp.WORD and at["יוחי"] == (wp.WORD, own["יוחאי"])
    assert at["מעשר"][1] == next(w.polygon for w in r.words if w.line == 3 and r.text[w.start:w.end] == "מעושר")
    assert all(shown[m.start:m.end].strip() == shown[m.start:m.end] for m in marks)


def test_columns_in_another_order_are_followed():
    """A two-page opening: the reading has the left page first, the shown text the right one."""
    left, right = reading(LEFT, x0=100), reading(RIGHT, x0=1000)
    shift, down = len(left.text) + 1, len(LEFT)
    both = wp.Reading("kraken", left.text + "\n" + right.text,
                      left.lines + tuple(wp.PlacedLine(p.start + shift, p.end + shift, p.polygon) for p in right.lines),
                      left.words + tuple(wp.PlacedWord(w.start + shift, w.end + shift, w.line + down, w.polygon)
                                         for w in right.words))
    shown = "\n".join(RIGHT + [""] + LEFT)
    marks = wp.marks_for(shown, both)
    half = shown.index(LEFT[0])
    assert len(marks) == len(both.words)
    assert all((m.polygon[0][0] >= 1000) == (m.start < half) for m in marks)


def test_a_word_without_a_partner_gets_its_line():
    r = reading(RIGHT, drop={(2, "לקיימה")})
    shown = r.text
    marks = wp.marks_for(shown + "\n", r)          # not the reading's own text: matched
    at = places(shown, marks)
    assert at["לקיימה"] == (wp.LINE, r.lines[2].polygon)
    assert at["סופו"][0] == wp.WORD


def test_a_line_without_a_partner_gets_nothing():
    r = reading(RIGHT)
    shown = r.text + "\n" + OTHER[0]
    marks = wp.marks_for(shown, r)
    assert marks and all(m.end <= len(r.text) for m in marks)


@pytest.mark.parametrize("wrong", [LEFT, OTHER])
def test_another_pages_text_gets_nothing(wrong):
    assert wp.marks_for("\n".join(wrong), reading(RIGHT)) == []


def test_one_shared_line_does_not_make_it_the_page():
    """A formula that both pages have: a quarter of the words agree, and that is not enough."""
    assert wp.marks_for("\n".join([RIGHT[0]] + LEFT[:3]), reading(RIGHT)) == []


def test_another_word_in_the_same_spot_gets_only_the_line():
    r = reading(RIGHT)
    shown = r.text.replace("לקיימה", "לחםשוה")
    at = places(shown, wp.marks_for(shown, r))
    assert at["לחםשוה"] == (wp.LINE, r.lines[2].polygon)


def test_one_line_broken_in_two_keeps_every_word():
    r = reading(RIGHT)
    first = RIGHT[0].split(" ")
    shown = "\n".join([" ".join(first[:3]), " ".join(first[3:])] + RIGHT[1:])
    marks = wp.marks_for(shown, r)
    assert sum(m.level == wp.WORD for m in marks) == len(r.words)
    assert all(m.polygon[0][1] == 0 for m in marks if m.end <= len(RIGHT[0]))


def test_a_space_read_differently_covers_both_words():
    r = reading(["גמריתך ואגעל בין ידיך"] + RIGHT)
    shown = "\n".join(["גמריתךואגעל בין ידיך"] + RIGHT)
    mark = wp.marks_for(shown, r)[0]
    assert shown[mark.start:mark.end] == "גמריתךואגעל"
    xs = [x for x, _ in mark.polygon]
    assert min(xs) == min(x for x, _ in r.words[1].polygon) and max(xs) == max(x for x, _ in r.words[0].polygon)


# ------------------------------------------------------------------ photograph to screen

@pytest.mark.parametrize("turn, corner", [(0, (0, 0)), (90, (1, 0)), (180, (1, 1)), (270, (0, 1))])
def test_the_photographs_first_corner_after_a_turn(turn, corner):
    fit = wp.Fit.same_photo(400, 300, turn)
    assert fit.point(0, 0) == pytest.approx(corner)
    assert fit.point(200, 150) == pytest.approx((0.5, 0.5))
    assert fit.aspect == pytest.approx(4 / 3 if turn % 180 == 0 else 3 / 4)


def test_a_crop_leaves_out_what_it_cut_off():
    crop = wp.Fit(1 / 200, 0, -0.5, 0, 1 / 200, 0, 1.0)      # x 100-300, y 0-200 of the photograph
    inside, outside = wp.Mark(0, 2, wp.WORD, box(150, 50, 20, 20)), wp.Mark(3, 5, wp.WORD, box(10, 50, 20, 20))
    kept = wp.on_image([inside, outside], crop)
    assert [(m.start, m.end) for m in kept] == [(0, 2)]
    assert kept[0].polygon[0] == pytest.approx((0.25, 0.25))


def test_proportions_tell_another_image():
    fit = wp.Fit.same_photo(4000, 3000)
    assert wp.aspect_agrees(fit.aspect, 1000, 750) and wp.aspect_agrees(fit.aspect, 400, 301)
    assert not wp.aspect_agrees(fit.aspect, 1000, 800) and not wp.aspect_agrees(fit.aspect, 750, 1000)
    assert not wp.aspect_agrees(fit.aspect, 0, 0)


PAGE_MARKS = [wp.Mark(i, i + 1, wp.WORD, box(x, y, 0.15, 0.05)) for i, (x, y) in enumerate(
    [(0.82, 0.09), (0.60, 0.09), (0.38, 0.09), (0.82, 0.19), (0.60, 0.19), (0.38, 0.19), (0.60, 0.29)])]


def picture(marks, width=400, height=300):
    """Grey paper with strokes where *marks* are."""
    grey = bytearray(b"\xc8" * (width * height))
    for m in marks:
        xs, ys = [x for x, _ in m.polygon], [y for _, y in m.polygon]
        for y in range(round(min(ys) * height), round(max(ys) * height)):
            for x in range(round(min(xs) * width), round(max(xs) * width)):
                if x % 3:
                    grey[y * width + x] = 60
    return bytes(grey), width, height


def test_an_image_upside_down_is_told_by_its_ink():
    turned = wp.turned_round(PAGE_MARKS)
    assert turned[0].polygon[0] == pytest.approx((0.18, 0.91)) and (turned[0].start, turned[0].level) == (0, wp.WORD)
    assert wp.standing(PAGE_MARKS, *picture(PAGE_MARKS)) == 1
    assert wp.standing(PAGE_MARKS, *picture(turned)) == -1
    assert wp.standing(turned, *picture(turned)) == 1


def test_what_the_ink_cannot_tell():
    turned = list(wp.turned_round(PAGE_MARKS))
    assert wp.standing(PAGE_MARKS, *picture(PAGE_MARKS[:4] + turned[:5])) == 0       # not clear: no places
    assert wp.standing(PAGE_MARKS[:4], *picture(turned)) == 1                       # too few words
    assert wp.standing([wp.Mark(m.start, m.end, wp.LINE, m.polygon) for m in PAGE_MARKS], *picture(turned)) == 1
    assert wp.standing(PAGE_MARKS, *picture([])) == 1                               # an empty image


def _cuts(turn=0):
    """A line of three words as a recogniser cuts them: uneven, and short at the right."""
    text = "\u05d0\u05d1\u05d2\u05d3 \u05d4\u05d5\u05d6 \u05d7\u05d8\u05d9\u05db"
    quads = [((700, 104), (702, 160), (880, 150), (880, 96)), ((420, 90), (420, 150), (560, 156), (560, 104)),
             ((100, 100), (98, 158), (300, 150), (300, 92))]
    move = {0: lambda x, y: (x, y), 90: lambda x, y: (2000 - y, x), 180: lambda x, y: (2000 - x, 2000 - y)}[turn]
    words = tuple(wp.PlacedWord(m, n, 0, tuple(move(*p) for p in q)) for (m, n), q in zip(((0, 4), (5, 8), (9, 13)), quads))
    return wp.Reading("kraken", text, (wp.PlacedLine(0, 13, ((0, 0), (1, 5), (9, 1))),), words), move


def test_a_lines_words_become_even_boxes():
    reading, _ = _cuts()
    out = wp.straightened(reading)
    boxes = [w.polygon for w in out.words]
    tall = [q[1][1] - q[0][1] for q in boxes]
    assert max(tall) - min(tall) < 1.5 and 50 < tall[0] < 70
    for q in boxes:     # upright ends, and a top along the bottom
        assert abs(q[0][0] - q[1][0]) < 4 and abs((q[3][1] - q[0][1]) - (q[2][1] - q[1][1])) < 0.01
    for w, q in zip(reading.words, boxes):      # moved out, more at the right
        left, right = w.polygon[0][0] - q[0][0], q[2][0] - w.polygon[2][0]
        assert 0 < left < right
    right_to_left = [(q[0][0], q[3][0]) for q in boxes]
    assert all(a[0] > b[1] for a, b in zip(right_to_left, right_to_left[1:])), "a box never reaches the next word"
    assert [(w.start, w.end, w.line) for w in out.words] == [(w.start, w.end, w.line) for w in reading.words]
    xs = [x for x, _ in out.lines[0].polygon]
    assert min(xs) == pytest.approx(min(q[0][0] for q in boxes), abs=4)
    assert max(xs) == pytest.approx(max(q[3][0] for q in boxes), abs=4)


@pytest.mark.parametrize("turn", (90, 180))
def test_a_turned_line_gets_the_same_boxes_turned(turn):
    upright = wp.straightened(_cuts()[0])
    turned, move = _cuts(turn)
    for w, v in zip(upright.words, wp.straightened(turned).words):
        assert [c for p in w.polygon for c in move(*p)] == pytest.approx([c for p in v.polygon for c in p], abs=0.01)


def test_a_line_with_another_shape_stays_as_it_is():
    reading, _ = _cuts()
    odd = wp.replace(reading, words=reading.words[:2] + (wp.replace(reading.words[2], polygon=((0, 0), (5, 9), (9, 0))),))
    assert wp.straightened(odd) == odd
    empty = wp.Reading("kraken", "", (), ())
    assert wp.straightened(empty) == empty
    flat = wp.replace(reading, words=tuple(wp.replace(w, polygon=((5, 5),) * 4) for w in reading.words))
    assert wp.straightened(flat) == flat


def test_columns_are_counted_as_the_browser_counts():
    text = "א\U0001E900ב גד\nהו ז"
    marks = [wp.Mark(0, 3, wp.WORD, box(0, 0, 1, 1)), wp.Mark(4, 9, wp.LINE, box(0, 0, 1, 1))]
    rows = [(row, a, b) for row, a, b, _ in wp.utf16_columns(text, marks)]
    assert rows == [(0, 0, 4), (0, 5, 7), (1, 0, 2)]


# ------------------------------------------------------------------ the sidecar

def sidecar(path, readings, fits, schema=wps.SCHEMA_VERSION):
    con = sqlite3.connect(path)
    con.executescript("""
        CREATE TABLE meta(key TEXT PRIMARY KEY, value TEXT);
        CREATE TABLE page(id INTEGER PRIMARY KEY, sys_id TEXT, ie INTEGER, p_num INTEGER, UNIQUE(sys_id, ie, p_num));
        CREATE TABLE photo(id INTEGER PRIMARY KEY, width INTEGER, height INTEGER);
        CREATE TABLE fit(page INTEGER, photo INTEGER, provider TEXT, a, b, c, d, e, f, aspect,
                         PRIMARY KEY(page, photo, provider));
        CREATE TABLE reading(id INTEGER PRIMARY KEY, photo INTEGER, origin TEXT, layer TEXT, text_hash TEXT, body BLOB);
        INSERT INTO page VALUES(1, '990000000010205171', 77, 3);
        INSERT INTO photo VALUES(1, 2000, 1000);""")
    con.execute("INSERT INTO meta VALUES('schema_version', ?)", (schema,))
    for provider, f in fits.items():
        con.execute("INSERT INTO fit VALUES(1, 1, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (provider, f.a, f.b, f.c, f.d, f.e, f.f, f.aspect))
    for r, key in readings:
        con.execute("INSERT INTO reading(photo, origin, text_hash, body) VALUES(1, ?, ?, ?)",
                    (r.origin, key, wps.pack_reading(r)))
    con.commit()
    con.close()
    return str(path)


@pytest.fixture
def served(tmp_path, monkeypatch):
    monkeypatch.setenv(wps.ENV_ENABLED, "1")
    opened = []

    def make(readings, fits, **kw):
        service = wps.WordPositionsService(sidecar(tmp_path / "p.db", readings, fits, **kw))
        opened.append(service)
        return service
    yield make
    for service in opened:
        service.close()


PAGE = ("990000000010205171", "IE77", 3)


def test_the_pages_of_a_manuscript(served, tmp_path):
    service = served([(reading(RIGHT), "")], {"nli": wp.Fit.same_photo(2000, 1000)})
    assert service.page_numbers(PAGE[0], 5) == [3] and service.page_numbers("990000000020205171", 5) == []
    with sqlite3.connect(tmp_path / "p.db") as con:
        con.executemany("INSERT INTO page(sys_id, ie, p_num) VALUES(?, 77, ?)", [(PAGE[0], 2), (PAGE[0], 1)])
    con.close()
    assert service.page_numbers(PAGE[0], 2) == [1, 2]
    with sqlite3.connect(tmp_path / "p.db") as con:
        con.execute("INSERT INTO page(sys_id, ie, p_num) VALUES(?, 78, 1)", (PAGE[0],))
    con.close()
    assert service.page_numbers(PAGE[0], 5) == [], "two series: a page number does not say which"


def test_the_shown_image_must_have_a_fit(served):
    r = reading(RIGHT)
    service = served([(r, "")], {"nli": wp.Fit.same_photo(2000, 1000)})
    (overlay,) = service.overlays(*PAGE, r.text)
    assert (overlay.provider, overlay.origin, overlay.aspect) == ("nli", "kraken", 2.0)
    assert len(overlay.marks) == len(r.words)
    assert service.overlays(PAGE[0], "IE78", 3, r.text) == [] and service.overlays(PAGE[0], "IE77", 4, r.text) == []


def test_an_editions_places_go_to_its_own_text_only(served):
    r = reading(RIGHT)
    edition = wp.Reading("fgp", None, r.lines, r.words)
    service = served([(edition, wps.text_hash(r.text))], {"nli": wp.Fit.same_photo(2000, 1000)})
    assert service.overlays(*PAGE, r.text)[0].origin == "fgp"
    assert service.overlays(*PAGE, r.text + " ") == []


def test_an_editions_own_places_come_before_the_automatic_reading(served):
    r = reading(RIGHT)
    edition = wp.Reading("fgp", None, r.lines, r.words)
    service = served([(r, ""), (edition, wps.text_hash(r.text))], {"nli": wp.Fit.same_photo(2000, 1000)})
    assert [o.origin for o in service.overlays(*PAGE, r.text)] == ["fgp"]
    assert [o.origin for o in service.overlays(*PAGE, r.text + "\n" + OTHER[0])] == ["kraken"]


def test_an_editions_two_columns_are_one_page(served):
    a, b = reading(RIGHT), reading(LEFT)
    text, shift = a.text + "\n" + b.text, len(a.text) + 1
    first = wp.Reading("fgp", None, a.lines, a.words)
    second = wp.Reading("fgp", None, tuple(wp.PlacedLine(p.start + shift, p.end + shift, p.polygon) for p in b.lines),
                        tuple(wp.PlacedWord(w.start + shift, w.end + shift, w.line, w.polygon) for w in b.words))
    key = wps.text_hash(text)
    (overlay,) = served([(first, key), (second, key)], {"nli": wp.Fit.same_photo(2000, 1000)}).overlays(*PAGE, text)
    assert len(overlay.marks) == len(a.words) + len(b.words)


def test_a_pages_lines_are_measured_on_each_image(served):
    """In shares of the shown image's width, from the automatic reading, whatever text is on the page."""
    r = reading(RIGHT)
    crop = wp.Fit(1 / 1000, 0, -0.1, 0, 1 / 500, 0, 2.0)            # 1000 by 500 pixels of the photograph
    service = served([(r, ""), (wp.Reading("fgp", None, r.lines[:2], ()), "x")],
                     {"cambridge": crop, "nli": wp.Fit.same_photo(2000, 1000)})
    cut, whole = service.lines(*PAGE)
    assert (cut.provider, cut.aspect, whole.provider, whole.aspect) == ("cambridge", 2.0, "nli", 2.0)
    assert [len(one.page.lines) for one in (cut, whole)] == [5, 5]
    assert whole.page.lines[0].length == pytest.approx(400 / 2000)
    assert cut.page.lines[0].length == pytest.approx(400 / 1000)
    assert (whole.page.blocks[0].spacing, cut.page.blocks[0].spacing) == (pytest.approx(0.05), pytest.approx(0.1))
    assert whole.page.lines[1].middle[0] == (pytest.approx(0.05), pytest.approx(140 / 2000))
    assert service.lines(PAGE[0], "IE78", 3) == []
    readings = service.readings(*PAGE)
    assert [(provider, fit.aspect, got.origin, got.text) for provider, fit, got in readings] == \
        [("cambridge", 2.0, "kraken", r.text), ("nli", 2.0, "kraken", r.text)]
    assert readings[0][1] == crop and len(readings[0][2].words) == len(r.words)
    assert service.readings(PAGE[0], "IE78", 3) == []


def test_an_editions_words_with_their_text(served):
    """Its columns as one, a word in pieces whole, the corners in a recogniser's order; for the texts given."""
    a, b = reading(RIGHT), reading(LEFT)
    text, shift = a.text + "\n" + b.text, len(a.text) + 1

    def down_first(w):
        p = w.polygon                       # from the top left round it, as an edition's
        return wp.PlacedWord(w.start, w.end, w.line, (p[0], p[3], p[2], p[1]))
    whole = a.words[0]
    (x0, y0), _, (x1, y1), _ = whole.polygon
    half = (x0 + x1) / 2
    pieces = [wp.PlacedWord(whole.start, whole.start + 1, whole.line, ((half, y0), (x1, y0), (x1, y1), (half, y1))),
              wp.PlacedWord(whole.start + 1, whole.end, whole.line, ((x0, y0), (half, y0), (half, y1), (x0, y1)))]
    first = wp.Reading("fgp", None, a.lines, (*pieces, *a.words[1:]))
    second = wp.Reading("fgp", None, b.lines, tuple(wp.PlacedWord(w.start + shift, w.end + shift, w.line, w.polygon) for w in b.words))
    service = served([(first, wps.text_hash(text)), (second, wps.text_hash(text))], {"nli": wp.Fit.same_photo(2000, 1000)})
    [(provider, fit, got)] = service.editions(*PAGE, ["another text", "", text])
    assert (provider, fit.aspect, got.text, len(got.lines)) == ("nli", 2.0, text, len(a.lines) + len(b.lines))
    assert got.words[:len(a.words)] == tuple(map(down_first, a.words))
    assert [text[w.start:w.end] for w in got.words[len(a.words):]] == [b.text[w.start:w.end] for w in b.words]
    assert {w.line for w in got.words[len(a.words):]} == {w.line + len(a.lines) for w in b.words}
    assert service.editions(*PAGE, ["another text"]) == [] == service.editions(PAGE[0], "IE78", 3, [text])


def test_a_second_automatic_reading_does_not_add_lines(served):
    """Two models' readings of one photograph are of the same writing: the first counts, as for the words shown."""
    service = served([(reading(RIGHT), ""), (reading(OTHER), "")], {"nli": wp.Fit.same_photo(2000, 1000)})
    (one,) = service.lines(*PAGE)
    assert len(one.page.lines) == len(RIGHT)
    assert [got.text for _provider, _fit, got in service.readings(*PAGE)] == [reading(RIGHT).text]


def test_the_editors_lines_are_not_measured(served):
    """They run on where the paper is torn away."""
    r = reading(RIGHT)
    service = served([(wp.Reading("fgp", r.text, r.lines, r.words), "x")], {"nli": wp.Fit.same_photo(2000, 1000)})
    assert service.lines(*PAGE) == []


def test_off_or_refused_serves_nothing(served, monkeypatch, tmp_path):
    r = reading(RIGHT)
    service = served([(r, "")], {"nli": wp.Fit.same_photo(2000, 1000)})
    monkeypatch.setenv(wps.ENV_ENABLED, "0")
    assert service.is_ready() and not service.is_available() and service.overlays(*PAGE, r.text) == []
    assert service.lines(*PAGE) == service.readings(*PAGE) == []
    monkeypatch.setenv(wps.ENV_ENABLED, "1")
    service.close()
    (tmp_path / "p.db").unlink()
    older = served([(r, "")], {"nli": wp.Fit.same_photo(2000, 1000)}, schema="1")
    assert not older.is_available() and "schema" in older.unavailable_reason
    missing = wps.WordPositionsService(str(tmp_path / "none.db"))
    assert not missing.is_available() and not (tmp_path / "none.db").exists()


def test_packing_keeps_offsets_and_places():
    r = reading(RIGHT)
    assert wps.unpack_reading("kraken", wps.pack_reading(r)) == r


def test_packing_keeps_the_unusual():
    """Points and letters beyond the plain ones in the text, a line without a place or a word, words
    out of order, places of other shapes, a place left of the last one, and a page without words."""
    lines = (wp.PlacedLine(0, 6, None), wp.PlacedLine(7, 7, ((9, 9), (4000, 9), (4000, 90))), wp.PlacedLine(8, 11, box(0, 0, 9, 9)))
    words = (wp.PlacedWord(8, 11, 2, ((4096, 0), (0, 4096), (12, 3))), wp.PlacedWord(0, 6, 0, box(-3, 5, 40, 12)))
    for r in (wp.Reading("fgp", 'שָׁל"\U0001E900\n\nאב\\', lines, words), wp.Reading("fgp", None, lines, words), wp.Reading("fgp", "", (), ())):
        assert wps.unpack_reading("fgp", wps.pack_reading(r)) == r


def test_a_place_too_large_to_pack_raises():
    with pytest.raises(struct.error):
        wps.pack_reading(wp.Reading("fgp", None, (), (wp.PlacedWord(0, 1, 0, ((0, 0), (40000, 0), (0, 9))),)))
