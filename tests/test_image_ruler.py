# -*- coding: utf-8 -*-
"""The scale bar's and the measuring tool's sums (``shared/image_ruler.py``), and that the website's script
(``web/static/js/image_scale.js``) does the same ones."""
from __future__ import annotations

import pytest

from shared import image_ruler as ruler
from shared.image_scale import PhotoSize
from tests.js_calls import answers

SIZE = PhotoSize(200.0, 150.0)
WORDS = {"cm": "cm", "mm": "mm"}


def _script(*asked):
    return answers("image_scale.js", asked)


def test_the_width_an_image_covers():
    images = [(2000, 1500), (400, 300), (1500, 2000), (2000, 1520), (2000, 1540), (2000, 2000), (0, 5)]
    ours = [ruler.width_mm(SIZE, *image) for image in images]
    assert ours == [200.0, 200.0, 150.0, 200.0, None, None, None]
    assert ours == _script(*(("widthOf", [{"w": 200, "h": 150}, *image]) for image in images))
    assert ruler.width_mm(None, 2000, 1500) is None


def test_the_bar_is_the_longest_that_fits():
    cases = [(pixels, room, most) for pixels in (0.3, 1.0, 1.9, 2.21, 4.4, 11.0, 30.0, 110.0, 230.0, 700.0, 0.0)
             for room, most in ((220.0, 480.0), (120.0, 240.0))]
    ours = [ruler.bar_for(*case) for case in cases]
    theirs = _script(*(("barFor", case) for case in cases))
    assert ours == [None if one is None else (one["mm"], one["px"]) for one in theirs]
    assert ruler.bar_for(2.0, 220, 480) == (100, 200.0)
    assert ruler.bar_for(300.0, 220, 480) == (1, 300.0)
    assert ruler.bar_for(500.0, 220, 480) is None


def test_a_lines_length_and_angle():
    # an image 800 by 600 shown at one pixel to each, its middle in the middle of the frame
    view = {"x": 400, "y": 300, "w": 800, "h": 600, "a": 1, "b": 0, "c": 0, "d": 1}
    lines = [((0.1, 0.2), (0.6, 0.2)), ((0.1, 0.1), (0.4, 0.5)), ((0.9, 0.9), (0.2, 0.3)), ((0.5, 0.1), (0.5, 0.9))]
    for (a, b), theirs in zip(lines, _script(*(("lineOf", [view, line]) for line in lines))):
        ours = [(x, y * 600 / 800) for x, y in (a, b)]
        assert ruler.share(*ours) == pytest.approx(theirs["share"])
        assert ruler.angle(*ours) == pytest.approx(theirs["angle"])


def test_the_numbers_are_written_as_the_website_writes_them():
    lengths = [0.44, 4.0, 9.99, 9.995, 10, 10.5, 12.5, 82.45, 82.55, 123.456, 1000]
    assert [ruler.length_text(mm, "cm") for mm in lengths] == _script(*(("lengthText", [mm, WORDS]) for mm in lengths))
    assert [ruler.bar_text(mm, "cm", "mm") for mm in ruler.LENGTHS] == _script(*(("barText", [mm, WORDS]) for mm in ruler.LENGTHS))
    assert ruler.fixed(0.25, 1) == "0.3"           # where Python's own rounding would say 0.2


def test_a_typed_length():
    typed = ["5", " 2.5 ", "2,5", ".5", "0", "", "5 cm", "-3", "1,000,5", "5.", "1e3", "٣"]
    ours = [ruler.typed_mm(text) for text in typed]
    assert ours == [50, 25, 25, 5, None, None, None, None, None, None, None, None]
    assert ours == _script(*(("typedMm", [text]) for text in typed))


def test_the_gaps_between_lines_typed():
    typed = ["2", " 9 ", "10", "99", "1", "0", "", "100", "4.5", "-3", "4 lines", "\u0663"]
    ours = [ruler.typed_gaps(text) for text in typed]
    assert ours == [2, 9, 10, 99, 0, 0, 0, 0, 0, 0, 0, 0]
    assert ours == _script(*(("typedGaps", [text]) for text in typed))


def test_the_distance_between_the_lines():
    assert ruler.spacing_of(0.375, 200.0, 10) == 7.5
    assert ruler.spacing_of(0.3751, 200.0, 7) == pytest.approx(10.717, abs=0.001)       # not rounded here
    assert [ruler.spacing_of(*asked) for asked in ((0.375, 200.0, 0), (0.0, 200.0, 5), (0.005, 200.0, 2), (0.9, 200.0, 2))] == [None] * 4


def test_two_images_at_one_scale():
    leaf, scrap = (10.0, 0.4, 0.05, 5.0), (40.0, 0.3, 0.05, 5.0)
    asked = [([leaf, scrap], wanted) for wanted in (0, 4.0, 12.0, 70.0, 0.1, 1.0)] + [([scrap, leaf], 0), ([leaf, (40.0, 0.3, 0.2, 5.0)], 0)]
    ours = [ruler.together([ruler.Side(*side) for side in sides], wanted) for sides, wanted in asked]
    assert ours == [4.0, 4.0, 12.0, 50.0, 2.0, 2.0, 4.0, 8.0]
    names = ruler.Side._fields
    assert ours == _script(*(("together", [[dict(zip(names, side)) for side in sides], wanted]) for sides, wanted in asked))


@pytest.mark.parametrize("addresses", [
    ("https://iiif.nli.org.il/IIIFv21/FL123", "https://iiif.nli.org.il/IIIFv21/FL123/full/2000,/0/default.jpg",
     "https://iiif.nli.org.il/IIIFv21/FL123/full/400,/0/default.jpg",
     "https://rosetta.nli.org.il/delivery/DeliveryManagerServlet?dps_pid=FL123&dps_func=stream"),
    ("https://images.lib.cam.ac.uk/iiif/MS-TS-00001.jp2", "https://images.lib.cam.ac.uk/iiif/MS-TS-00001.jp2/full/2000,/0/default.jpg",
     "https://images.lib.cam.ac.uk/iiif/MS-TS-00001.jp2/full/!400,400/0/default.jpg"),
    ("https://example.org/MS_HEB_c_57_1a.jpg",),
])
def test_one_photograph_whatever_size_it_is_asked_for_in(addresses):
    assert len({ruler.photograph_of(address) for address in addresses}) == 1


def test_two_photographs_are_two():
    names = [ruler.photograph_of(address) for address in (
        "https://iiif.nli.org.il/IIIFv21/FL123", "https://iiif.nli.org.il/IIIFv21/FL1234",
        "https://images.lib.cam.ac.uk/iiif/MS-TS-00001.jp2", "https://images.lib.cam.ac.uk/iiif/MS-TS-00002.jp2",
        "https://images.lib.cam.ac.uk/iiif/FL123", "https://example.org/a.jpg", "https://example.org/b.jpg")]
    assert len(set(names)) == len(names)
    assert ruler.photograph_of("") == ruler.photograph_of(None) == ""


def _kept(at=()):
    there, times = {}, iter(at or range(1, 10_000))

    def write(all_of_them):
        there.clear()
        there.update(all_of_them)
    return ruler.KeptScales(lambda: there, write, lambda: next(times)), there


def test_a_scale_is_kept_for_its_photograph_and_its_proportions():
    kept, there = _kept()
    kept.set("a", 210.0, 0.75)
    assert (kept.get("a", 0.75), kept.get("a", 0.751), kept.get("a", 0.8), kept.get("b", 0.75)) == (210.0, 210.0, None, None)
    kept.set("a", 180.0, 0.75)
    assert kept.get("a", 0.75) == 180.0 and len(there) == 1
    kept.drop("a")
    kept.drop("never there")
    assert kept.get("a", 0.75) is None and not there


def test_the_oldest_scale_goes_first():
    kept, there = _kept()
    for n in range(ruler.MOST_KEPT + 2):
        kept.set(str(n), 100.0, 1.0)
    assert len(there) == ruler.MOST_KEPT and "0" not in there and "1" not in there and "2" in there


def test_settings_that_are_not_what_was_written():
    for bad in (None, [], {"a": None}, {"a": {}}, {"a": {"mm": "x", "aspect": 1}}, {"a": {"mm": 5}}):
        kept = ruler.KeptScales(lambda bad=bad: bad, lambda _all: None, lambda: 1.0)
        assert kept.get("a", 1.0) is None
