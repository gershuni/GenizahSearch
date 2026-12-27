# -*- coding: utf-8 -*-
"""The desktop Joins Lab's three ways to look for the other piece (desktop/joins_find.py): which one opens, which
form or which line stands under them, and what is asked when Find is pressed."""
from __future__ import annotations

import sys

import pytest

pytest.importorskip("PyQt6.QtWidgets")
from PyQt6.QtWidgets import QApplication  # noqa: E402

from joins_lab_desktop import english  # noqa: E402

_app = QApplication.instance() or QApplication(sys.argv)
pytestmark = pytest.mark.gui   # imports PyQt6: gui bucket only


@pytest.fixture
def find(monkeypatch):
    from desktop.joins_find import FindPanel
    english(monkeypatch)
    panel = FindPanel(lambda _page, _done: None)
    panel.asked, panel.stops = [], []
    panel.find.connect(panel.asked.append)
    panel.stop.connect(lambda: panel.stops.append(1))
    return panel


def _on_show(find):
    """Which of the three places under the ways is on show."""
    return [name for name in ("fill_form", "text_page", "strip") if not getattr(find, name).isHidden()]


@pytest.mark.parametrize("count, ready, said", [
    (None, True, "Suggestions"), (0, True, "No suggestions for this fragment"), (1, True, "1 suggestion"),
    (1200, True, "1,200 suggestions"), (5, False, "Not available now")])
def test_what_the_first_way_says_of_the_look_alikes(count, ready, said):
    from desktop.joins_find import alike_line
    from genizah_core import CURRENT_LANG
    if CURRENT_LANG == "en":
        assert alike_line(count, ready) == said


def test_the_way_that_opens_is_the_look_alikes_when_there_are_any(find):
    find.set_alike(12)
    assert find.way == "look" and find.ways["look"].isChecked() and _on_show(find) == []
    find.set_alike(0)
    assert find.way == "fill" and _on_show(find) == ["fill_form"] and not find.ways["look"].isEnabled()


def test_a_way_the_reader_took_stays_until_another_fragment(find):
    find.choose("text")
    find.set_alike(12)
    assert find.way == "text" and _on_show(find) == ["text_page"]
    find.new_fragment()
    find.set_alike(12)
    assert find.way == "look"


def test_the_look_alikes_cannot_be_taken_where_there_are_none(find):
    find.set_alike(0)
    find.choose("look")
    assert find.way == "fill"


def test_only_the_look_alikes_is_offered_beside_the_words_of_a_fragment_that_has_some(find):
    find.set_alike(0)
    find.choose("text")
    assert find.alike_only.isHidden()
    find.set_alike(12)
    for way in ("text", "fill"):
        find.choose(way)
        assert not find.alike_only.isHidden() and find.alike_only.text() == "Only visual similarity suggestions (12)"
    find.show_running("fill")
    assert find.alike_only.isHidden()                               # the results have it now
    find.choose("look")
    assert find.alike_only.isHidden()


def test_find_with_nothing_typed_says_what_is_missing(find):
    find.choose("text")
    find.text_find.click()
    assert find.asked == [] and find.message.text() == "Write a word or a phrase to look for" and not find.message.isHidden()
    find.search_form.simple.box.setText("אבג")
    assert find.message.isHidden()                                  # what is typed answers it


def test_after_a_search_one_line_stands_in_the_forms_place(find):
    find.choose("text")
    find.search_form.simple.box.setText("אבג")
    find.text_find.click()
    [ask] = find.asked
    assert ask.query == "אבג" and ask.way != "fill"
    find.show_running("text")
    assert _on_show(find) == ["strip"] and "אבג" in find.said.text()
    assert not find.stop_button.isHidden() and find.edit.isHidden() and find.clear_button.isHidden()
    find.stop_button.click()
    assert find.stops == [1]
    find.show_done("text", 1234)
    assert find.stop_button.isHidden() and find.progress.isHidden() and not find.edit.isHidden()

    find.edit.click()                                               # "Change the search"
    assert _on_show(find) == ["text_page"] and find.search_form.simple.box.text() == "אבג"
    assert find.text_back.text() == "Back to results (1,234)" and not find.text_back.isHidden()
    find.text_back.click()
    assert _on_show(find) == ["strip"]
    find.clear_button.click()                                               # "Clear search"
    assert _on_show(find) == ["text_page"] and find.search_form.is_empty() and find.text_back.isHidden()


def test_enter_in_the_box_is_find(find):
    find.choose("text")
    find.search_form.simple.box.setText("אבג")
    find.search_form.simple.box.returnPressed.emit()
    assert [ask.query for ask in find.asked] == ["אבג"]


def test_the_other_ways_stay_usable_while_one_is_searched(find):
    find.set_alike(3)
    find.choose("text")
    find.search_form.simple.box.setText("אבג")
    find.show_running("text")
    find.choose("fill")
    assert _on_show(find) == ["fill_form"] and find.running()
    find.choose("text")
    assert _on_show(find) == ["strip"] and not find.stop_button.isHidden()


def test_a_way_is_kept_only_when_the_reader_took_it(find, monkeypatch):
    from desktop.joins_find import FindPanel
    find.set_alike(3)
    assert find.to_state()["way"] == ""
    find.choose("text")
    kept = find.to_state()
    again = FindPanel(lambda _page, _done: None)
    again.from_state(kept)
    again.set_alike(3)
    assert again.way == "text"
    for broken in (None, [], {"way": "sideways", "fill": 7}):
        FindPanel(lambda _page, _done: None).from_state(broken)


@pytest.mark.parametrize("lang", ["en", "he"])
def test_a_narrow_button_says_its_short_name_and_a_screen_reader_the_whole(monkeypatch, lang):
    from desktop.joins_find import FindPanel
    english(monkeypatch, lang)
    panel = FindPanel(lambda _page, _done: None)
    for button in panel.ways.values():
        assert button.accessibleName() == button.text() and button.accessibleDescription() == button.said()
        if button.fontMetrics().averageCharWidth() < 10:    # the offscreen platform may have no font, only wide boxes
            assert button.minimumSizeHint().width() <= 210
        for width in (button.minimumSizeHint().width(), 420):
            button.resize(width, button.sizeHint().height())
            assert not button.grab().isNull()
