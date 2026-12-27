# -*- coding: utf-8 -*-
"""The desktop's Fragment Puzzle at true size (``desktop/puzzle_true_size.py``): the real window, drawn hidden, its
images delivered by hand and its fragments dragged with the mouse."""
from __future__ import annotations

import pytest

pytest.importorskip("PyQt6")

import puzzle_window_harness as pwh  # noqa: E402
from PyQt6.QtCore import QEvent, QPoint, QPointF, Qt  # noqa: E402
from PyQt6.QtGui import QMouseEvent, QWheelEvent  # noqa: E402
from PyQt6.QtTest import QTest  # noqa: E402

import desktop.puzzle as puzzle  # noqa: E402
import desktop.puzzle_true_size as true_size  # noqa: E402
from shared.image_scale import PhotoSize  # noqa: E402
from shared.puzzle_model import PuzzleDocument, PuzzleFragment, count_on  # noqa: E402

pytestmark = pytest.mark.gui

# manuscript -> its pages' photographs, (width, height) in millimetres; None: not measured.
# An image is 400 pixels wide here, so the first is 0.5 mm to a pixel.
PHOTOS = {
    "990001": [(200, 150), (240, 180)],
    "990002": [(200, 250), (200, 250)],
    "990003": [None, None],
    "990004": [(400, 300)],
}


def folios(sys_id):
    return [{"fl_id": f"{sys_id}0{n}", "label": f"{n // 2 + 1}{'rv'[n % 2]}", "url": ""}
            for n in range(len(PHOTOS[sys_id]))]


def picture(sys_id, page=0, wide=400):
    w, h = PHOTOS[sys_id][page] or (4, 5)
    return pwh.png_bytes(wide, round(wide * h / w))


def fragment(sys_id, page=0, **more):
    one = folios(sys_id)[page]
    return PuzzleFragment(sys_id=sys_id, folio_label=one["label"], fl_id=one["fl_id"], shelfmark=f"T-S {sys_id}", **more)


@pytest.fixture()
def asked():
    return []


@pytest.fixture()
def env(tmp_path, monkeypatch, asked):
    def photo_size(sys_id, place, count):
        asked.append((sys_id, place, count))
        size = PHOTOS[sys_id][place]
        return PhotoSize(*size) if size else None

    monkeypatch.setenv("IMAGE_SCALE_ENABLED", "1")
    monkeypatch.setattr(true_size, "photo_size", photo_size)
    monkeypatch.setattr("genizah_core.get_volumes_for_sys_id", lambda sys_id: [])
    env = pwh.PuzzleEnv.create(tmp_path, monkeypatch)
    env.win.resize(1200, 800)
    yield env
    env.close()
    env.win.photographs.stop()


def wait(env):
    """Until every answer is in, and what is said over the canvas is drawn."""
    for _ in range(200):
        pwh.pump(5)
        if not env.win.photographs._asked:
            break
    pwh.pump(5)
    pwh.pump(5)


def add(env, sys_id, wide=400):
    """As the toolbar adds a manuscript: its list of images comes, then its first image."""
    win = env.win
    win._start_meta_resolve(sys_id, f"T-S {sys_id}")
    pwh.FakeMetaLoader.made[-1].meta_ready.emit(sys_id, f"T-S {sys_id}", folios(sys_id))
    wait(env)
    for loader in pwh.take_started():
        loader.deliver(picture(sys_id, 0, wide))
    wait(env)
    return win._fragment_items[(sys_id, "1r")]


def open_saved(env, fragments, same=False, title="saved"):
    doc_id = env.svc.save_document(PuzzleDocument(title=title, fragments=fragments, same_scale=same))
    env.win._load_document(doc_id)
    for loader, frag in zip(pwh.take_started(), fragments):
        loader.deliver(picture(frag.sys_id))
    for loader in list(pwh.FakeMetaLoader.made):
        if loader.sys_id in PHOTOS:
            loader.meta_ready.emit(loader.sys_id, "", folios(loader.sys_id))
    wait(env)
    return doc_id


def per_mm(item):
    """The canvas pixels to a millimetre of the photograph it shows, worked out here from what is on the canvas."""
    label = item.puzzle_frag.folio_label
    page = [one["label"] for one in folios(item.puzzle_frag.sys_id)].index(label)
    return item.scale() * item.whole_pixmap().width() / PHOTOS[item.puzzle_frag.sys_id][page][0]


def tags(env):
    layer = env.win.true_size._layer
    return {item.puzzle_frag.sys_id: tag.kind for item, tag in layer.tags.items() if tag.panel.isVisible()}


def line(env):
    layer = env.win.true_size._layer
    return layer.text.text() if layer.line.isVisible() else None


def at_view(env, point):
    return env.win.canvas_view.viewportTransform().map(QPointF(point)).toPoint()


def drag(env, start, end, steps=6):
    """A real drag on the canvas, from one of its points to another."""
    port = env.win.canvas_view.viewport()

    def send(kind, at, buttons):
        event = QMouseEvent(kind, QPointF(at), QPointF(port.mapToGlobal(at)), Qt.MouseButton.LeftButton if
                            kind != QEvent.Type.MouseMove else Qt.MouseButton.NoButton, buttons, Qt.KeyboardModifier.NoModifier)
        pwh.APP.sendEvent(port, event)
    send(QEvent.Type.MouseButtonPress, start, Qt.MouseButton.LeftButton)
    for n in range(1, steps + 1):
        send(QEvent.Type.MouseMove, start + (end - start) * n / steps, Qt.MouseButton.LeftButton)
    send(QEvent.Type.MouseButtonRelease, end, Qt.MouseButton.NoButton)
    pwh.pump(5)
    pwh.pump(5)


def drag_right_edge(env, item, by):
    env.select_only(item)
    box = item._pixmap_rect()
    start = at_view(env, item.mapToScene(QPointF(box.right() - 3, box.center().y())))
    drag(env, start, start + QPoint(by, 0))


# ---- they come in at one scale ----

def test_the_first_sets_the_scale_and_the_next_come_in_at_it(env, asked):
    first, second = add(env, "990001"), add(env, "990002", wide=300)
    assert first.scale() == 1.0 and per_mm(first) == pytest.approx(2.0)
    assert per_mm(second) == pytest.approx(2.0) and second.scale() == pytest.approx(4 / 3)
    assert asked == [("990001", 0, 2), ("990002", 0, 2)]
    assert tags(env) == {} and line(env) is None


def test_a_large_one_covers_none_and_the_canvas_is_zoomed_out_to_show_it(env):
    env.win._next_x = 50.0
    env.win._SLOT_WIDTH = 450
    first, large, third = add(env, "990001"), add(env, "990004"), add(env, "990002")
    assert large.scale() == 2.0
    boxes = [one.shown_rect() for one in (first, large, third)]
    assert boxes[0].right() + 50 <= boxes[1].left() and boxes[1].right() + 50 <= boxes[2].left()
    assert {round(box.top()) for box in boxes} == {50}
    assert all(env.win.true_size._is_in_view(one) for one in (first, large, third))


def test_one_whose_size_comes_later_grows_without_covering_the_next(env, monkeypatch):
    env.win._SLOT_WIDTH = 450
    add(env, "990001")
    real = env.win.photographs.ask
    monkeypatch.setattr(env.win.photographs, "ask", lambda *a, **k: None)
    large, third = add(env, "990004"), add(env, "990002")
    assert (large.scale(), third.scale()) == (1.0, 1.0)
    monkeypatch.setattr(env.win.photographs, "ask", real)
    env.win.true_size.lists_came()
    wait(env)
    assert large.scale() == 2.0 and third.shown_rect().left() >= large.shown_rect().right() + 50
    assert env.win.true_size._is_in_view(large)


def test_one_the_reader_moved_is_sized_where_it_stands(env, monkeypatch):
    add(env, "990001")
    real = env.win.photographs.ask
    monkeypatch.setattr(env.win.photographs, "ask", lambda *a, **k: None)
    late = add(env, "990004")
    late.setPos(700, 333)
    middle = late.centre()
    monkeypatch.setattr(env.win.photographs, "ask", real)
    env.win.true_size.lists_came()
    wait(env)
    assert late.scale() == 2.0 and (late.centre() - middle).manhattanLength() < 1e-6


def test_an_answer_for_another_page_is_nobodys(env, monkeypatch):
    first, second = add(env, "990001"), add(env, "990002")
    env.select_only(second)
    before = second.scale()
    env.win.photographs._take("size", true_size.Photo("990002", "99000200", "", -1), PhotoSize(10, 12.5), True)
    env.win.photographs._take("size", true_size.Photo("990009", "1", "", -1), PhotoSize(10, 12.5), True)
    wait(env)
    assert second.scale() == before and first.scale() == 1.0


def test_an_image_of_other_proportions_is_not_the_photograph(env):
    add(env, "990001")
    win = env.win
    win._start_meta_resolve("990002", "T-S 2")
    pwh.FakeMetaLoader.made[-1].meta_ready.emit("990002", "T-S 2", folios("990002"))
    pwh.take_started()[-1].deliver(pwh.png_bytes(400, 400))
    wait(env)
    assert win._fragment_items[("990002", "1r")].scale() == 1.0
    assert tags(env) == {"990002": "unknown"}


# ---- the size follows the image ----

def test_another_page_and_the_other_side_keep_the_scale_and_the_middle(env):
    first = add(env, "990001")
    env.select_only(first)
    middle = first.centre()
    env.win._navigate_folio(1)
    for loader in pwh.take_started():
        loader.deliver(picture("990001", 1, 500))
    wait(env)
    assert first.puzzle_frag.folio_label == "1v"
    assert per_mm(first) == pytest.approx(2.0) and first.scale() == pytest.approx(0.96)
    assert (first.centre() - middle).manhattanLength() < 1e-6
    env.win._flip_recto_verso()
    for loader in pwh.take_started():
        loader.deliver(picture("990001", 0))
    wait(env)
    assert first.scale() == pytest.approx(1.0)


def test_a_crop_leaves_the_size_and_the_place_of_what_remains(env):
    add(env, "990001")
    item = add(env, "990002")
    item.setRotation(30)
    item.flip_horizontal()
    scale, spot = item.scale(), item.mapToScene(QPointF(200, 200))
    env.select_only(item)
    env.win._crop_edge("left")
    env.win._crop_edge("right", 40)
    env.win._crop_edge("top", 30)
    assert item.scale() == scale and item.whole_pixmap().width() == 400
    assert (item.mapToScene(QPointF(180, 170)) - spot).manhattanLength() < 1e-6
    wait(env)
    assert tags(env) == {}
    env.win._revert_crop()
    assert (item.mapToScene(QPointF(200, 200)) - spot).manhattanLength() < 1e-6


def test_the_background_taken_away_leaves_a_library_image_its_address(env):
    images = [{"fl_id": "", "label": "1", "image_url": "https://library/1", "page_index": 0, "external_provider": "manchester"},
              {"fl_id": "", "label": "2", "image_url": "https://library/2", "page_index": 1, "external_provider": "manchester"},
              {"fl_id": "", "label": "3", "image_url": "https://library/3", "page_index": 2, "external_provider": "manchester"}]
    win = env.win
    win._on_meta_resolved(win._canvas_gen, "990003", "B 1", images)
    pwh.finish_loads()
    env.select_only(env.item("990003", "1"))
    win._navigate_folio(1)
    pwh.finish_loads()
    win._navigate_folio(1)
    assert [one.image_url for one in pwh.take_started()] == ["https://library/3"]
    win._on_threshold_changed()
    assert [one.image_url for one in pwh.take_started()] == ["https://library/3"]


# ---- the switch ----

def test_a_new_puzzle_starts_with_the_switch_on_and_it_is_beside_the_scale(env):
    button = env.win.btn_same_scale
    assert button.isChecked() and button.isVisible() and button.toolTip() and env.win.true_size.same


def test_on_one_dragged_by_its_edge_takes_the_others_with_it(env):
    first, second = add(env, "990001"), add(env, "990002")
    second.setRotation(20)
    held, other = first.centre(), second.centre()
    drag_right_edge(env, first, 60)
    by = first.scale()
    assert by > 1.2 and second.scale() == pytest.approx(by) and per_mm(first) == pytest.approx(per_mm(second))
    assert (first.centre() - held).manhattanLength() < 1e-6
    assert (second.centre() - (held + (other - held) * by)).manhattanLength() < 1e-6
    assert second.puzzle_frag.scale == second.scale() and second.puzzle_frag.x == second.pos().x()
    assert line(env) == "All were resized together." and tags(env) == {}


def test_the_edge_goes_with_the_mouse(env):
    first = add(env, "990001")
    edge = first.shown_rect().right()
    drag_right_edge(env, first, 80)
    assert first.shown_rect().right() - edge == pytest.approx(80 / env.win.canvas_view.transform().m11(), rel=0.02)


def test_off_each_is_resized_alone_and_the_rest_are_marked(env):
    first, second = add(env, "990001"), add(env, "990002")
    QTest.mouseClick(env.win.btn_same_scale, Qt.MouseButton.LeftButton)
    before = second.scale(), second.pos()
    drag_right_edge(env, first, 60)
    assert first.scale() > 1.2 and (second.scale(), second.pos()) == before
    assert tags(env) == {"990001": "off"}
    assert line(env) == "Not all fragments are at one scale: a fit may mislead."


def test_the_wheel_the_slider_and_its_buttons_resize_all_or_one(env):
    first, second = add(env, "990001"), add(env, "990002")
    win, port = env.win, env.win.canvas_view.viewport()

    def turn_wheel():
        at = QPointF(at_view(env, first.centre()))
        event = QWheelEvent(at, QPointF(port.mapToGlobal(at.toPoint())), QPoint(), QPoint(0, 120), Qt.MouseButton.NoButton,
                            Qt.KeyboardModifier.NoModifier, Qt.ScrollPhase.NoScrollPhase, False)
        pwh.APP.sendEvent(port, event)

    env.select_only(first)
    turn_wheel()
    assert (first.scale(), second.scale()) == (pytest.approx(1.05), pytest.approx(1.05))
    assert win.slider_scale.value() == 105 and win.lbl_scale_val.text() == "105%"
    win.slider_scale.setValue(210)
    assert (first.scale(), second.scale()) == (pytest.approx(2.1), pytest.approx(2.1))
    win._nudge_scale(-5)
    assert (first.scale(), second.scale()) == (pytest.approx(2.05), pytest.approx(2.05))
    win.btn_same_scale.click()
    turn_wheel()
    win.slider_scale.setValue(100)
    assert (first.scale(), second.scale()) == (1.0, pytest.approx(2.05))


def test_several_chosen_and_dragged_with_the_switch_off_keep_their_own_resize(env):
    first, second, third = add(env, "990001"), add(env, "990002"), add(env, "990004")
    env.win.btn_same_scale.click()
    places = first.centre(), second.centre()
    env.select_only(first, second)
    env.win.slider_scale.setValue(env.win.slider_scale.value() * 2)
    assert (first.scale(), second.scale(), third.scale()) == (2.0, 2.0, 2.0)
    assert (first.centre(), second.centre()) == places


def test_the_others_go_past_the_limits_of_the_hand_and_can_come_back(env):
    first, large = add(env, "990001"), add(env, "990004")
    env.select_only(first)
    env.win.slider_scale.setValue(400)
    assert (first.scale(), large.scale()) == (4.0, 8.0)
    env.select_only(large)
    assert env.win.slider_scale.value() == 800
    env.win._nudge_scale(-400)
    assert (first.scale(), large.scale()) == (pytest.approx(2.0), pytest.approx(4.0))


def test_turned_on_it_brings_them_to_one_scale_each_where_it_stands(env):
    first, second, bare = add(env, "990001"), add(env, "990002"), add(env, "990003")
    win = env.win
    win.btn_same_scale.click()
    env.select_only(second)
    win.slider_scale.setValue(160)
    middle, other = second.centre(), bare.scale()
    win.btn_same_scale.click()
    wait(env)
    assert second.scale() == pytest.approx(1.0) and first.scale() == 1.0 and bare.scale() == other
    assert (second.centre() - middle).manhattanLength() < 1e-6
    assert line(env) == "Brought to one scale. Size not known, left as they are: 1"
    win.true_size._layer.undo.click()                       # one Undo: the sizes, and the switch
    assert second.scale() == pytest.approx(1.6) and not win.btn_same_scale.isChecked() and not win.true_size.same


def test_with_no_known_size_it_says_so(env):
    add(env, "990003")
    env.win.btn_same_scale.click()
    env.win.btn_same_scale.click()
    wait(env)
    assert line(env) == "No fragment here has a known size, so there is nothing to align by."
    assert not env.win.true_size._layer.undo.isVisible()


# ---- one Undo ----

@pytest.mark.parametrize("how", ["button", "keys"])
def test_one_undo_takes_back_a_whole_resize(env, how):
    first, second = add(env, "990001"), add(env, "990002")
    second.setPos(640, 120)
    before = [(one.scale(), one.centre()) for one in (first, second)]
    drag_right_edge(env, first, 70)
    env.select_only(second)
    for value in (130, 150, 170):
        env.win.slider_scale.setValue(value)
    layer = env.win.true_size._layer
    assert layer.undo.isVisible()

    def take():
        if how == "button":
            QTest.mouseClick(layer.undo, Qt.MouseButton.LeftButton)
        else:
            env.win.canvas_view.setFocus()
            env.win._on_undo_shortcut()
        wait(env)
    middle = [(one.scale(), one.centre()) for one in (first, second)]
    assert middle[1][0] == pytest.approx(1.7)
    take()
    assert first.scale() == pytest.approx(second.scale()) and first.scale() != pytest.approx(1.7)     # the slider's three steps
    assert not layer.undo.isVisible()
    assert before[0][0] == 1.0


def test_undo_takes_all_back_to_where_they_were(env):
    first, second = add(env, "990001"), add(env, "990002")
    second.setPos(640, 120)
    before = [(one.scale(), one.centre()) for one in (first, second)]
    drag_right_edge(env, first, 70)
    assert first.scale() != 1.0
    assert env.win.true_size.take_back()
    for one, (scale, middle) in zip((first, second), before):
        assert one.scale() == pytest.approx(scale) and (one.centre() - middle).manhattanLength() < 1e-6


def test_the_keys_take_back_the_last_thing_done(env):
    first, second = add(env, "990001"), add(env, "990002")
    env.win.canvas_view.setFocus()
    env.select_only(second)
    env.win._delete_selected()
    env.win._on_undo_shortcut()
    assert ("990002", "1r") in env.win._fragment_items
    env.select_only(first)
    env.win.slider_scale.setValue(150)
    env.select_only(second)
    env.win._delete_selected()
    env.win._on_undo_shortcut()                             # the Delete, not the resize before it
    assert ("990002", "1r") in env.win._fragment_items and first.scale() == 1.5
    wait(env)
    assert tags(env) == {}


# ---- the marks ----

def test_the_mark_gives_one_its_true_size_back(env):
    first, second = add(env, "990001"), add(env, "990002")
    env.win.btn_same_scale.click()
    env.select_only(second)
    env.win.slider_scale.setValue(140)
    wait(env)
    tag = env.win.true_size._layer.tags[second]
    assert tag.kind == "off" and "T-S 990002" in tag.button.accessibleName() and tag.button.toolTip()
    QTest.mouseClick(tag.button, Qt.MouseButton.LeftButton)
    wait(env)
    assert second.scale() == pytest.approx(1.0) and tags(env) == {} and line(env) == "Brought to true size"
    env.win.true_size._layer.undo.click()
    assert second.scale() == pytest.approx(1.4) and not env.win.true_size.same


def press(env, button):
    QTest.mouseClick(button, Qt.MouseButton.LeftButton)
    wait(env)


def test_a_picture_made_while_a_size_is_waited_for_says_that_not_all_are_at_one_scale(env, monkeypatch):
    add(env, "990001")
    with monkeypatch.context() as late:
        late.setattr(env.win.photographs, "ask", lambda *_a, **_k: None)
        second = add(env, "990004")
    assert env.win.true_size.for_export() == {"per_mm": pytest.approx(2.0), "mixed": True}
    export = puzzle.PuzzleExportThread(env.win._build_fragments_list(), "", scale=env.win.true_size.for_export())
    env.win.true_size.lists_came()
    wait(env)
    assert second.scale() == 2.0 and [one.scale for one in export.fragments] == [1.0, 1.0]
    assert env.win.true_size.for_export() == {"per_mm": pytest.approx(2.0), "mixed": False}


def test_what_is_said_can_be_closed(env):
    sizes, layer = env.win.true_size, env.win.true_size._layer
    first, second, bare = add(env, "990001"), add(env, "990002"), add(env, "990003")
    env.win.btn_same_scale.click()
    env.select_only(second)
    env.win.slider_scale.setValue(140)
    wait(env)
    assert tags(env) == {"990002": "off", "990003": "unknown"} and line(env).startswith("Not all fragments")
    assert layer.close.isVisible() and layer.close.accessibleName() == "Close"
    press(env, layer.close)
    assert line(env) is None and len(tags(env)) == 2
    press(env, layer.tags[second].close)
    assert tags(env) == {"990003": "unknown"}
    press(env, layer.tags[bare].close)
    assert tags(env) == {} and second.scale() == pytest.approx(1.4)
    assert sizes.for_export()["mixed"] and layer.bar.isVisible()            # the file still says it
    env.win.slider_scale.setValue(130)                                      # the same fragment: not again
    sizes.swapped(second)
    wait(env)
    assert tags(env) == {} and line(env) is None
    other = add(env, "990004")                                              # another one
    other.put(1.7)
    wait(env)
    assert set(tags(env)) == {"990004"} and line(env).startswith("Not all fragments")
    press(env, layer.close)
    env.win.btn_same_scale.click()                                          # what was closed is said again
    wait(env)
    assert "990003" in tags(env) and line(env).startswith("Brought to one scale.")
    press(env, layer.close)
    assert line(env) is None                                                # one press, whatever it had to say


def test_a_common_resize_is_not_said_again_once_that_was_closed(env):
    first, second = add(env, "990001"), add(env, "990002")
    second.setPos(640, 120)
    drag_right_edge(env, first, 70)
    wait(env)
    assert line(env) == "All were resized together."
    press(env, env.win.true_size._layer.close)
    assert line(env) is None
    drag_right_edge(env, first, 40)
    wait(env)
    grown = first.scale()
    assert line(env) is None
    env.win.canvas_view.setFocus()
    env.win._on_undo_shortcut()                                             # the keys still take it back
    assert first.scale() < grown
    env.win.true_size.begin()                                               # another puzzle
    drag_right_edge(env, first, 40)
    wait(env)
    assert line(env) == "All were resized together."


def test_a_size_not_known_is_marked_once_its_answer_is_in(env, monkeypatch):
    monkeypatch.setattr(true_size, "PATIENCE", 0.3)
    add(env, "990001")
    bare = add(env, "990003")
    assert tags(env) == {"990003": "unknown"}
    monkeypatch.setattr(env.win.photographs, "is_awaited", lambda what, photo: photo.sys_id == "990002")
    second = add(env, "990002")
    assert second not in env.win.true_size._layer.tags
    pwh.pump(600)
    assert tags(env) == {"990003": "unknown", "990002": "unknown"} and bare.scale() == 1.0


def test_marks_of_fragments_laid_together_do_not_cover_each_other(env):
    add(env, "990001")
    env.win.btn_same_scale.click()
    items = [add(env, "990003"), add(env, "990002"), add(env, "990004")]
    for item in items[1:]:
        item.put(1.3)
    for item in items:                                      # their lower edges at one place, where the marks are
        item.setPos(item.pos() + QPointF(400, 300) - QPointF(item.shown_rect().center().x(), item.shown_rect().bottom()))
    env.win._fit_all_fragments()
    wait(env)
    panels = [tag.panel.geometry() for tag in env.win.true_size._layer.tags.values()]
    assert len(panels) == 3
    assert not any(a.intersects(b) for n, a in enumerate(panels) for b in panels[n + 1:])


# ---- the bar ----

def test_the_bar_is_as_long_as_its_length_is_on_the_canvas(env):
    first = add(env, "990001")
    bar = env.win.true_size._layer.bar
    for zoom in (1.0, 0.31, 2.4):
        env.win.canvas_view.resetTransform()
        env.win.canvas_view.scale(zoom, zoom)
        wait(env)
        amount, unit = bar.length.text().split()
        mm = int(amount) * (10 if unit == "cm" else 1)
        assert bar.isVisible() and bar.rule.width() == pytest.approx(mm * per_mm(first) * zoom, abs=1)
        assert bar.length.text() in bar.accessibleName()


def test_nothing_is_drawn_for_ever(env):
    """What lies over the canvas follows its painting: it must not cause the next one."""
    add(env, "990001")
    env.win.btn_same_scale.click()
    add(env, "990003")
    env.win.resize(900, 600)
    wait(env)
    painted = []
    env.win.canvas_view.painted.connect(lambda: painted.append(1))
    pwh.pump(300)
    assert len(painted) <= 1


# ---- saved, opened, published ----

def saved_scales(env, doc_id):
    return [(one.scale, one.x, one.y) for one in env.stored_doc(doc_id).fragments]


@pytest.mark.parametrize("same", [True, False])
def test_a_saved_puzzle_opens_exactly_as_it_was_saved(env, same):
    fragments = [fragment("990001", x=10.0, y=20.0, scale=0.5), fragment("990002", x=300.0, y=40.0, scale=0.9),
                 fragment("990004", x=700.0, y=90.0, scale=1.0)]
    doc_id = open_saved(env, fragments, same)
    items = [env.item(one.sys_id) for one in fragments]
    assert [(one.scale(), one.pos().x(), one.pos().y()) for one in items] == [(0.5, 10, 20), (0.9, 300, 40), (1.0, 700, 90)]
    assert env.win.btn_same_scale.isChecked() is same and env.win.true_size.same is same
    assert tags(env) == {"990002": "off"} and env.win.true_size.per_mm == pytest.approx(1.0)
    assert not env.win.true_size._layer.undo.isVisible() and not env.win.true_size.can_undo()
    env.settle()
    assert saved_scales(env, doc_id) == [(0.5, 10, 20), (0.9, 300, 40), (1.0, 700, 90)]
    assert env.stored_doc(doc_id).same_scale is same


def test_sizes_that_come_after_a_puzzle_was_opened_are_no_change_of_the_readers(env, monkeypatch):
    real = env.win.photographs.ask
    monkeypatch.setattr(env.win.photographs, "ask", lambda *a, **k: None)
    open_saved(env, [fragment("990001", x=10.0, y=20.0, scale=0.5), fragment("990002", x=300.0, y=40.0, scale=0.9)], True)
    env.settle()                                            # opening any puzzle writes it once, as it is
    saves = env.record_saves(monkeypatch)
    monkeypatch.setattr(env.win.photographs, "ask", real)
    env.win.true_size.lists_came()
    wait(env)
    assert tags(env) == {"990002": "off"} and env.win.true_size._layer.bar.isVisible()
    env.settle()
    assert saves == []


def test_opening_writes_no_scale_of_its_own_and_a_new_one_comes_in_at_the_puzzles(env):
    open_saved(env, [fragment("990001", x=10.0, y=20.0, scale=0.5)], True)
    second = add(env, "990002")
    assert per_mm(second) == pytest.approx(1.0) and env.item("990001").scale() == 0.5


def test_turning_the_switch_in_a_saved_puzzle_is_saved(env):
    doc_id = open_saved(env, [fragment("990001"), fragment("990002", x=600.0)], False)
    env.settle()
    env.win.btn_same_scale.click()
    env.settle()
    assert env.stored_doc(doc_id).same_scale is True
    env.win.btn_same_scale.click()
    env.settle()
    assert env.stored_doc(doc_id).same_scale is False


def test_one_whose_image_comes_after_a_common_resize_was_resized_too(env):
    fragments = [fragment("990001", x=0.0, y=0.0), fragment("990002", x=600.0, y=0.0)]
    env.win._load_document(env.save(fragments))
    first, second = pwh.take_started()
    env.win._on_meta_ready_for_load("990001", "", folios("990001"))
    env.win._on_meta_ready_for_load("990002", "", folios("990002"))
    first.deliver(picture("990001"))
    env.win.true_size.same = True
    env.win._fragment_items[("990001", "1r")].resize_by_hand(2.0)
    second.deliver(picture("990002"))
    wait(env)
    late = env.item("990002")
    assert late.scale() == 2.0 and late.centre() == QPointF(200, 150) + (QPointF(800, 250) - QPointF(200, 150)) * 2


def three(third_x=800.0):
    return [fragment("990001"), fragment("990002", x=400.0), fragment("990004", x=third_x, scale=2.0)]


def test_a_resize_that_one_of_the_puzzles_own_missed_is_not_stored_without_it(env):
    """Its image did not come. The rest are resized and saved: it keeps its place and size among them."""
    doc_id = env.svc.save_document(PuzzleDocument(title="saved", fragments=three(), same_scale=True))
    env.win._load_document(doc_id)
    first, second, missing = pwh.take_started()
    first.deliver(picture("990001"))
    second.deliver(picture("990002"))
    missing.fail()
    was, item = env.stored_doc(doc_id).fragments, env.item("990001")
    item.resize_by_hand(2.0)
    env.item("990002").setPos(env.item("990002").pos() + QPointF(20, 0))
    env.settle()
    now = env.stored_doc(doc_id).fragments
    assert [round(one.scale, 6) for one in now] == [1.0, 1.0, 2.0]
    assert [(round(one.x, 6), round(one.y, 6)) for one in now] == [(was[0].x, was[0].y), (410.0, 0.0), (was[2].x, was[2].y)]
    assert item.scale() == 2.0                              # on the canvas it is as the reader made it


def test_a_fragment_that_is_put_back_goes_through_the_resize_it_missed(env):
    env.win._start_new()
    open_saved(env, three(), True)
    kept, gone = env.item("990001"), env.item("990004")
    kept.resize_by_hand(0.5)
    before = gone.scale() / kept.scale(), (gone.centre() - kept.centre()) / kept.scale()
    env.select_only(gone)
    env.win._delete_selected()
    kept.resize_by_hand(1.5)
    env.win._undo_last_delete()
    assert gone.scale() / kept.scale() == pytest.approx(before[0]) and gone.scale() == pytest.approx(3.0)
    assert ((gone.centre() - kept.centre()) / kept.scale() - before[1]).manhattanLength() < 1e-6
    assert per_mm(gone) == pytest.approx(per_mm(kept)) == pytest.approx(env.win.true_size.per_mm) and tags(env) == {}


@pytest.mark.parametrize("small, large", [(0.1, 4.0), (0.02, 30.0)])
def test_a_common_resize_takes_none_past_what_a_saved_puzzle_can_hold(env, small, large):
    open_saved(env, [fragment("990003", scale=small), fragment("990001", x=900.0, scale=large)], True)
    one, other = env.item("990003"), env.item("990001")
    for held in (one, other) * 3:
        for scale in (4.0, 0.1):
            held.resize_by_hand(scale)
            assert min(0.01, small) <= min(one.scale(), other.scale()) <= max(one.scale(), other.scale()) <= max(20, large)
    env.select_only(one)
    env.win.slider_scale.setValue(400)
    assert env.win.slider_scale.value() == max(1, round(one.scale() * 100))


def test_a_puzzle_saved_on_the_website_opens_the_same_and_goes_back(env):
    """The website has another library's image 2000 pixels wide, this canvas 400 (800 but for the test's pictures)."""
    theirs = dict(image_url="https://library/1", external_provider="manchester", page_index=0)
    saved = PuzzleFragment("990003", "1r", "", x=300.0, y=150.0, rotation=20.0, scale=0.2, image_width=2000,
                           crop_left=100, crop_right=50, crop_top=200, crop_bottom=25, **theirs)
    doc_id = open_saved(env, [saved], True)
    item = env.item("990003")
    assert item.scale() == pytest.approx(1.0) and item.whole_pixmap().width() == 400
    assert (item.pixmap().width(), item.pixmap().height()) == (370, 455)
    middle = QPointF(300 + 1850 / 2, 150 + (2500 - 225) / 2)
    assert (item.centre() - middle).manhattanLength() < 1e-6
    env.settle()
    kept = env.stored_doc(doc_id).fragments[0]
    assert (kept.image_width, kept.crop_left, kept.crop_right, kept.crop_top, kept.crop_bottom) == (400, 20, 10, 40, 5)
    count_on(kept, 2000, 2500)                              # as the website opens it again
    assert (kept.x, kept.y, kept.scale, kept.crop_top) == (pytest.approx(300), pytest.approx(150), pytest.approx(0.2), 200)


def test_a_new_puzzle_after_a_saved_one_has_the_switch_on_and_no_scale_yet(env):
    open_saved(env, [fragment("990001", scale=0.5)], False)
    env.settle()
    env.win._on_new_puzzle()
    assert env.win.btn_same_scale.isChecked() and env.win.true_size.per_mm is None
    assert add(env, "990004").scale() == 1.0


def test_it_is_published_as_it_stands(env, monkeypatch):
    class Client:
        current_user = {"id": 1}

        def publish_puzzle_join(self, doc):
            self.doc = doc
            return False, "not now"

        def check_is_published(self, doc_id):
            return False

    client = env.host.corrections_client = Client()
    yes = pwh.SB.Yes
    env.static_answers = {"Publish to Community": yes, "Error": yes}
    open_saved(env, [fragment("990001")], True)
    env.win._on_publish()
    env.win._publish_thread.wait(3000)
    pwh.pump(20)
    assert client.doc.same_scale is True and '"same_scale": true' in client.doc.to_json()


# ---- while the feature is off ----

def test_off_nothing_is_asked_drawn_or_changed_and_a_saved_switch_is_kept(tmp_path, monkeypatch, asked):
    monkeypatch.setenv("IMAGE_SCALE_ENABLED", "0")
    monkeypatch.setattr(true_size, "photo_size", lambda *a, **k: asked.append(a))
    env = pwh.PuzzleEnv.create(tmp_path, monkeypatch)
    try:
        first, second = add(env, "990001"), add(env, "990004")
        assert (first.scale(), second.scale()) == (1.0, 1.0) and asked == []
        assert env.win.btn_same_scale is None and env.win.true_size._layer is None and first.sizes is None
        env.select_only(first)
        env.win.slider_scale.setValue(150)
        assert (first.scale(), second.scale()) == (1.5, 1.0)
        env.answer = pwh.SB.Discard
        doc_id = open_saved(env, [fragment("990001")], True)
        env.item("990001").setPos(5, 5)
        env.settle()
        assert env.stored_doc(doc_id).same_scale is True
    finally:
        env.close()
