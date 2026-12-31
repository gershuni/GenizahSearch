# -*- coding: utf-8 -*-
"""How a word's place is shown on the image (``desktop/word_places.py`` says which place): a light band
along its line, the word in the yellow it has in the text, and the word itself enlarged, where it stands
or in a corner of the pane. The reader chooses (``Options``); the choice is kept for every window. The website draws the
same (``web/static/js/word_positions.js``), by the rules in ``shared/word_positions.py``.
"""
from __future__ import annotations

from math import hypot
from typing import Any, Callable, Optional, Sequence

from PyQt6 import sip
from PyQt6.QtCore import QObject, QPointF, QRectF, Qt
from PyQt6.QtGui import QActionGroup, QColor, QPainter, QPainterPath, QPen
from PyQt6.QtWidgets import (QGraphicsItem, QHBoxLayout, QLabel, QMenu, QPushButton, QSlider, QWidget, QWidgetAction)

import genizah_core  # its load/save, looked up when called (tests patch them there)
from desktop.widgets.icons import set_icon
from genizah_core import tr
from shared.word_positions import (ENLARGE_CORNER, ENLARGE_NO, ENLARGE_WORD, WORD, ZOOM_LEAST, ZOOM_MOST, ZOOM_STEP,
                                   Look, Mark, growth, line_band)

SETTING = "word_places_look"
# As on the website. The band is a colour dodge: the paper turns lighter and the ink stays dark.
BAND = QColor("#464646")
# The yellow a word has in the text; paler, its line where only that is known. The ink stays dark on it.
LIT, LIT_LINE = QColor("#ffd84d"), QColor("#ffefb0")
EDGE = QColor("#9ca3af")             # round what is enlarged
_SHADOW = 7                         # how far the enlarged word's shadow reaches, in pixels
_MARGIN = 0.12                      # of the word's height, left round it when it is enlarged


def look() -> Look:
    return Look.of((genizah_core.load_app_config() or {}).get(SETTING))


def rounded(points: list[QPointF]) -> QPainterPath:
    """The outline of a place with its corners rounded (``rounded`` in word_positions.js)."""
    after = points[1:] + points[:1]
    area = abs(sum(p.x() * q.y() - q.x() * p.y() for p, q in zip(points, after))) / 2
    length = sum(hypot(q.x() - p.x(), q.y() - p.y()) for p, q in zip(points, after))
    radius = 0.6 * area / length if length else 0.0

    def toward(p: QPointF, q: QPointF) -> QPointF:
        far = hypot(q.x() - p.x(), q.y() - p.y())
        return p + (q - p) * (min(radius / far, 0.5) if far else 0.0)
    path = QPainterPath()
    for i, (p, q) in enumerate(zip(points, after)):
        start = toward(p, points[i - 1])
        path.lineTo(start) if i else path.moveTo(start)
        path.quadTo(p, toward(p, q))
    path.closeSubpath()
    return path


def _edge() -> QPen:
    pen = QPen(EDGE, 1.0)
    pen.setCosmetic(True)           # the same line at every zoom
    return pen


def _light(painter: Any, path: QPainterPath, word: bool) -> None:
    """*path*, a word's place or its line's, in its yellow over the image."""
    painter.setCompositionMode(QPainter.CompositionMode.CompositionMode_Multiply)
    painter.fillPath(path, LIT if word else LIT_LINE)
    painter.setCompositionMode(QPainter.CompositionMode.CompositionMode_SourceOver)


def _scale(transform: Any) -> float:
    """Pixels on the screen to a pixel of the image, whichever way it is turned."""
    return hypot(transform.m11(), transform.m12()) or 1.0


class Place(QGraphicsItem):
    """*mark* on the image of *view* (a ``ZoomableScrollArea``). *line*: the marks of its line of text,
    in order, itself among them. *across*: which part of the place, from the left, is looked for there; None: its
    middle. A part of the image's own item, which turns and zooms with it."""

    def __init__(self, view: Any, mark: Mark, line: Sequence[Mark], chosen: Look, across: Optional[float] = None) -> None:
        super().__init__(view._pixmap_item)
        self._image = view._pixmap_item
        width, height = view._pixmap.width(), view._pixmap.height()

        def points(polygon: Any) -> list[QPointF]:
            return [QPointF(u * width, v * height) for u, v in polygon]
        self._all = QRectF(0, 0, width, height)
        self.path = rounded(points(mark.polygon))
        self.word = self.path.boundingRect()
        self.across = 0.5 if across is None else across
        self.look = chosen
        self.is_word = mark.level == WORD
        self.band: Optional[QPainterPath] = self.path if chosen.line else None
        if chosen.line and self.is_word:
            words = [m for m in line if m.level == WORD]
            boxes = [(r.left(), r.top(), r.right(), r.bottom())
                     for r in (rounded(points(m.polygon)).boundingRect() for m in words)]
            self.band = rounded([QPointF(x, y) for x, y in line_band(boxes, words.index(mark))])

    def boundingRect(self) -> QRectF:  # noqa: N802 - Qt API
        return self._all            # the image: what is drawn beyond it would not be shown

    def centre(self) -> QPointF:
        return QPointF(self.word.left() + self.across * self.word.width(), self.word.center().y())

    def middle(self) -> QPointF:
        return self.mapToScene(self.centre())

    def grown(self, scale: float) -> Optional[tuple[QRectF, float]]:
        """Where the enlarged word is drawn, inside the image, and how many times larger; None where it
        is not. *scale*: of the image on the screen."""
        if self.look.enlarge != ENLARGE_WORD:
            return None
        margin = _MARGIN * self.word.height()
        cut = self.word.adjusted(-margin, -margin, margin, margin)
        times = growth(self.word.width() * scale, self.word.height() * scale, self._all.width() * scale,
                       self.look.zoom)
        if times == 1.0:
            return None
        width, height = cut.width() * times, cut.height() * times
        left = min(max(cut.center().x() - width / 2, 0.0), max(0.0, self._all.width() - width))
        top = min(max(cut.center().y() - height / 2, 0.0), max(0.0, self._all.height() - height))
        return QRectF(left, top, width, height), times

    def paint(self, painter: Any, option: Any, widget: Any = None) -> None:
        painter.setRenderHints(QPainter.RenderHint.Antialiasing | QPainter.RenderHint.SmoothPixmapTransform)
        if self.band is not None:
            painter.setCompositionMode(QPainter.CompositionMode.CompositionMode_ColorDodge)
            painter.fillPath(self.band, BAND)
            painter.setCompositionMode(QPainter.CompositionMode.CompositionMode_SourceOver)
        scale = _scale(painter.worldTransform())
        grown = self.grown(scale)
        if grown is None:
            _light(painter, self.path, self.is_word)
            return
        there, times = grown
        corner = 5 / scale
        for reach in range(_SHADOW, 0, -1):
            by = reach / scale
            painter.setPen(Qt.PenStyle.NoPen)
            painter.setBrush(QColor(0, 0, 0, 16))
            painter.drawRoundedRect(there.adjusted(-by, -by + 1 / scale, by, by + 1 / scale), corner + by, corner + by)
        painter.save()
        shape = QPainterPath()
        shape.addRoundedRect(there, corner, corner)
        painter.setClipPath(shape, Qt.ClipOperation.IntersectClip)
        margin = _MARGIN * self.word.height()
        painter.translate(there.topLeft())
        painter.scale(times, times)
        painter.translate(margin - self.word.left(), margin - self.word.top())
        cut = self.word.adjusted(-margin, -margin, margin, margin)
        painter.fillRect(cut, QColor("white"))      # an image's clear parts
        painter.drawPixmap(cut, self._image.pixmap(), cut)
        painter.restore()
        painter.setBrush(Qt.BrushStyle.NoBrush)
        painter.setPen(_edge())
        painter.drawRoundedRect(there, corner, corner)


class Corner(QWidget):
    """The word and what is round it, enlarged, in a top corner of the image's pane: the corner the word
    is not in. It is turned as the image is, and drawn from the zoom there is."""

    def __init__(self, view: Any, place: Place) -> None:
        super().__init__(view.viewport())
        self._view, self._place = view, place
        self.setAttribute(Qt.WidgetAttribute.WA_TransparentForMouseEvents)
        self.settle()
        self.show()

    def settle(self) -> None:
        pane = self._view.viewport().rect()
        scale = _scale(self._view.transform()) * self._place.look.zoom
        word = self._place.word
        width = min(max(300.0, word.width() * scale + 60), 0.6 * pane.width())
        height = min(max(110.0, word.height() * scale * 2.2), 0.4 * pane.height())
        at = self._view.mapFromScene(self._place.middle())
        left = at.x() > pane.width() / 2
        self.setGeometry(int(10 if left else pane.width() - width - 10), 10, int(width), int(height))

    def paintEvent(self, event: Any) -> None:  # noqa: N802 - Qt API
        if sip.isdeleted(self._place):
            return
        painter = QPainter(self)
        painter.setRenderHints(QPainter.RenderHint.Antialiasing | QPainter.RenderHint.SmoothPixmapTransform)
        frame = QRectF(self.rect()).adjusted(0.5, 0.5, -0.5, -0.5)
        shape = QPainterPath()
        shape.addRoundedRect(frame, 6, 6)
        painter.save()
        painter.setClipPath(shape)
        painter.fillRect(self.rect(), self._view.backgroundBrush())
        turned = self._place.sceneTransform() * self._view.transform()
        zoom = self._place.look.zoom
        middle = turned.map(self._place.centre())
        painter.translate(frame.center())
        painter.scale(zoom, zoom)
        painter.translate(-middle)
        painter.setTransform(turned, True)
        painter.drawPixmap(0, 0, self._place._image.pixmap())
        _light(painter, self._place.path, self._place.is_word)
        painter.restore()
        painter.setPen(_edge())
        painter.drawPath(shape)


class Shown:
    """What is drawn on the image views for the words marked now."""

    def __init__(self) -> None:
        self.places: list[Place] = []
        self._corner: Optional[Corner] = None

    def add(self, view: Any, mark: Mark, line: Sequence[Mark], chosen: Look, across: Optional[float] = None) -> None:
        place = Place(view, mark, line, chosen, across)
        self.places.append(place)
        if chosen.enlarge == ENLARGE_CORNER and self._corner is None:
            self._corner = Corner(view, place)

    def clear(self) -> None:
        if self._corner is not None and not sip.isdeleted(self._corner):
            self._corner.hide()
            self._corner.deleteLater()
        self._corner = None
        for place in self.places:
            if not sip.isdeleted(place) and place.scene() is not None:
                place.scene().removeItem(place)
        self.places = []

    @property
    def corner(self) -> Optional[Corner]:
        return self._corner


class _Button(QPushButton):
    """Checked while words are shown on the image; a press opens its menu and changes nothing by itself."""

    def nextCheckState(self) -> None:  # noqa: N802 - Qt API
        pass


class Options(QObject):
    """The button "Words on image" and its menu: whether words are shown on the image, and how. *switched*
    is called with the first, *changed* when another way to show a word was chosen."""

    def __init__(self, parent: QObject, on: bool, switched: Callable[[bool], None], changed: Callable[[], None]) -> None:
        super().__init__(parent)
        self._switched, self._changed = switched, changed
        self.button = _Button(tr("Words on image"))
        set_icon(self.button, "highlight_alt")
        self.button.setAccessibleName(tr("Words on image"))
        self.button.setCheckable(True)
        self.button.setChecked(on)
        self.button.clicked.connect(self._open)
        self.button.hide()

    def _switch(self, on: bool) -> None:
        self.button.setChecked(on)
        self._switched(on)

    def _keep(self, **choice: Any) -> None:
        chosen = Look.of({**look().saved(), **choice})
        genizah_core.save_app_config({SETTING: chosen.saved()})
        self._changed()

    def menu(self) -> QMenu:
        """The menu, made anew: another window may have changed the choices."""
        now, on, menu = look(), self.button.isChecked(), QMenu(self.button)
        menu.setToolTipsVisible(True)
        shown = menu.addAction(tr("Show words on the image"))
        shown.setCheckable(True)
        shown.setChecked(on)
        shown.toggled.connect(self._switch)
        menu.addSection(tr("How a word is shown on the image"))
        group = QActionGroup(menu)
        group.setEnabled(on)
        for value, label in ((ENLARGE_NO, tr("Do not enlarge")),
                             (ENLARGE_WORD, tr("Enlarge the word where it stands")),
                             (ENLARGE_CORNER, tr("Enlarge it in a corner of the image"))):
            action = group.addAction(menu.addAction(label))
            action.setCheckable(True)
            action.setChecked(now.enlarge == value)
            action.triggered.connect(lambda _on=False, v=value: self._keep(enlarge=v))
        row = QWidget()
        line = QHBoxLayout(row)
        line.setContentsMargins(12, 4, 12, 6)
        slider, times = QSlider(Qt.Orientation.Horizontal), QLabel()
        slider.setRange(round(ZOOM_LEAST / ZOOM_STEP), round(ZOOM_MOST / ZOOM_STEP))
        slider.setPageStep(1)
        slider.setValue(round(now.zoom / ZOOM_STEP))
        slider.setMinimumWidth(120)
        slider.setAccessibleName(tr("How many times larger"))
        times.setMinimumWidth(times.fontMetrics().horizontalAdvance("\u00d78.8"))

        def say(value: int) -> None:
            times.setText(f"\u200e\u00d7{value * ZOOM_STEP:g}")
        say(slider.value())
        slider.valueChanged.connect(say)
        slider.valueChanged.connect(lambda value: self._keep(zoom=value * ZOOM_STEP))
        for part in (QLabel(tr("How many times larger")), slider, times):
            line.addWidget(part)
        zoom = QWidgetAction(menu)
        zoom.setDefaultWidget(row)
        row.setEnabled(on and now.enlarge != ENLARGE_NO)
        menu.addAction(zoom)
        menu.addSeparator()
        band = menu.addAction(tr("A light band along the line"))
        band.setCheckable(True)
        band.setChecked(now.line)
        band.setEnabled(on)
        band.toggled.connect(lambda on: self._keep(line=on))
        return menu

    def _open(self) -> None:
        menu = self.menu()
        menu.aboutToHide.connect(menu.deleteLater)
        menu.popup(self.button.mapToGlobal(self.button.rect().bottomLeft()))
