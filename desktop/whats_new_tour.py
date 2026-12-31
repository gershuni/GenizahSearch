# -*- coding: utf-8 -*-
"""What's New on the main window: the bar after an update, and the tour that runs in its place.

``WhatsNewBar`` says how many new things there are and opens the tour or the window. The tour is a
strip in the same row over the tabs (``TourStrip``): it names the place, and a ring shows it
(``desktop/show_me.py``). Nothing covers the window or stops the user from using it, and the tour
only goes to a tab and points: it opens no dialog or menu and changes nothing the user has set. Where a
control waits for a manuscript or results, it opens an example of its own (``desktop/tour_examples.py``).

``WhatsNew`` is the one that knows the news (``desktop/whats_new.py``) and answers the bar, the strip
and the window (``desktop/whats_new_window.py``).
"""
from __future__ import annotations

import html
from typing import Sequence

from PyQt6 import sip
from PyQt6.QtCore import QEvent, QObject, Qt, QTimer, pyqtSignal
from PyQt6.QtWidgets import QApplication, QPushButton, QWidget

import genizah_core
from desktop import new_controls, show_me, theme
from desktop.show_me import NOT_IN_SIGHT, WAITS
from desktop.tour_examples import Examples
from desktop.whats_new import News
from desktop.widgets.info_bar import InfoBar
from genizah_core import tr
from shared import whats_new_gains
from shared.whats_new_tour import Look, Stop, in_language, look_open, tour

#: The parts of the window that show what is new in one of the main item's examples: the version of a page's text,
#: and what a search found only in the new texts.
OF_LOOK = {'page': 'browse:browse_version_combo', 'results': 'search:matched_in_combo'}
#: What is said while the example a control waits for is on its way.
EXAMPLE_COMES = "An example is opening, one moment."
#: How long the bar is in sight before this day counts as one it was shown on, in ms.
COUNTED_MS = 2000


def _lang() -> str:
    """The interface language now (read at call time, as tr() does)."""
    return genizah_core.CURRENT_LANG


def is_pointing(window) -> bool:
    """The tab that is opening is a tour's doing (or one place's): the user has not gone to it."""
    news = getattr(window, 'whats_new', None)
    return news is not None and news.pointing and window._programmatic_tab_change


def apart(text: str) -> str:
    """*text* with a direction of its own: a title or a version inside a sentence."""
    return f"\u2068{text}\u2069"


def bar_text(count: int, version: str) -> str:
    said = ("One new thing to see since version {version}." if count == 1
            else "Two new things to see since version {version}." if count == 2
            else "{n} new things to see since version {version}.")
    return tr(said).format(n=count, version=apart(version))


class WhatsNewBar(InfoBar):
    """The bar after an update (desktop/widgets/info_bar.py: success)."""

    tour_requested = pyqtSignal()
    window_requested = pyqtSignal()
    dismissed = pyqtSignal()
    #: It has been in sight long enough to count.
    was_shown = pyqtSignal()

    def __init__(self, parent=None):
        super().__init__(theme.SUCCESS_KIND, parent, wrap=True)
        self.btn_tour = QPushButton(tr("Take the tour"))
        theme.set_role(self.btn_tour, theme.PRIMARY_ROLE)
        self.add_button(self.btn_tour)
        self.btn_tour.clicked.connect(self.tour_requested)
        self.btn_news = self.add_link(tr("What's new"))
        self.btn_news.clicked.connect(self.window_requested)
        self.btn_close = self.add_close(tr("Hide this line"))
        # A click leaves the keyboard where it is, for the tour to give it back at the end.
        for button in (self.btn_tour, self.btn_news, self.btn_close):
            button.setFocusPolicy(Qt.FocusPolicy.TabFocus)
        self.btn_close.clicked.connect(self.dismissed)
        self._counted = QTimer(self, singleShot=True, interval=COUNTED_MS)
        self._counted.timeout.connect(self.was_shown)

    def show_news(self, count: int, version: str) -> None:
        self.lbl_msg.setText(bar_text(count, version))
        self.show()

    def showEvent(self, event):  # noqa: N802 - Qt API
        super().showEvent(event)
        self._counted.start()

    def hideEvent(self, event):  # noqa: N802 - Qt API
        super().hideEvent(event)
        self._counted.stop()


class TourStrip(InfoBar):
    """One step of the tour: which it is, what is new and where, Previous and Next, and the way back to
    the window: at the last step, and at each one of a tour that "Show me" began there."""

    previous_requested = pyqtSignal()
    next_requested = pyqtSignal()
    window_requested = pyqtSignal()
    #: One of the main item's examples was pressed: its key.
    look_requested = pyqtSignal(str)
    closed = pyqtSignal()

    def __init__(self, parent=None):
        super().__init__(theme.SUCCESS_KIND, parent, wrap=True)
        self.lbl_msg.setTextFormat(Qt.TextFormat.RichText)
        self.lbl_msg.linkActivated.connect(self.look_requested)
        # Before Previous and Next, which so stay where they are when it appears at the last step.
        self.btn_news = self.add_link(tr("What's new"))
        self.btn_news.clicked.connect(self.window_requested)
        self.btn_previous = QPushButton(tr("Previous"))
        theme.set_role(self.btn_previous, theme.QUIET_ROLE)
        self.add_button(self.btn_previous)
        self.btn_previous.clicked.connect(self.previous_requested)
        self.btn_next = QPushButton(tr("Next"))
        theme.set_role(self.btn_next, theme.PRIMARY_ROLE)
        self.add_button(self.btn_next)
        self.btn_next.clicked.connect(self.next_requested)
        self.btn_close = self.add_close(tr("Finish and close"))
        self.btn_close.clicked.connect(self.closed)
        self._said = self._hint = self._spoken = ""
        self._looks: Sequence[Look] = ()
        self._look: Look | None = None

    def show_step(self, stop: Stop, index: int, total: int, *, touring: bool, news: str = "",
                  looks: Sequence[Look] = (), look: Look | None = None) -> None:
        """*index* counts from 0. *news*: the label of the way to the window, "" for none. *looks*: the main item's
        examples, and *look* the one that is open, None for the stop's own place."""
        lang = _lang()
        title = in_language(stop.title, lang)
        text = look and in_language(look.text, lang) or in_language(stop.text, lang)
        self._looks, self._look = looks, look_open(looks, look)
        # A link takes the keyboard, so the message does only where it has one.
        self.lbl_msg.setTextInteractionFlags(
            (Qt.TextInteractionFlag.LinksAccessibleByMouse | Qt.TextInteractionFlag.LinksAccessibleByKeyboard)
            if looks else Qt.TextInteractionFlag.NoTextInteraction)
        self._said = f"<b>{html.escape(apart(title))}.</b> {html.escape(text)}"
        if touring and total > 1:
            place = tr("{index} of {total}").format(index=index + 1, total=total)
            self._said = f"{html.escape(place)} \u00b7 {self._said}"
        if stop.was:
            before = tr("Before: {place}").format(place=in_language(stop.was, lang))
            self._said += f" ({html.escape(before)})"
        several = touring and total > 1
        self.btn_previous.setVisible(several)
        self.btn_previous.setEnabled(index > 0)
        self.btn_next.setVisible(touring)
        self.btn_next.setText(tr("Finish") if index + 1 == total else tr("Next"))
        self.btn_news.setText(news)
        self.btn_news.setVisible(bool(news))
        self._spoken = ""
        self.set_hint("")
        self.show()

    def set_hint(self, hint: str) -> None:
        """Say after the step why nothing is ringed, "" when something is."""
        self._hint = hint
        self._describe()
        mark = "\u200f" if _lang() == 'he' else "\u200e"
        self.lbl_msg.setText(mark + self._said + (f" {html.escape(hint)}" if hint else "") + self._examples())

    def _examples(self) -> str:
        """The examples, on a line of their own: each a link in the bar's colour, the open one in bold."""
        if not self._looks:
            return ""
        lang, colour, shown = _lang(), theme.bar_tones(self.kind, theme.dark_now()).text, []
        for look in self._looks:
            said = html.escape(apart(in_language(look.label, lang).replace(' ', '\u00a0')))      # whole on its line
            shown.append(f"<b>{said}</b>" if look is self._look else
                         f'<a href="{look.key}" style="color: {colour}">{said}</a>')
        return f"<br>{html.escape(tr('Examples:'))} " + " \u00b7 ".join(shown)

    def changeEvent(self, event):  # noqa: N802 - Qt API
        super().changeEvent(event)
        if event.type() == QEvent.Type.PaletteChange and getattr(self, '_looks', ()):
            self.set_hint(self._hint)           # the links' colour is written in the message

    def take_focus(self, said: str) -> None:
        """Give the keyboard to the strip's main button and have a screen reader say *said* with
        it. Taken away first: a reader is told only of a focus that moves."""
        self._spoken = said
        button = self._describe()
        button.clearFocus()
        button.setFocus(Qt.FocusReason.OtherFocusReason)

    def _describe(self) -> QPushButton:
        """The step and its hint now, as the main button's description. Returns the button."""
        button = next((b for b in (self.btn_next, self.btn_news) if not b.isHidden()), self.btn_close)
        for other in (self.btn_next, self.btn_news, self.btn_close):
            other.setAccessibleDescription(f"{self._spoken} {self._hint}".strip() if other is button else "")
        return button

    # Esc ends the tour from inside the strip only. Accepting the override is what gives the strip
    # the key: Search and Parallels Search have Esc as a shortcut, to stop a search, and keep it
    # while the focus is anywhere else.
    def event(self, event):  # noqa: D102 - Qt API
        if event.type() == QEvent.Type.ShortcutOverride and event.key() == Qt.Key.Key_Escape:
            event.accept()
            return True
        return super().event(event)

    def keyPressEvent(self, event):  # noqa: N802 - Qt API
        if event.key() == Qt.Key.Key_Escape:
            self.closed.emit()
        else:
            super().keyPressEvent(event)


class WhatsNew(QObject):
    """The news on the main window: the bar, the tour and the window, and what each of them does."""

    def __init__(self, window):
        super().__init__(window)
        self._window = window
        self.news = News(window)
        self.bar, self.strip = WhatsNewBar(), TourStrip()
        self.bar.tour_requested.connect(lambda: self.take_tour())
        self.bar.window_requested.connect(self.open_window)
        self.bar.dismissed.connect(self._dismissed)
        self.bar.was_shown.connect(self.news.bar_was_shown)
        self.strip.previous_requested.connect(lambda: self._go(self._at - 1))
        self.strip.next_requested.connect(self._next)
        self.strip.window_requested.connect(self._back_to_the_window)
        self.strip.look_requested.connect(self._look_at)
        self.strip.closed.connect(self.finish)
        self._stops: list[Stop] = []        # of the tour, or the one place; [] while neither is on
        self._at = 0
        self._from_window = self._stays = False     # begun by "Show me", and still at the place it asked for
        self._looks: list[Look] = []        # the examples of the step that is on
        self._more = 0                      # new things the tour leaves to the window
        self._since: str | None = None      # what the window counted from when it was left
        self._place: show_me.Place | None = None
        self._home = self._opened = None    # the tab the tour began on, and the last one it opened
        self._focus = None                  # what had the keyboard before
        self._ring: show_me.Ring | None = None
        self._why = ""                      # what the ring said last
        self.examples = Examples(self)
        self.examples.changed.connect(lambda: self._explain(self._why))

    @property
    def pointing(self) -> bool:
        return bool(self._stops)

    # -- the bar --------------------------------------------------------------------------------
    def offer(self) -> None:
        """Show the bar if there is news to say today."""
        news = self.news.for_the_bar()
        if news:
            self.bar.show_news(len(news), self.news.since())
        new_controls.begin(self._window, self.news.shown())

    def _acknowledge(self) -> None:
        self.news.acknowledge()
        self._window.notices.drop(self.bar)

    def _dismissed(self) -> None:
        self._acknowledge()
        self._window._emit_feature_opened(feature_name='whats_new', action='dismiss')
        self._window._offer_startup_tip()       # it was not asked for under this line

    # -- the window -----------------------------------------------------------------------------
    def open_window(self, _checked: bool = False, since: str | None = None) -> None:
        """The What's New window, counting from *since* or from this user's version."""
        from desktop.whats_new_window import WhatsNewWindow
        self.finish()
        focus = QApplication.focusWidget()
        dialog = WhatsNewWindow(self._window, self.news.shown(), since or self.news.since())
        self._acknowledge()
        self._window._emit_feature_opened(feature_name='whats_new', action='window')
        dialog.exec()
        # Asked for in the window, begun once it is gone: a modal window keeps the focus.
        chosen, first, look, self._since = dialog.chosen, dialog.first, dialog.look, dialog.since()
        dialog.deleteLater()
        if first is not None:
            self._window._emit_feature_opened(feature_name='whats_new', action='show_me')
            self._begin(tour(chosen, len(chosen)), first=first, look=look, focus=focus)
        elif chosen:
            self.take_tour(chosen, focus)

    def _back_to_the_window(self) -> None:
        self.open_window(since=self._since)

    # -- the tour -------------------------------------------------------------------------------
    def take_tour(self, news: Sequence[Stop] | None = None, focus: QWidget | None = None) -> None:
        """Go round *news*, or what this user has not seen: at most a tour's worth of it. *focus*:
        what had the keyboard before the window it was asked for in."""
        found = list(news) if news else self.news.fresh()
        if not news:
            self._since = self.news.since()
        self._acknowledge()
        if not found:
            return
        self._window._emit_feature_opened(feature_name='whats_new', action='tour')
        stops = tour(found)
        self._begin(stops, more=len(found) - len(stops), focus=focus)

    def _begin(self, stops: list[Stop], *, first: Stop | None = None, look: Look | None = None, more: int = 0,
               focus: QWidget | None = None) -> None:
        """Go round *stops*. *first*: the one "Show me" asked for, with the others before and after it; at *look*,
        one of its examples, if that was asked for."""
        self.finish()
        self._stops, self._more, self._from_window = stops, more, first is not None
        self._home, self._opened = self._window.tabs.currentWidget(), None
        self._focus = QApplication.focusWidget() if focus is None else focus
        ring = show_me.ring_of(self._window)
        if ring is not self._ring:
            self._ring = ring
            ring.told.connect(self._explain)
        self._go(stops.index(first) if first else 0, look)
        self._stays = first is not None

    def _look_at(self, key: str) -> None:
        """Open one of the examples of the step that is on."""
        look = next((look for look in self._looks if look.key == key), None)
        if look is not None:
            self._window._emit_feature_opened(feature_name='whats_new', action='example')
            self._go(self._at, look)

    def _go(self, index: int, look: Look | None = None) -> None:
        """The step *index*, at its own place or at *look*, one of its examples."""
        if not 0 <= index < len(self._stops):
            return
        self._at, self._stays = index, False
        stop, total = self._stops[index], len(self._stops)
        news = "" if not self._from_window and index + 1 < total else tr("What's new") if not self._more else (
            tr("One more in What's new") if self._more == 1
            else tr("{n} more in What's new").format(n=self._more))
        self._looks = whats_new_gains.looks(stop.main)
        self.strip.show_step(stop, index, total, touring=total > 1 or not self._from_window, news=news,
                             looks=self._looks, look=look)
        show, state = (OF_LOOK[look.state], look.state) if look else (stop.show, stop.state)
        self._place = show_me.open_place(self._window, show, state)
        if not show.startswith(show_me.WINDOW + ':'):
            self._opened = self._window.tabs.currentWidget()
        if self._place is None:
            self._ring.leave()
            self._explain(NOT_IN_SIGHT)
        else:
            self.examples.bring(self._place, look)
            self._ring.point_at(self._place)
        title = in_language(stop.title, _lang())
        said = (tr("What's new, {index} of {total}: {title}").format(index=index + 1, total=total, title=title)
                if total > 1 else title)
        text = look and in_language(look.text, _lang()) or in_language(stop.text, _lang())
        self.strip.take_focus(f"{said}. {text}")

    def _explain(self, why: str) -> None:
        """*why* the control itself is not ringed, "" when it is."""
        self._why = why
        if self._stops:                         # else a tip's ring
            said = EXAMPLE_COMES if self.examples.coming and (why in WAITS or self.examples.chosen()) else why
            self.strip.set_hint(tr(said) if said else "")

    def _next(self) -> None:
        if self._at + 1 < len(self._stops):
            self._go(self._at + 1)
        else:
            self.finish()

    def finish(self) -> None:
        """End the tour: the ring and the strip go, and the user is back on the tab they began on,
        unless they have gone elsewhere since. The place "Show me" opened is where they asked to
        be: one who went no further stays there."""
        if not self._stops:
            return
        tabs, focus = self._window.tabs, self._focus
        put_back = not self._stays
        back = put_back and self._opened is not None and tabs.currentWidget() is self._opened
        self._stops, self._place, self._focus = [], None, None
        self._ring.leave()
        self.examples.leave()
        self._window.notices.drop(self.strip)
        if put_back:
            here = tabs.currentWidget()
            if self.examples.put_back() and tabs.currentWidget() is not here:
                self._window._set_active_tab(here)
        else:
            self.examples.keep()
        if back:
            self._window._set_active_tab(self._home)
        if focus is not None and not sip.isdeleted(focus) and focus.isVisible():
            focus.setFocus(Qt.FocusReason.OtherFocusReason)
