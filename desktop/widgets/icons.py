"""Drawn icons for the desktop's buttons and side menu: the website's set, in place of emoji.

Two kinds, as on the website:
- the site's drawings of its own tools (``shared/tool_drawings.py``), named ``"tool:<name>"``:
  ``"tool:search"``, ``"tool:puzzle"``...;
- Material Icons (``shared/material_icons.py``), by the website's name for the icon: ``"save"``,
  ``"comment"``... The outlined set, the website's: the weight of the tool drawings and of its
  side menu, so the two sit together.

``set_icon(button, name)`` gives a button its icon. The icon is painted when the button is drawn,
in the colour of the button's own label: its role's or marked look's (``desktop/theme.py``), or
the palette's, grey when the button is disabled. So it follows a switch between a light and a dark
window, and a role given later, without being set again. A button with a label gets a little room
between the icon and the label (inside the icon's box, on the label's side); an icon-only button
gets none.

Icons that point along the line of text (``MIRRORED``) are drawn mirrored in right-to-left, as
Material's guidelines ask; the tool drawings are drawn for Hebrew already and never mirror.

Settings > Display > Icons picks the style: Modern, these drawings, or Classic, the emoji the
buttons showed before (``CLASSIC``): the same engine paints each icon's emoji (``EMOJI_OF``) in
the same place, so labels, sizes and a row short of room behave the same in both. The style is
read when an icon is painted, so a switch needs only a repaint (``set_style``).
"""
from __future__ import annotations

import weakref

from PyQt6.QtCore import QByteArray, QEvent, QObject, QRectF, QSize, Qt
from PyQt6.QtGui import QColor, QFont, QIcon, QIconEngine, QPainter, QPalette, QPixmap
from PyQt6.QtSvg import QSvgRenderer
from PyQt6.QtWidgets import QApplication, QLabel

from desktop import theme
import genizah_core  # its load/save, looked up when called (tests patch them there)
from shared.material_icons import OUTLINE as MATERIAL
from shared.tool_drawings import DRAWINGS, LINE_WIDTH, RANDOM_FRAGMENT_ICON

TOOL_PREFIX = "tool:"
#: Material icons that point along the line of text: mirrored in right-to-left.
MIRRORED = frozenset({"send"})
#: The room between an icon and its label, as a share of the icon's side.
GAP_SHARE = 0.3

_renderers: dict[tuple[str, str], QSvgRenderer] = {}

#: The setting that picks the icons (Settings > Display > Icons).
STYLE_KEY = "icon_style"
#: Modern: the website's drawings, the default. Classic: the emoji the buttons showed before.
MODERN, CLASSIC = "modern", "classic"
#: Every style, in its order in Settings.
STYLES = (MODERN, CLASSIC)
#: Each style's name in Settings (a translation key).
STYLE_LABELS = {MODERN: "Modern", CLASSIC: "Classic"}

#: In the Classic style, what each icon showed before it was drawn: an emoji in its own colours, or
#: a symbol (\u2606, \u2630, \u2715) in the label's colour. A button that showed another one for
#: the same icon passes it to set_icon (``emoji=``).
EMOJI_OF = {
    RANDOM_FRAGMENT_ICON: "\U0001F3B2",
    "tool:search": "\U0001F50D", "tool:parallels": "\U0001F4DC", "tool:shelf": "\U0001F4D6",
    "tool:identification": "\U0001F5C2\uFE0F", "tool:lists": "\U0001F4CB",
    "tool:community": "\U0001F465", "tool:puzzle": "\U0001F9E9", "tool:joins": "\U0001F517",
    "tool:catalogue": "\U0001F4CB",
    "folder": "\U0001F4DA", "explore": "\U0001F9ED", "help_center": "\u2753",
    "keyboard": "\u2328\uFE0F", "new_releases": "\U0001F195", "settings": "\u2699\uFE0F",
    "arrow_upward": "\u2B06\uFE0F", "account_circle": "\U0001F464", "language": "\U0001F524",
    "home": "\U0001F3E0", "menu": "\u2630",
    "auto_stories": "\U0001F4D6", "visibility": "\U0001F441", "compare": "\U0001F441", "difference": "\u2260", "library_add": "\U0001F441\uFE0F",
    "image": "\U0001F5BC\uFE0F", "description": "\U0001F4C4", "info": "\u2139\uFE0F",
    "menu_book": "\U0001F4DA", "library_books": "\U0001F4DA", "straighten": "\U0001F4CF", "format_quote": "\u201C\u201D",
    "comment": "\U0001F4AC", "fact_check": "\U0001F4DD", "save": "\U0001F4BE", "send": "\U0001F4E4",
    "close": "\u2715", "edit": "\u270F\uFE0F", "delete": "\U0001F5D1\uFE0F",
    "star_border": "\u2606", "star": "\u2B50", "translate": "\U0001F310",
    "open_in_new": "\U0001F310", "content_copy": "\U0001F4CB", "link": "\U0001F517",
    "tune": "\u2699\uFE0F", "fullscreen": "\u26F6", "restart_alt": "\u21BA", "rotate_left": "\u21BA",
    "rotate_right": "\u21BB", "invert_colors": "\u25D1", "search": "\U0001F50D",
    "lightbulb": "\U0001F4DC", "help_outline": "\u2753", "note": "\U0001F4DD", "edit_note": "\U0001F4DD",
    "push_pin": "\U0001F4CC", "visibility_off": "\U0001F441", "check_circle": "\u2705",
    "cancel": "\u274C", "schedule": "\u23F3", "history": "\U0001F550",
    "radio_button_unchecked": "\u26AA", "pause": "\u23F8", "play_arrow": "\u25B6",
    "hourglass_top": "\u23F3",
    "add_link": "\U0001F517", "anchor": "\u2693", "swap_horiz": "\u21C4", "sync_alt": "\u21C4",
    "compare_arrows": "\u21C4", "thumb_up": "\U0001F44D", "thumb_down": "\U0001F44E",
    "lock": "\U0001F512", "print": "\U0001F5A8\uFE0F", "note_add": "\U0001F4C4", "publish": "\U0001F310",
    "crop": "\u2702", "crop_rotate": "\u27F3", "palette": "\U0001F3A8", "flip_to_front": "\u2B06", "flip_to_back": "\u2B07",
    "download": "\u2B07", "refresh": "\u21BB", "sell": "\U0001F3F7", "warning": "\u26A0",
    "highlight_alt": "\u25AD", "format_line_spacing": "\u2195", "brightness_6": "\u2600", "contrast": "\u25D0", "arrow_downward": "\u25BC",
    # Marks hold the page arrows to the side they point to: alone, right to left, they are mirrored.
    "chevron_left": "\u200E\u2039\u200E", "chevron_right": "\u200E\u203A\u200E",
    "skip_previous": "\u25C0", "skip_next": "\u25B6", "zoom_out": "\u2212", "zoom_in": "+",
    "expand_less": "\u25B4", "expand_more": "\u25BE", "space_bar": "\u2423",
}
#: A correction's status, as an icon and its own colour (the website's: version_selector.py,
#: corrections.py); none for the ink. Anything else is an empty circle.
STATUS_ICONS = {"draft": ("edit_note", None), "pending": ("schedule", theme.ICON_AMBER),
                "approved": ("check_circle", theme.ICON_GREEN), "rejected": ("cancel", theme.ICON_RED)}
#: A Community post's kind, as the website shows it (web/pages/community_parts.py).
KIND_ICONS = {"discovery": ("lightbulb", theme.LIST_STAR), "question": ("help_outline", theme.ICON_PURPLE),
              "identification": ("search", theme.ICON_GREEN), "note": ("note", None)}
#: An emoji's square, as a share of the icon's side (as the side menu drew its glyphs).
EMOJI_SHARE = 0.8
#: A disabled button's emoji: faded, since an emoji keeps its colours.
EMOJI_DISABLED_OPACITY = 0.45

_style: str | None = None


def style() -> str:
    """The icons in use, one of ``STYLES`` (Settings > Display > Icons), read once."""
    global _style
    if _style is None:
        try:
            value = genizah_core.load_app_config().get(STYLE_KEY, MODERN)
        except Exception:  # noqa: BLE001 - a preference, never worth an error
            value = MODERN
        _style = value if value in STYLES else MODERN
    return _style


def set_style(value: str, *, save: bool = True) -> None:
    """Switch every icon at once: each engine reads the style when it paints, so a repaint is
    all the windows need. *save* writes the setting; Cancel in Settings restores without."""
    global _style
    _style = value if value in STYLES else MODERN
    if save:
        genizah_core.save_app_config({STYLE_KEY: _style})
    app = QApplication.instance()
    if app is not None:
        for widget in app.allWidgets():
            widget.update()


def without_icon(text: str) -> str:
    """*text* without the emoji or symbol it begins with, and the space after it: for a label
    whose translation key carries the emoji it was shown with (``tr("💬 Comment")``). The key
    keeps it, so the wording in both languages stays as it was."""
    i = 0
    while i < len(text) and (ord(text[i]) >= 0x2190 and not text[i].isalnum()
                             or text[i] in "\ufe0f\u200d"):
        i += 1
    return text[i:].lstrip() if i else text


def known(name: str) -> bool:
    """Whether *name* is an icon this module draws."""
    if name.startswith(TOOL_PREFIX):
        return name[len(TOOL_PREFIX):] in DRAWINGS
    return name in MATERIAL


def svg_document(name: str, colour: str) -> str:
    """The icon *name* as an SVG document on the 24 x 24 grid, drawn in *colour*."""
    if name.startswith(TOOL_PREFIX):
        parts = []
        for d, filled in DRAWINGS[name[len(TOOL_PREFIX):]]:
            style = (f'fill="{colour}" stroke="none"' if filled else
                     f'fill="none" stroke="{colour}" stroke-width="{LINE_WIDTH}" '
                     'stroke-linecap="round" stroke-linejoin="round"')
            parts.append(f'<path d="{d}" {style}/>')
        body = "".join(parts)
    else:
        body = f'<path d="{MATERIAL[name]}" fill="{colour}" fill-rule="nonzero"/>'
    return f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 24 24">{body}</svg>'


def _renderer(name: str, colour: str) -> QSvgRenderer:
    key = (name, colour)
    renderer = _renderers.get(key)
    if renderer is None:
        document = svg_document(name, colour).encode("utf-8")
        renderer = _renderers[key] = QSvgRenderer(QByteArray(document))
    return renderer


def ink(owner, mode: QIcon.Mode, state: QIcon.State) -> QColor:
    """The colour of an icon on *owner* (a widget, or None) in *mode* and *state*."""
    disabled = mode == QIcon.Mode.Disabled
    if owner is not None:
        own = theme.icon_ink(owner, disabled=disabled, on=state == QIcon.State.On)
        if own is not None:
            return QColor(own)
        palette, role = owner.palette(), owner.foregroundRole()
    else:
        palette, role = QApplication.palette(), QPalette.ColorRole.ButtonText
    if mode == QIcon.Mode.Selected:                 # a highlighted menu item
        role = QPalette.ColorRole.HighlightedText
    group = QPalette.ColorGroup.Disabled if disabled else QPalette.ColorGroup.Normal
    return palette.color(group, role)


class DrawnIconEngine(QIconEngine):
    """Paints one drawn icon in its owner's label colour, at the size it is asked for."""

    def __init__(self, name: str, owner=None, colour: str | None = None, emoji: str | None = None):
        super().__init__()
        if not known(name):
            raise KeyError(f"no drawn icon {name!r}")
        self.name = name
        self.colour = colour
        self.emoji = emoji
        self._owner = weakref.ref(owner) if owner is not None else None

    def owner(self):
        return self._owner() if self._owner is not None else None

    def iconName(self):  # noqa: N802 - Qt API
        """The icon's name, as ``QIcon.name()`` gives it: which icon a button shows."""
        return self.name

    def paint(self, painter: QPainter, rect, mode, state):  # noqa: N802 - Qt API
        owner = self.owner()
        rtl = owner.isRightToLeft() if owner is not None else QApplication.isRightToLeft()
        side = min(rect.width(), rect.height())
        # The glyph on the box's far side from the label: its start (left, or right in RTL).
        # With no label (a row short of room shows the icon alone) it is centred in the box.
        if owner is not None and hasattr(owner, "text") and not owner.text():
            x = rect.x() + (rect.width() - side) / 2
        else:
            x = rect.x() + (rect.width() - side if rtl else 0)
        y = rect.y() + (rect.height() - side) / 2
        painter.save()
        painter.setRenderHint(QPainter.RenderHint.Antialiasing)
        if style() == CLASSIC:
            self._paint_emoji(painter, QRectF(x, y, side, side), mode, state, owner)
            painter.restore()
            return
        if rtl and self.name in MIRRORED:
            painter.translate(2 * x + side, 0)
            painter.scale(-1, 1)
        colour = (self.colour if self.colour and mode != QIcon.Mode.Disabled
                  else ink(owner, mode, state).name())
        _renderer(self.name, colour).render(painter, QRectF(x, y, side, side))
        painter.restore()

    def emoji_text(self) -> str:
        """What this icon shows in the Classic style."""
        return self.emoji or EMOJI_OF.get(self.name, "")

    def _paint_emoji(self, painter: QPainter, box: QRectF, mode, state, owner) -> None:
        font = QFont(owner.font()) if owner is not None else QFont()
        font.setPixelSize(max(1, round(box.height() * EMOJI_SHARE)))
        painter.setRenderHint(QPainter.RenderHint.TextAntialiasing)
        painter.setFont(font)
        painter.setPen(ink(owner, mode, state))        # a symbol's colour; an emoji keeps its own
        if mode == QIcon.Mode.Disabled:
            painter.setOpacity(EMOJI_DISABLED_OPACITY)
        painter.drawText(box, Qt.AlignmentFlag.AlignCenter, self.emoji_text())

    def pixmap(self, size: QSize, mode, state):  # noqa: N802 - Qt API
        return self.scaledPixmap(size, mode, state, 1.0)

    def scaledPixmap(self, size: QSize, mode, state, scale: float):  # noqa: N802 - Qt API
        pm = QPixmap(QSize(round(size.width() * scale), round(size.height() * scale)))
        pm.setDevicePixelRatio(scale)
        pm.fill(Qt.GlobalColor.transparent)
        painter = QPainter(pm)
        self.paint(painter, QRectF(0, 0, size.width(), size.height()).toRect(), mode, state)
        painter.end()
        return pm

    def clone(self):
        return DrawnIconEngine(self.name, self.owner(), self.colour, self.emoji)


def icon(name: str, owner=None, colour: str | None = None, emoji: str | None = None) -> QIcon:
    """The drawn icon *name*, coloured as *owner*'s label (the palette's with no owner), or in
    *colour* where it has one of its own (the list star), grey all the same when disabled. In
    the Classic style it shows *emoji*, or the one ``EMOJI_OF`` gives for *name*."""
    return QIcon(DrawnIconEngine(name, owner, colour, emoji))


def status_icon(status: str, owner=None, *, emoji: str | None = None, fallback: bool = True) -> QIcon:
    """A correction's *status* (``STATUS_ICONS``); another status is an empty circle, or no icon
    at all without *fallback*."""
    if status not in STATUS_ICONS and not fallback:
        return QIcon()
    name, colour = STATUS_ICONS.get(status, ("radio_button_unchecked", None))
    return icon(name, owner, colour, emoji)


#: A correction's status in words (``tr`` keys), for where its icon alone shows it.
STATUS_WORDS = {"draft": "Draft", "pending": "Pending", "approved": "Approved", "rejected": "Rejected"}


def status_word(status: str) -> str:
    """A correction's *status* in words, translated; "" for another status."""
    return genizah_core.tr(STATUS_WORDS[status]) if status in STATUS_WORDS else ""


def _say(target, word: str, text: str, index: int | None = None, *, said: bool = False) -> None:
    """*word* where an icon alone shows it, in either style (neither the drawn icon nor the emoji
    is read): as the tooltip, and before *text* in what assistive technology reads
    (``AccessibleTextRole``), unless *said*: *text* already begins by saying it. *target* is a list
    row, or a combo box whose item *index* it is."""
    if not word:
        return
    flat = " ".join(text.split())
    spoken = flat if said else f"{word}: {flat}"
    if index is None:
        target.setToolTip(word)
        target.setData(Qt.ItemDataRole.AccessibleTextRole, spoken)
    else:
        target.setItemData(index, word, Qt.ItemDataRole.ToolTipRole)
        target.setItemData(index, spoken, Qt.ItemDataRole.AccessibleTextRole)


def describe_status(target, status: str, text: str, index: int | None = None) -> None:
    """Say a correction's *status* in words where its icon alone shows it (``_say``). A chooser's
    label says it already: "Draft", or "Pending - name" (a name, not a title, follows the word)."""
    word = status_word(status)
    flat = " ".join(text.split())
    _say(target, word, text, index, said=bool(word) and (flat == word or flat.startswith(f"{word} - ")))


def describe_version(combo, index: int) -> None:
    """``describe_status`` for a version chooser's item *index* when it is a correction (its data's
    ``source``): as it is added, and again where the chooser is rebuilt around it."""
    data = combo.itemData(index)
    if isinstance(data, dict) and data.get("source") == "correction":
        describe_status(combo, data.get("status") or "", combo.itemText(index), index)


def status_item(status: str, text: str, *, emoji: str | None = None):
    """A list row for a correction: its status's icon before *text*, and the status in words for
    the tooltip and assistive technology (``describe_status``)."""
    from PyQt6.QtWidgets import QListWidgetItem
    item = QListWidgetItem(status_icon(status, emoji=emoji), text)
    describe_status(item, status, text)
    return item


def kind_icon(kind: str, owner=None) -> QIcon:
    """A Community post's *kind* (``KIND_ICONS``); an unknown kind is a discovery."""
    name, colour = KIND_ICONS.get(kind, KIND_ICONS["discovery"])
    return icon(name, owner, colour)


#: A Community post's kind in words (``tr`` keys: the Community filter's own), as ``kind_icon``.
KIND_WORDS = {"discovery": "Discovery", "question": "Question", "identification": "Identification",
              "note": "Note"}


def kind_item(kind: str, text: str, *, marks=()):
    """A Community row: its *kind*'s icon before *text*, and the kind in words for the tooltip and
    assistive technology (``_say``), which the icon alone does not give; an unknown kind is a
    discovery, as its icon. *marks* (words: pinned, hidden) go before *text* in brackets, where a
    long title cannot push them out of sight (a row is cut at its end), and into the tooltip after
    the kind (the 📌 they replaced stood before the title)."""
    from PyQt6.QtWidgets import QListWidgetItem
    shown = "".join(f"[{mark}] " for mark in marks) + text
    item = QListWidgetItem(kind_icon(kind), shown)
    word = genizah_core.tr(KIND_WORDS.get(kind, KIND_WORDS["discovery"]))
    _say(item, word, shown)
    if marks:
        item.setToolTip(", ".join([word, *marks]))
    return item


def list_item(text: str, name: str, *, colour: str | None = None, emoji: str | None = None):
    """A list row with the drawn icon *name* before *text*."""
    from PyQt6.QtWidgets import QListWidgetItem
    item = QListWidgetItem(icon(name, None, colour, emoji), text)
    return item


def icon_side(widget) -> int:
    """An icon's side beside *widget*'s label: the height of its text."""
    return max(12, widget.fontMetrics().height())


def set_icon(button, name: str, *, label: bool | None = None, colour: str | None = None,
             emoji: str | None = None, side: int | None = None) -> None:
    """Give *button* the drawn icon *name*, sized to its text, with room before its label. *label*
    says whether it shows one; left out, whether it has text now (a button whose text comes
    later says ``label=True``). *emoji*: what it showed before, where that is not ``EMOJI_OF``'s.
    *side*: the icon's side, where it is not the text's height (the corner's icon-only buttons),
    in pixels at the first level of the 9 pt base.

    The icon follows the text size (Settings > Text size, desktop/theme.py): it is sized again
    whenever the button's font changes, and a *side* given grows as a fixed size does
    (``theme.follow_text_size``). A fixed size that follows the text, given before the icon,
    is measured again with the icon in it."""
    labelled = bool(button.text()) if label is None else label
    button.setIcon(icon(name, button, colour, emoji))
    button.setProperty(_SIDE, side or 0)
    button.setProperty(_LABELLED, labelled)
    _size_icon(button)
    global _follower
    if _follower is None:
        _follower = _FollowText()
    button.installEventFilter(_follower)            # Qt keeps one copy of a filter installed again
    if not labelled:
        name_from_tooltip(button)
    theme.refit(button)


#: On a button ``set_icon`` gave an icon (dynamic properties): the side it was given (0: its
#: text's height) and whether it shows a label.
_SIDE, _LABELLED = "_icons_side", "_icons_labelled"


def _size_icon(button) -> None:
    given = button.property(_SIDE) or 0
    offset = button.property(theme.TEXT_OFFSET_PROPERTY) or 0.0
    side = round(given * theme.text_grown(offset)) if given else icon_side(button)
    gap = round(side * GAP_SHARE) if button.property(_LABELLED) else 0
    if button.iconSize() != QSize(side + gap, side):
        button.setIconSize(QSize(side + gap, side))


class _FollowText(QObject):
    """Sizes a button's icon again when its font changes (``set_icon``): its text's size was
    changed (Settings > Text size), and its icon was sized to the text it had."""

    def eventFilter(self, obj, event):  # noqa: N802 - Qt's name
        if event.type() == QEvent.Type.FontChange and obj.property(_LABELLED) is not None:
            _size_icon(obj)
        return False


_follower: _FollowText | None = None


#: The name ``name_from_tooltip`` gave a button (a dynamic property): one its own code set is kept.
_NAMED = "_icons_accessible_name"


class _TooltipNamer(QObject):
    """Names an icon-only button again whenever its tooltip changes (``name_from_tooltip``)."""

    def eventFilter(self, obj, event):  # noqa: N802 - Qt's name
        if event.type() == QEvent.Type.ToolTipChange:
            _name_from_tooltip(obj)
        return False


_namer: _TooltipNamer | None = None


def _name_from_tooltip(button) -> None:
    ours = button.property(_NAMED) or ""
    name = button.accessibleName()
    if name and name != ours:
        return                                  # named by its own code
    want = "" if button.text() else button.toolTip()
    if want != name:
        button.setAccessibleName(want)
    button.setProperty(_NAMED, want)


def name_from_tooltip(button) -> None:
    """An icon-only button has no name for assistive technology: Qt reads its tooltip as the
    description, its label as the name. Its tooltip is its name, now and whenever the tooltip
    changes (it is often set after the icon), until it shows a label again; a name its own code
    gave it is kept. ``set_icon`` calls it for each button without a label, the overflow row for
    each it shrinks to its icon and back."""
    global _namer
    if _namer is None:
        _namer = _TooltipNamer()
    button.installEventFilter(_namer)            # Qt keeps one copy of a filter installed again
    _name_from_tooltip(button)


class IconLabel(QLabel):
    """A label that begins with a drawn icon: a comment's author, a post's votes, a pinned mark. The
    icon has the height of the label's text and its colour (or *colour*), at the label's start, with
    room before the text; with no text the label is the icon alone, which *tip* says in words, as the
    tooltip and the name assistive technology reads. It follows the label's font, style sheet and
    direction, and shows *emoji* (or ``EMOJI_OF``'s) in the Classic style, as a button's does."""

    def __init__(self, name: str, text: str = "", parent=None, *, colour: str | None = None,
                 emoji: str | None = None, tip: str = ""):
        super().__init__(text, parent)
        self._colour = colour
        self._icon = icon(name, self, colour, emoji)
        self._say(tip)
        self._make_room()

    def _roomy(self, hint: QSize) -> QSize:
        """*hint* with room for the icon, which QLabel's own lacks for a label with no text."""
        side = icon_side(self)
        return hint.expandedTo(QSize(side, side) + self.size() - self.contentsRect().size())

    def sizeHint(self) -> QSize:  # noqa: N802 - Qt API
        return self._roomy(super().sizeHint())

    def minimumSizeHint(self) -> QSize:  # noqa: N802 - Qt API
        return self._roomy(super().minimumSizeHint())

    def _say(self, tip: str) -> None:
        self._tip = tip
        self.setToolTip(tip)
        self.setAccessibleName(f"{tip}: {self.text()}" if tip and self.text() else tip)

    def icon(self) -> QIcon:
        return self._icon

    def change(self, name: str, tip: str = "") -> None:
        """Another icon, in the same colour, and what it says (a badge that depends on the record)."""
        self._icon = icon(name, self, self._colour)
        self._say(tip)
        self.update()

    def setText(self, text: str) -> None:  # noqa: N802 - Qt API
        super().setText(text)
        self._say(self._tip)
        self._make_room()

    def _make_room(self) -> None:
        """The words start past the icon, at the label's own start: a QLabel puts Latin words in a
        right-to-left window at the far end, away from it."""
        side = icon_side(self)
        start = Qt.AlignmentFlag.AlignRight if self.isRightToLeft() else Qt.AlignmentFlag.AlignLeft
        self.setAlignment(start | Qt.AlignmentFlag.AlignAbsolute | Qt.AlignmentFlag.AlignVCenter)
        self.setIndent(side + (round(side * GAP_SHARE) if self.text() else 0))     # from the text's start

    def changeEvent(self, event):  # noqa: N802 - Qt API
        super().changeEvent(event)
        if event.type() in (QEvent.Type.FontChange, QEvent.Type.StyleChange, QEvent.Type.LayoutDirectionChange):
            self._make_room()

    def paintEvent(self, event):  # noqa: N802 - Qt API
        super().paintEvent(event)
        side = icon_side(self)
        inside = self.contentsRect()               # the style sheet's padding and border left out
        x = inside.right() + 1 - side if self.isRightToLeft() else inside.x()
        box = QRectF(x, inside.y() + (inside.height() - side) / 2, side, side)
        mode = QIcon.Mode.Normal if self.isEnabled() else QIcon.Mode.Disabled
        painter = QPainter(self)
        self._icon.paint(painter, box.toRect(), Qt.AlignmentFlag.AlignCenter, mode)
        painter.end()


#: An icon-only button in a table row: the side of its icon, in its 28 x 24 box.
ROW_ICON_SIDE = 16


def set_row_icon(button, name: str, *, colour: str | None = None, emoji: str | None = None) -> None:
    """An icon-only button in a results table's row (``_create_action_button``). *emoji*: what it
    shows in the Classic style, where that is not ``EMOJI_OF``'s."""
    button.setIcon(icon(name, button, colour, emoji))
    button.setIconSize(QSize(ROW_ICON_SIDE, ROW_ICON_SIDE))
    name_from_tooltip(button)


#: The search history's star in the Classic style, by saved: the ☆ / ★ it showed before, text glyphs
#: (not emoji), so they take the row's colour.
HISTORY_STARS = {False: "\u2606", True: "\u2605"}


def show_star(button, in_list: bool, *, row: bool = False, describe: bool = True,
              amber: bool = True) -> None:
    """The list star, hollow, or full once the page is in a list; amber, as on the website. Its
    look alone is not read (the ☆ / ⭐ it replaced were text): *describe* says "In List" as the
    button's description for assistive technology while the page is in one; out of a list the
    description is its tooltip again (Qt's own), "Add to List". The search history's star, which
    says saved, not listed, and whose tooltip says which, passes ``describe=False``, and
    ``amber=False``: its row's style sheet colours it (gold when saved, grey when not, white on the
    highlighted row), as it coloured the ★ / ☆ it replaced; in the Classic style it is that ★ / ☆
    again, text that takes the row's colour (the list star's ⭐ is an emoji, in its own colours)."""
    name = "star" if in_list else "star_border"
    colour = theme.LIST_STAR if amber else None
    emoji = None if amber else HISTORY_STARS[bool(in_list)]
    if row:
        set_row_icon(button, name, colour=colour, emoji=emoji)
    else:
        set_icon(button, name, label=True, colour=colour, emoji=emoji)
    if describe:
        button.setAccessibleDescription(genizah_core.tr("In List") if in_list else "")
