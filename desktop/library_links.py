# -*- coding: utf-8 -*-
"""Where a manuscript is on its library's own website: one address, or several (the sides of a Bodleian folio
and its volume; the items a Katz record is made of). For a button (``desktop/widgets::LibraryLinkButton``) and
for the Manuscript Viewer's menu of websites (``desktop/viewer_bars.py``)."""
from __future__ import annotations

from typing import Any, Callable, Mapping, Optional

from genizah_core import tr
from shared.codicological import get_bodleian_links
from shared.url_hosts import CAMBRIDGE_HOSTS, is_on_host

_NAMES = {"cambridge": "Cambridge", "oxford": "Oxford", "katz": "Katz Center", "manchester": "Manchester LUNA",
          "jts": "Princeton Digital Library"}


class LibraryLinks:
    """*several*: whether the record is of several addresses, chosen from a list; *name*: the library's."""

    def __init__(self) -> None:
        self.name, self.address, self.several = "", "", False
        self._part: Mapping = {}
        self._items: list = []
        self._shelfmark, self._images = "", []
        self._position: Optional[Callable[[], dict]] = None

    def set_record(self, meta: Mapping, *, part_meta: Optional[Mapping] = None, shelfmark: str = "",
                   provider: str = "", position: Optional[Callable[[], dict]] = None) -> None:
        """*position*: the page on screen (``get_bodleian_links``'s), asked for when the list opens."""
        provider = provider or meta.get("external_provider") or ""
        self._part = part_meta or meta.get("oxford_part_metadata") or {}
        self._items = meta.get("katz_component_links") or []
        self._shelfmark = shelfmark or meta.get("shelfmark") or ""
        self._images = meta.get("folio_images") or []
        self._position = position
        # The Cambridge URL has already passed the catalogue identity check.
        self.address = meta.get("external_url") or ""
        viewer: Mapping[str, Any] = meta.get("library_viewer_url") or {}
        if viewer.get("label") == "Katz Center":
            provider = "katz"
        if provider in ("manchester", "jts", "katz"):
            self.address = viewer.get("url") or self.address
        self.several = bool(self._part or self._items)
        if self.several:
            self.name = tr("Katz Center" if self._items else "Bodleian")
        else:
            if is_on_host(self.address, CAMBRIDGE_HOSTS):
                provider = "cambridge"
            self.name = tr(_NAMES.get(provider, "External Website"))
            if "cudl.lib.cam.ac.uk/iiif/" in self.address:
                self.address = self.address.replace("/iiif/", "/view/")

    def clear(self) -> None:
        self.set_record({})

    def links(self) -> list:
        """[(what it opens, its address)], as the page on screen has them now."""
        if not self.several:
            return [(self.name, self.address)] if self.address else []
        if self._items:
            return [(item["label"], item["url"]) for item in self._items]
        position = self._position() if self._position else {}
        urls = get_bodleian_links(self._part, self._shelfmark, folio_images=self._images, **position)
        if urls.get("current") in (urls.get("recto"), urls.get("verso")):
            urls.pop("current", None)
        part_url = self._part.get("direct_link")
        if part_url and part_url not in urls.values():
            urls["part"] = part_url
        labels = (("recto", "Recto"), ("verso", "Verso"), ("current", "Open in Bodleian Libraries"),
                  ("volume", "Whole volume"), ("part", "Bodleian part"))
        return [(tr(label), urls[key]) for key, label in labels if urls.get(key)]
