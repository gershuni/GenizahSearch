# -*- coding: utf-8 -*-
"""What is said when the image that was asked for has no transcription.

A manuscript opens on a page of the index, and only an image with a transcription has one: a link or a list
entry that names another image opens the page before it, or the first page
(shared/search_engine.py::SearchEngine.get_browse_page). A manuscript without any transcription opens on the
image itself, so nothing is said of it. Tests: tests/test_image_note.py.
"""
from __future__ import annotations

from typing import Any, Callable


def shown_instead(asked: Any, shown: Any, tr: Callable[[str], str]) -> str:
    """The note that image *shown* was opened when *asked* was named; '' when they are one image, or when no
    image was named."""
    try:
        asked, shown = int(asked), int(shown)
    except (TypeError, ValueError):
        return ''
    if asked < 1 or shown < 1 or asked == shown:
        return ''
    return tr('Image {n} has no transcription; image {shown} is shown.').format(n=asked, shown=shown)


__all__ = ['shown_instead']
