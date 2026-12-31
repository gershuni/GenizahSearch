# -*- coding: utf-8 -*-
"""The pictures of the subjects Browse by Identification begins with, which both apps carry with them.

Fetches the first image of each subject's manuscript (``shared/catalog_start.py``: ``sample``, a manuscript of
the Katz Center) from the image server of the University of Pennsylvania Libraries, keeps the part worth
showing (``crop``) and writes it to ``shared/subject_pictures/``, where ``catalog_start.picture_file``
finds it. Run it after a subject, a sample or a crop is changed, and look at what it wrote:

    python scripts/build_subject_pictures.py            # those that have no file
    python scripts/build_subject_pictures.py --all      # all of them again
"""
from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from PyQt6.QtCore import QRectF, Qt  # noqa: E402

from desktop.widgets.shelfmark_tree_picker import _load_image  # noqa: E402
from shared import catalog_start  # noqa: E402
from shared.nli_crossref_service import katz_first_image  # noqa: E402

#: How wide a file is: a tile's width on a screen of twice the usual sharpness.
WIDTH, QUALITY = 640, 82


def build(choice) -> str:
    """Write the picture of *choice*; what went wrong, or ''."""
    left, top, right, bottom = choice.crop
    address = katz_first_image(choice.sample)
    image, _settled = _load_image(f"{address}/full/{round(WIDTH / (right - left))},/0/default.jpg" if address else "")
    if image is None:
        return "its image did not come"
    wide, tall = image.width(), image.height()
    piece = image.copy(QRectF(left * wide, top * tall, (right - left) * wide, (bottom - top) * tall).toAlignedRect())
    file = catalog_start.picture_file(choice)
    file.parent.mkdir(exist_ok=True)
    piece = piece.scaledToWidth(WIDTH, Qt.TransformationMode.SmoothTransformation)
    return "" if piece.save(str(file), "JPG", QUALITY) else "it could not be written"


def main() -> int:
    wanted = [c for c in catalog_start.SUBJECTS if "--all" in sys.argv[1:] or not catalog_start.picture_file(c).is_file()]
    failed = 0
    for choice in wanted:
        wrong = build(choice)
        failed += bool(wrong)
        size = "" if wrong else f"{catalog_start.picture_file(choice).stat().st_size:,} bytes"
        print(f"{choice.sample}  {choice.label}: {wrong or size}")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
