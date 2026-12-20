## P3 browse: In English the hidden page title widens the page by 48px
Where: `web/pages/browse.py` (`.browse-title-wrap { position: absolute !important; }` and the title's `w-full`)
Opened: 2026-12-20

The screen-reader title "Browse Manuscripts" is taken out of the column with `position: absolute`, but
keeps `w-full` from its heading wrapper, so its box is the width of the column's container measured
from where the column starts. In a left-to-right page it runs past the window's right edge: at
1440x900 on `/browse?sys_id=990000862190205171&lang=en` the document is 1,488px wide in a 1,432px
window, so the page scrolls sideways by 48px (measured 2026-12-20 on the live site and locally).
Hebrew is not affected: the box runs off the left edge, which does not scroll. Found during the
Browse light pass, which changes no layout. Fix sketch: `inset-inline: 0; width: auto` on the wrapper,
or clip it as a visually hidden element.
