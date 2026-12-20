## P3 web: In English the "How to cite" chip covers the foot of the side menu
Where: `web/citation_chip.py` (fixed, 14px from the bottom and from the inline start), `web/static/common.css` (`.sidebar-footer`)
Opened: 2026-12-17

The chip is fixed at the bottom corner on the inline-start side. The side menu is on the left in
both languages, so in Hebrew the chip is over the page (bottom right) and in English it is over
the menu (bottom left). Measured on the live site at 1440x900, English: the chip (x 14-118,
y 854-886) covers the "Light theme" button when the page opens, and parts of the "Accessibility
Statement" and "Privacy Policy" links once the page has scrolled. Scrolling the menu itself to its
end clears them (the footer has 56px of room for that), so nothing is unreachable, but a reader
has to know to scroll the menu. It happens whenever the window is shorter than about 1043px with
the full menu shown.

Fix sketch: put the chip on the side away from the menu in both languages (the inline end in
English), or give it a place in the menu's own foot on wide screens and keep the floating chip for
phones, where the menu is closed. The phone case (the chip on the last line of a page) was fixed
on 2026-12-17 with bottom padding (`tests/test_small_layout_faults.py`).
