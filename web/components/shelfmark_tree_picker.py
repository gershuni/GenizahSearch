# -*- coding: utf-8 -*-
"""The web "Pick from the shelf" dialog: library, collection, volume, shelfmark, as FGP's
"find a fragment" screen has them.

Columns on a wide screen -- the last three levels of the path and the shelfmarks of the node
chosen last -- and one level at a time on a phone (the same panels; the CSS shows only the
last). Every column has a filter box and counts; a level with a single child is passed through.
The breadcrumb goes back to any level.

The contract, which the desktop widget keeps too: ``on_pick`` receives
``{sys_id, shelfmark, placement_id}``; ``start`` is a ``sys_id``, a placement id, a node id or a
typed prefix (``shared.shelfmark_tree_view.start_at``). Single choice: a click (or
Enter / Space) on a shelfmark selects it, shown chosen, and the foot's button ("Open", or the
host's own words) picks it and closes the dialog; a double click, or Enter on the selected one, is
that button. Closing the dialog otherwise is "cancel".

The pane at the end side of the columns (below them on a phone) shows the shelfmark
clicked last, in either mode, and what the manuscript has: ``shared.shelfmark_tree_details`` off the
loop, its thumbnail after the text, then what only the community database knows (its joins, its
public comments). Labelled fields -- the shelfmark and its other shelfmarks, the title, the
text of every page in a box that scrolls, the field lines (``field_lines``), the joins and the links
(the links right under the shelfmark on a phone). A join is a link that takes the dialog to that
shelfmark, and has a box that chooses it as its box in the list would, turning the multiple choice
on in a picker that has it. A shelfmark's row has its signs (``shared.shelfmark_tree_signs``: PGP, a
scholarly transcription, a join), read once off the loop: rows are drawn without them until then.
A shelfmark's tooltip has its title (``leaf_tooltip``) and names its signs.

Multiple choice: a box on every shelfmark, "Select all in <node>" over a
node's shelfmarks (a box on every node below the libraries too only with ``node_boxes``: the
search's exclusions), a chips bar with "+N more", a running count, Clear, Add to List
and one confirm. What is chosen is a
``shared.shelfmark_tree_selection.Selection`` kept per reader and purpose until applied or cleared
(``web/shelf_selection_store.py``); the host gets ``on_confirm(entries, label)``.

Data comes from ``shared.shelfmark_tree_service`` off the event loop; ``service`` is the one
``web.shelfmark_tree_assets.shelf_tree_service()`` answers (the caller checks it is served). What
the columns hold is ``shared.shelfmark_tree_columns.load_view``, which the desktop widget draws too;
this file only draws it.
"""
from __future__ import annotations

import asyncio
import html
import inspect
import json
import logging
import re
from typing import Any, Callable, Optional

from nicegui import background_tasks, run, ui

from shared.best_text import BestTexts, page_of_image
from shared.shelfmark_tree_columns import (NODE_ROWS, WIDE_COLUMNS, leaf_in_view, leaf_tooltip, load_view,
                                           passed_through, settle)
from shared.shelfmark_tree_details import add_joins, field_lines, is_microfilm, item_details, opening_image
from shared.shelfmark_tree_limits import chip_name, chosen_text, limit_for, refusal_message
from shared.shelfmark_tree_rows import (
    COLUMNS, DETAILS_KEY, HEADER_TIPS, SIZE_LABELS, SIZES, STORAGE_KEY, choice_value, details_shown, folds_columns,
    every_images, normal_size, normal_view, read_choice, read_every, row_details, shown_columns, wanted,
)
from shared.shelfmark_tree_selection import ALL, DIRECT, NODE, Chip, Selection, members_function, scope_for
from shared.shelfmark_tree_signs import SIGN_LABELS, shelf_signs, signs_text
from shared.shelfmark_tree_view import CRUMB_SEP, PAGE_SIZE, direct_index, display_name, place_of, start_at
from web import shelf_selection_store as store
from web.auth_state import GlobalAuthState
from web.components.shelf_selection_lists import save_selection_as_list
from web.components.typography import h3
from web.safe_storage import safe_user_get, safe_user_set
from web.translations import get_language, is_rtl, tr

logger = logging.getLogger(__name__)

_CSS = """
.stp-switch { flex: 0 0 auto; white-space: nowrap; }
.stp-switch .q-toggle__label { white-space: nowrap; }
.stp-card { width: min(1500px, 96vw); max-width: 96vw; height: min(86vh, 900px); display: flex;
  flex-direction: column; padding: 14px 16px; gap: 8px; }
/* the columns, then the pane of the shelfmark clicked last at the end side (left in Hebrew; DX25) */
.stp-main { flex: 1 1 auto; min-height: 0; display: flex; gap: 10px; }
.stp-body { flex: 1 1 auto; min-width: 0; min-height: 0; display: flex; gap: 10px; overflow: hidden; }
.stp-details { flex: 0 1 340px; min-width: 260px; min-height: 0; overflow: hidden; display: flex; flex-direction: column;
  gap: 8px; padding-inline-start: 10px; border-inline-start: 1px solid var(--border-light, #d5d8de);
  color: var(--text-primary, #1d2129); font-size: 13px; }
/* the shelfmark between the arrows to its neighbours, in place while the rest scrolls and is drawn again:
   an arrow pressed several times stays under the mouse */
.stp-d-head { flex: none; display: flex; align-items: center; gap: 4px; }
.stp-d-head > .stp-d-name { flex: 1 1 auto; min-width: 0; }
.stp-d-head .q-btn { flex: none; }
.stp-d-body { flex: 1 1 auto; min-height: 0; overflow-y: auto; display: flex; flex-direction: column; gap: 8px; }
.stp-d-thumb img { display: block; max-width: 100%; max-height: 240px; object-fit: contain; border-radius: 6px;
  background: var(--bg-tertiary, #f3f5f8); }
/* the picture, zoomable (_ZOOM_JS): the box is the fitted picture's size, the zoomed picture moves in it */
.stp-d-zoom { width: fit-content; max-width: 100%; margin: 0 auto; overflow: hidden; border-radius: 6px;
  touch-action: none; }
.stp-d-zoom > img { transform-origin: 0 0; user-select: none; -webkit-user-drag: none; }
.stp-d-zoom.stp-zoomed { cursor: grab; }
.stp-d-zoom.stp-zoomed:active { cursor: grabbing; }
.stp-d-ibar { display: flex; align-items: center; gap: 2px; }
.stp-d-ibar > .stp-d-pnav { flex: 1 1 auto; }
/* the quick look (_LOOK_JS): one shelfmark's picture filling the window, its bar above it. A card lines its
   children up at the start: here they stretch, the bar across, the picture's place under it */
.stp-look { width: 100vw; max-width: 100vw !important; height: 100vh; max-height: 100vh !important; display: flex;
  flex-direction: column; align-items: stretch !important; gap: 0; padding: 0 !important; border-radius: 0 !important; }
.stp-look-bar { display: flex; align-items: center; gap: 12px; flex: 0 0 auto; padding: 6px 12px;
  border-bottom: 1px solid var(--border-light, #d5d8de); background: var(--bg-primary, #fff); }
.stp-look-head, .stp-look-tools { flex: 1 1 0; min-width: 0; display: flex; align-items: center; gap: 2px; }
.stp-look-tools { justify-content: flex-end; }
.stp-look-mid { flex: 0 0 auto; }
.stp-look-name { min-width: 0; display: flex; flex-direction: column; padding: 0 4px; line-height: 1.25; }
.stp-look-title { font-size: 17px; font-weight: 600; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
.stp-look-where, .stp-look-plabel { font-size: 12.5px; color: var(--text-secondary, #5b6270); white-space: nowrap;
  overflow: hidden; text-overflow: ellipsis; }
.stp-look-choose, .stp-look-act { margin-inline-start: 8px; }
.stp-look-stage { flex: 1 1 auto; min-height: 0; display: flex; align-items: center; justify-content: center;
  overflow: hidden; padding: 12px; background: var(--bg-tertiary, #eef0f3); position: relative; }
/* no picture yet: nothing drawn (never a broken image's frame); waiting: the picture at hand blurred, a
   spinner over the place */
.stp-look-zoom:has(> img:not([src])) { visibility: hidden; }
.stp-look-zoom > img { transition: filter .25s; }
.stp-look-wait .stp-look-zoom > img { filter: blur(3px); }
.stp-look-spin { position: absolute; top: 50%; left: 50%; transform: translate(-50%, -50%); display: none;
  padding: 10px; border-radius: 50%; background: rgba(255, 255, 255, .8); pointer-events: none; }
.stp-look-wait .stp-look-spin { display: block; }
.stp-look-zoom { margin: 0; border-radius: 4px; box-shadow: 0 1px 6px rgba(0, 0, 0, .18); }
/* its size set by _LOOK_JS (fitted to its place, the narrow first picture too); until then, within it */
.stp-look-zoom > img { display: block; max-width: calc(100vw - 24px); max-height: calc(100vh - 90px); }
.stp-look-none { font-size: 15px; color: var(--text-secondary, #5b6270); }
.stp-look-off { display: none !important; }
/* labelled fields, one under the other, each spotted by its label (round 4) */
.stp-d-text { display: flex; flex-direction: column; gap: 8px; min-width: 0; }
.stp-d-field { display: flex; flex-direction: column; gap: 2px; min-width: 0; }
/* a Latin line keeps its own direction but lines up with the page's (right in Hebrew) */
.stp-card[dir="rtl"] :is(.stp-d-field, .stp-d-lines) > * { text-align: right; }
.stp-card[dir="ltr"] :is(.stp-d-field, .stp-d-lines) > * { text-align: left; }
.stp-d-sm { font-size: 16px; font-weight: 600; overflow-wrap: anywhere; }
.stp-d-cap { font-size: 12px; font-weight: 600; color: var(--text-secondary, #5b6270); }
/* the text as stored, every page, each under its number: read-only, scrolled in its own box */
.stp-d-textbox { max-height: calc(11 * 1.5em + 12px); overflow-y: auto; font-size: 13px; line-height: 1.5;
  padding: 6px 8px; border: 1px solid var(--border-light, #d5d8de); border-radius: 6px;
  background: var(--bg-tertiary, #f3f5f8); }
.stp-d-textbox:focus-visible { outline: 2px solid #1f5fbf; outline-offset: 1px; }
.stp-d-page { font-size: 11px; font-weight: 600; color: var(--text-secondary, #5b6270); margin-top: 6px; }
.stp-d-page:first-child { margin-top: 0; }
/* a page's text lines up with its own direction (Hebrew to the right in an English page) */
.stp-card .stp-d-textbox .stp-d-pagetext { unicode-bidi: plaintext; white-space: pre-wrap; overflow-wrap: anywhere; text-align: start; }
.stp-d-lines { display: flex; flex-direction: column; gap: 3px; }
.stp-d-lines b { font-weight: 600; }
.stp-d-join { display: flex; align-items: center; gap: 6px; min-width: 0; }
.stp-d-join > a { color: #1f5fbf; cursor: pointer; overflow-wrap: anywhere; }
[data-theme="dark"] .stp-d-join > a { color: #93c5fd; }
.stp-d-src { font-size: 11px; color: var(--text-secondary, #5b6270); flex: none; }
.stp-d-links { display: flex; flex-wrap: wrap; gap: 4px 12px; }
.stp-d-links a { color: #1f5fbf; }
[data-theme="dark"] .stp-d-links a { color: #93c5fd; }
.stp-tip { white-space: pre-line; }
/* the signs on a shelfmark's row: PGP and a scholarly transcription as in the search's results (their
   green and amber written out: the site's theme names no such colours for the dark theme), a join */
.stp-row > .stp-sm { min-width: 0; }
.stp-signs { flex: none; display: inline-flex; align-items: center; gap: 3px; margin-inline-start: auto; }
.stp-sign-pgp { font-size: 10px; line-height: 16px; padding: 0 5px; border-radius: 4px; font-weight: 600;
  background: #dcfce7; color: #15803d; }
[data-theme="dark"] .stp-sign-pgp { background: rgba(34, 197, 94, .18); color: #86efac; }
.stp-sign-icon { font-size: 16px; }
.stp-sign-edition { color: #b45309; }
[data-theme="dark"] .stp-sign-edition { color: #fbbf24; }
.stp-sign-join { color: var(--text-secondary, #5b6270); }
.stp-row.stp-on .stp-sign-icon { color: #fff; }
/* the pane below the columns where both would not fit side by side */
/* the details pane hidden by the reader (its button in the header): the shelfmarks take its room. A
   phone folds the pane its own way (the bar under the list), so there the button is not shown */
@media (min-width: 901px) { .stp-main.stp-pane-hidden > .stp-details { display: none; } }
@media (max-width: 900px) { .stp-pane-toggle { display: none; } }
.stp-pane-toggle[aria-pressed="false"] { opacity: .6; }
.stp-d-jhead { display: flex; align-items: center; gap: 6px; }
/* the manuscript's other images, under its picture */
.stp-d-pnav { display: flex; align-items: center; justify-content: center; gap: 4px; font-size: 12px; }
@media (max-width: 1180px) {
  .stp-main { flex-direction: column; }
  .stp-details { flex: 0 0 auto; max-height: 34%; min-width: 0;
    padding-inline-start: 0; border-inline-start: 0; border-top: 1px solid var(--border-light, #d5d8de); padding-top: 8px; }
  .stp-d-body { flex-direction: row; align-items: flex-start; }
  .stp-d-name .stp-d-cap { display: none; }
  .stp-d-thumb { flex: 0 0 120px; }
  .stp-d-thumb img { max-height: 160px; }
  .stp-d-text { flex: 1 1 auto; }
  .stp-d-textbox { max-height: calc(7 * 1.5em + 12px); }
}
.stp-col { flex: 0 1 220px; min-width: 160px; display: flex; flex-direction: column; gap: 6px; }
.stp-col.stp-libs { flex: 0 1 270px; min-width: 200px; }
.stp-col > * { flex: none; }
.stp-col > .stp-list { flex: 1 1 auto; }
.stp-leaves { flex: 1 1 auto; min-width: 280px; }
.stp-list { flex: 1 1 auto; min-height: 0; overflow-y: auto; border: 1px solid var(--border-light, #d5d8de);
  border-radius: 8px; background: var(--bg-primary, #fff); color: var(--text-primary, #1d2129); }
.stp-grid { display: grid; align-content: start;
  grid-template-columns: repeat(auto-fill, minmax(min(100%, var(--stp-leaf, 140px)), 1fr)); }
.stp-row { display: flex; justify-content: space-between; gap: 8px; align-items: center; padding: 7px 10px;
  cursor: pointer; border-bottom: 1px solid var(--border-light, #eef0f3); min-height: 40px; }
.stp-row:hover { background: var(--bg-tertiary, #f3f5f8); }
.stp-row.stp-on { background: #1f5fbf; color: #fff; }
.stp-row.stp-on .stp-count { color: #fff; }
.stp-count { color: var(--text-secondary, #5b6270); font-size: 12px; flex: none; }
.stp-sep { padding: 6px 10px; font-size: 12px; font-weight: 600; color: var(--text-secondary, #5b6270);
  background: var(--bg-tertiary, #f3f5f8); }
.stp-sm { direction: ltr; unicode-bidi: isolate; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
.stp-name { min-width: 0; overflow: hidden; display: -webkit-box; -webkit-line-clamp: 2; -webkit-box-orient: vertical;
  line-height: 1.25; overflow-wrap: anywhere; }
/* a library's name is never cut: it wraps to as many lines as it needs (a phone has no tooltip) */
.stp-libs .stp-name { display: block; -webkit-line-clamp: unset; overflow: visible; }
.stp-link { font-style: italic; }
.stp-path { font-size: 11px; color: var(--text-secondary, #5b6270); }
.stp-row.stp-on .stp-path { color: #e5edf9; }
.stp-title { font-weight: 600; font-size: 13px; color: var(--text-primary, #1d2129); }
.stp-crumbs { display: flex; flex-wrap: wrap; align-items: center; gap: 4px; font-size: 13px; }
.stp-crumbs a { color: #1f5fbf; cursor: pointer; }
/* the site's dark theme: the variables above follow it; a link needs a lighter blue to be read */
[data-theme="dark"] .stp-crumbs a { color: #93c5fd; }
.stp-back { display: none; }
/* one level at a time wherever the columns would not fit whole: the library column, two more and the
   shelfmarks (200 + 160 + 160 + 280, three gaps of 10, padding 2 x 16 = 862) in a card of 96vw */
@media (max-width: 900px) {
  .stp-card { width: 100vw; max-width: 100vw; height: 100vh; border-radius: 0; padding: 10px 12px; }
  .stp-body { flex-direction: column; overflow-y: auto; }
  .stp-details { max-height: 30%; }
  /* a phone: the links right under the shelfmark, in sight without scrolling the pane */
  .stp-d-text > *, .stp-d-f-text { order: 2; }
  .stp-d-text > .stp-d-f-links { order: 1; }
  .stp-d-thumb { flex: 0 0 72px; }
  .stp-d-thumb img { max-height: 110px; }
  .stp-d-textbox { max-height: calc(6 * 1.5em + 12px); }
  .stp-body > .stp-panel:not(.stp-phone) { display: none; }
  /* every column fills the height: the libraries' own width rule (270px) is a height here */
  .stp-col, .stp-col.stp-libs { flex: 1 1 auto; min-height: 220px; }
  .stp-grid { grid-template-columns: 1fr; }
  .stp-back { display: inline-flex; }
}
/* A phone (owner, 2026-11-23): the list gets the screen. Adding to the Reading Desk left it two rows
   between the crumbs on three lines, the level named twice more, a hint, the pane and a two-line foot. */
@media (max-width: 900px) {
  /* the whole screen: Quasar keeps 24px around a dialog and 48px off its height */
  .q-dialog__inner--minimized:has(> .stp-card) { padding: 0; }
  .q-dialog__inner--minimized > .stp-card { height: 100vh; height: 100dvh; max-height: 100vh; max-height: 100dvh;
    gap: 6px; }
  /* the crumbs on one line, scrolled to their end (the level shown: _CRUMBS_END_JS) */
  .stp-crumbs { flex: none; flex-wrap: nowrap; overflow-x: auto; white-space: nowrap; scrollbar-width: none;
    min-height: 32px; }
  .stp-crumbs::-webkit-scrollbar { display: none; }
  .stp-crumbs > * { flex: none; }
  /* ... the back arrow stays at the line's start while the crumbs scroll under it */
  .stp-crumbs > .stp-back { position: sticky; inset-inline-start: 0; z-index: 1;
    background: var(--bg-card, #fff); }
  /* the chips bar only with chips: alone, its hint is a line the list needs */
  .stp-chips:has(> .stp-hint) { display: none; }
  /* the shelfmarks: the filter and the view switch on one line, the column's title gone (below) */
  .stp-col.stp-leaves { display: grid; grid-template-columns: minmax(0, 1fr) auto;
    grid-template-rows: auto auto minmax(0, 1fr); gap: 6px; }
  .stp-leaves > .stp-lhead { display: contents; }
  .stp-leaves > .stp-lhead > .stp-title { display: none; }
  .stp-leaves > .stp-lhead > .stp-views { grid-row: 1; grid-column: 2; }
  .stp-leaves > .stp-filter { grid-row: 1; grid-column: 1; }
  .stp-leaves > .stp-whole { grid-row: 2; grid-column: 1 / -1; }
  .stp-leaves > .stp-list { grid-row: 3; grid-column: 1 / -1; }
  /* the thumbnails: their switches (size, images) do not fit beside the filter, so they stand over it */
  .stp-col.stp-leaves[data-view="gallery"] { grid-template-columns: minmax(0, 1fr);
    grid-template-rows: auto auto auto minmax(0, 1fr); }
  .stp-leaves[data-view="gallery"] > .stp-lhead > .stp-views { grid-row: 1; grid-column: 1; flex-wrap: wrap; row-gap: 4px; }
  .stp-leaves[data-view="gallery"] > .stp-filter { grid-row: 2; grid-column: 1; }
  .stp-leaves[data-view="gallery"] > .stp-whole { grid-row: 3; }
  .stp-leaves[data-view="gallery"] > .stp-list { grid-row: 4; }
  .stp-views .q-btn-group .q-btn { font-size: 12px; white-space: nowrap; }
  /* the pane: one line under the list (the shelfmark and Details), opened over the list by its button */
  .stp-main { position: relative; gap: 0; }
  .stp-main:not(.stp-pane-open) > .stp-details { display: none; }
  .stp-main.stp-pane-open > .stp-details { position: absolute; inset-inline: 0; bottom: 44px; z-index: 6;
    max-height: calc(100% - 52px); padding: 10px; border: 1px solid var(--border-light, #d5d8de); border-radius: 8px;
    background: var(--bg-primary, #fff); box-shadow: 0 -4px 18px rgba(0, 0, 0, .22); }
  .stp-main > .stp-pbar { display: flex; }
  /* a column's title is the last crumb again ("Library" under "All libraries") */
  .stp-col > .stp-title { display: none; }
  /* the foot on one line: in the multiple choice its other buttons are their icons (named by aria-label) */
  .stp-foot { flex-wrap: wrap; gap: 4px; }
  .stp-foot.stp-foot-multi { flex-wrap: nowrap; }
  .stp-foot-multi .stp-total { flex: 0 1 auto; min-width: 0; font-size: 13px; line-height: 1.25; }
  /* Quasar's .block is display: block !important: the text is shrunk away, not undisplayed */
  .stp-foot-multi :is(.stp-clear, .stp-save, .stp-puzzle) .q-btn__content > .block { font-size: 0; width: 0;
    overflow: hidden; }
  .stp-foot-multi :is(.stp-clear, .stp-save, .stp-puzzle) .q-icon { margin: 0; }
  .stp-foot-multi .stp-confirm .q-icon { display: none; }
  .stp-foot-multi .stp-confirm .q-btn__content > .block { white-space: normal; line-height: 1.2; }
}
/* a short window: the dialog takes nearly all its height (86% left the shelfmarks a few rows) */
@media (max-height: 760px) and (min-width: 901px) { .stp-card { height: 96vh; } }
/* a short window (a laptop's, a phone held sideways): the pane smaller still, its picture too */
@media (max-height: 760px) and (max-width: 1180px) {
  .stp-details { max-height: 28%; }
  .stp-d-thumb img { max-height: 90px; }
}
/* multiple choice (PR 4): boxes, "Select all", the chips bar (D11) and the footer */
.stp-row.stp-pick { justify-content: flex-start; }
.stp-row.stp-ticked { background: var(--bg-tertiary, #eef3fb); }
.stp-box { flex: none; font-size: 20px; color: #1f5fbf; }
[data-theme="dark"] .stp-box { color: #93c5fd; }
.stp-row.stp-on .stp-box { color: #fff; }
.stp-node-box { flex: none; display: inline-flex; align-items: center; border-radius: 4px; }
/* too many to tick whole here (shared/shelfmark_tree_limits.py); a ticked one stays as it is, to untick */
.stp-too-big { opacity: .38; cursor: not-allowed; }
/* a node's box, its name beside it at the start of the row (either direction), its count at the end */
.stp-row:has(> .stp-node-box) { justify-content: flex-start; }
.stp-row:has(> .stp-node-box) > .stp-count { margin-inline-start: auto; }
.stp-node-box:focus-visible, .stp-row:focus-visible { outline: 2px solid #1f5fbf; outline-offset: -2px; }
/* the row the keyboard is on: a frame inside it. The site's focus ring (common.css, !important) is drawn
   outside the element, and in a list that scrolls only its top and bottom showed: green lines on the
   neighbouring rows' edges (owner, 2026-11-25) */
.stp-list > :is([data-node], [data-leaf]):focus-visible {
  outline: 2px solid var(--primary-600, #1f5fbf) !important; outline-offset: -2px !important; }
/* the row the keyboard is on looks chosen, as a list's current row does on the desktop */
.stp-list > .stp-row[data-node]:focus { background: var(--bg-tertiary, #eef3fb); }
.stp-whole { justify-content: flex-start; border: 1px dashed var(--border-light, #d5d8de); border-radius: 8px;
  min-height: 34px; padding: 4px 10px; }
.stp-chips { display: flex; flex-wrap: nowrap; gap: 6px; align-items: center; overflow: hidden; min-height: 34px; }
.stp-chip { display: inline-flex; align-items: center; gap: 4px; flex: none; max-width: 260px; padding: 2px 4px 2px 10px;
  border-radius: 16px; background: var(--bg-tertiary, #eef3fb); color: var(--text-primary, #1d2129);
  border: 1px solid var(--border-light, #d5d8de); font-size: 13px; }
.stp-chip-name { min-width: 0; overflow: hidden; white-space: nowrap; text-overflow: ellipsis; unicode-bidi: isolate; }
.stp-chip-count { color: var(--text-secondary, #5b6270); flex: none; font-size: 12px; }
.stp-more { flex: none; display: none; }
.stp-hint { color: var(--text-secondary, #5b6270); font-size: 13px; }
.stp-foot { display: flex; align-items: center; gap: 8px; border-top: 1px solid var(--border-light, #d5d8de);
  padding-top: 8px; }
/* the pane folded to one line, on a phone only (the rules under max-width: 900px) */
.stp-pbar { display: none; align-items: center; gap: 8px; min-height: 40px; padding-top: 4px;
  border-top: 1px solid var(--border-light, #d5d8de); }
.stp-pbar-sm { flex: 1 1 auto; min-width: 0; font-weight: 600; white-space: nowrap; overflow: hidden;
  text-overflow: ellipsis; unicode-bidi: plaintext; text-align: start; }
.stp-pbar-sm.stp-hint { font-weight: 400; }
.stp-pbar-btn { flex: none; }
.stp-main.stp-pane-open .stp-pbar-btn .q-icon { transform: rotate(180deg); }
.stp-total { font-weight: 600; color: var(--text-primary, #1d2129); }
.stp-all-chips { width: min(640px, 96vw); max-height: 80vh; display: flex; flex-direction: column; gap: 8px; }
.stp-all-list { display: flex; flex-wrap: wrap; gap: 6px; overflow-y: auto; }
.stp-all-list .stp-chip { max-width: 100%; }
.stp-save-card { width: min(440px, 96vw); }
/* the shelfmarks pane's views (list, table, thumbnails), its switch in the pane's header */
.stp-lhead { display: flex; align-items: center; gap: 6px; min-width: 0; }
.stp-lhead > .stp-title { flex: 1 1 auto; min-width: 0; }
.stp-views { display: inline-flex; align-items: center; gap: 2px; flex: 0 1 auto; flex-wrap: wrap; justify-content: flex-end; }
@media (max-width: 900px) { .stp-views { justify-content: flex-start; } }
.stp-view.stp-view-on { background: var(--bg-tertiary, #eef3fb); color: #1f5fbf; }
[data-theme="dark"] .stp-view.stp-view-on { color: #93c5fd; }
.stp-views .q-btn-group { margin-inline-start: 4px; }
/* the table: a header that stays, rows of cells; scrolled sideways in its own box where narrow */
.stp-table { overflow: auto; --stp-tcols: minmax(110px, 1fr) minmax(140px, 1.5fr) minmax(200px, 2.6fr)
  minmax(90px, 1fr) 62px 66px 48px 58px; }
.stp-table.stp-multi { --stp-tcols-all: 30px var(--stp-tcols); }
.stp-table > * { min-width: 860px; }
.stp-thead, .stp-trow { display: grid; grid-template-columns: var(--stp-tcols-all, var(--stp-tcols)); gap: 0 10px;
  align-items: center; padding: 6px 10px; }
.stp-thead { position: sticky; top: 0; z-index: 2; background: var(--bg-tertiary, #f3f5f8); font-size: 12px;
  font-weight: 600; color: var(--text-secondary, #5b6270); border-bottom: 1px solid var(--border-light, #d5d8de); }
.stp-trow { min-height: 34px; padding-top: 4px; padding-bottom: 4px; cursor: pointer; border-bottom: 1px solid var(--border-light, #eef0f3); font-size: 13px; }
.stp-trow:hover { background: var(--bg-tertiary, #f3f5f8); }
.stp-trow.stp-ticked { background: var(--bg-tertiary, #eef3fb); }
.stp-trow.stp-on { background: #1f5fbf; color: #fff; }
.stp-trow:focus-visible, .stp-tile:focus-visible { outline: 2px solid #1f5fbf; outline-offset: -2px; }
.stp-cells { display: contents; }
/* a heading's grip, at its end edge: drag to resize the column, double click for the first widths */
.stp-thead > .stp-c { position: relative; }
.stp-rsz { position: absolute; top: 0; bottom: 0; inset-inline-end: 0; width: 8px; cursor: col-resize;
  touch-action: none; border-inline-end: 2px solid transparent; }
.stp-rsz:hover { border-inline-end-color: var(--border-light, #b8bec8); }
.stp-c { min-width: 0; overflow: hidden; }
.stp-c-sm { display: flex; align-items: center; gap: 4px; }
.stp-c-sm > .stp-c-name { direction: ltr; unicode-bidi: isolate; white-space: nowrap; overflow: hidden;
  text-overflow: ellipsis; min-width: 0; }
.stp-c-clamp { white-space: nowrap; overflow: hidden; text-overflow: ellipsis; line-height: 1.3; }
.stp-c-snip { font-size: 12px; color: var(--text-secondary, #5b6270); }
.stp-trow.stp-on .stp-c-snip { color: #e5edf9; }
.stp-c-num { text-align: end; font-variant-numeric: tabular-nums; }
.stp-c-mark { text-align: center; }
.stp-trow.stp-on .stp-sign-icon { color: #fff; }
.stp-dom { display: inline-block; max-width: 100%; vertical-align: middle; font-size: 11px; padding: 1px 6px;
  border-radius: 4px; background: #f3e8ff; color: #7c3aed; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
.stp-dom-more { background: #ede9fe; cursor: help; flex: none; }
.stp-c-dom { display: flex; align-items: center; gap: 2px; }
[data-theme="dark"] .stp-dom { background: rgba(167, 139, 250, .18); color: #c4b5fd; }
.stp-printed { font-size: 11px; padding: 1px 6px; border-radius: 4px; background: #fee2e2; color: #dc2626; font-weight: 500;
  white-space: nowrap; }
[data-theme="dark"] .stp-printed { background: rgba(248, 113, 113, .18); color: #fca5a5; }
/* the thumbnails: tiles that wrap, each the first image, the shelfmark and its signs under it */
.stp-gallery { display: grid; align-content: start; gap: 10px; padding: 10px;
  grid-template-columns: repeat(auto-fill, minmax(min(100%, var(--stp-tw, 180px)), 1fr)); }
.stp-size-s { --stp-tw: 150px; --stp-th: 140px; }
.stp-size-m { --stp-tw: 180px; --stp-th: 160px; }
.stp-size-l { --stp-tw: 280px; --stp-th: 240px; }
.stp-size-xl { --stp-tw: 440px; --stp-th: 380px; }
.stp-tile { position: relative; display: flex; flex-direction: column; gap: 4px; padding: 6px; min-width: 0;
  border: 1px solid var(--border-light, #d5d8de); border-radius: 8px; cursor: pointer; background: var(--bg-primary, #fff); }
.stp-tile:hover { background: var(--bg-tertiary, #f3f5f8); }
.stp-tile.stp-ticked { background: var(--bg-tertiary, #eef3fb); border-color: #1f5fbf; }
.stp-tile.stp-on { outline: 3px solid #1f5fbf; outline-offset: -1px; }
.stp-tile > .stp-box { position: absolute; top: 9px; inset-inline-start: 9px; z-index: 1; border-radius: 4px;
  background: var(--bg-primary, #fff); }
.stp-thumb { height: var(--stp-th, 160px); display: flex; align-items: center; justify-content: center; overflow: hidden;
  border-radius: 6px; background: var(--bg-tertiary, #f3f5f8); }
.stp-thumb img { max-width: 100%; max-height: 100%; object-fit: contain; opacity: 0; transition: opacity .2s; }
.stp-thumb.stp-loaded img { opacity: 1; }
.stp-thumb .stp-ph { display: none; font-size: 32px; color: var(--text-secondary, #5b6270); }
.stp-thumb.stp-noimg img { display: none; }
.stp-thumb.stp-noimg .stp-ph { display: block; }
.stp-tcap { display: flex; align-items: center; gap: 4px; min-width: 0; font-size: 13px; }
/* every image: a manuscript's others after its own tile, tiles of the same grid (the holder has no box),
   chosen and ticked with it; which image each is, after the shelfmark, never cut with it */
.stp-others { display: contents; }
.stp-others > div { display: contents; }
.stp-tile.stp-on + .stp-others .stp-tile { outline: 3px solid #1f5fbf; outline-offset: -1px; }
.stp-tile.stp-ticked + .stp-others .stp-tile { background: var(--bg-tertiary, #eef3fb); border-color: #1f5fbf; }
.stp-every .stp-tcap > .stp-c-name { flex: 0 1 auto; }
.stp-nth { flex: none; direction: ltr; font-size: 12px; color: var(--text-secondary, #5b6270); white-space: nowrap; }
.stp-nth::before { content: var(--stp-nth, ''); }
.stp-more-n { font-size: 15px; font-weight: 600; color: #1f5fbf; }
[data-theme="dark"] .stp-more-n { color: #93c5fd; }
/* the start of the title, two lines kept for it in every tile so the rows stay even */
.stp-ttitle { font-size: 12px; line-height: 1.3; min-height: 2.6em; color: var(--text-secondary, #5b6270);
  display: -webkit-box; -webkit-line-clamp: 2; -webkit-box-orient: vertical; overflow: hidden;
  overflow-wrap: anywhere; text-align: start; }
.stp-tcap > .stp-c-name { flex: 1 1 auto; direction: ltr; unicode-bidi: isolate; white-space: nowrap; overflow: hidden;
  text-overflow: ellipsis; min-width: 0; }
/* the quick look on a phone: the bar on two lines, the images' arrows under the shelfmark (last: the
   picker's own breakpoint is the first in this sheet) */
@media (max-width: 700px) {
  .stp-look-bar { flex-wrap: wrap; gap: 4px 8px; }
  .stp-look-head { flex: 1 1 100%; }
  .stp-look-mid { flex: 1 1 auto; }
  .stp-look-tools { flex: 0 1 auto; }
  .stp-look-choose .q-btn__content > span { display: none; }
}
"""


def _attr(text: str) -> str:
    return html.escape(text or '', quote=True)


def _name(text: str, more: Optional[str] = None):
    """A name as written: its own direction (a Latin "T-S Ar." in a Hebrew page keeps its dot at the
    end), and the whole of it on hover, with ``more`` (a Part, the other language's name), since a
    long one is cut."""
    lab = ui.label(text).props('dir="auto"')
    lab.tooltip(f"{text} · {more}" if more else text)
    return lab


def _leaf_name(row: dict, marks: tuple = ()):
    """A shelfmark's name, its tooltip the shelfmark (with its Part or other call numbers) and the
    manuscript's title on the next line (``leaf_tooltip``), then the signs it has: the line
    breaks kept."""
    text, hint = row['label'], row.get('hint')
    tip = leaf_tooltip({'hint': f"{text} · {hint}" if hint else text, 'title': row.get('title') or ''})
    if marks:
        tip += '\n' + signs_text(marks, tr)
    lab = ui.label(text).props('dir="auto"')
    with lab:
        ui.tooltip(tip).classes('stp-tip')
    return lab


def _signs_of(sys_id: str) -> tuple:
    """The signs of a manuscript's row (``shared.shelfmark_tree_signs``), none until they are loaded:
    a row is drawn at once, without them, and again when they come."""
    try:
        signs = shelf_signs()
        return tuple(signs.of(sys_id)) if signs.ready else ()
    except Exception:   # noqa: BLE001 -- a row without its signs rather than no row
        return ()


def _sign_marks(marks: tuple) -> None:
    """The small marks at the row's end: PGP's badge and a scholarly transcription's icon as the
    search's results draw them (``web/pages/search_results.py``), a link for a join."""
    if not marks:
        return
    with ui.element('span').classes('stp-signs').props('data-signs="' + ' '.join(marks) + '"'):
        for mark in marks:
            name = tr(SIGN_LABELS[mark])
            if mark == 'pgp':
                ui.label('PGP').classes('stp-sign-pgp').props(f'role="img" aria-label="{_attr(name)}"')
            else:
                ui.icon('description' if mark == 'edition' else 'link').classes(
                    f'stp-sign-icon stp-sign-{mark}').props(f'role="img" aria-label="{_attr(name)}"')


def _places_of(service, sys_ids) -> dict:
    """Where each of these manuscripts is on the shelf, ``{sys_id: ShelfLeaf}`` (its first place);
    one with none is left out. The pane's joins: a partner with a place is a link to it and can be
    ticked. Blocking: call it off the loop."""
    out = {}
    for sys_id in sys_ids:
        if sys_id and sys_id not in out:
            try:
                place = place_of(service, sys_id)
            except Exception:   # noqa: BLE001 -- a partner shown as plain text
                place = None
            if place is not None:
                out[sys_id] = place.leaf
    return out


def _pane_info(service, leaf, lang: str, meta, pages_of, texts_of, best):
    """The pane's contents (``item_details``) and the places of its join partners. Off the loop."""
    info = item_details(service, leaf, lang, meta_mgr=meta, page_count=pages_of, page_texts=texts_of, best=best)
    return info, _places_of(service, [j.get('sys_id') for j in (info or {}).get('joins') or ()])


def _community_and_places(service, sys_id: str):
    """``_community`` and the places of the partners it names. Off the loop."""
    partners, comments = _community(sys_id)
    return partners, comments, _places_of(service, [p[0] for p in partners])


def _meta_mgr():
    """The site's catalogue (titles, thumbnails), or None before it is loaded."""
    try:
        from web.state import state as app_state
        return getattr(app_state, 'meta_mgr', None)
    except Exception:   # noqa: BLE001 -- the pane and the tooltips without it
        return None


def _title_of(sys_id: str) -> str:
    """A manuscript's title in ``libraries.csv`` ('' when unknown): the shelfmarks' tooltips."""
    meta = _meta_mgr()
    try:
        row = meta.csv_bank.get(sys_id) if meta is not None else None
        return (row.get('title') or '') if row else ''
    except Exception:   # noqa: BLE001 -- a row without its title
        return ''


#: Asks the NLI image route for the manuscript's middle image (``web/api.py::nli_image_by_sysid``).
_MIDDLE = '&middle=1'


def _thumbnail_src(sys_id: str, shelfmark: str, width: int = 320) -> str:
    """The manuscript's first image (a microfilm's middle one, as the details open on: ``_MIDDLE``, which
    the route works out from its own image list), small, by the site's own image routes (``/api/nli_image_by_sysid``,
    Oxford's, a provider's while NLI is down: ``web/components/candidate_grid.py::build_thumbnail_url``),
    never NLI's own address, as every thumbnail on the site; '' when there is none to ask for. Whether it
    exists is known when it loads: one that fails is hidden."""
    try:
        from web.components.candidate_grid import build_thumbnail_url
        code = _code_of(sys_id)
        src = build_thumbnail_url(sys_id, 1, shelfmark or '', code, width=width) or ''
        return src + _MIDDLE if is_microfilm(code) and src.startswith('/api/nli_image_by_sysid/') else src
    except Exception:   # noqa: BLE001 -- the pane without its image
        return ''


def _joins_state(partner_ids, chosen) -> str:
    """The joins' box: ``all`` when every partner is chosen, ``some``, or ``none``."""
    ticked = [sid in chosen for sid in partner_ids]
    return 'all' if ticked and all(ticked) else ('some' if any(ticked) else 'none')


def _add_with_shown(selection, members_of, partners, shown) -> bool:
    """Join partners ticked with the shelfmark the pane shows (first: the fragments of a join are chosen
    together), each only when it is not chosen already; answers whether anything changed."""
    chosen, changed = selection.chosen_set(members_of), False
    ids = {lf.sys_id for lf in partners}
    for lf in ([shown] if shown is not None and shown.sys_id not in ids else []) + list(partners):
        if lf.sys_id not in chosen:
            changed = selection.add_leaf(lf, members_of) or changed
    return changed


def _image_total(sys_id: str) -> int:
    """How many images the manuscript has at NLI (the list ``/api/nli_image_by_sysid`` pages through), 0
    when it is not known. BLOCKING (the routes' cache, the 30-day store, else the manifest): off the loop."""
    try:
        from web.api import nli_fl_ids
        return len(nli_fl_ids(sys_id))
    except Exception:   # noqa: BLE001 -- the first image alone
        logger.debug("shelf picker: no image list for %s", sys_id, exc_info=True)
        return 0


def _key_tip(text: str, key: str) -> str:
    """A button's tooltip with its key: "Zoom in (+)"."""
    return f"{tr(text)} ({key})"


def _arrow_keys(rtl: bool) -> tuple:
    """The arrows' names (back, forward) as the keys go: mirrored in Hebrew."""
    return ('\u2192', '\u2190') if rtl else ('\u2190', '\u2192')


def _every_image(sys_id: str, shelfmark: str, width: int, whole: bool = False) -> dict:
    """A manuscript's images for its tiles when they show every one: ``total`` (0: not known now), ``others``
    (``(index, address)`` after the first, which its own tile shows), ``left`` and ``next`` (how many are
    not shown, and the first of them). ``whole``: "+42 more" was clicked, all of them. BLOCKING (the image
    list): off the loop."""
    total = _image_total(sys_id)
    shown, left = every_images(total, whole)
    return {'total': total, 'left': left, 'next': len(shown),
            'others': [(n, _page_src(sys_id, shelfmark, n + 1, width)) for n in shown[1:]]}


_WIDTH_PARAM = re.compile(r'([?&]width=)\d+')


def _opening(sys_id: str) -> tuple:
    """A manuscript's image count and the one its details and quick look open on (``opening_image``: its
    first; a microfilm's middle one), by its own library code. BLOCKING: off the loop."""
    total = _image_total(sys_id)
    return total, opening_image(_code_of(sys_id), total)


def _look_pages(sys_id: str, shelfmark: str, next_id: str = '', next_shelfmark: str = '',
                low_width: int = 300) -> tuple:
    """The quick look's addresses: each of the manuscript's images by the site's own image routes, with
    ``__W__`` where its width goes (the browser fills it in: ``_LOOK_JS``); the one it opens on; that one
    small (``low_width``: shown blurred while the large one comes; the tiles' address for a first image);
    and the image the next shelfmark opens on. BLOCKING (the image lists, the routes): off the loop."""
    def at(sid: str, name: str, page: int) -> str:
        src = _page_src(sid, name, page, 400, full_size=True)
        return _WIDTH_PARAM.sub(r'\g<1>__W__', src) if src else ''
    total, start = _opening(sys_id)
    pages = [at(sys_id, shelfmark, p) for p in range(1, max(1, total) + 1)]
    pages = pages if any(pages) else []
    low = _page_src(sys_id, shelfmark, start + 1, low_width) if pages else ''
    nxt = ''
    if next_id:
        _total, nstart = _opening(next_id)
        nxt = at(next_id, next_shelfmark, nstart + 1)
    return pages, start, low, nxt


def _page_src(sys_id: str, shelfmark: str, page: int, width: int, *, full_size: bool = False) -> str:
    """The address of the manuscript's image ``page`` (from 1), by the site's own image routes.
    ``full_size``: a large view's (the quick look's): an Oxford leaf's full image, not its thumbnail,
    whose address has no width the browser could raise."""
    try:
        from web.components.candidate_grid import build_thumbnail_url
        return build_thumbnail_url(sys_id, page, shelfmark or '', _code_of(sys_id), width=width,
                                   full_size=full_size) or ''
    except Exception:   # noqa: BLE001 -- no image
        return ''


#: The pane's picture, zoomed in the browser: the wheel over it (at the pointer), + / -, a drag once zoomed,
#: a double click to fit it again; past 1 the picture is asked for again at 1,200 pixels when its address
#: has a width (the site's image routes), once, and an Oxford leaf's thumbnail as its full image.
#: ``__stpZoom.by(id, factor)`` / ``reset(id)``, ``id`` the box's element id. Defined once a page.
_ZOOM_JS = """
window.__stpZoom = window.__stpZoom || {
  MAX: 8,
  box(id) { return document.getElementById('c' + id); },
  init(id) {
    const box = this.box(id);
    if (!box || box.__z) return;
    box.__z = {z: 1, x: 0, y: 0, r: 0, drag: null};
    box.addEventListener('wheel', (e) => {
      e.preventDefault();
      this.by(id, e.deltaY < 0 ? 1.25 : 0.8, e);
    }, {passive: false});
    box.addEventListener('pointerdown', (e) => {
      const st = box.__z;
      if (st.z <= 1) return;
      st.drag = {px: e.clientX, py: e.clientY, x: st.x, y: st.y};
      box.setPointerCapture(e.pointerId);
    });
    box.addEventListener('pointermove', (e) => {
      const st = box.__z;
      if (!st.drag) return;
      st.x = st.drag.x + e.clientX - st.drag.px;
      st.y = st.drag.y + e.clientY - st.drag.py;
      this.apply(box);
    });
    const stop = () => { if (box.__z) box.__z.drag = null; };
    box.addEventListener('pointerup', stop);
    box.addEventListener('pointercancel', stop);
    box.addEventListener('dblclick', () => this.reset(id));
  },
  by(id, f, e) {
    const box = this.box(id);
    if (!box) return;
    if (!box.__z) this.init(id);
    const st = box.__z, r = box.getBoundingClientRect();
    const z = Math.min(this.MAX, Math.max(1, st.z * f));
    if (z === st.z) return;
    const px = e ? e.clientX - r.left : r.width / 2, py = e ? e.clientY - r.top : r.height / 2;
    st.x = px - (px - st.x) / st.z * z;
    st.y = py - (py - st.y) / st.z * z;
    st.z = z;
    this.apply(box);
    this.sharpen(box);
  },
  apply(box) {
    const st = box.__z, img = box.querySelector('img');
    if (!img) return;
    const w = img.offsetWidth, h = img.offsetHeight;
    st.x = Math.min(0, Math.max(w - w * st.z, st.x));
    st.y = Math.min(0, Math.max(h - h * st.z, st.y));
    if (st.z <= 1) { st.x = 0; st.y = 0; }
    // the turn about the picture's middle, smaller on its side so that it fits the box it had upright
    let turn = '';
    if (st.r) {
      const side = st.r % 180 !== 0, k = side && w && h ? Math.min(w / h, h / w) : 1;
      turn = ` translate(${w / 2}px, ${h / 2}px) rotate(${st.r}deg) scale(${k}) translate(${-w / 2}px, ${-h / 2}px)`;
    }
    const zoom = st.z > 1 ? `translate(${st.x}px, ${st.y}px) scale(${st.z})` : '';
    img.style.transform = (zoom + turn).trim();
    box.classList.toggle('stp-zoomed', st.z > 1);
  },
  sharpen(box) {
    const img = box.querySelector('img');
    if (!img || box.__z.z <= 1 || img.dataset.sharp === img.getAttribute('src')) return;
    const src = img.getAttribute('src') || '';
    const has = src.match(/[?&]width=(\\d+)/);
    let sharp;
    if (has) {
      // 1,200 pixels (the pane's); the quick look's, already that wide, twice its width up to the routes' 2,000
      const now = +has[1], want = Math.max(1200, Math.min(2000, Math.ceil(now * 2 / 200) * 200));
      if (want <= now) return;
      sharp = src.replace(/([?&]width=)\\d+/, '$1' + want);
    } else if (src.indexOf('/api/bodleian_image/thumbs/') === 0) {
      // an Oxford leaf's thumbnail has no width to raise: its full image, through the website (GS-255)
      sharp = '/api/bodleian_image/full/' + src.slice('/api/bodleian_image/thumbs/'.length);
    } else {
      return;
    }
    const pre = new Image();
    pre.onload = () => { if (img.getAttribute('src') === src) { img.src = sharp; img.dataset.sharp = sharp; } };
    pre.src = sharp;
  },
  rotate(id, degrees) {
    // a quarter turn (90 clockwise, -90 back), fitted again; another page keeps it, another shelfmark
    // (a new box) starts upright
    const box = this.box(id);
    if (!box) return;
    if (!box.__z) this.init(id);
    box.__z.r = ((box.__z.r + degrees) % 360 + 360) % 360;
    box.__z.z = 1;
    this.apply(box);
  },
  reset(id) {
    const box = this.box(id);
    if (!box || !box.__z) return;
    box.__z.z = 1;
    this.apply(box);
  },
  clear(id) {
    // another shelfmark: fitted and upright
    const box = this.box(id);
    if (!box || !box.__z) return;
    box.__z.z = 1;
    box.__z.r = 0;
    this.apply(box);
  },
};
"""


#: The quick look: one shelfmark's picture filling the window. ``show(id, low, page,
#: ahead)``: ``id`` the zoom box's element id, ``low`` a picture at hand shown at once ('' none), ``page``
#: the image's address with ``__W__`` for its width, asked for at the width that fills the window
#: (``shared.shelfmark_tree_details.look_width``: in steps, 400 to 1,600) and put in place when it has come;
#: ``ahead`` addresses fetched at that width before they are asked for (the next image, the next shelfmark's),
#: once ``page`` has come. A ``page`` that does not come never leaves another image's picture in its place.
#: Its keys while it is open: the arrows the list's shelfmarks (mirrored in Hebrew), Shift or Ctrl + an arrow, Up /
#: Down and PgUp / PgDn the images, Home / End, + / - / 0, R / Shift+R, Space, Enter, Q (Esc: the dialog's own)
#: -- each the bar's button (by the key: a Hebrew layout types ק and ר).
_LOOK_JS = """
window.__stpLook = window.__stpLook || (() => {
  const L = {
    STEP: 200, MIN: 400, MAX: 1600,
    width(stage, aspect) {
      const r = window.devicePixelRatio || 1, a = aspect > 0 ? aspect : 0.75;
      const fit = Math.min(stage.clientWidth * r, stage.clientHeight * r * a);
      return Math.max(this.MIN, Math.min(this.MAX, Math.ceil(fit / this.STEP) * this.STEP));
    },
    show(id, low, page, ahead, opts, tries) {
      // opts.fresh: another shelfmark (fitted, upright: the turn of the pane's box opts.like when given)
      const box = document.getElementById('c' + id);
      if (!box) {
        // the dialog's contents are drawn once it opens: a moment later
        if ((tries || 0) < 80) setTimeout(() => this.show(id, low, page, ahead, opts, (tries || 0) + 1), 25);
        return;
      }
      const img = box.querySelector('img'), stage = box.parentElement, o = opts || {};
      if (!box.__fit) {
        // the picture fitted to its place, the narrow first one too (it shows larger, then sharper)
        box.__fit = true;
        img.addEventListener('load', () => this.fit(box));
        window.addEventListener('resize', () => { if (box.isConnected) this.fit(box); });
      }
      if (window.__stpZoom) {
        window.__stpZoom.init(id);
        if (o.fresh) {
          box.__z.z = 1;
          box.__z.r = 0;
          const like = o.like ? document.getElementById('c' + o.like) : null;
          if (like && like.__z) box.__z.r = like.__z.r;
          window.__stpZoom.apply(box);
        }
      }
      img.dataset.want = page || '';
      // waiting (the spinner, the picture at hand blurred): until the picture asked for has come; with
      // nothing to ask for (o.none: no image) never; a new shelfmark whose list is not known yet: until it is
      const wait = (on) => stage.classList.toggle('stp-look-wait', !!on);
      wait(page ? true : (o.fresh && !o.none));
      const ratio = () => (img.naturalWidth && img.naturalHeight ? img.naturalWidth / img.naturalHeight : 0);
      // img.dataset.of: the image whose picture is in place (``low`` is this one's, at hand)
      if (low && img.getAttribute('src') === low) img.dataset.of = page || '';
      const sized = (aspect) => {
        if (!page || img.dataset.want !== page) return;
        const w = this.width(stage, aspect), url = page.split('__W__').join(String(w));
        box.dataset.width = String(w);
        // the images ahead only once this one has come: they never hold it back (the Bodleian's
        // are asked two at a time, GS-255)
        const prefetch = () => (ahead || []).forEach((t) => { if (t) (new Image()).src = t.split('__W__').join(String(w)); });
        if (img.getAttribute('src') === url) { wait(false); prefetch(); return; }
        const pre = new Image();
        pre.onload = () => {
          if (img.dataset.want !== page) return;
          img.src = url;
          img.dataset.of = page;
          delete img.dataset.sharp;
          wait(false);
          if (box.__z && window.__stpZoom) window.__stpZoom.apply(box);
          prefetch();
        };
        // one that does not come: never another image's picture in its place (the page before's)
        pre.onerror = () => {
          if (img.dataset.want !== page) return;
          if (img.dataset.of !== page) { img.removeAttribute('src'); img.dataset.of = ''; }
          wait(false);
        };
        pre.src = url;
      };
      if (low && img.getAttribute('src') !== low) {
        // never a broken picture: one that does not come leaves the place empty, the spinner on it
        img.onload = () => { img.onload = null; img.onerror = null; img.dataset.of = page || ''; sized(ratio()); };
        img.onerror = () => {
          img.onload = null; img.onerror = null; img.removeAttribute('src'); img.dataset.of = ''; sized(0);
        };
        img.src = low;
      } else if (!low && o.fresh) {
        img.removeAttribute('src');
        img.dataset.of = '';
        sized(0);
      } else if (img.getAttribute('src') && !img.complete) {
        // the picture at hand still coming (asked by the call before): this call answers it, both ways
        img.onload = () => { img.onload = null; img.onerror = null; sized(ratio()); };
        img.onerror = () => {
          img.onload = null; img.onerror = null; img.removeAttribute('src'); img.dataset.of = ''; sized(0);
        };
      } else {
        sized(ratio());
      }
    },
    fit(box) {
      const img = box.querySelector('img'), stage = box.parentElement;
      if (!img || !img.naturalWidth || !img.naturalHeight) return;
      const cs = getComputedStyle(stage);
      const aw = stage.clientWidth - parseFloat(cs.paddingLeft) - parseFloat(cs.paddingRight);
      const ah = stage.clientHeight - parseFloat(cs.paddingTop) - parseFloat(cs.paddingBottom);
      const a = img.naturalWidth / img.naturalHeight, w = Math.max(1, Math.floor(Math.min(aw, ah * a)));
      img.style.maxWidth = 'none';
      img.style.maxHeight = 'none';
      img.style.width = w + 'px';
      img.style.height = Math.round(w / a) + 'px';
      if (box.__z && window.__stpZoom) window.__stpZoom.apply(box);
    },
    card() {
      const c = Array.from(document.querySelectorAll('.stp-look')).find((el) => el.offsetParent !== null);
      return c || null;
    },
    click(card, testid) {
      const el = card.querySelector(`[data-testid="${testid}"]`);
      if (el && !el.disabled && !el.classList.contains('disabled')) el.click();
    },
    key(e) {
      const card = this.card();
      if (!card) return;
      const rtl = card.getAttribute('dir') === 'rtl', ctrl = e.ctrlKey || e.metaKey;
      const fwd = rtl ? 'ArrowLeft' : 'ArrowRight', bwd = rtl ? 'ArrowRight' : 'ArrowLeft';
      let id = null;
      if (e.altKey) return;
      if (e.key === fwd || e.key === bwd) {
        id = (ctrl || e.shiftKey) ? (e.key === fwd ? 'shelf-look-page-next' : 'shelf-look-page-prev')
                  : (e.key === fwd ? 'shelf-look-next' : 'shelf-look-prev');
      } else if (ctrl) {
        return;
      } else if (e.key === 'ArrowDown' || e.key === 'PageDown') id = 'shelf-look-page-next';
      else if (e.key === 'ArrowUp' || e.key === 'PageUp') id = 'shelf-look-page-prev';
      else if (e.key === 'Home') id = 'shelf-look-first';
      else if (e.key === 'End') id = 'shelf-look-last';
      else if (e.key === '+' || e.key === '=') id = 'shelf-look-zoom-in';
      else if (e.key === '-') id = 'shelf-look-zoom-out';
      else if (e.key === '0') {
        const box = card.querySelector('.stp-look-zoom');
        if (box && window.__stpZoom) window.__stpZoom.reset(box.id.slice(1));
        e.preventDefault(); e.stopPropagation();
        return;
      } else if (e.code === 'KeyR') id = e.shiftKey ? 'shelf-look-rotate-left' : 'shelf-look-rotate-right';
      else if (e.key === ' ') id = 'shelf-look-choose';
      else if (e.key === 'Enter') id = 'shelf-look-open';
      else if (e.code === 'KeyQ' && !e.shiftKey) id = 'shelf-look-close';
      else if (e.key === 'Tab') { e.preventDefault(); e.stopPropagation(); return; }
      if (!id) return;
      e.preventDefault();
      e.stopPropagation();
      this.click(card, id);
    },
  };
  window.addEventListener('keydown', (e) => L.key(e), true);
  return L;
})();
"""


#: The picker's keyboard, the desktop's map: every list is one Tab stop (its rows
#: tabindex -1 but one, the "roving" row: the one chosen, else the one last in focus, else the first),
#: and in it the arrows, Home / End and PgUp / PgDn move (in the thumbnails and the wrapped grid the side
#: arrows too); in a column the arrow forward (mirrored in Hebrew) opens the row and goes into the next
#: list, the arrow back goes to the list before (from the first, one level up). From a list: Ctrl + an arrow
#: is the pane's previous / next image (as its arrows on screen), + / - / 0 zoom its picture, 1 / 2 / 3
#: the shelfmarks as a list, a table, thumbnails, [ / ] the thumbnails' size, S "Open more than one". Enter
#: in the multiple choice is the Open button (the server's ``enter_several``). Anywhere in
#: the picker: Ctrl+F the filter of the list in use, Alt+D the details pane; Esc in a filter goes back to
#: its list (it never closes the picker there), Tab in a filter goes into its list. Tab / Shift+Tab in a
#: list go to the next / previous list alone (past the ends the page's order goes on: no trap); F6 /
#: Shift+F6 leave the lists for the field after / before them, and from there come back. Space and Enter
#: stay the rows' own (the server's). Keys by
#: ``code`` where the layout changes the letter (a Hebrew keyboard). Installed once a page; ``fix()``
#: after each drawing (also on any change of the card's lists, debounced).
_KEYS_JS = """
window.__stpKeys = window.__stpKeys || (() => {
  const ITEMS = ':scope > [data-node], :scope > [data-leaf]';
  const SIZES = SIZES_JSON;
  const K = {
    pending: null,
    swallowEscUp: false,
    card() {
      // the picker on screen: a closed one may still be in the page for a moment (its dialog closing while
      // another opens), so the visible one, never just the first (Codex on #129)
      const cards = Array.from(document.querySelectorAll('.stp-card'));
      return cards.find((c) => c.offsetParent !== null) || null;
    },
    shown(el) { return !!el && el.offsetParent !== null; },
    lists(card) { return Array.from(card.querySelectorAll('.stp-list')).filter((l) => this.shown(l)); },
    items(list) { return Array.from(list.querySelectorAll(ITEMS)); },
    current(list) {
      const its = this.items(list);
      return its.find((i) => i.tabIndex === 0) || list.querySelector(':scope > .stp-on') || its[0] || null;
    },
    rove(list, item) { this.items(list).forEach((i) => { i.tabIndex = i === item ? 0 : -1; }); },
    focus(list, item) {
      item = item || this.current(list);
      if (!item) return;
      this.rove(list, item);
      item.focus();
      item.scrollIntoView({block: 'nearest', inline: 'nearest'});
    },
    over(its, i, step) {
      const top = its[i].offsetTop, left = its[i].offsetLeft;
      let best = i, row = null;
      for (let j = i + step; j >= 0 && j < its.length; j += step) {
        if (its[j].offsetTop === top) continue;
        if (row === null) { row = its[j].offsetTop; best = j; }
        if (its[j].offsetTop !== row) break;
        if (Math.abs(its[j].offsetLeft - left) < Math.abs(its[best].offsetLeft - left)) best = j;
      }
      return best;
    },
    columns(its) {
      if (its.length < 2) return 1;
      const top = its[0].offsetTop;
      let n = 0;
      while (n < its.length && its[n].offsetTop === top) n += 1;
      return Math.max(1, n);
    },
    fix() {
      const card = this.card();
      if (!card) return;
      if (!card.__stpKeys) {
        card.__stpKeys = true;
        let timer = null;
        new MutationObserver(() => { clearTimeout(timer); timer = setTimeout(() => this.fix(), 40); })
          .observe(card, {childList: true, subtree: true});
      }
      card.querySelectorAll('.stp-list').forEach((list) => {
        const its = this.items(list);
        if (!its.length) return;
        if (its.filter((i) => i.tabIndex === 0).length === 1) return;
        this.rove(list, its.find((i) => i.tabIndex === 0) || list.querySelector(':scope > .stp-on') || its[0]);
      });
      let p = this.pending;
      if (p && Date.now() - p.at > 3000) { this.pending = p = null; }
      if (!p) {
        if (this.lost(card)) { const home = this.home(card); if (home) this.focus(home); }
        return;
      }
      const lists = this.lists(card);
      if (p.kind === 'into') {
        const row = Array.from(card.querySelectorAll('.stp-list > [data-node]')).find((r) => r.dataset.node === p.id);
        if (!row || !row.classList.contains('stp-on')) return;          // not drawn yet: the next fix
        const at = lists.indexOf(row.parentElement);
        this.pending = null;
        const next = at >= 0 ? lists[at + 1] : null;
        if (next) this.focus(next);
      } else if (p.old && p.old.isConnected) {
        // the lists not drawn again yet: the next fix (a change of the card's lists) looks again
        if (Date.now() - p.at > 3000) this.pending = null;
      } else if (p.kind === 'leaves') {
        this.pending = null;
        const list = card.querySelector('.stp-leaves .stp-list');
        if (!this.shown(list)) return;
        const same = p.leaf ? this.items(list).find((i) => i.dataset.leaf === p.leaf) : null;
        this.focus(list, same || null);
      } else if (p.kind === 'up') {
        this.pending = null;
        const nodes = lists.filter((l) => l.querySelector(':scope > [data-node]'));
        if (nodes.length) this.focus(nodes[nodes.length - 1]);
      }
    },
    click(card, testid) {
      const el = card.querySelector(`[data-testid="${testid}"]`);
      if (this.shown(el) && !el.disabled && !el.classList.contains('disabled')) el.click();
    },
    paneShown(card) {
      const pane = card.querySelector('[data-testid="shelf-details"]');
      return this.shown(pane) && getComputedStyle(pane).display !== 'none';
    },
    toFilter(card, target) {
      const col = target.closest('.stp-col') || card.querySelector('.stp-leaves')
        || Array.from(card.querySelectorAll('.stp-col')).filter((c) => this.shown(c)).pop();
      const box = col && col.querySelector('.stp-filter input');
      if (box) { box.focus(); box.select(); }
    },
    home(card) {
      // where the keyboard starts, as the desktop's: the list of the next choice (a column of nodes none of
      // which is open), else the shelfmarks, else the last list
      const lists = this.lists(card).filter((l) => this.items(l).length);
      const next = lists.filter((l) => l.querySelector(':scope > [data-node]') && !l.querySelector(':scope > .stp-on'));
      return next[next.length - 1] || card.querySelector('.stp-leaves .stp-list') || lists[lists.length - 1] || null;
    },
    lost(card) {
      // the keyboard is nowhere in the picker's lists or fields (the opening; a row drawn again under it)
      const a = document.activeElement;
      if (!a || a === document.body || !a.isConnected || a === card) return true;
      // the picker's own dialog around the card (another dialog over it keeps its keyboard)
      const dlg = a.closest('.q-dialog');
      return !card.contains(a) && !!dlg && dlg.contains(card);
    },
    choose(item) {
      // moving onto a shelfmark selects it, as a click does (the single choice: the pane shows it and Open
      // takes it); once the keyboard rests, so a held arrow does not load every row it passes
      clearTimeout(this.chooseTimer);
      if (!item.hasAttribute('data-leaf') || item.getAttribute('role') !== 'option') return;
      this.chooseTimer = setTimeout(() => {
        if (item.isConnected && document.activeElement === item && item.getAttribute('aria-selected') !== 'true') item.click();
      }, 250);
    },
    focusables(card) {
      const sel = 'button, a[href], input, select, textarea, [tabindex]:not([tabindex="-1"])';
      return Array.from(card.querySelectorAll(sel)).filter((el) => this.shown(el) && !el.disabled
        && el.tabIndex >= 0 && !el.closest('.stp-list') && !el.closest('.stp-filter'));
    },
    leave(card, t, step) {
      // F6 / Shift+F6: from a list, the first field after the lists / before them (the filters passed by);
      // from anywhere else, back into the list last in use
      const lists = this.lists(card);
      if (!lists.length) return;
      const inList = lists.find((l) => l.contains(t));
      if (!inList) {
        const last = this.lastList && this.lastList.isConnected && this.shown(this.lastList) ? this.lastList : lists[0];
        this.focus(last);
        return;
      }
      this.lastList = inList;
      const edge = step > 0 ? lists[lists.length - 1] : lists[0];
      const others = this.focusables(card);
      const pick = step > 0
        ? others.find((el) => edge.compareDocumentPosition(el) & Node.DOCUMENT_POSITION_FOLLOWING)
        : others.reverse().find((el) => edge.compareDocumentPosition(el) & Node.DOCUMENT_POSITION_PRECEDING);
      if (pick) pick.focus();
    },
    back(card, list) {
      const lists = this.lists(card), at = lists.indexOf(list);
      if (at > 0) { this.focus(lists[at - 1]); return; }
      const up = card.querySelector('.stp-back');
      if (this.shown(up)) { this.pending = {kind: 'up', at: Date.now(), old: list}; up.click(); }
    },
    forward(card, list, item) {
      if (!item.hasAttribute('data-node')) return;
      if (item.classList.contains('stp-on')) {
        const lists = this.lists(card), next = lists[lists.indexOf(list) + 1];
        if (next) this.focus(next);
        return;
      }
      this.pending = {kind: 'into', id: item.dataset.node, at: Date.now()};
      item.click();
    },
    viewKey(card, e, item) {
      // 1 / 2 / 3 the shelfmarks as a list, a table, thumbnails; [ / ] the thumbnails smaller / larger (by
      // the key, not the letter: a Hebrew layout types them the other way round). The keyboard goes back
      // to the shelfmarks once they are drawn again.
      const views = {Digit1: 'list', Digit2: 'table', Digit3: 'gallery', Numpad1: 'list', Numpad2: 'table',
                     Numpad3: 'gallery'};
      if (views[e.code]) {
        const b = card.querySelector(`button[data-view="${views[e.code]}"]`);
        if (this.shown(b) && b.getAttribute('aria-pressed') !== 'true') {
          this.pending = {kind: 'leaves', at: Date.now(), old: card.querySelector('.stp-leaves .stp-list'),
                        leaf: item.dataset.leaf};
          b.click();
        }
        return true;
      }
      if (e.code !== 'BracketLeft' && e.code !== 'BracketRight') return false;
      const toggle = card.querySelector('[data-testid="shelf-thumb-size"]');
      if (!this.shown(toggle)) return true;
      // the size now from the thumbnails' own class (stp-size-<key>), the buttons in SIZES' order
      const buttons = Array.from(toggle.querySelectorAll('button'));
      const gallery = card.querySelector('.stp-gallery');
      const now = gallery ? (Array.from(gallery.classList).find((c) => c.startsWith('stp-size-')) || '') : '';
      const at = SIZES.indexOf(now.slice('stp-size-'.length));
      const to = buttons[at + (e.code === 'BracketLeft' ? -1 : 1)];
      if (at >= 0 && to) {
        this.pending = {kind: 'leaves', at: Date.now(), old: card.querySelector('.stp-leaves .stp-list'),
                        leaf: item.dataset.leaf};
        to.click();
      }
      return true;
    },
    key(e) {
      const card = this.card();
      if (!card) return;
      if (['ArrowDown', 'ArrowUp'].includes(e.key) && !e.ctrlKey && !e.altKey && !e.metaKey && this.lost(card)) {
        const home = this.home(card);
        if (home) { e.preventDefault(); this.focus(home); }
        return;
      }
      if (!card.contains(e.target)) return;
      const t = e.target, rtl = card.getAttribute('dir') === 'rtl';
      const fwd = rtl ? 'ArrowLeft' : 'ArrowRight', bwd = rtl ? 'ArrowRight' : 'ArrowLeft';
      const typing = t.matches('input, textarea, [contenteditable="true"]');
      const ctrl = e.ctrlKey || e.metaKey;
      if (ctrl && !e.altKey && e.code === 'KeyF') { e.preventDefault(); e.stopPropagation(); this.toFilter(card, t); return; }
      if (e.altKey && !ctrl && e.code === 'KeyD') {
        e.preventDefault();
        this.click(card, 'shelf-details-toggle');
        return;
      }
      if (e.key === 'F6') { e.preventDefault(); this.leave(card, t, e.shiftKey ? -1 : 1); return; }
      if (e.key === 'Tab' && !e.shiftKey && !ctrl && !e.altKey && typing && t.closest('.stp-filter')) {
        const col = t.closest('.stp-col'), list = col && col.querySelector('.stp-list');
        if (this.shown(list) && this.items(list).length) { e.preventDefault(); this.focus(list); }
        return;
      }
      if (e.key === 'Escape' && typing && t.closest('.stp-filter')) {
        const col = t.closest('.stp-col'), list = col && col.querySelector('.stp-list');
        if (this.shown(list) && this.items(list).length) {
          e.preventDefault();
          e.stopImmediatePropagation();
          this.swallowEscUp = true;
          this.focus(list);
        }
        return;
      }
      if (typing) return;
      const item = t.closest('.stp-list > [data-node], .stp-list > [data-leaf]');
      if (!item) return;
      const list = item.parentElement, its = this.items(list), i = its.indexOf(item);
      if ((e.key === 'Enter' || (e.key === ' ' && !item.querySelector('[data-node-box]')))
          && item.hasAttribute('data-node') && !ctrl && !e.altKey) {
        this.pending = {kind: 'into', id: item.dataset.node, at: Date.now()};
        return;                                       // the row's own handler opens it
      }
      if (e.key === 'Tab' && !ctrl && !e.altKey) {
        // the next / previous list, the filters and buttons passed by; past the last or the first the
        // page's own order goes on (no trap: F6 leaves the lists too)
        const lists = this.lists(card), to = lists[lists.indexOf(list) + (e.shiftKey ? -1 : 1)];
        if (to && this.items(to).length) { e.preventDefault(); this.focus(to); }
        return;
      }
      if ((ctrl || e.shiftKey) && !e.altKey && (e.key === fwd || e.key === bwd)) {
        // Shift or Ctrl + an arrow: the pane's previous / next image (owner, 2026-11-25: Shift too)
        e.preventDefault();
        if (this.paneShown(card)) this.click(card, e.key === fwd ? 'shelf-page-next' : 'shelf-page-prev');
        return;
      }
      if (ctrl || e.altKey) return;
      if (['+', '=', '-', '0'].includes(e.key)) {
        e.preventDefault();
        if (!this.paneShown(card)) return;
        if (e.key === '0') {
          const box = card.querySelector('.stp-d-zoom');
          if (box && window.__stpZoom) window.__stpZoom.reset(box.id.slice(1));
        } else {
          this.click(card, e.key === '-' ? 'shelf-zoom-out' : 'shelf-zoom-in');
        }
        return;
      }
      if (this.viewKey(card, e, item)) { e.preventDefault(); return; }
      if (e.code === 'KeyQ' && !e.shiftKey) {
        // Q: the quick look on the shelfmark the keyboard is on (the server's, by its placement)
        e.preventDefault();
        if (item.hasAttribute('data-leaf')) item.dispatchEvent(new CustomEvent('stp-look', {detail: item.dataset.leaf, bubbles: true}));
        return;
      }
      if (e.code === 'KeyR') {
        // R / Shift+R: the pane's picture turned a quarter, as its buttons
        e.preventDefault();
        if (this.paneShown(card)) this.click(card, e.shiftKey ? 'shelf-rotate-left' : 'shelf-rotate-right');
        return;
      }
      if (e.code === 'KeyS' && !e.shiftKey) {
        // S: "Open more than one" on or off (by the key: a Hebrew layout types ד there)
        e.preventDefault();
        const sw = card.querySelector('[data-testid="shelf-picker-switch"]');
        if (this.shown(sw)) { this.pending = {kind: 'leaves', at: Date.now(), old: card.querySelector('.stp-leaves .stp-list'), leaf: item.dataset.leaf}; sw.click(); }
        return;
      }
      // every image: a row holds no fixed number of shelfmarks, so up / down go to the nearest one over or
      // under, and the side arrows always move along
      const every = list.classList.contains('stp-every');
      const cols = every ? Math.max(2, this.columns(its)) : this.columns(its);
      let to = null;
      if (every && (e.key === 'ArrowDown' || e.key === 'ArrowUp')) to = this.over(its, i, e.key === 'ArrowDown' ? 1 : -1);
      else if (e.key === 'ArrowDown') to = i + cols;
      else if (e.key === 'ArrowUp') to = i - cols;
      else if (e.key === 'Home') to = 0;
      else if (e.key === 'End') to = its.length - 1;
      else if (e.key === 'PageDown' || e.key === 'PageUp') {
        const rows = Math.max(1, Math.floor(list.clientHeight / Math.max(1, item.offsetHeight)) - 1);
        to = i + (e.key === 'PageDown' ? 1 : -1) * rows * cols;
      } else if (e.key === fwd || e.key === bwd) {
        e.preventDefault();
        if (cols > 1) {
          const step = e.key === fwd ? 1 : -1;
          if (i + step < 0) { this.back(card, list); return; }
          to = i + step;
        } else if (e.key === bwd) {
          this.back(card, list);
          return;
        } else {
          this.forward(card, list, item);
          return;
        }
      } else {
        return;
      }
      e.preventDefault();
      const target = its[Math.max(0, Math.min(its.length - 1, to))];
      this.focus(list, target);
      this.choose(target);
    },
  };
  window.addEventListener('keydown', (e) => K.key(e), true);
  window.addEventListener('click', (e) => {
    const row = e.target.closest && e.target.closest('.stp-list > [data-node]');
    if (row && !e.target.closest('[data-node-box]') && K.card() && K.card().contains(row)) {
      K.pending = {kind: 'into', id: row.dataset.node, at: Date.now()};
    }
  }, true);
  window.addEventListener('keyup', (e) => {
    if (e.key === 'Escape' && K.swallowEscUp) { K.swallowEscUp = false; e.stopImmediatePropagation(); }
  }, true);
  window.addEventListener('focusin', (e) => {
    const item = e.target.closest && e.target.closest('.stp-list > [data-node], .stp-list > [data-leaf]');
    if (item) K.rove(item.parentElement, item);
  }, true);
  return K;
})();
"""


_KEYS_JS = _KEYS_JS.replace('SIZES_JSON', json.dumps(list(SIZES)))


def _run_js(element, code: str) -> None:
    """A script in the browser of ``element``'s reader (one seam, for the tests): through the element's own
    client, which a background task has no context for."""
    element.client.run_javascript(code)


# -- the table and the thumbnails (shared/shelfmark_tree_rows.py, VX1-VX9) ------------------------

#: Each thumbnail size's image width, as the Joins Lab fetches its cards' (``candidate_grid.CARD_SIZES``).
_THUMB_WIDTH = {'s': 300, 'm': 300, 'l': 600, 'xl': 800}
#: Every image: the image lists read at once, and how long after one that did not come it is asked again.
_LISTS_AT_ONCE = 3
_LIST_RETRY_S = 4.0
#: A click on one of a manuscript's other tiles (``_others_html``): which image, and whether it is "+n more".
#: "+n more" puts images where it stood: the second click of a double click on it is no click on one of them.
#: The list stays where the reader clicked: the keyboard goes to the manuscript's own tile without a scroll
#: (else ``_KEYS_JS`` finds it lost and scrolls there), and the browser holds to no tile under the new ones.
_IMAGE_CLICK_JS = """(e) => { const t = e.target.closest('[data-image]');
  if (!t || Date.now() - (window.__stpMore || 0) < 500) return;
  const others = t.closest('.stp-others'), list = t.closest('.stp-list');
  others.previousElementSibling.focus({preventScroll: true});
  if (t.dataset.more) {
    window.__stpMore = Date.now();
    list.style.overflowAnchor = 'none';
    new MutationObserver((_seen, watch) => { watch.disconnect(); setTimeout(() => { list.style.overflowAnchor = ''; }, 100); })
      .observe(others, {childList: true, subtree: true});
  }
  emit({image: t.dataset.image, more: !!t.dataset.more}); }"""
_IMAGE_DOUBLE_JS = """(e) => { const t = e.target.closest('[data-image]');
  if (t && !t.dataset.more && Date.now() - (window.__stpMore || 0) > 800) emit(); }"""
#: The switch's buttons: a view, its icon, what the button does.
_VIEW_BUTTONS = (('list', 'view_list', 'Show as a list'), ('table', 'table_rows', 'Show as a table'),
                 ('gallery', 'grid_view', 'Show as thumbnails'))


def _view_choice() -> tuple:
    """The reader's view and thumbnail size (``safe_storage``), the list and medium when none is kept."""
    try:
        return read_choice(safe_user_get(STORAGE_KEY))
    except Exception:   # noqa: BLE001 -- the default
        return read_choice(None)


def _every_choice() -> bool:
    """Whether the reader's thumbnails show every image (``safe_storage``), one a manuscript otherwise."""
    try:
        return read_every(safe_user_get(STORAGE_KEY))
    except Exception:   # noqa: BLE001 -- the default
        return False


def _icon_html(name: str, classes: str, label: str = '') -> str:
    aria = f' role="img" aria-label="{_attr(label)}"' if label else ' aria-hidden="true"'
    return f'<i class="q-icon notranslate material-icons {classes}"{aria}>{html.escape(name)}</i>'


def _signs_html(marks: tuple) -> str:
    """The row's signs as HTML, as ``_sign_marks`` draws them (a tile, a table's shelfmark cell)."""
    out = []
    for mark in marks:
        name = tr(SIGN_LABELS[mark])
        if mark == 'pgp':
            out.append(f'<span class="stp-sign-pgp" role="img" aria-label="{_attr(name)}">PGP</span>')
        else:
            out.append(_icon_html('description' if mark == 'edition' else 'link', f'stp-sign-icon stp-sign-{mark}', name))
    return f'<span class="stp-signs" data-signs="{_attr(" ".join(marks))}">{"".join(out)}</span>' if out else ''


def _leaf_tip(row: dict, marks: tuple) -> str:
    """A shelfmark's tooltip, as the list's (``_leaf_name``): its name and other call numbers, its
    title, its signs."""
    text, hint = row['label'], row.get('hint')
    tip = leaf_tooltip({'hint': f"{text} · {hint}" if hint else text, 'title': row.get('title') or ''})
    return tip + ('\n' + signs_text(marks, tr) if marks else '')


def _header_html(multi: bool = False) -> str:
    """The table's header cells (the desktop results table's words, ``COLUMNS``; its tooltips), after a
    blank one over the tick boxes in the multiple choice, so each heading stands over its column."""
    cells = ['<span class="stp-c" data-head="box"></span>'] if multi else []
    for key, label in COLUMNS:
        tip = HEADER_TIPS.get(key)
        title = f' title="{_attr(tr(tip))}"' if tip else ''
        align = ' stp-c-num' if key == 'pages' else (' stp-c-mark' if key in ('printed', 'pgp', 'edition') else '')
        cells.append(f'<span class="stp-c{align}" data-head="{key}"{title}>{html.escape(tr(label))}'
                     '<span class="stp-rsz" aria-hidden="true"></span></span>')
    return ''.join(cells)


def _cells_html(row: dict, det: Optional[dict], marks: tuple, lang: str) -> str:
    """A table row's cells: the shelfmark (its join sign beside it), then ``row_details``' title,
    snippet, domain (the first, "+N" naming the rest), pages, printed, PGP and edition, each blank while
    not known. PGP and the edition are the row's signs until the details come (the same rules)."""
    det = det or {}
    name = html.escape(row['label'])
    join = _icon_html('link', 'stp-sign-icon stp-sign-join', tr(SIGN_LABELS['join'])) if 'join' in marks else ''
    cells = [f'<span class="stp-c stp-c-sm" data-cell="shelfmark" title="{_attr(_leaf_tip(row, marks))}">'
             f'<span class="stp-c-name">{name}</span>{join}</span>']
    title = det.get('title') or ''
    cells.append(f'<span class="stp-c stp-c-clamp" data-cell="title" dir="auto" title="{_attr(title)}">'
                 f'{html.escape(title)}</span>')
    snip = det.get('snippet') or ''
    whose = f"\n\n{det['credit'].in_words(tr, on_screen=True)}" if snip and det.get('credit') else ''
    cells.append(f'<span class="stp-c stp-c-clamp stp-c-snip" data-cell="snippet" dir="rtl" title="{_attr(snip + whose)}">'
                 f'{html.escape(snip)}</span>')
    domains = det.get('domains') or []
    dom = ''
    if domains:
        dom = f'<span class="stp-dom" dir="auto">{html.escape(domains[0])}</span>'
        if len(domains) > 1:
            dom += (f'<span class="stp-dom stp-dom-more" title="{_attr(", ".join(domains))}">'
                    f'+{len(domains) - 1}</span>')
    cells.append(f'<span class="stp-c stp-c-dom" data-cell="domain" title="{_attr(", ".join(domains))}">{dom}</span>')
    pages = det.get('pages')
    cells.append(f'<span class="stp-c stp-c-num" data-cell="pages">{"" if pages is None else f"{pages:,}"}</span>')
    printed = ''
    if det.get('printed'):
        from shared.fjms_service import PRINTED_LABEL_EN, PRINTED_LABEL_HE
        printed = f'<span class="stp-printed">{html.escape(PRINTED_LABEL_HE if lang == "he" else PRINTED_LABEL_EN)}</span>'
    cells.append(f'<span class="stp-c stp-c-mark" data-cell="printed">{printed}</span>')
    pgp = det.get('pgp') if det.get('pgp') is not None else ('pgp' in marks)
    cells.append('<span class="stp-c stp-c-mark" data-cell="pgp">'
                 + (f'<span class="stp-sign-pgp" role="img" aria-label="{_attr(tr(SIGN_LABELS["pgp"]))}">PGP</span>'
                    if pgp else '') + '</span>')
    edition = det.get('edition') if det.get('edition') is not None else ('edition' in marks)
    cells.append('<span class="stp-c stp-c-mark" data-cell="edition">'
                 + (_icon_html('description', 'stp-sign-icon stp-sign-edition', tr(SIGN_LABELS['edition']))
                    if edition else '') + '</span>')
    return ''.join(cells)


def _tile_html(row: dict, det: Optional[dict], thumb: Optional[str], marks: tuple) -> str:
    """A thumbnail's tile: the image (its address in ``data-src``, set by ``_THUMBS_JS`` once the tile
    is in sight; a placeholder when there is none or it fails), the shelfmark and its signs under it,
    then the start of the manuscript's title, two lines, readable at a glance (the
    row's title from the catalogue, at once, else the details' when they come)."""
    title = row.get('title') or (det or {}).get('title') or ''
    tip = _leaf_tip({**row, 'title': title}, marks)
    if thumb:
        img = f'<img class="stp-lazy" data-src="{_attr(thumb)}" alt="{_attr(row["label"])}">'
        box = 'stp-thumb'
    else:
        img, box = '', 'stp-thumb' + (' stp-noimg' if thumb == '' else '')
    return (f'<div class="{box}" data-thumb="{"1" if thumb else ""}">{img}'
            f'{_icon_html("image_not_supported", "stp-ph")}</div>'
            f'<div class="stp-tcap" title="{_attr(tip)}"><span class="stp-c-name">{html.escape(row["label"])}</span>'
            f'<span class="stp-nth"></span>{_signs_html(marks)}</div>'
            f'<div class="stp-ttitle" dir="auto" data-cell="title">{html.escape(title)}</div>')


def _others_html(row: dict, images: Optional[dict], guess: int) -> str:
    """The tiles of a manuscript's images after its first (``every_images``), and "+42 more" for those past
    them. ``images``: ``_every_image``'s answer; None (not read yet): the grey places of ``guess`` images
    in all, by the text index's pages, with no address (a page past the real list would bring another
    image); one in sight asks for the list (``data-wait``, ``_THUMBS_JS``). ``data-image``: which image a
    click is on, from 0."""
    label = html.escape(row['label'])
    if images is None:
        shown, _left = every_images(guess)
        return ''.join('<div class="stp-tile" data-wait="1" aria-hidden="true"><div class="stp-thumb"></div>'
                       f'<div class="stp-tcap"><span class="stp-c-name">{label}</span></div></div>' for _n in shown[1:])
    total, tiles = images['total'], []
    for n, src in images['others']:
        nth = f'{n + 1}/{total}'
        what = _attr(f"{row['label']} · {tr('Image {n} of {total}').format(n=n + 1, total=total)}")
        img = f'<img class="stp-lazy" data-src="{_attr(src)}" alt="{what}">' if src else ''
        tiles.append(f'<div class="stp-tile" data-image="{n}" title="{what}">'
                     f'<div class="stp-thumb{"" if src else " stp-noimg"}">{img}'
                     f'{_icon_html("image_not_supported", "stp-ph")}</div><div class="stp-tcap">'
                     f'<span class="stp-c-name">{label}</span><span class="stp-nth">{nth}</span></div></div>')
    if images['left']:
        tip = _attr(f"{row['label']} · {tr('See the other images')}")
        tiles.append(f'<div class="stp-tile" data-image="{images["next"]}" data-more="1" title="{tip}">'
                     f'<div class="stp-thumb"><span class="stp-more-n">'
                     f'{html.escape(tr("+{n} more").format(n=format(images["left"], ",")))}</span></div>'
                     f'<div class="stp-tcap"><span class="stp-c-name">{label}</span></div></div>')
    return ''.join(tiles)


#: The table's columns resized by their headings' grips: the widths, in pixels, become
#: the table's --stp-tcols in a style of their own (a server update of the table never wipes it), kept in
#: this browser for the next time; a double click on a grip gives the columns back their first widths.
_RESIZE_JS = """
(() => {
  const KEY = 'stpTableCols';
  const put = (cols) => {
    let el = document.getElementById('stp-tcols-style');
    if (!el) { el = document.createElement('style'); el.id = 'stp-tcols-style'; document.head.appendChild(el); }
    el.textContent = cols ? `.stp-table { --stp-tcols: ${cols}; } `
      + `.stp-table > * { width: max-content; min-width: max(860px, 100%); }` : '';
  };
  if (window.__stpResize) { return; }
  window.__stpResize = true;
  try { const kept = localStorage.getItem(KEY); if (kept) { put(kept); } } catch (e) { /* no storage */ }
  document.addEventListener('pointerdown', (e) => {
    const grip = e.target.closest && e.target.closest('.stp-rsz');
    if (!grip) { return; }
    e.preventDefault();
    e.stopPropagation();
    const head = grip.closest('.stp-thead');
    const cells = [...head.querySelectorAll('[data-head]:not([data-head="box"])')];
    const widths = cells.map((c) => c.getBoundingClientRect().width);
    const i = cells.indexOf(grip.parentElement);
    const rtl = getComputedStyle(head).direction === 'rtl';
    const x0 = e.clientX, w0 = widths[i];
    const cols = () => widths.map((w) => Math.round(w) + 'px').join(' ');
    const move = (ev) => { widths[i] = Math.max(40, w0 + (ev.clientX - x0) * (rtl ? -1 : 1)); put(cols()); };
    const up = () => {
      document.removeEventListener('pointermove', move);
      document.removeEventListener('pointerup', up);
      try { localStorage.setItem(KEY, cols()); } catch (err) { /* kept while the page is open */ }
    };
    document.addEventListener('pointermove', move);
    document.addEventListener('pointerup', up);
  }, true);
  document.addEventListener('dblclick', (e) => {
    if (!(e.target.closest && e.target.closest('.stp-rsz'))) { return; }
    put('');
    try { localStorage.removeItem(KEY); } catch (err) { /* nothing kept */ }
  }, true);
})();
"""


#: The thumbnails load only once in sight, at most four at a time (each asks the site's image route,
#: which may ask NLI): the tiles in sight are queued, one that leaves the sight before its turn is
#: dropped, a loaded image is shown, a failed one makes way for the placeholder.
_THUMBS_JS = """
(() => {
  if (!window.__stpThumbs) {
    const MAX = 4; let active = 0; const seen = new Set();
    const pump = () => {
      for (const img of [...seen]) {
        if (active >= MAX) { break; }
        seen.delete(img);
        if (!document.body.contains(img) || !img.dataset.src || img.getAttribute('src')) { continue; }
        active += 1;
        const box = img.closest('.stp-thumb');
        const done = (ok) => { active -= 1; if (box) { box.classList.add(ok ? 'stp-loaded' : 'stp-noimg'); } pump(); };
        img.addEventListener('load', () => done(true), {once: true});
        img.addEventListener('error', () => done(false), {once: true});
        img.setAttribute('src', img.dataset.src);
      }
    };
    const io = new IntersectionObserver((entries) => {
      entries.forEach((e) => {
        if (e.isIntersecting) { seen.add(e.target); ask(e.target); } else { seen.delete(e.target); }
      });
      pump();
    }, {rootMargin: '150px'});
    // every image: the manuscripts of which a tile stays in sight a moment, their own or a grey place of
    // their others (a reader can stop below the own one), told to the server once each (it reads their
    // image lists and sends their other tiles: ``images_wanted``)
    const own = (el) => {
      const others = el.closest('.stp-every > .stp-others');
      return others ? others.previousElementSibling : el.closest('.stp-every > [data-sys-id]');
    };
    const waiting = new Set(); let timer = null;
    const ask = (el) => {
      const tile = own(el);
      if (!tile || tile.dataset.asked) { return; }
      waiting.add(el);
      clearTimeout(timer);
      timer = setTimeout(() => {
        const inSight = Array.from(waiting).filter((t) => {
          const r = t.getBoundingClientRect();
          return document.body.contains(t) && r.height && r.bottom > -150 && r.top < window.innerHeight + 150;
        });
        waiting.clear();
        const near = Array.from(new Set(inSight.map(own))).filter(Boolean);
        if (!near.length) { return; }
        near.forEach((t) => { t.dataset.asked = '1'; });
        near[0].parentElement.dispatchEvent(new CustomEvent('stp-seen', {detail: near.map((t) => t.dataset.sysId)}));
      }, 200);
    };
    window.__stpThumbs = {scan: () => document.querySelectorAll(
      'img.stp-lazy[data-src]:not([data-watched]), .stp-every [data-wait]:not([data-watched])')
      .forEach((el) => { el.dataset.watched = '1'; io.observe(el); })};
  }
  setTimeout(() => window.__stpThumbs.scan(), 30);
})();
"""


def _page_texts():
    """The text index's pages of a manuscript in order, for the pane's few lines of text; None before
    the index is ready. Read off the loop."""
    try:
        from web.state import state as app_state
        searcher = getattr(app_state, 'searcher', None)
        if not app_state.is_ready() or searcher is None or not hasattr(searcher, 'page_texts'):
            return None
        return searcher.page_texts
    except Exception:   # noqa: BLE001 -- the pane without a preview
        return None


def _best_texts() -> BestTexts:
    """The text each page opens on in Browse, and whose it is (``shared/best_text.py``), with the website's
    own FGP switch; its automatic texts are there once the index is ready."""
    from web.feature_flags import web_fgp_enabled
    from web.state import state as app_state
    return BestTexts(lambda: app_state.searcher if app_state.is_ready() else None, include_fgp=web_fgp_enabled())


def _text_of_image(sys_id: str, image: int, lang: str) -> Optional[list]:
    """The text box's page of one image (from 1; ``BestTexts.of_image``); None when it is not known now: the
    box stays as it is. Off the loop."""
    try:
        return _best_texts().of_image(sys_id, image, lang)
    except Exception:   # noqa: BLE001 -- the text already there, never a crash
        logger.debug("shelf picker: no text of image %s of %s", image, sys_id, exc_info=True)
        return None


def _file_of_image(sys_id: str, image: int) -> Optional[str]:
    """The number a list keeps an image by (Browse's "Add this page": the FL id its page has), None when the
    image has no page. Off the loop."""
    try:
        from web.state import state as app_state
        page = page_of_image(app_state.searcher if app_state.is_ready() else None, sys_id, image)
        return app_state.meta_mgr.parse_full_id_components(page['full_header']).get('fl_id') if page else None
    except Exception:   # noqa: BLE001 -- the manuscript itself
        logger.debug("shelf picker: no page of image %s of %s", image, sys_id, exc_info=True)
        return None


def _community(sys_id: str):
    """What only the community database knows of a manuscript, for the pane: its joins, as partners
    ``(sys_id, shelfmark)``, and how many public comments it has (None: not known). Blocking network
    reads through the anonymous public client, which reads no per-user storage: call it off the loop."""
    partners, comments = [], None
    try:
        from web.supabase_client import get_fragment_joins, get_public_read_client
    except Exception:   # noqa: BLE001 -- no community database here
        return partners, comments
    try:
        for row in get_fragment_joins(fragment_sys_id=sys_id) or ():
            if str(row.get('fragment_a_sys_id') or '') == sys_id:
                partners.append((str(row.get('fragment_b_sys_id') or ''), row.get('fragment_b_shelfmark') or ''))
            else:
                partners.append((str(row.get('fragment_a_sys_id') or ''), row.get('fragment_a_shelfmark') or ''))
    except Exception:   # noqa: BLE001
        logger.debug("shelf picker: no community joins for %s", sys_id, exc_info=True)
    try:
        found = (get_public_read_client().table('comments').select('id', count='exact', head=True)
                 .eq('sys_id', sys_id).eq('is_public', True).execute())
        comments = int(found.count) if found.count is not None else None
    except Exception:   # noqa: BLE001
        logger.debug("shelf picker: no comment count for %s", sys_id, exc_info=True)
    return partners, comments


def _page_count():
    """The text index's pages of a manuscript, for the pane; None (not said) before the index is ready."""
    try:
        from web.services import get_service
        svc = get_service()
        return svc.page_count if getattr(svc, 'is_ready', False) else None
    except Exception:   # noqa: BLE001
        return None


#: The sources of a join, as the pane names them (``shared.shelfmark_tree_details.JOIN_SOURCES``).
_JOIN_SOURCES = {'pgp': 'PGP', 'fjms': 'FJMS', 'community': 'Community'}

#: Each list's scroll is kept across a redraw: a click near the end of the libraries does not throw
#: the list back to its top.
_KEEP_SCROLL_JS = """
if (!window.__stpScrollOn) {
  window.__stpScrollOn = true;
  document.addEventListener('scroll', (e) => {
    const t = e.target;
    if (t && t.dataset && t.dataset.col) { (window.__stpScroll = window.__stpScroll || {})[t.dataset.col] = t.scrollTop; }
  }, true);
}
"""
#: A row brought into sight within its own list only: ``scrollIntoView`` scrolled every box around it too,
#: and on a narrow screen (the columns one under the other, in a box that scrolls) the pane's header --
#: the view switch, the filter -- went out of sight above.
_IN_LIST_JS = """
window.__stpInList = window.__stpInList || ((el, center) => {
  const list = el && el.closest('.stp-list');
  if (!list) { return; }
  const r = el.getBoundingClientRect(), l = list.getBoundingClientRect();
  if (center) { list.scrollTop += (r.top - l.top) - (l.height - r.height) / 2; }
  else if (r.top < l.top) { list.scrollTop += r.top - l.top; }
  else if (r.bottom > l.bottom) { list.scrollTop += r.bottom - l.bottom; }
});
"""
_RESTORE_SCROLL_JS = _IN_LIST_JS + """
setTimeout(() => document.querySelectorAll('.stp-list[data-col]').forEach((el) => {
  const v = (window.__stpScroll || {})[el.dataset.col];
  if (v) { el.scrollTop = v; return; }
  const on = el.querySelector('.stp-on');               // first shown: the chosen row in sight
  if (on) { window.__stpInList(on, false); }
}), 30);
"""
#: The shelfmarks are in as many columns as show every one of them whole: a column is as wide as the
#: longest shelfmark shown (three columns, else two, else one). Measured in the
#: browser, where the font is known; a phone keeps its one column (the CSS does not read the width).
_FIT_GRID_JS = """
setTimeout(() => document.querySelectorAll('.stp-grid').forEach((grid) => {
  let widest = 0;
  grid.querySelectorAll('.stp-row > .stp-sm').forEach((el) => {
    const box = el.previousElementSibling;           // a tick box (multiple choice) takes its room too
    const signs = el.nextElementSibling;             // ... and so do the row's signs
    widest = Math.max(widest, el.scrollWidth + (box ? box.offsetWidth + 8 : 0) + (signs ? signs.offsetWidth + 8 : 0));
  });
  if (widest) { grid.style.setProperty('--stp-leaf', Math.max(140, widest + 24) + 'px'); }
}), 30);
"""
#: A phone draws the crumbs on one line that scrolls sideways: its end, the level
#: shown, is the part in sight. A right-to-left box scrolls to its end with a negative offset.
_CRUMBS_END_JS = """
setTimeout(() => document.querySelectorAll('.stp-crumbs').forEach((c) => {
  c.scrollLeft = getComputedStyle(c).direction === 'rtl' ? -c.scrollWidth : c.scrollWidth;
}), 30);
"""


#: The chips the bar draws; the rest are only behind "+N more".
CHIPS_DRAWN = 40
# The choices that stay ticked when their host takes them, until the reader clears them:
# the Reading Desk's, which a desk opened
# again takes as the same desk (one on the desk already counts as taken). An exclusion or a list's choice
# leaves the picker when taken: its host keeps it, and taking it again would add it twice.
KEEP_CHOSEN_PURPOSES = frozenset({'reading_desk'})
# The reader's last mode of a picker with the switch ("Open more than one"), per purpose
MODE_KEY = 'shelf_picker.multi.'
_BOX = {'all': 'check_box', 'some': 'indeterminate_check_box', 'none': 'check_box_outline_blank'}
_ARIA = {'all': 'true', 'some': 'mixed', 'none': 'false'}

#: The chips bar shows the chips that fit on its one line and "+N more" for the rest: chips are
#: hidden from the last while the bar overflows, in either direction of writing; measured again when
#: the window is resized.
_FIT_CHIPS_JS = """
(() => {
  const bar = document.querySelector('[data-chips="%s"]');
  if (!bar) { return; }
  const fit = () => {
    if (!document.body.contains(bar)) { window.removeEventListener('resize', bar.__stpFit); return; }
    const chips = [...bar.querySelectorAll('.stp-chip')];
    const more = bar.querySelector('.stp-more');
    const extra = parseInt(bar.dataset.extra || '0', 10);
    chips.forEach((c) => { c.style.display = ''; });
    let hidden = 0;
    const label = () => {
      if (!more) { return; }
      const n = hidden + extra;
      more.style.display = n ? 'inline-flex' : 'none';
      more.textContent = (more.dataset.word || '+{n}').replace('{n}', n);
    };
    label();
    for (let i = chips.length - 1; i >= 0 && bar.scrollWidth > bar.clientWidth + 1; i--) {
      chips[i].style.display = 'none';
      hidden += 1;
      label();
    }
  };
  if (!bar.__stpFit) { bar.__stpFit = fit; window.addEventListener('resize', fit); }
  setTimeout(fit, 30);
})();
"""


def _isolated(name: str) -> str:
    """A name set inside a sentence of the other direction (a Latin "Schoeyen" in "בחירת הכל ב־..."):
    isolated (FSI ... PDI), so the sentence keeps its own direction and the count after it its place
    (it was not right to left in Hebrew)."""
    return f"\u2068{name}\u2069" if name else name


def _apply_change(fn, selection: Selection, service, track: bool = False, limit=None) -> tuple:
    """A change to the selection, off the loop (what a node holds is read from the file):
    (changed, the manuscripts it made chosen -- worked out only with ``track``, while a confirm is
    with the host -- the ``Refusal`` of ``limit`` when the change adds past it, the selection then
    left for the caller to drop (a removal always passes), and the chosen sets before and after, for
    the caller to ask the limit again as it commits)."""
    members_of = members_function(service)
    before = selection.chosen_set(members_of) if (track or limit is not None) else None
    changed = bool(fn(selection, members_of))
    if not changed:
        return False, set(), None, None, None
    after = selection.chosen_set(members_of) if (track or limit is not None) else None
    if limit is not None:
        refused = limit.refusal(before, after)
        if refused is not None:
            return False, set(), refused, None, None
    return True, (after - before) if track else set(), None, before, after


def _code_of(sys_id: str) -> str:
    """A manuscript's own library code (``libraries.csv``), which names its chip: a library node may
    hold several codes (Penn's "Katz" and "UPenn"). '' when the catalogue is not loaded."""
    try:
        from web.state import state as app_state
        meta = getattr(app_state, 'meta_mgr', None)
        return (meta.get_library_for_id(sys_id) or '') if meta is not None else ''
    except Exception:   # noqa: BLE001 -- named by its library node instead
        return ''


def _chip_name(service, lang: str):
    """A chip's name with its library's code first ("CUL T-S 32")."""
    def name_of(chip: Chip) -> str:
        return chip_name(service, chip, lang, code_of=_code_of)
    return name_of


def _selection_state(service, selection: Selection, node_ids: tuple, list_node: Optional[str], lang: str) -> dict:
    """What the multiple-choice parts show, read off the loop from a copy of the selection: the
    manuscripts chosen, the chips with their counts, the state of each drawn node's box and of the
    "Select all" over the shelfmarks shown. A box shows what its click acts on: the node's
    manuscripts, wherever they were chosen (a catalogue's list of a chosen volume is ticked too,
    and its click unticks them) -- never a guess from shelf positions."""
    members_of = members_function(service)
    name_of = _chip_name(service, lang)
    chosen = selection.chosen_set(members_of)
    chips = [{'key': chip.key, 'label': name_of(chip), 'node': chip.kind == NODE,
              'count': selection.chip_count(chip, members_of)} for chip in selection.chips]

    def state_of(members: frozenset) -> str:
        hit = members & chosen
        return 'none' if not hit else ('all' if hit == members else 'some')

    nodes = {}
    for nid in node_ids:
        # the drawn rows are read once and not kept: the service keeps the chosen nodes' sets
        nodes[nid] = state_of(service.members_under(nid, keep=False)) if chosen else 'none'
    whole = None
    if list_node:
        node = service.node(list_node)
        if node is not None:
            scope = scope_for(node)
            members = service.members_under(node.id, scope == DIRECT)
            whole = {'id': node.id, 'scope': scope, 'total': len(members), 'name': display_name(node, lang),
                     'state': state_of(members) if chosen else 'none'}
    return {'chosen': frozenset(chosen), 'count': len(chosen), 'chips': chips, 'nodes': nodes, 'whole': whole}


def _resolve(service, selection: Selection, lang: str):
    """What a confirm hands the host: the entries, in the order chosen, and a label naming the chips."""
    return selection.resolve_entries(service), selection.summary(_chip_name(service, lang))


#: The list chooser's choice of a new list (Add to List, several at once).
_NEW_LIST = '__new__'


def _read_lists(lists_mgr, context) -> dict:
    """In a worker thread: the reader's lists and projects, one read of the database. ``context``:
    ``(authed, user_id, client)`` resolved on the event loop (``UserListsManager._worker_context``):
    a worker cannot read the visitor's storage, so the manager's own ``data`` would answer for a
    signed-out visitor there. None for a manager without one (a test's), whose ``data`` is read."""
    if context is not None:
        authed, user_id, client = context
        return lists_mgr._get_cached_data(client=client, user_id=user_id, is_authenticated=authed) or {}
    return getattr(lists_mgr, 'data', None) or {}


async def _load_list_options(lists_mgr) -> dict:
    """The reader's own lists for Add to List (``_list_options``), read off the event loop: the
    manager's ``data`` is a fresh database read, and a slow answer on the loop would hold every
    reader on the server. ``{}`` (a new list only) when the read fails."""
    try:
        worker_context = getattr(lists_mgr, '_worker_context', None)
        context = worker_context() if callable(worker_context) else None
        data = await run.io_bound(_read_lists, lists_mgr, context)
    except Exception:   # noqa: BLE001 -- a new list only
        return {}
    return _list_options(data)


def _list_options(data) -> dict:
    """The reader's own lists a choice can be added to, ``{list_id: name}`` (not the system lists,
    among them the recent list the site fills by itself), as the site's own Add to List offers them,
    from the lists ``data`` read once (``_load_list_options``): asking the manager about each list
    would read them all again from the database, once per list. On the loop: the
    names are translated for the reader."""
    try:
        lists = (data or {}).get('lists', {}) or {}
    except Exception:   # noqa: BLE001 -- a new list only
        return {}
    try:
        from web.user_lists import localize_list_name
    except Exception:   # noqa: BLE001
        def localize_list_name(lst):
            return lst.get('name', '')
    out = {}
    for lid, lst in lists.items():
        if not isinstance(lst, dict) or lst.get('is_system'):
            continue
        out[str(lid)] = localize_list_name(lst) or str(lid)
    return out


def _own_holder(container):
    """A hidden holder in ``container`` to make a dialog in. NiceGUI ties a dialog to the place it is
    made in: a placeholder there deletes the dialog when that place goes, and keeps the dialog object
    alive until then. Made in the page's layout, both stayed for the page's lifetime; made in a holder
    of its own, deleting the holder takes the placeholder."""
    with container:
        return ui.element().classes('hidden')


def _dialog_deleted_on_hide(container) -> ui.dialog:
    """A dialog for one opening: it and its holder (_own_holder) are deleted once it has closed."""
    holder = _own_holder(container)
    with holder:
        dialog = ui.dialog()

    def gone():
        for element in (dialog, holder):
            if not element.is_deleted:
                element.delete()
    dialog.on('hide', gone)
    return dialog


def open_shelf_picker(container, service, on_pick: Optional[Callable[[dict], Any]] = None,
                      start: Optional[str] = None, title: Optional[str] = None, *, mode: str = 'single',
                      purpose: str = '', on_confirm: Optional[Callable[[list, str], Any]] = None,
                      confirm_label: Optional[str] = None, lists_mgr=None,
                      switch_label: Optional[str] = None, limit=None, pick_label: Optional[str] = None,
                      add_to: bool = False, node_boxes: bool = False):
    """Open the dialog.

    Single choice (``mode='single'``): a click on a shelfmark selects it, and the foot's
    button, ``pick_label`` (by default "Select"; "Open" where the pick opens the manuscript), calls
    ``on_pick({sys_id, shelfmark, placement_id})`` (awaited if async) and closes the dialog. A double
    click, or Enter on the selected row, is that button.

    ``add_to`` (the hosts whose pick opens a manuscript): "Add to List" and "Add to Puzzle"
    beside that button, in both modes, on the selected shelfmark or the ticked ones. Add to List: the
    site's list chooser over the picker, which stays open (several: the picker's own, which adds to a
    list or makes one); Add to Puzzle: the Puzzle with them added (up to its 30), the picker closed.
    In the multiple choice both leave the ticks as they are: only the confirm takes them.

    Multiple choice (``mode='multi'``): shelfmarks and whole nodes are ticked into a
    ``shared.shelfmark_tree_selection.Selection`` kept per reader and ``purpose``
    (``web/shelf_selection_store.py``) until it is applied or cleared; the chips bar shows it.
    The confirm button calls ``on_confirm(entries, label)`` (awaited if async) with the entries
    ``[{sys_id, shelfmark, placement_id}]`` in the order chosen and a label naming the chips. It
    answers None when it took them all, else the ids it took (an empty list: none); what it did not
    take stays chosen and the dialog stays open. A purpose of ``KEEP_CHOSEN_PURPOSES`` (the Reading
    Desk's) keeps what was taken ticked too, until the reader clears it; the dialog closes when the
    host took them all. ``lists_mgr``: offer "Add to List".

    ``switch_label``: a switch in the header between the two modes, in this same dialog and at the
    same place (Browse's "Open more than one"); ``mode`` is the one it opens in, and
    the host gives what both need (``on_pick``, and ``purpose`` with ``on_confirm``). Not flipped
    while a confirm or a save is under way.

    ``limit``: a ``shared.shelfmark_tree_limits.SelectionLimit`` asked before a tick is kept:
    a tick that adds past it is not kept and the reader is told the limit; a node too big
    for it is drawn faded and its box tells so instead of ticking (a ticked one unticks).

    ``node_boxes``: a box on every node below the libraries in the multiple choice, which ticks the
    whole node (the search's exclusions, where a whole collection is what is wanted). Elsewhere a
    whole node is taken only by "Select all in <node>" over its shelfmarks."""
    multi = mode == 'multi'
    both = bool(switch_label)                       # the switch: either mode, flipped in place
    if (multi or both) and (not purpose or on_confirm is None):
        raise ValueError("the multiple-choice mode needs a purpose and on_confirm")
    if both and on_pick is None:
        raise ValueError("the switch needs on_pick for its single choice")
    if both:
        # The switch as the reader left it, for this purpose (the header's and the home
        # page's "Open more than one" were off again at each opening)
        multi = bool(safe_user_get(MODE_KEY + purpose, multi))
    lang = get_language()
    labels = {'library': tr('Library'), 'others': tr('All other libraries, A-Z'),
              'in': tr('Shown inside {place}'), 'part': tr('Part: {part}')}
    st = {'path': (), 'filters': {}, 'shown': {}, 'highlight': None, 'parts': {}, 'owed': set(), 'list_node': None,
          'ready': False}
    ms = {'sel': Selection(), 'owner': '', 'state': None, 'sgen': 0, 'ticks': {}, 'boxes': {}, 'whole': None,
          'busy': False, 'warned': False, 'since': None, 'big': {}, 'jticks': {}, 'jall': None}
    lock = asyncio.Lock()
    if multi or both:
        ms['owner'] = store.current_owner()
        ms['sel'] = store.load_selection(purpose, ms['owner'])
    can_save = bool((multi or both) and lists_mgr is not None and GlobalAuthState.is_logged_in())
    # the single choice's selected shelfmark, and the pane's shelfmark and its generation
    one = {'leaf': None, 'rows': {}}
    # ... the pane's contents as shown, the places of its join partners and the holders filled again
    pane = {'gen': 0, 'leaf': None, 'info': None, 'places': {}, 'lines': None, 'joins': None, 'open': False,
            'hidden': not details_shown(safe_user_get(DETAILS_KEY)), 'pages': [], 'page': 0, 'nav': None,
            'img': None, 'chosen': None, 'text': None, 'text_of': None}
    # the shelfmarks pane's view (VX1, kept per reader), the details of the rows (by sys_id, this dialog's
    # language), the thumbnails' addresses (by width, worked out again at each whole drawing), the HTML
    # each row's cells are drawn in, and the one loader (VX5)
    view0, size0 = _view_choice()
    # ``every``: the thumbnails show each manuscript's every image; ``images``: what is known of them
    # (``_every_image``, by sys_id), ``others``: the holders their tiles are drawn in, ``asked``: whose
    # image lists wait to be read
    vw = {'every': _every_choice(), 'images': {}, 'others': {}, 'asked': [], 'asking': False, 'opened': set(),
          'view': view0, 'size': size0, 'rows': {}, 'thumbs': {}, 'cells': {}, 'loading': False, 'again': False}
    words = {'single': pick_label or tr('Select'), 'multi': confirm_label or tr('Done')}
    switch = None

    picker_holder = _own_holder(container)   # the picker and its quick look go with it, once closed
    with container:
        ui.add_css(_CSS)
        with picker_holder, ui.dialog() as dialog, ui.card().classes('stp-card').props(
                f'dir={"rtl" if is_rtl() else "ltr"} data-testid="shelf-picker"') as card_el:
            with ui.row().classes('w-full items-center justify-between no-wrap'):
                h3(title or tr('Pick from the shelf'), classes='text-lg font-semibold m-0')
                ui.element('div').style('flex: 1 1 auto;')
                pane_btn = ui.button(icon='view_sidebar', on_click=lambda: set_pane_hidden(not pane['hidden'])).props(
                    f'flat round dense data-testid="shelf-details-toggle" '
                    f'aria-pressed="{"false" if pane["hidden"] else "true"}" '
                    f'aria-label="{_attr(tr("Show or hide the details pane"))}"').classes(
                    'stp-pane-toggle').tooltip(tr('Show or hide the details pane'))
                if both:
                    switch = ui.switch(switch_label, value=multi, on_change=lambda e: flip(e)).props(
                        'dense color=primary data-testid="shelf-picker-switch"').classes('stp-switch')
                ui.button(icon='close', on_click=dialog.close).props(
                    f'flat round dense aria-label="{tr("Close")}"')
            crumbs_row = ui.element('div').classes('stp-crumbs w-full')
            chips_row = None
            if multi or both:
                chips_row = ui.element('div').classes('stp-chips w-full').props(f'data-chips="{dialog.id}"')
            with ui.element('div').classes('stp-main w-full' + (' stp-pane-hidden' if pane['hidden'] else '')) as main_el:
                body = ui.element('div').classes('stp-body')
                # not a live region: it holds a manuscript's whole text, read only when the reader goes to it
                details = ui.element('div').classes('stp-details').props('role="region" data-testid="shelf-details"')
                details.props['aria-label'] = tr('Details')
                # the pane's head stays as it is while the pane goes from one shelfmark to the next (its
                # arrows keep their place and the keyboard); its name and the body are drawn for each
                with details:
                    pane_head = ui.element('div').classes('stp-d-head')
                    with pane_head:
                        ui.button(icon='chevron_right' if is_rtl() else 'chevron_left',
                                  on_click=lambda: step_leaf(-1)).props(
                            f'flat round dense aria-label="{_attr(tr("Previous shelfmark"))}" '
                            'data-testid="shelf-leaf-prev"').tooltip(tr('Previous shelfmark'))
                        pane_name = ui.element('div').classes('stp-d-name')
                        ui.button(icon='chevron_left' if is_rtl() else 'chevron_right',
                                  on_click=lambda: step_leaf(1)).props(
                            f'flat round dense aria-label="{_attr(tr("Next shelfmark"))}" '
                            'data-testid="shelf-leaf-next"').tooltip(tr('Next shelfmark'))
                    pane_head.set_visibility(False)
                    pane_body = ui.element('div').classes('stp-d-body')
                # A phone: the pane folded to this one line under the list, the shelfmark clicked last and a
                # button that opens the pane over the list (shown by the CSS there only).
                with ui.element('div').classes('stp-pbar').props('data-testid="shelf-details-bar"'):
                    bar_label = ui.label('').classes('stp-pbar-sm').props('dir="auto"')
                    bar_btn = ui.button(tr('Details'), icon='expand_less').props(
                        f'flat dense no-caps aria-expanded="false" aria-controls="c{details.id}"').classes(
                        'stp-pbar-btn').on('click', lambda: set_pane_open(not pane['open']))
            count_label = clear_btn = list_btn = puzzle_btn = None
            with ui.element('div').classes('stp-foot w-full') as foot:
                if multi or both:
                    count_label = ui.label('').classes('stp-total').props('aria-live="polite"')
                ui.element('div').style('flex: 1 1 auto;')
                # aria-label and a tooltip: a narrow screen's multiple choice shows these three as their icons
                # alone (no tooltips there)
                if multi or both:
                    clear_btn = ui.button(tr('Clear'), icon='delete_sweep', on_click=lambda: clear_all()).props(
                        f'flat dense no-caps aria-label="{_attr(tr("Clear"))}"').classes('stp-clear').tooltip(
                        tr('Clear'))
                if add_to or can_save:
                    list_btn = ui.button(tr('Add to List'), icon='playlist_add', on_click=lambda: add_to_list()).props(
                        f'flat dense no-caps aria-label="{_attr(tr("Add to List"))}"').classes('stp-save').tooltip(
                        tr('Add to List'))
                if add_to:
                    puzzle_btn = ui.button(tr('Add to Puzzle'), icon='extension', on_click=lambda: add_to_puzzle()).props(
                        f'flat dense no-caps aria-label="{_attr(tr("Add to Puzzle"))}"').classes('stp-puzzle').tooltip(
                        tr('Add to Puzzle'))
                confirm_btn = ui.button(words['multi' if multi else 'single'], icon='check',
                                        on_click=lambda: confirm() if multi else pick_selected()).props(
                    'unelevated no-caps color=primary data-testid="shelf-picker-confirm"').classes('stp-confirm')

    def show_mode():
        """What each mode shows: the chips, the count and Clear in the multiple choice; the confirm's
        word; the list button in the single choice only where it adds (``add_to``)."""
        if chips_row is not None:
            chips_row.set_visibility(multi)
        for el in (count_label, clear_btn):
            if el is not None:
                el.set_visibility(multi)
        if list_btn is not None:
            list_btn.set_visibility(multi or add_to)
        confirm_btn.set_text(words['multi' if multi else 'single'])
        if multi:                                   # a phone: the foot on one line (the CSS)
            foot.classes(add='stp-foot-multi')
        else:
            foot.classes(remove='stp-foot-multi')
        enable_actions()

    def enable_actions():
        """The foot's buttons act on something: the selected shelfmark (single), the ticked ones (multi)."""
        if multi:
            on = bool((ms['state'] or {}).get('count', 0)) and not ms['busy']
        else:
            on = one['leaf'] is not None
        for btn in (confirm_btn, list_btn, puzzle_btn):
            if btn is None:
                continue
            if on:
                btn.enable()
            else:
                btn.disable()

    async def set_mode(want: bool) -> bool:
        """The other mode, in this dialog and at the same place: by the header's switch, or by a join's
        box in the pane, which turns the multiple choice on. Not while a confirm or a save is under
        way (False)."""
        nonlocal multi
        if want == multi:
            return True
        if ms['busy']:
            return False
        multi = want
        if both:
            safe_user_set(MODE_KEY + purpose, want)   # the next opening starts in it
        if switch is not None and bool(switch.value) != want:
            switch.value = want                     # its handler finds the mode already set
        show_mode()
        if pane['info'] is not None and pane['joins'] is not None and not pane['joins'].is_deleted:
            fill_joins(pane['info'])                # the joins' boxes as this mode has them
        if st['ready']:                             # still opening: its first drawing reads the mode
            await draw()
        return True

    async def flip(event):
        """The header's switch."""
        if not await set_mode(bool(event.value)):
            event.sender.value = multi              # a confirm or a save is under way: it stays as it is

    def chosen_image(leaf) -> Optional[int]:
        """The image of the shelfmark the reader chose (from 1): its tile clicked, or the pane's arrows; None
        when they chose none (a microfilm's middle image is only where the pane opens)."""
        if pane['leaf'] is not None and pane['leaf'].id == leaf.id and pane['chosen'] is not None:
            return pane['chosen'] + 1
        return None

    def selection_of(leaf, at: Optional[int] = None) -> dict:
        """What is handed on: the shelfmark, and the image chosen (``image``, from 1): the quick look's *at*
        (from 0), else the pane's."""
        image = at + 1 if at is not None else chosen_image(leaf)
        return {**leaf.as_selection(), **({'image': image} if image else {})}

    async def pick(leaf, at: Optional[int] = None):
        if multi:                                   # a row drawn before the switch, clicked during the redraw
            return
        dialog.close()
        outcome = on_pick(selection_of(leaf, at))
        if inspect.isawaitable(outcome):
            await outcome

    def mark_selected(leaf_id: Optional[str]):
        """The selected row shown chosen (``stp-on``, ``aria-selected``), the one before not."""
        for lid, rows in list(one['rows'].items()):
            alive = [r for r in rows if not r.is_deleted]
            if not alive:
                del one['rows'][lid]
                continue
            one['rows'][lid] = alive
            for row in alive:
                if lid == leaf_id:
                    row.classes(add='stp-on')
                    row.props('aria-selected="true"')
                else:
                    row.classes(remove='stp-on')
                    row.props('aria-selected="false"')

    async def select(leaf):
        """Single choice: a click (Enter, Space) selects the shelfmark; the foot's button acts on it."""
        if multi:
            return
        every = vw['every'] and vw['view'] == 'gallery' and leaf.sys_id in vw['others']      # a tile here
        if one['leaf'] is not None and one['leaf'].id == leaf.id and pane['leaf'] is not None \
                and pane['leaf'].id == leaf.id:
            if every and pane['pages']:             # its own tile again, after another of its images
                step_page(-pane['page'])
            return                                  # selected and shown already (a double click's second)
        if every and (pane.get('want') or ('',))[0] != leaf.id:
            pane['want'] = (leaf.id, 0)             # its own tile shows its first image, a microfilm's too
        one['leaf'] = leaf
        st['highlight'] = leaf.id                   # kept by a redraw
        mark_selected(leaf.id)
        enable_actions()
        await show_details(leaf)

    async def enter(leaf):
        """Enter on the selected row is the button; on another row it selects that one."""
        if not multi and one['leaf'] is not None and one['leaf'].id == leaf.id:
            await pick_selected()
        else:
            await select(leaf)

    async def double(leaf):
        """A double click is the button, for the row clicked."""
        if multi:
            return
        one['leaf'] = leaf
        await pick_selected()

    async def pick_selected():
        if multi or one['leaf'] is None:
            return
        await pick(one['leaf'])

    # -- the pane: the shelfmark clicked last ------------------------------------------

    def draw_empty_pane():
        pane_head.set_visibility(st.get('stepping', False))   # a step under way: its arrows stay (step_leaf)
        pane_name.clear()
        pane_body.clear()
        with pane_body:
            ui.label(tr('Choose a shelfmark to see it here')).classes('stp-hint')
        show_on_bar(None)

    def set_pane_open(on: bool):
        """A phone's pane over the list (``stp-pane-open`` on the main area), or folded. Kept here, not
        in the browser: a pane emptied while open (a way back, a filter) folds with it,
        where a class set in the browser stayed, over the list, with its button gone."""
        pane['open'] = on
        if on:
            main_el.classes(add='stp-pane-open')
        else:
            main_el.classes(remove='stp-pane-open')
        bar_btn.props(f'aria-expanded="{"true" if on else "false"}"')

    def set_pane_hidden(hidden: bool):
        """The details pane hidden or shown by the reader (a wide screen), the choice kept per reader."""
        pane['hidden'] = hidden
        if hidden:
            main_el.classes(add='stp-pane-hidden')
        else:
            main_el.classes(remove='stp-pane-hidden')
        pane_btn.props(f'aria-pressed="{"false" if hidden else "true"}"')
        safe_user_set(DETAILS_KEY, not hidden)

    def show_on_bar(leaf):
        """The phone's folded pane: the shelfmark the pane shows and its button, or the pane's hint
        (and folded: an empty pane is not left over the list)."""
        if leaf is None:
            set_pane_open(False)
            bar_label.set_text(tr('Choose a shelfmark to see it here'))
            bar_label.classes(add='stp-hint')
            bar_btn.set_visibility(False)
        else:
            bar_label.set_text(leaf.shelfmark or leaf.label)
            bar_label.classes(remove='stp-hint')
            bar_btn.set_visibility(True)

    def field(caption: str, key: str):
        """A labelled field of the pane: its label, then what the caller puts in it."""
        el = ui.element('div').classes(f'stp-d-field stp-d-f-{key}').props(f'data-field="{key}"')
        with el:
            ui.label(caption).classes('stp-d-cap')
        return el

    def draw_pane(info: dict):
        """The pane as labelled fields: the shelfmark in its head, between the arrows to the ones beside
        it; under it the thumbnail, the other shelfmarks, the title, the text, the field lines, the joins
        and the links. Answers the holder of the thumbnail, hidden until the image comes."""
        pane_head.set_visibility(True)
        pane_name.clear()
        with pane_name, field(tr('Shelfmark'), 'sm'):
            ui.label(info['shelfmark']).classes('stp-d-sm').props(
                'dir="auto" data-testid="shelf-details-shelfmark"')
            if info.get('part'):
                ui.label(labels['part'].format(part=info['part'])).props('dir="auto"')
        pane_body.clear()
        with pane_body:
            thumb = ui.element('div').classes('stp-d-thumb')
            thumb.set_visibility(False)
            with ui.element('div').classes('stp-d-text'):
                if info.get('others'):
                    with field(tr('Other shelfmarks'), 'others').props('data-testid="shelf-details-others"'):
                        for other in info['others']:
                            ui.label(other).props('dir="auto"')
                if info.get('title'):
                    with field(tr('Title'), 'title'):
                        ui.label(info['title']).props('dir="auto" data-testid="shelf-details-title"')
                pane['text'] = ui.element('div').style('display: contents')
                fill_text(info.get('text') or [])
                pane['lines'] = ui.element('div').classes('stp-d-lines').props('data-testid="shelf-details-facts"')
                fill_fields(info)
                pane['joins'] = ui.element('div').classes('stp-d-field stp-d-f-joins').props(
                    'data-field="joins" data-testid="shelf-details-joins"')
                fill_joins(info)
                links = [link for link in info.get('links') or () if link.get('url')]
                if links:
                    with field(tr('Links'), 'links').props('data-testid="shelf-details-links"'):
                        with ui.element('div').classes('stp-d-links'):
                            for link in links:
                                ui.link(link.get('label') or link['url'], link['url'], new_tab=True).props(
                                    f'data-link="{_attr(link.get("key") or "")}"')
        return thumb

    def draw_text(pages: list):
        """Every page's text as stored, each under its number and whose text it is: line breaks kept, nothing
        cut, in a read-only box that scrolls (the keyboard too: it takes the focus)."""
        box = ui.element('div').classes('stp-d-textbox').props(
            'tabindex="0" role="region" data-testid="shelf-details-text"')
        box.props['aria-label'] = tr('Text')
        with box:
            for page in pages:
                said = [tr('Page {n}').format(n=page['page'])] if page.get('page') else []
                if page.get('credit'):
                    said.append(page['credit'].in_words(tr, on_screen=True))
                ui.label(' · '.join(said)).classes('stp-d-page')
                ui.label(page.get('text') or '').classes('stp-d-pagetext').props('dir="auto"')

    def fill_text(pages: list, image: Optional[int] = None):
        """The text field, drawn again when another image is shown. *image* (from 1): the one it is of, which
        may have none."""
        holder = pane['text']
        if holder is None or holder.is_deleted:
            return
        holder.clear()
        if not pages and image is None:
            return
        with holder, field(tr('Text'), 'text'):
            if pages:
                draw_text(pages)
            else:
                ui.label(f"{tr('Page {n}').format(n=image)} \u00b7 {tr('No text for this page')}").classes(
                    'stp-d-page').props('data-testid="shelf-details-no-text"')

    async def text_of(image: int, only_if_any: bool = False):
        """The text box shows the text of image *image* (from 0); the newest asked for wins. *only_if_any*:
        where the pane opens by itself, an image without a text leaves the box at the first page that has one."""
        leaf, gen = pane['leaf'], pane['gen']
        pane['text_of'] = image
        found = await run.io_bound(_text_of_image, leaf.sys_id, image + 1, lang)
        if gen != pane['gen'] or pane['text_of'] != image or found is None or (only_if_any and not found):
            return
        fill_text(found, image + 1)

    def fill_fields(info: dict):
        """The field lines (``field_lines``): each label bold, its value plain, a line's pairs joined
        by " · "; filled again when the community's comments are counted."""
        lines = pane['lines']
        if lines is None or lines.is_deleted:
            return
        lines.clear()
        with lines:
            for key, pairs in field_lines(info, tr):
                text = ' · '.join(f"<b>{html.escape(str(label))}</b>: {html.escape(str(value))}"
                                  for label, value in pairs)
                ui.html(text, sanitize=False).props(f'dir="auto" data-fact="{_attr(key)}"')

    def fill_joins(info: dict):
        """The joins, one row each: a box that chooses the partner as a tick in the list does (in a
        picker with the multiple choice; it turns it on), its shelfmark a link to it on the shelf, and
        its sources. A partner with no id or no place is its shelfmark alone."""
        holder = pane['joins']
        if holder is None or holder.is_deleted:
            return
        holder.clear()
        ms['jticks'], ms['jall'] = {}, None
        joins = info.get('joins') or []
        holder.set_visibility(bool(joins))
        if not joins:
            return
        chosen = ((ms['state'] or {}).get('chosen') or set()) if multi else set()
        placed_ids = [j.get('sys_id') for j in joins if j.get('sys_id') and pane['places'].get(j.get('sys_id'))]
        with holder:
            with ui.element('div').classes('stp-d-jhead'):
                if (multi or both) and len(placed_ids) > 1:
                    # a box before "Joins": every partner on the shelf ticked, some, or none; a click ticks
                    # them all, or unticks them when all are (one change)
                    state = _joins_state(placed_ids, chosen)
                    with ui.element('span').classes('stp-node-box stp-d-jall').props(
                            f'role="checkbox" aria-checked="{_ARIA[state]}" tabindex="0" '
                            'data-testid="shelf-joins-all"') as all_box:
                        all_icon = ui.icon(_BOX[state]).classes('stp-box')
                    all_box.props['aria-label'] = tr('Choose all the joins')
                    handler = (lambda _e=None: tick_partners(ms['jall'][2] != 'all' if ms['jall'] else True))
                    all_box.on('click', handler).on('keydown.enter', handler).on('keydown.space.prevent', handler)
                    ms['jall'] = (all_box, all_icon, state, tuple(placed_ids))
                ui.label(tr('Joins')).classes('stp-d-cap')
            for join in joins:
                sys_id = join.get('sys_id') or ''
                name = join.get('shelfmark') or sys_id
                placed = pane['places'].get(sys_id) if sys_id else None
                with ui.element('div').classes('stp-d-join').props(f'data-join="{_attr(sys_id or name)}"'):
                    if placed is not None and (multi or both):
                        state = 'all' if sys_id in chosen else 'none'
                        with ui.element('span').classes('stp-node-box stp-d-jbox').props(
                                f'role="checkbox" aria-checked="{_ARIA[state]}" tabindex="0" '
                                f'data-join-box="{_attr(sys_id)}"') as box:
                            icon = ui.icon(_BOX[state]).classes('stp-box')
                        box.props['aria-label'] = tr('Choose {name}').format(name=name)
                        handler = (lambda _e=None, s=sys_id, b=box: tick_partner(s, b))
                        box.on('click', handler).on('keydown.enter', handler).on('keydown.space.prevent', handler)
                        ms['jticks'].setdefault(sys_id, []).append((box, icon))
                    if placed is not None:
                        go_there = (lambda _e=None, s=sys_id: reveal(s))
                        ui.link(name).props('tabindex="0" role="button" dir="auto"').on('click', go_there).on(
                            'keydown.enter', go_there).on('keydown.space.prevent', go_there)
                    else:
                        ui.label(name).props('dir="auto"')
                    sources = [_JOIN_SOURCES.get(s, s) for s in join.get('sources') or ()]
                    if sources:
                        ui.label(', '.join(tr(s) for s in sources)).classes('stp-d-src')

    async def show_details(leaf):
        """The pane shows ``leaf``: its text from local data, then its thumbnail, each off the loop,
        where no NiceGUI or per-user storage call is made. A newer click wins."""
        pane['gen'] = gen = pane['gen'] + 1
        pane['leaf'] = leaf
        want, pane['want'] = pane.get('want'), None
        at = want[1] if want is not None and want[0] == leaf.id else None     # the image clicked (every image)
        show_on_bar(leaf)
        pane.update(pages=[], page=0, nav=None, img=None, zoom=None, chosen=at, text=None, text_of=at)
        meta, pages_of, texts_of = _meta_mgr(), _page_count(), _page_texts()
        info, places = await run.io_bound(_pane_info, service, leaf, lang, meta, pages_of, texts_of, _best_texts())
        if gen != pane['gen'] or details.is_deleted or not info:
            return
        pane['info'], pane['places'] = info, dict(places)
        thumb = draw_pane(info)
        if at is not None:
            background_tasks.create(text_of(at), name='shelf-picker-text')
        # the tiles' address when they have it (the browser serves it from its cache: no new fetch), else
        # one of the tiles' width, so a gallery drawn later takes it from the cache too
        url = known_thumb_url(leaf.sys_id)
        if at is not None:
            url = await run.io_bound(_page_src, leaf.sys_id, leaf.shelfmark or leaf.label, at + 1,
                                     _THUMB_WIDTH[vw['size']])
        elif url is None:
            url = await run.io_bound(_thumbnail_src, leaf.sys_id, leaf.shelfmark or leaf.label,
                                     _THUMB_WIDTH[vw['size']])
        if gen != pane['gen'] or thumb.is_deleted:
            return
        if url:
            with thumb:
                with ui.element('div').classes('stp-d-zoom').props('data-testid="shelf-details-zoom"') as zoom_box:
                    img = ui.element('img').on('error', lambda _e=None, t=thumb: t.set_visibility(False))  # none: no broken one
                # under the picture: the manuscript's other images (filled by load_pages), zoom out / in
                with ui.element('div').classes('stp-d-ibar'):
                    bar_nav = ui.element('div').classes('stp-d-pnav')
                    for icon, degrees, tip, test in (('rotate_left', -90, 'Rotate left', 'shelf-rotate-left'),
                                                     ('rotate_right', 90, 'Rotate right', 'shelf-rotate-right')):
                        ui.button(icon=icon, on_click=lambda _e=None, d=degrees, z=zoom_box: _run_js(
                            z, f'window.__stpZoom && __stpZoom.rotate({z.id}, {d});')).props(
                            f'flat round dense size=sm aria-label="{_attr(tr(tip))}" data-testid="{test}"').tooltip(
                            _key_tip(tip, 'Shift+R' if degrees < 0 else 'R'))
                    for icon, factor, tip, test in (('zoom_out', 0.8, 'Zoom out', 'shelf-zoom-out'),
                                                    ('zoom_in', 1.25, 'Zoom in', 'shelf-zoom-in')):
                        ui.button(icon=icon, on_click=lambda _e=None, f=factor, z=zoom_box: _run_js(
                            z, f'window.__stpZoom && __stpZoom.by({z.id}, {f});')).props(
                            f'flat round dense size=sm aria-label="{_attr(tr(tip))}" data-testid="{test}"').tooltip(
                            _key_tip(tip, '+' if factor > 1 else '-'))
                    # the quick look: this shelfmark filling the window, at this page and turn (Q from a list)
                    ui.button(icon='fullscreen', on_click=lambda _e=None, lf=leaf, z=zoom_box: open_look(
                        lf, pane['page'], z.id)).props(
                        f'flat round dense size=sm aria-label="{_attr(tr("Quick look"))}" '
                        'data-testid="shelf-quick-look"').tooltip(f"{tr('Quick look')} (Q)")
            # set as values, not parsed from a props string (which keeps an escaped "&amp;" as it is)
            img.props.update({'src': url, 'alt': info['shelfmark'], 'loading': 'lazy', 'draggable': 'false'})
            img.update()
            thumb.set_visibility(True)
            pane['img'], pane['zoom'] = img, zoom_box
            _run_js(zoom_box, _ZOOM_JS + f'__stpZoom.init({zoom_box.id});')
            background_tasks.create(load_pages(gen, bar_nav, leaf, info, url, at), name='shelf-picker-pages')
        # what only the community database knows, last: a network read
        partners, comments, places = await run.io_bound(_community_and_places, service, leaf.sys_id)
        if gen != pane['gen'] or details.is_deleted:
            return
        add_joins(info, partners, 'community')
        pane['places'].update(places)
        if comments:
            info['comments'] = comments
        fill_fields(info)
        fill_joins(info)

    async def load_pages(gen: int, holder, leaf, info: dict, first: str, at: Optional[int] = None):
        """The manuscript's other images: previous / next under its picture and where it is ("2 of 6"),
        when it has more than one; the next one asked of the browser before it is wanted. ``first``: the
        address on show, image ``at`` when one was clicked."""
        total, start = await run.io_bound(_opening, leaf.sys_id)
        if gen != pane['gen'] or holder.is_deleted or total < 2:
            return
        name = leaf.shelfmark or leaf.label
        width = _THUMB_WIDTH['m']
        start = start if 0 <= start < total else 0
        shown = start if _MIDDLE in first else 0   # which of the images the one on show (the tile's) is
        if at is not None and at < total:
            start = shown = at
        pages = [_page_src(leaf.sys_id, name, p, width) for p in range(1, total + 1)]
        pages[shown] = first
        pane['pages'], pane['page'] = pages, shown
        if start != shown and pane['img'] is not None and not pane['img'].is_deleted:
            # a microfilm opens on its middle image (opening_image): past the START target and the card
            pane['page'] = start
            pane['img'].props['src'] = pages[start]
            pane['img'].update()
        if at is None and pane['page'] and pane['text_of'] is None:
            background_tasks.create(text_of(pane['page'], only_if_any=True), name='shelf-picker-text')
        rtl = is_rtl()
        with holder:
            with ui.element('div').classes('stp-d-pnav').props('data-testid="shelf-details-pages"') as nav:
                prev_btn = ui.button(icon='chevron_right' if rtl else 'chevron_left',
                                     on_click=lambda: step_page(-1)).props(
                    f'flat round dense size=sm aria-label="{_attr(tr("Previous image"))}" '
                    'data-testid="shelf-page-prev"').tooltip(_key_tip('Previous image', f'Shift+{_arrow_keys(rtl)[0]}'))
                where = ui.label('').props('aria-live="polite"')
                next_btn = ui.button(icon='chevron_left' if rtl else 'chevron_right',
                                     on_click=lambda: step_page(1)).props(
                    f'flat round dense size=sm aria-label="{_attr(tr("Next image"))}" '
                    'data-testid="shelf-page-next"').tooltip(_key_tip('Next image', f'Shift+{_arrow_keys(rtl)[1]}'))
        pane['nav'] = (nav, prev_btn, where, next_btn)
        draw_page_nav()
        prefetch_page(pane['page'] + 1)

    def draw_page_nav():
        nav = pane['nav']
        if not nav or nav[0].is_deleted:
            return
        _nav, prev_btn, where, next_btn = nav
        total, page = len(pane['pages']), pane['page']
        where.set_text(tr('Image {n} of {total}').format(n=page + 1, total=total))
        prev_btn.set_enabled(page > 0)
        next_btn.set_enabled(page < total - 1)

    def prefetch_page(page: int):
        """The image after the one shown, asked of the browser (its cache has it when it is wanted)."""
        pages, img = pane['pages'], pane['img']
        if 0 < page < len(pages) and pages[page] and img is not None and not img.is_deleted:
            # through the picture's own client: this runs in a background task too (load_pages), which has
            # no page context for ui.run_javascript
            _run_js(img, f'(new Image()).src = {json.dumps(pages[page])};')

    def step_page(step: int):
        pages, img = pane['pages'], pane['img']
        page = max(0, min(len(pages) - 1, pane['page'] + step))
        if page == pane['page'] or img is None or img.is_deleted or not pages[page]:
            return
        pane['page'] = pane['chosen'] = page
        background_tasks.create(text_of(page), name='shelf-picker-text')
        img.props['src'] = pages[page]
        img.update()
        zoom_box = pane.get('zoom')
        if zoom_box is not None and not zoom_box.is_deleted:      # the next page opens fitted
            _run_js(zoom_box, f'window.__stpZoom && __stpZoom.reset({zoom_box.id});')
        draw_page_nav()
        prefetch_page(page + step)

    async def step_leaf(step: int):
        """The pane's arrows: the list's previous / next shelfmark, chosen as a click chooses it (several at
        once: shown, never ticked); past the list's ends the shelf's previous / next manuscript, the picker
        going to its group."""
        leaf = pane['leaf']
        if leaf is None:
            return
        target, _group = await beside(leaf, step)
        if dialog.is_deleted or pane['leaf'] is not leaf:
            return                                  # another shelfmark was chosen meanwhile
        if target is None:
            ui.notify(tr('At the end of the shelf') if step > 0 else tr('At the start of the shelf'),
                      type='info', position='top')
            return
        if not any(lf.id == target.id for lf in look_rows()):
            st['stepping'] = True
            try:
                await reveal(target.id)
            finally:
                st['stepping'] = False
                if pane['leaf'] is None and not dialog.is_deleted:
                    pane_head.set_visibility(False)      # it was not reached: the pane is empty
            return
        if multi:
            one['leaf'] = target                    # the switch back to one acts on it, as after a join's link
            st['highlight'] = target.id             # kept by a redraw
            for el, _icon in (tick for ticks in ms['ticks'].values() for tick in ticks):
                if not el.is_deleted:
                    el.classes(**{'add' if el.props.get('data-leaf') == target.id else 'remove': 'stp-on'})
        _run_js(body, _IN_LIST_JS + 'window.__stpInList(document.querySelector('
                      + json.dumps(f'[data-leaf="{target.id}"]') + '), false);')
        await (show_details(target) if multi else select(target))

    # -- the quick look: one shelfmark's picture filling the window ---------------

    look = {'dlg': None, 'leaf': None, 'gen': 0, 'pages': [], 'page': 0, 'next': '', 'parts': None,
            'for_pick': False, 'chosen': None}

    def look_rows() -> list:
        """The shelfmarks of the list under the quick look, in its order (its rows drawn so far)."""
        return [r['leaf'] for r in (st.get('leaves') or {}).get('rows') or () if r.get('leaf') is not None]

    def look_at() -> int:
        leaf = look['leaf']
        return next((i for i, lf in enumerate(look_rows()) if leaf is not None and lf.id == leaf.id), -1)

    async def beside(leaf, step: int) -> tuple:
        """The shelfmark before or after ``leaf`` and its group's name: the list's; past its ends (or for
        one outside it) the shelf's previous / next manuscript. (None, '') at the library's ends."""
        rows = look_rows()
        at = next((i for i, lf in enumerate(rows) if lf.id == leaf.id), -1)
        if at >= 0 and 0 <= at + step < len(rows):
            return rows[at + step], ''

        def neighbour():
            target = service.neighbours(leaf.id)[1 if step > 0 else 0]
            node = service.node(target.node_id) if target is not None else None
            return target, (display_name(node, lang) if node is not None else '')
        return await run.io_bound(neighbour) or (None, '')     # None: the app is stopping

    def build_look():
        """The quick look's dialog, once a picker: built when first asked for."""
        rtl = is_rtl()

        back, forward = _arrow_keys(rtl)

        def tool(icon: str, tip: str, test: str, handler, classes: str = '', key: str = ''):
            button = ui.button(icon=icon, on_click=handler).props(
                f'flat round dense aria-label="{_attr(tr(tip) if tip else "")}" data-testid="{test}"').classes(classes)
            if tip and 'stp-look-off' not in classes:
                button.tooltip(_key_tip(tip, key) if key else tr(tip))
            return button

        def zoom_js(code: str):
            box = look['parts']['box'] if look['parts'] else None
            if box is not None and not box.is_deleted:
                _run_js(box, 'window.__stpZoom && ' + code.replace('ID', str(box.id)))

        with picker_holder:
            with ui.dialog().props('maximized') as dlg, ui.card().classes('stp-look').props(
                    f'dir={"rtl" if rtl else "ltr"} data-testid="shelf-look"'):
                # the bar in three groups: back to the list and the shelfmark with its arrows (the start side),
                # its images (the middle), the picture's tools and the choice (the end side)
                with ui.element('div').classes('stp-look-bar'):
                    with ui.element('div').classes('stp-look-head'):
                        tool('close', 'Back to the list', 'shelf-look-close', dlg.close, key='Esc')
                        prev_btn = tool('chevron_right' if rtl else 'chevron_left', 'Previous shelfmark',
                                        'shelf-look-prev', lambda: look_step(-1), key=back)
                        with ui.element('div').classes('stp-look-name'):
                            title = ui.label('').classes('stp-look-title').props('dir="auto"')
                            where = ui.label('').classes('stp-look-where')
                        next_btn = tool('chevron_left' if rtl else 'chevron_right', 'Next shelfmark',
                                        'shelf-look-next', lambda: look_step(1), key=forward)
                    with ui.element('div').classes('stp-look-mid'):
                        with ui.element('div').classes('stp-d-pnav') as pnav:
                            page_prev = tool('chevron_right' if rtl else 'chevron_left', 'Previous image',
                                             'shelf-look-page-prev', lambda: look_page(-1), key=f'Shift+{back}')
                            page_label = ui.label('').classes('stp-look-plabel').props('aria-live="polite"')
                            page_next = tool('chevron_left' if rtl else 'chevron_right', 'Next image',
                                             'shelf-look-page-next', lambda: look_page(1), key=f'Shift+{forward}')
                    with ui.element('div').classes('stp-look-tools'):
                        tool('rotate_left', 'Rotate left', 'shelf-look-rotate-left',
                             lambda: zoom_js('__stpZoom.rotate(ID, -90);'), key='Shift+R')
                        tool('rotate_right', 'Rotate right', 'shelf-look-rotate-right',
                             lambda: zoom_js('__stpZoom.rotate(ID, 90);'), key='R')
                        tool('zoom_out', 'Zoom out', 'shelf-look-zoom-out', lambda: zoom_js('__stpZoom.by(ID, 0.8);'),
                             key='-')
                        tool('zoom_in', 'Zoom in', 'shelf-look-zoom-in', lambda: zoom_js('__stpZoom.by(ID, 1.25);'),
                             key='+')
                        # several at once: the shelfmark's box; one: Space chooses it (this button, hidden) and
                        # the picker's own button takes it
                        choose_btn = ui.button(tr('Chosen'), icon=_BOX['none'], on_click=lambda: look_choose()).props(
                            'flat dense no-caps data-testid="shelf-look-choose"').classes('stp-look-choose')
                        open_btn = ui.button('', on_click=lambda: look_open()).props(
                            'unelevated dense no-caps color=primary data-testid="shelf-look-open"').classes(
                            'stp-look-act')
                        tool('first_page', '', 'shelf-look-first', lambda: look_go(0), 'stp-look-off')
                        tool('last_page', '', 'shelf-look-last', lambda: look_go(-1), 'stp-look-off')
                with ui.element('div').classes('stp-look-stage'):
                    with ui.element('div').classes('stp-d-zoom stp-look-zoom').props(
                            'data-testid="shelf-look-zoom"') as box:
                        # its address is the browser's (_LOOK_JS), never set here: an update from here
                        # would put back an old one
                        ui.element('img').props('draggable=false')
                    ui.spinner(size='42px').classes('stp-look-spin')
                    none = ui.label(tr('No image')).classes('stp-look-none')
                    none.set_visibility(False)
            # closed by Esc, its button, Q or a click outside (the value: a close made here fires it too)
            dlg.on_value_change(lambda e: None if e.value else background_tasks.create(
                look_closed(), name='shelf-picker-look-closed'))
        look['dlg'] = dlg
        look['parts'] = {'prev': prev_btn, 'next': next_btn, 'title': title, 'where': where, 'pnav': pnav,
                         'page_prev': page_prev, 'page_label': page_label, 'page_next': page_next,
                         'choose': choose_btn, 'open': open_btn, 'box': box, 'none': none}
        _run_js(box, _ZOOM_JS + _LOOK_JS)

    def look_draw_bar():
        parts, leaf = look['parts'], look['leaf']
        rows, at = look_rows(), look_at()
        parts['title'].set_text(leaf.shelfmark or leaf.label or leaf.sys_id)
        # past the list's ends the arrows go on in the shelf's order (look_step): its group's name instead
        parts['where'].set_text(tr('{n} of {total}').format(n=f"{at + 1:,}", total=f"{len(rows):,}")
                                if at >= 0 else look.get('group', ''))
        look_draw_nav()
        look_sync()

    def look_draw_nav():
        parts, total, page = look['parts'], len(look['pages']), look['page']
        parts['pnav'].set_visibility(total > 1)
        parts['page_label'].set_text(tr('Image {n} of {total}').format(n=page + 1, total=total))
        parts['page_prev'].set_enabled(page > 0)
        parts['page_next'].set_enabled(page < total - 1)

    def look_sync():
        """The box (several at once: ticked as the lists have it) or the picker's own button (one)."""
        parts, leaf = look['parts'], look['leaf']
        choose = parts['choose']
        if multi:
            ticked = leaf is not None and leaf.sys_id in ((ms['state'] or {}).get('chosen') or ())
            choose.props(f'icon={_BOX["all" if ticked else "none"]} aria-pressed="{"true" if ticked else "false"}"')
            choose.classes(remove='stp-look-off')
        else:
            choose.classes(add='stp-look-off')
        parts['open'].set_text(words['multi' if multi else 'single'])

    def look_js(low: str, fresh: bool = False, like: Optional[int] = None, none: bool = False):
        """The page shown asked of the browser at the window's width (``_LOOK_JS``), the next ones ahead."""
        box, pages, page = look['parts']['box'], look['pages'], look['page']
        if box.is_deleted:
            return
        ahead = ([pages[page + 1]] if page + 1 < len(pages) else []) + ([look['next']] if look['next'] else [])
        opts = {'fresh': fresh, 'like': like, 'none': none}
        _run_js(box, f'window.__stpLook && __stpLook.show({box.id}, {json.dumps(low)}, '
                     f'{json.dumps(pages[page] if pages else "")}, {json.dumps(ahead)}, {json.dumps(opts)});')

    async def look_show(leaf, page: Optional[int] = None, like: Optional[int] = None):
        """Show ``leaf``: the picture at hand at once, blurred (from the pane: its page and turn; else the
        tile's), its images' list off the loop, then the page at the window's width: ``page``, else the one
        it opens on (``opening_image``: a microfilm's middle). A newer step wins."""
        look['gen'] = gen = look['gen'] + 1
        look.update(leaf=leaf, pages=[], page=page or 0, next='', chosen=pane['chosen'] if like is not None else None)
        look_draw_bar()
        parts = look['parts']
        parts['none'].set_visibility(False)
        from_pane = like is not None and page is not None and page < len(pane['pages'])
        low = (pane['pages'][page] if from_pane else known_thumb_url(leaf.sys_id)) or ''
        look_js(low, fresh=True, like=like)
        rows, at = look_rows(), look_at()
        nxt = rows[at + 1] if 0 <= at < len(rows) - 1 else None
        pages, start, small, open_next = await run.io_bound(
            _look_pages, leaf.sys_id, leaf.shelfmark or leaf.label,
            nxt.sys_id if nxt is not None else '', (nxt.shelfmark or nxt.label) if nxt is not None else '',
            _THUMB_WIDTH[vw['size']])
        if gen != look['gen'] or parts['box'].is_deleted:
            return
        if not pages:
            parts['none'].set_visibility(True)
            look_js('', none=True)
            return
        page = min(page, len(pages) - 1) if page is not None else start
        look.update(pages=pages, page=page, next=open_next)
        look_draw_nav()
        # the picture at hand: the pane's page, else the tile's when it is this page, else this page small
        look_js(low if (from_pane or (low and page == (start if _MIDDLE in low else 0))) else small)

    async def open_look(leaf, page: Optional[int] = None, like: Optional[int] = None):
        if leaf is None or dialog.is_deleted:
            return
        if look['dlg'] is None:
            build_look()
        look['for_pick'] = False
        look['dlg'].open()
        await look_show(leaf, page, like)

    async def look_by_row(e):
        """Q on a row of the shelfmarks (``_KEYS_JS``): the quick look on it."""
        leaf_id = e.args.get('detail') if isinstance(e.args, dict) else e.args
        leaf = next((lf for lf in look_rows() if lf.id == leaf_id), None)
        zoom_box = pane.get('zoom')
        if (leaf is not None and pane['leaf'] is not None and pane['leaf'].id == leaf.id and pane['pages']
                and zoom_box is not None and not zoom_box.is_deleted):
            await open_look(leaf, pane['page'], zoom_box.id)     # the pane's: at its page and turn
        else:
            await open_look(leaf)

    async def look_step(step: int):
        """The list's previous / next shelfmark; past its ends (or once outside it), the shelf's previous /
        next manuscript, into the next or previous group."""
        leaf, gen = look['leaf'], look['gen']
        if leaf is None:
            return
        target, group = await beside(leaf, step)
        if target is not None and gen == look['gen'] and not dialog.is_deleted:
            look['group'] = group
            await look_show(target)

    async def look_go(index: int):
        rows = look_rows()
        if rows:
            await look_show(rows[index if index >= 0 else len(rows) - 1])

    def look_page(step: int):
        pages = look['pages']
        page = max(0, min(len(pages) - 1, look['page'] + step))
        if not pages or page == look['page']:
            return
        look['page'] = look['chosen'] = page
        look_draw_nav()
        box = look['parts']['box']
        _run_js(box, f'window.__stpZoom && __stpZoom.reset({box.id});')      # another page opens fitted
        look_js('')

    async def look_choose():
        """Space / the box: the single choice chooses it (as a click); several at once tick it."""
        leaf = look['leaf']
        if leaf is None:
            return
        if multi:
            await tick(leaf)
        else:
            await select(leaf)
        look_sync()

    async def look_open():
        """Enter / the button: as Enter in the list (one: the picker's button; several: Open)."""
        leaf = look['leaf']
        if leaf is None:
            return
        look['for_pick'] = True
        look['dlg'].close()
        if multi:
            await enter_several(leaf)
        else:
            one['leaf'] = leaf
            await pick(leaf, look['chosen'])

    async def look_closed():
        """Back to the list at the shelfmark looked at last, chosen as a click chooses it (several at once:
        shown in the pane), the keyboard on its row."""
        leaf = look['leaf']
        look['gen'] += 1
        if look['for_pick'] or leaf is None or dialog.is_deleted:
            return
        if look_at() < 0:
            await reveal(leaf.id)                   # past the list: the picker goes to its group, chosen there
            return
        if multi:
            if pane['leaf'] is None or pane['leaf'].id != leaf.id:
                background_tasks.create(show_details(leaf), name='shelf-picker-details')
        elif one['leaf'] is None or one['leaf'].id != leaf.id:
            await select(leaf)
        _run_js(body, 'const K = window.__stpKeys; if (K) { K.pending = {kind: "leaves", at: Date.now(), '
                      f'old: null, leaf: {json.dumps(leaf.id)}}}; setTimeout(() => K.fix(), 30); }}')

    async def reveal(sys_id: str):
        """A join's link: the dialog goes to that shelfmark, which is shown in its column and
        selected (in the multiple choice: marked), and the pane shows it."""
        st['sel'] = sel = st.get('sel', 0) + 1           # as any navigation: a later one wins
        first = await run.io_bound(start_at, service, sys_id)
        if sel != st['sel'] or dialog.is_deleted or first.leaf is None:
            return
        idx = await run.io_bound(direct_index, service, first.leaf)
        if sel != st['sel'] or dialog.is_deleted:
            return
        # in sight: no filter on the way to it hides it, and its page of the list is drawn
        for parent in (None,) + tuple(first.path):
            st['filters'].pop(f"n:{parent}", None)
        key = f"l:{first.leaf.node_id}"
        st['filters'].pop(key, None)
        st['shown'][key] = max(PAGE_SIZE, ((idx // PAGE_SIZE) + 1) * PAGE_SIZE)
        st['path'] = first.path
        st['highlight'] = first.leaf.id
        one['leaf'] = first.leaf                    # in the multiple choice too: the switch back acts on it
        was_open = pane['open']                     # a phone's pane open over the list stays open: the
        await draw()                                # drawing empties (and folds) it on the way
        enable_actions()
        if sel == st['sel'] and not dialog.is_deleted:
            if was_open:
                set_pane_open(True)
            await show_details(first.leaf)

    async def tick_partner(sys_id: str, box):
        """A join's box: the partner chosen, or no longer, as its box in the list would; in the single
        choice it turns the multiple choice on first (and adds). Ticking it ticks the shelfmark the pane
        shows too (the fragments of a join are chosen together; it first, then the partner, one change
        for the limit), as the desktop does; unticking takes out the partner alone."""
        leaf = pane['places'].get(sys_id)
        if leaf is None:
            return
        on = multi and box.props.get('aria-checked') == 'true'
        if not multi and not await set_mode(True):
            return
        if on:
            await change(lambda s, m, lf=leaf: s.drop_leaf(lf.sys_id, m) if lf.sys_id in s.chosen_set(m) else False)
        else:
            await change(lambda s, m, lfs=(leaf,), own=pane['leaf']: _add_with_shown(s, m, lfs, own))

    async def tick_partners(on: bool):
        """The joins' All / Clear: every partner with a place on the shelf chosen with the shelfmark the
        pane shows, as one partner's box does (the single choice turns the multiple choice on first), or
        the partners no longer (the shelfmark shown stays), in one change (the limit counts them
        together)."""
        leaves = [lf for lf in (pane['places'].get(j.get('sys_id') or '') for j in
                                ((pane['info'] or {}).get('joins') or ())) if lf is not None]
        if not leaves:
            return
        if not multi:
            if not on or not await set_mode(True):
                return

        if on:
            await change(lambda s, m, lfs=tuple(leaves), own=pane['leaf']: _add_with_shown(s, m, lfs, own))
            return

        def drop(s, m, lfs=tuple(leaves)):
            chosen, changed = s.chosen_set(m), False
            for lf in lfs:
                if lf.sys_id in chosen:
                    changed = s.drop_leaf(lf.sys_id, m) or changed
            return changed
        await change(drop)

    # -- Add to List, Add to Puzzle ----------------------------------------------------

    async def chosen_entries() -> list:
        """What the foot's buttons act on: the selected shelfmark, or the ticked ones in the order
        chosen (read off the loop; the caller checks the mode did not change meanwhile)."""
        if not multi:
            return [selection_of(one['leaf'])] if one['leaf'] is not None else []
        async with lock:
            frozen = ms['sel'].copy()
        if not len(frozen):
            return []
        resolved = await run.io_bound(_resolve, service, frozen, lang)
        return list(resolved[0]) if resolved and resolved[0] else []

    async def add_to_list():
        """Several: the picker's own Add to List (``save_as_list``). One: the site's list chooser,
        over the picker, which stays open; the image chosen is added as Browse's "Add this page" adds it."""
        if multi:
            await save_as_list()
            return
        leaf = one['leaf']
        if leaf is None:
            return
        from web.components.add_to_list_dialog import show_add_to_list_dialog
        name, image = leaf.label or leaf.shelfmark or leaf.sys_id, chosen_image(leaf)
        file_id = await run.io_bound(_file_of_image, leaf.sys_id, image) if image else None
        if dialog.is_deleted:
            return
        with container:
            show_add_to_list_dialog(leaf.sys_id, f"{name} - {tr('Page')} {image}" if file_id else name, lists_mgr,
                                    **({'fl_id': file_id} if file_id else {}))

    async def add_to_puzzle():
        """The Puzzle with these added, handed over in this browser
        (``web.joins_lab_storage.stage_fragments_for_puzzle``), up to the Puzzle's limit; the Puzzle
        takes what fits its canvas and says what did not -- one as several, not by ``?add=``, which
        takes it whatever the canvas holds. The picker closes; the ticks stay."""
        several = multi                             # the mode it was pressed in (a flip meanwhile)
        if several and (ms['busy'] or not owner_ok()):
            return
        entries = await chosen_entries()
        if not entries or dialog.is_deleted or multi != several:
            return                                  # the switch was flipped while the choice was read
        from web.joins_lab_storage import PUZZLE_STAGING_SOURCE_SHELF, stage_fragments_for_puzzle
        from web.puzzle_add_link import puzzle_add_param
        room = limit_for('puzzle')
        ids = [e['sys_id'] for e in entries]
        fits = room.take(ids)
        if len(fits) < len(ids):
            over = room.refusal(fits, list(fits) + [ids[len(fits)]])
            if over is not None:
                ui.notify(refusal_message(over, tr), type='info')
        # the image chosen, by its place, as Browse's own link to the Puzzle names a page
        fits = [puzzle_add_param(e['sys_id'], e.get('image')) for e in entries if e['sys_id'] in set(fits)]
        if not stage_fragments_for_puzzle(fits, source=PUZZLE_STAGING_SOURCE_SHELF):
            ui.notify(tr('The change could not be saved. Check your connection and try again.'), type='negative')
            return
        dialog.close()
        ui.navigate.to('/puzzle')

    async def go(path: tuple):
        st['sel'] = sel = st.get('sel', 0) + 1           # supersedes a selection still looked up
        path = await run.io_bound(settle, service, tuple(path), tuple(st['path']))
        if sel != st['sel']:
            return
        st['path'] = path
        await draw()

    async def choose_node(depth: int, node_id: str):
        # a later click (or any navigation) while this one is looked up wins
        st['sel'] = sel = st.get('sel', 0) + 1
        through = await run.io_bound(passed_through, service, node_id)
        if sel != st['sel']:
            return
        await go(tuple(st['path'][:depth]) + through)

    async def set_filter(key: str, value: str):
        st['filters'][key] = value or ''
        st['shown'].pop(key, None)
        await draw(only=key)

    async def show_more(key: str, base: int):
        st['shown'][key] = st['shown'].get(key, base) + base
        await draw(only=key)

    # -- multiple choice -----------------------------------------------------------------------

    def owner_ok() -> bool:
        """The dialog writes only under the account it was opened under (a sign-in or sign-out in
        another tab while it is open closes it)."""
        if store.current_owner() == ms['owner']:
            return True
        ui.notify(tr('You signed in or out in another tab. Open the shelf again.'), type='warning')
        dialog.close()
        return False

    # ONE lock, ``lock``, for every change to the selection and for a confirm's start (the copy
    # sent to the host, the tracker begun) and end (the tracker read, what the host took taken
    # out): no change is half made while either reads or writes ``ms['sel']`` or ``ms['since']``.

    async def commit(fn) -> bool:
        """One change: ``fn(selection, members_of)`` on a copy, off the loop; the copy replaces
        the selection only when it changed, and is kept at once. The caller holds ``lock``."""
        work = ms['sel'].copy()
        done = await run.io_bound(_apply_change, fn, work, service, ms['since'] is not None, limit=limit)
        refused = done[2] if done and len(done) > 2 else None
        if refused is None and limit is not None and done and done[0] and len(done) > 4:
            # asked again here, with no wait before the commit: the host may have filled meanwhile
            # (a desk's confirm landing while this tick was counted)
            refused = limit.refusal(done[3], done[4])
        if refused is not None:
            ui.notify(refusal_message(refused, tr), type='warning')   # past the limit: not kept
            return False
        if not done or not done[0] or not owner_ok():
            return False
        ms['sel'] = work
        if ms['since'] is not None:                  # chosen after a confirm was sent: it stays chosen
            ms['since'] |= done[1]
        if not store.save_selection(purpose, ms['owner'], work) and not ms['warned']:
            ms['warned'] = True
            ui.notify(tr('Your choice could not be kept in this browser; it stays while this window is open.'),
                      type='warning')
        return True

    async def change(fn) -> bool:
        """A reader's change, made one at a time, so two quick ticks both count."""
        if not multi:                               # a box drawn before the switch back, clicked meanwhile
            return False
        if not owner_ok():
            return False
        async with lock:
            changed = await commit(fn)
        if changed:
            await refresh()
        return changed

    async def refresh():
        """Count again and repaint the ticks, the chips and the total (the last count wins)."""
        if not multi:
            return
        ms['sgen'] = gen = ms['sgen'] + 1
        state = await run.io_bound(_selection_state, service, ms['sel'].copy(), tuple(ms['boxes']),
                                   st['list_node'], lang)
        if state is None or gen != ms['sgen'] or dialog.is_deleted:
            return
        ms['state'] = state
        paint()

    def too_big(count) -> bool:
        return limit is not None and count is not None and limit.count_too_big(count)

    def too_many(count) -> str:
        n = limit.max_items if (limit.max_items is not None and count > limit.max_items) else limit.max_pages
        return tr('Too many to choose here (up to {n})').format(n=f"{n:,}")

    def faded(owner, on: bool, count=None):
        """A box too big to tick here, faded and saying so; a ticked one stays as it is, to untick.
        Changed only when its state changes: a repaint does not send every box again."""
        if limit is None or on == ('stp-too-big' in owner.classes):
            return
        if on:
            owner.classes(add='stp-too-big')
            owner.props(f'aria-disabled="true" title="{_attr(too_many(count if count is not None else ms["big"].get(owner_id(owner), 0)))}"')
        else:
            owner.classes(remove='stp-too-big')
            owner.props(remove='aria-disabled title')

    def owner_id(owner) -> str:
        return owner.props.get('data-node-box') or owner.props.get('data-whole') or ''

    def set_box(owner, icon, state: str):
        icon.set_name(_BOX[state])
        owner.props(f'aria-checked="{_ARIA[state]}"')
        if state == 'all':
            owner.classes(add='stp-ticked')
        else:
            owner.classes(remove='stp-ticked')

    def paint():
        state = ms['state']
        if state is None or dialog.is_deleted:      # closed: nothing of it is drawn again
            return
        chosen = state['chosen']
        for sid, items in list(ms['ticks'].items()):
            alive = [(r, i) for r, i in items if not r.is_deleted]
            if not alive:
                del ms['ticks'][sid]
                continue
            ms['ticks'][sid] = alive
            for row, icon in alive:
                set_box(row, icon, 'all' if sid in chosen else 'none')
        for sid, items in list(ms['jticks'].items()):      # the pane's joins, ticked as in the list
            alive = [(b, i) for b, i in items if not b.is_deleted]
            if not alive:
                del ms['jticks'][sid]
                continue
            ms['jticks'][sid] = alive
            for box, icon in alive:
                set_box(box, icon, 'all' if sid in chosen else 'none')
        if ms['jall'] is not None and not ms['jall'][0].is_deleted:   # the joins' box, as the partners are
            all_box, all_icon, _old, ids = ms['jall']
            look = _joins_state(ids, chosen)
            set_box(all_box, all_icon, look)
            ms['jall'] = (all_box, all_icon, look, ids)
        for nid, items in list(ms['boxes'].items()):
            alive = [(b, i) for b, i in items if not b.is_deleted]
            if not alive:
                del ms['boxes'][nid]
                continue
            ms['boxes'][nid] = alive
            if nid in state['nodes']:
                for box, icon in alive:
                    set_box(box, icon, state['nodes'][nid])
                    faded(box, nid in ms['big'] and state['nodes'][nid] != 'all')
        whole, row = state['whole'], ms['whole']
        if row is not None and not row['row'].is_deleted and whole is not None and whole['id'] == row['id']:
            row['text'].set_text(tr('Select all in {name}').format(name=_isolated(whole['name']))
                                 + f" ({whole['total']:,})")
            set_box(row['row'], row['icon'], whole['state'])
            faded(row['row'], too_big(whole['total']) and whole['state'] != 'all', whole['total'])
        draw_chips(state['chips'])
        count_label.set_text(chosen_text(state['count'], tr))
        enable_actions()
        if state['count']:
            clear_btn.enable()
        else:
            clear_btn.disable()

    def chip_el(chip, on_remove=None):
        remove = on_remove or remove_chip
        with ui.element('span').classes('stp-chip').props(f'data-chip="{_attr(chip["key"])}"'):
            ui.label(chip['label']).classes('stp-chip-name').props('dir="auto"').tooltip(chip['label'])
            if chip['node']:
                ui.label(f"· {chip['count']:,}").classes('stp-chip-count')
            ui.button(icon='close', on_click=lambda _e=None, k=chip['key']: remove(k)).props(
                f'flat round dense size=xs aria-label="{tr("Remove")}: {_attr(chip["label"])}"')

    def draw_chips(chips):
        chips_row.clear()
        chips_row.props(f'data-extra="{max(0, len(chips) - CHIPS_DRAWN)}"')
        with chips_row:
            if not chips:
                hint = ('Tick shelfmarks, or a whole volume, to choose them.' if node_boxes
                        else 'Tick shelfmarks to choose them.')
                ui.label(tr(hint)).classes('stp-hint')
                return
            for chip in chips[:CHIPS_DRAWN]:
                chip_el(chip)
            # hidden by the CSS until the script shows it: an inline style set here would be set again on
            # every update of the button and hide it under the script (NiceGUI .style() wipes a script's)
            ui.button('', on_click=lambda: show_all_chips()).props(
                f'flat dense no-caps data-word="{_attr(tr("+{n} more"))}"').classes('stp-more')
        chips_row.client.run_javascript(_FIT_CHIPS_JS % dialog.id)

    def show_all_chips():
        """The full list behind "+N more", each chip with its remove button."""
        state = ms['state']
        if state is None:
            return
        with _dialog_deleted_on_hide(picker_holder) as everything, ui.card().classes('stp-all-chips').props(
                f'dir={"rtl" if is_rtl() else "ltr"}'):
            with ui.row().classes('w-full items-center justify-between no-wrap'):
                total = ui.label('').classes('font-semibold')
                ui.button(icon='close', on_click=everything.close).props(f'flat round dense aria-label="{tr("Close")}"')
            listing = ui.element('div').classes('stp-all-list')

        def fill():
            now = ms['state'] or state
            total.set_text(chosen_text(now['count'], tr))
            listing.clear()
            with listing:
                for chip in now['chips']:
                    chip_el(chip, on_remove=remove_here)

        async def remove_here(key: str):
            await remove_chip(key)
            if not everything.is_deleted:
                fill()

        fill()
        everything.open()

    async def remove_chip(key: str):
        await change(lambda s, _m, k=key: s.remove_chip(k))

    async def clear_all():
        await change(lambda s, _m: bool(len(s)) and (s.clear() or True))

    async def toggle_leaf(leaf):
        await change(lambda s, m, lf=leaf: s.drop_leaf(lf.sys_id, m) if lf.sys_id in s.chosen_set(m)
                     else s.add_leaf(lf, m))

    async def toggle_node(node_id: str, scope: Optional[str]):
        """A node's box: ticks all of it, or unticks it when all of it is chosen. ``scope`` None:
        the scope "Select all" takes over the node's shelfmarks (``scope_for``). A node too big for the
        limit is not ticked (its manuscripts are not even read): the reader is told the limit."""
        painted = ms['state'] or {}
        if scope == ALL and node_id in ms['big'] and painted.get('nodes', {}).get(node_id) != 'all':
            ui.notify(too_many(ms['big'][node_id]), type='warning')
            return
        whole = painted.get('whole')
        if scope is None and whole and whole['id'] == node_id and too_big(whole['total']) and whole['state'] != 'all':
            ui.notify(too_many(whole['total']), type='warning')
            return

        def flip(s, m):
            node = service.node(node_id)
            if node is None:
                return False
            how = scope or scope_for(node)
            if s.node_state(node, how, m) == 'all':
                return s.drop_node(node, how, m)
            return s.add_node(node, how, m)
        await change(flip)

    async def confirm():
        """Hand the host what is chosen as it stands now; what it takes leaves the selection (not for a
        purpose that keeps its choice, ``KEEP_CHOSEN_PURPOSES``), what it does not stays (and so does
        anything ticked while it worked). A failure keeps it all."""
        if not multi or ms['busy'] or not owner_ok():   # not multi: clicked as the switch went off
            return
        ms['busy'] = True
        confirm_btn.disable()
        try:
            async with lock:
                frozen = ms['sel'].copy()
                ms['since'] = set()                  # what is chosen from now on is not the host's to take
            if not len(frozen):
                return
            resolved = await run.io_bound(_resolve, service, frozen, lang)
            if not resolved or not resolved[0]:
                return
            entries, label = resolved
            if not owner_ok():                     # signed in or out while the choice was read
                return
            try:
                outcome = on_confirm(entries, label)
                if inspect.isawaitable(outcome):
                    outcome = await outcome
            except Exception:
                logger.exception("shelf picker: the host could not take the choice")
                ui.notify(tr('The choice could not be applied. It is kept; try again.'), type='negative')
                return
            submitted = [e['sys_id'] for e in entries]
            if outcome is None:
                applied = submitted
            else:
                wanted = set(submitted)
                applied = [s for s in outcome if s in wanted]
            if purpose in KEEP_CHOSEN_PURPOSES:      # all of it stays ticked, until cleared
                async with lock:
                    ms['since'] = None
                if applied and len(set(applied)) == len(set(submitted)):
                    dialog.close()
                return
            # What the reader chose again while the host worked (cleared, then ticked) stays chosen:
            # the host took the choice it was sent, not the later one. Under the lock, so a change
            # still being made has finished and recorded what it chose before the tracker is read.
            async with lock:
                chosen_since, ms['since'] = ms['since'] or set(), None
                applied = [s for s in applied if s not in chosen_since]
                took = bool(applied) and await commit(lambda s, m, a=tuple(applied): (s.consume(a, m) or True))
            if took:
                await refresh()
            left = ms['state']['count'] if ms['state'] is not None else 0
            if applied and not left:
                dialog.close()
            elif left:
                ui.notify(tr('{n} are still chosen').format(n=f"{left:,}"), type='info')
        finally:
            ms['busy'] = False
            if ms['since'] is not None:
                async with lock:
                    ms['since'] = None
            paint()

    def still_open() -> bool:
        """The multiple choice is still on and its picker still open: a read awaited meanwhile may
        have outlived either (the reader closed the picker while the lists were read)."""
        return bool(multi) and not dialog.is_deleted and bool(dialog.value)

    async def save_as_list():
        """Add to List: the choice into one of the reader's lists, or a new one named by
        its chips; it stays chosen. Up to a list's limit (``limit_for('lists')``), the rest named."""
        if not multi or not owner_ok():                 # not multi: clicked as the switch went off
            return
        if lists_mgr is None or not GlobalAuthState.is_logged_in():
            from web.components.add_to_list_dialog import require_login_for_lists
            with container:
                require_login_for_lists()
            return
        async with lock:
            frozen = ms['sel'].copy()
        resolved = await run.io_bound(_resolve, service, frozen, lang)
        if not resolved or not resolved[0] or not still_open():   # switched off or closed meanwhile: no dialog
            return
        entries, label = resolved
        ids = [e['sys_id'] for e in entries]
        room = limit_for('lists')
        fits = room.take(ids) if room is not None else ids
        if len(fits) < len(ids):
            over = room.refusal(fits, list(fits) + [ids[len(fits)]])
            if over is not None:
                ui.notify(refusal_message(over, tr), type='info')
            ids = list(fits)
        if not ids:
            return
        # this dialog's own save: the manuscripts as they were when it opened, one write at a time,
        # and a list made by a try whose items were not added (filled by the next try, under the
        # name it was made with). Closing the dialog forgets it.
        saving = {'busy': False, 'list_id': None, 'name': ''}
        options = await _load_list_options(lists_mgr)
        if not still_open() or not owner_ok():   # switched off, closed, or another tab, while it was read
            return
        with _dialog_deleted_on_hide(picker_holder) as ask, ui.card().classes('stp-save-card').props(
                f'dir={"rtl" if is_rtl() else "ltr"} data-testid="shelf-save-list"'):
            ui.label(tr('Add to List')).classes('font-semibold')
            target = None
            if options:
                target = ui.select({_NEW_LIST: f"+ {tr('Create new list')}", **options}, value=_NEW_LIST,
                                   label=tr('Select List')).props('dense outlined data-testid="shelf-save-target"'
                                                                  ).classes('w-full')
            name = ui.input(tr('List name'), value=label[:120]).props('dense outlined autofocus').classes('w-full')
            if target is not None:
                name.bind_visibility_from(target, 'value', backward=lambda v: v == _NEW_LIST)
            ui.label(chosen_text(len(ids), tr)).classes('text-sm')

            async def do_save():
                if saving['busy']:
                    return
                if not owner_ok():
                    ask.close()
                    return
                into = target.value if target is not None and target.value != _NEW_LIST else None
                saving['busy'] = True
                save_btn.disable()
                try:
                    if into is not None and saving['list_id'] is None:
                        saved = await save_selection_as_list(lists_mgr, '', ids, list_id=into)
                        if saved is None or not saved.complete:
                            return              # the reader has been told (a failed write)
                        ask.close()
                        ui.notify(f"{tr('Added to list')}: {options.get(into, '')}", type='positive')
                        return
                    called = saving['name'] or name.value.strip()
                    saved = await save_selection_as_list(lists_mgr, called, ids, list_id=saving['list_id'])
                    if saved is None:
                        return
                    if not saved.complete:
                        saving['list_id'], saving['name'] = saved.list_id, called
                        name.disable()                 # the list has its name now
                        if target is not None:
                            target.disable()
                        ui.notify(tr('The list was made, but not everything was added to it. Try again to add the rest.'),
                                  type='warning')
                        return
                    ask.close()
                    ui.notify(tr('Saved as a list: {name}').format(name=called), type='positive')
                finally:
                    saving['busy'] = False
                    if not ask.is_deleted:
                        save_btn.enable()

            with ui.row().classes('w-full justify-end'):
                ui.button(tr('Cancel'), on_click=ask.close).props('flat no-caps')
                save_btn = ui.button(tr('Save'), on_click=do_save).props('unelevated no-caps color=primary')
        ask.open()

    # -- drawing ------------------------------------------------------------------------------

    def leaf_el(leaf, base: str):
        """A shelfmark's element in any view (a list row, a table row, a tile), its contents for the
        caller to add inside it. Single choice: a click selects it, a double click or Enter on
        the selected one acts, shown chosen through ``one['rows']`` (by placement). Multiple choice: a
        click, Enter or Space ticks it, its tick icon first inside it, painted through ``ms['ticks']``
        (by sys_id). Either way the pane shows it."""
        on = leaf.id == st['highlight']
        if not multi:
            el = ui.element('div').classes(base + (' stp-on' if on else '')).props(
                f'data-leaf="{leaf.id}" data-sys-id="{leaf.sys_id}" role="option" '
                f'aria-selected="{"true" if on else "false"}" tabindex="{0 if on else -1}"').on(
                'click', lambda _e=None, lf=leaf: select(lf)).on(
                'dblclick', lambda _e=None, lf=leaf: double(lf)).on(
                'keydown.enter', lambda _e=None, lf=leaf: enter(lf)).on(
                'keydown.space.prevent', lambda _e=None, lf=leaf: select(lf))
            one['rows'].setdefault(leaf.id, []).append(el)
            return el
        ticked = ms['state'] is not None and leaf.sys_id in ms['state']['chosen']
        state = 'all' if ticked else 'none'
        el = ui.element('div').classes(base + ' stp-pick' + (' stp-on' if on else '')
                                       + (' stp-ticked' if ticked else '')).props(
            f'data-leaf="{leaf.id}" data-sys-id="{leaf.sys_id}" role="checkbox" '
            f'aria-checked="{_ARIA[state]}" tabindex="{0 if on else -1}"').on(
            'click', lambda _e=None, lf=leaf: tick(lf)).on(
            'keydown.enter', lambda _e=None, lf=leaf: enter_several(lf)).on(
            'keydown.space.prevent', lambda _e=None, lf=leaf: tick(lf))
        with el:
            icon = ui.icon(_BOX[state]).classes('stp-box')
        ms['ticks'].setdefault(leaf.sys_id, []).append((el, icon))
        return el

    def leaf_row(row: dict):
        """A shelfmark's row in the list (and among a filter's rows in a node column)."""
        marks = _signs_of(row['leaf'].sys_id)
        with leaf_el(row['leaf'], 'stp-row'):
            _leaf_name(row, marks).classes('stp-sm')
            _sign_marks(marks)

    def cells_of(row: dict) -> str:
        """A table row's cells or a tile's contents, as the view shows them, with what is known now."""
        sid = row['leaf'].sys_id
        marks = _signs_of(sid)
        if vw['view'] == 'gallery':
            return _tile_html(row, vw['rows'].get(sid),
                              vw['thumbs'].get(_THUMB_WIDTH[vw['size']], {}).get(sid), marks)
        return _cells_html(row, vw['rows'].get(sid), marks, lang)

    def table_row(row: dict, base: str):
        """A table row or a tile (VX6): one element with its events, the tick icon, and one HTML of its
        cells, drawn again when the row's details come (``refresh_cells``)."""
        with leaf_el(row['leaf'], base):
            cells = ui.html(cells_of(row), sanitize=False).classes('stp-cells')   # escaped: _cells_html
        vw['cells'].setdefault(row['leaf'].sys_id, []).append((cells, row))
        if vw['every'] and vw['view'] == 'gallery':
            with ui.element('div').classes('stp-others') as holder:
                others = ui.html('', sanitize=False)                               # escaped: _others_html
            holder.on('click', lambda e, lf=row['leaf']: image_click(lf, e.args), js_handler=_IMAGE_CLICK_JS)
            holder.on('dblclick', lambda _e=None, lf=row['leaf']: double(lf), js_handler=_IMAGE_DOUBLE_JS)
            vw['others'].setdefault(row['leaf'].sys_id, []).append((cells.parent_slot.parent, others, row))
            draw_others(row['leaf'].sys_id)

    def draw_others(sid: str):
        """A manuscript's tiles after its own: its images when they are known, else grey places for as many
        as the text index has pages (local: the shelfmarks under it hardly move when the images come)."""
        images = vw['images'].get(sid)
        guess = (vw['rows'].get(sid) or {}).get('pages') or 1
        alive = [x for x in vw['others'].get(sid, ()) if not x[1].is_deleted]
        vw['others'][sid] = alive
        for tile, others, row in alive:
            said = _others_html(row, images, guess)
            if others.content != said:
                others.set_content(said)
            if images and images['total'] > 1:
                tile.style(f"--stp-nth: '1/{images['total']}'")

    async def images_wanted(e):
        """The manuscripts with a tile now in sight (``_THUMBS_JS``): their image lists read off the loop, a few at a
        time, and their other tiles drawn. One not known now (NLI slow or down) shows its own tile alone;
        it is asked for once more a little later."""
        await read_images(e.args.get('detail') if isinstance(e.args, dict) else e.args)

    async def read_images(sids, last: bool = False):
        """``images_wanted``'s reading, one at a time a dialog. ``last``: these did not come before, and are
        not asked for again."""
        if last:
            for s in sids:
                vw['images'].pop(s, None)
        vw['asked'] += [s for s in sids or () if s in vw['others'] and s not in vw['images'] and s not in vw['asked']]
        if vw['asking']:
            return
        vw['asking'] = True
        failed: list = []
        try:
            while vw['asked'] and open_now() and vw['every'] and vw['view'] == 'gallery':
                batch, vw['asked'] = vw['asked'][:_LISTS_AT_ONCE], vw['asked'][_LISTS_AT_ONCE:]
                images, width = vw['images'], _THUMB_WIDTH[vw['size']]
                names = {s: vw['others'][s][0][2]['leaf'] for s in batch if vw['others'].get(s)}
                got = await asyncio.gather(*(run.io_bound(_every_image, s, lf.shelfmark or lf.label, width,
                                                          s in vw['opened']) for s, lf in names.items()))
                if images is not vw['images']:       # drawn whole again meanwhile: its tiles ask anew
                    continue
                for sid, answer in zip(names, got):
                    if answer is None:
                        return                       # the app is stopping
                    if not answer['total'] and not last:
                        failed.append(sid)
                    images[sid] = answer
                    draw_others(sid)
                if open_now():
                    body.client.run_javascript(_THUMBS_JS)
        except Exception:   # noqa: BLE001 -- the tiles stay as they are
            logger.warning("shelf picker: the image lists could not be read", exc_info=True)
        finally:
            vw['asking'] = False
        if failed and open_now():
            images = vw['images']
            await asyncio.sleep(_LIST_RETRY_S)
            if open_now() and images is vw['images']:
                await read_images(failed, last=True)

    async def show_rest(leaf):
        """"+42 more" clicked: the rest of the manuscript's images, in place among the thumbnails; they stay
        while this picker is open (another size, another list and back)."""
        images, width = vw['images'], _THUMB_WIDTH[vw['size']]
        vw['opened'].add(leaf.sys_id)
        answer = await run.io_bound(_every_image, leaf.sys_id, leaf.shelfmark or leaf.label, width, True)
        if answer and answer['total'] and images is vw['images'] and open_now():
            images[leaf.sys_id] = answer
            draw_others(leaf.sys_id)
            body.client.run_javascript(_THUMBS_JS)

    async def image_click(leaf, args):
        """A click on another of a manuscript's images: the shelfmark is chosen (several at once: ticked) as
        by its own tile, and the pane opens on that image. "+42 more" shows the rest in place first (several
        at once: and ticks nothing)."""
        page = int(args['image'])
        if args.get('more'):
            await show_rest(leaf)
            if multi or not open_now():
                return
        if not multi and pane['leaf'] is not None and pane['leaf'].id == leaf.id and page < len(pane['pages']):
            step_page(page - pane['page'])
        else:
            pane['want'] = (leaf.id, page)
            if not multi and pane['leaf'] is not None and pane['leaf'].id == leaf.id:
                await show_details(leaf)             # shown, its images not known yet
            else:
                await (tick(leaf) if multi else select(leaf))

    def refresh_cells(sys_ids):
        """The rows of these manuscripts drawn again with their details (and new tiles watched)."""
        for sid in sys_ids:
            alive = [(cells, row) for cells, row in vw['cells'].get(sid, ()) if not cells.is_deleted]
            if alive:
                vw['cells'][sid] = alive
            else:
                vw['cells'].pop(sid, None)
            for cells, row in alive:
                cells.set_content(cells_of(row))
            if vw['every'] and sid in vw['others']:
                draw_others(sid)
        if vw['view'] == 'gallery' and not dialog.is_deleted:
            body.client.run_javascript(_THUMBS_JS)

    def known_thumb_url(sys_id: str) -> Optional[str]:
        """The image address the tiles have for a manuscript (their size's first, then any), or None."""
        widths = [_THUMB_WIDTH[vw['size']]] + [w for w in vw['thumbs'] if w != _THUMB_WIDTH[vw['size']]]
        for width in widths:
            url = vw['thumbs'].get(width, {}).get(sys_id)
            if url is not None:
                return url
        return None

    def open_now() -> bool:
        return not dialog.is_deleted and bool(dialog.value)

    async def load_rows():
        """The details of the rows drawn that are not known yet (``row_details``), a page at a time off
        the loop, each page's rows drawn again when it comes; one loader a dialog, which works out again
        what is missing after each page (a newer drawing, a "Show more", another view). A page that comes
        after the rows have changed is kept all the same: only its drawing waits for the next."""
        if vw['loading']:
            vw['again'] = True
            return
        vw['loading'] = True
        try:
            while True:
                vw['again'] = False
                leaves, view = st.get('leaves'), vw['view']
                if not open_now() or leaves is None or view == 'list':
                    return
                width, every = _THUMB_WIDTH[vw['size']] if view == 'gallery' else None, vw['every']
                thumbs = vw['thumbs'].setdefault(width, {}) if width else None
                known = vw['rows'] if thumbs is None else {s: 1 for s in vw['rows'] if s in thumbs}
                batches = wanted([r['leaf'].sys_id for r in leaves['rows']], known)
                if not batches:
                    return
                names = {r['leaf'].sys_id: r['leaf'].shelfmark or r['label'] for r in leaves['rows']}
                meta, pages_of, texts_of = _meta_mgr(), _page_count(), _page_texts()
                for batch in batches:
                    # every image: a microfilm's own tile is its first too (``every_images``), not its middle one
                    thumb_of = ((lambda s, w=width, n=names, e=every: _page_src(s, n.get(s, ''), 1, w) if e
                                 else _thumbnail_src(s, n.get(s, ''), w)) if width else None)
                    got = await run.io_bound(row_details, batch, lang, meta_mgr=meta, page_count=pages_of,
                                             page_texts=texts_of, thumb_of=thumb_of, best=_best_texts())
                    for sid, det in (got or {}).items():
                        det = dict(det)
                        thumb = det.pop('thumb', None)
                        vw['rows'][sid] = det
                        if thumbs is not None:
                            thumbs[sid] = thumb or ''
                    if not open_now():
                        return
                    refresh_cells(batch)
                    if vw['again']:
                        break
                if not vw['again']:
                    return
        except Exception:   # noqa: BLE001 -- the cells stay as they are
            logger.warning("shelf picker: the rows' details could not be read", exc_info=True)
        finally:
            vw['loading'] = False

    async def set_view(view: str):
        """The switch (VX1): the pane in another view, kept for the reader; the whole dialog is drawn
        again, as the columns shown change (VX2)."""
        view = normal_view(view)
        if view == vw['view']:
            return
        vw['view'] = view
        safe_user_set(STORAGE_KEY, choice_value(vw['view'], vw['size'], vw['every']))
        await draw()

    async def set_size(size: str):
        size = normal_size(size)
        if size == vw['size']:
            return
        vw['size'] = size
        safe_user_set(STORAGE_KEY, choice_value(vw['view'], vw['size'], vw['every']))
        await draw()

    async def set_every(every: bool):
        """One image a manuscript or all of them, kept for the reader."""
        if bool(every) == vw['every']:
            return
        vw['every'] = bool(every)
        safe_user_set(STORAGE_KEY, choice_value(vw['view'], vw['size'], vw['every']))
        await draw()

    def view_switch():
        """List / Table / Thumbnails, and the thumbnails' size, in the shelfmarks pane's header."""
        with ui.element('div').classes('stp-views').props('role="group" data-testid="shelf-views"') as group:
            group.props['aria-label'] = tr('View')
            for key, icon, tip in _VIEW_BUTTONS:
                on = vw['view'] == key
                ui.button(icon=icon, on_click=lambda _e=None, k=key: set_view(k)).props(
                    f'flat round dense size=sm data-view="{key}" aria-pressed="{"true" if on else "false"}" '
                    f'aria-label="{_attr(tr(tip))}"').classes('stp-view' + (' stp-view-on' if on else '')).tooltip(tr(tip))
            if vw['view'] == 'gallery':
                ui.toggle({k: tr(SIZE_LABELS[k]) for k in SIZES}, value=vw['size'],
                          on_change=lambda e: set_size(e.value)).props(
                    'dense no-caps data-testid="shelf-thumb-size"').tooltip(tr('Thumbnail size'))
                ui.toggle({False: tr('One image'), True: tr('All images')}, value=vw['every'],
                          on_change=lambda e: set_every(e.value)).props(
                    'dense no-caps data-testid="shelf-thumb-images"').tooltip(
                    tr('One image of each manuscript, or all of its images'))

    async def enter_several(leaf):
        """Enter in the multiple choice is the Open button (Space ticks): what is ticked opens; with
        nothing ticked, the row Enter was pressed on is ticked first."""
        state = ms['state'] or {}
        if not state.get('chosen'):
            await toggle_leaf(leaf)
        await confirm()

    async def tick(leaf):
        """Multiple choice: the box, and the pane shows the row clicked last (not waited for)."""
        background_tasks.create(show_details(leaf), name='shelf-picker-details')
        await toggle_leaf(leaf)

    def node_box(node_id: str, count: Optional[int] = None):
        """A whole node's box in multi mode: ticks the node, never opens it. ``count``: its manuscripts,
        which say whether it is too big for the limit (from the tree's stored count: nothing read)."""
        state = (ms['state'] or {}).get('nodes', {}).get(node_id, 'none')
        if too_big(count):
            ms['big'][node_id] = count
        with ui.element('span').classes('stp-node-box').props(
                f'role="checkbox" aria-checked="{_ARIA[state]}" tabindex="-1" data-node-box="{node_id}" '
                f'aria-label="{_attr(tr("Choose all of it"))}"').on(
                'click.stop', lambda _e=None, n=node_id: toggle_node(n, ALL)).on(
                'keydown.enter.stop', lambda _e=None, n=node_id: toggle_node(n, ALL)).on(
                'keydown.space.stop.prevent', lambda _e=None, n=node_id: toggle_node(n, ALL)) as box:
            icon = ui.icon(_BOX[state]).classes('stp-box')
        ms['boxes'].setdefault(node_id, []).append((box, icon))
        faded(box, node_id in ms['big'] and state != 'all', count)

    def fill_nodes(col):
        """The rows of a column of nodes (and, under a filter with a number, of shelfmarks)."""
        depth = col['depth']
        tickable = multi and node_boxes and not col.get('libs')   # elsewhere "Select all" only
        for row in col['rows']:
            if 'sep' in row:
                ui.label(row['sep']).classes('stp-sep')
                continue
            if 'leaf' in row:
                leaf_row(row)
                continue
            go_to = row.get('go')
            handler = ((lambda _e=None, g=go_to: go(g)) if go_to is not None
                       else (lambda _e=None, d=depth, n=row['id']: choose_node(d, n)))
            # Space ticks the row's box where it has one (the desktop's rule), else opens it as Enter does;
            # its box is reached through the row (tabindex -1: the list is one Tab stop, _KEYS_JS)
            space = ((lambda _e=None, n=row['id']: toggle_node(n, ALL)) if tickable else handler)
            with ui.element('div').classes('stp-row' + (' stp-on' if row['on'] else '')
                                           + (' stp-link' if row.get('link') else '')).props(
                    f'data-node="{row["id"]}" role="button" tabindex="{0 if row["on"] else -1}"'
                    + (' data-shortcut="1"' if row.get('link') else '')).on('click', handler).on(
                    'keydown.enter', handler).on('keydown.space.prevent', space):
                if tickable:
                    node_box(row['id'], row.get('count'))
                with ui.element('div').classes('stp-name'):
                    _name(('↪ ' if row.get('link') else '') + row['label'], row['title'])
                    if row.get('path'):
                        ui.label(row['path']).classes('stp-path').props('dir="auto"')
                ui.label(f"{row['count']:,}").classes('stp-count')
        if col['more']:
            ui.button(tr('Show more') + f" ({col['more']:,})",
                      on_click=lambda k=col['filter_key']: show_more(k, NODE_ROWS)).props(
                'flat dense no-caps').classes('w-full')

    def fill_leaves(leaves):
        """The shelfmarks in the pane's view: the list's rows, the table (its header first) or the tiles;
        then the details the table and the tiles show, read off the loop (``load_rows``)."""
        st['leaves'] = leaves
        view = vw['view']
        if view == 'table':
            ui.html(_header_html(multi), sanitize=False).classes('stp-thead').props('aria-hidden="true"')
        for row in leaves['rows']:
            if view == 'table':
                table_row(row, 'stp-trow')
            elif view == 'gallery':
                table_row(row, 'stp-tile')
            else:
                leaf_row(row)
        if view != 'list':
            background_tasks.create(load_rows(), name='shelf-picker-rows')
        if leaves['more']:
            ui.button(tr('Show more') + f" ({leaves['more']:,})",
                      on_click=lambda k=leaves['filter_key']: show_more(k, PAGE_SIZE)).props(
                'flat dense no-caps').classes('w-full').style('grid-column: 1 / -1;')

    def whole_row(leaves):
        """ "Select all in <node>" over the shelfmarks shown: the whole node, whatever the filter
        shows (its count is the node's manuscripts)."""
        node_id = leaves['node']

        async def flip(_e=None):
            await toggle_node(node_id, None)          # the scope is the node's own (``scope_for``)

        with ui.element('div').classes('stp-row stp-whole').props(
                f'role="checkbox" aria-checked="false" tabindex="0" data-whole="{node_id}"').on(
                'click', flip).on('keydown.enter', flip).on('keydown.space.prevent', flip) as row:
            icon = ui.icon(_BOX['none']).classes('stp-box')
            text = ui.label(tr('Select all in {name}').format(name=_isolated(leaves['title']))).classes('stp-sm')
        ms['whole'] = {'id': node_id, 'row': row, 'icon': icon, 'text': text}

    def leaves_title(leaves) -> str:
        return f"{tr('Shelfmarks')} ({leaves['total']:,}) — {leaves['title']}"

    def filter_box(key: str):
        ui.input(placeholder=tr('Filter'), value=st['filters'].get(key, '')).props(
            'dense outlined clearable debounce=250').classes('w-full stp-filter').on_value_change(
            lambda e, k=key: set_filter(k, e.value))

    def forget_left(view: dict, columns: list):
        """A shelfmark left behind (no longer in the lists drawn: ``leaf_in_view``, with ``columns`` the
        node columns the layout draws) is no longer in the pane, nor selected: the foot's button would act
        on one the reader no longer sees. Asked after every drawing, the whole dialog
        or a list alone (a filter typed)."""
        if pane['leaf'] is not None and not leaf_in_view(view, pane['leaf'], columns):
            pane['gen'] += 1                       # what is still being read for it is not drawn
            pane.update(leaf=None, info=None, places={}, lines=None, joins=None)
            draw_empty_pane()
        if one['leaf'] is not None and not leaf_in_view(view, one['leaf'], columns):
            if st['highlight'] == one['leaf'].id:  # its row is no longer drawn selected
                st['highlight'] = None
            one['leaf'] = None
            enable_actions()

    def after_draw():
        body.client.run_javascript(_RESTORE_SCROLL_JS + _FIT_GRID_JS + _CRUMBS_END_JS
                                   + _KEYS_JS + 'setTimeout(() => window.__stpKeys.fix(), 60);'
                                   + (_THUMBS_JS if vw['view'] == 'gallery' else '')
                                   + (_RESIZE_JS if vw['view'] == 'table' else ''))

    async def draw(only: Optional[str] = None):
        """Draw the dialog for the path. ``only``: one list's filter or length changed, so that list
        alone is drawn again: its filter box stays as it is, with the caret and what is being typed
        (a box drawn again loses both)."""
        # a slower, older load (a broad filter) must not replace a newer one
        st['gen'] = gen = st.get('gen', 0) + 1
        if only is None:
            st['whole'] = True                     # the whole dialog is owed until it has been drawn
        else:
            st['owed'].add(only)                   # ... and so is this list, by whichever load is the last
        view = await run.io_bound(load_view, service, tuple(st['path']), dict(st['filters']),
                                  dict(st['shown']), lang, labels, _title_of)
        if gen != st['gen'] or view is None or dialog.is_deleted:   # None: the app is stopping
            return
        # The last load answers for every list changed meanwhile: a filter typed in one column while
        # another column's load was under way is not left with its old list.
        owed, st['owed'] = st['owed'], set()
        # the columns the layout rule shows (VX2): a partial drawing only while it folds as the one on screen
        folded = folds_columns(vw['view'], view['leaves'] is not None)
        on_screen = shown_columns(view['columns'], vw['view'], view['leaves'] is not None, WIDE_COLUMNS)
        if not st.get('whole') and owed and all(k in st['parts'] for k in owed) and folded == st.get('folded'):
            drawn = {}
            for k in owed:
                shown = next((c for c in on_screen if c['filter_key'] == k), None)
                leaves = view['leaves'] if view['leaves'] is not None and view['leaves']['filter_key'] == k else None
                if shown is None and leaves is None:
                    drawn = None                   # that list is not in this view any more: draw it all
                    break
                drawn[k] = (shown, leaves)
            if drawn is not None:
                for k, (shown, leaves) in drawn.items():
                    part = st['parts'][k]
                    part['list'].clear()
                    with part['list']:
                        if shown is not None:
                            fill_nodes(shown)
                        else:
                            fill_leaves(leaves)
                    if leaves is not None:
                        part['title'].set_text(leaves_title(leaves))
                forget_left(view, on_screen)           # a filter may have hidden the row it was found in
                after_draw()
                await refresh()
                return
        st['whole'] = False
        st['parts'] = parts = {}
        st['folded'] = folded
        forget_left(view, on_screen)
        ms['ticks'], ms['boxes'], ms['whole'], ms['big'] = {}, {}, None, {}
        one['rows'] = {}
        vw['images'], vw['others'], vw['asked'] = {}, {}, []
        vw['cells'], vw['thumbs'] = {}, {}         # the addresses follow the NLI breaker as it is now
        crumbs_row.clear()
        with crumbs_row:
            if st['path']:
                ui.button(icon='arrow_forward' if is_rtl() else 'arrow_back',
                          on_click=lambda: go(tuple(st['path'][:-1]))).props(
                    f'flat round dense aria-label="{tr("Back")}"').classes('stp-back')
            def crumb(text, handler, classes=''):
                # a link without a target is not focusable: the keyboard reaches it as a button
                ui.link(text).props('tabindex="0" role="button" dir="auto"').classes(classes).on('click', handler).on(
                    'keydown.enter', handler).on('keydown.space.prevent', handler)

            crumb(tr('All libraries'), lambda _e=None: go(()), 'stp-crumb')
            for k, (i, nid, name) in enumerate(view['crumbs']):
                # one mirrored character: a right-to-left page draws it pointing left
                ui.label(CRUMB_SEP).style('color: var(--text-secondary);').classes('stp-crumb-sep')
                if k == len(view['crumbs']) - 1:
                    ui.label(name).classes('font-semibold').props('dir="auto"')
                else:
                    crumb(name, lambda _e=None, d=i: go(tuple(st['path'][:d + 1])))
        body.clear()
        columns = on_screen                        # the last three; in the table and thumbnails the last one
        # A phone shows the deepest level only: the last node column (the chosen node's children, which
        # stay reachable when the node also holds shelfmarks of its own) and the shelfmarks, stacked.
        phone_depth = view['columns'][-1]['depth'] if view['columns'] else -1
        if view['leaves'] is not None and phone_depth != len(st['path']):
            phone_depth = -1                       # the chosen node has no child column: shelfmarks only
        st['list_node'] = view['leaves']['node'] if view['leaves'] is not None else None
        with body:
            for col in columns:
                with ui.element('div').classes('stp-col stp-panel'
                                               + (' stp-phone' if col['depth'] == phone_depth else '')
                                               + (' stp-libs' if col.get('libs') else '')):
                    ui.label(col['title']).classes('stp-title stp-sm').props('dir="auto"')
                    filter_box(col['filter_key'])
                    with ui.element('div').classes('stp-list').props(
                            f'data-col="{_attr(col["filter_key"])}"') as holder:
                        fill_nodes(col)
                    parts[col['filter_key']] = {'list': holder}
            leaves = view['leaves']
            if leaves is not None:
                with ui.element('div').classes('stp-col stp-leaves stp-panel stp-phone').props(
                        f'data-view="{vw["view"]}"'):
                    with ui.element('div').classes('stp-lhead'):
                        heading = ui.label(leaves_title(leaves)).classes('stp-title stp-sm')
                        view_switch()
                    filter_box(leaves['filter_key'])
                    if multi:
                        whole_row(leaves)
                    kind = {'table': 'stp-table' + (' stp-multi' if multi else ''),
                            'gallery': f'stp-gallery stp-size-{vw["size"]}' + (' stp-every' if vw['every'] else '')}.get(vw['view'], 'stp-grid')
                    with ui.element('div').classes(f'stp-list {kind}').props(
                            f'data-col="{_attr(leaves["filter_key"])}"') as holder:
                        if not multi:                  # the selected row is an option of this list
                            holder.props.update({'role': 'listbox', 'aria-label': leaves['title']})
                        fill_leaves(leaves)
                    if vw['every'] and vw['view'] == 'gallery':
                        holder.on('stp-seen', images_wanted, ['detail'])
                    parts[leaves['filter_key']] = {'list': holder, 'title': heading}
        after_draw()
        if st['highlight']:
            body.client.run_javascript(
                _IN_LIST_JS + f'setTimeout(() => window.__stpInList('
                f'document.querySelector(\'[data-leaf="{st["highlight"]}"]\'), true), 50)')
        await refresh()

    card_el.on('stp-look', look_by_row, ['detail'])

    async def begin():
        if multi or both:
            # a kept choice is brought up to the tree as it is now (a rebuilt file: chips gone, a
            # shelfmark written anew): adopted whenever the tree was read (prune answers None when it
            # was not), and kept again only when it changed
            before = ms['sel'].to_dict()
            kept = ms['sel'].copy()
            pruned = await run.io_bound(lambda: kept.prune(service))
            if pruned is not None and owner_ok():
                async with lock:
                    if ms['sel'].to_dict() == before and kept.to_dict() != before:
                        ms['sel'] = kept
                        store.save_selection(purpose, ms['owner'], kept)
        first = await run.io_bound(start_at, service, start)
        if dialog.is_deleted:                       # closed while it opened
            return
        st['path'] = first.path
        st['ready'] = True                          # from now on a flip draws again (before: this does)
        if first.leaf is not None:
            st['highlight'] = first.leaf.id
            one['leaf'] = first.leaf                # opened at a manuscript: it is the one selected
            idx = await run.io_bound(direct_index, service, first.leaf)
            if dialog.is_deleted:
                return
            st['shown'][f"l:{first.leaf.node_id}"] = max(PAGE_SIZE, ((idx // PAGE_SIZE) + 1) * PAGE_SIZE)
        await draw()
        if dialog.is_deleted:
            return
        enable_actions()
        if first.leaf is not None and pane['leaf'] is None:
            await show_details(first.leaf)

    async def load_signs():
        """The rows' signs, read once for the whole server, off the loop: the rows drawn without
        them are drawn again with them, each list alone (a filter being typed keeps its box)."""
        signs = shelf_signs()
        if signs.ready:
            return
        try:
            await run.io_bound(signs.load)
        except Exception:   # noqa: BLE001 -- the rows stay without their signs
            logger.warning("shelf picker: the rows' signs could not be read", exc_info=True)
            return
        if dialog.is_deleted or not signs.ready or not st['ready'] or st.get('whole'):
            return                                  # not drawn yet: its first drawing has them
        keys = list(st['parts'])
        if keys:
            st['owed'].update(keys[:-1])
            await draw(only=keys[-1])

    def picker_gone():
        # Closed (Esc, its button, a pick): the picker goes, with its quick look and the placeholders
        # NiceGUI ties them to (_own_holder). A read still on its way draws nothing after it: each
        # checks dialog.is_deleted (draw, refresh, paint, begin, still_open, open_now) or the pane's
        # own elements (show_details).
        for element in (look['dlg'], dialog, picker_holder):
            if element is not None and not element.is_deleted:
                element.delete()
    dialog.on('hide', picker_gone)

    show_mode()
    draw_empty_pane()
    dialog.open()
    container.client.run_javascript(_KEEP_SCROLL_JS + 'window.__stpScroll = {};')
    background_tasks.create(begin(), name='shelf-picker-open')
    background_tasks.create(load_signs(), name='shelf-picker-signs')
    return dialog
