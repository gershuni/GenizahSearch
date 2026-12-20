# -*- coding: utf-8 -*-
"""The site's information pages, in one look: About, Download and Accessibility.

They were each in a style of their own (a photograph under a dark banner, a purple disc, a pile of
cards with green headings, emoji for icons) while the home and Start pages moved to the site's
present one. What they share now, all theme variables, so the three themes follow:

- **the top block** (``info_hero``): the Start page's ground (``web/pages/start.py``,
  ``.start-hero``; the home page's search block has it too): a soft light from the corner over the
  theme's two surfaces, its rounding and its shadow. The page's one ``h1`` and its lead are on it.
  It draws no image.
- **headings** as the home page's (``.gs-home-h2``): the text colour, not the theme's green.
- **running text** in the interface font at a reading size, links in the theme's primary colour.
- **a note** (``info_note``): what a reader should not miss (cite MiDRASH, the transcriptions are a
  machine's), on the home page's two boxes' tint: the theme's primary over its card colour.
- **figures** as the home page's corpus numbers: large, divided by hairlines.
- **tools** as the home page's cards (``web/components/tool_card.py``), the same card.

``tests/test_info_pages.py`` checks the ground against the Start page's and the pages against
this module.
"""
from __future__ import annotations

from contextlib import contextmanager

from nicegui import ui

from web.components.tool_card import TOOL_CARD_STYLES
from web.components.typography import h1, h2

INFO_STYLES = """
.gs-info { width: 100%; max-width: 56rem; margin: 0 auto; padding: 4px 16px 48px; }
.gs-info-hero {
    padding: clamp(1.25rem, 4vw, 2.5rem); margin-bottom: 8px;
    border: 1px solid var(--border-light);
    border-radius: 22px;
    background:
        radial-gradient(circle at 88% 0%, color-mix(in srgb, var(--primary-600) 18%, transparent), transparent 34%),
        linear-gradient(135deg, var(--bg-card), var(--bg-secondary));
    box-shadow: var(--shadow-md);
}
/* 1.875rem: every other page's title (Tailwind's text-3xl, 30 px; tests/test_small_layout_faults.py) */
.gs-info-title { font-size: 1.875rem; line-height: 1.25; font-weight: 700; margin: 0; color: var(--text-primary); text-wrap: balance; }
.gs-info-lead { margin: 10px 0 0; max-width: 46rem; font-size: 1.05rem; line-height: 1.75; color: var(--text-secondary); }
.gs-info-sub { margin: 6px 0 0; font-size: .95rem; color: var(--text-muted); }
.gs-info-hero a.gs-info-go {
    display: inline-flex; align-items: center; gap: 6px; min-height: 44px; margin-top: 8px;
    color: var(--primary-700); font-weight: 700; text-decoration: none;
}
.gs-info-hero a.gs-info-go:hover, .gs-info-hero a.gs-info-go:focus-visible { text-decoration: underline; text-underline-offset: 3px; }
.gs-info-h2 { font-size: 1.25rem; line-height: 1.3; font-weight: 700; margin: 36px 0 12px; color: var(--text-primary); }
.gs-info-h3 { font-size: .95rem; line-height: 1.3; font-weight: 700; margin: 22px 0 10px; color: var(--text-secondary); }
.gs-info-intro { margin: -4px 0 4px; font-size: .95rem; line-height: 1.65; color: var(--text-secondary); max-width: 46rem; }
.gs-info-text { max-width: 46rem; }
.gs-info-text p, .gs-info-text li { font-size: 1rem; line-height: 1.8; color: var(--text-secondary); }
.gs-info-text p { margin: 0 0 14px; }
.gs-info-text ul, .gs-info-text ol { margin: 0 0 14px; padding-inline-start: 1.4rem; }
.gs-info-text strong { color: var(--text-primary); }
.gs-info a:not(.gs-home-tool):not(.gs-info-go):not(.q-btn) { color: var(--primary-700); font-weight: 600; text-decoration: none; }
.gs-info a:not(.gs-home-tool):not(.gs-info-go):not(.q-btn):hover,
.gs-info a:not(.gs-home-tool):not(.gs-info-go):not(.q-btn):focus-visible { text-decoration: underline; }
/* A note: the home page's two boxes' tint, its icon in the theme's primary colour. */
.gs-info-note {
    display: grid; grid-template-columns: auto 1fr; column-gap: 12px; align-items: start;
    max-width: 46rem; margin: 18px 0; padding: 16px 18px; border-radius: 12px;
    background: color-mix(in srgb, var(--primary-600) 7%, var(--bg-card));
    border: 1px solid color-mix(in srgb, var(--primary-600) 28%, var(--border-light));
}
.gs-info-note-icon { font-size: 1.35rem; color: var(--primary-700); margin-top: 2px; }
.gs-info-note-title { font-size: 1rem; line-height: 1.4; font-weight: 700; margin: 0 0 4px; color: var(--text-primary); }
.gs-info-note p { font-size: .92rem; line-height: 1.7; color: var(--text-secondary); margin: 0 0 6px; }
.gs-info-note p:last-child { margin-bottom: 0; }
/* Figures: the home page's corpus numbers (.gs-home-stats). */
.gs-info-stats {
    display: grid; grid-template-columns: repeat(auto-fit, minmax(9rem, 1fr)); max-width: 46rem;
    margin: 22px 0; padding: 14px 0; border-block: 1px solid var(--border-light);
}
.gs-info-stat { display: flex; flex-direction: column; align-items: center; text-align: center; padding: 2px 4px; }
.gs-info-stat + .gs-info-stat { border-inline-start: 1px solid var(--border-light); }
.gs-info-stat b { font-size: 1.55rem; line-height: 1.2; font-weight: 800; color: var(--primary-700); font-variant-numeric: tabular-nums; }
.gs-info-stat span { font-size: .8rem; color: var(--text-muted); }
/* Tools: the home page's cards, two to a row where they fit. */
.gs-info-tools { display: grid; gap: 12px; grid-template-columns: repeat(auto-fill, minmax(min(100%, 330px), 1fr)); }
.gs-info-quiet { margin-top: 18px; }
/* A list of short facts, each with an icon in the theme's primary colour; two to a row where they
   fit. */
.gs-info-list { display: grid; gap: 10px 28px; grid-template-columns: repeat(auto-fill, minmax(min(100%, 300px), 1fr)); max-width: 46rem; }
.gs-info-list.gs-info-list-one { grid-template-columns: 1fr; }
.gs-info-item { display: flex; align-items: flex-start; gap: 10px; font-size: .98rem; line-height: 1.6; color: var(--text-secondary); }
.gs-info-item .q-icon { flex: none; font-size: 1.3rem; color: var(--primary-700); margin-top: 1px; }
/* Numbered steps: the number in a disc of the theme's primary colour. */
.gs-info-steps { display: flex; flex-direction: column; gap: 12px; max-width: 46rem; margin: 0; padding: 0; list-style: none; }
.gs-info-step { display: flex; align-items: flex-start; gap: 12px; font-size: .98rem; line-height: 1.6; color: var(--text-secondary); }
.gs-info-step-n {
    flex: none; width: 28px; height: 28px; border-radius: 50%; display: flex; align-items: center; justify-content: center;
    background: var(--primary-700); color: var(--text-inverse); font-weight: 700; font-size: .9rem;
}
.gs-info-actions { display: flex; flex-wrap: wrap; align-items: center; gap: 8px 16px; margin-top: 18px; }
.gs-info-actions .gs-info-sub { margin: 0; }
.gs-info-small, .gs-info-small p { font-size: .85rem; line-height: 1.8; color: var(--text-muted); }
.gs-info-small { margin-top: 40px; padding-top: 18px; border-top: 1px solid var(--border-light); max-width: 46rem; }
.gs-info-small p { margin: 0 0 8px; }
/* An anchor jumped to from elsewhere (the citation chip): the page's header is fixed over it. */
.gs-info [id] { scroll-margin-top: 96px; }
[data-theme="dark"] .gs-info a:not(.gs-home-tool):not(.gs-info-go):not(.q-btn),
[data-theme="dark"] .gs-info-hero a.gs-info-go, [data-theme="dark"] .gs-info-note-icon,
[data-theme="dark"] .gs-info-stat b, [data-theme="dark"] .gs-info-item .q-icon { color: var(--primary-300); }
@media (max-width: 640px) {
    .gs-info { padding-inline: 10px; }
    .gs-info-hero { border-radius: 14px; }
    .gs-info-title { font-size: 1.5rem; }
    .gs-info-stat + .gs-info-stat { border-inline-start: 0; }
}
"""


def add_info_styles() -> None:
    """The page's style sheet: the information pages' look and the tool card."""
    ui.add_css(TOOL_CARD_STYLES)
    ui.add_css(INFO_STYLES)


@contextmanager
def info_page(marker: str):
    """The page's column, marked *marker* for the tests."""
    add_info_styles()
    with ui.element('main').classes('gs-info fade-in').mark(marker) as column:
        yield column


def info_hero(title: str, lead: str | None = None, *, sub: str | None = None):
    """The top block: the page's one ``h1`` and, under it, its lead (or a short *sub* line).
    Returns the block, so a page can add a link or a button to it."""
    with ui.element('header').classes('gs-info-hero w-full') as hero:
        h1(title, classes='gs-info-title')
        if sub:
            ui.label(sub).classes('gs-info-sub')
        if lead:
            ui.label(lead).classes('gs-info-lead')
    return hero


def info_h2(text: str):
    """A section's heading, as the home page's."""
    return h2(text, classes='gs-info-h2')


def info_note(icon: str, title: str, paragraphs: list[str]):
    """A note a reader should not miss: an icon, a bold line and its paragraphs (HTML, written
    by this site, never a visitor's). The About page writes its two as HTML of its own, so that
    the anchor the citation chip links to is in each language's text (web/citation_chip.py)."""
    body = ''.join(f'<p>{paragraph}</p>' for paragraph in paragraphs)
    with ui.element('aside').classes('gs-info-note') as note:
        ui.icon(icon).props('aria-hidden=true').classes('gs-info-note-icon')
        with ui.element('div'):
            ui.html(f'<p class="gs-info-note-title">{title}</p>{body}', sanitize=False)
    return note


def info_stats(figures: list[tuple[str, str]]):
    """Figures, large, each over its label."""
    with ui.element('div').classes('gs-info-stats') as stats:
        for figure, label in figures:
            ui.html(f'<b>{figure}</b><span>{label}</span>', sanitize=False).classes('gs-info-stat')
    return stats


def info_list(items: list[tuple[str, str]], *, one_column: bool = False):
    """Short facts, each ``(icon, text)``: two to a row where they fit, else one."""
    with ui.element('ul').classes('gs-info-list' + (' gs-info-list-one' if one_column else '')).style(
            'list-style: none; margin: 0; padding: 0;') as listing:
        for icon, text in items:
            with ui.element('li').classes('gs-info-item'):
                ui.icon(icon).props('aria-hidden=true')
                ui.label(text)
    return listing


def info_steps(steps: list[str]):
    """Numbered steps, in order."""
    with ui.element('ol').classes('gs-info-steps') as listing:
        for number, text in enumerate(steps, 1):
            with ui.element('li').classes('gs-info-step'):
                ui.label(str(number)).classes('gs-info-step-n').props('aria-hidden=true')
                ui.label(text)
    return listing
