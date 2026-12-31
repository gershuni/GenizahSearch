# -*- coding: utf-8 -*-
"""What is known of a manuscript besides its text, as the HTML of Browse's Info pane.

The desktop's pane (``desktop/info_html.py``) for the website: four pages of one ``Info``
(``shared/manuscript_info.py``) -- in brief, the catalogues, the bibliography and the measurements. A long
list never pushes the rest away: in brief there is a line for each, the lists are closed where they are
long, and what is pressed opens in its place. Pressing, filtering and copying are the browser's work
(``web/static/js/browse_panes.js``), with no round trip; the page's side is ``web/pages/browse_info.py``.

Pure: ``pane_html`` takes the ``Info`` and gives text, every value escaped.
"""
from __future__ import annotations

import hashlib
import json
import logging
import re
from dataclasses import replace
from html import escape
from pathlib import Path
from typing import Iterable, Optional
from urllib.parse import quote

from shared.fragment_details import ktiv_url
from shared.manuscript_bibliography import DISCUSSION, INDEX, KINDS, KTIV, MENTIONED, TEXT, Publication, citation
from shared.manuscript_info import CONTENTS, Field, Info, Measured, Record, Source, Text, of_line
from web.translations import get_language, tr

logger = logging.getLogger(__name__)

_JS_PATH = Path(__file__).resolve().parents[1] / 'static' / 'js' / 'browse_panes.js'

#: How many publications are shown in brief, and up to how many are shown there in full.
FIRST = 5
#: How many catalogues have a line in brief.
FIRST_SOURCES = 7
#: How many works of a codex are shown in brief before the rest is a press away.
FIRST_WORKS = 10
#: A list longer than this starts with its mere mentions closed.
LONG_LIST = 12
#: A fact longer than this (letters) is cut to three lines in brief, the rest a press away.
LONG_FACT = 160
#: Sources that are in brief already, or are read only in full.
NOT_IN_BRIEF = ('full', 'references', '')
TIMES = '\u00d7'

_HEBREW, _LETTER = re.compile(r'[\u0590-\u05ff\u0600-\u06ff]'), re.compile(r'[^\W\d_]')


def is_hebrew(text: str) -> bool:
    """Whether the text begins in Hebrew (or Arabic) letters: the way it is read."""
    letter = _LETTER.search(text or '')
    return bool(letter and _HEBREW.match(letter.group()))


def said(text: str, tag: str = 'bdi', css: str = '') -> str:
    """The text in its own direction, whatever stands beside it; numbers alone in the page's."""
    text = str(text or '')
    if not text:
        return ''
    way = f' dir="{"rtl" if is_hebrew(text) else "ltr"}"' if _LETTER.search(text) else ''
    return f'<{tag}{way}{f" class={css}" if css else str()}>{escape(text)}</{tag}>'


def _button(does: str, words: str, css: str = 'gi-link', **data: str) -> str:
    given = ''.join(f' data-{name}="{escape(str(value), quote=True)}"' for name, value in data.items())
    return f'<button type="button" class="{css}" data-do="{does}"{given}>{words}</button>'


def _address(href: str) -> str:
    """Where a tag, a subject or an author leads on the website, a work of a codex in Ktiv, and a link of its own."""
    kind, _colon, value = href.partition(':')
    if kind == 'ktiv':
        return ktiv_url(value) if value.isdigit() else ''
    if kind == 'web':
        return value if value.startswith(('https://', 'http://')) else ''
    path = {'tag': '/search?tag=', 'domain': '/catalog-browse?domain=', 'author': '/catalog-browse?author='}.get(kind)
    return path + quote(value, safe='') if path else ''


def lengths(width: float, height: float, unit: bool = True) -> str:
    return f'<bdi dir="ltr">{width:.1f} {TIMES} {height:.1f}</bdi>{" " + escape(tr("cm")) if unit else ""}' if width and height else ''


class Pane:
    """One manuscript's pane. *page*: the page on screen and how many there are; *translate*: the texts are
    shown in their stored translation first. ``translations``: the texts that can be reported, by the number
    their button gives: (the text, its translation)."""

    def __init__(self, info: Info, *, page: tuple = (0, 0), translate: bool = False) -> None:
        self.info, self.translate, self.hebrew = info, translate, get_language() == 'he'
        self.photos = info.of_page(*page)
        self.translations: list = []

    # -- texts and their translations ---------------------------------------------------------------

    def _plain(self, one: Text) -> str:
        return tr(one.text) if one.word else one.stored if self.translate and one.stored else one.text

    def text(self, one: Text) -> str:
        shown = said(tr(one.text) if one.word else one.text)
        if one.stored:
            shown = self._both(one)
        address = _address(one.href) if one.href else ''
        if address:
            shown = f'<a href="{escape(address, quote=True)}"{self._away(one.href)}>{shown}</a>'
        if not one.note:
            return shown
        shown += f' <span class="gi-quiet">{escape(tr(one.note))}</span>'
        # A Hebrew name and its Hebrew note are read as one, also where the name takes two lines of an English pane.
        return f'<bdi dir="rtl">{shown}</bdi>' if is_hebrew(one.text) and is_hebrew(tr(one.note)) else shown

    @staticmethod
    def _away(href: str) -> str:
        """What a link to another site has: a tab of its own."""
        if not href.startswith(('ktiv:', 'web:')):
            return ''
        title = f' title="{escape(tr("Go to Ktiv"), quote=True)}"' if href.startswith('ktiv:') else ''
        return f' target="_blank" rel="noopener"{title}'

    def _both(self, one: Text) -> str:
        """The text as it was written and its translation, one of them in sight."""
        self.translations.append((one.text, one.stored))
        report = _button('report', '\u2691', 'gi-link gi-act gi-flag', which=str(len(self.translations) - 1)).replace(
            '>', f' title="{escape(tr("Report an issue with this translation"), quote=True)}"'
                 f' aria-label="{escape(tr("Report an issue with this translation"), quote=True)}">', 1)
        written, translated = ('' if hidden else ' hidden' for hidden in (not self.translate, self.translate))
        return (f'<span class="gi-swap"><span data-way="written"{written}>{said(one.text)} '
                f'{_button("swap", escape(tr("Translated")), "gi-link gi-act gi-quiet")}</span>'
                f'<span data-way="translated"{translated}>{said(one.stored)} '
                f'{_button("swap", escape(tr("Original")), "gi-link gi-act gi-quiet")}{report}</span></span>')

    def field(self, one: Field) -> str:
        between = '<br>' if one.between == '\n' else escape(one.between)
        return between.join(self.text(text) for text in one.texts)

    @staticmethod
    def pairs(rows: Iterable[tuple]) -> str:
        """Labels and what stands against them."""
        made = [f'<div class="gi-field"><dt class="gi-label">{escape(label)}</dt><dd class="gi-value">{value}</dd></div>'
                for label, value in rows if value]
        return f'<dl class="gi-pairs">{"".join(made)}</dl>' if made else ''

    @staticmethod
    def head(title: str, count: str = '', end: str = '') -> str:
        many = f' <span class="gi-quiet">({escape(count)})</span>' if count else ''
        return f'<div class="gi-head"><h3>{escape(title)}{many}</h3>{end}</div>'

    def _tab(self, tab: str, words: str) -> str:
        return _button('tab', escape(words), tab=tab)

    # -- in brief -----------------------------------------------------------------------------------

    def _size(self) -> str:
        """The leaf on screen where one was measured on it, else the largest; then the catalogue's."""
        def by(words: str) -> str:
            return f' <span class="gi-quiet">{escape(words)}</span>'
        measured, out = [one for one in self.info.measured if one.width], []
        here = [one for one in self.photos if one.width]
        if len(here) == 1:
            out.append(lengths(here[0].width, here[0].height) + by(tr('by the photograph')))
        elif measured:
            largest = lengths(max(one.width for one in measured), max(one.height for one in measured))
            alone = len(measured) == 1
            out.append((largest if alone else tr('up to {size}').format(size=largest))
                       + by(tr('by the photograph') if alone else tr('by the photographs')))
        size = next((size for size in self.info.sizes if size[0]), None)
        if size and size[1]:
            out.append(lengths(*size[:2]) + by(tr('by the catalogue')))
        return ' \u00b7 '.join(out)

    def _lines(self) -> str:
        lines = [one.lines for one in (self.photos or self.info.measured) if one.lines]
        if not lines:
            return ''
        return str(lines[0]) if min(lines) == max(lines) else f'<bdi dir="ltr">{min(lines)}\u2013{max(lines)}</bdi>'

    def _fact(self, one: Field) -> str:
        """A fact in some three lines, the rest a press away: a title can hold all that a manuscript has."""
        shown = self.field(one)
        if sum(len(self._plain(text)) for text in one.texts) <= LONG_FACT:
            return shown
        return (f'<div class="gi-long" data-key="fact:{escape(one.label, quote=True)}"><div class="gi-cut">{shown}</div>'
                + _button('more', escape(tr('Show more')), more=tr('Show more'), less=tr('Show less')) + '</div>')

    def _contents(self) -> str:
        """The works of a codex, each on a line of its own."""
        works = self.info.contents
        if not works:
            return ''
        rows = ''.join(self._work(one, ' gi-rest' if at >= FIRST_WORKS else '') for at, one in enumerate(works))
        if len(works) > FIRST_WORKS:
            rows = (f'<div class="gi-long gi-works" data-key="contents"><div class="gi-cut">{rows}</div>'
                    + _button('more', escape(tr('Show more')), more=tr('Show more'), less=tr('Show less')) + '</div>')
        return self.head(tr(CONTENTS), str(len(works))) + rows

    def _work(self, one: Text, css: str) -> str:
        """A work's line: pressed, it opens what Ktiv says of the work, whose page there is a link beside it."""
        fields = of_line(one, self.info)
        if not fields:
            return f'<div class="gi-short{css}">{self.text(one)}</div>'
        ktiv = f'<a class="gi-act" href="{escape(_address(one.href), quote=True)}"{self._away(one.href)}>{escape(tr("Ktiv"))}</a>'
        return (f'<details class="gi-work{css}" data-key="{escape(one.href, quote=True)}"><summary>{self.text(replace(one, href=""))} {ktiv}'
                f'</summary><div class="gi-full">{self.pairs((tr(field.label), self.field(field)) for field in fields)}</div></details>')

    def brief(self, foot: Iterable[tuple] = ()) -> str:
        """*foot*: what is quiet at the end: (label, value)."""
        info = self.info
        out = self.pairs([(tr(one.label), self._fact(one)) for one in info.facts]
                         + [(tr('Size'), self._size()), (tr('Lines'), self._lines())])
        out += self._contents()
        named = [one for one in info.sources if one.key not in NOT_IN_BRIEF and one.first()][:FIRST_SOURCES]
        if info.sources:
            count = tr('1 record') if info.records == 1 else tr('{n} records').format(n=info.records)
            out += self.head(tr('Catalogues'), count, self._tab('catalogues', tr('All')))
            for source in named:
                many = f' <span class="gi-quiet">({len(source.records)})</span>' if len(source.records) > 1 else ''
                out += (f'<div class="gi-short"><b>{said(tr(source.name))}</b>{many}'
                        f'{said(self._plain(source.first()), "div", "gi-two")}</div>')
            rest = [tr(source.name) for source in info.sources if source not in named]
            if rest:
                out += f'<p>{self._tab("catalogues", tr("Also: {names}").format(names=", ".join(rest)))}</p>'
        found = info.publications
        if found:
            out += self.head(tr('Bibliography'), str(len(found)), self._tab('bibliography', tr('All')))
            if len(found) <= FIRST:
                out += ''.join(f'<div class="gi-short">{self.publication_in_full(one)}</div>' for one in found)
            else:
                out += '<p class="gi-quiet">' + ' \u00b7 '.join(self._kinds()) + '</p>'
                out += ''.join(self._entry(at, 'brief') for at in range(FIRST))
                out += f'<p>{self._tab("bibliography", tr("All {n} publications").format(n=len(found)))}</p>'
        if info.empty():
            out += self.nothing(False)
        quiet = ' \u00b7 '.join(f'{escape(label)}: {said(value)}' for label, value in foot if value)
        return (out + f'<div class="gi-foot"><span class="gi-quiet">{quiet}</span>'
                + _button('word', escape(tr('Export Info (Word)'))) + '</div>')

    def _kinds(self) -> list:
        words = {TEXT: tr('{n} with a transcription'), DISCUSSION: tr('{n} discussion'), INDEX: tr('{n} index'),
                 MENTIONED: tr('{n} mention')}
        counts = {kind: sum(one.kind == kind for one in self.info.publications) for kind in KINDS}
        return [escape(words[kind].format(n=n)) for kind, n in counts.items() if n]

    # -- the catalogues -----------------------------------------------------------------------------

    @staticmethod
    def tools(hint: str) -> str:
        """The list's filter, and Copy: what is in sight of it."""
        said_so, clear = escape(hint, quote=True), escape(tr('Clear'), quote=True)
        return (f'<div class="gi-tools"><input type="text" placeholder="{said_so}" aria-label="{said_so}" dir="auto">'
                f'<button type="button" class="gi-link gi-clear" data-do="clear" aria-label="{clear}" title="{clear}">\u2715</button>'
                f'<button type="button" class="gi-link" data-do="copy" title="{escape(tr("Copy the list"), quote=True)}">'
                f'{escape(tr("Copy"))}</button></div>')

    def catalogues(self) -> str:
        sources = self.info.sources
        if not sources:
            return self.nothing(False)
        out = self.tools(tr('Search the records...'))
        if len(self.info.detail.get('records') or ()) > 1:
            out += f'<p>{_button("compare", escape(tr("Compare in a table")))}</p>'
        for at, source in enumerate(sources):
            out += self._source(source, f'source:{at}', len(sources) == 1)
        return out + self.nothing(True)

    def _source(self, source: Source, key: str, is_open: bool) -> str:
        name, first = tr(source.name), source.first()
        many = f' <span class="gi-quiet gi-count">({len(source.records)})</span>' if len(source.records) > 1 else ''
        line = self._plain(first) if first else '; '.join(
            f'{tr(one.label)}: {one.between.join(map(self._plain, one.texts))}' for one in source.records[0].fields)
        records = ''.join(self.record(one) for one in source.records)
        if source.href.startswith(('https://', 'http://')):
            records += (f'<p><a href="{escape(source.href, quote=True)}" target="_blank" rel="noopener">'
                        f'{escape(tr("View on PGP"))}</a></p>')
        return (f'<details class="gi-group" data-key="{key}" data-find="{escape(name, quote=True)}"{" open" if is_open else ""}>'
                f'<summary><b>{said(name)}</b>{many}{said(line, "div", "gi-one")}</summary>{records}</details>')

    def record(self, record: Record) -> str:
        line = f'<div class="gi-line">{self.text(record.line)}</div>' if record.line else ''
        return f'<div class="gi-item gi-record">{line}{self.pairs((tr(one.label), self.field(one)) for one in record.fields)}</div>'

    # -- the bibliography ---------------------------------------------------------------------------

    def bibliography(self) -> str:
        found = self.info.publications
        if not found:
            return self.nothing(False)
        names = {TEXT: tr('With a transcription'), DISCUSSION: tr('Discussion'), INDEX: tr('Index'), MENTIONED: tr('Mentioned')}
        out = self.tools(tr('Author, title or year...'))
        for kind in KINDS:
            of_kind = [at for at, one in enumerate(found) if one.kind == kind]
            if not of_kind:
                continue
            closed = kind == MENTIONED and len(found) > LONG_LIST and len(of_kind) < len(found)
            out += (f'<details class="gi-group gi-kind" data-key="kind:{kind}"{"" if closed else " open"}>'
                    f'<summary><b>{escape(names[kind])}</b> <span class="gi-quiet gi-count">({len(of_kind)})</span></summary>'
                    f'{"".join(self._entry(at, "list") for at in of_kind)}</details>')
        return out + self.nothing(True)

    def _entry(self, at: int, where: str) -> str:
        """A publication in one line: the author, its name, the year, and the pages at the line's end."""
        one = self.info.publications[at]
        author = one.author(self.hebrew).split(',')[0].split(';')[0].split('&')[0].strip()
        volume = f' {one.volume}' if one.volume and not one.article and (one.numbered or not one.year) else ''
        year = volume + (f' ({one.year})' if one.year else '')
        pages = one.all_pages()
        end = f'<span class="gi-quiet gi-pages">{escape(tr("p."))} {said(", ".join(pages))}</span>' if pages else ''
        first = f'<b>{said(author)}</b>, ' if author else ''
        asked = '' if where == 'brief' else (
            f' data-find="{escape(one.searched(), quote=True)}"'
            f' data-copy="{escape(citation(one, self.hebrew, tr("p.")), quote=True)}"')
        return (f'<details class="gi-pub{"" if where == "brief" else " gi-item"}" data-key="{where}:{at}"{asked}>'
                f'<summary><span class="gi-row"><span class="gi-one">{first}{said(" ".join(one.name(self.hebrew).split()))}</span>'
                f'<span class="gi-year">{said(year.strip())}</span>{end}</span></summary>'
                f'<div class="gi-full">{self.publication_in_full(one)}</div></details>')

    def publication_in_full(self, one: Publication) -> str:
        author, title, article = one.author(self.hebrew), one.title(self.hebrew), one.article
        quotes = '\u201e\u201d' if is_hebrew(article) else '\u201c\u201d'
        name = f'{said(quotes[0] + article + quotes[1])}, {said(title)}' if article and title else said(article or title)
        name += f' {said(one.volume)}' if one.volume and one.volume != one.year else ''
        year = f' ({escape(one.year)})' if one.year else ''
        tags = ''.join(f' <span class="gi-tag">{escape(tr(words))}</span>' for words, there in (
            ('Has Transcription', one.transcription), ('Has Translation', one.translation)) if there)
        pages = '; '.join(escape(tr(kind)) + (f': {escape(tr("p."))} {said(", ".join(found))}' if found else '')
                          for kind, found in one.pages.items())
        lists = ' + '.join(tr('Ktiv') if of == KTIV else tr('Friedberg') for of in one.lists)
        lines = [f'{f"<b>{said(author)}</b>, " if author else ""}{name}{year}{tags}',
                 f'{pages} \u00b7 ' * bool(pages) + f'<span class="gi-quiet">{escape(lists)}</span>']
        lines += [f'<span class="gi-quiet">{escape(tr("Also as"))}: {said(other)}</span>' for other in one.names]
        lines += [said(note) for note in one.notes]
        lines += [f'<a href="{escape(address, quote=True)}" target="_blank" rel="noopener">'
                  f'{escape(tr("Read at {site}").format(site=address.split("/")[2].removeprefix("www.")))}</a>'
                  for address in one.addresses[:3] if address.startswith(('https://', 'http://'))]
        return '<br>'.join(lines)

    # -- the measurements ---------------------------------------------------------------------------

    def measurements(self) -> str:
        info, out = self.info, ''
        if self.photos:
            out += self.head(tr('This image'))
            for one in self.photos:
                if len(self.photos) > 1:            # an opening: two pages in one photograph
                    out += f'<p><b>{said(self._photo(one))}</b></p>'
                margins = ', '.join(f'{escape(name)} {cm:.1f}' for name, cm in zip(
                    (tr('above'), tr('below'), tr('right'), tr('left')), one.margins))
                out += self.pairs((
                    (tr('Page Size'), lengths(one.width, one.height)),
                    (tr('Written Area'), lengths(one.written_width, one.written_height)),
                    (tr('Margins'), f'{margins} {escape(tr("cm"))}' if margins else ''),
                    (tr('Lines'), str(one.lines or '')),
                    (tr('Line spacing'), f'{one.spacing:.1f} {escape(tr("mm"))}' if one.spacing else ''),
                    (tr('Letter height'), f'{one.letters:.1f} {escape(tr("mm"))}' if one.letters else ''),
                    (tr('Text Density'), f'{one.density:.1f} {escape(tr("per 10cm"))}' if one.density else '')))
        if info.sizes or info.size_category:
            out += self.head(tr('By the catalogues'))
            for width, height, inner_width, inner_height in info.sizes:
                out += self.pairs(((tr('Page Size'), lengths(width, height)),
                                   (tr('Written Area'), lengths(inner_width, inner_height))))
            out += self.pairs([(tr('Size Category'), escape(tr(info.size_category)))])
        if any(one not in self.photos for one in info.measured):
            out += (f'<details class="gi-images" data-key="images"{"" if self.photos else " open"}><summary><b>'
                    f'{escape(tr("All images"))}</b> <span class="gi-quiet">({len(info.measured)})</span></summary>'
                    f'{self._all_images()}</details>')
        return out or self.nothing(False)

    @staticmethod
    def _photo(one: Measured) -> str:
        leaf = {'Left': tr('left leaf'), 'Right': tr('right leaf')}.get(one.leaf, '')
        return ', '.join(filter(None, (one.label or one.side or one.fgp, leaf)))

    def _all_images(self) -> str:
        heads = ''.join(f'<th scope="col">{escape(tr(name))}</th>' for name in (
            'Image', 'Page Size', 'Written Area', 'Lines', 'Line spacing', 'Letter height', 'Text Density'))
        rows = ''.join('<tr>' + ''.join(f'<td>{cell}</td>' for cell in (
            said(self._photo(one)), lengths(one.width, one.height, unit=False),
            lengths(one.written_width, one.written_height, unit=False), str(one.lines or ''),
            *(f'{number:.1f}' if number else '' for number in (one.spacing, one.letters, one.density)))) + '</tr>' for one in self.info.measured)
        return (f'<div class="gi-wide"><table><thead><tr>{heads}</tr></thead><tbody>{rows}</tbody></table></div>'
                f'<p class="gi-quiet">{escape(tr("Sizes in cm, width by height; line spacing and letter height in mm; text density per 10 cm."))}</p>')

    @staticmethod
    def nothing(looked: bool) -> str:
        """*looked*: the line a filter that finds nothing shows, hidden until then."""
        return (f'<p class="gi-quiet gi-none" hidden>{escape(tr("Nothing found"))}</p>' if looked
                else f'<p class="gi-quiet">{escape(tr("Nothing is recorded here."))}</p>')

    # -- the pane -----------------------------------------------------------------------------------

    def html(self, foot: Iterable[tuple] = ()) -> str:
        """The whole pane, its four pages drawn and one in sight."""
        info = self.info
        pages = (('brief', tr('In brief'), 0, self.brief(foot)),
                 ('catalogues', tr('Catalogues'), len(info.sources), self.catalogues()),
                 ('bibliography', tr('Bibliography'), len(info.publications), self.bibliography()),
                 ('measurements', tr('Measurements'), 0, self.measurements()))
        tabs = ''.join(
            f'<button type="button" role="tab" data-do="tab" data-tab="{tab}" aria-selected="{"true" if tab == "brief" else "false"}">'
            f'{escape(name)}{f" ({n})" if n else ""}</button>' for tab, name, n, _page in pages)
        body = ''.join(f'<section role="tabpanel" data-page="{tab}" aria-label="{escape(name, quote=True)}"'
                       f'{"" if tab == "brief" else " hidden"}>{page}</section>' for tab, name, _n, page in pages)
        return (f'<div class="gi" data-of="{escape(info.sys_id, quote=True)}">'
                f'<div class="gi-tabs" role="tablist" aria-label="{escape(tr("Info"), quote=True)}">{tabs}</div>'
                f'<div class="gi-body">{body}</div></div>')


STYLE = '''<style>
/* The page bar's switch: the image, Info, the text */
.browse-pane-switch { display: inline-flex; border: 1px solid var(--border-light); border-radius: 8px; overflow: hidden; flex: none; }
.browse-pane-opt { min-height: 30px; padding: 0 12px; font: inherit; font-size: 13px; font-weight: 500; cursor: pointer;
  border: 0; background: var(--bg-card); color: var(--text-secondary); }
.browse-pane-opt[hidden] { display: none; }
.browse-pane-opt:not([hidden]) ~ .browse-pane-opt { border-inline-start: 1px solid var(--border-light); }
.browse-pane-opt[aria-pressed="true"] { background: color-mix(in srgb, var(--primary-600) 14%, var(--bg-card));
  color: var(--primary-700); font-weight: 600; }
.browse-pane-opt:focus-visible, .gi button:focus-visible, .gi summary:focus-visible { outline-offset: -2px !important; }  /* inside: the box around cuts it off */
/* What is in sight (browse_panes.js). The reading mode shows its own two panes. */
@media screen {
  html[data-browse-panes]:not([data-browse-panes~="image"]) .browse-root:not(.browse-reading) .viewer-panels > .browse-image-card:not(.fullscreen-mode),
  html[data-browse-panes]:not([data-browse-panes~="text"]) .browse-root:not(.browse-reading) .viewer-panels > .browse-text-card,
  html:not([data-browse-panes~="info"]) .viewer-panels > .browse-info-card,
  .browse-reading .viewer-panels > .browse-info-card { display: none !important; }
  html[data-browse-panes~="info"][data-browse-side="yes"] .browse-root:not(.browse-reading) .viewer-panels { flex-direction: row !important; }
  html[data-browse-panes~="info"][data-browse-side="yes"] .browse-root:not(.browse-reading) .viewer-panels > .q-card:not(.fullscreen-mode) { flex: 1 1 0% !important; min-width: 0; }
  /* three beside each other: the page gives up its margins */
  html[data-browse-panes="image info text"] .main-content:has(> .browse-root) { padding-inline: 8px !important; }
  html[data-browse-panes="image info text"] .main-content > .browse-root { max-width: none !important; padding-inline: 0 !important; }
  /* the text's own way back to the image, while it is hidden; a phone has the switch */
  html[data-browse-panes~="image"] .browse-text-show-image { display: none !important; }
}
@media screen and (max-width: 640px) {
  .browse-text-show-image { display: none !important; }
  .browse-pane-slot { width: 100%; order: 20; }
  .browse-pane-switch { display: flex; width: 100%; }
  .browse-pane-opt { flex: 1; min-height: 40px; }
}
/* An image the reader hid is not printed with the page */
@media print {
  html[data-browse-asked]:not([data-browse-asked~="image"]) body:not(.gs-print-image) .viewer-panels > .browse-image-card { display: none !important; }
  .browse-info-card { display: none !important; }
}
.browse-info-card.q-card { position: relative; padding: 0; min-height: 60vh; align-items: stretch; }
.browse-info-card > * { min-width: 0; }
.gi { position: absolute; inset: 0; display: flex; flex-direction: column; font-size: 14px; line-height: 1.5; color: var(--text-primary); }
.gi [hidden] { display: none !important; }
.gi button { font: inherit; background: none; border: 0; padding: 0; cursor: pointer; color: inherit; text-align: start; }
.gi a, .gi .gi-link { color: var(--primary-700); text-decoration: none; }
.gi a:hover, .gi .gi-link:hover { text-decoration: underline; }
.gi-quiet, .gi .gi-link.gi-quiet { color: var(--text-secondary); font-size: 12.5px; font-weight: 400; }
.gi-tabs { display: flex; flex: none; flex-wrap: wrap; border-bottom: 1px solid var(--border-light); padding-inline: 6px; }
.gi-tabs button { padding: 10px 8px 8px; font-size: 13px; color: var(--text-secondary); border-bottom: 2px solid transparent; white-space: nowrap; }
.gi-tabs button[aria-selected="true"] { color: var(--primary-700); border-bottom-color: var(--primary-700); font-weight: 600; }
.gi-body { flex: 1 1 0; min-height: 0; overflow-y: auto; padding: 8px 14px 14px; overflow-wrap: anywhere; }
.gi p { margin: 6px 0; }
.gi bdi, .gi-two, .gi-one { white-space: pre-line; font-family: inherit; }
.gi-pairs { margin: 0; display: grid; grid-template-columns: fit-content(40%) 1fr; gap: 4px 12px; }
.gi-field { display: contents; }
.gi-label { color: var(--text-secondary); font-size: 13px; margin: 0; }
.gi-value { margin: 0; min-width: 0; }
.gi-long:not(.is-open) .gi-cut { display: -webkit-box; -webkit-box-orient: vertical; -webkit-line-clamp: 3; overflow: hidden; }
.gi-long.gi-works .gi-cut { display: block; }     /* cut by its rows, not by its lines */
.gi-works:not(.is-open) .gi-rest { display: none; }
.gi-work > summary { display: list-item; padding: 3px 0; }     /* with its arrow, which the site's reset takes away */
.gi-work .gi-pairs { font-size: 13.5px; }
.gi-head { display: flex; justify-content: space-between; align-items: baseline; margin: 16px 0 6px; padding-bottom: 3px; border-bottom: 1px solid var(--border-light); }
.gi-head > button { flex: none; white-space: nowrap; }
.gi-head h3 { margin: 0; font-size: 14.5px !important; font-weight: 700; line-height: 1.4; color: var(--primary-700); }
.gi-short { margin: 0 0 8px; }
.gi-two { display: -webkit-box; -webkit-box-orient: vertical; -webkit-line-clamp: 2; overflow: hidden; white-space: normal; }
.gi-one { display: block; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; min-width: 0; }
.gi-one bdi { white-space: nowrap; }
.gi summary { cursor: pointer; padding: 5px 0; }
.gi summary:hover { background: var(--bg-hover); }
.gi-group { border-bottom: 1px solid var(--border-light); }
.gi-group > summary > .gi-one { padding-inline-start: 16px; color: var(--text-secondary); }
.gi-group[open] > summary > .gi-one { display: none; }
.gi-record { padding: 2px 0 8px; padding-inline-start: 16px; }
.gi-line { margin-bottom: 4px; }
.gi-pub summary { list-style: none; }
.gi-pub summary::-webkit-details-marker { display: none; }
.gi-row { display: flex; gap: 6px; align-items: baseline; }
.gi-row > .gi-one { flex: 0 1 auto; }
.gi-year { flex: none; }
.gi-pages { flex: 0 0 auto; max-width: 30%; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; margin-inline-start: auto; }
.gi-full { padding: 2px 0 8px; padding-inline-start: 14px; border-inline-start: 2px solid var(--border-light); }
.gi-tag { background: color-mix(in srgb, var(--primary-600) 16%, var(--bg-card)); color: var(--primary-700); border-radius: 4px; padding: 0 5px; font-size: 12px; white-space: nowrap; }
.gi-tools { position: sticky; top: -8px; z-index: 1; display: flex; gap: 10px; align-items: center; margin: -8px 0 4px; padding: 8px 0 6px; background: var(--bg-card); }
.gi-tools input { flex: 1 1 auto; min-width: 0; height: 32px; padding: 0 10px; border: 1px solid var(--border-light); border-radius: 8px; background: var(--bg-primary); color: var(--text-primary); font: inherit; font-size: 13.5px; }
.gi-tools input:placeholder-shown + .gi-clear { visibility: hidden; }
.gi-images { margin-top: 14px; }
.gi-wide { overflow-x: auto; }     /* its words whole, however narrow the pane */
.gi .gi-wide table { overflow-wrap: normal; word-break: normal; font-size: 12px; }
.gi .gi-wide th, .gi .gi-wide td { padding-inline: 3px; }
.gi table { width: 100%; border-collapse: collapse; font-size: 13px; }
.gi th { color: var(--text-secondary); font-weight: 500; }
.gi th, .gi td { text-align: start; padding: 4px 4px; border-bottom: 1px solid var(--border-light); vertical-align: top; }
.gi-foot { display: flex; flex-wrap: wrap; gap: 4px 12px; justify-content: space-between; margin-top: 18px; padding-top: 8px; border-top: 1px solid var(--border-light); font-size: 12.5px; }
.gi-wait { padding: 16px; color: var(--text-secondary); }
@media (max-width: 640px) {
  .gi { position: static; }
  .gi-body { overflow: visible; flex: none; }
  .gi-tabs button { padding: 12px 8px 10px; }
  .gi summary { padding: 9px 0; }
  .gi-tools { position: static; margin-top: 0; }
  .gi-tools input { font-size: 16px; }
}
</style>'''


def head_html(*, info_open: bool, text_first: bool) -> str:
    """The page's styles and script. *info_open*: Info is in sight as the page opens; *text_first*: a phone,
    which shows one pane at a time, begins with the text (a search's hit is in it)."""
    try:
        version = hashlib.sha256(_JS_PATH.read_bytes()).hexdigest()[:10]
    except OSError:
        logger.warning('info_pane: %s is missing', _JS_PATH)
        return STYLE
    start = json.dumps({'info': bool(info_open), 'text': bool(text_first)})
    return (f'{STYLE}<script>window.browsePanesStart = {start};</script>'
            f'<script src="/static/js/browse_panes.js?v={version}" defer></script>\n')


def switch_html() -> str:
    """The page bar's Image, Info and Text: each shows its pane or hides it, and one at least is in sight."""
    options = ''.join(f'<button type="button" class="browse-pane-opt" data-pane="{pane}">{escape(tr(name))}</button>'
                      for pane, name in (('image', 'Image'), ('info', 'Info'), ('text', 'Text')))
    return f'<div class="browse-pane-switch" role="group" data-testid="browse-panes">{options}</div>'


def waiting_html(words: Optional[str] = None) -> str:
    return f'<div class="gi-wait" role="status">{escape(words or tr("Loading..."))}</div>'
