# -*- coding: utf-8 -*-
"""Take the pictures of Help from the running website, in English and in Hebrew.

Each picture is a scene: a function that brings the page to the state worth showing and says which part of
it to keep. The words on a picture are the screen's own names, read off the page, so a picture is taken
anew after a name, a button or the look of a page has changed, and nothing on it is typed by hand:

    python scripts/build_help_pictures.py --site http://localhost:8082            # all of them
    python scripts/build_help_pictures.py --site http://localhost:8082 gap tools  # these

The site must run with the switches of what is shown (measuring, the gap tool, places of words) and with
the data. The pictures go to ``shared/help/pictures/``, where ``shared/help_source.py`` finds them; the
desktop program's are taken by ``scripts/build_help_pictures_desktop.py``. Look at each one before you keep it.

Only photographs that may be reused are shown: those of the Library at the Katz Center, University of
Pennsylvania, which that library says are free of copyright ("No Copyright - United States"). Other
libraries' photographs, Cambridge's among them, need their permission. ``only_penn`` stops a picture on
which another library's photograph stands.
"""
from __future__ import annotations

import argparse
import io
import json
import sys
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.parse import quote

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from PIL import Image  # noqa: E402
from playwright.sync_api import Page, sync_playwright  # noqa: E402

from shared.genizah_translations import TRANSLATIONS  # noqa: E402
from shared.whats_new_stops import WEB  # noqa: E402

PICTURES = ROOT / 'shared' / 'help' / 'pictures'
LANGS = ('en', 'he')
#: Pixels of a file to a pixel of the page, and the quality it is saved with.
SHARP, QUALITY = 2, 80
#: The widest a file is: twice the width Help has for it.
WIDEST = 1600

GENESIS = '990001932460205171'       # Ms. Genizah 2, leaf 2r: a hole over "כי שם [בלל] יהוה"
RULER = '990001934630205171'         # Ms. Genizah 114: a ruler lies in the photograph
PRAYERS = '990001665810205171'       # Ms. Genizah 226, of a Karaite prayer book
PRAYERS_MATE = '990053957060205171'  # Ms. Genizah 225, another leaf of the same book

#: What is seen of a page while its picture is taken: no marks of new controls, no notices, no button over it.
_QUIET = '''
try { localStorage.setItem('gs-used-controls', JSON.stringify(MARKS)); } catch (e) {}
addEventListener('DOMContentLoaded', function () {
  var quiet = document.createElement('style');
  quiet.textContent = '[data-tour="how-to-cite"], .q-notifications, .q-tooltip { display: none !important }'
    + '*, *::before, *::after { transition: none !important; animation: none !important; caret-color: transparent !important }';
  document.head.appendChild(quiet);
});
'''.replace('MARKS', json.dumps(sorted({name for stop in WEB for name in stop.mark})))

#: A name beside what it names: a dot on the thing, a line, and the name on a white ground.
_NAME = '''([names, rtl]) => {
  const svg = document.createElementNS('http://www.w3.org/2000/svg', 'svg');
  svg.setAttribute('style', 'position:fixed;inset:0;width:100vw;height:100vh;z-index:99998;pointer-events:none');
  document.body.appendChild(svg);
  for (const [x, y, tx, ty, text, side] of names) {
    for (const [colour, width] of [['#1f2937', 3.4], ['#fbbf24', 1.8]]) {
      const line = document.createElementNS(svg.namespaceURI, 'path');
      line.setAttribute('d', `M${x},${y} L${x === tx ? x : tx},${ty}`);
      line.setAttribute('style', `stroke:${colour};stroke-width:${width};fill:none`);
      svg.appendChild(line);
    }
    const dot = document.createElementNS(svg.namespaceURI, 'circle');
    for (const [k, v] of Object.entries({cx: x, cy: y, r: 3.2, fill: '#fbbf24', stroke: '#1f2937'})) dot.setAttribute(k, v);
    svg.appendChild(dot);
    const box = document.createElement('div');
    box.textContent = text;
    box.dir = 'auto';
    box.style.cssText = 'position:fixed;z-index:99999;background:#fff;color:#1f2937;border:1.5px solid #b45309;border-radius:5px;'
      + 'padding:1px 7px;font:600 13px/19px Heebo,Assistant,Roboto,Arial,sans-serif;white-space:nowrap;pointer-events:none;top:' + (ty - 11) + 'px;'
      + (side === 'start' ? 'left:' + (tx - 8) + 'px' : 'right:' + (document.documentElement.clientWidth - tx - 8) + 'px');
    document.body.appendChild(box);
  }
}'''


class Shot:
    """One page in one language, with what the scenes need of it."""

    def __init__(self, page: Page, site: str, lang: str):
        self.page, self.site, self.lang = page, site, lang

    def says(self, text: str) -> str:
        """*text* as this page's language has it on the screen."""
        return TRANSLATIONS.get(text, text) if self.lang == 'he' else text

    def open(self, address: str) -> None:
        self.page.goto(f'{self.site}{address}{"&" if "?" in address else "?"}lang={self.lang}', wait_until='domcontentloaded')

    def wait(self, seconds: float) -> None:
        self.page.wait_for_timeout(seconds * 1000)

    def button(self, name: str):
        return self.page.get_by_role('button', name=self.says(name), exact=True).first

    def photograph(self, within: str = 'body') -> tuple[float, float, float, float]:
        """Where the large photograph in *within* stands, once it has come."""
        find = f"[...document.querySelectorAll({json.dumps(within + ' img')})].find(i => i.naturalWidth > 400 && i.offsetWidth > 200)"
        self.page.wait_for_function(f'!!{find}', timeout=60000)
        self.wait(2)
        return tuple(self.page.evaluate(f'() => {{ const r = {find}.getBoundingClientRect(); return [r.x, r.y, r.width, r.height] }}'))

    def drag(self, start: tuple[float, float], end: tuple[float, float], within: str = 'body') -> None:
        """Drag on the photograph; the points are parts of its width and height."""
        x, y, wide, tall = self.photograph(within)
        mouse = self.page.mouse
        mouse.move(x + wide * start[0], y + tall * start[1])
        mouse.down()
        mouse.move(x + wide * (start[0] + end[0]) / 2, y + tall * (start[1] + end[1]) / 2, steps=5)
        mouse.move(x + wide * end[0], y + tall * end[1], steps=8)
        mouse.up()
        self.wait(.7)

    def press(self, at: tuple[float, float], within: str = 'body') -> None:
        x, y, wide, tall = self.photograph(within)
        self.page.mouse.click(x + wide * at[0], y + tall * at[1])
        self.wait(1)

    def box(self, selector: str, edge: float = 0) -> dict:
        box = self.page.locator(selector).first.bounding_box()
        return {'x': box['x'] - edge, 'y': box['y'] - edge, 'width': box['width'] + 2 * edge, 'height': box['height'] + 2 * edge}

    def name(self, names: list) -> None:
        self.page.evaluate(_NAME, [names, self.lang == 'he'])

    def only_penn(self, box: dict) -> None:
        """Stop when a photograph of another library's shows in *box*."""
        shown = self.page.evaluate('''b => [...document.images].filter(i => { const r = i.getBoundingClientRect();
            return i.naturalWidth > 60 && r.width > 40 && r.right > b.x && r.x < b.x + b.width && r.bottom > b.y && r.y < b.y + b.height; })
            .map(i => i.currentSrc || i.src)''', box)
        strange = [src for src in shown if not any(sys_id in src for sys_id in penn())]
        if strange:
            raise SystemExit(f'not a photograph of Penn: {strange[:3]}')


def keep(image: Image.Image, file: Path) -> None:
    image = image.convert('RGB')
    image.thumbnail((WIDEST, 4 * WIDEST), Image.Resampling.LANCZOS)
    image.save(file, 'JPEG', quality=QUALITY, optimize=True, progressive=True)


def penn() -> set[str]:
    """The records whose photographs are Penn's (``shared/katz_images.csv``)."""
    if not _PENN:
        import csv
        with open(ROOT / 'shared' / 'katz_images.csv', encoding='utf-8', newline='') as file:
            _PENN.update(row['sys_id'] for row in csv.DictReader(file))
    return _PENN


_PENN: set[str] = set()


# ------------------------------------------------------------------ the scenes

def tools(shot: Shot) -> dict:
    """The tools over an image in Browse, each with its name."""
    shot.open(f'/browse?sys_id={GENESIS}&page=3')
    x, y, wide, tall = shot.photograph('.browse-image-card')
    found = shot.page.evaluate('''() => [...document.querySelectorAll('.browse-image-card button')].map(b => {
        const r = b.getBoundingClientRect(); return [r.x + r.width / 2, r.bottom, b.getAttribute('aria-label') || ''] }).filter(b => b[2])''')
    under = max(b[1] for b in found if b[1] < y + 5)         # the row of the tools: the last over the photograph
    row = [b for b in found if abs(b[1] - under) < 8]
    rtl = shot.lang == 'he'
    row.sort(key=lambda b: b[0], reverse=not rtl)            # the name that starts last stands highest: no line crosses a name
    shot.name([[bx, by - 4, bx, under + 26 + 27 * i, label, 'end' if rtl else 'start'] for i, (bx, by, label) in enumerate(row)])
    card = shot.box('.browse-image-card')
    return {'x': card['x'], 'y': card['y'], 'width': card['width'], 'height': y + tall - card['y'] + 14}


def measure(shot: Shot) -> dict:
    """A line of writing measured, after the scale was set on the ruler in the photograph."""
    shot.open(f'/browse?sys_id={RULER}&page=2')
    shot.photograph('.browse-image-card')
    shot.button('Measure').click()
    shot.page.get_by_text(shot.says('Set the scale by hand'), exact=True).first.click()
    shot.wait(.6)
    shot.drag((.728, .163), (.967, .163), '.browse-image-card')
    shot.page.locator('.browse-image-card label[data-in="mark"] input').fill('6')
    shot.page.locator('.browse-image-card [data-scale-do="set"]').first.click()
    shot.wait(1)
    shot.press((.80, .535), '.browse-image-card')
    shot.page.mouse.move(5, 5)
    shot.wait(.5)
    return shot.box('.browse-image-card')


def gap(shot: Shot) -> dict:
    """Words tried in a hole, over the photograph."""
    shot.open(f'/browse?sys_id={GENESIS}&page=3')
    shot.photograph('.browse-image-card')
    shot.button('What fits in a gap').click()
    shot.wait(1)
    shot.drag((.615, .425), (.70, .425), '.browse-image-card')
    field = shot.page.locator('.browse-image-card').get_by_role('textbox').first
    field.fill('בלל')
    shot.wait(1)
    shot.page.mouse.move(5, 5)
    return shot.box('.browse-image-card')


def _scale_by_hand(shot: Shot, sys_id: str, top: float, bottom: float, centimetres: str) -> None:
    """Set the scale of a leaf's photograph in Browse, by the leaf's height as the catalogue has it. It holds in
    the lab and the Puzzle too, in the same browser."""
    shot.open(f'/browse?sys_id={sys_id}&page=1')
    shot.photograph('.browse-image-card')
    shot.button('Measure').click()
    shot.page.get_by_text(shot.says('Set the scale by hand'), exact=True).first.click()
    shot.wait(.6)
    shot.drag((.5, top), (.5, bottom), '.browse-image-card')
    shot.page.locator('.browse-image-card label[data-in="mark"] input').fill(centimetres)
    shot.page.locator('.browse-image-card [data-scale-do="set"]').first.click()
    shot.wait(1)


def _both_scales(shot: Shot) -> None:
    _scale_by_hand(shot, PRAYERS, .043, .968, '20.3')
    _scale_by_hand(shot, PRAYERS_MATE, .021, .954, '20.4')


def _lab(shot: Shot) -> None:
    """The lab on the prayer book's leaf, with the results of Penn alone."""
    shot.open(f'/joins-lab?sys_id={PRAYERS}&page=1')
    shot.photograph()
    shot.page.locator('.q-select', has_text=shot.says('Library')).first.click()
    shot.page.locator('.q-menu .q-item', has_text='Katz').first.click()
    shot.wait(1)
    shot.page.keyboard.press('Escape')
    shot.wait(4)


def results(shot: Shot) -> dict:
    """The lab: the fragment, the three ways to look for its other piece, and what one of them found."""
    _lab(shot)
    shot.page.mouse.move(5, 5)
    box = shot.box('#main-content')
    return {'x': box['x'], 'y': box['y'], 'width': box['width'], 'height': 660}


def compare(shot: Shot) -> dict:
    """Two leaves side by side at one scale: both scales are known, so the switch is on by itself."""
    _both_scales(shot)
    _lab(shot)
    shot.button('Compare').click()
    shot.photograph('.q-dialog')
    shot.page.mouse.move(5, 5)
    shot.wait(1)
    card = shot.box('.q-dialog .q-card')
    ends = shot.page.evaluate('''() => Math.max(...[...document.querySelectorAll('.q-dialog img')].filter(i => i.naturalWidth > 400)
        .map(i => i.closest('.image-container, .compare-image, .q-dialog .overflow-hidden')?.getBoundingClientRect().bottom || i.getBoundingClientRect().bottom))''')
    return {**card, 'height': ends + 52 - card['y']}


def puzzle(shot: Shot) -> dict:
    """Two leaves of one book on the Puzzle, a line of each drawn on to where the other's lies."""
    page = shot.page
    shot.open(f'/puzzle?add={PRAYERS}')
    there = 'n => window.puzzleCanvas && Object.values(puzzleCanvas.fragments).filter(f => f && f.width > 400).length === n'
    page.wait_for_function(there, arg=1, timeout=60000)
    field = page.locator('.puzzle-toolbar input, #main-content input').first
    field.fill('Ms. Genizah 225')
    field.press('Enter')
    page.wait_for_function(there, arg=2, timeout=60000)
    shot.wait(1)
    page.locator('#main-content').get_by_text(shot.says('Extend the lines'), exact=True).first.click()
    page.locator('#main-content').get_by_text(shot.says('Same scale'), exact=True).first.click()   # off: each by itself
    page.evaluate("""id => { const pc = puzzleCanvas, f = Object.values(pc.fragments).find(f => f._fragmentKey.startsWith(id));
        pc.canvas.setActiveObject(f); pc.setSelectedOriginal(true); }""", PRAYERS_MATE)
    shot.wait(6)
    # Each cropped to its leaf, as high as the other (20.3 and 20.4 cm), and side by side with their lines level.
    page.evaluate("""([right, left]) => {
        const pc = puzzleCanvas, of = id => Object.values(pc.fragments).find(f => f._fragmentKey.startsWith(id));
        const put = (f, [x0, y0, x1, y1], tall, turn, centre, middle) => {
            const el = f.getElement(), w = el.naturalWidth || el.width, h = el.naturalHeight || el.height;
            f.set({cropX: x0 * w, cropY: y0 * h, width: (x1 - x0) * w, height: (y1 - y0) * h, flipX: false});
            f.scale(tall / f.height); f.rotate(turn); f.setPositionByOrigin({x: centre, y: middle}, 'center', 'center'); f.setCoords(); };
        put(of(right), [.055, .038, .988, .972], 505, .75, 722, 300); put(of(left), [.018, .016, .957, .958], 507, 0, 312, 300);
        pc.canvas.setViewportTransform([1, 0, 0, 1, 0, 0]); pc.canvas.discardActiveObject(); pc.canvas.requestRenderAll(); }""",
                  [PRAYERS, PRAYERS_MATE])
    shot.wait(1)
    for sys_id, start, end in ((PRAYERS, (.86, .4545), (.22, .4545)), (PRAYERS_MATE, (.83, .452), (.24, .452))):
        shot.button('Draw a line').click()
        ends = page.evaluate("""([id, points]) => { const pc = puzzleCanvas, f = Object.values(pc.fragments).find(f => f._fragmentKey.startsWith(id));
            const c = pc.canvas.upperCanvasEl.getBoundingClientRect(), b = f.getBoundingRect();
            return points.map(p => [c.x + b.left + b.width * p[0], c.y + b.top + b.height * p[1]]); }""", [sys_id, [start, end]])
        page.mouse.move(*ends[0])
        page.mouse.down()
        page.mouse.move(*ends[1], steps=8)
        page.mouse.up()
        shot.wait(.6)
    page.evaluate('''name => document.querySelectorAll('#main-content button').forEach(b => {       // the notes on the leaves
        if (b.offsetWidth && [b.getAttribute('aria-label'), b.innerText.trim()].some(t => t === name || t === '✕')) b.click(); })''',
                  shot.says('Close'))
    page.mouse.move(5, 5)
    shot.wait(.6)
    top = page.locator('#main-content').get_by_text(shot.says('Same scale'), exact=True).first.bounding_box()['y'] - 14
    box = shot.box('.puzzle-canvas-wrap')
    return {**box, 'y': top, 'height': box['y'] + 610 - top}


SOUGHT = 'על הצדיקים ועל החסידים'                   # of the Eighteen Benedictions, in the Palestinian rite and others


def result(shot: Shot) -> dict:
    """One result of a search, each of its parts with its name."""
    shot.open(f'/search?run=1&q={quote(SOUGHT)}')
    card = shot.page.locator('.result-card').first
    card.wait_for(timeout=90000)
    shot.wait(4)
    shot.page.evaluate("""() => { const card = document.querySelector('.result-card');
        card.style.marginTop = '64px'; card.style.marginBottom = '170px'; }""")
    shot.wait(.5)
    rtl, named = shot.lang == 'he', []
    box = card.bounding_box()

    def middle(selector: str) -> tuple[float, float, float]:
        part = card.locator(selector).first.bounding_box()
        return part['x'] + part['width'] / 2, part['y'], part['y'] + part['height']

    for selector, text in (('.result-shelfmark', 'Shelfmark'), ('.result-badge-library', 'Library'), ('.result-title', 'Title')):
        x, top, _ = middle(selector)
        named.append([x, top + 1, x, box['y'] - 26, shot.says(text), 'end' if rtl else 'start'])
    buttons = card.locator('.result-actions button').all()
    places = []
    for button in buttons:
        at = button.bounding_box()
        if at and button.get_attribute('aria-label'):
            places.append((at['x'] + at['width'] / 2, at['y'] + at['height'], button.get_attribute('aria-label')))
    named += [[x, y + 2, x, box['y'] + box['height'] + 22 + 27 * i, text, 'start' if rtl else 'end']
              for i, (x, y, text) in enumerate(sorted(places, reverse=rtl))]
    shot.name(named)
    return {'x': box['x'] - 10, 'y': box['y'] - 46, 'width': box['width'] + 20, 'height': box['height'] + 46 + 14 + 27 * len(places)}


#: The opening of the Damascus Document, known from one manuscript of the Genizah.
SOURCE = ('ועתה שמעו כל יודעי צדק ובינו במעשי אל כי ריב לו עם כל בשר ומשפט יעשה בכל מנאציו כי במועלם אשר עזבוהו הסתיר פניו '
          'מישראל וממקדשו ויתנם לחרב')


def parallel(shot: Shot) -> dict:
    """A result of Parallels Search: the text it was asked for beside the manuscript's."""
    page = shot.page
    shot.open(f'/parallels?text={quote(SOURCE)}')
    shot.button('Find Parallels').click()
    page.get_by_text(shot.says('Search completed in'), exact=False).first.wait_for(timeout=90000)
    shot.wait(2)
    manuscript = page.locator('.q-card.overflow-hidden', has=page.locator('.q-expansion-item')).first
    match = manuscript.locator('.q-expansion-item').first
    match.locator('.q-item').first.click()
    shot.wait(1.5)
    manuscript.evaluate("card => { card.scrollIntoView({block: 'start'}); scrollBy(0, -90); }")
    page.mouse.move(5, 5)
    shot.wait(.5)
    whole, first = manuscript.bounding_box(), match.bounding_box()
    return {'x': whole['x'] - 8, 'y': whole['y'] - 8, 'width': whole['width'] + 16, 'height': first['y'] + first['height'] - whole['y'] + 12}


SCENES: dict[str, Callable[[Shot], dict]] = {'tools': tools, 'measure': measure, 'gap': gap, 'results': results,
                                             'compare': compare, 'puzzle': puzzle, 'result': result,
                                             'parallel': parallel}


def take(name: str, lang: str, site: str, out: Path) -> str:
    """Take one picture; what it weighs, or what went wrong."""
    with sync_playwright() as play:
        browser = play.chromium.launch()
        page = browser.new_context(viewport={'width': 1360, 'height': 1400}, device_scale_factor=SHARP,
                                   locale='he-IL' if lang == 'he' else 'en-US').new_page()
        page.add_init_script(_QUIET)
        shot = Shot(page, site, lang)
        try:
            box = SCENES[name](shot)
            shot.only_penn(box)
            raw = page.screenshot(clip=box)
        except Exception as wrong:  # noqa: BLE001 - one picture that failed must not stop the others
            return f'{name} {lang}: {str(wrong)[:300]}'
        finally:
            browser.close()
    file = out / f'web-{name}-{lang}.jpg'
    keep(Image.open(io.BytesIO(raw)), file)
    return f'{file.name}: {file.stat().st_size // 1024} KB'


def main() -> int:
    sys.stdout.reconfigure(encoding='utf-8')
    ask = argparse.ArgumentParser(description=__doc__.split('\n')[0])
    ask.add_argument('scenes', nargs='*', choices=[*SCENES, []], default=[])
    ask.add_argument('--site', default='http://localhost:8082')
    ask.add_argument('--lang', choices=LANGS)
    ask.add_argument('--out', type=Path, default=PICTURES)
    given = ask.parse_args()
    given.out.mkdir(parents=True, exist_ok=True)
    wanted = [(name, lang) for name in given.scenes or SCENES for lang in ([given.lang] if given.lang else LANGS)]
    with ThreadPoolExecutor(3) as pool:
        said = list(pool.map(lambda one: take(*one, given.site, given.out), wanted))
    print('\n'.join(said))
    return 0 if all('.jpg: ' in one for one in said) else 1


if __name__ == '__main__':
    raise SystemExit(main())
