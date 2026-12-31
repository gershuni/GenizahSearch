# -*- coding: utf-8 -*-
"""Write the desktop's Help.html from shared/help/*.md (shared/help_source.py).

    python scripts/build_help.py            # write it
    python scripts/build_help.py --check    # exit 1 when Help.html is not what the source gives

Help.html ships beside the program, so the desktop needs no Markdown reader. Both languages are in it, and the
parts that wait for a switch stand between marks that desktop/help_window.py reads."""
from __future__ import annotations

import argparse
import html
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import markdown2  # noqa: E402
from PIL import Image  # noqa: E402

from shared import help_source  # noqa: E402
from shared.genizah_translations import TRANSLATIONS  # noqa: E402

TARGET = ROOT / 'Help.html'
EXTRAS = ['fenced-code-blocks', 'tables', 'cuddled-lists']
#: Switches the desktop reads while it runs: their parts are kept, between marks. Every other one is on there.
MARKED = ('image_scale', 'gap_tool', 'reading_differences')
#: The most a picture takes of the window, in points of the screen.
WIDEST = 720
#: What the desktop has no part of.
OFF = ('atlas', 'discovery')
_OPEN, _CLOSE = '\ue000', '\ue001'      # stand for the marks until Markdown has made its elements


def _signs(name: str) -> tuple:
    """The two marks of a switch: by its number, since Markdown reads the _ of a name as emphasis."""
    number = MARKED.index(name)
    return f'{_OPEN}{number}{_OPEN}', f'{_CLOSE}{number}{_CLOSE}'

TITLES = {
    'en': ('Dicta Genizah Search Pro – User Guide',
           'Comprehensive guide for searching, analyzing, and browsing the Cairo Genizah', 'Table of Contents'),
    'he': ('עזרה למשתמש – Dicta Genizah Search Pro', 'מדריך מקיף לחיפוש, ניתוח ועיון בגניזה הקהירית', 'תוכן העניינים'),
}
SLOTS = {'en': {}, 'he': {}}

HEAD = '''<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<title>Dicta Genizah Search Pro – Help</title>
<!-- Written by scripts/build_help.py from shared/help/*.md. Do not edit it here. -->
<style>
    body { font-family: 'Segoe UI', Tahoma, Geneva, Verdana, sans-serif; margin: 24px; line-height: 1.6; }
    h1 { text-align: center; margin-bottom: 30px; }
    h2 { margin-top: 48px; margin-bottom: 4px; font-size: x-large; }
    h3 { margin-top: 28px; margin-bottom: 8px; font-size: large; }
    h4 { margin-top: 16px; margin-bottom: 6px; }
    a { text-decoration: none; }
    .picture { line-height: 100%; }
    .subtitle { text-align: center; margin-bottom: 24px; }
    ul, ol { padding-left: 20px; }
    li { margin-bottom: 6px; }
    th { text-align: left; }
    .rtl { direction: rtl; unicode-bidi: isolate; }
    .rtl th { text-align: right; }
    .ltr { direction: ltr; text-align: left; }
    code { background-color: #f4f4f4; padding: 2px 5px; border-radius: 3px; font-family: monospace; color: #c7254e; }
</style>
</head>
<body>
'''
FOOT = '''
<script>
// In a browser, show the reader's language alone. The program's own window keeps one language and no script.
(function() {
    var he = (navigator.language || navigator.userLanguage || '').indexOf('he') === 0;
    var other = document.querySelector(he ? '.lang-en' : '.lang-he');
    if (other) { other.style.display = 'none'; }
})();
</script>
</body>
</html>
'''


def _tr(lang):
    return (lambda text: TRANSLATIONS.get(text, text)) if lang == 'he' else (lambda text: text)


def _marked_source(text: str) -> str:
    """The blocks of the switches in ``MARKED``, as marks inside the first and the last line they hold."""
    for name in MARKED:
        def mark(found, name=name):
            body = found.group(1)
            lead = re.match(r'\s*(?:(?:[-*]|\d+\.|#+)\s+)?', body).group(0)
            rest = body[len(lead):]
            tail = rest[len(rest.rstrip()):]
            return f'{lead}{_signs(name)[0]}{rest.rstrip()}{_signs(name)[1]}{tail}'
        text = re.sub(rf'\[\[if {name}\]\]\n?(.*?)\[\[/if {name}\]\]', mark, text, flags=re.S)
    return text


def _comments(body: str) -> str:
    """The marks as comments, outside the item or paragraph that one begins or ends."""
    for name in MARKED:
        start, end = _signs(name)
        body = re.sub(rf'((?:<(?:li|p|p class="picture"|h4)>\s*)+){start}', rf'{start}\1', body)
        body = re.sub(rf'{end}((?:\s*</(?:li|p|h4)>)+)', rf'\1{end}', body)
        body = body.replace(start, f'<!-- START_{name.upper()} -->').replace(end, f'<!-- END_{name.upper()} -->')
    return body


def _mirrored(table: re.Match) -> str:
    """A table with its cells in the opposite order, at the right: Qt puts the first on the left in Hebrew too,
    and a narrow table at the left of the page."""
    def row(found):
        cells = re.findall(r'<t[hd]\b.*?</t[hd]>', found.group(0), re.S)
        return '<tr>' + ''.join(reversed(cells)) + '</tr>'
    return re.sub(r'<tr>.*?</tr>', row, table.group(0), flags=re.S).replace('<table ', '<table align="right" ', 1)


def _body(text: str, lang: str) -> str:
    out = str(markdown2.markdown(text, extras=EXTRAS)).strip()
    out = out.replace('<h3>', '<h4>').replace('</h3>', '</h4>')
    out = out.replace('<table>', '<table border="1" cellspacing="0" cellpadding="6">')
    out = re.sub(r'<p>(?=\s*(?:[\ue000\ue001]\d[\ue000\ue001]\s*)*<a [^>]*><img )', '<p class="picture">', out)
    if lang == 'he':
        out = re.sub(r'<table.*?</table>', _mirrored, out, flags=re.S)
    return _comments(out)


def _picture(file: Path, shows: str) -> str:
    """A picture of the screen, half as wide as its pixels: a screen at 150% or 200% still has one for each of its own."""
    with Image.open(file) as image:
        width, height = image.size
    shown = min(width // 2, WIDEST)
    name = file.relative_to(ROOT).as_posix()
    return (f'<a href="{name}"><img src="{name}" alt="{html.escape(shows)}" width="{shown}" '
            f'height="{round(height * shown / width)}"></a>')


def _language(lang: str) -> str:
    title, subtitle, contents = TITLES[lang]
    direction = 'rtl' if lang == 'he' else 'ltr'
    shown = help_source.pages('desktop', lang, lambda name: name not in OFF, _tr(lang), slots=SLOTS[lang],
                              mark=_marked_source, picture=_picture)
    out = [f'<!-- START_LANG_{lang.upper()} -->', f'<div class="lang-{lang} {direction}" dir="{direction}" lang="{lang}">',
           f'<h1>{html.escape(title)}</h1>', f'<div class="subtitle">{html.escape(subtitle)}</div>',
           f'<h3>{html.escape(contents)}</h3>', '<ul>']
    out += [f'<li><a href="#{page.slug}">{html.escape(page.title)}</a>: {html.escape(page.lead)}</li>' for page in shown]
    out.append('</ul>')
    for page in shown:
        out.append(f'\n<h2 id="{page.slug}">{html.escape(page.title)}</h2>')
        for part in page.parts:
            marks = [name.upper() for name in part.when if name in MARKED]
            names = ''.join(f'<a name="{name}"></a>' for name in part.also)
            own = '' if part.anchor == page.slug else f' id="{part.anchor}"'
            out += [f'<!-- START_{name} -->' for name in marks]
            out += [f'<h3{own}>{names}{html.escape(part.title)}</h3>', _body(part.text, lang)]
            out += [f'<!-- END_{name} -->' for name in reversed(marks)]
    out += ['</div>', f'<!-- END_LANG_{lang.upper()} -->', '']
    return '\n'.join(out)


def build() -> str:
    return HEAD + _language('en') + '\n' + _language('he') + FOOT


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split('\n')[0])
    parser.add_argument('--check', action='store_true', help='write nothing; exit 1 when Help.html differs')
    text = build()
    if parser.parse_args().check:
        if TARGET.read_text(encoding='utf-8') == text:
            return 0
        print('Help.html is not what shared/help gives: run python scripts/build_help.py')
        return 1
    TARGET.write_text(text, encoding='utf-8', newline='\n')
    print(f'Help.html: {len(text):,} characters')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
