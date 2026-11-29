# -*- coding: utf-8 -*-
"""The exact addresses an AI agent or a script can use to read one manuscript (AI traffic PR 3c).

One list, read by ``/llms.txt`` (web/api.py) and by the /ai page (web/pages/ai_tools.py), so the
two never name different addresses or describe one differently. Each address is written with its
method and its parameters; its words are English (llms.txt, and /ai in English) and Hebrew (/ai
in Hebrew). The addresses themselves are never translated.

- **The plain pages** (web/record_page.py, web/transcription_page.py,
  web/manuscript_text_page.py) and Browse.
- **The JSON routes:** ``GET /api/browse``, ``GET /api/chatgpt/manuscript-details`` with its
  sections (shared/manuscript_details.py::SECTIONS), and ``POST /api/search`` with the body that
  looks a shelfmark up (docs/SEARCH_API.md).
- **The MCP server,** only while ``MCP_ENABLED`` is on: the rule of the record page's own MCP
  link (web/record_page.py::mcp_enabled), read per call.

No NiceGUI import: web/api.py serves llms.txt from it.
"""
from __future__ import annotations

from dataclasses import dataclass

from shared.manuscript_details import SECTIONS

SITE = 'https://genizahsearch.com'
MCP_PATH = '/mcp'


@dataclass(frozen=True)
class Address:
    method: str          # GET or POST
    path: str            # the path, with its <placeholders>
    en: str
    he: str
    body: str = ''       # a POST's JSON body, as written

    @property
    def address(self) -> str:
        """The method and the full address, as both surfaces show it."""
        return f'{self.method} {SITE}{self.path}'


PLACEHOLDERS_EN = ("<sys_id> is the manuscript's system number (digits only), <uid> a page as its record "
                   'lists it, and <n> a page number counting from 1.')
PLACEHOLDERS_HE = ('<sys_id> הוא מספר המערכת של כתב היד (ספרות בלבד), <uid> הוא דף כפי שהוא מופיע ברשומה, '
                   'ו־<n> הוא מספר דף, החל מ־1.')

PAGES = (
    Address('GET', '/manuscript/<sys_id>',
            "The manuscript's record as plain HTML, with no scripts: its identification, catalogue and "
            'bibliography with their sources, its pages and its images.',
            'הרשומה של כתב היד כ־HTML פשוט, ללא סקריפטים: זיהוי, קטלוג וביבליוגרפיה עם המקורות שלהם, '
            'הדפים והתמונות.'),
    Address('GET', '/manuscript?shelfmark=<shelfmark>',
            'The same record, looked up by shelfmark; a loosely written shelfmark is resolved too. '
            'One manuscript opens its record; several are listed.',
            'אותה רשומה, לפי מספר מדף; גם מספר מדף שנכתב שלא במדויק מזוהה. כתב יד אחד נפתח ברשומה '
            'שלו; כמה כתבי יד מוצגים ברשימה.'),
    Address('GET', '/manuscript/<sys_id>/page/<uid>',
            "One page's texts as plain HTML: every scholarly edition and translation of the page, "
            'and its automatic transcription, each with its credit. The record lists each page with '
            'its uid.',
            'הטקסטים של דף אחד כ־HTML פשוט: כל המהדורות המדעיות והתרגומים של הדף, והתעתיק האוטומטי '
            'שלו, כל אחד עם הקרדיט שלו. הרשומה מפרטת כל דף עם ה־uid שלו.'),
    Address('GET', '/manuscript/<sys_id>/text',
            "The whole manuscript's text as plain HTML: its scholarly editions and translations, each "
            'once, then the automatic transcription page by page. A long manuscript continues on the '
            'next address the page gives.',
            'הטקסט של כתב היד כולו כ־HTML פשוט: המהדורות המדעיות והתרגומים שלו, כל אחד פעם אחת, '
            'ואחריהם התעתיק האוטומטי דף אחר דף. כתב יד ארוך נמשך בכתובת הבאה שהדף נותן.'),
    Address('GET', '/browse?sys_id=<sys_id>&page=<n>',
            'The same manuscript with its images, for a person in a browser. It is drawn by scripts: '
            'a fetcher that runs none gets only a short summary and a link to the record.',
            'אותו כתב יד עם התמונות, לקריאה בדפדפן. הדף נבנה בסקריפטים: כלי שאינו מריץ סקריפטים '
            'מקבל רק תקציר קצר וקישור לרשומה.'),
)

JSON = (
    Address('GET', '/api/browse?sys_id=<sys_id>&page=<n>',
            "One page as JSON: its transcription, with the manuscript's shelfmark, title, library and "
            'catalogue details. Without page, page 1; uid=<uid> names a page as the record lists it.',
            'דף אחד כ־JSON: התעתיק שלו, עם מספר המדף, הכותרת, הספרייה ופרטי הקטלוג של כתב היד. בלי '
            'page נפתח דף 1; הפרמטר uid בוחר דף כפי שהוא מופיע ברשומה.'),
    Address('GET', '/api/chatgpt/manuscript-details?sys_id=<sys_id>&section=<section>',
            'Catalogue records, bibliography and source credits as JSON, one section at a time; '
            f'section is one of {", ".join(SECTIONS)}. A long section continues: send the reply\'s '
            'next_offset as offset, with the same snapshot, until next_offset is null.',
            # In Hebrew the list closes the text, with no full stop after it: within right-to-left
            # text a stop after the list is drawn on the list's far side.
            'רשומות קטלוג, ביבליוגרפיה וקרדיטים למקורות כ־JSON, חלק אחד בכל בקשה. חלק ארוך ממשיכים '
            'בבקשות נוספות: ה־offset של כל בקשה הוא ה־next_offset מהתשובה הקודמת, עם אותו snapshot; '
            f'כש־next_offset הוא null, החלק הסתיים. הערכים של section: {", ".join(SECTIONS)}'),
    Address('POST', '/api/search',
            "Search, POST only: a GET is refused. This body finds a manuscript by shelfmark; each "
            "result's locator.sys_id is its system number.",
            'חיפוש, ב־POST בלבד: בקשת GET נדחית. הגוף הזה מוצא כתב יד לפי מספר מדף; ה־locator.sys_id '
            'של כל תוצאה הוא מספר המערכת שלה.',
            body='{"query": "<shelfmark>", "search_mode": "shelfmark"}'),
)

MCP = Address(
    'POST', MCP_PATH,
    'The MCP server (Streamable HTTP, no sign-in). Its tool search_manuscripts with search_mode '
    '"shelfmark" looks a shelfmark up; browse_manuscript_page reads one page; get_manuscript_details '
    'reads the catalogue and bibliography.',
    'שרת ה־MCP (Streamable HTTP, ללא התחברות). הכלי search_manuscripts מאתר מספר מדף כש־search_mode '
    'הוא shelfmark; browse_manuscript_page קורא דף אחד; get_manuscript_details קורא את הקטלוג '
    'והביבליוגרפיה.')


def mcp_enabled() -> bool:
    """The MCP server is live: the record page's rule, read per call."""
    from web.record_page import mcp_enabled as record_page_mcp_enabled
    return record_page_mcp_enabled()


def groups() -> list[tuple[str, tuple[Address, ...]]]:
    """(llms.txt heading, addresses) in order; the MCP group only while the server is live."""
    found = [('Reading one manuscript', PAGES), ('The record as JSON', JSON)]
    if mcp_enabled():
        found.append(('MCP', (MCP,)))
    return found


def addresses() -> list[Address]:
    return [address for _, members in groups() for address in members]


def llms_line(address: Address) -> str:
    """One address as llms.txt lists it."""
    body = f' with the JSON body `{address.body}`' if address.body else ''
    return f'- `{address.address}`{body}: {address.en}\n'


def llms_sections() -> str:
    """The llms.txt sections that give the addresses, each ending in an empty line."""
    parts = []
    for index, (heading, members) in enumerate(groups()):
        parts.append(f'## {heading}\n\n')
        if index == 0:
            parts.append(PLACEHOLDERS_EN + '\n\n')
        parts.extend(llms_line(address) for address in members)
        parts.append('\n')
    return ''.join(parts)
