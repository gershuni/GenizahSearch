# -*- coding: utf-8 -*-
"""
About Page - What is the Cairo Genizah?

An introduction for general readers, in the site's information-page look
(``web/components/info_page.py``: the Start page's top block, the home page's headings, notes,
figures and tool cards):

- the top block: the page's title, the story in one sentence, and the way to the Start page
- the story: the storeroom, the discovery, the scattering, the digital age
- two notes: cite MiDRASH (the citation chip links here), the transcriptions are a machine's
- what you can do here: the site's tools by what a reader wants to do, each on the gate the side
  menu draws it on, as the home page's cards
- credits and further reading

The page loads no image from another site: the photograph of a fragment under a dark banner that
once opened it came from Wikimedia Commons, and went with the banner (2026-12).
"""

import hashlib
import html
from pathlib import Path

from nicegui import ui
from shared.transcription_credits import served_reading_lines
from web.translations import get_language, tr
from web.random_fragment import navigate_random_fragment
from web.discovery_assets import discovery_available
from web.atlas_assets import atlas_preview_available
from web.catalog_assets import catalog_available
from web.feature_flags import WEB_PUZZLE_ENABLED
from web.home_query import catalogue_search_target
from web.tool_icons import RANDOM_FRAGMENT_ICON, tool_icon
from web.components.info_page import info_hero, info_page, info_stats
from web.components.tool_card import tool_card
from web.components.typography import h2


def _html(content: str):
    """Helper to emit raw HTML without sanitization."""
    return ui.html(content, sanitize=False)


# Schechter: the Commons original is 3.6 MB at 5665x5000, for a figure at most 728 CSS px wide
# (.about-figure). The page serves copies resized from that file, whole and uncropped (the library's
# stamp in the corner stays): 728 px for ordinary screens, 1456 px for 2x screens.
SCHECHTER_SOURCE = ('https://commons.wikimedia.org/wiki/'
                    'File:Solomon_Schechter_studying_the_fragments_of_the_Cairo_Genizah,_c._1898.jpg')
_STATIC_DIR = Path(__file__).resolve().parent.parent / 'static'
SCHECHTER_FILES = {728: 'about/schechter-1898-728.jpg', 1456: 'about/schechter-1898-1456.jpg'}
SCHECHTER_SIZE = (1456, 1285)   # the larger copy's width and height: the figure's aspect ratio


def _reading_note(lang: str) -> str:
    """MiDRASH-Dicta's credit in the "please cite" note, while it is served."""
    return ''.join(f'<p>{html.escape(line)}</p>' for line in served_reading_lines(lang))


def _static_url(name: str) -> str:
    """``/static/<name>`` with its content hash, so the browser and Cloudflare keep it (web/main.py)."""
    try:
        version = hashlib.md5((_STATIC_DIR / name).read_bytes()).hexdigest()[:10]
    except OSError:
        return f'/static/{name}'
    return f'/static/{name}?v={version}'


SCHECHTER_IMAGE = _static_url(SCHECHTER_FILES[728])
SCHECHTER_SRCSET = ', '.join(f'{_static_url(name)} {width}w' for width, name in SCHECHTER_FILES.items())


def _schechter_img(alt: str) -> str:
    """The Schechter figure's image: the browser picks the copy its screen needs."""
    width, height = SCHECHTER_SIZE
    return (f'<img src="{SCHECHTER_IMAGE}" srcset="{SCHECHTER_SRCSET}" '
            f'sizes="(max-width: 760px) 100vw, 728px" width="{width}" height="{height}" '
            f'loading="lazy" decoding="async" alt="{alt}">')


# The page's own rules; the rest is the information pages' look (web/components/info_page.py).
ABOUT_STYLES = '''
<style>
.about-figure {
    max-width: 728px;
    margin: 28px 0;
    border-radius: 12px;
    overflow: hidden;
    border: 1px solid var(--border-light);
    box-shadow: var(--shadow-md);
}
.about-figure img {
    width: 100%;
    height: auto;
    display: block;
}
.about-figure figcaption {
    font-size: 0.8rem;
    color: var(--text-muted);
    padding: 10px 16px;
    text-align: center;
    background: var(--bg-secondary);
}
.about-random { margin-top: 14px; }
</style>
'''


def _t(is_hebrew: bool, en: str, he: str) -> str:
    return he if is_hebrew else en


def about_tool_groups(*, is_hebrew: bool):
    """What you can do here: ``[(heading, [(href, icon, name, line), ...]), ...]``.

    Every tool of the side menu, by what a reader wants to do, with the menu's names and icons,
    each on the gate the menu draws it on (``web/main.py``'s nav_items): Computed Identifications
    and the Atlas on the predicates of their routes (the flag AND the loaded asset), the Puzzle on
    its switch, Catalogue Search where the catalogue search is served. Then the ways in from
    outside this site: an AI assistant, the desktop app and the public API.
    ``tests/test_info_pages.py`` checks the list against the menu."""
    t = lambda en, he: _t(is_hebrew, en, he)  # noqa: E731
    find = [
        ('/search', tool_icon('search'), tr('Text Search'), t(
            "Words and phrases in the transcriptions of the whole corpus. Exact finds what you typed; "
            "Variants allows for the machine's misreadings; Advanced builds a query word by word, "
            "or in a table.",
            'מילים וביטויים בתעתיקים של הקורפוס כולו. מדויק מוצא את מה שהקלדתם; וריאנטים מביא בחשבון '
            'את שגיאות הקריאה הממוחשבת; מתקדם בונה שאילתה מילה אחר מילה, או בטבלה.')),
    ]
    if catalog_available():
        find.append((catalogue_search_target(''), tool_icon('catalogue'), tr('Catalogue Search'), t(
            'Titles and descriptions in the catalogue records: for a work, an author or a subject '
            'rather than a phrase of the text.',
            'כותרות ותיאורים ברשומות הקטלוג: לחיפוש חיבור, מחבר או נושא, ולא ביטוי מתוך הטקסט.')))
    find.append(('/parallels', tool_icon('parallels'), tr('Parallels Search'), t(
        'Paste a long passage (a piyyut, a midrash, a page of Talmud) and find the fragments that '
        'hold it, among them witnesses not yet identified.',
        'הדביקו קטע ארוך (פיוט, מדרש, סוגיה מן התלמוד) ומצאו את הקטעים שמכילים אותו, וביניהם '
        'עדי נוסח שטרם זוהו.')))

    read = [
        ('/browse', tool_icon('shelf'), tr('Browse by Shelfmark'), t(
            'A manuscript by its shelfmark: its images beside the transcription, and a scholarly '
            'transcription from the Princeton Geniza Project or the Friedberg Genizah Project where '
            'there is one. Correct the text, add notes, share a link.',
            'כתב יד לפי מספר המדף שלו: התמונות לצד התעתיק, ותעתיק מדעי מפרויקט הגניזה של פרינסטון '
            'או מפרויקט הגניזה של פרידברג כשיש כזה. תקנו את הטקסט, הוסיפו הערות, שתפו קישור.')),
        ('/catalog-browse', tool_icon('identification'), tr('Browse by Identification'), t(
            'The scholarly catalogue by domain, author or work, and the manuscripts filed under each.',
            'הקטלוג המדעי לפי תחום, מחבר או יצירה, וכתבי היד המסווגים תחת כל אחד מהם.')),
    ]

    join = [
        ('/joins-lab', tool_icon('joins'), tr('Joins Lab'), t(
            'Pin a fragment as the anchor, search for pieces that may join it, and compare them '
            'side by side.',
            'קבעו קטע כעוגן, חפשו קטעים שעשויים להצטרף אליו, והשוו ביניהם זה לצד זה.')),
    ]
    if WEB_PUZZLE_ENABLED:
        join.append(('/puzzle', tool_icon('puzzle'), tr('Fragment Puzzle'), t(
            'Lay fragment images on a canvas (move, turn, flip and crop them) to test a physical '
            'join, and publish it to the community.',
            'הניחו תמונות של קטעים על משטח (הזיזו, סובבו, הפכו וחתכו אותן) כדי לבחון צירוף פיזי, '
            'ופרסמו אותו לקהילה.')))
    if discovery_available():
        join.append(('/computed-identifications', tool_icon('computed'), tr('Computed Identifications'), t(
            'Textual matches between Genizah pages and known works, found by software. Every match '
            'is an automatic suggestion for scholarly review, not a reviewed identification.',
            'התאמות טקסטואליות בין דפי גניזה לחיבורים מוכרים, שמצאה תוכנה. כל התאמה היא הצעה '
            'אוטומטית לבדיקה מחקרית, לא זיהוי שנבדק.')))
    if atlas_preview_available():
        join.append(('/atlas', tool_icon('atlas'), tr('The Genizah Atlas'), t(
            'Clusters and textual connections across the corpus, on one map. Nearness on the map '
            'reflects textual similarity, not a shared physical origin.',
            'מקבצים וקשרים טקסטואליים בקורפוס כולו, על מפה אחת. קִרבה במפה משקפת דמיון טקסטואלי, '
            'לא מקור פיזי משותף.')))

    keep = [
        ('/lists', tool_icon('lists'), tr('My Lists'), t(
            'Save manuscripts to lists of your own, with notes, and export them to Excel; signed '
            'in, they follow you from one device to another.',
            'שמרו כתבי יד ברשימות משלכם, עם הערות, וייצאו אותן לאקסל; כשאתם מחוברים, הן עוברות '
            'איתכם ממכשיר למכשיר.')),
        ('/discoveries', tool_icon('community'), tr('Community'), t(
            'Discoveries, questions and corrections from the scholars who use the site, and the '
            'joins they have published.',
            'תגליות, שאלות ותיקונים של החוקרים שמשתמשים באתר, והצירופים שפרסמו.')),
    ]

    beyond = [
        ('/ai', tool_icon('ai'), 'כלי AI' if is_hebrew else 'AI tools', t(
            'Ask an AI assistant in your own words: it searches the manuscripts, finds parallels, '
            'reads pages and cites them.',
            'שאלו עוזר בינה מלאכותית במילים שלכם: הוא מחפש בכתבי היד, מוצא מקבילות, קורא דפים '
            'ומצטט אותם.')),
        ('/download', 'o_desktop_windows', t('The desktop app', 'התוכנה למחשב'), t(
            'For Windows: fast search on your own computer, without the internet, and in your own '
            'files (My Library).',
            'חיפוש מהיר במחשב שלכם (Windows), גם בלי אינטרנט, וגם בקבצים שלכם (הספרייה שלי).')),
        ('/help/api', 'o_code', t('Public API', 'ממשק API'), t(
            'Search the corpus from your own programs and scripts.',
            'חיפוש בקורפוס מתוך תוכנות וסקריפטים משלכם.')),
    ]

    return [
        (t('Find a text', 'למצוא טקסט'), find),
        (t('Read a manuscript', 'לקרוא כתב יד'), read),
        (t('Join and identify', 'לצרף ולזהות'), join),
        (t('Keep and share', 'לשמור ולשתף'), keep),
        (t('Beyond this website', 'מעבר לאתר'), beyond),
    ]


def _render_tools(*, is_hebrew: bool) -> None:
    """What you can do here: a heading per group, and the group's tools as the home page's cards."""
    h2(_t(is_hebrew, 'What you can do here', 'מה אפשר לעשות כאן'), classes='gs-info-h2')
    ui.label(_t(is_hebrew,
                'The site\'s tools, by what you want to do. All of them are free to use.',
                'כלי האתר, לפי מה שתרצו לעשות. כולם פתוחים לשימוש חופשי.')).classes('gs-info-intro')
    with ui.element('div').classes('w-full').mark('about-tools'):
        for heading, tools in about_tool_groups(is_hebrew=is_hebrew):
            ui.label(heading).classes('gs-info-h3')
            with ui.element('div').classes('gs-info-tools'):
                for href, icon, name, line in tools:
                    tool_card(href, icon, name, line)
    ui.button(_t(is_hebrew, 'Open a random fragment', 'פתחו קטע גניזה אקראי'), icon=RANDOM_FRAGMENT_ICON,
              on_click=navigate_random_fragment).props('flat no-caps color=primary').classes('about-random')


def _render_hero(*, is_hebrew: bool) -> None:
    """The top block: the title, the story in a sentence, and the way to the Start page."""
    hero = info_hero(
        _t(is_hebrew, 'The Cairo Genizah', 'הגניזה הקהירית'),
        _t(is_hebrew,
           'When they opened the attic of the Ben Ezra Synagogue in Cairo, they found the largest '
           'archive of medieval Jewish life ever discovered — over 350,000 pages spanning a thousand '
           'years.',
           'כשפתחו את עליית הגג של בית הכנסת בן עזרא בקהיר, מצאו שם את הארכיון הגדול ביותר של ימי '
           'הביניים היהודיים — למעלה מ-350,000 דפים שמספרים על אלף שנים של חיים.'))
    with hero:
        # The Start page links back here ("New to the Cairo Genizah? Read its story").
        with ui.link(target='/start').classes('gs-info-go').mark('about-start-bridge'):
            ui.label(_t(is_hebrew, 'Ready to explore?', 'רוצים להתחיל לחקור?'))
            ui.label(_t(is_hebrew, 'Open the guided Start page', 'לעמוד ההתחלה המודרך')).style('font-weight: 500;')
            ui.icon('arrow_back' if is_hebrew else 'arrow_forward').props('aria-hidden=true')


# The AboutPage data's words in each language: its address is that version's (web/language_address.py).
_JSON_LD_WORDS = {
    'en': {
        '@NAME@': 'What is the Cairo Genizah?',
        '@ALT@': 'מהי גניזת קהיר?',
        '@DESC@': 'The Cairo Genizah: over 350,000 medieval manuscript fragments from the Ben Ezra Synagogue '
                  'in Cairo, spanning 1,000 years of Jewish life.',
        '@COLLECTION@': 'A collection of over 350,000 medieval Jewish manuscript fragments discovered in the Ben '
                        'Ezra Synagogue in Cairo, dating from approximately 870 to 1880 CE.',
        '@SCHECHTER@': 'Scholar who recovered approximately 193,000 Genizah fragments from Cairo in 1896',
        '@SISTERS@': 'Scottish scholar of Semitic languages who brought Genizah fragments to Cambridge',
    },
    'he': {
        '@NAME@': 'מהי גניזת קהיר?',
        '@ALT@': 'What is the Cairo Genizah?',
        '@DESC@': 'הגניזה הקהירית: למעלה מ-350,000 קטעי כתבי יד מימי הביניים מבית הכנסת בן עזרא בקהיר, '
                  'שמספרים על אלף שנים של חיים יהודיים.',
        '@COLLECTION@': 'אוסף של למעלה מ-350,000 קטעי כתבי יד יהודיים מימי הביניים שהתגלו בבית הכנסת בן עזרא '
                        'בקהיר, מן השנים 870 עד 1880 לערך.',
        '@SCHECHTER@': 'חוקר שהביא מקהיר בשנת 1896 כ-193,000 קטעי גניזה',
        '@SISTERS@': 'חוקרת סקוטית של שפות שמיות שהביאה קטעי גניזה לקיימברידג\'',
    },
}


def _about_json_ld(block: str, is_hebrew: bool) -> str:
    """The AboutPage block with the words and address of the page's language."""
    from web.language_address import SITE_URL, language_url
    lang = 'he' if is_hebrew else 'en'
    for marker, words in _JSON_LD_WORDS[lang].items():
        block = block.replace(marker, words)
    return block.replace('@URL@', SITE_URL + language_url('/about', lang))



def create_about_page():
    """Create the About page with bilingual content about the Cairo Genizah."""

    lang = get_language()
    is_hebrew = lang == 'he'

    ui.add_head_html(ABOUT_STYLES)

    # JSON-LD structured data: the address and the words of the language the page is written in
    ui.add_head_html(_about_json_ld('''
    <script type="application/ld+json">
    {
        "@context": "https://schema.org",
        "@type": "AboutPage",
        "name": "@NAME@",
        "alternativeHeadline": "@ALT@",
        "description": "@DESC@",
        "url": "@URL@",
        "inLanguage": "@LANG@",
        "isPartOf": {
            "@type": "WebSite",
            "name": "Dicta Genizah Search",
            "url": "https://genizahsearch.com"
        },
        "about": {
            "@type": "Collection",
            "name": "Cairo Genizah",
            "description": "@COLLECTION@",
            "numberOfItems": 350000,
            "locationCreated": {
                "@type": "Place",
                "name": "Ben Ezra Synagogue",
                "address": {
                    "@type": "PostalAddress",
                    "addressLocality": "Cairo",
                    "addressCountry": "EG"
                }
            }
        },
        "mentions": [
            {
                "@type": "Person",
                "name": "Solomon Schechter",
                "description": "@SCHECHTER@"
            },
            {
                "@type": "Person",
                "name": "Agnes Smith Lewis",
                "description": "@SISTERS@"
            },
            {
                "@type": "Person",
                "name": "Margaret Gibson",
                "description": "@SISTERS@"
            }
        ]
    }
    </script>
    '''.replace('@LANG@', 'he' if is_hebrew else 'en'), is_hebrew))

    with info_page('about-page'):
        if is_hebrew:
            _create_hebrew_content()
        else:
            _create_english_content()


def _create_hebrew_content():
    """The Hebrew page: the top block, the story, its two notes, the tools and the credits."""
    _render_hero(is_hebrew=True)

    with ui.element('div').classes('gs-info-text w-full'):

        _html('<h2 class="gs-info-h2">מקום שמירה שהפך לארכיון</h2>')

        _html('''
        <p>
            במסורת היהודית אסור לזרוק נייר שכתוב עליו שם ה', ולכן נהגו לאסוף דפים ישנים
            בחדר מיוחד — "גניזה" — עד שיובאו לקבורה. אבל בקהיר הפכו את הגניזה למין פח אשפה
            מכובד: דחפו לשם הכל. מכתבים, חוזים, שטרי גירושין, שירי אהבה, מרשמים רפואיים,
            קמיעות, רשימות מטבח — וכמובן גם תורה, תלמוד, פיוט ופילוסופיה. והכל נשמר שם
            במשך מאות שנים, כי באקלים היבש של קהיר נייר לא נרקב.
        </p>
        ''')

        # Schechter image
        _html(f'''
        <figure class="about-figure">
            {_schechter_img('שלמה שכטר בוחן קטעי גניזה')}
            <figcaption>שלמה שכטר בוחן קטעי גניזה בספריית קמברידג', סביבות 1898</figcaption>
        </figure>
        ''')

        _html('<h2 class="gs-info-h2">הגילוי: שכטר והאחיות מסקוטלנד</h2>')

        _html('''
        <p>
            ב-1896 הגיעו לקהיר שתי אחיות סקוטיות, אגנס סמית לואיס ומרגרט גיבסון, חוקרות
            שפות שמיות. הן חזרו לקמברידג' עם כמה דפים שנראו להן מעניינים, והראו אותם לחברן
            שלמה שכטר. שכטר זיהה ביניהם את הנוסח העברי האבוד של ספר בן סירא. הוא מיהר
            לקהיר, שכנע את גבאי בית הכנסת, וחזר עם כ-193,000 קטעים.
        </p>
        ''')

        _html('''
        <p>
            אבל שכטר לא היה הראשון ולא היחיד. סוחרי עתיקות מכרו קטעים לספריות באירופה ובאמריקה
            עוד לפניו, ואחריו המשיכו לזרום דפים לכל עבר. היום הם מפוזרים ביותר מ-75 אוספים
            בקמברידג', ניו יורק, סנקט פטרבורג, אוקספורד, מנצ'סטר, לונדון, פריז, ירושלים ועוד.
        </p>
        ''')

        info_stats([('~350,000', 'קטעי כתבי יד'), ('75+', 'ספריות בעולם'), ('~1,000', 'שנות היסטוריה')])

        _html('<h2 class="gs-info-h2">יותר מדי חומר, מעט מדי זמן</h2>')

        _html('''
        <p>
            החוקרים שחקרו את הגניזה גילו עולם שלם: דמויות היסטוריות חדשות, גרסאות לא ידועות
            של ספרים מוכרים, ותיעוד מפורט של חיי יומיום. אבל הם גם הבינו את הבעיה:
            <strong>יש פשוט יותר מדי חומר</strong>. יותר ממאה שנה חוקרים עובדים על הגניזה,
            ועדיין מגלים דברים חדשים.
        </p>
        ''')

        _html('<h2 class="gs-info-h2">מהגניזה לעידן הדיגיטלי</h2>')

        _html('''
        <p>
            ואז הגיעו המחשבים.
            <strong><a href="https://fjms.genizah.org/" target="_blank">פרויקט הגניזה של פרידברג</a></strong>
            אסף מאות אלפי תמונות של כל הקטעים מכל הספריות, והמידע שלו הועבר ל<strong><a href="https://web.nli.org.il/sites/nlis/he/manuscript" target="_blank">פרויקט "כתיב"</a></strong>
            של הספרייה הלאומית.
            <strong><a href="https://www.midrashproject.org/" target="_blank">פרויקט MiDRASH</a></strong>,
            בתמיכת האיחוד האירופי, פיתח בינה מלאכותית שקוראת כתבי יד עבריים —
            ובדצמבר 2024 שחרר
            <a href="https://zenodo.org/records/14054599" target="_blank">תעתוק אוטומטי</a>
            של כמעט כל הקטעים.
        </p>
        ''')

        _html('''
        <p>
            האתר פותח בתמיכת <strong><a href="https://dicta.org.il/" target="_blank">עמותת דיקטה</a></strong>,
            כדי לאפשר חיפוש ועיון בתעתוקי MiDRASH.
        </p>
        ''')

        # Citing MiDRASH.
        #
        # This text was a BLOCKING modal that opened over every page on a first
        # visit (`web/main.py::_show_citation_reminder`, removed 2026-09-04). It
        # was one of four overlays the homepage stacked at once, and it said what
        # the citation strip already said. The "How to cite" chip that replaced
        # that strip keeps the requirement and the copy button; the REASONING
        # lives here, and the chip's panel links to this anchor. Nothing was
        # lost — only the interruption.
        _html('''
        <aside class="gs-info-note" id="citing-midrash">
            <i class="q-icon notranslate material-icons gs-info-note-icon" aria-hidden="true">format_quote</i>
            <div>
            <p class="gs-info-note-title">בקשה חשובה: ציטוט מדרש</p>
            <p>
                אתר זה מבוסס על תמלולים אוטומטיים שנוצרו על ידי צוות פרויקט מדרש.
                על פי חוק זכויות יוצרים, יש לצטט את המקור בעת פרסום חומר מאתר זה.
            </p>
            <p>
                מעבר לדרישה החוקית &mdash; ככל שיהיו יותר ציטוטים, כך יוכל צוות מדרש
                להשתמש בהם כדי לקבל מענקים נוספים, לשפר את התמלולים ולהרחיב את העבודה
                לכתבי יד עבריים נוספים. הכפתור "כיצד לצטט" שבכל עמוד נותן את הציטוט המלא, מוכן להעתקה.
            </p>
            {reading}
            </div>
        </aside>
        '''.replace('{reading}', _reading_note('he')))

        # Disclaimer
        _html('''
        <aside class="gs-info-note">
            <i class="q-icon notranslate material-icons gs-info-note-icon" aria-hidden="true">info</i>
            <div>
            <p class="gs-info-note-title">הערה על דיוק התעתוקים</p>
            <p>
                התעתוקים נוצרו באמצעות זיהוי אוטומטי (OCR) ואינם מדויקים. שונות בכתבי היד,
                דהיית דיו ובלאי החומר מקשים על הזיהוי. עם זאת, גם תעתוק חלקי מאפשר לראשונה
                חיפוש רוחבי על פני כמעט כל קורפוס הגניזה. כלי החיפוש באתר תוכננו להתמודד עם אי-דיוקים אלה.
            </p>
            </div>
        </aside>
        ''')

    _render_tools(is_hebrew=True)

    with ui.element('div').classes('gs-info-text w-full'):
        # Credits
        _html('''
        <div class="gs-info-small">
            <p>
                האתר מבוסס על תעתוקי
                <a href="https://www.midrashproject.org/" target="_blank">פרויקט MiDRASH</a>
                (דניאל שטוקל בן עזרא, אבי שמידמן, נחום דרשוביץ, יהודית אולשובי-שלנגר וצוות הפרויקט).
                תודה לפרופ' משה קופל ו<a href="https://dicta.org.il/" target="_blank">דיקטה</a> על התמיכה,
                ולאבי שמידמן, ג'וש גדליה, אלישע רוזנצווייג, אפרים מאירי, אלעזר גרשוני, איתי קגן, אלנתן חן ועדיאל ברויאר.
                חיפוש בקבצים מקומיים (תכונת "הספרייה שלי") קיבל השראה מהאב-טיפוס GenizahLocal של יהודה זייבלד.
            </p>
            <p>
                קישורים:
                <a href="https://geniza.princeton.edu/" target="_blank">PGP פרינסטון</a> ·
                <a href="https://fjms.genizah.org/" target="_blank">פרויקט פרידברג</a> ·
                <a href="https://web.nli.org.il/sites/nlis/he/manuscript" target="_blank">כתיב</a> ·
                <a href="https://www.lib.cam.ac.uk/collections/departments/taylor-schechter-genizah-research-unit" target="_blank">גניזת קמברידג'</a>
            </p>
            <p style="font-style: italic; margin-top: 16px; padding-top: 12px; border-top: 1px solid var(--border-light);">
                לזכרו של מורנו ורבנו, פרופ' מנחם כהנא ז"ל.
            </p>
            <p>יוצר האתר: הלל גרשוני · <a href="mailto:gershuni@gmail.com">gershuni@gmail.com</a></p>
        </div>
        ''')


def _create_english_content():
    """The English page: the top block, the story, its two notes, the tools and the credits."""
    _render_hero(is_hebrew=False)

    with ui.element('div').classes('gs-info-text w-full'):

        _html('<h2 class="gs-info-h2">A storeroom that became an archive</h2>')

        _html('''
        <p>
            In Jewish tradition, it's forbidden to discard paper bearing God's name, so worn pages
            were stored in a special room — a "genizah" — until they could be buried. But in Cairo,
            the genizah became a dignified wastebasket: everything went in. Letters, contracts, divorce
            deeds, love poems, medical prescriptions, amulets, shopping lists — and of course Torah,
            Talmud, poetry, and philosophy. And it all survived there for centuries, because in Cairo's
            dry climate paper doesn't decay.
        </p>
        ''')

        # Schechter image
        _html(f'''
        <figure class="about-figure">
            {_schechter_img('Solomon Schechter studying Genizah fragments')}
            <figcaption>Solomon Schechter studying Genizah fragments at Cambridge, c. 1898</figcaption>
        </figure>
        ''')

        _html('<h2 class="gs-info-h2">The discovery: Schechter and the Scottish sisters</h2>')

        _html('''
        <p>
            In 1896, two Scottish sisters — Agnes Smith Lewis and Margaret Gibson, accomplished scholars
            of Semitic languages — visited Cairo and returned to Cambridge with some intriguing pages.
            They showed them to their friend Solomon Schechter, who recognized among them the lost Hebrew
            text of the Book of Ben Sira. He rushed to Cairo, convinced the synagogue wardens, and returned
            with approximately 193,000 fragments.
        </p>
        ''')

        _html('''
        <p>
            But Schechter was neither the first nor the only one. Antiquities dealers had sold fragments
            to European and American libraries before him, and more continued flowing in every direction
            afterward. Today they're scattered across more than 75 collections in Cambridge, New York,
            St. Petersburg, Oxford, Manchester, London, Paris, Jerusalem, and beyond.
        </p>
        ''')

        info_stats([('~350,000', 'manuscript fragments'), ('75+', 'libraries worldwide'), ('~1,000', 'years of history')])

        _html('<h2 class="gs-info-h2">Too much material, too little time</h2>')

        _html('''
        <p>
            Scholars who studied the Genizah discovered an entire world: new historical figures,
            unknown versions of familiar books, and detailed documentation of daily life. But they
            also understood the problem: <strong>there's simply too much material</strong>. For over
            a century scholars have been working on the Genizah, and new discoveries are still routine.
        </p>
        ''')

        _html('<h2 class="gs-info-h2">From the Genizah to the digital age</h2>')

        _html('''
        <p>
            Then came the computers.
            <strong><a href="https://fjms.genizah.org/" target="_blank">The Friedberg Genizah Project</a></strong>
            collected hundreds of thousands of images of all fragments from all libraries, and its data was transferred to
            <strong><a href="https://web.nli.org.il/sites/nlis/en/manuscript" target="_blank">the Ktiv Project</a></strong>
            at the National Library of Israel.
            <strong><a href="https://www.midrashproject.org/" target="_blank">The MiDRASH Project</a></strong>,
            funded by the EU, developed AI that reads Hebrew manuscripts —
            and in December 2024 released
            <a href="https://zenodo.org/records/14054599" target="_blank">automatic transcriptions</a>
            of nearly all the fragments.
        </p>
        ''')

        _html('''
        <p>
            This site was developed with the support of <strong><a href="https://dicta.org.il/" target="_blank">Dicta</a></strong>,
            to enable searching and browsing within the MiDRASH transcriptions.
        </p>
        ''')

        # Citing MiDRASH — see the Hebrew branch above for why this text lives
        # here rather than in a modal over every page.
        _html('''
        <aside class="gs-info-note" id="citing-midrash">
            <i class="q-icon notranslate material-icons gs-info-note-icon" aria-hidden="true">format_quote</i>
            <div>
            <p class="gs-info-note-title">Important: Please cite MiDRASH</p>
            <p>
                This website is built on automatic transcriptions produced by the MiDRASH
                Project. Copyright law requires citing the source when publishing material
                from this site.
            </p>
            <p>
                Beyond the legal requirement &mdash; the more citations the project receives,
                the more the MiDRASH team can use them to secure grants and funding to improve
                the Genizah transcriptions and expand their work to other Hebrew manuscripts.
                The "How to cite" button on every page gives the full citation, ready to copy.
            </p>
            {reading}
            </div>
        </aside>
        '''.replace('{reading}', _reading_note('en')))

        # Disclaimer
        _html('''
        <aside class="gs-info-note">
            <i class="q-icon notranslate material-icons gs-info-note-icon" aria-hidden="true">info</i>
            <div>
            <p class="gs-info-note-title">A note on transcription accuracy</p>
            <p>
                The transcriptions were generated by automatic text recognition (OCR) and are not fully accurate.
                Variation in scribal hands, faded ink, and worn writing surfaces all affect recognition quality.
                Nonetheless, even partial transcriptions enable, for the first time, broad search across nearly
                the entire Genizah corpus. The search tools on this site were designed to handle these inaccuracies.
            </p>
            </div>
        </aside>
        ''')

    _render_tools(is_hebrew=False)

    with ui.element('div').classes('gs-info-text w-full'):
        # Credits
        _html('''
        <div class="gs-info-small">
            <p>
                This site is based on transcriptions from the
                <a href="https://www.midrashproject.org/" target="_blank">MiDRASH Project</a>
                (Daniel Stökl Ben Ezra, Avi Shmidman, Nachum Dershowitz, Judith Olszowy-Schlanger, and team).
                Thanks to Prof. Moshe Koppel and <a href="https://dicta.org.il/" target="_blank">Dicta</a> for their support,
                and to Avi Shmidman, Josh Guedalia, Elisha Rosenzweig, Ephraim Meiri, Elazar Gershuni, Itai Kagan, Elnatan Chen, and Adiel Breuer.
                Searching in local files ("My Library" feature) was inspired by Yehuda Seewald's GenizahLocal prototype.
            </p>
            <p>
                Links:
                <a href="https://geniza.princeton.edu/" target="_blank">Princeton Geniza Project</a> ·
                <a href="https://fjms.genizah.org/" target="_blank">Friedberg Genizah Project</a> ·
                <a href="https://web.nli.org.il/sites/nlis/en/manuscript" target="_blank">Ktiv (NLI)</a> ·
                <a href="https://www.lib.cam.ac.uk/collections/departments/taylor-schechter-genizah-research-unit" target="_blank">Cambridge Genizah Unit</a>
            </p>
            <p style="font-style: italic; margin-top: 16px; padding-top: 12px; border-top: 1px solid var(--border-light);">
                Dedicated to the memory of our beloved teacher, Prof. Menachem Kahana z"l.
            </p>
            <p>Site creator: Hillel Gershuni · <a href="mailto:gershuni@gmail.com">gershuni@gmail.com</a></p>
        </div>
        ''')
