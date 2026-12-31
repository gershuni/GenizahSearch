# -*- coding: utf-8 -*-
"""The stops of What's New: the visible changes since 9.0.0 that each app can point at.

``shared/whats_new_tour.py`` explains what a stop is and how the apps use them. To add one:

- Give the coming release's stops ``version=NEXT_WEB`` or ``NEXT_DESKTOP``. They stay hidden until
  ``scripts/bump_version.py`` writes the version in. ``GENIZAH_WHATS_NEW_PREVIEW=X.Y.Z`` shows them
  before that.
- Within a release, the order is the order of value: a tour takes the first ones.
- ``title`` is two to six words. ``text`` is one sentence that says what the reader can do and where
  the control is, in the words the app shows. English and Hebrew.
- Only what a reader can see gets a stop: no fixes, nothing about speed.
- ``{n}`` stands for a number that only the release knows (how many transcriptions it adds). Write it
  in before the bump, which refuses a stop that still has one.
- **A stop describes the app as it is now.** When its control moves or changes, reword it (``was``
  says where the control used to be); when the control goes, delete it. It keeps its version.
- ``line`` is how the website's home page names the release in one line: two or three of the stops, in a few words
  each, that together say what is new.
- ``mark`` names the new buttons and switches that get an amber dot for the release's first month
  (``shared/new_controls.py``): what a reader can press, not a whole page or list.
- Web: put ``data-tour="<key>"`` on the control. Desktop: ``show`` names the tab and the window's
  widget. Each app's tests check that every stop has its control.
"""
from __future__ import annotations

from shared.whats_new_tour import NEXT_DESKTOP, NEXT_WEB, Gain, Look, MainItem, Stop

#: The two names are here for the next release's stops: after a bump nothing in the file uses them.
__all__ = ['DESKTOP', 'NEXT_DESKTOP', 'NEXT_WEB', 'WEB']

#: The page the website's Browse stops open: a whole one of a Judeo-Arabic Yosippon of 52 pages (Add.1246), one of
#: the Start page's examples. The first pages are scraps.
_BROWSE = '/browse?sys_id=990001394270205171&page=8'
#: One that MiDRASH-Dicta covers and no scholarly edition does, so it opens on that text: a woman's appeal to
#: the community (T-S 18J3.2). A letter or a legal document, never the Bible or another familiar text, where
#: a guess of the model's shows at once. At a release, look that its version of the texts still has it.
_READING = '/browse?sys_id=990051252020205171'
#: A page with holes whose photograph was measured and whose lines are known (T-S 8J6.20).
_MEASURE = '/browse?sys_id=990051225380205171'
#: A page with a hole that anyone who knows the prayer can fill (T-S NS 121.32): in the ninth line, of the Amida, a
#: word is lost between האל and הגבור, and the tool says that it fits, and that two words would not. Its words
#: have places. The desktop's is the same (desktop/tour_examples.py).
_GAP = '/browse?sys_id=990051482210205171'
#: The right part of a sheet torn from corner to corner (T-S NS 224.13), whose left part is known (T-S NS 224.14):
#: visual similarity finds it, their lines are spaced alike, and run on from one to the other. Both were measured.
_TORN = '/joins-lab?sys_id=990051593790205171'
#: The two parts in the Puzzle (web/puzzle_add_link.py::EXAMPLE).
_TWO_PIECES = '/puzzle?example=1'
#: A search with results: the marriage formula.
_SEARCH = '/search?q=%D7%9B%D7%93%D7%AA%20%D7%9E%D7%A9%D7%94%20%D7%95%D7%99%D7%A9%D7%A8%D7%90%D7%9C&mode=exact'

#: What was improved in the texts, each with its number (counted in this copy's data) and examples. An example shows
#: while the data has its page (``uid``), so one that waits for data comes with it. At a release, open each.
_GAINS = (
    Gain('midrash-dicta', ('{count} improved transcriptions', '{count} תעתיקים משופרים'),
         ('MiDRASH\'s transcriptions improved by AI, as the version MiDRASH-Dicta.',
          'תעתיקי MiDRASH לאחר שיפור בבינה מלאכותית, בגרסה MiDRASH-Dicta.'),
         (Look('letter', ('T-S 18J3.2', 'T-S 18J3.2'), ('', ''), sys_id='990051252020205171',
               uid='IE169697491_P000001_FL169697493'),
          Look('letter-search', ('Search: באללה ובכם אנא מרה', 'חיפוש: באללה ובכם אנא מרה'),
               ('Four words of a woman\'s appeal to the community, T-S 18J3.2. They are found only in MiDRASH-Dicta.',
                'ארבע מילים מפנייה של אישה לקהילה, T-S 18J3.2. הן נמצאות רק ב־MiDRASH-Dicta.'),
               words='באללה ובכם אנא מרה', uid='IE169697491_P000001_FL169697493'))),
    Gain('new-pages', ('{count} pages that had no transcription', '{count} עמודים שלא היה להם תעתיק'),
         ('Read from the photograph by AI (Gemini 3.8 Flash), with an automatic reading by Kraken as an aid. The '
          'transcription is named Dicta.',
          'נקראו מן התצלום על ידי בינה מלאכותית (Gemini 3.8 Flash), בעזרת תעתיק אוטומטי של Kraken. שם התעתיק הוא Dicta.'),
         (Look('commentary', ('EVR ARAB I 4160', 'EVR ARAB I 4160'),
               ('A page of David ben Boaz\'s commentary on the Torah that had no transcription.',
                'עמוד מפירוש התורה של דוד בן בעז, שלא היה לו תעתיק.'),
               sys_id='990000854620205171', page=327, volume='IE47024311', uid='IE47024311_P000327_FL47024773'),
          Look('commentary-search', ('Search: אראד סל אבאך', 'חיפוש: אראד סל אבאך'),
               ('"Ask your father", as David ben Boaz explains it. Among the results are two pages of EVR ARAB I 4160 '
                'that had no transcription.',
                '"שאל אביך" בפירושו של דוד בן בעז. בין התוצאות: שני עמודים של EVR ARAB I 4160 שלא היה להם תעתיק.'),
               words='אראד סל אבאך', uid='IE47024311_P000327_FL47024773'))),
    Gain('other-manuscripts', ('{count} pages with a passage of another manuscript taken out',
                               '{count} עמודים שהוסר מהם קטע של כתב יד אחר'),
         ('[…] marks its place in the automatic transcription, and the text as MiDRASH published it is still in the '
          'list of versions.',
          'במקומו מופיע […] בתעתיק האוטומטי, והטקסט כפי ש־MiDRASH פרסם אותו נשאר ברשימת הגרסאות.'),
         (Look('commentary-on-the-rif', ('Katz, Ms. Genizah 110', 'Katz, Ms. Genizah 110'),
               ('A commentary on the Rif, in Judaeo-Arabic. […] marks the place of a passage that belongs to another '
                'manuscript; the text as MiDRASH published it is still in the list of versions.',
                'פירוש להלכות הרי"ף בערבית־יהודית. […] מופיע במקום קטע טקסט השייך לכתב יד אחר; הטקסט כפי ש־MiDRASH פרסם '
                'אותו נשאר ברשימת הגרסאות.'),
               sys_id='990001934590205171', page=4, volume='IE159958587', uid='IE159958587_P000004_FL159958595'),)),
    Gain('pgp', ('{count} documents of the Princeton Geniza Project', '{count} מסמכים של פרויקט הגניזה של פרינסטון'),
         ('281 of them are new and 1,679 were revised. 59 more have a scholarly transcription, and 39 more a translation.',
          '281 מהם חדשים ו־1,679 עודכנו. ל־59 מסמכים נוספים יש תעתיק מדעי, ול־39 תרגום.'),
         (Look('cookbook', ('T-S NS 90.24', 'T-S NS 90.24'),
               ('A leaf of a Judaeo-Arabic cookbook, with five recipes. Its scholarly transcription is new.',
                'דף מספר בישול בערבית־יהודית, ובו חמישה מתכונים. התעתיק המדעי שלו חדש.'),
               sys_id='990051451950205171'),), least=37310),
    Gain('word-places', ('{count} pages whose words are marked on the image',
                         '{count} עמודים שהמילים בהם מסומנות בתמונה'),
         ('So a doubtful word can be checked against the photograph.',
          'כך אפשר לבדוק מילה מסופקת מול התצלום.'), stop='word-places'),
    Gain('printed-books', ('{count} records with a printed book taken out', '{count} רשומות שהוסר מהן ספר מודפס'),
         ('Pages of modern printed books that were attached to these manuscripts no longer come up in a search or in '
          'Browse. Among them: Sholem Aleichem\'s "Tevye the Dairyman", Peretz Smolenskin\'s "A Donkey\'s Burial", '
          'letters of Eliezer Ben-Yehuda, a Yiddish novel about Spinoza, and the New Testament in Yiddish.',
          'דפים של ספרים מודפסים מן העת החדשה, שצורפו לכתבי היד האלה, אינם מופיעים עוד בחיפוש ובעיון. ביניהם: "טוביה '
          'החולב" של שלום עליכם, "קבורת חמור" של פרץ סמולנסקין, מכתבי אליעזר בן־יהודה, רומן ביידיש על שפינוזה והברית '
          'החדשה ביידיש.')),
)

#: The release's main item. The figures are of one version of MiDRASH-Dicta: at a release, those of the version it
#: brings. The line was compared with its photograph.
_NEW_TRANSCRIPTIONS = MainItem(
    more=('A search reads both versions, and MiDRASH-v0.8 stays beside the new version.',
          'החיפוש עובר על שתי הגרסאות, ו־MiDRASH-v0.8 נשארת לצד הגרסה החדשה.'),
    figures=(
        (('64 of 100 words', '64 מכל 100 מילים'),
         ('are read correctly, against 52 in MiDRASH-v0.8.', 'נקראו נכון, לעומת 52 ב־MiDRASH-v0.8.')),
        (('56 of 100 searches', '56 מכל 100 חיפושים'),
         ('for three words in a row find their page, against 37 in MiDRASH-v0.8.',
          'של שלוש מילים רצופות מוצאים את העמוד, לעומת 37 ב־MiDRASH-v0.8.')),
        (('91 of 100 pages', '91 מכל 100 עמודים'),
         ('have more words right than before.', 'עם יותר מילים נכונות מקודם.')),
    ),
    example=('A line before and after', 'שורה לפני השיפור ואחריו'),
    lines=(('MiDRASH-v0.8', 'אלמסתגאר [באלכה אבכם] אנא [מדה] שאבה'),
           ('MiDRASH-Dicta', 'אלמסתגאר [באללה ובכם] אנא [מרה] שאבה')),
    meaning=('From a woman\'s appeal to the community, T-S 18J3.2: "I seek help from God and from you; I am a young '
             'woman."',
             'מפנייה של אישה לקהילה, T-S 18J3.2: "אני מבקשת עזרה מאלוהים ומכם; אישה צעירה אני".'),
    notes=(
        (('How it was measured', 'איך זה נמדד'),
         ('On 6,500 pages, of 4,700 manuscripts, that also have a scholarly transcription, compared word by word. '
          'Other pages may be harder to read.',
          'על 6,500 עמודים, מ־4,700 כתבי יד, שיש להם גם תעתיק מדעי, בהשוואה מילה במילה. ייתכן שעמודים אחרים קשים '
          'יותר לקריאה.')),
        (('Check it against the image', 'כדאי לבדוק מול התמונה'),
         ('The improvement was made by a large language model (LLM). In a familiar text, such as verses of the Bible, '
          'the AI may write the known words and not what is on the page.',
          'השיפור נעשה על ידי מודל שפה גדול (LLM). בטקסט מוכר, כגון בפסוקי מקרא, הבינה המלאכותית עלולה לכתוב את הנוסח '
          'הידוע ולא את מה שכתוב בדף.')),
    ),
    gained=('What was improved in the texts', 'מה השתפר בטקסטים'), gains=_GAINS)

WEB = (
    # --- the coming release
    Stop('improved-transcriptions', '13.0.0', 'browse', _READING,
         ('Improved automatic transcriptions', 'תעתיקים אוטומטיים משופרים'),
         ('MiDRASH\'s transcriptions, improved by AI (Gemini 3.8 Flash), are being added gradually as another version, '
          'MiDRASH-Dicta; this release adds 541,000.',
          'תעתיקי MiDRASH עברו שיפור על ידי בינה מלאכותית (Gemini 3.8 Flash) והם נוספים, כגרסה נוספת בשם MiDRASH-Dicta, '
          'בהדרגה; בגרסה זו נוספו 541,000 תעתיקים חדשים.'),
         needs='readings', state='page', main=_NEW_TRANSCRIPTIONS,
         line=('improved automatic transcriptions', 'תעתיקים אוטומטיים משופרים')),
    Stop('new-results', '13.0.0', 'search', _SEARCH,
         ('Only the new results', 'רק התוצאות החדשות'),
         ('Click Matched in / What\'s new to show what was found only in the new transcriptions. Useful for running '
          'past searches again.',
          'בלחיצה על "מקורות ההתאמה / מה חדש", ניתן להציג את מה שנמצא רק בתעתיקים החדשים. שימושי להרצה מחדש של '
          'חיפושים שנעשו בעבר.'),
         needs='readings', state='results', mark=('new-results',)),
    Stop('word-places', '13.0.0', 'browse', _BROWSE,
         ('A word\'s place on the image', 'מקום המילה בתמונה'),
         ('Point at a word or tap it to mark it on the image, or the reverse; a button above the text turns this off. '
          'On some images so far.',
          'הצביעו על מילה בטקסט, או הקישו עליה, והיא תסומן בתמונה, ולהפך; הכפתור שמעל הטקסט מכבה זאת. קיים בחלק '
          'מהתמונות, ונוסף בהדרגה.'),
         needs='word_positions', state='page', mark=('word-places',),
         line=('words marked on the image', 'סימון מילה מול תמונה')),
    Stop('reading-differences', '13.0.0', 'browse', _READING,
         ('Where the readings differ', 'הבדלים בין התעתיקים'),
         ('A word that no other automatic transcription of the page has is underlined; press it to see it in the '
          'photograph and in each.',
          'מילה שאינה באף אחד מהתעתיקים האוטומטיים האחרים של העמוד מסומנת בקו; לחיצה עליה מציגה אותה בתצלום ובכל '
          'אחד מהם.'),
         needs='reading_differences', state='page', mark=('reading-differences',)),
    Stop('joins-three-ways', '13.0.0', 'joins', '/joins-lab?sys_id=990051536030205171',
         ('Three ways to find a missing piece', 'שלוש דרכים למצוא את החלק החסר'),
         ('Beside the fragment you chose: Visual similarity, Fill in the missing words, and Search the texts.',
          'ליד הקטע שבחרתם: דמיון חזותי, השלמת המילים החסרות וחיפוש בטקסטים.')),
    Stop('measure', '13.0.0', 'browse', _MEASURE,
         ('Measure on the image', 'מדידה בתמונה'),
         ('The ruler among the image\'s tools measures in centimetres; press a line for its length and letter '
          'height. On some images so far.',
          'הסרגל שבין כלי התמונה מודד בסנטימטרים; לחיצה על שורה מראה את אורכה ואת גובה האותיות. קיים בחלק מהתמונות.'),
         needs='image_scale', state='page', mark=('measure',),
         line=('tools to measure images and fill gaps', 'כלים למדידת תמונות ולהשלמת פערים')),
    Stop('gap', '13.0.0', 'browse', _GAP,
         ('What fits in a gap', 'מה נכנס בפער'),
         ('Among the image\'s tools: drag across a hole to see about how many letters it lost, and try words in it. '
          'Example: האל\u00a0...\u00a0הגבור.',
          'בין כלי התמונה: גררו על פני קרע או קטע לא קריא כדי לראות כמה אותיות חסרות בערך, ונסו בו מילים. דוגמה: '
          'האל\u00a0...\u00a0הגבור.'),
         needs='gap_tool', state='page', mark=('gap',)),
    Stop('identification-list', '13.0.0', 'identification', '/catalog-browse?library=JTS',
         ('See and select manuscripts in a list', 'תמונות וסימון ברשימת כתבי היד'),
         ('See the list as images and text, images or a table, and select manuscripts to open together, add to a list '
          'or export.',
          'הציגו את הרשימה כתמונה וטקסט, כתמונות או כטבלה, וסמנו כתבי יד כדי לפתוח יחד, להוסיף לרשימה או לייצא.'),
         mark=('identification-list',)),
    Stop('joins-measures', '13.0.0', 'joins', _TORN,
         ('Compare by measurements', 'השוואה לפי מידות'),
         ('Each result says if its lines are spaced like yours; Compare shows both at one scale and extends the lines. '
          'Example: T-S NS 224.14.',
          'ליד כל תוצאה כתוב אם מרווח השורות דומה לשלכם; ההשוואה מציגה את שניהם באותו קנה מידה ומאריכה את השורות. '
          'דוגמה: T-S NS 224.14.'),
         needs='image_scale', mark=('compare-lines',)),
    Stop('puzzle-true-size', '13.0.0', 'puzzle', _TWO_PIECES,
         ('Fragments at their true size', 'קטעים בגודלם האמיתי'),
         ('Measured fragments come in at one scale: drag the two pieces of this sheet together, and Extend the lines '
          'shows which meet.',
          'קטעים שנמדדו נכנסים באותו קנה מידה: גררו את שני חלקי הדף זה אל זה, והארכת השורות תראה אילו שורות נפגשות.'),
         needs='puzzle_scale', mark=('puzzle-true-size', 'puzzle-lines')),
    Stop('community-page', '13.0.0', 'community', '/discoveries',
         ('Community questions and findings', 'שאלות ותגליות של הקהילה'),
         ('Ask the community a question or share a finding from the top of the page, and see below what others found '
          'and asked.',
          'בראש הדף שואלים את הקהילה שאלה או משתפים תגלית, ומתחת רואים מה אחרים מצאו ושאלו.')),
    Stop('result-badges', '13.0.0', 'search', _SEARCH,
         ('Filters on each search result', 'סינון מתוך תוצאת חיפוש'),
         ('Click a badge on a result, such as its library or domain, to show only results like it or hide them.',
          'לחצו על תגית של תוצאה, כגון הספרייה או התחום, כדי להציג רק תוצאות כאלה או להסתיר אותן.'),
         state='results'),
    Stop('ai-chatgpt', '13.0.0', 'ai', '/ai',
         ('GenizahSearch in ChatGPT', 'GenizahSearch ב־ChatGPT'),
         ('On the AI tools page: add GenizahSearch to ChatGPT and ask about the manuscripts in your own words.',
          'בדף כלי AI: הוסיפו את GenizahSearch ל־ChatGPT ושאלו על כתבי היד במילים שלכם.'),
         needs='ai_chatgpt'),
    Stop('ai-claude', '13.0.0', 'ai', '/ai',
         ('GenizahSearch in Claude', 'GenizahSearch ב־Claude'),
         ('On the AI tools page: add GenizahSearch to Claude and ask about the manuscripts in your own words.',
          'בדף כלי AI: הוסיפו את GenizahSearch ל־Claude ושאלו על כתבי היד במילים שלכם.'),
         needs='ai_claude'),
    # --- still there from earlier releases, newest first
    Stop('video-tour', '12.2.0', 'start', '/start',
         ('The video tour', 'סיור מודרך בווידאו'),
         ('On the Start page: a 25-minute video in eight chapters, in Hebrew, with Hebrew and English subtitles.',
          'בדף "התחילו כאן": סרטון של 25 דקות בעברית, בשמונה פרקים, עם כתוביות בעברית ובאנגלית.')),
    Stop('passage-length', '11.6.0', 'parallels', '/parallels',
         ('Parallels of very short passages', 'מקבילות של קטעים קצרים מאוד'),
         ('In Passage length, Also very short passages finds short quotations and damaged parallels too.',
          'ב"אורך הקטע", האפשרות "גם קטעים קצרים מאוד" מוצאת גם ציטוטים קצרים ומקבילות פגומות.'),
         needs='passage'),
    Stop('texts-to-search', '11.5.0', 'search', '/search',
         ('Scholarly texts and translations', 'תעתיקים מדעיים ותרגומים'),
         ('Under Transcriptions, choose which texts to search: scholarly, automatic, translations or all of them.',
          'ב"תעתיקים" בוחרים באילו טקסטים לחפש: מדעיים, אוטומטיים, תרגומים או הכל.'),
         needs='editions'),
    Stop('shelf-picker', '11.0.0', 'browse', _BROWSE,
         ('Pick from the shelf', 'בחירה מהמדף'),
         ('The shelf button at the top of the page shows each library\'s collections, volumes and shelfmarks.',
          'כפתור המדף שבראש העמוד מציג את האוספים, הכרכים ומספרי המדף של כל ספרייה.'),
         needs='shelf'),
    Stop('catalogue-search', '10.1.0', 'search', '/search',
         ('Search the catalogue', 'חיפוש בקטלוג'),
         ('Catalog, in the list of search modes, searches what the catalogues say about each shelfmark.',
          '"קטלוג", ברשימת מצבי החיפוש, מחפש במה שכתוב בקטלוגים על כל מספר מדף.'),
         needs='catalogue'),
    Stop('dictionaries', '10.0.0', 'browse', _BROWSE,
         ('Judeo-Arabic dictionaries', 'מילונים לערבית־יהודית'),
         ('Press the עع button above the text, then click a word to see it in the dictionaries.',
          'לחצו על כפתור עع שמעל הטקסט, ואז על מילה, כדי לראות אותה במילונים.'),
         needs='dictionaries', state='page'),
    Stop('hebrew-keyboard', '10.0.0', 'search', '/search',
         ('Hebrew keyboard', 'מקלדת עברית'),
         ('The keyboard button in the search box opens Hebrew letters to click.',
          'כפתור המקלדת שבתיבת החיפוש פותח אותיות עבריות ללחיצה.')),
    Stop('goto-box', '9.14.0', 'everywhere', '/help',
         ('A search box on every page', 'תיבת חיפוש בראש כל עמוד'),
         ('In the box at the top of every page (on a phone, the magnifying glass opens it), type words or a shelfmark.',
          'בתיבה שבראש כל עמוד (בטלפון היא נפתחת מהזכוכית המגדלת) הקלידו מילים לחיפוש או מספר מדף.')),
    Stop('shortcuts', '9.14.0', 'everywhere', '/help',
         ('Keyboard shortcuts', 'קיצורי מקלדת'),
         ('Press "?" on any page, or Keyboard shortcuts in the side menu, to see them all.',
          'הקישו "?" בכל עמוד, או לחצו על "קיצורי מקלדת" בתפריט הצד, כדי לראות את כולם.')),
    Stop('manuscript-features', '9.13.0', 'identification', '/catalog-browse?library=JTS',
         ('Manuscript features', 'מאפייני כתב היד'),
         ('Manuscript features, among the page\'s filters, narrows by script, date, size, material and more.',
          '"מאפייני כתב היד", בין המסננים שבדף, מסנן לפי כתב, תקופה, גודל, חומר ועוד.')),
    Stop('letter-level', '9.0.0', 'parallels', '/parallels',
         ('Letter-level search', 'חיפוש ברמת האות'),
         ('Letter-level search compares runs of letters: faster, with fewer irrelevant results.',
          '"חיפוש ברמת האות" משווה רצפי אותיות: מהיר יותר, ועם פחות תוצאות לא רלוונטיות.'),
         needs='passage'),
    Stop('computed-identifications', '9.0.0', 'computed', '/computed-identifications',
         ('Computed Identifications', 'זיהויים מחושבים'),
         ('This page lists fragments that a computer algorithm matched to known works, as suggestions only.',
          'הדף מציג קטעים שאלגוריתם ממוחשב התאים לחיבורים ידועים, כהצעות בלבד.'),
         needs='discovery'),
)

DESKTOP = (
    # --- the coming release, the tour's own first
    Stop('improved-transcriptions', '13.0.0', 'browse', 'browse:browse_version_combo',
         ('Improved automatic transcriptions', 'תעתיקים אוטומטיים משופרים'),
         ('MiDRASH\'s transcriptions, improved by AI (Gemini 3.8 Flash), are being added gradually as another version, '
          'MiDRASH-Dicta; this release adds 541,000.',
          'תעתיקי MiDRASH עברו שיפור על ידי בינה מלאכותית (Gemini 3.8 Flash) והם נוספים, כגרסה נוספת בשם MiDRASH-Dicta, '
          'בהדרגה; בגרסה זו נוספו 541,000 תעתיקים חדשים.'),
         needs='readings', state='page', main=_NEW_TRANSCRIPTIONS),
    Stop('new-results', '13.0.0', 'search', 'search:matched_in_combo',
         ('Only the new results', 'רק התוצאות החדשות'),
         ('Click Matched in / What\'s new to show what was found only in the new transcriptions. Useful for running '
          'past searches again.',
          'בלחיצה על "מקורות ההתאמה / מה חדש", ניתן להציג את מה שנמצא רק בתעתיקים החדשים. שימושי להרצה מחדש של '
          'חיפושים שנעשו בעבר.'),
         needs='readings', state='results', mark=('matched_in_combo',)),
    Stop('word-places', '13.0.0', 'browse', 'browse:btn_b_word_places',
         ('A word\'s place on the image', 'מקום המילה בתמונה'),
         ('Point at a word to mark it on the image, or the reverse; Words on image turns this off. On some '
          'images so far.',
          'הצביעו על מילה בטקסט והיא תסומן בתמונה, ולהפך; הכפתור "מילים בתמונה" מכבה זאת. קיים בחלק מהתמונות, ונוסף '
          'בהדרגה.'),
         needs='word_positions', state='page', mark=('btn_b_word_places',)),
    Stop('reading-differences', '13.0.0', 'browse', 'browse:btn_b_reading_differences',
         ('Where the readings differ', 'הבדלים בין התעתיקים'),
         ('A word that no other automatic transcription of the page has is underlined; press it to see it in the '
          'photograph and in each.',
          'מילה שאינה באף אחד מהתעתיקים האוטומטיים האחרים של העמוד מסומנת בקו; לחיצה עליה מציגה אותה בתצלום ובכל '
          'אחד מהם.'),
         needs='reading_differences', state='page', mark=('btn_b_reading_differences',)),
    Stop('measure', '13.0.0', 'browse', 'browse:btn_b_measure',
         ('Measure on the image', 'מדידה בתמונה'),
         ('The ruler among the image\'s tools measures in centimetres; press a line for its length and letter '
          'height. On some images so far.',
          'הסרגל שבין כלי התמונה מודד בסנטימטרים; לחיצה על שורה מראה את אורכה ואת גובה האותיות. קיים בחלק מהתמונות.'),
         needs='image_scale', state='page', mark=('btn_b_measure',)),
    Stop('gap', '13.0.0', 'browse', 'browse:btn_b_gap',
         ('What fits in a gap', 'מה נכנס בפער'),
         ('Among the image\'s tools: drag across a hole to see about how many letters it lost, and try words in it. '
          'Example: האל\u00a0...\u00a0הגבור.',
          'בין כלי התמונה: גררו על פני קרע או קטע לא קריא כדי לראות כמה אותיות חסרות בערך, ונסו בו מילים. דוגמה: '
          'האל\u00a0...\u00a0הגבור.'),
         needs='gap_tool', state='page', mark=('btn_b_gap',)),
    Stop('joins-three-ways', '13.0.0', 'joins', 'window:corner_joins_btn',
         ('Three ways to find a missing piece', 'שלוש דרכים למצוא את החלק החסר'),
         ('In the Joins Lab, beside the fragment you chose: Visual similarity, Fill in the missing words, and Search '
          'the texts.',
          'במעבדת הצירופים, ליד הקטע שבחרתם: דמיון חזותי, השלמת המילים החסרות וחיפוש בטקסטים.')),
    Stop('identification-list', '13.0.0', 'identification', 'catalog:_catalog_views',
         ('See and select manuscripts in a list', 'תמונות וסימון ברשימת כתבי היד'),
         ('See the list as images and text, images or a table, and select manuscripts to open together, add to a list '
          'or export.',
          'הציגו את הרשימה כתמונה וטקסט, כתמונות או כטבלה, וסמנו כתבי יד כדי לפתוח יחד, להוסיף לרשימה או לייצא.'),
         state='list', mark=('_catalog_views',)),
    Stop('joins-measures', '13.0.0', 'joins', 'window:corner_joins_btn',
         ('Compare by measurements', 'השוואה לפי מידות'),
         ('In the Joins Lab, each result says if its lines are spaced like yours, and Compare shows both at one scale.',
          'במעבדת הצירופים כתוב ליד כל תוצאה אם מרווח השורות דומה לשלכם, וההשוואה מציגה את שניהם באותו קנה מידה.'),
         needs='image_scale', mark=('btn_compare_lines',)),
    Stop('puzzle-true-size', '13.0.0', 'puzzle', 'window:corner_puzzle_btn',
         ('Fragments at their true size', 'קטעים בגודלם האמיתי'),
         ('In the Fragment Puzzle, measured fragments come in at one scale, and Extend the lines shows which lines meet.',
          'ב"פאזל קטעים", קטעים שנמדדו נכנסים באותו קנה מידה, והארכת השורות מראה אילו שורות נפגשות.'),
         needs='image_scale', mark=('btn_same_scale', 'btn_extend_lines')),
    Stop('community-page', '13.0.0', 'community', 'community:community_sharing',
         ('Community questions and findings', 'שאלות ותגליות של הקהילה'),
         ('Ask the community a question or share a finding from the top of the tab, and see below what others found '
          'and asked.',
          'בראש הלשונית שואלים את הקהילה שאלה או משתפים תגלית, ומתחת רואים מה אחרים מצאו ושאלו.')),
    Stop('browse-all-pages', '13.0.0', 'browse', 'browse:btn_b_all',
         ('All pages, with their images', 'כל העמודים, עם התמונות'),
         ('All pages, above the text, puts each page\'s image beside its text, and the two scroll together.',
          '"כל העמודים", מעל הטקסט, מציג כל תמונה ליד הטקסט שלה, ושני הצדדים נגללים יחד.'),
         state='page', mark=('btn_b_all',)),
    Stop('icons', '13.0.0', 'everywhere', 'window:corner_settings_btn',
         ('New icons, as on the website', 'סמלים חדשים, כמו באתר'),
         ('The buttons have new icons. To go back to the earlier coloured ones, choose Classic in Settings, Display, '
          'Icons.',
          'לכפתורים יש סמלים חדשים. כדי לחזור לסמלים הצבעוניים הקודמים, בחרו "קלאסי" בהגדרות, בלשונית "תצוגה", '
          'תחת "סמלים".')),
    Stop('reading-desk', '13.0.0', 'browse', 'browse:btn_b_desk',
         ('Reading Desk in one press', 'שולחן עיון בלחיצה אחת'),
         ('To read several shelfmarks together, press Reading Desk, beside All pages. It opens with this manuscript, '
          'and you can add others.',
          'כדי לעיין בכמה מספרי מדף ביחד, לחצו על הכפתור "שולחן עיון", ליד "כל העמודים". הוא נפתח עם כתב היד המוצג, '
          'וניתן אליו להוסיף.'),
         state='page'),
    Stop('identification-start', '13.0.0', 'identification', 'catalog:_catalog_start',
         ('A start page for Browse by Identification', 'דף פתיחה לעיון לפי זיהוי'),
         ('The tab opens with subjects to choose from, each with a picture; works and authors are in the column '
          'beside them.',
          'הלשונית נפתחת בבחירה של תחומים, עם תמונה לכל תחום; החיבורים והמחברים נמצאים בעמודה שלידם.')),
    Stop('browse-recent', '13.0.0', 'browse', 'browse:browse_empty',
         ('Recent manuscripts on Browse', 'כתבי היד האחרונים בלשונית העיון'),
         ('With nothing open, Browse shows the manuscripts you viewed last and ways to start without a shelfmark.',
          'כשלא פתוח כתב יד, הלשונית מציגה את כתבי היד שנצפו לאחרונה, ודרכים להתחיל בלי מספר מדף.')),
    Stop('visual-similarity', '13.0.0', 'browse', 'browse:btn_b_lookalikes',
         ('Visual similarity', 'דמיון חזותי'),
         ('Visual Similarity, beside the fragment, shows how many others a computer algorithm finds similar, and '
          'opens them in the Joins Lab. It covers only about half of the Genizah.',
          'הכפתור "דמיון חזותי" שליד קטע הגניזה מראה כמה קטעים דומים לו לפי אלגוריתם הדמיון החזותי, ופותח אותם '
          'במעבדת הצירופים. זהו אלגוריתם ממוחשב שחל על כחצי מהגניזה בלבד.'),
         needs='lookalikes', state='page', mark=('btn_b_lookalikes',)),
    # --- still there from earlier releases, newest first
    Stop('manage-data', '12.0.0', 'everywhere', 'window:corner_settings_btn',
         ('Manage data', 'ניהול נתונים'),
         ('In Settings, Data, Manage data shows what is installed and what can be updated.',
          'בהגדרות, בלשונית "נתונים", "ניהול נתונים" מציג מה מותקן ומה אפשר לעדכן.')),
    Stop('texts-to-search', '11.5.0', 'search', 'search:sources_combo',
         ('Scholarly transcriptions', 'תעתיקים מדעיים'),
         ('Under Transcriptions, choose which texts to search: scholarly, automatic or all of them.',
          'ב"תעתיקים" בוחרים באילו טקסטים לחפש: מדעיים, אוטומטיים או הכל.')),
    Stop('shelf-picker', '11.0.0', 'browse', 'browse:btn_browse_shelf',
         ('Pick from the shelf', 'בחירה מהמדף'),
         ('Beside the Go to box, or Ctrl+W anywhere: a library\'s collections, volumes and shelfmarks.',
          'ליד תיבת המעבר, או Ctrl+W בכל מקום: האוספים, הכרכים ומספרי המדף של כל ספרייה.'),
         needs='shelf'),
    Stop('catalogue-search', '10.1.0', 'search', 'search:mode_combo',
         ('Search the catalogue', 'חיפוש בקטלוג'),
         ('Catalog, in the list of search modes, searches what the catalogues say about each shelfmark.',
          '"קטלוג", ברשימת מצבי החיפוש, מחפש במה שכתוב בקטלוגים על כל מספר מדף.'),
         needs='catalogue'),
    Stop('manuscript-features', '9.13.0', 'search', 'search:btn_pre_search_filters',
         ('Search by manuscript features', 'חיפוש לפי מאפייני כתב היד'),
         ('Focus Search limits a search to manuscripts by script, date, size, material and more.',
          '"מקד חיפוש" מגביל את החיפוש לכתבי יד לפי כתב, תקופה, גודל, חומר ועוד.')),
    Stop('shortcuts', '9.12.0', 'everywhere', 'window:corner_shortcuts_btn',
         ('Keyboard shortcuts', 'קיצורי מקלדת'),
         ('The keyboard button, or Ctrl+/, lists the program\'s shortcuts.',
          'לחצן ה"מקלדת", או Ctrl+/\u200e, מציג את כל קיצורי המקלדת של התוכנה.')),
    Stop('go-to', '9.10.0', 'everywhere', 'window:corner_go_to_box',
         ('Go to, from anywhere', 'מעבר אל, מכל מקום'),
         ('Type a shelfmark or words to search in the box beside the tabs, or press Ctrl+G.',
          'הקלידו מספר מדף או מילים לחיפוש בתיבה שליד הלשוניות, או הקישו Ctrl+G.'),
         was=('in the menu, or Ctrl+G', 'בתפריט, או Ctrl+G')),
    Stop('saved-searches', '9.10.0', 'search', 'search:query_input',
         ('Keep a search', 'שמירת חיפוש'),
         ('The arrow at the end of the search box lists recent searches; ☆ keeps one at the top.',
          'החץ שבקצה תיבת החיפוש מציג חיפושים אחרונים; ☆ משאיר חיפוש בראש הרשימה.')),
    Stop('filter-texts', '9.7.0', 'parallels', 'composition:btn_comp_filter_texts',
         ('Texts that must appear, or must not', 'טקסטים שצריכים להופיע, או לא להופיע'),
         ('In Filter texts, name other texts that must, or must not, appear on the same image or near it.',
          'ב"סנן טקסטים" מציינים טקסטים נוספים שצריכים להופיע, או לא להופיע, באותה תמונה או בסמוך לה.')),
    Stop('witnesses', '9.1.0', 'parallels', 'composition:btn_comp_witnesses',
         ('Search with several witnesses', 'חיפוש עם כמה עדים'),
         ('With Letter-level search, add copies of the same work in Witnesses; the results are merged.',
          'ב"חיפוש ברמת האות", מוסיפים ב"עדים" נוסחים של אותו חיבור, והתוצאות מוצגות יחד.'),
         needs='passage'),
    Stop('letter-level', '9.0.0', 'parallels', 'composition:comp_method_combo',
         ('Letter-level search', 'חיפוש ברמת האות'),
         ('Under Search method, Letter-level search compares runs of letters: faster, with fewer irrelevant results.',
          'ב"שיטת חיפוש", "חיפוש ברמת האות" משווה רצפי אותיות: מהיר יותר, ועם פחות תוצאות לא רלוונטיות.'),
         needs='passage'),
)
