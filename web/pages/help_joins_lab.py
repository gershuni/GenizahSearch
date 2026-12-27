# -*- coding: utf-8 -*-
"""The Help Center's Joins Lab section, in English and in Hebrew: (heading, Markdown) pairs, the first
without a heading (``joins_lab_help``). Drawn by web/pages/help.py.

A name in bold is what the page itself says on that button, card or box, so it changes with it
(tests/test_help_joins_lab.py)."""
from shared.image_scale import image_scale_enabled

JOINS_LAB_HELP = {
    'en': (
        ('', '''
The **Joins Lab** helps you find the other piece of a torn leaf, or more leaves of the same manuscript. You start from one fragment, and it stays beside you while you look for the rest.
'''),
        ('Choose your fragment', '''
Type a shelfmark, or pick one from the shelf, from your lists or from **Recently Viewed**. No fragment in mind? Try one of the torn fragments offered as examples.

You can also come from elsewhere on the site: in **Browse**, click **Joins** and then **Find Joins in the Joins Lab**. Search results and your lists have a button for it too.

Your fragment has three tabs: **Image**, **Text** and **Known joins**, the joins already recorded for it. **Change** lets you choose another fragment.
'''),
        ('Three ways to find the other piece', '''
**1. Visual similarity** shows fragments suggested by their images, the most similar first. The suggestions come from a computer algorithm that went over about half of the Genizah fragments. They should not be taken as complete: a fragment that is not suggested may still join yours.

**2. Fill in the missing words** is for when you can guess what was written at the tear: a verse, a prayer, a formula in a deed.

- Mark where the fragment is torn: left, right, top, bottom, or several of these.
- Write the missing words beside its lines. If a line breaks off after ברוך אתה יי אלהינו, write מלך העולם in the box on its left. In the desktop app, the lines are those of the version chosen under the image.
- Two words in each of three or four lines work best. They need not be beside exactly the right line.
- The closest fit comes first, and each result says how many of your places it has.
- If your fragment has the first or the last line of its page, say so beside that line: **This is the page's first line**, **This is the page's last line**. The words are then looked for only at about the same height on the page.
- **The other side of the leaf too** adds the lines of the leaf's other page.
- **Spelling may differ** finds other spellings as well. **Prefixes** and **Suffixes** find each word with a grammatical prefix or suffix too. **Gap between words** lets up to 3 other words stand between two words typed beside one line.

**3. Search the texts** looks for words you expect in the other piece.

- **Simple search** is one box, as on the Search page. **Place on the page** can keep it to the first or the last lines of a page.
- **Line by line** looks for several lines that stand near each other. For each line, choose whether the words start it, end it or stand anywhere in it, and how far it is from the line before. A sentence under the form says what will be found.
- With **The other side of the leaf too** you describe the leaf's other page as well. **Narrow** keeps only pages whose other side fits too. **Widen** adds pages found by their other side alone.

> **Tip: the start and the end of a line.** Write `|` before a word that starts a line, or after a word that ends one. Hebrew runs from right to left, so when the left side of your fragment is missing, the other piece's lines start at the tear. When the right side is missing, they end there. In **Fill in the missing words** the `|` is exact: only lines that start or end with those very words are found. Without it, words close to the tear are found too. A bracket is looked for as you typed it: `]word` finds only a word that the transcription has right after a gap, and a word without a bracket is found with one or without.
'''),
        ('Go through the results', '''
The first results appear while the search is still running. **Stop** ends it and keeps what was found. The form folds into one line; **Change the search** opens it again.

- **Compare** shows a result side by side with your fragment, with the words found marked. The arrow keys ← and → go to the previous or the next result, and with Shift to the previous or the next image of the result. Esc closes it.
- **Rotation**, under each image, turns it by any angle, so that the lines of the two fragments lie level with each other. With the slider chosen, the arrow keys turn it by half a degree.
- **Fits**, **Maybe** and **No** are your own marks. They stay from one search to the next.
- The small buttons open the fragment in Browse, let you work from it instead, record it as a join (you need to sign in, and everyone will see it), or open both in the Fragment Puzzle.
- **Only visual similarity suggestions** keeps the results that are also suggested by their images.
- **Library**, **Domain**, **Sort** and **More filters…** narrow the results and order them.
- Tick several results to mark them together, or to add them to a list or to the Puzzle.
'''),
        ('Save and share', '''
**Export** saves the results as an Excel or CSV file. **Copy link** makes a link to the same screen, with your marks if you choose to include them. Your fragment, search and marks are still there when you come back. **Start over** clears the search and keeps the fragment and your marks.
'''),
    ),
    'he': (
        ('', '''
**מעבדת הצירופים** עוזרת למצוא את החלק החסר של דף קרוע, או דפים נוספים מאותו כתב יד. מתחילים מקטע אחד, והוא נשאר לצידכם בזמן שאתם מחפשים את השאר.
'''),
        ('בחירת הקטע', '''
הקלידו מספר מדף, או בחרו קטע מהמדף, מהרשימות שלכם או מ**נצפו לאחרונה**. אין לכם קטע מסוים בראש? נסו אחד מהקטעים הקרועים שמוצעים לדוגמה.

אפשר להגיע גם ממקומות אחרים באתר: ב**עיון** לחצו על **צירופים** ואז על **איתור צירופים במעבדת הצירופים**. גם בתוצאות החיפוש וברשימות שלכם יש כפתור לכך.

לקטע שלכם יש שלוש לשוניות: **תמונה**, **טקסט** ו**צירופים ידועים**, כלומר הצירופים שכבר נרשמו לו. בלחיצה על **החלפה** בוחרים קטע אחר.
'''),
        ('שלוש דרכים למצוא את החלק החסר', '''
**1. דמיון חזותי** מציג קטעים שהוצעו לפי התמונות שלהם, הדומים ביותר תחילה. ההצעות מגיעות מאלגוריתם ממוחשב שעבר על כמחצית מקטעי הגניזה. אין לראות אותן כמקיפות: גם קטע שלא הוצע עשוי להצטרף לקטע שלכם.

**2. השלמת המילים החסרות** מתאימה כשאפשר לנחש מה היה כתוב במקום הקרע: פסוק, תפילה או נוסח של שטר.

- סמנו איפה הקטע קרוע: צד שמאל, צד ימין, למעלה, למטה, או כמה מהם יחד.
- כתבו את המילים החסרות ליד השורות. אם שורה נקטעת אחרי ברוך אתה יי אלהינו, כתבו מלך העולם בתיבה שמשמאלה. בתוכנה, אלה השורות של הגרסה שנבחרה מתחת לתמונה.
- הכי טוב לכתוב שתי מילים בכל אחת משלוש או ארבע שורות. הן לא חייבות להיות בדיוק ליד השורה הנכונה.
- ההתאמה הקרובה ביותר מופיעה ראשונה, ובכל תוצאה כתוב כמה מהמקומות שמילאתם נמצאו בה.
- אם השורה הראשונה או האחרונה של העמוד נמצאת בקטע שלכם, סמנו זאת ליד השורה: **זו השורה הראשונה בעמוד**, **זו השורה האחרונה בעמוד**. החיפוש יהיה רק באותו גובה בעמוד, פחות או יותר.
- **גם בצד השני של הדף** מוסיף את השורות של העמוד השני של הדף.
- **גם בכתיב אחר** מוצא גם כתיבים אחרים. **קידומות** ו**סיומות** מוצאות כל מילה גם עם קידומת או סיומת דקדוקית. **פער בין מילים** מאפשר עד 3 מילים אחרות בין שתי מילים שנכתבו ליד אותה שורה.

**3. חיפוש בטקסטים** מחפש מילים שאתם מצפים למצוא בחלק החסר.

- **חיפוש פשוט** הוא תיבה אחת, כמו בעמוד החיפוש. ב**מיקום בעמוד** אפשר להגביל אותו לשורות הראשונות או האחרונות של העמוד.
- **שורה אחר שורה** מחפש כמה שורות שנמצאות זו ליד זו. בכל שורה בחרו אם המילים בתחילתה, בסופה או בכל מקום בה, ומה המרחק שלה מהשורה הקודמת. משפט מתחת לטופס אומר מה יימצא.
- עם **גם בצד השני של הדף** מתארים גם את העמוד השני של הדף. **צמצום** משאיר רק עמודים שגם הצד השני שלהם מתאים. **הרחבה** מוסיפה עמודים שנמצאו לפי הצד השני בלבד.

> **טיפ: תחילת שורה וסוף שורה.** כתבו `|` לפני מילה שפותחת שורה, או אחרי מילה שסוגרת שורה. כשחסר הצד השמאלי של הקטע שלכם, השורות של החלק החסר מתחילות במקום הקרע. כשחסר הצד הימני, הן מסתיימות בו. ב**השלמת המילים החסרות** הסימן `|` מדויק: נמצאות רק שורות שנפתחות או נסגרות בדיוק במילים האלה. בלי הסימן נמצאות גם מילים שקרובות לקרע. סוגריים נכללים בחיפוש כפי שהוקלדו: `]מילה` מוצא רק מילה שבתעתיק היא באה מיד אחרי חסר, ומילה בלי סוגריים נמצאת גם עם סוגריים וגם בלעדיהם.
'''),
        ('מעבר על התוצאות', '''
התוצאות הראשונות מופיעות עוד בזמן החיפוש. **עצור** מפסיק את החיפוש ומשאיר את מה שנמצא. הטופס מתקפל לשורה אחת, ו**שינוי החיפוש** פותח אותו שוב.

- **השוואה** מציגה תוצאה זה לצד זה עם הקטע שלכם, והמילים שנמצאו מסומנות. מקשי החיצים ← ו־→ עוברים לתוצאה הבאה או הקודמת, ועם Shift לתמונה הבאה או הקודמת של התוצאה. Esc סוגר.
- **סיבוב**, מתחת לכל תמונה, מסובב אותה בכל זווית, כדי ליישר את השורות של שני הקטעים זו מול זו. כשהמחוון נבחר, מקשי החיצים מסובבים בחצי מעלה.
- **מתאים**, **אולי** ו**לא** הם הסימונים שלכם. הם נשמרים מחיפוש לחיפוש.
- הכפתורים הקטנים פותחים את הקטע בעיון, עוברים לעבוד ממנו, רושמים אותו כצירוף (נדרשת התחברות, והרישום גלוי לכולם), או פותחים את שני הקטעים בפאזל הקטעים.
- **רק הצעות דמיון חזותי** משאיר את התוצאות שהוצעו גם לפי התמונות.
- **ספרייה**, **תחום**, **מיון** ו**סינונים נוספים…** מצמצמים את התוצאות ומסדרים אותן.
- סמנו כמה תוצאות כדי לתת להן סימון אחד יחד, או כדי להוסיף אותן לרשימה או לפאזל.
'''),
        ('שמירה ושיתוף', '''
**ייצוא** שומר את התוצאות בקובץ Excel או CSV. **העתקת קישור** יוצרת קישור לאותו מסך, ואם תבחרו, גם עם הסימונים שלכם. הקטע, החיפוש והסימונים נשמרים גם כשיוצאים מהעמוד וחוזרים. **התחל מחדש** מנקה את החיפוש ומשאיר את הקטע ואת הסימונים.
'''),
    ),
}

#: After the results, while the images have a scale (``IMAGE_SCALE_ENABLED``).
SCALE_HELP = {
    'en': ('Size and line spacing', '''
- **Same scale**, in **Compare**, shows the two fragments at their true sizes beside each other, where the scale of both photographs is known.
- **Extend the lines**, in **Compare**, draws each fragment's lines of writing on to the edge of its image, where they are known, so that you can drag one until its lines meet the other's. On a phone, hold it on its side.
- **Line spacing** is the distance from one line of writing to the next. Pieces of one manuscript usually have the same, but so do many others. It is known for about a third of the Genizah fragments at most: one that was not measured may match too. Where your fragment was not measured, **Measure it on the image** lets you do it yourself.
- **Similar page: perhaps the same book** marks a page whose written area, lines and letters are close to those of your fragment's page. Only whole pages have it, about a sixth of the Genizah fragments.
- **Sort** can put either first. A box over the results hides the fragments with a different line spacing. Fragments that were not measured stay.
'''),
    'he': ('גודל ומרווח בין השורות', '''
- **אותו קנה מידה**, ב**השוואה**, מציג את שני הקטעים בגודלם האמיתי זה לצד זה, כשקנה המידה של שני התצלומים ידוע.
- **הארכת השורות**, ב**השוואה**, ממשיכה את שורות הכתב של כל קטע עד קצה התמונה שלו, כשהן ידועות, כדי שתוכלו לגרור קטע אחד עד ששורותיו ייפגשו עם שורות האחר. בטלפון, החזיקו אותו לרוחב.
- **מרווח בין השורות** הוא המרחק משורת כתב אחת לבאה אחריה. בחלקים של כתב יד אחד הוא בדרך כלל זהה, אבל כך גם בהרבה קטעים אחרים. הוא ידוע לכל היותר בכשליש מקטעי הגניזה: גם קטע שלא נמדד יכול להתאים. אם הקטע שלכם לא נמדד, **למדידה בתצלום** מאפשר לכם למדוד בעצמכם.
- **עמוד דומה: אולי מאותו ספר** מסמן עמוד ששטח הכתב, השורות והאותיות בו קרובים לאלה של העמוד בקטע שלכם. הסימון קיים רק בעמודים שלמים, כשישית מקטעי הגניזה.
- **מיון** יכול להציג את אלה תחילה. תיבת סימון מעל התוצאות מסתירה קטעים שהמרווח בין השורות בהם שונה. קטעים שלא נמדדו נשארים.
'''),
}


def joins_lab_help(lang: str) -> tuple:
    """The section as the page stands: (heading, Markdown) pairs."""
    sections = JOINS_LAB_HELP[lang]
    return (*sections[:-1], SCALE_HELP[lang], sections[-1]) if image_scale_enabled() else sections
