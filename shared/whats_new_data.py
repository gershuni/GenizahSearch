# -*- coding: utf-8 -*-
"""The entries of the version history (``shared/whats_new_history.py`` reads and checks them).

Newest first. Public, reader-facing text in English and Hebrew: what a reader can
now do or what got better, no internals, no loss figures.
Each release adds its entry here with its release texts, unless it is in ``WITHOUT_ENTRY``.
"""

#: Released versions with nothing a reader sees, so no entry (decided for each release). The release gate in ``tests/test_whats_new_history.py`` accepts them without one.
WITHOUT_ENTRY = (
    "12.5.2",
)

HISTORY = [
    {
        "version": "13.0.1",
        "date": "2027-01-01",
        "apps": [
            "web",
            "desktop"
        ],
        "title": {
            "en": "Small improvements",
            "he": "שיפורים קטנים"
        },
        "items": [
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "What's New is in the side menu, under Help Center.",
                "he": "'מה חדש' נמצא בתפריט הצד, מתחת למרכז העזרה."
            },
            {
                "category": "fix",
                "apps": [
                    "web"
                ],
                "en": "Words are marked on the image also on pages you visited shortly before version 13.",
                "he": "מילים מסומנות בתמונה גם בעמודים שביקרתם בהם זמן קצר לפני גרסה 13."
            },
            {
                "category": "improvement",
                "apps": [
                    "desktop"
                ],
                "en": "After new transcriptions are downloaded, the main window shows how far their preparation for search is, about how long is left, and when they are ready.",
                "he": "אחרי הורדת תעתיקים חדשים, החלון הראשי מראה כמה מהכנתם לחיפוש הושלם, כמה זמן נותר בערך ומתי הם מוכנים."
            },
            {
                "category": "fix",
                "apps": [
                    "desktop"
                ],
                "en": "Submitting a correction after saving a draft sends the text as it stands in the editor.",
                "he": "שליחת תיקון אחרי שמירת טיוטה שולחת את הטקסט כפי שהוא בעורך."
            },
            {
                "category": "fix",
                "apps": [
                    "desktop"
                ],
                "en": "A transcription version chosen while a manuscript is still loading stays chosen.",
                "he": "גרסת תעתיק שנבחרה בזמן שכתב היד עדיין נטען נשארת מסומנת."
            },
            {
                "category": "feature",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "You can now open a random Genizah fragment while browsing another manuscript.",
                "he": "בעיון בכתבי היד נוספה אפשרות לפתוח קטע גניזה אקראי גם מתוך העיון בכתב יד קיים."
            },
            {
                "category": "feature",
                "apps": [
                    "web"
                ],
                "en": "On the website, you can now measure distances on the image in Quick View.",
                "he": "באתר אפשר כעת למדוד מרחקים על התמונה גם בתצוגה המהירה."
            },
            {
                "category": "fix",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "Corrected contributor credits for manuscript identifications from Friedberg.",
                "he": "תוקנו שמות התורמים לזיהוי כתבי יד על פי נתוני פרידברג."
            }
        ]
    },
    {
        "version": "13.0.0",
        "date": "2027-01-01",
        "apps": [
            "web",
            "desktop"
        ],
        "title": {
            "en": "Improved transcriptions and rebuilt tools",
            "he": "תעתיקים משופרים וכלים שנבנו מחדש"
        },
        "items": [
            {
                "category": "feature",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "MiDRASH's automatic transcriptions, improved by AI (Gemini 3.8 Flash), are being added gradually as another version, MiDRASH-Dicta. A search reads both versions, and each result says in which text it was found. MiDRASH-v0.8 stays beside the new version.",
                "he": "התעתיקים האוטומטיים של MiDRASH עברו שיפור על ידי בינה מלאכותית (Gemini 3.8 Flash), והם נוספים בהדרגה כגרסה נוספת בשם MiDRASH-Dicta. החיפוש עובר על שתי הגרסאות, וליד כל תוצאה כתוב באיזה טקסט היא נמצאה. MiDRASH-v0.8 נשארת לצד הגרסה החדשה."
            },
            {
                "category": "feature",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "Results found only in the new transcriptions are marked, and \"Matched in / What's new\" can show them alone, so a search made in the past can be run again for what is new in it.",
                "he": "תוצאות שנמצאו רק בתעתיקים החדשים מסומנות, וב\"מקורות ההתאמה / מה חדש\" אפשר להציג רק אותן. כך אפשר להריץ שוב חיפוש שנעשה בעבר ולראות מה התחדש בו."
            },
            {
                "category": "feature",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "Pages that had no automatic transcription are being added gradually. They were read from the photographs by AI (Gemini 3.8 Flash), with the help of Kraken's automatic reading. Their transcription is named Dicta.",
                "he": "עמודים שלא היה להם תעתיק אוטומטי נוספים בהדרגה. הם נקראו מן התצלום על ידי בינה מלאכותית (Gemini 3.8 Flash), בעזרת תעתיק אוטומטי של Kraken. שם התעתיק הוא Dicta."
            },
            {
                "category": "feature",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "A word of the text is marked on the image, and a place on the image is marked in the text. This exists for some of the images, and more are added gradually.",
                "he": "מילה בטקסט מסומנת בתמונה, ומקום בתמונה מסומן בטקסט. האפשרות קיימת בחלק מהתמונות, ונוספת בהדרגה."
            },
            {
                "category": "feature",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "Where the readings differ: in an automatic transcription, each word that no other automatic transcription of the page has is underlined. Press one to see it in the photograph and in each transcription.",
                "he": "הבדלים בין התעתיקים: בתעתיק אוטומטי מסומנת בקו כל מילה שאינה באף אחד מהתעתיקים האוטומטיים האחרים של העמוד. לחיצה על מילה מסומנת מציגה אותה בתצלום ובכל אחד מהתעתיקים."
            },
            {
                "category": "feature",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "Measure on the image, in centimetres: between two points, or a line of writing by one press, with the height of its letters and the distance to the next line. For the photographs whose size is known; for others the scale can be set by hand.",
                "he": "מדידה בתמונה, בסנטימטרים: בין שתי נקודות, או שורת כתב בלחיצה אחת, עם גובה האותיות והמרחק לשורה הבאה. האפשרות קיימת בתצלומים שגודלם ידוע, ובאחרים אפשר לכייל ידנית."
            },
            {
                "category": "feature",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "What fits in a gap: drag across a hole to see about how many letters are missing, type words to see if they fit, or lay copies of the scribe's own words over it.",
                "he": "מה נכנס בפער: גוררים על פני קרע או קטע לא קריא ורואים כמה אותיות חסרות בערך, מקלידים מילים ורואים אם הן נכנסות, או מניחים על הפער עותקים של מילים בכתיבת הסופר עצמו."
            },
            {
                "category": "feature",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "The Joins Lab says beside each result if its lines are spaced like your fragment's, and can hide those that are not. Compare shows the two fragments at one scale, turns each to any angle, and extends their lines to show which meet. A page very like yours in its measurements is marked as perhaps from the same book.",
                "he": "במעבדת הצירופים כתוב ליד כל תוצאה אם מרווח השורות בה דומה למרווח שבקטע שלכם, ואפשר להסתיר את התוצאות שהמרווח בהן שונה. ההשוואה מציגה את שני הקטעים באותו קנה מידה, מאפשרת לסובב כל אחד בכל זווית, ומאריכה את השורות כדי להראות אילו מהן נפגשות. עמוד שמידותיו דומות מאוד לעמוד שלכם מסומן כעמוד שאולי הוא מאותו ספר."
            },
            {
                "category": "feature",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "In the Fragment Puzzle, fragments whose size is known come in at one scale. With Same scale on, they are resized together; with it off, each alone. Extend the lines shows which lines of writing meet.",
                "he": "ב\"פאזל קטעים\", קטעים שגודלם ידוע נכנסים באותו קנה מידה. כשהמתג \"אותו קנה מידה\" פועל הם משתנים יחד, וכשהוא כבוי כל אחד משתנה לבדו. \"הארכת השורות\" מראה אילו שורות כתב נפגשות."
            },
            {
                "category": "feature",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "The Joins Lab was rebuilt. Beside the fragment there are three ways to look for the missing piece: Visual similarity, Fill in the missing words, and Search the texts. Compare shows two fragments side by side, with the words that were found marked.",
                "he": "מעבדת הצירופים נבנתה מחדש. ליד הקטע יש שלוש דרכים לחפש את החלק החסר: דמיון חזותי, השלמת המילים החסרות וחיפוש בטקסטים. \"השוואה\" מציגה שני קטעים זה לצד זה, והמילים שנמצאו מסומנות."
            },
            {
                "category": "feature",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "Browse by Identification opens with subjects, works and authors to choose from, and shows a list as images and text, as images or as a table. Several manuscripts can be selected, to open together, to add to a list or the Puzzle, or to export to Excel.",
                "he": "העיון לפי זיהוי נפתח בבחירה של תחומים, חיבורים ומחברים, ומציג את הרשימה כתמונה וטקסט, כתמונות או כטבלה. אפשר לסמן כמה כתבי יד ולפתוח אותם יחד, להוסיף אותם לרשימה או לפאזל, או לייצא אותם ל־Excel."
            },
            {
                "category": "feature",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "The Community was rebuilt: questions to the readers, findings, joins, corrected readings and notes in one place. \"Comment or ask\" writes a comment, a question or a finding from any manuscript, and a corrected reading shows which words changed.",
                "he": "הקהילה נבנתה מחדש: שאלות לקוראים, תגליות, צירופים, תיקוני קריאה והערות במקום אחד. \"הערה או שאלה\" מאפשרת לכתוב הערה, שאלה או תגלית מכל כתב יד, ובתיקון קריאה רואים אילו מילים השתנו."
            },
            {
                "category": "feature",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "What's New shows what was added since the version you know, and a short tour goes to each of the main changes and points at it.",
                "he": "\"מה חדש\" מציג את מה שנוסף מאז הגרסה המוכרת לכם, וסיור קצר עובר בין השינויים העיקריים ומצביע על כל אחד מהם."
            },
            {
                "category": "feature",
                "apps": [
                    "web"
                ],
                "en": "My Lists shows the lists, the open list and a preview of the chosen manuscript side by side: its image, its text and your note. Several rows can be selected, to export, to open in the Reading Desk or to add to the Puzzle.",
                "he": "\"הרשימות שלי\" מציגות זו לצד זו את הרשימות, את הרשימה הפתוחה ותצוגה של כתב היד שנבחר: התמונה, הטקסט וההערה שלכם. אפשר לסמן כמה שורות ולייצא אותן, לפתוח אותן בשולחן העיון או להוסיף אותן לפאזל."
            },
            {
                "category": "feature",
                "apps": [
                    "desktop"
                ],
                "en": "Visual Similarity, in Browse and in the Manuscript Viewer, shows how many fragments a computer algorithm finds similar to the one on show, and opens them in the Joins Lab. It covers only about half of the Genizah.",
                "he": "הכפתור \"דמיון חזותי\", בעיון ובצפייה בכתב יד, מראה כמה קטעים דומים לקטע המוצג לפי אלגוריתם הדמיון החזותי, ופותח אותם במעבדת הצירופים. זהו אלגוריתם ממוחשב שחל על כחצי מהגניזה בלבד."
            },
            {
                "category": "feature",
                "apps": [
                    "web"
                ],
                "en": "All the information about a manuscript in one place. In Browse, Info opens the catalogues, the bibliography and the measurements beside the text. The information and the text can be saved as Word files.",
                "he": "כל המידע על כתב היד במקום אחד. בעיון, הכפתור \"מידע\" פותח לצד הטקסט את הקטלוגים, הביבליוגרפיה והמידות. אפשר לשמור את המידע ואת הטקסט כקובצי Word."
            },
            {
                "category": "feature",
                "apps": [
                    "desktop"
                ],
                "en": "All the information about a manuscript in one place. In Browse and in the Manuscript Viewer, Info opens the catalogues, the bibliography and the measurements beside the text. A Catalog result opens at the record where your words were found. The Viewer's toolbars were rearranged.",
                "he": "כל המידע על כתב היד במקום אחד. בעיון ובמציג כתבי היד, הכפתור \"מידע\" פותח לצד הטקסט את הקטלוגים, הביבליוגרפיה והמידות. תוצאה של חיפוש קטלוג נפתחת ברשומה שבה נמצאו המילים. סרגלי הכלים של המציג סודרו מחדש."
            },
            {
                "category": "feature",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "For a codex that holds several works, Info now shows what Ktiv says of each of them. Until now it gave only the codex's general title, with no details.",
                "he": "בקובץ ובו כמה חיבורים מופיע כעת מידע מ\"כתיב\" על כל אחד מהם. עד כה הובאה רק הכותרת הכללית של הקובץ, בלי פירוט."
            },
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "The search page scrolls as one page, and the count and the filters stay in sight (on a phone, the words you searched for). Before a search it offers examples for the mode chosen, and a badge on a result, such as its library or its domain, narrows the results to it or hides it.",
                "he": "דף החיפוש נגלל כדף אחד, ומספר התוצאות והמסננים נשארים לנגד העיניים (בטלפון נשארות מילות החיפוש). לפני חיפוש מוצגות דוגמאות לפי מצב החיפוש, ותגית של תוצאה, כגון הספרייה או התחום, מציגה רק תוצאות כאלה או מסתירה אותן."
            },
            {
                "category": "improvement",
                "apps": [
                    "desktop"
                ],
                "en": "The Search tab has its controls on one card, and the count, the filters and the exports on one line above the results. What is on stands under the search box, and one press takes it away.",
                "he": "בלשונית החיפוש כל הבקרות נמצאות בכרטיס אחד, ומספר התוצאות, המסננים והייצוא בשורה אחת מעל התוצאות. מה שמופעל מוצג מתחת לתיבת החיפוש, ולחיצה אחת מסירה אותו."
            },
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "In Browse and in Quick View, each control stands beside what it acts on. All pages shows every page's image beside its text, and with no manuscript open there are examples, collections and the manuscripts you opened recently.",
                "he": "בעיון ובמבט המהיר, כל כפתור נמצא ליד מה שהוא פועל עליו. \"כל העמודים\" מציג כל תמונה ליד הטקסט שלה, וכשלא פתוח כתב יד מוצגים דוגמאות, אוספים וכתבי היד שפתחתם לאחרונה."
            },
            {
                "category": "improvement",
                "apps": [
                    "desktop"
                ],
                "en": "Browse has more room for the text and the image, one box that takes a shelfmark, a system number or an FL number, All pages with their images, and Print with a preview.",
                "he": "בעיון יש יותר מקום לטקסט ולתמונה, תיבה אחת למספר מדף, למספר מערכת או למספר FL, \"כל העמודים\" עם התמונות, והדפסה עם תצוגה מקדימה."
            },
            {
                "category": "improvement",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "The Reading Desk has one bar with every way to add a manuscript: by shelfmark, from the shelf or from a list.",
                "he": "בשולחן העיון יש סרגל אחד עם כל הדרכים להוסיף כתב יד: לפי מספר מדף, מהמדף או מרשימה."
            },
            {
                "category": "improvement",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "A filter for several words: an exact phrase, all the words or any of them. On the website in the title filter, in the desktop app in every text column.",
                "he": "סינון לפי כמה מילים: ביטוי מדויק, כל המילים או אחת המילים. באתר במסנן הכותרת, ובתוכנה בכל עמודה של טקסט."
            },
            {
                "category": "improvement",
                "apps": [
                    "desktop"
                ],
                "en": "Leaving a transcription you are editing asks first: save, exit without saving, or keep editing.",
                "he": "יציאה מעריכה של תעתיק שואלת קודם: לשמור, לצאת בלי לשמור או להמשיך לערוך."
            },
            {
                "category": "improvement",
                "apps": [
                    "desktop"
                ],
                "en": "The website's icons replace the coloured ones (Settings, Display, Icons brings those back), A− and A+ size the whole program except the transcription, and boxes and buttons are easy to see in light and dark.",
                "he": "סמלים כמו באתר החליפו את הסמלים הצבעוניים (אפשר להחזיר אותם בהגדרות, \"תצוגה\", \"סמלים\"), A−‎ ו־A+‎ משנים את גודל הטקסט בכל התוכנה, חוץ מהתעתיק, ותיבות הסימון והכפתורים ברורים במצב בהיר ובמצב כהה."
            },
            {
                "category": "improvement",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "A manuscript is shown by its number at the library that holds it, where the catalogue gives it, and no longer by a former owner's: JTS Ms. 9690 was shown as \"Ms. 222\". The former number still finds it.",
                "he": "כתב יד מוצג לפי מספר המדף שלו בספרייה שמחזיקה בו, כשהוא מופיע בקטלוג, ולא לפי המספר שהיה לו אצל בעלים קודמים: JTS Ms. 9690 הוצג עד כה כ־Ms. 222. אפשר עדיין למצוא אותו גם לפי המספר הקודם."
            },
            {
                "category": "improvement",
                "apps": [
                    "desktop"
                ],
                "en": "A box beside the tabs opens a shelfmark, or searches the words you type, from anywhere in the program. Ctrl+G does the same.",
                "he": "תיבה ליד הלשוניות פותחת מספר מדף, או מחפשת את המילים שהקלדתם, מכל מקום בתוכנה. אפשר גם להקיש Ctrl+G."
            },
            {
                "category": "improvement",
                "apps": [
                    "desktop"
                ],
                "en": "The tips at the start of the program begin with what is new, and \"Previous tip\" goes back to the one before.",
                "he": "הטיפים שבפתיחת התוכנה מתחילים במה שחדש, ו\"הטיפ הקודם\" חוזר לטיפ שלפניו."
            },
            {
                "category": "improvement",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "Help was rewritten in short pages by subject, with pictures and a search.",
                "he": "העזרה נכתבה מחדש בעמודים קצרים לפי נושאים, עם תמונות וחיפוש."
            },
            {
                "category": "improvement",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "Princeton Geniza Project data updated: 37,310 documents, 281 of them new and 1,679 revised. 59 more documents have a transcription, 39 more have a translation, and 40 more join several manuscripts.",
                "he": "נתוני פרויקט הגניזה של פרינסטון עודכנו: 37,310 מסמכים, מהם 281 חדשים ו-1,679 שעודכנו. ל-59 מסמכים נוספים יש תעתיק, ל-39 תרגום, ו-40 נוספים מצרפים כמה כתבי יד."
            },
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "On a phone, Home, Search, Browse, Parallels and Menu are at the foot of the screen.",
                "he": "בטלפון, הבית, החיפוש, העיון, המקבילות והתפריט נמצאים בתחתית המסך."
            },
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "The home page, the Help Center, About and Download share one look, and every page is readable in the light, parchment and dark themes.",
                "he": "לדף הבית, למרכז העזרה ולדפים \"אודות\" ו\"הורדה\" יש מראה אחד, וכל הדפים קריאים במצב בהיר, קלף וכהה."
            },
            {
                "category": "fix",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "On some pages, a passage that belongs to another manuscript was taken out of the automatic transcription. […] marks its place, and the text as MiDRASH published it is still in the list of versions.",
                "he": "בחלק מהעמודים הוסר מהתעתיק האוטומטי קטע טקסט השייך לכתב יד אחר. במקומו מופיע […], והטקסט כפי ש־MiDRASH פרסם אותו נשאר ברשימת הגרסאות."
            },
            {
                "category": "fix",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "A search for a phrase at the start or at the end of a line finds it on every line that it opens or closes, so there are more results.",
                "he": "חיפוש של ביטוי בתחילת שורה או בסוף שורה מוצא אותו בכל שורה שהוא פותח או סוגר, ולכן יש יותר תוצאות."
            },
            {
                "category": "fix",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "In Browse by Identification, a domain lists all that stands under it, and the number beside a domain or an author is the number of shelfmarks in its list.",
                "he": "בעיון לפי זיהוי, תחום כולל את כל מה שנמצא תחתיו, והמספר ליד תחום או מחבר מראה כמה מספרי מדף יש ברשימה שלו."
            },
            {
                "category": "fix",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "Each page is shown with its own image. When the National Library's image list did not arrive, every page could show the same image.",
                "he": "לכל עמוד מוצגת התמונה שלו. כשרשימת התמונות של הספרייה הלאומית לא הגיעה, כל העמודים היו עלולים להציג אותה תמונה."
            },
            {
                "category": "fix",
                "apps": [
                    "web"
                ],
                "en": "When a library's image server does not answer, Browse says so and tries again by itself. In a list of results, Cambridge's own image is shown where the National Library's does not load.",
                "he": "כששרת התמונות של ספרייה אינו עונה, מוצגת על כך הודעה, והדף מנסה שוב מעצמו. ברשימת תוצאות מוצגת התמונה של קיימברידג' כשהתמונה של הספרייה הלאומית אינה נטענת."
            },
            {
                "category": "fix",
                "apps": [
                    "desktop"
                ],
                "en": "In the Joins Lab, the holding library's own image is shown where the National Library's does not load.",
                "he": "במעבדת הצירופים מוצגת התמונה של הספרייה שכתב היד נמצא בה, כשהתמונה של הספרייה הלאומית אינה נטענת."
            },
            {
                "category": "fix",
                "apps": [
                    "web"
                ],
                "en": "Images of \"Ms. Heb.\" manuscripts at the National Library of Israel, the French national library and Harvard are shown.",
                "he": "מוצגות תמונות של כתבי יד שסימנם \"Ms. Heb.\" בספרייה הלאומית, בספרייה הלאומית של צרפת ובהרווארד."
            },
            {
                "category": "fix",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "A cataloguer's short excerpt no longer opens as the manuscript's text; it stays in the list of versions.",
                "he": "מובאה קצרה שהעתיק מקטלג כבר אינה נפתחת כטקסט של כתב היד; היא נשארת ברשימת הגרסאות."
            },
            {
                "category": "fix",
                "apps": [
                    "desktop"
                ],
                "en": "In the Domains filter, Select None hides all the results, also those without a domain.",
                "he": "במסנן התחומים, \"בטל בחירה\" מסתיר את כל התוצאות, גם את אלה שאין להן תחום."
            },
            {
                "category": "fix",
                "apps": [
                    "desktop"
                ],
                "en": "A search index whose build was stopped is not opened as a finished one: the program offers to download or build it again.",
                "he": "אינדקס שבנייתו הופסקה אינו נפתח כאילו הושלם: התוכנה מציעה להוריד או לבנות אותו מחדש."
            },
            {
                "category": "fix",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "Scans of unrelated printed books, attached by mistake to a few catalogue records, no longer appear in search results or in Browse. Where the manuscript's own images are known, Browse shows them.",
                "he": "סריקות של ספרים מודפסים שצורפו בטעות לכמה רשומות בקטלוג כבר אינן מופיעות בתוצאות החיפוש ובעיון. כשידועות התמונות של כתב היד עצמו, העיון מציג אותן."
            },
            {
                "category": "fix",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "In Manchester's manuscripts of ten leaves or more, Browse shows the image of the right page.",
                "he": "בכתבי היד של מנצ'סטר שיש בהם עשרה דפים ויותר, העיון מציג את התמונה של העמוד הנכון."
            },
            {
                "category": "fix",
                "apps": [
                    "web"
                ],
                "en": "In the Fragment Puzzle, turning the page of a Mosseri fragment shows its other side, and an exported picture shows every fragment at the size it has on the canvas.",
                "he": "ב\"פאזל קטעים\", דפדוף בקטע מאוסף מוסרי מציג את צדו השני, ובתמונה המיוצאת כל קטע מופיע בגודל שיש לו על משטח העבודה."
            }
        ]
    },
    {
        "version": "12.7.0",
        "date": "2026-12-17",
        "apps": [
            "web",
            "desktop"
        ],
        "title": {
            "en": "Search links and fixes",
            "he": "קישורי חיפוש ותיקונים"
        },
        "items": [
            {
                "category": "feature",
                "apps": [
                    "web"
                ],
                "en": "Links to MiDRASH's search of full manuscripts from Paris, the Vatican and Oxford, which are not in this site's index: under the search box, after a search (the same words, in the nearest mode), and under Parallels Search's text box. They open MiDRASH's site in a new tab, and can be hidden.",
                "he": "קישורים לחיפוש של MiDRASH בכתבי יד שלמים מפריז, מהוותיקן ומאוקספורד, שאינם באינדקס של האתר: מתחת לתיבת החיפוש, אחרי חיפוש (באותן מילים, במצב הקרוב ביותר), ומתחת לתיבת הטקסט של חיפוש מקבילות. הם פותחים את אתר MiDRASH בלשונית חדשה, ואפשר להסתיר אותם."
            },
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "A visitor's search on the website no longer waits behind requests made through the public API.",
                "he": "חיפוש של מבקר באתר כבר אינו ממתין מאחורי בקשות שנשלחות דרך ה-API הציבורי."
            },
            {
                "category": "fix",
                "apps": [
                    "desktop"
                ],
                "en": "Letter-level search in Parallels Search no longer asks about an index for an empty My Library, and no longer offers to download its index while the program is still opening it.",
                "he": "החיפוש ברמת האות בחיפוש מקבילות כבר אינו שואל על אינדקס לספרייה שלי כשהיא ריקה, וכבר אינו מציע להוריד את האינדקס שלו בזמן שהתוכנה עדיין פותחת אותו."
            },
            {
                "category": "improvement",
                "apps": [
                    "desktop"
                ],
                "en": "The choices of which texts to search now read \"Genizah\", \"My Library\" and \"Genizah and My Library\". A new session opens on the Genizah, and a new setting, \"Which texts to search\", chooses otherwise.",
                "he": "האפשרויות בבחירת הטקסטים לחיפוש נקראות עכשיו \"בגניזה\", \"בספרייה שלי\" ו\"בגניזה ובספרייה שלי\". הפעלה חדשה נפתחת על הגניזה, והגדרה חדשה, \"באילו טקסטים לחפש\", מאפשרת לבחור אחרת."
            }
        ]
    },
    {
        "version": "12.6.0",
        "date": "2026-12-16",
        "apps": [
            "web",
            "desktop"
        ],
        "title": {
            "en": "Results open at the hit",
            "he": "תוצאות החיפוש נפתחות במקום ההתאמה"
        },
        "items": [
            {
                "category": "feature",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "A search or Parallels Search result opens at its hit: in Quick View and Browse on the website, and in the Manuscript Viewer and Browse in the desktop app, the text scrolls so the first hit sits a third of the way down.",
                "he": "תוצאה של חיפוש או של חיפוש מקבילות נפתחת במקום ההתאמה: במבט המהיר ובעיון באתר, ובצפייה בכתב יד ובעיון בתוכנה, הטקסט נגלל כך שההתאמה הראשונה נמצאת כשליש מראש החלון."
            },
            {
                "category": "fix",
                "apps": [
                    "web"
                ],
                "en": "Quick View marks a hit that runs over a line break, and its text box is taller.",
                "he": "המבט המהיר מסמן התאמה שעוברת שורה, ותיבת הטקסט שלו גבוהה יותר."
            },
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "Browse marks the phrase the search found, not each of its words wherever they stand.",
                "he": "העיון מסמן את הצירוף שהחיפוש מצא, ולא כל אחת ממילותיו בכל מקום שהיא מופיעה."
            },
            {
                "category": "fix",
                "apps": [
                    "desktop"
                ],
                "en": "Browse opened from a search or Parallels Search result marks the result's hits again, shows first a transcription that holds the hit, and marks a hit that runs on to the next page on the page where it starts.",
                "he": "עיון שנפתח מתוצאה של חיפוש או של חיפוש מקבילות מסמן שוב את ההתאמות, מציג ראשון תעתיק שההתאמה נמצאת בו, ומסמן התאמה שנמשכת אל העמוד הבא בעמוד שבו היא מתחילה."
            },
            {
                "category": "improvement",
                "apps": [
                    "desktop"
                ],
                "en": "The settings say what they do, in plain Hebrew, and the two exclude filters are named for the text they read: \"Exclude words in the text\" and \"Catalog description\", as on the website.",
                "he": "ההגדרות מסבירות בעברית פשוטה מה הן עושות, ושני מסנני ההחרגה נקראים לפי הטקסט שהם בודקים: \"החרג מילים בטקסט\" ו\"תיאור בקטלוג\", כמו באתר."
            }
        ]
    },
    {
        "version": "12.5.1",
        "date": "2026-12-14",
        "apps": [
            "web"
        ],
        "title": {
            "en": "Search engines find the manuscript pages",
            "he": "מנועי חיפוש מוצאים את דפי כתבי היד"
        },
        "items": [
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "The site map now leads search engines to each manuscript's plain record page instead of Browse. The record page is light and quick to read, so the search engines' visits weigh less on the site.",
                "he": "מפת האתר מפנה עכשיו את מנועי החיפוש לרשומה הפשוטה של כל כתב יד, ולא לעיון. הרשומה קלה ומהירה לקריאה, כך שביקורי מנועי החיפוש מכבידים פחות על האתר."
            }
        ]
    },
    {
        "version": "12.5.0",
        "date": "2026-12-14",
        "apps": [
            "web"
        ],
        "title": {
            "en": "Clearer credits and search fixes",
            "he": "ציון מקורות ברור יותר ותיקונים בחיפוש"
        },
        "items": [
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "The home page's Data Sources box credits every source the site draws on, each with a line on what the site has from it.",
                "he": "התיבה \"מקורות נתונים\" בדף הבית מציינת את כל המקורות שהאתר נשען עליהם, ולכל אחד שורה על מה שהאתר קיבל ממנו."
            },
            {
                "category": "fix",
                "apps": [
                    "web"
                ],
                "en": "Browse credits Cambridge's own image of a Mosseri Collection fragment to Cambridge University Library.",
                "he": "בעיון, תמונה של קטע מאוסף מוסרי שמקורה בקיימברידג' מיוחסת לספריית אוניברסיטת קיימברידג'."
            },
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "A manuscript whose shelfmark names only its collection, such as the Gaster printed series in Manchester, is named on its pages by its own number.",
                "he": "כתב יד שמספר המדף שלו מציין רק את האוסף, כמו סדרת גסטר המודפסת במנצ'סטר, מופיע בדפיו במספר שלו עצמו."
            },
            {
                "category": "feature",
                "apps": [
                    "web"
                ],
                "en": "After a short text search of one to three words that found results, a line above them offers the shelfmarks whose catalogue records mention the same words.",
                "he": "אחרי חיפוש קצר בטקסט, של מילה עד שלוש מילים, שמצא תוצאות, שורה מעליהן מציעה את מספרי המדף שרשומות הקטלוג שלהם מזכירות את אותן המילים."
            },
            {
                "category": "fix",
                "apps": [
                    "web"
                ],
                "en": "The search form no longer disappears after you scroll the results down and search again.",
                "he": "טופס החיפוש כבר לא נעלם אחרי גלילה בתוצאות וחיפוש נוסף."
            }
        ]
    },
    {
        "version": "12.4.0",
        "date": "2026-12-13",
        "apps": [
            "web"
        ],
        "title": {
            "en": "Reading mode and a faster Quick View",
            "he": "מצב קריאה, ומבט מהיר משופר"
        },
        "items": [
            {
                "category": "feature",
                "apps": [
                    "web"
                ],
                "en": "Browse has a reading mode: press F, or the Reading mode button in the shelfmark's green card, and the image and the text fill the screen side by side under one compact bar, with the page, the results' arrows, the version, the dictionaries and Copy Link. Esc leaves it.",
                "he": "בעיון יש מצב קריאה: הקישו F, או לחצו על הכפתור מצב קריאה בכרטיס הירוק של מספר המדף, והתמונה והטקסט ממלאים את המסך זה לצד זה, מתחת לסרגל אחד עם העמוד, החצים של התוצאות, הגרסה, המילונים והעתקת הקישור. Esc יוצא ממנו."
            },
            {
                "category": "feature",
                "apps": [
                    "web"
                ],
                "en": "In the search page's Quick View, the arrow keys move to the next or previous result, Shift and an arrow to the next or previous page, F turns full screen on and off, and Enter opens the page in Browse.",
                "he": "במבט המהיר שבדף החיפוש, מקשי החצים עוברים לתוצאה הבאה או הקודמת, Shift וחץ לעמוד הבא או הקודם, F מפעיל ומבטל מסך מלא, ו-Enter פותח את העמוד בעיון."
            },
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "Quick View stays open while a search is still running, shows the next result at once, keeps the version you chose, and its full screen takes the whole screen.",
                "he": "המבט המהיר נשאר פתוח בזמן שהחיפוש עדיין רץ, מציג מיד את התוצאה הבאה, שומר על הגרסה שבחרתם, והמסך המלא שלו תופס את כל המסך."
            },
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "Browse opened from Quick View shows the bar to the search's other results, and its list leads back to Quick View.",
                "he": "עיון שנפתח מהמבט המהיר מציג את סרגל התוצאות האחרות של החיפוש, והרשימה שבו מחזירה למבט המהיר."
            },
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "The manuscript image shows the whole leaf at 100%, every new image starts from the whole page, upright, the image adjustments respond at once, and full screen has its own page buttons.",
                "he": "תמונת כתב היד מוצגת במלואה ב-100%, כל תמונה חדשה נפתחת מהעמוד כולו ובלי סיבוב, כוונון התמונה מגיב מיד, ובמסך המלא יש כפתורי עמודים משלו."
            }
        ]
    },
    {
        "version": "12.3.2",
        "date": "2026-12-13",
        "apps": [
            "web"
        ],
        "title": {
            "en": "Faster page changes",
            "he": "מעבר מהיר יותר בין דפים"
        },
        "items": [
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "Moving between pages is faster and steadier, also while automated crawlers visit the site.",
                "he": "המעבר בין דפים מהיר ויציב יותר, גם בזמן שסורקים אוטומטיים מבקרים באתר."
            },
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "The Help Center opens about a second faster.",
                "he": "מרכז העזרה נפתח כשנייה מהר יותר."
            }
        ]
    },
    {
        "version": "12.3.1",
        "date": "2026-12-12",
        "apps": [
            "web"
        ],
        "title": {
            "en": "What's New from the Help Center",
            "he": "מה חדש, ממרכז העזרה"
        },
        "items": [
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "The Help Center links to What's New in every version, so every release's news is one click away.",
                "he": "מרכז העזרה מקשר ל\"מה חדש בכל גרסה\", כך שהחדשות של כל גרסה נמצאות במרחק לחיצה."
            },
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "The New Features! menu lists only recent news, each line for a limited time. Older news is in What's New in every version.",
                "he": "התפריט \"תכונות חדשות!\" מציג רק חדשות אחרונות, כל שורה לזמן מוגבל. חדשות ישנות יותר נמצאות ב\"מה חדש בכל גרסה\"."
            },
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "The search mode list no longer marks Catalog, or Title's Fuzzy search, as new.",
                "he": "רשימת מצבי החיפוש כבר אינה מסמנת את \"קטלוג\" ואת \"חיפוש מקורב\" בכותרת כחדשים."
            }
        ]
    },
    {
        "version": "12.3.0",
        "date": "2026-12-12",
        "apps": [
            "web"
        ],
        "title": {
            "en": "A new Settings page, and defaults for a new search",
            "he": "דף הגדרות חדש, וברירות מחדל לחיפוש חדש"
        },
        "items": [
            {
                "category": "feature",
                "apps": [
                    "web"
                ],
                "en": "Choose how a new search starts: the search mode, the transcriptions it searches, and Parallels Search's method and options. A link, a search you go back to and a search from Browse keep their own settings.",
                "he": "אפשר לבחור איך חיפוש חדש נפתח: מצב החיפוש, התעתיקים שבהם מחפשים, והשיטה והאפשרויות של חיפוש מקבילות. קישור, חיפוש שחוזרים אליו וחיפוש מדף העיון שומרים על ההגדרות שלהם."
            },
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "The Settings page is one page in four sections (Display, Search, Parallels Search, Saved work and search history), each setting named for what it does, with labels above their controls on a phone.",
                "he": "דף ההגדרות הוא דף אחד בארבעה חלקים (תצוגה, חיפוש, חיפוש מקבילות, שמירת העבודה והיסטוריית החיפוש), כל הגדרה נקראת לפי מה שהיא עושה, ובטלפון התוויות מעל הפקדים."
            },
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "New buttons clear both search histories (Search's and Parallels Search's) and restore the default settings. Each asks first, and neither touches your saved work.",
                "he": "כפתורים חדשים מנקים את שתי היסטוריות החיפוש (של החיפוש ושל חיפוש המקבילות) ומשחזרים את הגדרות ברירת המחדל. כל אחד מהם שואל קודם, ואף אחד מהם אינו נוגע בעבודה השמורה."
            }
        ]
    },
    {
        "version": "12.2.0",
        "date": "2026-12-11",
        "apps": [
            "web"
        ],
        "title": {
            "en": "A video tour of the site, and pages that resume after a break",
            "he": "סיור מודרך בווידאו באתר, ודפים שממשיכים אחרי הפסקה"
        },
        "items": [
            {
                "category": "feature",
                "apps": [
                    "web"
                ],
                "en": "A 25-minute video tour of the site's main features, in Hebrew with Hebrew and English subtitles, is divided into eight chapters on the Start page. Each chapter opens the video on YouTube at its place, and the home page and the Help Center link to it.",
                "he": "סיור מודרך בווידאו (25 דקות) בתכונות העיקריות של האתר, בעברית עם כתוביות בעברית ובאנגלית, מחולק לשמונה פרקים בדף \"התחילו כאן\". כל פרק פותח את הסרטון ב-YouTube במקומו, ודף הבית ומרכז העזרה מקשרים אליו."
            },
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "On the Start page, each route ends with the other two, so changing route no longer means scrolling back up.",
                "he": "בדף \"התחילו כאן\" כל מסלול מסתיים בשני המסלולים האחרים, כך שאין עוד צורך לגלול למעלה כדי להחליף מסלול."
            },
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "A page you come back to after a short break (a laptop that slept, a phone, a background tab) resumes where it was for up to 5 minutes instead of reloading, and it reconnects the moment you return.",
                "he": "דף שחוזרים אליו אחרי הפסקה קצרה (מחשב שנכנס למצב שינה, טלפון, לשונית ברקע) ממשיך מאותו מקום עד 5 דקות במקום להיטען מחדש, ומתחבר מחדש ברגע החזרה."
            },
            {
                "category": "fix",
                "apps": [
                    "web"
                ],
                "en": "The \"Connection lost\" notice is readable in the dark theme and in Hebrew on a Hebrew page. It is now one small line, shown only after 5 seconds without a connection.",
                "he": "ההודעה על אובדן החיבור קריאה בערכת הנושא הכהה ומופיעה בעברית בדף עברי. היא עכשיו שורה קטנה אחת, שמופיעה רק אחרי 5 שניות ללא חיבור."
            },
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "The search page's two filters that take words to exclude are named for the text they read: \"Exclude words in the text\" and \"Catalog description\".",
                "he": "שני המסננים בדף החיפוש שמקבלים מילים להחרגה נקראים לפי הטקסט שהם קוראים: \"החרג מילים בטקסט\" ו\"תיאור בקטלוג\"."
            },
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "The Joins Lab calls its search syntax Advanced, as the Search page does, and has the Search page's \"?\" guides beside Advanced and Regex.",
                "he": "מעבדת הצירופים קוראת לתחביר החיפוש שלה \"מתקדם\", כמו דף החיפוש, ולצד \"מתקדם\" ו\"ביטוי רגולרי\" יש בה את מדריכי ה-\"?\" של דף החיפוש."
            }
        ]
    },
    {
        "version": "12.1.1",
        "date": "2026-12-10",
        "apps": [
            "web"
        ],
        "title": {
            "en": "Parallels Search from a long page",
            "he": "חיפוש מקבילות מעמוד ארוך"
        },
        "items": [
            {
                "category": "fix",
                "apps": [
                    "web"
                ],
                "en": "Searching for parallels from a long page, in Browse or in Quick View, no longer ends on an error page: the page's whole text reaches Parallels Search.",
                "he": "חיפוש מקבילות מעמוד ארוך, מ\"עיון\" או מ\"מבט מהיר\", כבר אינו מסתיים בדף שגיאה: כל הטקסט של העמוד מגיע לחיפוש המקבילות."
            }
        ]
    },
    {
        "version": "12.1.0",
        "date": "2026-12-10",
        "apps": [
            "web"
        ],
        "title": {
            "en": "A navigation bar for Parallels Search results",
            "he": "סרגל ניווט בין תוצאות חיפוש המקבילות"
        },
        "items": [
            {
                "category": "feature",
                "apps": [
                    "web"
                ],
                "en": "A manuscript opened from Parallels Search shows a results bar, as one opened from Search does: arrows to the previous or next match and to the previous or next shelfmark, a count that opens the list of matches by shelfmark, and a way back to the results.",
                "he": "כתב יד שנפתח מחיפוש מקבילות מציג סרגל תוצאות, כמו כתב יד שנפתח מהחיפוש: חצים להתאמה הקודמת או הבאה ולמספר המדף הקודם או הבא, מונה שפותח את רשימת ההתאמות לפי מספרי מדף, ודרך חזרה לתוצאות."
            },
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "The language switch at the top of the page reads עברית or English, and a page Chrome translates into Hebrew opens in the site's own Hebrew.",
                "he": "מתג השפה בראש הדף מציג \"עברית\" או \"English\", ודף ש-Chrome מתרגם לעברית נפתח בעברית של האתר עצמו."
            },
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "Read through a browser's translation, the site keeps the manuscripts' text, shelfmarks, search snippets and the dictionaries' headwords and quotations as written.",
                "he": "בקריאה דרך תרגום הדפדפן, האתר משאיר כפי שנכתבו את טקסט כתבי היד, מספרי המדף, קטעי התוצאות, וערכי המילונים והציטוטים שבהם."
            }
        ]
    },
    {
        "version": "12.0.0",
        "date": "2026-12-09",
        "apps": [
            "web",
            "desktop"
        ],
        "title": {
            "en": "A lean, simple installer, a choice of data location, interface and search improvements",
            "he": "מתקין רזה ופשוט, בחירת מיקום נתונים, שיפורי ממשק וחיפוש"
        },
        "items": [
            {
                "category": "feature",
                "apps": [
                    "desktop"
                ],
                "en": "The installer holds the program only. At the first start one window brings the search index, the letter-level index for Parallels Search and the research data, ready to use and from one place: no separate download of the transcriptions and no building. The window shows where the data will be kept, and Change... keeps it on another drive. On a slow connection you can still build the indexes on your computer.",
                "he": "המתקין מכיל את התוכנה בלבד. בהפעלה הראשונה חלון אחד מביא את האינדקס לחיפוש, את האינדקס לחיפוש מקבילות ברמת האות ואת נתוני המחקר, מוכנים לשימוש וממקום אחד: בלי הורדה נפרדת של התעתיקים ובלי בנייה. החלון מראה היכן יישמרו הנתונים, ו\"שינוי...\" שומר אותם בכונן אחר. בחיבור איטי אפשר עדיין לבנות את האינדקסים במחשב."
            },
            {
                "category": "feature",
                "apps": [
                    "desktop"
                ],
                "en": "Settings → Data → Manage data... lists every database and index with its version and source, and can install, update, repair, check or remove each one. An update installs only after it is checked against a signed list.",
                "he": "הגדרות ← נתונים ← ניהול נתונים... מציג כל מאגר ואינדקס עם הגרסה והמקור, ומאפשר להתקין, לעדכן, לתקן, לבדוק או להסיר כל אחד. עדכון מותקן רק אחרי שנבדק מול רשימה חתומה."
            },
            {
                "category": "feature",
                "apps": [
                    "desktop"
                ],
                "en": "The letter-level index for Parallels Search can be downloaded instead of built on your computer; when it is missing, the program offers to download it.",
                "he": "את האינדקס לחיפוש מקבילות ברמת האות אפשר להוריד במקום לבנות במחשב; כשהוא חסר, התוכנה מציעה להוריד אותו."
            },
            {
                "category": "feature",
                "apps": [
                    "desktop"
                ],
                "en": "For a computer without internet, the research data is published as data-pack files on the Releases page: install them from a folder or a zip file, or put them beside Setup, and the first start shows where the data will be kept, then installs them.",
                "he": "למחשב בלי אינטרנט, נתוני המחקר מתפרסמים כקובצי חבילה בדף ההורדות: אפשר להתקין אותם מתיקייה או מקובץ zip, או לשים אותם ליד תוכנת ההתקנה, וההפעלה הראשונה מראה היכן יישמרו הנתונים ואז מתקינה אותם."
            },
            {
                "category": "feature",
                "apps": [
                    "desktop"
                ],
                "en": "The indexes and research data can be kept on any drive, not only the one the program is installed on. Settings → Data shows the folder, its size and the drive's free space, and Move to another drive... moves them there with your settings, lists and My Library, for example when drive C is full. When a drive has no room for a download or a build, the program offers the same move.",
                "he": "האינדקסים ונתוני המחקר יכולים להישמר בכל כונן, לא רק בזה שהתוכנה מותקנת בו. הגדרות ← נתונים מראה את התיקייה, את גודלה ואת המקום הפנוי בכונן, ו\"העברה לכונן אחר...\" מעביר אותם לשם יחד עם ההגדרות, הרשימות והספרייה המקומית – למשל כשכונן C מלא. כשאין בכונן מקום להורדה או לבנייה, התוכנה מציעה את אותה העברה."
            },
            {
                "category": "feature",
                "apps": [
                    "desktop"
                ],
                "en": "Help opens beside the program, which keeps working, with a table of contents, Find in Help (Ctrl+F), Back and Forward, and A− / A+ for the text size. Every tab has a ? that opens Help at its section, and F1 now works in Settings, the Joins Lab, the Fragment Puzzle, Pick from the shelf and Advanced Scoring.",
                "he": "העזרה נפתחת לצד התוכנה, שממשיכה לעבוד, עם תוכן עניינים, חיפוש בעזרה (Ctrl+F), חזרה וקדימה, ו-A− / A+ לגודל הטקסט. בכל לשונית יש \"?\" שפותח את העזרה בסעיף שלה, ו-F1 עובד עכשיו גם בהגדרות, במעבדת הצירופים, בפאזל הקטעים, ב\"בחירה מהמדף\" ובניקוד המתקדם."
            },
            {
                "category": "feature",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "A search that finds nothing says so, and offers the same query in another mode: Variants, Fuzzy, or the catalogue with its count. The offers follow the query (an English query gets the catalogue first), and include Advanced with # before the first word, so that word is found with a prefix too, and, for a pasted passage, Parallels Search. The ? of the search modes says when to choose each one.",
                "he": "חיפוש שלא מצא דבר אומר זאת, ומציע להריץ את אותה שאילתה במצב אחר: וריאנטים, מקורב, או הקטלוג, עם מספר התוצאות בו. ההצעות מותאמות לשאילתה (לשאילתה באנגלית הקטלוג מוצע ראשון), וביניהן גם מתקדם עם # לפני המילה הראשונה, כדי שתימצא גם עם תחיליות, ולקטע מודבק – חיפוש מקבילות. ה\"?\" של מצבי החיפוש אומר מתי כדאי לבחור בכל אחד מהם."
            },
            {
                "category": "improvement",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "Fewer search modes in the list, in two groups: Fuzzy (~) is now an option inside Variants, after the levels, and Regex an option inside Advanced, with a short guide to regular expressions (with Hebrew examples) in its ? and in Help. The signs ~ and /, links and saved searches still choose them. On the desktop, Variants starts at the Basic level, as on the website; a level you chose before is kept.",
                "he": "פחות מצבי חיפוש ברשימה, בשתי קבוצות: מקורב (~) הוא עכשיו אופציה בתוך וריאנטים, אחרי הרמות, וביטוי רגולרי – אופציה בתוך מתקדם, עם מדריך קצר לביטויים רגולריים (ודוגמאות בעברית) ב\"?\" שלו ובעזרה. הסימנים ~ ו-/, קישורים וחיפושים שמורים ממשיכים לבחור בהם. בתוכנה למחשב, וריאנטים מתחיל ברמה \"בסיסי\", כמו באתר; רמה שבחרתם קודם נשמרת."
            },
            {
                "category": "improvement",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "The Responsa search mode is now called Advanced, with the sign & (on the same key in Hebrew and English); R still works, and the query syntax is unchanged. On the website, Advanced Options is now More options.",
                "he": "מצב החיפוש \"פרויקט השו״ת\" נקרא עכשיו \"מתקדם\", עם הסימן & (באותו מקש במקלדת עברית ובאנגלית); גם R ממשיך לעבוד, ותחביר השאילתה לא השתנה. באתר, \"אפשרויות מתקדמות\" נקרא עכשיו \"אפשרויות נוספות\"."
            },
            {
                "category": "improvement",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "Fuzzy search (~) now finds more. Short words of one or two letters, such as על, are now found in their other spellings too: the same spellings that Variants search finds at the Maximum level. Before, a short word was found only exactly as typed.",
                "he": "החיפוש המקורב (~) מוצא עכשיו יותר. גם מילים קצרות, בנות אות אחת או שתיים (כמו \"על\"), נמצאות עכשיו בכתיבים אחרים שלהן: אותם כתיבים שמוצא חיפוש וריאנטים ברמה \"מרבי\". עד עכשיו מילה קצרה נמצאה רק בדיוק כפי שהוקלדה."
            },
            {
                "category": "improvement",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "The results line says how many shelfmarks the results are in (\"133 Results, in 113 shelfmarks\"), and the button beside it reads Search within the results. Counts of records say shelfmarks throughout, and one result is counted as one.",
                "he": "שורת התוצאות אומרת בכמה מספרי מדף הן נמצאות (\"133 תוצאות, ב־113 מספרי מדף\"), והכפתור שלידה נקרא \"חפש בתוך התוצאות\". ספירות של רשומות אומרות \"מספרי מדף\" בכל מקום, ותוצאה אחת נספרת כאחת."
            },
            {
                "category": "improvement",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "Advanced searches with AND or a line break are much faster, with the same results.",
                "he": "חיפושים במצב מתקדם עם AND או עם מעבר שורה מהירים בהרבה, עם אותן תוצאות."
            },
            {
                "category": "improvement",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "A maqaf, paseq or sof pasuq now separates two words in Parallels Search, so a pasted text with a maqaf finds the same phrase written with a space. My Library: run \"Re-index All\" once.",
                "he": "מקף, פסק וסוף פסוק מפרידים כעת בין שתי מילים בחיפוש מקבילות, כך שטקסט מודבק עם מקף מוצא את אותו צירוף שנכתב ברווח. \"הספרייה שלי\": יש להריץ פעם אחת \"אנדקס מחדש הכל\"."
            },
            {
                "category": "improvement",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "A query in English is searched as typed, in the transcriptions and the translations, without first asking where to search; when it finds nothing, the catalogue is offered first.",
                "he": "שאילתה באנגלית מחופשת כפי שהוקלדה, בתעתיקים ובתרגומים, בלי לשאול קודם היכן לחפש; כשהיא לא מוצאת דבר, הקטלוג מוצע ראשון."
            },
            {
                "category": "improvement",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "One name in both apps: Composition Search (desktop) and Find Parallels (website) are now Parallels Search.",
                "he": "שם אחד בשתי הגרסאות: \"חיפוש חיבורים\" (בתוכנה) ו\"מציאת מקבילות\" (באתר) נקראים עכשיו \"חיפוש מקבילות\"."
            },
            {
                "category": "improvement",
                "apps": [
                    "desktop"
                ],
                "en": "Settings has six tabs: General, Display, Search, Data, Indexes and About. The ⚙ beside the search box opens its Search tab, which replaces the Search Settings window: there you choose the defaults the program opens with (the search mode, the variants, the Parallels Search method), and Advanced variant settings... → Pairs at each level... lists the letter pairs each Variants level uses.",
                "he": "בחלון ההגדרות שש לשוניות: כללי, תצוגה, חיפוש, נתונים, אינדקסים ואודות. ⚙ שליד תיבת החיפוש פותח את לשונית \"חיפוש\", שבאה במקום חלון הגדרות החיפוש: שם בוחרים את ברירות המחדל שהתוכנה נפתחת בהן (מצב החיפוש, הווריאנטים, שיטת חיפוש המקבילות), ו\"הגדרות וריאנטים מתקדמות...\" ← \"הזוגות בכל רמה...\" מציג את זוגות האותיות שכל רמת וריאנטים משתמשת בהם."
            },
            {
                "category": "improvement",
                "apps": [
                    "desktop"
                ],
                "en": "Uninstalling asks whether to delete the downloaded research data too, also when it is kept on another drive (No by default); the first start speaks Setup's language.",
                "he": "הסרת התוכנה שואלת אם למחוק גם את נתוני המחקר שהורדו, גם כשהם שמורים בכונן אחר (ברירת המחדל: לא); ההפעלה הראשונה מדברת בשפה שנבחרה בהתקנה."
            },
            {
                "category": "fix",
                "apps": [
                    "desktop"
                ],
                "en": "The installed program shows translated manuscript titles.",
                "he": "התוכנה המותקנת מציגה את שמות כתבי היד מתורגמים."
            },
            {
                "category": "fix",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "A search pasted from a word processor, a web page or a PDF finds what the same words typed by hand find, even when the copy carries invisible marks.",
                "he": "חיפוש שהודבק ממעבד תמלילים, מדף אינטרנט או מ-PDF מוצא את מה שמוצאות אותן מילים בהקלדה, גם כשההעתקה נושאת סימנים בלתי נראים."
            },
            {
                "category": "fix",
                "apps": [
                    "web"
                ],
                "en": "Browse from a Parallels Search result opens the page that matched, not the first page.",
                "he": "מעבר לעיון מתוצאה של חיפוש מקבילות פותח את העמוד שנמצאה בו ההתאמה, ולא את העמוד הראשון."
            },
            {
                "category": "fix",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "Exports: \"Export selected\" in a Shelfmark, Title or Catalog search exports only the rows you ticked, and a list export that fails says so.",
                "he": "ייצוא: \"ייצוא הנבחרים\" בחיפוש לפי סימן מדף, כותר או קטלוג מייצא רק את השורות שסימנת, וייצוא רשימה שנכשל אומר זאת."
            },
            {
                "category": "fix",
                "apps": [
                    "desktop"
                ],
                "en": "Opening the Community tab no longer freezes the window while the server answers.",
                "he": "פתיחת לשונית הקהילה כבר לא מקפיאה את החלון בזמן שהשרת עונה."
            }
        ]
    },
    {
        "version": "11.6.1",
        "date": "2026-12-05",
        "apps": [
            "web",
            "desktop"
        ],
        "title": {
            "en": "Fixes in editions search and puzzle images",
            "he": "תיקונים בחיפוש במהדורות ובתמונות הפאזל"
        },
        "items": [
            {
                "category": "fix",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "With the scholarly transcriptions, a text that lies on several fragments is now found only on the fragment that holds the words searched for, so a library filter applies to the right fragment.",
                "he": "בחיפוש עם התעתיקים המדעיים, טקסט שמשתרע על כמה קטעים נמצא כעת רק בקטע שמכיל את המילים שחיפשת, כך שסינון לפי ספרייה חל על הקטע הנכון."
            },
            {
                "category": "fix",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "With the scholarly transcriptions, a match that runs on from one page into the next no longer hides another match on the next page.",
                "he": "בחיפוש עם התעתיקים המדעיים, התאמה שנמשכת מעמוד לעמוד הבא כבר אינה מסתירה התאמה נוספת בעמוד הבא."
            },
            {
                "category": "fix",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "Fragment Puzzle: saved and published puzzles show the images of their NLI fragments again, including puzzles saved before the National Library of Israel changed its image numbers.",
                "he": "פאזל קטעים: פאזלים שמורים ומפורסמים מציגים שוב את תמונות הקטעים מהספרייה הלאומית, גם כשנשמרו לפני שהספרייה הלאומית שינתה את מספור התמונות שלה."
            },
            {
                "category": "feature",
                "apps": [
                    "web"
                ],
                "en": "The website has a privacy policy, linked from the side menu.",
                "he": "באתר יש כעת מדיניות פרטיות, עם קישור בתפריט הצדדי."
            }
        ]
    },
    {
        "version": "11.6.0",
        "date": "2026-12-04",
        "apps": [
            "web",
            "desktop"
        ],
        "title": {
            "en": "Very short passages and marked words",
            "he": "קטעים קצרים מאוד ומילות זיהוי"
        },
        "items": [
            {
                "category": "feature",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "Letter-level search has a new Passage length choice, \"Also very short passages\", that also finds very short shared passages, such as short quotations and damaged parallels. Manuscripts found only this way appear in a group of their own, and further passages in manuscripts already listed appear under them.",
                "he": "בחיפוש ברמת האות נוספה ב\"אורך הקטע\" אפשרות חדשה, \"גם קטעים קצרים מאוד\", שמוצאת גם קטעים משותפים קצרים מאוד, כגון ציטוטים קצרים ומקבילות פגומות. כתבי יד שנמצאו רק כך מוצגים בקבוצה משלהם, וקטעים נוספים בכתבי יד שכבר מופיעים ברשימה מוצגים תחתיהם."
            },
            {
                "category": "feature",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "Marked words: mark a word or phrase unique to your text with an asterisk on each side, as in *word*. The search itself does not change, but a parallel with a marked word nearby shows it, and you can show only those parallels.",
                "he": "מילות זיהוי: סמנו מילה או ביטוי ייחודיים לטקסט שלכם בכוכבית משני צדדיהם, למשל *מילה*. החיפוש עצמו אינו משתנה, אך מקבילה שלידה נמצאה מילת זיהוי מציגה אותה, ואפשר להציג רק מקבילות כאלה."
            },
            {
                "category": "improvement",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "Composition Search at normal depth checks more candidates, and its results are more comprehensive.",
                "he": "הורחב מספר המועמדים לבדיקה בחיפושי חיבורים בעומק הרגיל, והתוצאות המתקבלות מקיפות יותר"
            },
            {
                "category": "improvement",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "\"Also short passages\" returns every manuscript that \"Normal passages\" returns for the same text, and more.",
                "he": "\"גם קטעים קצרים\" מחזיר את כל כתבי היד ש\"קטעים רגילים\" מחזיר לאותו טקסט, ועוד."
            },
            {
                "category": "improvement",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "The Quoted texts filter works better: it now also filters out (to the filtered list) manuscripts that match only a short quotation from the text you are searching for.",
                "he": "סינון מקורות מצוטטים פועל כעת בצורה טובה יותר והוא מסנן (ומעביר לנספח) גם כתבי יד שתואמים רק לציטוט קצר מתוך הטקסט שמחפשים."
            },
            {
                "category": "improvement",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "New \"(?)\" buttons give short explanations of the main features of the regular search and of Composition Search. Click them to learn more!",
                "he": "נוספו כפתורי \"(?)\" להסברים קצרים על תכונות מרכזיות בחיפוש הרגיל ובחיפוש החיבורים. לחצו עליהם כדי לקבל מידע!"
            }
        ]
    },
    {
        "version": "11.5.5",
        "date": "2026-12-02",
        "apps": [
            "web"
        ],
        "title": {
            "en": "Votes on discoveries",
            "he": "הצבעות על תגליות"
        },
        "items": [
            {
                "category": "fix",
                "apps": [
                    "web"
                ],
                "en": "The thumbs up and down under a community discovery work: the card shows the new numbers at once and highlights your own vote; pressing the same thumb again takes it back.",
                "he": "כפתורי ההצבעה בעד ונגד מתחת לתגלית של הקהילה פועלים: הכרטיס מציג מיד את המספרים החדשים ומסמן את ההצבעה שלך; לחיצה נוספת על אותו כפתור מבטלת אותה."
            },
            {
                "category": "fix",
                "apps": [
                    "web"
                ],
                "en": "The vote counts include every reader's votes.",
                "he": "מספרי ההצבעות כוללים את ההצבעות של כל הקוראים."
            }
        ]
    },
    {
        "version": "11.5.4",
        "date": "2026-12-02",
        "apps": [
            "web"
        ],
        "title": {
            "en": "Delete your own replies",
            "he": "מחיקת התגובות שלך"
        },
        "items": [
            {
                "category": "feature",
                "apps": [
                    "web"
                ],
                "en": "You can delete a reply you wrote under a community discovery, including an anonymous one; no one else sees the delete button.",
                "he": "אפשר למחוק תגובה שכתבת מתחת לתגלית של הקהילה, גם תגובה אנונימית; אף אחד אחר אינו רואה את כפתור המחיקה."
            },
            {
                "category": "fix",
                "apps": [
                    "web"
                ],
                "en": "A discovery's reply count updates as soon as a reply is posted or deleted.",
                "he": "מספר התגובות של תגלית מתעדכן מיד כשנשלחת או נמחקת תגובה."
            }
        ]
    },
    {
        "version": "11.5.3",
        "date": "2026-12-02",
        "apps": [
            "web"
        ],
        "title": {
            "en": "Replies to discoveries",
            "he": "תגובות לתגליות"
        },
        "items": [
            {
                "category": "fix",
                "apps": [
                    "web"
                ],
                "en": "Replies to community discoveries work: a signed-in reader can reply under a discovery, by name or anonymously, and an anonymous reply does not reveal its author.",
                "he": "אפשר להגיב על תגליות הקהילה: משתמש מחובר יכול להגיב מתחת לתגלית, בשמו או באנונימיות, ותגובה אנונימית אינה חושפת את כותבה."
            },
            {
                "category": "fix",
                "apps": [
                    "web"
                ],
                "en": "A discovery in the list shows how many replies it has, and replies that cannot be loaded say so instead of appearing to be none.",
                "he": "תגלית ברשימה מציגה את מספר התגובות שלה, וכשאי אפשר לטעון את התגובות, הדף אומר זאת במקום להציג שאין תגובות."
            },
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "For AI tools: research jobs and manuscript requests answer an error with the same message as the search API.",
                "he": "לכלי בינה מלאכותית: משימות מחקר ובקשות לפרטי כתב יד מחזירות בשגיאה את אותה הודעה כמו API החיפוש."
            }
        ]
    },
    {
        "version": "11.5.2",
        "date": "2026-11-30",
        "apps": [
            "web"
        ],
        "title": {
            "en": "Steadier service for AI tools",
            "he": "שירות יציב יותר לכלי בינה מלאכותית"
        },
        "items": [
            {
                "category": "fix",
                "apps": [
                    "web"
                ],
                "en": "AI assistants' searches are no longer turned away as busy while the server has room, and a busy answer says when to try again.",
                "he": "השרת אינו דוחה עוד חיפושים של עוזרי בינה מלאכותית בטענת עומס כשיש בו מקום, וכשהוא אכן עמוס, הוא אומר מתי לנסות שוב."
            },
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "For AI tools: more of the addresses they guess lead to the right place, among them the API documentation and a record page addressed by its shelfmark.",
                "he": "לכלי בינה מלאכותית: יותר מהכתובות שהם מנחשים מגיעות עכשיו ליעד, למשל תיעוד ה-API, או דף כתב יד שמבוקש לפי סימן המדף שלו."
            },
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "Library images now have a daily limit per visitor, far above what reading needs, which guards them against bulk downloading.",
                "he": "לתצלומי הספריות נקבעה מכסה יומית לכל מבקר, גבוהה בהרבה ממה שנדרש לקריאה, כדי להגן עליהם מפני הורדה המונית."
            }
        ]
    },
    {
        "version": "11.5.1",
        "date": "2026-11-30",
        "apps": [
            "web"
        ],
        "title": {
            "en": "Scholarly texts on the right page",
            "he": "תעתיקים מדעיים בעמוד הנכון"
        },
        "items": [
            {
                "category": "fix",
                "apps": [
                    "web"
                ],
                "en": "A search in the scholarly transcriptions and translations names a page only when the text is on it; where the page is not known, the result says so.",
                "he": "חיפוש בתעתיקים המדעיים ובתרגומים מציין עמוד רק כשהטקסט נמצא בו, וכשהעמוד אינו ידוע, התוצאה אומרת זאת."
            },
            {
                "category": "fix",
                "apps": [
                    "web"
                ],
                "en": "For AI tools: when a result's page is identified, its excerpt quotes that page's text; the research skill's scripts run on Windows and link to the text that matched.",
                "he": "לכלי בינה מלאכותית: כשהעמוד של תוצאה מזוהה, הקטע המצוטט בה לקוח מהטקסט של אותו עמוד. הסקריפטים של מיומנות המחקר פועלים ב-Windows ומקשרים לטקסט שנמצא."
            }
        ]
    },
    {
        "version": "11.5.0",
        "date": "2026-11-29",
        "apps": [
            "web",
            "desktop"
        ],
        "title": {
            "en": "Search the translations",
            "he": "חיפוש בתרגומים"
        },
        "items": [
            {
                "category": "feature",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "You can now also search the English and Hebrew translations of the Friedberg Genizah Project and the Princeton Geniza Project. In the Transcriptions selector you can choose what to search; \"All\" searches the translations too.",
                "he": "ניתן לחפש כעת גם בתרגומים לאנגלית ולעברית של פרויקט הגניזה של פרידברג ושל פרויקט הגניזה של פרינסטון. בבורר התעתיקים ניתן לבחור באיזה מידע לחפש. \"הכל\" מחפש גם בתרגומים."
            },
            {
                "category": "feature",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "A search typed in English offers to search the catalogue records or the translations.",
                "he": "משתמש שהקליד מחרוזת חיפוש באנגלית מקבל הצעה לחפש ברשומות הקטלוג או בתרגומים."
            },
            {
                "category": "feature",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "A new result filter, \"Matched in\", shows the results by where they matched: the automatic transcription, a scholarly transcription or a translation.",
                "he": "מסנן תוצאות חדש, \"מקורות ההתאמה\", מאפשר למשתמש להציג את התוצאות לפי מקורן: התעתיק האוטומטי, תעתיק מדעי או תרגום."
            },
            {
                "category": "improvement",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "The result filters Prints, PGP, Scholarly transcriptions and Matched in show beside each choice how many results it includes.",
                "he": "מסנני התוצאות \"דפוסים\", PGP, \"תעתיקים מדעיים\" ו\"מקורות ההתאמה\" מציגים ליד כל אפשרות כמה תוצאות היא כוללת."
            },
            {
                "category": "feature",
                "apps": [
                    "web"
                ],
                "en": "A page's plain page now shows every text of that page: the scholarly transcriptions and translations, each with its credit, then the automatic transcription. A new plain page gives the whole manuscript's text, and a text that belongs to a join or to a whole document says so.",
                "he": "רשומת הטקסט הפשוט של עמוד מציגה עכשיו את כל הטקסטים של העמוד: התעתיקים המדעיים והתרגומים, כל אחד עם הקרדיט שלו, ואחריהם התעתיק האוטומטי. רשומה חדשה נותנת את הטקסט של כתב היד כולו, וטקסט של צירוף או של מסמך שלם מצוין ככזה."
            },
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "An Oxford manuscript's plain page names its part in the Bodleian catalogue, with its number in the Neubauer-Cowley catalogue and the part's other leaves. Every plain page lists the manuscript's numbers in the printed catalogues.",
                "he": "רשומת הטקסט הפשוט של כתב יד מאוקספורד מציינת את החלק שלו בקטלוג הבודליאנה, עם מספרו בקטלוג נויבאואר-קאולי ועם שאר הדפים של אותו חלק. בכל רשומה מופיעים מספרי כתב היד בקטלוגים המודפסים."
            },
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "A Bodleian shelfmark written as the literature cites it (Bodl. MS Heb. e. 25, fol. 5) finds its manuscript on Browse, in the Joins Lab and in the API's shelfmark search.",
                "he": "מספר מדף של הבודליאנה בכתיב המקובל בספרות המחקר (Bodl. MS Heb. e. 25, fol. 5) מוצא את כתב היד בדף העיון, במעבדת הצירופים ובחיפוש מספר המדף של ה-API."
            },
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "The API lists the languages of a Princeton Geniza Project document by name, and says when a text belongs to a join, with the join's fragments.",
                "he": "ה-API מפרט את השפות של מסמך בפרויקט הגניזה של פרינסטון בשמותיהן, ומציין מתי טקסט שייך לצירוף, עם קטעי הצירוף."
            },
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "The Cairo Genizah research skill for AI assistants is brought up to date with the API and the plain pages: the scholarly transcriptions and translations, the catalogue search and the search by a manuscript's features.",
                "he": "מיומנות המחקר בגניזה לעוזרי AI עודכנה לפי ה-API ורשומות הטקסט הפשוט: התעתיקים המדעיים והתרגומים, חיפוש הקטלוג והחיפוש לפי מאפייני כתב היד."
            }
        ]
    },
    {
        "version": "11.4.0",
        "date": "2026-11-29",
        "apps": [
            "web",
            "desktop"
        ],
        "title": {
            "en": "PGP data refresh and smoother desktop searching",
            "he": "נתוני PGP מעודכנים וחיפוש חלק יותר בתוכנה"
        },
        "items": [
            {
                "category": "improvement",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "Princeton Geniza Project data updated: 37,029 documents, 387 of them new and 2,787 revised. 45 more documents are now joins (1,766 in all), 109 more have a transcription and 60 more a translation.",
                "he": "נתוני פרויקט הגניזה של פרינסטון עודכנו: 37,029 מסמכים, מהם 387 חדשים ו-2,787 שעודכנו. 45 מסמכים נוספים הם עכשיו צירופים (1,766 בסך הכול), ל-109 מסמכים נוספים יש תעתיק ול-60 תרגום."
            },
            {
                "category": "feature",
                "apps": [
                    "web"
                ],
                "en": "Each manuscript now has a plain page in English with its catalogue details and their sources, and each transcribed page has a page of its own with its text. They are made for AI assistants and are easy for people to read; on Browse, the \"Plain record\" link leads to them.",
                "he": "לכל כתב יד יש עכשיו רשומת טקסט פשוט באנגלית ובה פרטי הקטלוג שלו ומקורותיהם, ולכל עמוד מתועתק יש רשומה משלו עם הטקסט שלו. הרשומות מיועדות לעוזרי AI וקלות לקריאה גם לבני אדם; בדף העיון מוביל אליהן הקישור \"Plain record\"."
            },
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "Lewis-Gibson shelfmarks written as libraries write them find their manuscript on Browse and in the API's shelfmark search.",
                "he": "מספרי מדף של אוסף לואיס-גיבסון בכתיב של הספריות מוצאים את כתב היד בדף העיון ובחיפוש מספר המדף של ה-API."
            },
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "The AI tools page and /llms.txt list the exact addresses for AI agents and scripts: the plain pages, the JSON routes and the MCP server.",
                "he": "עמוד כלי ה־AI והקובץ ‎/llms.txt מפרטים את הכתובות המדויקות לסוכני AI ולסקריפטים: רשומות הטקסט הפשוט, נתיבי ה-JSON ושרת ה-MCP."
            },
            {
                "category": "improvement",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "A catalogue record taken from a book names the book (its authors, title, volume and year) instead of \"Books\", and the Hebrew names of Cambridge's catalogues say they are Cambridge's.",
                "he": "רשומת קטלוג שנלקחה מספר מציינת את הספר (מחבריו, שמו, הכרך והשנה) במקום \"ספרים\", ושמות הקטלוגים של קיימברידג' בעברית מציינים שהם של קיימברידג'."
            },
            {
                "category": "fix",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "The Katz Center's scans show again on transcribed pages, and Add to Puzzle brings the page's own image, also in a later volume.",
                "he": "הסריקות של מרכז כ״ץ מוצגות שוב בעמודים מתועתקים, ו\"הוסף לפאזל\" מביא את התמונה של העמוד עצמו, גם בכרך מאוחר יותר."
            },
            {
                "category": "improvement",
                "apps": [
                    "desktop"
                ],
                "en": "The Search tab's filters, counts and Export cover all the results, not only the rows loaded so far.",
                "he": "הסינונים, הספירות והייצוא בלשונית החיפוש חלים על כל התוצאות, לא רק על השורות שנטענו עד כה."
            },
            {
                "category": "feature",
                "apps": [
                    "desktop"
                ],
                "en": "A large export runs in the background, with progress and Cancel, and the window stays usable.",
                "he": "ייצוא גדול רץ ברקע, עם התקדמות וכפתור ביטול, והחלון נשאר זמין."
            },
            {
                "category": "fix",
                "apps": [
                    "desktop"
                ],
                "en": "Stop, New and Close no longer freeze the window, in the Search tab and in the Composition Search tab; results found so far stay on screen.",
                "he": "\"עצור\", \"חדש\" וסגירת החלון כבר אינם מקפיאים אותו, בלשונית החיפוש ובלשונית חיפוש החיבורים; התוצאות שנמצאו עד כה נשארות."
            },
            {
                "category": "improvement",
                "apps": [
                    "desktop"
                ],
                "en": "The Search tab and the Composition Search tab each keep their own Focus Search.",
                "he": "ללשונית החיפוש וללשונית חיפוש החיבורים יש כל אחת \"מקד חיפוש\" משלה."
            },
            {
                "category": "fix",
                "apps": [
                    "desktop"
                ],
                "en": "The row numbers beside a filtered results table count the shown rows only.",
                "he": "מספרי השורות לצד טבלת תוצאות מסוננת סופרים רק את השורות המוצגות."
            },
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "Browse's list of search results shows the beginning of each title, and reads well in the dark theme.",
                "he": "ברשימת תוצאות החיפוש בדף העיון מוצגת תחילת הכותרת של כל תוצאה, והיא קריאה גם בערכת הנושא הכהה."
            },
            {
                "category": "fix",
                "apps": [
                    "desktop"
                ],
                "en": "In PGP tag results, the fragments of a joined document appear together, each labelled with its document and place.",
                "he": "בתוצאות לפי תגית PGP, הקטעים של מסמך מצורף מופיעים יחד, וכל אחד מסומן במסמך ובמקומו בו."
            },
            {
                "category": "improvement",
                "apps": [
                    "desktop"
                ],
                "en": "The app's libraries are updated to their current secure versions.",
                "he": "הספריות שהתוכנה משתמשת בהן עודכנו לגרסאותיהן המאובטחות."
            }
        ]
    },
    {
        "version": "11.3.0",
        "date": "2026-11-26",
        "apps": [
            "web"
        ],
        "title": {
            "en": "Security updates and fixes",
            "he": "עדכוני אבטחה ותיקונים"
        },
        "items": [
            {
                "category": "feature",
                "apps": [
                    "web"
                ],
                "en": "A manuscript opened from a search result shows a bar to the other results: previous and next, and a list of all the results with their shelfmarks and the words found.",
                "he": "כתב יד שנפתח מתוצאת חיפוש מציג פס אל שאר התוצאות: הקודמת והבאה, ורשימה של כל התוצאות עם מספרי המדף והמילים שנמצאו."
            },
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "The website's libraries are updated to their current secure versions.",
                "he": "הספריות שהאתר משתמש בהן עודכנו לגרסאותיהן המאובטחות."
            },
            {
                "category": "fix",
                "apps": [
                    "web"
                ],
                "en": "In PGP tag results, the fragments of a joined document appear together, each labelled with its document and place.",
                "he": "בתוצאות לפי תגית PGP, הקטעים של מסמך מצורף מופיעים יחד, וכל אחד מסומן במסמך ובמקומו בו."
            },
            {
                "category": "fix",
                "apps": [
                    "web"
                ],
                "en": "New Search after a Title or Catalogue search no longer leaves their switches showing.",
                "he": "חיפוש חדש אחרי חיפוש בכותרת או בקטלוג כבר אינו משאיר את המתגים שלהם."
            }
        ]
    },
    {
        "version": "11.2.0",
        "date": "2026-11-25",
        "apps": [
            "web",
            "desktop"
        ],
        "title": {
            "en": "Quick look and faster search",
            "he": "מבט מהיר וחיפוש מהיר יותר"
        },
        "items": [
            {
                "category": "feature",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "Quick look in Pick from the shelf: press Q on a shelfmark, or the full-screen button under its image, to see its image filling the window. The arrows move to the next or previous shelfmark, on along the shelf; Space chooses it and Enter opens it.",
                "he": "מבט מהיר בבחירה מהמדף: הקישו Q על מספר מדף, או לחצו על כפתור המסך המלא שמתחת לתמונה, כדי לראות את התמונה שלו על כל החלון. החיצים עוברים למספר המדף הבא או הקודם וממשיכים לאורך המדף; רווח בוחר בו ו-Enter פותח אותו."
            },
            {
                "category": "improvement",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "Search results appear while the search is still running, also when it searches the scholarly transcriptions together with the automatic ones and in Responsa search, and the full list comes sooner.",
                "he": "תוצאות החיפוש מופיעות עוד בזמן שהחיפוש רץ, גם כשמחפשים בתעתיקים המדעיים יחד עם האוטומטיים וגם בחיפוש שו\"ת, והרשימה המלאה מגיעה מהר יותר."
            },
            {
                "category": "improvement",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "In Pick from the shelf, the details can be hidden to give the thumbnails room, and there is an Extra large size. The details show the manuscript's other images, zoom and rotate, and one box chooses all of a join's partners.",
                "he": "בבחירה מהמדף אפשר להסתיר את הפרטים כדי לפנות מקום לתמונות הממוזערות, ויש גודל חדש, \"גדול מאוד\". הפרטים מציגים את שאר התמונות של כתב היד, הגדלה וסיבוב, ותיבה אחת בוחרת את כל השותפים לצירוף."
            },
            {
                "category": "improvement",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "The keyboard in Pick from the shelf works the same in both apps, and each button shows its key when you point at it. On the website, W opens Pick from the shelf from any page.",
                "he": "המקלדת בבחירה מהמדף פועלת באותו אופן באתר ובתוכנה, וכל כפתור מציג את המקש שלו כשמצביעים עליו. באתר, W פותח את הבחירה מהמדף מכל עמוד."
            },
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "The Search API answers searches of common words faster.",
                "he": "ממשק החיפוש (API) עונה מהר יותר על חיפוש של מילים נפוצות."
            },
            {
                "category": "fix",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "In Pick from the shelf, the images of the National Library of Russia show in the desktop app too, and a microfilm's thumbnail is a page of the manuscript rather than its START frame.",
                "he": "בבחירה מהמדף, התמונות של הספרייה הלאומית של רוסיה מוצגות גם בתוכנה, והתמונה הממוזערת של מיקרופילם היא עמוד מכתב היד ולא מסגרת ה-START שלו."
            },
            {
                "category": "fix",
                "apps": [
                    "desktop"
                ],
                "en": "The Reading Desk opened for a PGP document shows that document's own edition once, instead of an edition under every fragment, sometimes another document's.",
                "he": "שולחן העיון שנפתח עבור מסמך PGP מציג את המהדורה של המסמך עצמו פעם אחת, במקום מהדורה מתחת לכל קטע, שלפעמים הייתה של מסמך אחר."
            },
            {
                "category": "fix",
                "apps": [
                    "web"
                ],
                "en": "In the Search API, a parallel found across a page break points to the page where it starts.",
                "he": "בממשק החיפוש (API), מקבילה שנמצאה על פני מעבר עמוד מפנה לעמוד שבו היא מתחילה."
            }
        ]
    },
    {
        "version": "11.1.0",
        "date": "2026-11-24",
        "apps": [
            "web",
            "desktop"
        ],
        "title": {
            "en": "Fixes and improvements",
            "he": "תיקונים ושיפורים"
        },
        "items": [
            {
                "category": "improvement",
                "apps": [
                    "desktop"
                ],
                "en": "A faster start: the program starts faster, and the state you were in (a search or browsing a manuscript) is restored more quickly.",
                "he": "פתיחה מהירה יותר: התוכנה עולה מהר יותר, ושחזור המצב שהייתם בו (חיפוש או עיון בכתב יד) מתבצע במהירות רבה יותר."
            },
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "On a phone: Browse shows the image on the first screen, the Reading Desk shows the image or the text at the full width of the screen, and Pick from the shelf gives its list the whole screen.",
                "he": "בטלפון: בעיון לפי מספר מדף התמונה מופיעה כבר במסך הראשון, שולחן העיון מציג תמונה או טקסט ברוחב המסך, ובבחירה מהמדף הרשימה תופסת את כל המסך."
            },
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "A- / A+ beside the text set its size, on Browse, in Full Manuscript View and in the Reading Desk. The size you choose is kept.",
                "he": "A- / A+ ליד הטקסט קובעים את גודלו, בעיון לפי מספר מדף, בתצוגת כתב יד מלא ובשולחן העיון. הגודל שבחרתם נשמר."
            },
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "Beside the text: Copy text (with the page's citation), Print, Edit and Send Comment. Print can print the page's image and text, its image alone, its text alone, or the text of every page. Copy shelfmark and Share are on the shelfmark's card.",
                "he": "ליד הטקסט: \"העתק טקסט\" (עם ההפניה לעמוד), הדפסה, עריכה ו\"שלח הערה\". אפשר להדפיס את התמונה והטקסט של העמוד, את התמונה בלבד, את הטקסט בלבד, או את הטקסט של כל העמודים. \"העתק מספר מדף\" ו\"שתף\" נמצאים בכרטיס של מספר המדף."
            },
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "The version chooser heads the text, and a click on it opens the list of versions.",
                "he": "בחירת הגרסה נמצאת בראש הטקסט, ולחיצה עליה פותחת את רשימת הגרסאות."
            },
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "A shelfmark clicked in the Reading Desk opens in Browse, and \"Back to the Reading Desk\" brings the desk back as it was.",
                "he": "לחיצה על מספר מדף בשולחן העיון פותחת אותו בעיון לפי מספר מדף, ו\"חזרה לשולחן העיון\" מחזירה את השולחן כפי שהיה."
            },
            {
                "category": "fix",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "The credit under an image names the source the image came from.",
                "he": "הקרדיט שמתחת לתמונה מציין את המקור שממנו הגיעה התמונה."
            },
            {
                "category": "fix",
                "apps": [
                    "desktop"
                ],
                "en": "A Reading Desk left open comes back on the next start, as you left it.",
                "he": "שולחן עיון שהשארתם פתוח חוזר בפתיחה הבאה של התוכנה, כפי שהשארתם אותו."
            },
            {
                "category": "fix",
                "apps": [
                    "desktop"
                ],
                "en": "In the Reading Desk, the image button (🖼) shows and hides the desk's images.",
                "he": "בשולחן העיון, כפתור התמונה (🖼) מציג ומסתיר את תמונות השולחן."
            },
            {
                "category": "fix",
                "apps": [
                    "web"
                ],
                "en": "Choosing several manuscripts from the home page or the header opens all of them in the Reading Desk.",
                "he": "בחירת כמה כתבי יד מדף הבית או מהכותרת פותחת את כולם בשולחן העיון."
            },
            {
                "category": "fix",
                "apps": [
                    "web"
                ],
                "en": "\"View All Fragments\" in a join's details opens every fragment of the join, the one you opened it from included.",
                "he": "\"הצג את כל הקטעים\" בפרטי צירוף פותח את כל קטעי הצירוף, כולל הקטע שממנו פתחתם."
            },
            {
                "category": "fix",
                "apps": [
                    "web"
                ],
                "en": "A correction draft stays with the page it was written on, also when you turn the page before saving it.",
                "he": "טיוטת תיקון נשארת עם העמוד שבו נכתבה, גם כשעוברים עמוד לפני ששומרים אותה."
            },
            {
                "category": "fix",
                "apps": [
                    "web"
                ],
                "en": "The Fragment Puzzle: the toolbars keep their height in a small window, the canvas fills its room, and a Back button returns to the page you came from.",
                "he": "פאזל הקטעים: סרגלי הכלים שומרים על גובהם גם בחלון קטן, משטח העבודה ממלא את מקומו, וכפתור \"חזרה\" מחזיר לדף שממנו הגעתם."
            },
            {
                "category": "fix",
                "apps": [
                    "web"
                ],
                "en": "In the dark theme, the bibliography windows and the image source buttons are readable.",
                "he": "בערכת הצבעים הכהה, חלונות הביבליוגרפיה וכפתורי מקור התמונה קריאים."
            }
        ]
    },
    {
        "version": "11.0.0",
        "date": "2026-11-22",
        "apps": [
            "web",
            "desktop"
        ],
        "title": {
            "en": "Pick from the shelf",
            "he": "בחירה מהמדף"
        },
        "items": [
            {
                "category": "feature",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "Pick from the shelf: find a manuscript where it stands on its library's shelf — library, collection, volume, shelfmark — with counts and a filter in every column. It opens from Browse, from the header's go-to box on the website, from Go to in the desktop app (Ctrl+G), and wherever a page asks for a manuscript; in the desktop app Ctrl+W opens it from anywhere.",
                "he": "בחירה מהמדף: מצאו כתב יד במקומו על מדף הספרייה – ספרייה, אוסף, כרך, מספר מדף – עם מספרים ותיבת סינון בכל עמודה. אפשר לפתוח אותה מהעיון לפי מספר מדף, מתיבת המעבר שבכותרת האתר, מחלון \"מעבר אל\" בתוכנה (Ctrl+G) ומכל מקום שבו בוחרים כתב יד; בתוכנה Ctrl+W פותח אותה מכל מקום."
            },
            {
                "category": "feature",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "Look before you open: a click on a shelfmark shows its details beside the shelf — its image, its title and the first pages of its text, how many pages have text, its catalogue and bibliography entries, scholarly transcriptions, joins, and links to the library's own viewer (such as the Cambridge Digital Library and Manchester). A join's shelfmark takes you to it on the shelf.",
                "he": "הצצה לפני פתיחה: לחיצה על מספר מדף מציגה את פרטיו לצד המדף – התמונה, הכותרת ותחילת הטקסט, כמה עמודים יש בו עם טקסט, רשומות הקטלוג והביבליוגרפיה, תעתיקים מדעיים, צירופים וקישורים לאתר הספרייה (כמו הספרייה הדיגיטלית של קיימברידג' ומנצ'סטר). לחיצה על מספר המדף של צירוף מעבירה אליו על המדף."
            },
            {
                "category": "feature",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "Signs on the shelfmarks show which manuscripts the Princeton Geniza Project knows, which have a scholarly transcription and which have joins.",
                "he": "סימנים ליד מספרי המדף מראים אילו כתבי יד מוכרים לפרויקט הגניזה של פרינסטון, לאילו יש תעתיק מדעי ולאילו יש צירופים."
            },
            {
                "category": "feature",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "Several at once: tick shelfmarks, or a whole volume with Select all, and open them together in the Reading Desk, add them to a list or to the Fragment Puzzle, join several fragments in one new join, or exclude them from a search.",
                "he": "כמה בבת אחת: סמנו מספרי מדף, או כרך שלם ב\"בחירת הכל\", ופתחו אותם יחד בשולחן העיון, הוסיפו אותם לרשימה או לפאזל הקטעים, צרפו כמה קטעים בצירוף חדש אחד, או החריגו אותם מחיפוש."
            },
            {
                "category": "feature",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "See the shelfmarks of the shelf as a list, a table or thumbnails. The table shows each one's title, a line of its text, its subject, its pages, and whether it is printed, known to PGP or has a scholarly edition; the thumbnails come in three sizes. In the table and the thumbnails the shelfmarks take most of the window.",
                "he": "אפשר לראות את מספרי המדף כרשימה, כטבלה או בתמונות ממוזערות. הטבלה מציגה לכל אחד את הכותרת, שורה מהטקסט, הנושא, מספר העמודים, והאם הוא דפוס, מוכר ל-PGP או שיש לו מהדורה מדעית; התמונות הממוזערות מוצגות בשלושה גדלים. בטבלה ובתמונות הממוזערות מספרי המדף תופסים את רוב החלון."
            },
            {
                "category": "feature",
                "apps": [
                    "desktop"
                ],
                "en": "A new Reading Desk, like the website's: see the fragments one at a time, with a strip of thumbnails and the text of the fragment shown beside it, in the version you choose; all the images together; or the join's puzzles one under another (\"Puzzle images\"), each with Open in Puzzle, and New Puzzle to arrange another. Fragments can be moved up or down, and each image has its own adjustments.",
                "he": "שולחן עיון חדש, כמו באתר: ראו את הקטעים תמונה אחת בכל פעם, עם פס של תמונות מוקטנות והטקסט של הקטע המוצג לצידן, בגרסה שתבחרו; את כל התמונות יחד; או את הפאזלים של הצירוף זה מתחת לזה (\"תמונות פאזל\"), לכל אחד \"פתח בפאזל\", ו\"פאזל חדש\" לסידור פאזל נוסף. אפשר להזיז קטעים למעלה ולמטה, ולכל תמונה התאמות משלה."
            },
            {
                "category": "improvement",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "Browse shows where a manuscript stands on the shelf, and Previous / Next manuscript follow the shelf, across volumes and collections.",
                "he": "העיון לפי מספר מדף מראה היכן כתב היד עומד על המדף, ו\"כתב היד הקודם\" ו\"כתב היד הבא\" עוברים לפי סדר המדף, גם בין כרכים ואוספים."
            },
            {
                "category": "improvement",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "Images from the Katz Center, and links to each leaf, part and volume at the Bodleian.",
                "he": "תמונות ממרכז כ\"ץ, וקישורים לכל דף, חלק וכרך בספרייה הבודליאנית."
            },
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "The Reading Desk shows all the puzzles of a join, one under another (\"Puzzle images\"); fragments can be moved up or down; and every image has a menu of its links.",
                "he": "שולחן העיון מציג את כל הפאזלים של צירוף, זה מתחת לזה (\"תמונות פאזל\"); אפשר להזיז קטעים למעלה ולמטה; ולכל תמונה יש תפריט של הקישורים שלה."
            },
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "Manuscript images on Browse appear sooner: the library's own image from the start, a quick preview for every library, and the sharp image on its way at once.",
                "he": "תמונות כתבי היד בעיון לפי מספר מדף מופיעות מהר יותר: התמונה של הספרייה עצמה מההתחלה, תצוגה מקדימה מהירה לכל ספרייה, והתמונה החדה נטענת מיד."
            },
            {
                "category": "improvement",
                "apps": [
                    "desktop"
                ],
                "en": "Faster browsing from manuscript to manuscript: the program prepares the next manuscripts while you read, and keeps the ones you have already viewed.",
                "he": "שיפור במהירות התגובה בדפדוף בכתבי היד: התוכנה מכינה את כתבי היד הבאים בזמן שאתם קוראים, ושומרת את אלה שכבר צפיתם בהם."
            },
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "The theme button in the header switches between light and dark in one click.",
                "he": "כפתור ערכת הצבעים בכותרת עובר בין בהיר לכהה בלחיצה אחת."
            },
            {
                "category": "fix",
                "apps": [
                    "web"
                ],
                "en": "On Browse, the image stays in full screen when you turn the page.",
                "he": "בעיון לפי מספר מדף, התמונה נשארת במסך מלא כשעוברים עמוד."
            },
            {
                "category": "fix",
                "apps": [
                    "desktop"
                ],
                "en": "A fragment chosen from a list for a join is joined by its own record, also when two records share its shelfmark.",
                "he": "קטע שנבחר מרשימה לצירוף מצורף לפי הרשומה שלו, גם כשלשתי רשומות יש אותו מספר מדף."
            }
        ]
    },
    {
        "version": "10.1.0",
        "date": "2026-11-19",
        "apps": [
            "web",
            "desktop"
        ],
        "title": {
            "en": "Search the catalogue information",
            "he": "חיפוש במידע הקטלוגי"
        },
        "items": [
            {
                "category": "feature",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "Search the catalogue information about the manuscripts: the FJMS catalogue, the PGP descriptions and the library titles, in Hebrew and English, with their automatic translations. Choose Catalog search, or type % and a space. Each result shows the catalogue text that matched and its source.",
                "he": "חפשו במידע הקטלוגי על כתבי היד: קטלוג FJMS, תיאורי PGP וכותרות הספריות, בעברית ובאנגלית, יחד עם התרגומים האוטומטיים שלהם. בחרו בחיפוש \"קטלוג\" או הקלידו % ורווח. כל תוצאה מציגה את הטקסט מהקטלוג שבו נמצאה ההתאמה ואת מקורו."
            },
            {
                "category": "feature",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "When you open a manuscript from a Catalog search, you see the catalogue records where your words were found, with the words marked, notes and colophons included.",
                "he": "כשפותחים כתב יד מחיפוש קטלוג, מוצגות רשומות הקטלוג שבהן נמצאו המילים, והמילים מסומנות, כולל הערות וקולופונים."
            },
            {
                "category": "feature",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "Fuzzy search, in Title and Catalog search, also finds plene and defective spellings, and close spellings in Latin letters (Saadia, Saadya). In Title search, the words can appear anywhere in the title, in any order.",
                "he": "חיפוש מקורב, בחיפוש כותרת ובחיפוש קטלוג, מוצא גם כתיב מלא וחסר, וכתיב קרוב באותיות לטיניות (Saadia, Saadya). בחיפוש כותרת המילים יכולות להופיע בכל מקום בכותרת ובכל סדר."
            },
            {
                "category": "improvement",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "When a text search finds nothing, it offers the manuscripts whose catalogue information mentions your words. On the website, a search in Latin letters goes to the catalogue information.",
                "he": "חיפוש טקסט שלא מצא תוצאות מציע את כתבי היד שהמידע הקטלוגי עליהם מזכיר את המילים. באתר, חיפוש באותיות לטיניות נעשה במידע הקטלוגי."
            },
            {
                "category": "improvement",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "The search box says what to type in each search mode, with an example that changes each time.",
                "he": "תיבת החיפוש אומרת מה להקליד בכל סוג חיפוש, עם דוגמה שמתחלפת בכל פעם."
            },
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "The Reading Desk shows a document that lies on several fragments as one text: its own edition, whole, beside the images. The images can be seen one at a time, all together, or, for a saved join, assembled.",
                "he": "שולחן העיון מציג מסמך שמפוזר על כמה קטעים כטקסט אחד: המהדורה שלו, במלואה, לצד התמונות. אפשר לראות את התמונות אחת-אחת, את כולן יחד, או, לצירוף שנשמר, מורכבות."
            },
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "Fragment Puzzle: full screen, Open in Puzzle for a whole join, and an exported picture that holds exactly what is on screen. Flipping the puzzle keeps every crop and place.",
                "he": "פאזל קטעים: מסך מלא, פתיחת צירוף שלם בפאזל, ותמונה מיוצאת שמכילה בדיוק את מה שעל המסך. היפוך הפאזל שומר על כל חיתוך ומקום."
            },
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "Images turn freely at every screen width, from -180° to 180°, under Image adjustments.",
                "he": "סיבוב חופשי של התמונה בכל רוחב מסך, מ-180°- עד 180°, תחת \"כוונון תמונה\"."
            },
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "The search page's buttons are clearer, Filter Results and Export sit over the results, and a search of only the scholarly or only the automatic transcriptions says so, with a button to search them all.",
                "he": "הכפתורים בעמוד החיפוש ברורים יותר, \"סנן תוצאות\" ו\"ייצוא\" נמצאים מעל התוצאות, וחיפוש בתעתיקים המדעיים בלבד או באוטומטיים בלבד אומר זאת, עם כפתור לחיפוש בכולם."
            },
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "The search boxes on the home page and in the header take the search-mode signs too: $ and a space opens a Title search, % a Catalog search, and so on.",
                "he": "תיבות החיפוש בדף הבית ובכותרת מקבלות גם הן את סימני סוג החיפוש: $ ורווח פותחים חיפוש כותרת, % חיפוש קטלוג, וכן הלאה."
            },
            {
                "category": "fix",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "Title search now finds abbreviations (רי\"ד), whichever quote mark the title uses.",
                "he": "חיפוש כותרת מוצא כעת ראשי תיבות (רי\"ד), בכל סוג של גרשיים."
            },
            {
                "category": "fix",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "A search that starts with R (such as Rashi) is no longer treated as a Responsa search: R starts one only with a space after it.",
                "he": "חיפוש שמתחיל ב-R (כמו Rashi) כבר לא נחשב לחיפוש שו\"ת: R פותח חיפוש שו\"ת רק כשאחריו רווח."
            },
            {
                "category": "fix",
                "apps": [
                    "desktop"
                ],
                "en": "PGP Tags mode can be left again from the search-mode list.",
                "he": "אפשר שוב לצאת ממצב תגיות PGP דרך רשימת סוגי החיפוש."
            }
        ]
    },
    {
        "version": "10.0.2",
        "date": "2026-11-17",
        "apps": [
            "web"
        ],
        "title": {
            "en": "Each text shown once, in any order",
            "he": "כל טקסט פעם אחת, בכל סדר"
        },
        "items": [
            {
                "category": "fix",
                "apps": [
                    "web"
                ],
                "en": "With the scholarly transcriptions, a text found on several fragments of one document and in several of its editions is now gathered into one result in every search, whatever order its parts are found in.",
                "he": "בחיפוש עם התעתיקים המדעיים, טקסט שנמצא בכמה קטעים של אותו מסמך ובכמה ממהדורותיו מאוחד כעת לתוצאה אחת בכל חיפוש, בכל סדר שבו נמצאו חלקיו."
            }
        ]
    },
    {
        "version": "10.0.1",
        "date": "2026-11-17",
        "apps": [
            "web",
            "desktop"
        ],
        "title": {
            "en": "Each text shown once, and keyboard fixes",
            "he": "כל טקסט פעם אחת, ותיקוני מקלדת"
        },
        "items": [
            {
                "category": "improvement",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "With the scholarly transcriptions, a text found on several fragments of one document, or in several editions of one manuscript, is now one result, and the result names the document's other parts.",
                "he": "בחיפוש עם התעתיקים המדעיים, טקסט שנמצא בכמה קטעים של אותו מסמך, או בכמה מהדורות של אותו כתב יד, מוצג כעת כתוצאה אחת, והיא מציינת את החלקים הנוספים של המסמך."
            },
            {
                "category": "improvement",
                "apps": [
                    "desktop"
                ],
                "en": "Pointing at a result now shows what it matched in, a page that could not be identified, the document's other parts, and full titles.",
                "he": "הצבעה על תוצאה מציגה כעת במה נמצאה ההתאמה, עמוד שלא זוהה, החלקים הנוספים של המסמך וכותרות מלאות."
            },
            {
                "category": "fix",
                "apps": [
                    "desktop"
                ],
                "en": "Tab moves through the search bar in the order it appears (right to left in Hebrew), and Enter in Gap or Exclude Words starts the search. In Composition Search and the Joins Lab, Tab also reaches every control in order.",
                "he": "Tab עובר בסרגל החיפוש לפי הסדר שבו הוא מוצג (מימין לשמאל בעברית), ו-Enter בשדות \"מרווח\" ו\"מילים להחרגה\" מפעיל את החיפוש. גם בחיפוש חיבורים ובמעבדת צירופים Tab מגיע לכל הפקדים לפי הסדר."
            }
        ]
    },
    {
        "version": "10.0.0",
        "date": "2026-11-17",
        "apps": [
            "web",
            "desktop"
        ],
        "title": {
            "en": "Scholarly transcriptions and dictionaries",
            "he": "תעתיקים מדעיים ומילונים"
        },
        "items": [
            {
                "category": "feature",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "Search the scholarly transcriptions, the editions of the Friedberg Genizah Project (FGP) and the Princeton Geniza Project (PGP), together with the automatic ones: choose All, Scholarly or Automatic under Transcriptions. Each page is one result, naming every text it matched in, and a result opens on its edition with the match marked.",
                "he": "חיפוש בתעתיקים המדעיים, המהדורות של פרויקט הגניזה של פרידברג (FGP) ושל פרויקט הגניזה של פרינסטון (PGP), יחד עם התעתיקים האוטומטיים: בוחרים ב\"תעתיקים\" הכל, מדעיים או אוטומטיים. כל עמוד הוא תוצאה אחת, שמציינת כל טקסט שנמצאה בו התאמה, ותוצאה נפתחת על המהדורה כשההתאמה מסומנת בה."
            },
            {
                "category": "feature",
                "apps": [
                    "web"
                ],
                "en": "After a search, the Scholarly transcriptions filter keeps only the results whose page has a scholarly transcription, or only those whose page has none yet.",
                "he": "אחרי חיפוש, הסינון \"תעתיקים מדעיים\" משאיר רק את התוצאות שלעמוד שלהן יש תעתיק מדעי, או רק את אלה שלעמוד שלהן עדיין אין."
            },
            {
                "category": "feature",
                "apps": [
                    "web"
                ],
                "en": "The Judeo-Arabic dictionaries (Blau's and Friedman's, and Lane's Arabic-English Lexicon) are now open to everyone, and they find more: a word's quotations, its verb stem and root, and the expression it makes with the words beside it. They open in Quick View too.",
                "he": "המילונים לערבית-יהודית (של בלאו ושל פרידמן והלקסיקון הערבי-אנגלי של ליין) פתוחים כעת לכלל הציבור והם מוצאים יותר: מובאות של המילה, הבניין והשורש שלה, והצירוף שהיא יוצרת עם המילים הסמוכות לה. הם נפתחים גם במבט מהיר."
            },
            {
                "category": "feature",
                "apps": [
                    "web"
                ],
                "en": "A Hebrew keyboard on screen in every search box: press ⌨ in the box and type with the mouse or a finger.",
                "he": "מקלדת עברית על המסך בכל תיבת חיפוש: לוחצים על ⌨ בתיבה ומקלידים בעכבר או באצבע."
            },
            {
                "category": "feature",
                "apps": [
                    "web"
                ],
                "en": "A theme button in the header switches between light, parchment and dark.",
                "he": "כפתור בסרגל הכותרת מחליף בין ערכות הנושא: בהירה, קלף וכהה."
            },
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "The result filters are tags beside the count; Prints, PGP and Scholarly transcriptions open a short menu, and Reset filters clears them all.",
                "he": "סינוני התוצאות מופיעים כתגיות ליד מספר התוצאות; דפוסים, PGP ותעתיקים מדעיים פותחים תפריט קצר, ו\"נקה סינונים\" מבטל את כולם."
            },
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "The public API and the MCP server search and read the scholarly transcriptions too.",
                "he": "גם ה-API הציבורי ושרת ה-MCP מחפשים וקוראים בתעתיקים המדעיים."
            },
            {
                "category": "improvement",
                "apps": [
                    "desktop"
                ],
                "en": "In Browse and in the Manuscript Viewer, Find in text now goes from match to match: Enter or ▼ to the next, Shift+Enter or ▲ to the previous, with a count of where you are.",
                "he": "בעיון ובחלון צפייה בכתב יד, החיפוש בטקסט עובר כעת מהתאמה להתאמה: Enter או ▼ להתאמה הבאה, Shift+Enter או ▲ לקודמת, ומונה מראה באיזו התאמה אתם."
            },
            {
                "category": "fix",
                "apps": [
                    "web"
                ],
                "en": "With a result filter on, the selected results are the ones you ticked, and Select all ticks the results shown.",
                "he": "כשסינון תוצאות פעיל, התוצאות הנבחרות הן אלה שסימנתם, ו\"בחר הכל\" מסמן את התוצאות המוצגות."
            },
            {
                "category": "fix",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "PGP editions of both sides of a leaf appear in the version chooser on each page.",
                "he": "מהדורות PGP של שני צדי הדף מופיעות בבורר הגרסאות בכל אחד מהעמודים."
            },
            {
                "category": "fix",
                "apps": [
                    "desktop"
                ],
                "en": "The desktop app keeps you logged in after an upgrade or a restart.",
                "he": "התוכנה שומרת על החיבור לחשבון גם אחרי עדכון גרסה או הפעלה מחדש."
            }
        ]
    },
    {
        "version": "9.16.0",
        "date": "2026-11-15",
        "apps": [
            "web",
            "desktop"
        ],
        "title": {
            "en": "Dictionary lookup and only long passages",
            "he": "חיפוש במילונים ורק קטעים ארוכים"
        },
        "items": [
            {
                "category": "feature",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "Letter-level Composition Search and Parallels have a third Passage length choice, \"Only long passages\": it keeps only manuscripts whose match covers at least 120 letters of your text (half of it, if your text is shorter).",
                "he": "בחיפוש חיבורים ובחיפוש מקבילות ברמת האות יש אפשרות שלישית ב\"אורך הקטע\": \"רק קטעים ארוכים\" משאירה רק כתבי יד שההתאמה בהם מכסה 120 אותיות לפחות מהטקסט שלכם (או מחציתו, אם הוא קצר יותר)."
            },
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "Moving from page to page starts at once: the side menu, the logo, Help and the cards on the homepage no longer wait for the server.",
                "he": "המעבר בין עמודים מתחיל מיד: התפריט הצדדי, הלוגו, העזרה והכרטיסים בעמוד הבית כבר אינם ממתינים לשרת."
            },
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "The buttons that open a manuscript in its library's own viewer (Ktiv, Cambridge, Manchester, Princeton, the Bodleian) open it every time, and switching between the NLI and Cambridge images is immediate.",
                "he": "הכפתורים שפותחים כתב יד במציג של הספרייה שלו (כתיב, קיימברידג', מנצ'סטר, פרינסטון, הבודליאנה) פותחים אותו בכל פעם, והמעבר בין התמונות של הספרייה הלאומית לתמונות של קיימברידג' מיידי."
            },
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "Quick View opens on the same image as the manuscript page, with that library's credit, and shows it sharp.",
                "he": "מבט מהיר נפתח על אותה תמונה שבעמוד כתב היד, עם הקרדיט של אותה ספרייה, ומציג אותה חדה."
            },
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "The header stays on one row at every window width, and the search box at the top stays visible on narrower windows.",
                "he": "סרגל הכותרת נשאר בשורה אחת בכל רוחב חלון, ותיבת החיפוש שבראש העמוד נשארת גלויה גם בחלונות צרים יותר."
            },
            {
                "category": "fix",
                "apps": [
                    "web"
                ],
                "en": "A page whose image the National Library of Israel did not deliver is no longer shown with the image of another page of the same manuscript.",
                "he": "עמוד שהספרייה הלאומית לא סיפקה את תמונתו כבר אינו מוצג עם תמונה של עמוד אחר מאותו כתב יד."
            }
        ]
    },
    {
        "version": "9.15.0",
        "date": "2026-11-08",
        "apps": [
            "web"
        ],
        "title": {
            "en": "Friedman's dictionary and expression search",
            "he": "מילון פרידמן וחיפוש ביטויים"
        },
        "items": [
            {
                "category": "feature",
                "apps": [
                    "web"
                ],
                "en": "Friedman's Judeo-Arabic dictionary in the dictionaries panel, beside Blau's dictionary: click a word to see its entries, with a link to the printed page.",
                "he": "מילון פרידמן לערבית־יהודית בחלונית המילונים, לצד מילון בלאו: לחיצה על מילה תציג את ערכיה, עם קישור לעמוד המודפס."
            },
            {
                "category": "feature",
                "apps": [
                    "web"
                ],
                "en": "Expression search in Blau's and Friedman's dictionaries: select several words, or type them in the panel's box, to find the entries and quotations that hold them in that order. You can also choose how many words may stand between them.",
                "he": "חיפוש ביטויים במילון בלאו ובמילון פרידמן: בחרו כמה מילים, או הקלידו אותן בתיבה שבחלונית, כדי למצוא ערכים ומובאות שבהם הן מופיעות בסדר הזה. אפשר גם לבחור כמה מילים מותרות ביניהן."
            }
        ]
    },
    {
        "version": "9.14.0",
        "date": "2026-11-05",
        "apps": [
            "web",
            "desktop"
        ],
        "title": {
            "en": "Dictionaries and search improvements",
            "he": "מילונים ושיפורים בחיפוש"
        },
        "items": [
            {
                "category": "feature",
                "apps": [
                    "web"
                ],
                "en": "Judeo-Arabic dictionaries on the manuscript page: press the dictionaries button (עع) at the bottom of the text pane, then click a word to see its entry in Blau's dictionary and in Lane's Lexicon. Or press D or M and then click a word, or select words and press D or M.",
                "he": "מילונים לערבית־יהודית! בעיון בכתבי יד תוכלו ללחוץ על כפתור המילונים (עع) בתחתית חלונית הטקסט. לחיצה על מילה תציג את ערכה במילון בלאו ובלקסיקון ליין. אפשר גם ללחוץ על D או M ואז על מילה, או לבחור מילים וללחוץ על D או M."
            },
            {
                "category": "feature",
                "apps": [
                    "web"
                ],
                "en": "A search box at the top of every page: type text to search it, or a shelfmark to open the manuscript.",
                "he": "תיבת חיפוש בראש כל עמוד: הקלידו טקסט כדי לחפש אותו, או מספר מדף כדי לפתוח את כתב היד."
            },
            {
                "category": "feature",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "What's New for every version since 9.0.0, and the update notice in the desktop app shows what changed since your version.",
                "he": "פירוט מה חדש בכל גרסה מאז גרסה 9.0.0, והודעת העדכון באפליקציית שולחן העבודה מציגה מה השתנה מאז הגרסה שלכם."
            },
            {
                "category": "improvement",
                "apps": [
                    "desktop"
                ],
                "en": "Go to (Ctrl+G) opens a shelfmark or system ID in Browse by Shelfmark, and searches anything else, Hebrew, Arabic or English words, on the Search tab.",
                "he": "מעבר אל (Ctrl+G) פותח מספר מדף או מספר מערכת בעיון לפי מספר מדף, וכל טקסט אחר, מילים בעברית, בערבית או באנגלית, נשלח לחיפוש בלשונית החיפוש."
            },
            {
                "category": "improvement",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "Typed Hebrew with the keyboard set to English? A search that finds nothing offers \"Did you mean …?\" with the Hebrew words.",
                "he": "הקלדתם עברית כשהמקלדת על אנגלית? חיפוש שלא מצא דבר מציע \"האם התכוונתם ל…?\" עם המילים בעברית."
            },
            {
                "category": "improvement",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "Searches by shelfmark answer at once, and manuscripts opened before keep their catalogue details when the National Library of Israel's servers do not answer.",
                "he": "חיפוש לפי מספר מדף מתבצע מיידית, וכתבי יד שכבר נפתחו שומרים את פרטי הקטלוג שלהם גם כשהשרתים של הספרייה הלאומית אינם זמינים."
            },
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "Zooming the manuscript image answers at once, and a double-click zooms in on that spot.",
                "he": "הגדלת תמונת כתב היד מגיבה מיד, ולחיצה כפולה מגדילה את המקום שעליו לחצתם."
            },
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "Keyboard shortcuts: press ? on any page for the list, and / to jump to the search box. On the manuscript page the arrow keys follow the page buttons, and F works on a Hebrew keyboard too.",
                "he": "קיצורי מקלדת: הקישו ? בכל עמוד כדי לראות את הרשימה, ו-/ כדי לעבור לתיבת החיפוש. בעיון בכתבי יד מקשי החצים פועלים בכיוון של כפתורי העמודים, ו-F פועל גם במקלדת עברית."
            },
            {
                "category": "fix",
                "apps": [
                    "web"
                ],
                "en": "After a failed sign-in, \"Forgot password?\" or \"Resend confirmation email\" is offered right under the message.",
                "he": "אחרי כניסה שלא הצליחה מוצעים \"שכחת סיסמה?\" או \"שלח שוב דוא\"ל אישור\" מיד מתחת להודעה."
            }
        ]
    },
    {
        "version": "9.13.1",
        "date": "2026-11-03",
        "apps": [
            "web",
            "desktop"
        ],
        "title": {
            "en": "Manuscript features in the Joins Lab",
            "he": "מאפייני כתב היד במעבדת הצירופים"
        },
        "items": [
            {
                "category": "feature",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "The Joins Lab can filter its candidates by Manuscript features too — under Filter ▾ in the desktop app and More filters… on the website — and material and size are now chosen there.",
                "he": "גם במעבדת הצירופים אפשר לסנן את המועמדים לפי מאפייני כתב היד – ב\"סנן ▾\" בתוכנה וב\"סינונים נוספים…\" באתר – ושם נבחרים עכשיו גם החומר והמידות."
            },
            {
                "category": "improvement",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "The window filters the candidates already found and counts among them. While it checks, or if the catalogue data cannot be read, every candidate stays in the list, with a note saying so.",
                "he": "החלון מסנן את המועמדים שכבר נמצאו, והמספרים בו נספרים מתוכם. בזמן הבדיקה, או כשאי אפשר לקרוא את נתוני הקטלוג, כל המועמדים נשארים ברשימה, עם הודעה על כך."
            },
            {
                "category": "improvement",
                "apps": [
                    "desktop"
                ],
                "en": "In the desktop app, \"match material\" and \"width ±2 cm of anchor\" fill in the Manuscript features from the anchor fragment.",
                "he": "בתוכנה, \"התאם חומר\" ו\"רוחב ±2 ס\"מ מהעוגן\" ממלאים את מאפייני כתב היד לפי קטע העוגן."
            },
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "On the website, the Joins Lab's table view has the same toolbar as the cards: count, Library, Domain, Sort and More filters…",
                "he": "באתר, לתצוגת הטבלה במעבדת הצירופים יש אותו סרגל כלים כמו לכרטיסים: מספר, ספרייה, תחום, מיון ו\"סינונים נוספים…\"."
            },
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "On the website, the Manuscript features window has its lists and counts ready the moment it opens.",
                "he": "באתר, הרשימות והמספרים בחלון \"מאפייני כתב היד\" מוכנים מיד עם פתיחתו."
            }
        ]
    },
    {
        "version": "9.13.0",
        "date": "2026-11-02",
        "apps": [
            "web",
            "desktop"
        ],
        "title": {
            "en": "Find manuscripts by features",
            "he": "איתור כתבי יד לפי המאפיינים שלהם"
        },
        "items": [
            {
                "category": "feature",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "The new Manuscript features button opens one window with what the catalogue records about each manuscript: period of copy, language and alphabet, script and region, vocalization, number of columns and lines, physical status, material, attributes, and measurements computed from the photographs.",
                "he": "הכפתור החדש \"מאפייני כתב היד\" פותח חלון אחד ובו מה שהקטלוג מתעד על כל כתב יד: תקופת העתקה, שפה ואות, כתב ואזור, ניקוד, מספר טורים ושורות, מצב פיזי, חומר, תכונות ונתונים שחושבו מן הצילומים."
            },
            {
                "category": "feature",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "Tick values, or choose \"All except these\"; \"Not recorded\" finds the manuscripts the catalogue says nothing about. Each value shows how many manuscripts have it, and the window counts the matches before you apply it.",
                "he": "סמנו ערכים, או בחרו \"הכול חוץ מאלה\"; \"ללא רישום\" מוצא את כתבי היד שהקטלוג אינו מתעד בהם דבר. ליד כל ערך מופיע מספר כתבי היד שיש להם אותו, והחלון סופר את ההתאמות לפני שמחילים אותו."
            },
            {
                "category": "feature",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "On Browse by Identification the window lists the manuscripts; in \"Search only in...\" on the website and Focus Search in the desktop app it limits a search to them. Browse by Identification now lists all 255,723 manuscripts, including the 29,169 without a catalogue record.",
                "he": "ב\"עיון לפי זיהוי\" החלון מציג את כתבי היד; ב\"חפש רק ב...\" באתר וב\"מקד חיפוש\" בתוכנה הוא מגביל אליהם את החיפוש. \"עיון לפי זיהוי\" מציג עכשיו את כל 255,723 כתבי היד, ובהם 29,169 שאין להם רשומה בקטלוג."
            },
            {
                "category": "improvement",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "Lines, width, height and material come from the catalogue, from the measurements, or from either; when you set several measured values, they must all hold on the same page.",
                "he": "שורות, רוחב, גובה וחומר נלקחים מהקטלוג, מהמדידה או מאחד מהם; כשקובעים כמה ערכים נמדדים, כולם צריכים להתקיים באותו עמוד."
            },
            {
                "category": "improvement",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "The period of copy now uses each catalogue record's full range of dates, shown in the results (for example 944–1100), and the catalogue records of about 30,600 more manuscripts show their source.",
                "he": "תקופת ההעתקה מתחשבת עכשיו בטווח התאריכים המלא של כל רשומת קטלוג, והתוצאות מציגות אותו (למשל 944–1100); ורשומות הקטלוג של עוד כ־30,600 כתבי יד מציגות את מקורן."
            },
            {
                "category": "feature",
                "apps": [
                    "web"
                ],
                "en": "The same features also filter searches in the public API and in GenizahSearch for ChatGPT and Claude.",
                "he": "אותם מאפיינים מסננים חיפושים גם ב-API הציבורי וב-GenizahSearch ב-ChatGPT וב-Claude."
            }
        ]
    },
    {
        "version": "9.12.1",
        "date": "2026-10-30",
        "apps": [
            "desktop"
        ],
        "title": {
            "en": "Keyboard shortcuts, round two",
            "he": "קיצורי מקלדת, סבב שני"
        },
        "items": [
            {
                "category": "improvement",
                "apps": [
                    "desktop"
                ],
                "en": "Ctrl+1 to Ctrl+7 open the tabs: in Search and Composition Search the cursor goes to the results when there are any, otherwise to the search box; Ctrl+R goes to the results list; Ctrl+O opens Go to, like Ctrl+G.",
                "he": "Ctrl+1 עד Ctrl+7 פותחים את הלשוניות: בחפש ובחיפוש חיבורים הסמן עובר לתוצאות כשיש כאלה, ואחרת לתיבת החיפוש; Ctrl+R מעביר לרשימת התוצאות; Ctrl+O פותח את \"מעבר אל\", כמו Ctrl+G."
            },
            {
                "category": "fix",
                "apps": [
                    "desktop"
                ],
                "en": "Ctrl+A ticks every result in the Search list, or unticks them all.",
                "he": "Ctrl+A מסמן את כל התוצאות ברשימה של \"חפש\", או מבטל את כל הסימונים."
            },
            {
                "category": "fix",
                "apps": [
                    "desktop"
                ],
                "en": "In Composition Search, the cursor goes to the first result, so Enter opens it at once.",
                "he": "ב\"חיפוש חיבורים\" הסמן עובר לתוצאה הראשונה, כך ש-Enter פותח אותה מיד."
            },
            {
                "category": "fix",
                "apps": [
                    "desktop"
                ],
                "en": "In the Manuscript Viewer, Ctrl+F also brings back text hidden beside the image, and the image buttons work after a one-page document from My Library.",
                "he": "בחלון \"צפייה בכתב יד\", Ctrl+F מחזיר גם טקסט שהוסתר ליד התמונה, וכפתורי התמונות פועלים גם אחרי מסמך בן עמוד אחד מהספרייה המקומית."
            },
            {
                "category": "fix",
                "apps": [
                    "desktop"
                ],
                "en": "With a Hebrew keyboard layout, the shortcuts wait while a menu such as the search history is open.",
                "he": "בפריסת מקלדת עברית, קיצורי המקלדת ממתינים כל עוד תפריט כמו היסטוריית החיפוש פתוח."
            }
        ]
    },
    {
        "version": "9.12.0",
        "date": "2026-10-30",
        "apps": [
            "web",
            "desktop"
        ],
        "title": {
            "en": "Keyboard shortcuts",
            "he": "קיצורי מקלדת"
        },
        "items": [
            {
                "category": "improvement",
                "apps": [
                    "desktop"
                ],
                "en": "The cursor is in the search box as soon as the program opens, so you can type a search right away.",
                "he": "הסמן נמצא בתיבת החיפוש מרגע פתיחת התוכנה, כך שאפשר להקליד חיפוש מיד."
            },
            {
                "category": "feature",
                "apps": [
                    "desktop"
                ],
                "en": "When a search finds results, the cursor moves to the results: Space ticks a result, Enter opens it, and Ctrl+Enter or Ctrl+B opens it in Browse; Ctrl+F or Ctrl+E brings you back to the search box.",
                "he": "כשחיפוש מוצא תוצאות, הסמן עובר לרשימת התוצאות: מקש הרווח מסמן תוצאה, Enter פותח אותה, ו-Ctrl+Enter או Ctrl+B פותחים אותה בעיון לפי מספר מדף; Ctrl+F או Ctrl+E מחזירים לתיבת החיפוש."
            },
            {
                "category": "feature",
                "apps": [
                    "desktop"
                ],
                "en": "Ctrl+1 to Ctrl+7 open the tabs with the cursor in their search box; Ctrl+O opens Go to, like Ctrl+G.",
                "he": "Ctrl+1 עד Ctrl+7 פותחים את הלשוניות עם הסמן בתיבת החיפוש שלהן; Ctrl+O פותח את \"מעבר אל\", כמו Ctrl+G."
            },
            {
                "category": "feature",
                "apps": [
                    "desktop"
                ],
                "en": "In the Manuscript Viewer, Ctrl+Right and Ctrl+Left move to the next and previous result, Ctrl+PgDown and Ctrl+PgUp to the next and previous image, and Ctrl+B opens it in Browse.",
                "he": "בחלון \"צפייה בכתב יד\", Ctrl+חץ שמאלה ו-Ctrl+חץ ימינה עוברים לתוצאה הבאה ולקודמת, Ctrl+PgDown ו-Ctrl+PgUp לתמונה הבאה ולקודמת, ו-Ctrl+B פותח אותה בעיון לפי מספר מדף."
            },
            {
                "category": "feature",
                "apps": [
                    "desktop"
                ],
                "en": "All the keys on one card: Ctrl+/, the ⌨ button beside A−, or Keyboard shortcuts in the ☰ menu.",
                "he": "כל המקשים בכרטיס אחד: Ctrl+/‎, הכפתור ⌨ ליד A−‎, או \"קיצורי מקלדת\" בתפריט ☰."
            },
            {
                "category": "fix",
                "apps": [
                    "web"
                ],
                "en": "On the website, the Word export of Find Parallels now marks the matched words, as the Excel export does.",
                "he": "באתר, הייצוא ל-Word ב\"מציאת מקבילות\" מסמן עכשיו את המילים התואמות, כמו הייצוא ל-Excel."
            }
        ]
    },
    {
        "version": "9.11.1",
        "date": "2026-10-30",
        "apps": [
            "web",
            "desktop"
        ],
        "title": {
            "en": "Cambridge links fixed",
            "he": "תיקון הקישורים לקיימברידג'"
        },
        "items": [
            {
                "category": "fix",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "Corrected and added links to the Cambridge Digital Library (CUDL).",
                "he": "תיקון והוספה של קישורים לספרייה הדיגיטלית של קיימברידג' (CUDL)."
            },
            {
                "category": "improvement",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "About 1,900 more manuscripts now link straight to their own Cambridge item, among them shelfmarks with brackets and renamed collections.",
                "he": "כ-1,900 כתבי יד נוספים מקושרים עכשיו ישירות לפריט שלהם בקיימברידג', ובהם מספרי מדף עם סוגריים ואוספים ששמם שונה."
            },
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "On pages without an automatic transcription, Quick View now offers the FGP and PGP editions to choose from, and you can page through every image of such a manuscript in Browse and Quick View.",
                "he": "בעמודים שאין להם תעתוק אוטומטי, \"מבט מהיר\" מציע עכשיו לבחור בין המהדורות של FGP ו-PGP, ואפשר לדפדף בין כל התמונות של כתב יד כזה ב\"עיון לפי מספר מדף\" וב\"מבט מהיר\"."
            },
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "A search opened from a link starts at once.",
                "he": "חיפוש שנפתח מקישור מתחיל מיד."
            }
        ]
    },
    {
        "version": "9.11.0",
        "date": "2026-10-29",
        "apps": [
            "web",
            "desktop"
        ],
        "title": {
            "en": "FGP transcriptions from FGP's own files",
            "he": "העתקות פרויקט פרידברג מתוך קובצי הפרויקט עצמו"
        },
        "items": [
            {
                "category": "feature",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "About 14,600 more transcriptions of the Friedberg Genizah Project (FGP), read from the project's own Word files and line data.",
                "he": "כ-14,600 העתקות נוספות של פרויקט פרידברג לחקר הגניזה (FGP), שנקראו מקובצי הוורד ומנתוני השורות של הפרויקט עצמו."
            },
            {
                "category": "improvement",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "Cleaner text in about 27,800 FGP transcriptions that were already in the program: final and vocalised letters, the order of the lines, lines that mix Hebrew and Arabic, and Arabic script now appear as the transcriber wrote them; in about 1,900 more, letters that showed as boxes or wrong symbols are restored.",
                "he": "טקסט נקי יותר בכ-27,800 העתקות FGP שכבר היו בתוכנה: אותיות סופיות ומנוקדות, סדר השורות, שורות המשלבות עברית וערבית, והכתב הערבי מופיעים עתה כפי שכתב אותם המתעתק; ובכ-1,900 העתקות נוספות שוחזרו אותיות שהופיעו כריבועים או כסימנים שגויים."
            },
            {
                "category": "improvement",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "Transcriptions of the Jerusalem Talmud now distinguish completions (in square brackets), doubtful letters (with a small circle above them) and additions between the lines. Please note: these transcriptions are not the final text, which is found in \"Ginze Yerushalmi\", edited by Y. Sussmann.",
                "he": "בהעתקות התלמוד הירושלמי נערכת עתה הבחנה: השלמות בסוגריים מרובעים, אותיות מסופקות בעיגול קטן מעליהן, ותוספות בין השיטין. תשומת לב: העתקות אלה אינן הנוסח הסופי, שאותו ניתן למצוא ב\"גנזי הירושלמי\" בעריכת י' זוסמן."
            },
            {
                "category": "feature",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "A new \"?\" button beside transcriptions by FGP's Genuzot team explains the transcribers' sigla.",
                "he": "נוסף כפתור \"?\" ליד העתקות של צוות גנוזות של פרויקט פרידברג, המסביר את סימולי המתעתקים."
            },
            {
                "category": "improvement",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "In the Joins Lab and Visual Similarity, you can choose several libraries or domains, and show or hide them, to find matches faster.",
                "he": "במעבדת הצירופים ובדמיון החזותי, תוכלו לבחור כמה ספריות או תחומים, ולבחור הצגה או הסתרה שלהם, לשם מציאת התאמות מהירה יותר."
            },
            {
                "category": "fix",
                "apps": [
                    "web"
                ],
                "en": "On the website, a page without an automatic transcription now opens its FGP or Princeton Geniza Project edition, with the version menu and all the usual buttons.",
                "he": "באתר, עמוד שאין לו תעתוק אוטומטי נפתח עתה עם המהדורה של פרויקט פרידברג או של פרויקט הגניזה של פרינסטון, כולל תפריט הגרסאות וכל הכפתורים הרגילים."
            }
        ]
    },
    {
        "version": "9.10.0",
        "date": "2026-10-25",
        "apps": [
            "web",
            "desktop"
        ],
        "title": {
            "en": "Desktop UI improvements",
            "he": "שיפורי ממשק בגרסת שולחן העבודה"
        },
        "items": [
            {
                "category": "feature",
                "apps": [
                    "desktop"
                ],
                "en": "The menu can move to the side of the window: Settings > Menu: Side menu, or ☰ > Move the menu to the side. Ctrl+1 to Ctrl+7 open the sections, Ctrl+8 the Fragment Puzzle and Ctrl+9 the Joins Lab.",
                "he": "אפשר להעביר את התפריט לצד החלון: הגדרות > תפריט: תפריט צד, או ☰ > העברת התפריט לצד. Ctrl+1 עד Ctrl+7 פותחים את הלשוניות, Ctrl+8 את פאזל קטעים ו-Ctrl+9 את מעבדת צירופים."
            },
            {
                "category": "feature",
                "apps": [
                    "desktop"
                ],
                "en": "Go to (Ctrl+G): type a shelfmark or system number, and the manuscript opens in Browse by Shelfmark from anywhere in the program; type Hebrew or Arabic words in the same box to search the corpus for them. The last ten manuscripts you opened are listed under the box, for quick access.",
                "he": "מעבר אל (Ctrl+G): הקלידו מספר מדף או מספר מערכת, וכתב היד ייפתח בלשונית \"עיון לפי מספר מדף\" מכל מקום בתוכנה; הקלידו מילים בעברית או בערבית באותה תיבה לשם חיפוש מונחים בקורפוס. מתחת לתיבה מופיעים עשרת כתבי היד האחרונים שפתחתם, לגישה מהירה."
            },
            {
                "category": "feature",
                "apps": [
                    "desktop"
                ],
                "en": "Saved searches: click ☆ beside a search in the history menu of Search or Composition Search, and it stays at the top of the list; clearing the history leaves it.",
                "he": "חיפושים שמורים: לחצו על ☆ ליד חיפוש בתפריט ההיסטוריה של \"חפש\" או של \"חיפוש חיבורים\", והוא יישאר בראש הרשימה; ניקוי ההיסטוריה אינו מוחק אותו."
            },
            {
                "category": "feature",
                "apps": [
                    "desktop"
                ],
                "en": "Text size: Settings > Text size in result lists, Ctrl+= / Ctrl+- (Ctrl+0 for normal), or A- / A+ beside the tabs. To enlarge or shrink the transcriptions, click the A- / A+ buttons beside them.",
                "he": "גודל הטקסט: הגדרות > גודל הטקסט ברשימות התוצאות, Ctrl+= / Ctrl+- (Ctrl+0 לגודל הרגיל), או A- / A+ ליד הלשוניות. להגדלה או הקטנה של התעתיקים, לחצו על כפתורי A- / A+ לידם."
            },
            {
                "category": "improvement",
                "apps": [
                    "desktop"
                ],
                "en": "More features: a short tip at each start (turn it off or on in Settings > Show a tip when the program starts), the window opens where and as large as it was closed, F1 opens Help at the section in front, clicking your name on the Login button opens an account menu so you no longer log out by accident, and clear explanations in the Composition Search tooltips.",
                "he": "תכונות נוספות: טיפ קצר בכל פתיחה (ניתן לבטל או להפעיל בהגדרות > הצגת טיפ בפתיחת התוכנה), החלון נפתח במקום ובגודל שבו נסגר, F1 פותח את העזרה בנושא הלשונית הפתוחה, לחיצה על שמכם בכפתור הכניסה פותחת תפריט חשבון כדי למנוע התנתקות אקראית, ונוספו הסברים ברורים בחלוניות העזר של חיפוש חיבורים."
            },
            {
                "category": "feature",
                "apps": [
                    "web"
                ],
                "en": "On the website, every contributor has a public name: an account without one shows an alias such as \"Curious Scribe\" beside its corrections, comments and joins, and the site asks once how your name should appear. Responsa-style search notes on a Hebrew page now appear in Hebrew.",
                "he": "באתר יש לכל תורם שם ציבורי: חשבון ללא שם מוצג בכינוי (כגון Curious Scribe) ליד התיקונים, ההערות והצירופים שלו, והאתר שואל פעם אחת באיזה שם להציג אתכם. ההערות בחיפוש בסגנון פרויקט השו\"ת מופיעות עתה בעברית בעמוד העברי."
            }
        ]
    },
    {
        "version": "9.9.0",
        "date": "2026-10-23",
        "apps": [
            "web",
            "desktop"
        ],
        "title": {
            "en": "True wildcards in Responsa",
            "he": "כוכבית אמיתית בחיפוש בסגנון פרויקט השו\"ת"
        },
        "items": [
            {
                "category": "feature",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "Better wildcard search in Responsa style (the * operator), with fuller results: a star (*) stands for any sequence of letters, anywhere in a word, final letters included. Search כהנ* גדו* and you get both כהן גדול and כהנים גדולים; the search also works across a page break in the same manuscript.",
                "he": "שיפור בחיפוש רצף תווים בסגנון פרויקט השו\"ת (שימוש באופרטור *), עם תוצאות מלאות יותר: כוכבית (*) מייצגת כל רצף אותיות, בכל מקום במילה, כולל חלופות אותיות סופיות. נסו לחפש כהנ* גדו* ותקבלו גם כהן גדול וגם כהנים גדולים; החיפוש פועל גם במעבר בין עמודים באותו כתב יד."
            },
            {
                "category": "improvement",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "Every word in a Responsa-style search is a whole word, #word# searches every combination of prefixes and suffixes, and the search also finds a word with brackets inside it, such as של[ו]ם. An excluded word hides a result only when it is on the same page.",
                "he": "כל מילה בחיפוש בסגנון פרויקט השו\"ת היא מילה שלמה, #מילה# מחפש כל צירוף של תחיליות וסיומות, החיפוש מוצא גם מילה שיש בתוכה סוגריים, כגון של[ו]ם. מילה מוחרגת מסתירה תוצאה רק כשהיא באותו עמוד."
            },
            {
                "category": "improvement",
                "apps": [
                    "desktop"
                ],
                "en": "The search index rebuilds beside the one in use: you can keep searching meanwhile, progress shows at the top of the main window, and you can choose to rebuild when you exit. Rebuilding the index speeds up searches with a star at the start of a word and completes the matches across page breaks.",
                "he": "אינדקס החיפוש נבנה מחדש לצד האינדקס הפעיל: אפשר להמשיך לחפש בזמן הבנייה, ההתקדמות מוצגת בראש החלון הראשי, ואפשר לבחור \"לבנות מחדש ביציאה\". בנייה מחדש של האינדקס מאיצה את החיפוש עם כוכבית בתחילת מילה ומשלימה את ההתאמות במעבר בין עמודים."
            },
            {
                "category": "improvement",
                "apps": [
                    "desktop"
                ],
                "en": "Better search display: the highlighted words in the results are now centred in the Snippet column.",
                "he": "שיפור בממשק החיפוש: המילים המודגשות בתוצאות החיפוש ממורכזות כעת בעמודת הקטע."
            },
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "The browser's Back button returns to a search as the page showed it, in every search mode, with its results and filters, without searching again.",
                "he": "כפתור \"חזרה\" בדפדפן מחזיר לחיפוש כפי שהוצג בעמוד, בכל סוגי החיפוש, עם התוצאות והמסננים, בלי לחפש מחדש."
            },
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "The Joins Lab and Personal Lists now fit a phone: Compare shows the anchor and the candidate together, and the anchor stays in view while you scroll",
                "he": "מעבדת צירופים ורשימות אישיות מותאמות כעת לטלפון: חלון \"השווה\" מציג את העוגן והמועמד יחד, והעוגן נשאר בטווח ראייה בזמן הגלילה"
            }
        ]
    },
    {
        "version": "9.8.3",
        "date": "2026-10-22",
        "apps": [
            "web"
        ],
        "title": {
            "en": "A compact layout at every width",
            "he": "פריסה קומפקטית בכל גודל מסך"
        },
        "items": [
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "The website is compact at every screen size, from phones to wide monitors: search, browse, the expanded result and the Quick View take less room, leaving more of the page for manuscripts and results.",
                "he": "האתר קומפקטי בכל גודל מסך, מטלפון ועד מסך רחב: החיפוש, העיון, התוצאה המורחבת והמבט המהיר תופסים פחות מקום, ויותר מהעמוד נשאר לכתבי היד ולתוצאות."
            },
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "On a laptop the search form is one row, with Advanced Options and \"Search only in...\" as buttons. Results show as compact rows by default (switch to comfortable rows and the site remembers your choice), and an expanded result shows the full text beside a thumbnail.",
                "he": "במחשב נייד טופס החיפוש הוא שורה אחת, ו\"אפשרויות מתקדמות\" ו\"חפש רק ב...\" הם כפתורים. התוצאות מוצגות כברירת מחדל בשורות צפופות (אפשר לעבור לשורות מרווחות, והאתר יזכור את הבחירה), ותוצאה מורחבת מציגה את הטקסט המלא לצד תמונה ממוזערת."
            },
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "On a phone the whole page scrolls, the search form folds into one line when a search starts, the Quick View opens as three tabs (Text, Image, Info), and Browse shows the manuscript image higher up the page.",
                "he": "בטלפון כל העמוד נגלל, טופס החיפוש מתקפל לשורה אחת כשהחיפוש מתחיל, המבט המהיר נפתח בשלוש לשוניות (טקסט, תמונה, מידע), ובעיון תמונת כתב היד מופיעה גבוה יותר בעמוד."
            },
            {
                "category": "feature",
                "apps": [
                    "web"
                ],
                "en": "Manuscript images respond to touch: pinch with two fingers to zoom, and drag with one finger to move around a zoomed image.",
                "he": "תמונות כתבי היד מגיבות למגע: צבטו בשתי אצבעות כדי להגדיל או להקטין, וגררו באצבע אחת כדי לנוע בתמונה מוגדלת."
            }
        ]
    },
    {
        "version": "9.8.2",
        "date": "2026-10-22",
        "apps": [
            "web",
            "desktop"
        ],
        "title": {
            "en": "Downloads and thumbnails",
            "he": "הורדות ותמונות ממוזערות"
        },
        "items": [
            {
                "category": "improvement",
                "apps": [
                    "desktop"
                ],
                "en": "Excel, Word and text downloads hold the text of the page each result shows, as on the website, so Excel files are much smaller. In Excel the Snippet marks a line break with ‖ and the Full Text uses a space, so words stay apart.",
                "he": "הייצוא ל-Excel, ל-Word ולקובץ טקסט כולל את הטקסט של העמוד שכל תוצאה מציגה, כמו באתר, ולכן קובצי ה-Excel קטנים בהרבה. ב-Excel עמודת \"קטע\" מסמנת מעבר שורה ב-‖ ועמודת \"טקסט מלא\" ברווח, כך שהמילים נשארות נפרדות."
            },
            {
                "category": "fix",
                "apps": [
                    "desktop"
                ],
                "en": "The Source column appears whenever a result comes from another edition of the automatic transcription or from your local library.",
                "he": "עמודת \"מקור\" מופיעה בכל פעם שתוצאה מגיעה מתעתוק במהדורה אחרת של התעתוק האוטומטי או מהספרייה המקומית."
            },
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "Visual Similarity thumbnails from the National Library of Israel are kept on our server, so the pictures show steadily when you switch sizes, and pictures already seen keep showing even when the library's site is down.",
                "he": "התמונות הממוזערות מהספרייה הלאומית בדמיון החזותי נשמרות בשרת שלנו, כך שהתמונות מוצגות ביציבות גם כשמחליפים גודל, ותמונות שכבר נצפו ממשיכות להופיע גם כשאתר הספרייה הלאומית אינו זמין."
            },
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "Faster and smoother: saving a list change, a comment or a correction keeps the site responsive for everyone, turning a page in Browse keeps the current page in view while the next one loads, and the site is back sooner after an update.",
                "he": "מהיר וחלק יותר: שמירת שינוי ברשימה, הערה או תיקון אינה מאטה את האתר לאחרים, בדפדוף בעיון העמוד הנוכחי נשאר מוצג עד שהבא נטען, והאתר חוזר לפעול מהר יותר אחרי עדכון."
            }
        ]
    },
    {
        "version": "9.8.1",
        "date": "2026-10-21",
        "apps": [
            "web",
            "desktop"
        ],
        "title": {
            "en": "Reliability and sign-up",
            "he": "אמינות והרשמה"
        },
        "items": [
            {
                "category": "improvement",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "Sign-up follows email confirmation: after you register, the website and the desktop app ask you to open the confirmation link sent to your email, and the username, name and affiliation you type are saved with the account. Signing in before confirming explains what to do, in Hebrew too.",
                "he": "ההרשמה כוללת אישור בדוא\"ל: לאחר ההרשמה, האתר והתוכנה מבקשים לפתוח את קישור האישור שנשלח לתיבת הדואר שלכם, ושם המשתמש, השם והשיוך המוסדי שהקלדתם נשמרים בחשבון. מי שמתחבר לפני האישור מקבל הסבר מה לעשות, גם בעברית."
            },
            {
                "category": "fix",
                "apps": [
                    "desktop"
                ],
                "en": "Your own corrections (draft, pending, rejected) appear in the version selector of the Manuscript Viewer and of Browse by Shelfmark in every account, including an account with no username; the account name shows your username, or else your full name.",
                "he": "התיקונים שלכם (טיוטה, ממתין, נדחה) מופיעים בבורר הגרסאות של \"צפייה בכתב יד\" ושל \"עיון לפי מספר מדף\" בכל חשבון, גם בחשבון ללא שם משתמש; שם החשבון מציג את שם המשתמש, ואם אין כזה את השם המלא."
            },
            {
                "category": "fix",
                "apps": [
                    "web"
                ],
                "en": "The Fragment Puzzle saves your edits to a saved join as you go, and keeps your crops and the fragments' places on the canvas.",
                "he": "פאזל קטעים שומר את השינויים בצירוף שמור תוך כדי עבודה, ושומר את החיתוכים ואת מקומות הקטעים על הקנבס."
            },
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "Faster: Browse page turns for signed-in readers and page updates with many tabs open, and a dropped connection reconnects without reloading the page.",
                "he": "מהיר יותר: דפדוף בעיון למשתמשים מחוברים ועדכוני עמוד כשפתוחות לשוניות רבות, וחיבור שנותק מתחדש בלי לטעון את העמוד מחדש."
            },
            {
                "category": "fix",
                "apps": [
                    "web"
                ],
                "en": "English readers see library names and image credits in English everywhere, Browse by Identification opens with its first page of results, and the public API, MCP and the ChatGPT app match whole words in exact mode, as the website's Exact search does.",
                "he": "קוראים באנגלית רואים את שמות הספריות ואת הקרדיטים לתמונות באנגלית בכל מקום, \"עיון לפי זיהוי\" נפתח עם עמוד התוצאות הראשון, וה-API הציבורי, שרת ה-MCP ואפליקציית ChatGPT מוצאים מילים שלמות במצב exact, כמו החיפוש ה\"מדויק\" באתר."
            },
            {
                "category": "fix",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "AND, OR and NOT in a text are searched as ordinary words. On the desktop, the app closes within two seconds even when a library's server is slow to answer, and the Excel export shows \"N+\" in the result count when a list was cut off or stopped.",
                "he": "AND, OR ו-NOT בטקסט נחפשים כמילים רגילות. בתוכנה, הסגירה נמשכת עד שתי שניות גם כששרת של ספרייה מאחר לענות, וייצוא ה-Excel מציג \"N+\" במספר התוצאות כשהרשימה נקטעה או נעצרה."
            }
        ]
    },
    {
        "version": "9.8.0",
        "date": "2026-10-19",
        "apps": [
            "web",
            "desktop"
        ],
        "title": {
            "en": "Joins Lab upgrades",
            "he": "שדרוגים במעבדת הצירופים"
        },
        "items": [
            {
                "category": "feature",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "Sort and filter the Joins Lab by library and domain: keep the search's order or group the candidates by library or by domain, filter by either, and see each candidate's domain on its card.",
                "he": "מיון וסינון במעבדת הצירופים לפי ספרייה ותחום: אפשר לשמור על סדר החיפוש או לקבץ את המועמדים לפי ספרייה או לפי תחום, לסנן לפי כל אחד מהם, ולראות על כל כרטיס את התחום שלו."
            },
            {
                "category": "feature",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "Three card sizes in the grid view, with larger thumbnails in the largest size. Your choice is remembered.",
                "he": "שלושה גדלים של כרטיסים בתצוגת הרשת, ובגודל הגדול התמונות גדולות יותר. הבחירה נשמרת."
            },
            {
                "category": "improvement",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "A fuller Compare window: each side has a copy button by the shelfmark, one line with library, domain, date, size and material, and links to Ktiv, the holding library's viewer, the Princeton Geniza Project and genizahsearch.com.",
                "he": "חלון השוואה מלא יותר: בכל צד יש כפתור העתקה ליד מספר המדף, שורה אחת עם ספרייה, תחום, תאריך, גודל וחומר, וקישורים לכתיב, למציג של הספרייה שמחזיקה בקטע, לפרויקט הגניזה של פרינסטון ול-genizahsearch.com."
            },
            {
                "category": "feature",
                "apps": [
                    "web"
                ],
                "en": "On the website, Copy Link reopens the same Joins Lab screen for anyone you send it to, with your marks only if you choose, and Browse opens the fragment in a new tab.",
                "he": "באתר, „העתק קישור\" פותח את אותו מסך של מעבדת הצירופים לכל מי שמקבל את הקישור – עם הסימונים שלכם רק אם תבחרו בכך – והעיון בקטע נפתח בכרטיסייה חדשה."
            },
            {
                "category": "feature",
                "apps": [
                    "web"
                ],
                "en": "The homepage search box opens a shelfmark or a system ID directly, and runs a text search for Hebrew or Arabic text as before.",
                "he": "תיבת החיפוש בעמוד הבית פותחת ישירות מספר מדף או מספר מערכת, ולטקסט בעברית או בערבית מריצה חיפוש טקסט כמו קודם."
            },
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "The Browse page's buttons carry icons, and the Visual Similarity window offers small, medium and large thumbnails and can enlarge the original fragment.",
                "he": "לכפתורים בעמוד העיון נוספו סמלים, ובחלונית הדמיון החזותי אפשר לבחור תמונות ממוזערות קטנות, בינוניות או גדולות, ולהגדיל את הקטע המקורי."
            }
        ]
    },
    {
        "version": "9.7.0",
        "date": "2026-10-19",
        "apps": [
            "web",
            "desktop"
        ],
        "title": {
            "en": "Conditions in Composition Search, and letter-level search in My Library",
            "he": "תנאים בחיפוש חיבורים, וחיפוש ברמת האות בספרייה המקומית"
        },
        "items": [
            {
                "category": "feature",
                "apps": [
                    "desktop"
                ],
                "en": "Conditions in Composition Search: from the new \"Filter texts\" menu, add up to four texts that must appear, or must not appear, on the same image, on an adjacent image or in the same manuscript — for example, set aside the works that quote your text, such as the Rif when you search the Talmud, or search only manuscripts that carry parallels to one text on one page and to another text on the other.",
                "he": "תנאים בחיפוש חיבורים: מהתפריט החדש \"סנן טקסטים\" אפשר להוסיף עד ארבעה טקסטים שחייבים להופיע, או שאסור שיופיעו, באותה תמונה, בתמונה סמוכה או באותו כתב יד — למשל, להוציא מהתוצאות חיבורים המצטטים את הטקסט שלך, כמו הרי\"ף כשמחפשים בתלמוד, או לחפש רק כתבי יד שמכילים מקבילות לטקסט מסוים בעמוד אחד ולטקסט אחר בעמוד השני."
            },
            {
                "category": "feature",
                "apps": [
                    "desktop"
                ],
                "en": "Fast letter-level search in My Library too: build the index once, and then you can search for compositions quickly in My Library as well (based on a prototype by Yehudah Seewald).",
                "he": "חיפוש מהיר ברמת האות גם בספרייה המקומית. בונים את האינדקס פעם אחת, ואז ניתן לחפש חיבורים במהירות גם בספרייה המקומית (נוצר על פי אב-טיפוס שיצר יהודה זייבלד)."
            },
            {
                "category": "feature",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "Shelfmarks as the NLI catalogue writes them, such as \"Cambridge University Library, Ms. T-S K 08.026\", are found wherever you type or paste a shelfmark; when one fits several records, you choose from a list. A library name at the start, such as \"Halper 77\", leads to that library's record.",
                "he": "מספרי מדף כפי שהם כתובים בקטלוג הספרייה הלאומית, כמו \"Cambridge University Library, Ms. T-S K 08.026\", נמצאים בכל מקום שבו מקלידים או מדביקים מספר מדף; כשמספר מדף מתאים לכמה רשומות, בוחרים מתוך רשימה. שם ספרייה בתחילתו, כמו \"Halper 77\", מוביל לרשומה של אותה ספרייה."
            },
            {
                "category": "feature",
                "apps": [
                    "web"
                ],
                "en": "On the website, the Visual Similarity window can show its look-alike fragments as thumbnails, and its Sort, Library and Domain filters apply in both views.",
                "he": "באתר, חלונית הדמיון החזותי יכולה להציג את הקטעים הדומים כתמונות ממוזערות, והמיון והסינון לפי ספרייה ותחום פועלים בשתי התצוגות."
            },
            {
                "category": "improvement",
                "apps": [
                    "desktop"
                ],
                "en": "Letter-level search lists every manuscript it finds, and shows a record's own photograph rather than a copy from a microfilm reel shared by many records.",
                "he": "החיפוש ברמת האות מציג כל כתב יד שנמצא, ומעדיף את הצילום של הרשומה עצמה על פני עותק מסליל מיקרופילם המשותף לרשומות רבות."
            },
            {
                "category": "improvement",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "Hebrew Word exports are aligned to the right, and Help was brought in line with the programs in both languages. In the app, the standard buttons (Yes / No / OK / Cancel) are in Hebrew too.",
                "he": "קובצי Word בעברית מיושרים לימין, והעזרה עודכנה כך שתתאים לתוכנה ולאתר בשתי השפות. בתוכנה גם הכפתורים הרגילים (כן / לא / אישור / ביטול) מוצגים בעברית."
            }
        ]
    },
    {
        "version": "9.6.2",
        "date": "2026-10-12",
        "apps": [
            "web",
            "desktop"
        ],
        "title": {
            "en": "Faster Extended and Maximum on the desktop; GenizahSearch in ChatGPT",
            "he": "חיפושי וריאנטים מורחב ומרבי מהירים יותר בתוכנה; GenizahSearch ב־ChatGPT"
        },
        "items": [
            {
                "category": "improvement",
                "apps": [
                    "desktop"
                ],
                "en": "Extended and Maximum searches are many times faster: for the patterns the app builds itself, each page is now checked with Python's own fast matcher, with the same results. Stop answers at once.",
                "he": "חיפושי וריאנטים מורחב ומרבי מהירים פי כמה: בתבניות שהתוכנה בונה בעצמה, כל עמוד נבדק עכשיו במנוע המהיר של פייתון, עם אותן תוצאות. עצירה נענית מיד."
            },
            {
                "category": "improvement",
                "apps": [
                    "desktop"
                ],
                "en": "The word gap (words allowed between the search words) is at most 10 in Exact, Variants and Fuzzy searches; Responsa-style and Regex searches have no limit.",
                "he": "המרווח בין המילים (כמה מילים מותרות בין מילות החיפוש) הוא לכל היותר 10 בחיפוש מדויק, וריאנטים ומקורב; בחיפוש בסגנון פרויקט השו\"ת ובביטוי רגולרי אין מגבלה."
            },
            {
                "category": "feature",
                "apps": [
                    "web"
                ],
                "en": "GenizahSearch in ChatGPT - ask about the manuscripts in your own words, from the AI tools page.",
                "he": "GenizahSearch ב־ChatGPT – שאלו על כתבי היד במילים שלכם, מעמוד כלי ה־AI."
            },
            {
                "category": "fix",
                "apps": [
                    "desktop"
                ],
                "en": "Searches run to the end even when they meet a very long document.",
                "he": "חיפושים רצים עד הסוף גם כשהם נתקלים במסמך ארוך מאוד."
            }
        ]
    },
    {
        "version": "9.6.1",
        "date": "2026-10-11",
        "apps": [
            "web",
            "desktop"
        ],
        "title": {
            "en": "Faster Extended and Maximum",
            "he": "חיפוש מהיר בהרבה בווריאנטים מורחבים ומרביים"
        },
        "items": [
            {
                "category": "improvement",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "Extended and Maximum, much faster: each word's thousands of spellings are now searched as one compact pattern, with the same results. A four-word Maximum search is ready in about 4 seconds instead of about 22, and each page is checked tens of times faster.",
                "he": "וריאנטים מורחבים ומרביים – מהר בהרבה: אלפי הכתיבים של כל מילה נבדקים עכשיו כתבנית אחת קומפקטית, עם אותן תוצאות. חיפוש מרבי בן ארבע מילים מוכן בתוך כ־4 שניות במקום כ־22, וכל עמוד נבדק מהר פי עשרות מונים."
            },
            {
                "category": "improvement",
                "apps": [
                    "desktop"
                ],
                "en": "Composition Search with Extended or Maximum variants is faster too.",
                "he": "גם חיפוש חיבורים בווריאנטים מורחבים או מרביים מהיר יותר."
            },
            {
                "category": "improvement",
                "apps": [
                    "desktop"
                ],
                "en": "Stop answers sooner during a slow search.",
                "he": "„עצור\" מגיב מהר יותר בחיפוש איטי."
            },
            {
                "category": "fix",
                "apps": [
                    "web"
                ],
                "en": "On the website, Extended and Maximum searches, also in Parallels, stop at the 3-minute limit and show what they found, as Basic searches do.",
                "he": "באתר, חיפושים בווריאנטים מורחבים ומרביים, גם בחיפוש מקבילות, נעצרים במגבלת שלוש הדקות ומציגים את מה שנמצא, כמו חיפושים בסיסיים."
            },
            {
                "category": "feature",
                "apps": [
                    "web"
                ],
                "en": "AI assistants connected to GenizahSearch can run the website's Parallels (chunk) search, and the public API offers the Extended variant level for background searches.",
                "he": "עוזרי AI המחוברים ל־GenizahSearch יכולים להריץ את חיפוש המקבילות של האתר, וה־API הציבורי מציע את רמת הווריאנטים המורחבת בחיפושי רקע."
            },
            {
                "category": "fix",
                "apps": [
                    "web"
                ],
                "en": "The website keeps working smoothly when a search, filter or lookup is interrupted, for example by a newer search or a closed tab.",
                "he": "האתר ממשיך לעבוד כרגיל כשחיפוש, סינון או בדיקה נקטעים באמצע, למשל בגלל חיפוש חדש או כרטיסייה שנסגרה."
            }
        ]
    },
    {
        "version": "9.6.0",
        "date": "2026-10-07",
        "apps": [
            "web",
            "desktop"
        ],
        "title": {
            "en": "Search fixes",
            "he": "תיקונים בחיפוש"
        },
        "items": [
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "On the website, the first results appear while the search is still running, each search starts a few seconds sooner, and Exact matches whole words, as in the app (שלום finds שלום, not בשלום).",
                "he": "באתר, התוצאות הראשונות מופיעות כבר בזמן החיפוש, כל חיפוש מתחיל כמה שניות מוקדם יותר, וחיפוש מדויק מוצא מילים שלמות, כמו בתוכנה (שלום מוצא שלום, ולא בשלום)."
            },
            {
                "category": "improvement",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "Num Changes (×1–×3) works in every variant level, and each level keeps its own value: ×1 for Basic, ×2 for Extended and Maximum. At ×2, Extended and Maximum find more spellings and take longer; choose ×1 for a quick search.",
                "he": "„מס' שינויים\" (×1–×3) פועל בכל רמות הווריאנטים, ולכל רמה ערך משלה: ×1 לבסיסי, ×2 למורחב ולמרבי. ב־×2 החיפוש המורחב והמרבי מוצא יותר כתיבים ונמשך זמן רב יותר; לחיפוש מהיר בחרו ×1."
            },
            {
                "category": "improvement",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "Regex searches every page its pattern can match, in My Library too.",
                "he": "חיפוש בביטוי רגולרי בודק כל עמוד שהתבנית יכולה להתאים לו, גם בספרייה המקומית."
            },
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "On the website, a list that reaches the search's limit shows \"N+\", and Search within results first reads the whole list. A search stops after 3 minutes and shows what it found.",
                "he": "באתר, רשימה שהגיעה למגבלת החיפוש מסומנת „N+\", והחיפוש בתוך התוצאות קורא קודם את הרשימה כולה. חיפוש נעצר אחרי שלוש דקות ומציג את מה שמצא."
            },
            {
                "category": "improvement",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "Composition Search (Parallels on the website) searches a text shorter than the chunk size as one chunk, and Lab Mode always searches the end of the text. A catalog filter that cannot be applied says so instead of running the search.",
                "he": "חיפוש חיבורים (מקבילות באתר) מחפש טקסט הקצר מגודל המקטע כמקטע אחד, ו„מצב מעבדה\" מחפש תמיד גם את סוף הטקסט. מסנן קטלוג שאי אפשר להחיל מודיע על כך במקום להריץ את החיפוש."
            },
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "On the website, your settings and language are kept for you, and until you choose a language the site follows your browser's.",
                "he": "באתר, ההגדרות והשפה נשמרות לכל מבקר בנפרד, ועד שתבחרו שפה האתר מוצג בשפת הדפדפן שלכם."
            }
        ]
    },
    {
        "version": "9.5.0",
        "date": "2026-10-04",
        "apps": [
            "web",
            "desktop"
        ],
        "title": {
            "en": "Faster, complete search",
            "he": "חיפוש מהיר ומקיף יותר"
        },
        "items": [
            {
                "category": "improvement",
                "apps": [
                    "desktop"
                ],
                "en": "Faster search: the first results appear while the search is still running, and Exact and Variants searches take a fraction of the time (Exact שלום: from 10 seconds to under 2).",
                "he": "חיפוש מהיר יותר: התוצאות הראשונות מופיעות כבר בזמן החיפוש, וחיפושים מדויקים ובווריאנטים נמשכים זמן קצר בהרבה (שלום בחיפוש מדויק: מ־10 שניות לפחות מ־2)."
            },
            {
                "category": "improvement",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "Whole words: Variants and Fuzzy match whole words, and so does Exact in the app (שלום, not בשלום). Fuzzy finds near spellings: one letter different, two in words of five letters or more.",
                "he": "מילים שלמות: וריאנטים ומקורב מוצאים מילים שלמות, וכך גם חיפוש מדויק בתוכנה (שלום, ולא בשלום). החיפוש המקורב מוצא כתיב קרוב: הבדל של אות אחת, או שתיים במילים של חמש אותיות ומעלה."
            },
            {
                "category": "improvement",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "More comprehensive results, also in searches with many results: \"Search within\" and Composition Search (Parallels on the website) with filters work on the whole set, at any size. In the app, a long list shows \"N+\", and \"Only results with all terms\" works on the full list too.",
                "he": "תוצאות מקיפות יותר, גם בחיפושים מרובי תוצאות: „חפש בתוך\" וחיפוש חיבורים (מקבילות באתר) עם מסננים פועלים על הקבוצה כולה, בכל גודל. בתוכנה, רשימה ארוכה מסומנת „N+\", וגם „רק תוצאות עם כל המונחים\" פועל על הרשימה המלאה."
            },
            {
                "category": "improvement",
                "apps": [
                    "web",
                    "desktop"
                ],
                "en": "Text position checks every occurrence of a word on a page, so more pages are found, and words with brackets, such as של[ו]ם, are found and highlighted whole.",
                "he": "„מיקום בטקסט\" בודק כל מופע של מילה בעמוד, וכך נמצאים יותר עמודים; ומילים עם סוגריים, כמו של[ו]ם, נמצאות ומודגשות בשלמותן."
            },
            {
                "category": "fix",
                "apps": [
                    "desktop"
                ],
                "en": "The program closes cleanly, also while background work, such as loading thumbnails, is still running.",
                "he": "התוכנה נסגרת כראוי גם כשעבודה ברקע, כמו טעינת תמונות ממוזערות, עדיין פועלת."
            },
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "Fragment Puzzle: your saved joins stay private until you publish them, and drafts saved in your browser move into your account when you sign in. Publishing a join works for every signed-in user.",
                "he": "פאזל קטעים: הצירופים ששמרתם נשארים פרטיים עד שתפרסמו אותם, וטיוטות שנשמרו בדפדפן עוברות לחשבון שלכם כשאתם מתחברים. פרסום צירוף פועל לכל משתמש מחובר."
            }
        ]
    },
    {
        "version": "9.4.0",
        "date": "2026-09-28",
        "apps": [
            "web",
            "desktop"
        ],
        "title": {
            "en": "Data integrity",
            "he": "שלמות הנתונים"
        },
        "items": [
            {
                "category": "improvement",
                "apps": [
                    "desktop"
                ],
                "en": "List sync keeps everything: an entry in two lists, and two pages of one manuscript, each keep their own copy in your account, and a note that differs is never overwritten; both versions are kept.",
                "he": "סנכרון הרשימות שומר על הכול: פריט שנמצא בשתי רשימות, ושני עמודים של אותו כתב יד, נשמרים כל אחד בנפרד בחשבונך, והערה שונה לעולם אינה נדרסת – שתי הגרסאות נשמרות."
            },
            {
                "category": "improvement",
                "apps": [
                    "desktop"
                ],
                "en": "List sync runs in the background: every change uploads by itself, \"Sync lists now\" is on the Lists tab, and entries you remove here are removed from your account too. Entries removed on the website are shown to you and never removed silently.",
                "he": "הסנכרון פועל ברקע: כל שינוי עולה לחשבון מעצמו, „סנכרן רשימות עכשיו\" נמצא בלשונית הרשימות, ופריטים שהסרת כאן מוסרים גם מחשבונך. פריטים שהוסרו באתר מוצגים לך לבחירה, ולעולם אינם מוסרים בשקט."
            },
            {
                "category": "improvement",
                "apps": [
                    "desktop"
                ],
                "en": "Your work stays saved: lists, settings and language are saved safely and restored from a backup if a file is damaged; New keeps your Joins Lab work; excluded manuscripts stay hidden until New; only one copy of the program runs at a time.",
                "he": "העבודה שלך נשמרת: הרשימות, ההגדרות והשפה נשמרות בבטחה ומשוחזרות מגיבוי אם קובץ נפגע; „חדש\" שומר את העבודה במעבדת צירופים; כתבי יד שהוחרגו נשארים מוסתרים עד „חדש\"; ורק עותק אחד של התוכנה פועל בכל פעם."
            },
            {
                "category": "improvement",
                "apps": [
                    "desktop"
                ],
                "en": "The Fragment Puzzle asks before unsaved work would be lost (on New, when opening another join, or when quitting), and keeps fragments whose images could not be loaded. Deleting several fragments asks first, Ctrl+Z undoes it, and the Joins Lab keeps up with quick page turns.",
                "he": "פאזל הקטעים שואל לפני שעבודה שלא נשמרה הולכת לאיבוד (בלחיצה על „חדש\", בפתיחת צירוף אחר או ביציאה מהתוכנה), ושומר גם קטעים שתמונותיהם לא נטענו. מחיקת כמה קטעים מבקשת אישור, Ctrl+Z מבטל אותה, ומעבדת הצירופים עומדת בקצב של דפדוף מהיר."
            },
            {
                "category": "improvement",
                "apps": [
                    "desktop"
                ],
                "en": "Logging out finishes at once, with the last list upload continuing in the background, and closing the program never waits for the server: anything not yet uploaded stays on this computer until your next log-in.",
                "he": "ההתנתקות מסתיימת מיד, וההעלאה האחרונה של הרשימות ממשיכה ברקע; סגירת התוכנה אינה ממתינה לשרת, ומה שטרם הועלה נשמר במחשב עד הכניסה הבאה."
            },
            {
                "category": "fix",
                "apps": [
                    "web"
                ],
                "en": "On the website's My Lists page, editing an entry's note or tags and removing an entry now save to your account, and an entry for a single page shows its page number and opens that page in Browse.",
                "he": "בדף „הרשימות שלי\" באתר, עריכת הערה או תגיות של פריט והסרת פריט נשמרות כעת בחשבונכם, ופריט של דף בודד מציג את מספר הדף ופותח את הדף הזה בעיון."
            }
        ]
    },
    {
        "version": "9.3.0",
        "date": "2026-09-24",
        "apps": [
            "desktop"
        ],
        "title": {
            "en": "Fresh PGP data, small screens, interface improvements and fixes",
            "he": "נתוני PGP מעודכנים, תצוגה מותאמת לצגים קטנים, שיפורי ממשק ותיקוני באגים"
        },
        "items": [
            {
                "category": "improvement",
                "apps": [
                    "desktop"
                ],
                "en": "Princeton Geniza Project data updated: 36,642 documents, and most fragments now link to their images.",
                "he": "נתוני פרויקט הגניזה של פרינסטון עודכנו: 36,642 מסמכים, ולרוב הקטעים יש כעת קישור לתמונות."
            },
            {
                "category": "improvement",
                "apps": [
                    "desktop"
                ],
                "en": "Small screens and high zoom: buttons shrink to icons and then move to a \"More\" menu, results fit the window without scrolling sideways, and the viewer always opens on screen.",
                "he": "מסכים קטנים והגדלה: הכפתורים מתכווצים לסמלים ואחר כך עוברים לתפריט „עוד\", התוצאות נכנסות לרוחב החלון בלי גלילה הצידה, והמציג נפתח תמיד בתוך המסך."
            },
            {
                "category": "feature",
                "apps": [
                    "desktop"
                ],
                "en": "In the viewer and the Browse tab: open or copy a link to the page on genizahsearch.com, enlarge or shrink the text (A−/A+), and show or hide the transcription.",
                "he": "במציג ובלשונית העיון: פתיחת הדף באתר genizahsearch.com או העתקת קישור אליו, הגדלה והקטנה של הטקסט (A−/A+), והצגה או הסתרה של התעתיק."
            },
            {
                "category": "improvement",
                "apps": [
                    "desktop"
                ],
                "en": "Composition Search: the viewer follows the result filters and shows each result's category.",
                "he": "חיפוש חיבורים: המציג מכבד את סינוני התוצאות ומראה את הקטגוריה של כל תוצאה."
            },
            {
                "category": "fix",
                "apps": [
                    "desktop"
                ],
                "en": "Fixes: the Library and Shelfmark columns in the Excel export, filtered markers in the flat view, the other-side search in the Joins Lab, and Hebrew material names in Focus Search.",
                "he": "תיקונים: עמודות הספרייה ומספר המדף בייצוא ל־Excel, סימון תוצאות מסוננות בתצוגה השטוחה, החיפוש בצד השני של הדף במעבדת הצירופים, ושמות החומרים בעברית ב„מקד חיפוש\"."
            },
            {
                "category": "fix",
                "apps": [
                    "desktop"
                ],
                "en": "Composition Search remembers your choice of letter-level search after a restart.",
                "he": "חיפוש חיבורים זוכר את בחירתכם בחיפוש ברמת האות גם אחרי הפעלה מחדש של התוכנה."
            }
        ]
    },
    {
        "version": "9.2.1",
        "date": "2026-09-17",
        "apps": [
            "web",
            "desktop"
        ],
        "title": {
            "en": "The viewer in its own window, a hint after empty Local searches, and Oxford image links",
            "he": "חלון צפייה עצמאי, הצעה אחרי חיפוש ריק בספרייה המקומית, וקישורים לתמונות אוקספורד"
        },
        "items": [
            {
                "category": "feature",
                "apps": [
                    "desktop"
                ],
                "en": "The search results viewer is now a window of its own: minimize it, switch back to the main window, and keep searching while it stays open.",
                "he": "חלונית הצפייה בתוצאות החיפוש היא כעת חלון עצמאי: אפשר למזער אותה, לחזור לחלון הראשי ולהמשיך לחפש בזמן שהיא פתוחה."
            },
            {
                "category": "feature",
                "apps": [
                    "desktop"
                ],
                "en": "Searched your local library by accident and found nothing? A notice now says so and offers the same search in the Genizah corpus with one click.",
                "he": "חיפשתם בספרייה המקומית בטעות ולא מצאתם דבר? הודעה מציינת זאת ומציעה את אותו חיפוש במאגר הגניזה בלחיצה אחת."
            },
            {
                "category": "improvement",
                "apps": [
                    "desktop"
                ],
                "en": "Composition Search now opens on Letter-level search whenever its index is built; without an index it stays on Chunk search. A method you pick yourself is kept.",
                "he": "חיפוש חיבורים נפתח כעת בחיפוש ברמת האות בכל פעם שהאינדקס שלו בנוי; בלי אינדקס הוא נשאר בחיפוש מקטעים. שיטה שבחרתם בעצמכם נשמרת."
            },
            {
                "category": "fix",
                "apps": [
                    "desktop"
                ],
                "en": "Composition Search: the search-type and frequency controls work again after switching from Letter-level back to Chunk search. Oxford images: when the images are not available for display, a link to the Bodleian site is shown.",
                "he": "חיפוש חיבורים: אפשרויות סוג החיפוש והתדירות חוזרות לפעול לאחר מעבר מחיפוש ברמת האות בחזרה לחיפוש מקטעים. תמונות אוקספורד: כאשר התמונות אינן זמינות לתצוגה, מוצג קישור לאתר הבודליאנה"
            },
            {
                "category": "feature",
                "apps": [
                    "web"
                ],
                "en": "Ask the Genizah in ChatGPT: the GenizahSearch GPT, a research skill for other AI assistants, and the public API, from the AI tools page.",
                "he": "שאלו את הגניזה ב־ ChatGPT – ה־GPT של GenizahSearch, סקיל מחקר לעוזרי AI אחרים וה־API הציבורי, הכול מעמוד כלי ה־AI."
            },
            {
                "category": "improvement",
                "apps": [
                    "web"
                ],
                "en": "Faster, steadier search on the website: long research searches run separately, so the site stays quick while heavy searches run.",
                "he": "חיפוש מהיר ויציב יותר באתר: חיפושי מחקר ארוכים רצים בנפרד, כך שהאתר נשאר מהיר גם בזמן חיפושים כבדים."
            }
        ]
    },
    {
        "version": "9.2.0",
        "date": "2026-09-06",
        "apps": [
            "web",
            "desktop"
        ],
        "title": {
            "en": "Citations, PGP links, and a round of repairs",
            "he": "ציטוטים, קישורים ל־PGP וסבב תיקונים"
        },
        "items": [
            {
                "category": "feature",
                "apps": [
                    "desktop"
                ],
                "en": "Prominent links to the Princeton Geniza Project (PGP) - in the search result window, on the Browse tab, and on the PGP badge in the results table.",
                "he": "קישורים בולטים לפרויקט הגניזה של פרינסטון (PGP) — בחלונית תוצאות החיפוש ובטאב העיון, וכן בתגית PGP בטבלת התוצאות"
            },
            {
                "category": "feature",
                "apps": [
                    "desktop"
                ],
                "en": "A new \"Cite this page\" button, naming whoever made the transcription - MiDRASH, PGP, FGP, a translator, or a community correction.",
                "he": "נוסף כפתור \"צטט דף זה\", המזכיר את מי שיצר את התעתוק — מדרש, PGP, FGP, מתרגם או תיקון קהילתי"
            },
            {
                "category": "feature",
                "apps": [
                    "web"
                ],
                "en": "A print-view button, and a prominent citation button - for the site as a whole and for each page.",
                "he": "לחצן תצוגת הדפסה, וכפתור ציטוט בולט לאתר כולו ולכל דף בנפרד"
            },
            {
                "category": "improvement",
                "apps": [
                    "desktop"
                ],
                "en": "The citation bar at the foot of the app now also credits the application version.",
                "he": "באנר הציטוט בתחתית התוכנה מכיל כעת גם קרדיט לגרסת התוכנה"
            },
            {
                "category": "fix",
                "apps": [
                    "desktop"
                ],
                "en": "The Search tab and the Composition Search tab now have separate exclusion lists.",
                "he": "לשונית החיפוש ולשונית חיפוש החיבורים קיבלו רשימות החרגה נפרדות"
            },
            {
                "category": "fix",
                "apps": [
                    "desktop"
                ],
                "en": "Assorted composition-search bug fixes, and Bodleian (Oxford) images now carry a prominent link to their site.",
                "he": "תיקוני באגים שונים בחיפוש חיבורים, ותמונות ספריות הבודליאנה באוקספורד קיבלו קישור בולט לאתר"
            }
        ]
    },
    {
        "version": "9.1.0",
        "date": "2026-08-27",
        "apps": [
            "desktop"
        ],
        "title": {
            "en": "Search using several witnesses of the same work",
            "he": "חיפוש באמצעות כמה עדי נוסח של אותו טקסט"
        },
        "items": [
            {
                "category": "feature",
                "apps": [
                    "desktop"
                ],
                "en": "Several witnesses of one work: letter-level search can now be given more than one copy of the text you are looking for. Each is searched on its own and the results are merged into one list.",
                "he": "כמה עדי נוסח של יצירה אחת: אפשר לתת לחיפוש ברמת האות יותר מעותק אחד של הטקסט שאתם מחפשים. כל אחד נבדק בנפרד והתוצאות מתמזגות לרשימה אחת."
            },
            {
                "category": "feature",
                "apps": [
                    "desktop"
                ],
                "en": "A Witnesses column shows how many copies point at each manuscript, and Auto-expand repeats the search with the best results as new witnesses. Witness lists are kept after a restart and in search history.",
                "he": "עמודת „עדים\" מראה כמה עדי נוסח מצביעים על כל כתב יד, ו„הרחבה אוטומטית\" חוזרת על החיפוש עם התוצאות הטובות ביותר כעדים נוספים. רשימות העדים נשמרות גם אחרי הפעלה מחדש ובהיסטוריית החיפושים."
            },
            {
                "category": "improvement",
                "apps": [
                    "desktop"
                ],
                "en": "Stop, Pause and Resume work on a search with several witnesses, keeping everything found so far, and Full Recursive Search now works with letter-level search.",
                "he": "אפשר לעצור, להשהות ולהמשיך חיפוש עם כמה עדי נוסח, וכל מה שנמצא עד אז נשמר; גם „חיפוש רקורסיבי מלא\" פועל כעת בחיפוש ברמת האות."
            },
            {
                "category": "feature",
                "apps": [
                    "desktop"
                ],
                "en": "The manuscript viewer now highlights letter-level matches in the page text, and new Prev / Next Manuscript buttons skip the remaining pages of a manuscript you have already read.",
                "he": "צפיין כתב היד מסמן כעת התאמות של חיפוש ברמת האות בטקסט העמוד, ולחצנים חדשים, לכתב היד הבא ולכתב היד הקודם, מדלגים על שאר עמודי כתב היד שכבר קראתם."
            },
            {
                "category": "improvement",
                "apps": [
                    "desktop"
                ],
                "en": "Help compares letter-level and chunk search with measured results, in both languages, and the Hebrew Help now includes the full letter-level search chapter and the Pause/Resume section.",
                "he": "העזרה משווה בין חיפוש ברמת האות לחיפוש מקטעים על סמך מדידות, בשתי השפות, ובעזרה בעברית נוספו הפרק המלא על חיפוש ברמת האות והפרק על השהיה והמשך."
            }
        ]
    },
    {
        "version": "9.0.0",
        "date": "2026-08-16",
        "apps": [
            "web",
            "desktop"
        ],
        "title": {
            "en": "Computed Identifications, the Visual Genizah Atlas, and Letter-Level Search",
            "he": "זיהויים מחושבים, אטלס הגניזה החזותי וחיפוש ברמת האות"
        },
        "items": [
            {
                "category": "feature",
                "apps": [
                    "web"
                ],
                "en": "Computed Identifications (beta): software has matched Genizah fragments to works we already know. Use it to look for new witnesses to a text you study — and judge each match yourself.",
                "he": "זיהויים מחושבים (בטא): אלגוריתם ממוחשב התאים קטעי גניזה לחיבורים מוכרים. השתמשו בו כדי לחפש עדי נוסח חדשים לחיבור שאתם חוקרים — ושפטו כל התאמה בעצמכם."
            },
            {
                "category": "feature",
                "apps": [
                    "web"
                ],
                "en": "Computed identifications can show the matched text: \"View text match\" puts the fragment's own passage beside the work's, with the matching words highlighted. Readers can also send their own verdict on any match.",
                "he": "זיהויים מחושבים יכולים להציג את הטקסט שהותאם: בלחיצה על „הצגת התאמת הטקסט\" מוצג הקטע מכתב היד לצד הקטע מהחיבור, והמילים התואמות מודגשות. אפשר גם לשלוח חוות דעת משלכם על כל התאמה."
            },
            {
                "category": "feature",
                "apps": [
                    "web"
                ],
                "en": "The Visual Genizah Atlas (beta): a new interactive map of textual connections across the Cairo Genizah. Positions and clusters are algorithmically derived from textual connections — proximity reflects textual similarity, not physical provenance.",
                "he": "אטלס הגניזה החזותי (בטא): מפה אינטראקטיבית חדשה של חיבורים טקסטואליים ברחבי גניזת קהיר. המיקומים והאשכולות מחושבים אלגוריתמית מתוך חיבורים טקסטואליים — הקִרבה משקפת דמיון טקסטואלי, לא מקור פיזי משותף."
            },
            {
                "category": "feature",
                "apps": [
                    "web"
                ],
                "en": "An introduction to the Genizah and this site (Start Here): a guided introduction to the Cairo Genizah, prepared searches, selected manuscripts, and research tools.",
                "he": "דף היכרות עם הגניזה ואתר הגניזה („התחילו כאן\"): מבוא מודרך לגניזת קהיר, חיפושים מוכנים, כתבי יד נבחרים וכלי מחקר."
            },
            {
                "category": "feature",
                "apps": [
                    "web"
                ],
                "en": "Letter-level parallels search — faster and more precise. Get the most from the parallels search by entering several textual witnesses.",
                "he": "חיפוש מקבילות ברמת האות - חיפוש מהיר ומדויק יותר. מצו את חיפוש המקבילות בעזרת הזנת כמה עדי נוסח לחיפוש."
            },
            {
                "category": "feature",
                "apps": [
                    "desktop"
                ],
                "en": "Letter-level search: a new way to find parallels in the Composition Search tab. It is much faster than chunk search and returns far fewer unrelated results.",
                "he": "חיפוש ברמת האות: דרך חדשה למצוא מקבילות בלשונית חיפוש חיבורים. הוא מהיר בהרבה מחיפוש מקטעים ומחזיר הרבה פחות תוצאות לא רלוונטיות."
            }
        ]
    }
]
