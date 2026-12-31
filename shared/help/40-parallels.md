@topic parallels
icon: compare_arrows
title: Parallels Search | חיפוש מקבילות
lead: Other copies of a whole text, and quotations from it | עדים נוספים לטקסט שלם, וציטוטים ממנו

@section parallels-start
title: Finding other copies of a text | למצוא עדים נוספים לטקסט
also: composition

@en
Parallels Search takes a whole text, such as a piyyut, a prayer or a passage of a commentary, and finds the manuscripts that share a part of it: other copies of the work, and works that quote it. For a few words, use [Search](#search).

1. [[web]]Paste the text into **Source text**.[[/web]][[desktop]]Paste the text into the box, or press **Load Text File**.[[/desktop]] While you read a manuscript in Browse, [[web]]**Parallels Search**[[/web]][[desktop]]**Search for parallels**[[/desktop]] brings its text here.
2. Start the search. The settings as they stand suit most texts. [[web]]**Stop** ends a search, without results.[[/web]][[desktop]]**Ctrl+Enter** in the text does the same as **Search**.[[/desktop]]
3. Go down [the results](#parallels-results) from the top: the best matches come first. Open one to see your text and the manuscript's side by side.

If the results are full of verses or other quotations, [leave out the texts yours quotes](#filter-texts). [[if witnesses]]If you have more than one copy of the work, [search with all of them](#witnesses).[[/if witnesses]]

[[desktop]]
Formerly called Composition Search.
[[/desktop]]
[[web]]
In the program, this tool was once called Composition Search.
[[/web]]

@he
חיפוש מקבילות מקבל טקסט שלם, כמו פיוט, תפילה או קטע מפירוש, ומוצא את כתבי היד שיש בהם חלק ממנו: עדים נוספים של החיבור, וחיבורים שמצטטים אותו. למילים אחדות השתמשו ב[חיפוש](#search).

1. [[web]]הדביקו את הטקסט ב**טקסט מקור**.[[/web]][[desktop]]הדביקו את הטקסט בתיבה, או לחצו על **טען קובץ טקסט**.[[/desktop]] כשאתם קוראים כתב יד בעיון, [[web]]**חיפוש מקבילות**[[/web]][[desktop]]**חפש מקבילות**[[/desktop]] מביא לכאן את הטקסט שלו.
2. הפעילו את החיפוש. ההגדרות כפי שהן מתאימות לרוב הטקסטים. [[web]]**עצור** מפסיק את החיפוש, בלי להציג תוצאות.[[/web]][[desktop]]**Ctrl+Enter** בתוך הטקסט פועל כמו **חפש**.[[/desktop]]
3. עברו על [התוצאות](#parallels-results) מראש הרשימה: ההתאמות הטובות ביותר מופיעות ראשונות. פתחו תוצאה כדי לראות את הטקסט שלכם ואת כתב היד זה לצד זה.

אם התוצאות מלאות בפסוקים או בציטוטים אחרים, [סננו את הטקסטים שהטקסט שלכם מצטט](#filter-texts). [[if witnesses]]אם יש לכם יותר מעותק אחד של החיבור, [חפשו בעזרת כולם](#witnesses).[[/if witnesses]]

[[desktop]]
לשעבר "חיפוש חיבורים".
[[/desktop]]
[[web]]
בתוכנה נקרא הכלי לשעבר "חיפוש חיבורים".
[[/web]]

@section search-method
title: Two ways to search | שתי דרכי חיפוש
when: passage

@en
{{options:search_method}}

Begin with letter-level search. It pays no attention to spaces and line ends, so a word split in two or a letter misread does not hide a parallel. Turn to chunk search for a very small fragment, or when you want to say how closely the words must match.

[[desktop]]
Letter-level search needs an index of its own. When it is missing, the program offers to download it or to build it; Settings › Indexes does so at any time. [My Library](#my-library) has a letter-level index too, which you build again after its documents change.
[[/desktop]]

@he
{{options:search_method}}

התחילו בחיפוש ברמת האות. הוא מתעלם מרווחים ומסופי שורות, ולכן מילה שנחלקה לשתיים או אות שנקראה לא נכון אינן מסתירות מקבילה. עברו לחיפוש מקטעים כשאתם מחפשים קטע קטן מאוד, או כשאתם רוצים לקבוע עד כמה המילים צריכות להתאים.

[[desktop]]
לחיפוש ברמת האות דרוש אינדקס משלו. כשהוא חסר, התוכנה מציעה להוריד אותו או לבנות אותו; אפשר לעשות זאת בכל עת בהגדרות › אינדקסים. גם ל[ספרייה המקומית](#my-library) יש אינדקס לרמת האות, ויש לבנות אותו מחדש אחרי שהמסמכים שבה משתנים.
[[/desktop]]

@section letter-level-options
title: Options of letter-level search | האפשרויות של חיפוש ברמת האות
when: passage

@en
{{options:match_width,passage_length,search_depth}}

[[desktop]]
A letter-level search of one text cannot be paused or stopped: **Stop**, Esc and closing the window wait for it to finish.
[[/desktop]]

**Marked words.** When a certain name or phrase tells you that a parallel is the right one, put an asterisk on each side of it in your text: `*word*`. The search does not change, but a parallel with a marked word near it is marked in the results, and **Show only parallels with a marked word nearby** keeps only those.

@he
{{options:match_width,passage_length,search_depth}}

[[desktop]]
חיפוש ברמת האות של טקסט אחד אי אפשר להשהות או לעצור: **עצור**, Esc וסגירת החלון ממתינים לסיומו.
[[/desktop]]

**מילות זיהוי.** כשיש שם או ביטוי שלפיו תדעו שהמקבילה היא הנכונה, כתבו כוכבית מכל צד שלו בטקסט שלכם: `*השעירים*`. החיפוש אינו משתנה, אבל מקבילה שיש לידה מילה כזאת מסומנת בתוצאות, ו**הצג רק מקבילות שלידן נמצאה מילת זיהוי** משאיר רק אותן.

@section witnesses
title: Searching with several copies | חיפוש בעזרת כמה עדים
when: witnesses

@en
Each copy of a work leads to manuscripts that another copy misses. Letter-level search can take several copies, search with each of them and join the results into one list. Do not paste them all into the main box: there, together, they find less than one good copy does.

Open **Witnesses**, [[web]]under the text box,[[/web]][[desktop]]beside the letter-level options,[[/desktop]] and add copies:

- **Add witness text** takes a text you paste. [[web]]If you paste several copies with blank lines between them, tick the box that says so.[[/web]]
[[desktop]]
- **Load from files...** takes each file as one copy. With **Split each file on blank lines**, a file can hold several.
[[/desktop]]
- **Search with these too** takes the results you ticked, and searches with the pages that matched.

**Search now** then searches with the copies you added. **Run auto-expand now** goes on by itself, from the best results to the best of what they find. It reaches further, and brings more that has nothing to do with your text.

Each result says how many of the copies led to it, and you can sort by that number. When you remove a copy, what it alone brought goes with it. [[desktop]]Unlike a search with one text, a search with several can be stopped, and what was found stays.[[/desktop]]

@he
כל עותק של חיבור מוביל לכתבי יד שעותק אחר מחמיץ. בחיפוש ברמת האות אפשר לתת כמה עותקים, לחפש בעזרת כל אחד מהם ולקבל רשימה אחת של תוצאות. אל תדביקו את כולם בתיבה הראשית: שם הם מוצאים יחד פחות מעותק טוב אחד.

פתחו את **עדים**, [[web]]מתחת לתיבת הטקסט,[[/web]][[desktop]]ליד האפשרויות של רמת האות,[[/desktop]] והוסיפו עותקים:

- **הוספת עד נוסח** מקבל טקסט שאתם מדביקים. [[web]]אם אתם מדביקים כמה עותקים ושורות ריקות ביניהם, סמנו את התיבה שאומרת זאת.[[/web]]
[[desktop]]
- **טען מקבצים...** מקבל כל קובץ כעותק אחד. עם **פצל כל קובץ לפי שורות ריקות**, קובץ יכול להכיל כמה עותקים.
[[/desktop]]
- **חפש גם עם אלו** לוקח את התוצאות שסימנתם, ומחפש בעזרת העמודים שהתאימו.

אחר כך **חפש עכשיו** מחפש בעזרת העותקים שהוספתם. **הפעל הרחבה אוטומטית** ממשיך מעצמו, מן התוצאות הטובות ביותר אל הטובות שבין אלה שהן מוצאות. כך מגיעים רחוק יותר, אבל מתקבלות גם יותר תוצאות שאינן קשורות לטקסט שלכם.

בכל תוצאה כתוב כמה מן העותקים הובילו אליה, ואפשר למיין לפי המספר הזה. כשמסירים עותק, מה שרק הוא הביא יוצא איתו. [[desktop]]שלא כמו חיפוש בעזרת טקסט אחד, חיפוש בעזרת כמה עותקים אפשר לעצור, ומה שנמצא נשאר.[[/desktop]]

@section chunk-options
title: Chunk search | חיפוש מקטעים

@en
Chunk search divides your text into short runs of words, looks for each of them, and puts first the manuscripts in which it found the most. To search with several copies of a work, paste them all into the box.

{{options:search_mode,chunk_size,max_frequency,min_chunks}}

[[desktop]]
- **Filter >**: a catalogue title that more results than this share is gathered into one group in the Appendix, so that it does not fill the main list.
- **Sort by shelfmark only**: one list in the order of the shelfmarks, without the groups.

How many letters may change in a word is set on the Search tab, beside the **Basic** level of Variants.

**Search again with the results**, under the list, searches once more with the text of the pages that were found. When you tick some of the results, it uses only those.
[[/desktop]]

For copies whose transcription is badly garbled, there is also [Lab Mode](#lab).

@he
חיפוש מקטעים מחלק את הטקסט שלכם לרצפים קצרים של מילים, מחפש כל אחד מהם, ומציג תחילה את כתבי היד שנמצאו בהם הכי הרבה מקטעים. כדי לחפש בעזרת כמה עותקים של חיבור, הדביקו את כולם בתיבה.

{{options:search_mode,chunk_size,max_frequency,min_chunks}}

[[desktop]]
- **סינון >**: כותרת בקטלוג שמשותפת ליותר תוצאות מן המספר הזה נאספת לקבוצה אחת בנספח, כדי שלא תמלא את הרשימה הראשית.
- **מיין לפי מספר מדף בלבד**: רשימה אחת לפי סדר מספרי המדף, בלי הקבוצות.

כמה אותיות יכולות להשתנות במילה קובעים בלשונית החיפוש, ליד הרמה **בסיסי** של הווריאנטים.

**חפש שוב בעזרת התוצאות**, מתחת לרשימה, מחפש פעם נוספת בעזרת הטקסט של העמודים שנמצאו. אם סימנתם חלק מן התוצאות, החיפוש נעשה רק בעזרתן.
[[/desktop]]

לעותקים שהתעתיק שלהם משובש מאוד יש גם [מצב מעבדה](#lab).

@section cross-paragraph
title: Matches that run across paragraphs | התאמות שחוצות פסקאות

@en
This is an option of chunk search.

{{options:paragraph_search}}

In the results, [[web]]the badge **Cross-paragraph** marks such a match.[[/web]][[desktop]]a link sign beside the score marks such a match.[[/desktop]]

With any choice but **Full search**, a button beside the choices opens **Advanced cross-paragraph settings**: how much higher these matches are ranked, how many of them a result must have, and how many words must stand between two separators for both to count.

@he
זו אפשרות של חיפוש מקטעים.

{{options:paragraph_search}}

בתוצאות, [[web]]התגית **חוצה-פסקה** מסמנת התאמה כזאת.[[/web]][[desktop]]סמל של קישור ליד הציון מסמן התאמה כזאת.[[/desktop]]

בכל בחירה מלבד **חיפוש מלא**, כפתור ליד האפשרויות פותח את **הגדרות חוצה-פסקאות מתקדמות**: עד כמה ההתאמות האלה מדורגות גבוה יותר, כמה מהן צריכות להיות בתוצאה, וכמה מילים צריכות לעמוד בין שני מפרידים כדי ששניהם ייחשבו.

@section filter-texts
title: Leaving out quotations and known texts | סינון ציטוטים וטקסטים ידועים

@en
A text full of verses finds every manuscript that has those verses. Load the texts it quotes, and whatever matches only them is set aside.

[[web]]
Open **Filter text (exclude known sources)**, and press **Tanakh**, **Mishnah** or **Talmud**. **More Sources...** lists the rest of the Sefaria library, **Search Sefaria** loads a text by its reference, such as "Rashi on Genesis 1", and **Add Custom Text** takes one that you paste. The matches move to **Excluded Results**. The texts stay for your next searches, until you remove them.
[[/web]]
[[desktop]]
Press **Filter texts**, then **Quoted texts...**. Choose **Tanakh**, **Mishnah** or **Talmud**, find another text with **More Sources...** or **Search Sefaria**, or paste one with **Add Custom Text**. The matches move to the **Filtered** group.

The same menu has two more filters, for letter-level search of the Genizah only:

- **Quoting texts...** sets aside works that quote yours, as the Rif quotes the Talmud. Load the passage that discusses your text, with its quotations, and not a whole book. A page is set aside when it has a long run of letters that are in the quoting work and not in your text, so copies of your own text stay.
- **Add condition...** keeps only the results where another text appears too, for example on the image before or after. If the text has several versions, put a blank line between them; one of them is enough.

For both, choose where to look: on the same image, on an adjacent one, or anywhere in the manuscript. The filters you set are listed under your text, where you can change or remove them. What they take out moves to the group **Removed by a condition**, with the reason. While one is set, auto-expand is not available, and the results are not kept when you close the program.
[[/desktop]]

@he
טקסט מלא בפסוקים מוצא כל כתב יד שיש בו אותם פסוקים. טענו את הטקסטים שהוא מצטט, ומה שמתאים רק להם יוצא מן התוצאות.

[[web]]
פתחו את **טקסט סינון (הסרת מקורות ידועים)** ולחצו על **תנ"ך**, **משנה** או **תלמוד בבלי**. **עוד מקורות...** מציג את שאר ספריית ספריא, **חפש בספריא** טוען טקסט לפי הפניה, כמו "רש"י על בראשית א", ו**הוסף טקסט מותאם** מקבל טקסט שאתם מדביקים. ההתאמות עוברות אל **תוצאות שהוחרגו**. הטקסטים נשארים גם לחיפושים הבאים, עד שתסירו אותם.
[[/web]]
[[desktop]]
לחצו על **סנן טקסטים** ואז על **מקורות מצוטטים...**. בחרו **תנ"ך**, **משנה** או **תלמוד בבלי**, מצאו טקסט אחר דרך **עוד מקורות...** או **חפש בספריא**, או הדביקו טקסט ב**הוסף טקסט מותאם**. ההתאמות עוברות לקבוצה **מסוננים**.

באותו תפריט יש שני סינונים נוספים, לחיפוש ברמת האות בגניזה בלבד:

- **חיבורים מצטטים...** מוציא חיבורים שמצטטים את שלכם, כמו הרי"ף המצטט את התלמוד. טענו את הקטע שעוסק בטקסט שלכם, עם הציטוטים שבו, ולא ספר שלם. עמוד יוצא כשיש בו רצף ארוך של אותיות שנמצא בחיבור המצטט ולא בטקסט שלכם, וכך עותקים של הטקסט שלכם נשארים.
- **הוסף תנאי...** משאיר רק תוצאות שמופיע בהן גם טקסט נוסף, למשל בתמונה שלפניהן או אחריהן. אם יש לטקסט כמה נוסחים, הפרידו ביניהם בשורה ריקה; די באחד מהם.

בשניהם בחרו היכן לחפש: באותה תמונה, בתמונה סמוכה או בכל כתב היד. הסינונים שהגדרתם מופיעים מתחת לטקסט, ושם אפשר לשנות או להסיר אותם. מה שיצא בגללם עובר לקבוצה **הוסרו בגלל תנאי**, עם הסיבה. כל עוד מוגדר סינון כזה, ההרחבה האוטומטית אינה זמינה, והתוצאות אינן נשמרות כשסוגרים את התוכנה.
[[/desktop]]

@section advanced-options
title: Choosing the manuscripts | בחירת כתבי היד

@en
[[web]]
- **Search only in...** limits the search before it starts: to a domain, an author, a work or manuscripts of one kind, or to all but these. It works [as on the Search page](#filters). **Import exclusions** brings the manuscripts you hid there.
- **Exclude this manuscript**, on a result, moves it to **Excluded Shelfmarks**, under the results. **Restore** brings it back.
[[/web]]
[[desktop]]
- **Focus Search** limits the search before it starts, by domain, author, date and more. It works [as on the Search tab](#filters).
- **Exclude Shelfmarks** takes a list of manuscripts you already know, and moves them to the **Excluded** group.
- The list beside **Search** chooses where to look: in the Genizah, in [My Library](#my-library) or in both.
[[/desktop]]
- **Filter by domains** [[web]]and **Filter by library** narrow[[/web]][[desktop]]narrows[[/desktop]] results you already have. [[web]]Your choice of libraries is kept for later searches.[[/web]]

@he
[[web]]
- **חפש רק ב...** מגביל את החיפוש עוד לפני שהוא מתחיל: לתחום, למחבר, לחיבור או לכתבי יד מסוג מסוים, או לכל השאר. הוא פועל [כמו בעמוד החיפוש](#filters). **ייבא רשימת הסתרה** מביא את כתבי היד שהסתרתם שם.
- **הסתר כתב יד זה**, בתוצאה, מעביר אותה אל **מספרי מדף מוחרגים**, מתחת לתוצאות. **שחזר** מחזיר אותה.
[[/web]]
[[desktop]]
- **מקד חיפוש** מגביל את החיפוש עוד לפני שהוא מתחיל, לפי תחום, מחבר, תאריך ועוד. הוא פועל [כמו בלשונית החיפוש](#filters).
- **החרג מספרי מדף** מקבל רשימה של כתבי יד שאתם כבר מכירים, ומעביר אותם לקבוצה **מוחרגים**.
- הרשימה שליד **חפש** קובעת היכן לחפש: בגניזה, ב[ספרייה המקומית](#my-library) או בשתיהן.
[[/desktop]]
- **סנן לפי תחומים** [[web]]ו**סינון לפי ספרייה** מצמצמים[[/web]][[desktop]]מצמצם[[/desktop]] תוצאות שכבר התקבלו. [[web]]בחירת הספריות נשמרת גם לחיפושים הבאים.[[/web]]

@section parallels-results
title: Reading the results | קריאת התוצאות

@en
[[web]]
Each manuscript is one result, with its highest score (**Max**) and its average (**Avg**). Press it to see the matches: your text and the manuscript's side by side, with what they share highlighted.
[[/web]]
[[desktop]]
Double-click a result to open it in the Manuscript Viewer: the match is marked in red, and your own text stands beside it with the same part marked. Each result is a page, so several in a row may be of one manuscript; **Next Manuscript ▶▶** and **◀◀ Prev Manuscript** skip to another one.

What was set aside is not lost: it stands in groups of its own under the main results, such as **Filtered** and **Excluded**.
[[/desktop]]

![A result: your text and the manuscript's, with what they share marked](picture:parallel)

[[if passage]]
In letter-level search the score is the number of letters the two texts share, so a longer match stands higher. In chunk search it says how well the chunks matched. Scores of one method cannot be compared with those of the other.
[[/if passage]]

[[web]]
The icons over the results save them as a Word, Excel or JSON file. **Parallels Search History** opens your earlier searches.
[[/web]]
[[desktop]]
**☆ List**, under the results, adds the ticked ones to a [list](#lists). **Save Report**, beside it, saves the results as Excel, CSV, text or Word. The arrow beside the title, at the top, opens your earlier searches.
[[/desktop]]

@he
[[web]]
כל כתב יד הוא תוצאה אחת, עם הציון הגבוה ביותר שלו (**מקס'**) והציון הממוצע (**ממוצע**). לחצו עליו כדי לראות את ההתאמות: הטקסט שלכם ושל כתב היד זה לצד זה, ומה שמשותף להם מודגש.
[[/web]]
[[desktop]]
לחצו פעמיים על תוצאה כדי לפתוח אותה במציג כתבי היד: ההתאמה מסומנת באדום, ולצידה הטקסט שלכם, ואותו חלק מסומן גם בו. כל תוצאה היא עמוד, ולכן כמה תוצאות רצופות יכולות להיות מאותו כתב יד; **לכתב היד הבא ◀◀** ו-**▶▶ לכתב היד הקודם** מדלגים לכתב יד אחר.

מה שיצא מן התוצאות לא אבד: הוא נמצא בקבוצות משלו מתחת לתוצאות הראשיות, כמו **מסוננים** ו**מוחרגים**.
[[/desktop]]

![תוצאה: הטקסט שלכם והטקסט של כתב היד, והמשותף לשניהם מסומן](picture:parallel)

[[if passage]]
בחיפוש ברמת האות הציון הוא מספר האותיות המשותפות לשני הטקסטים, ולכן התאמה ארוכה יותר עומדת גבוה יותר. בחיפוש מקטעים הוא אומר עד כמה המקטעים התאימו. אי אפשר להשוות ציונים של שיטה אחת לציונים של האחרת.
[[/if passage]]

[[web]]
הסמלים שמעל התוצאות שומרים אותן כקובץ Word, Excel או JSON. **היסטוריית חיפוש מקבילות** פותחת את החיפושים הקודמים שלכם.
[[/web]]
[[desktop]]
**☆ רשימה**, מתחת לתוצאות, מוסיף את המסומנות ל[רשימה](#lists). **שמור דוח**, לידו, שומר את התוצאות כקובץ Excel, CSV, טקסט או Word. החץ שליד הכותרת, למעלה, פותח את החיפושים הקודמים שלכם.
[[/desktop]]
