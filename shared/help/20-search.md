@topic search
icon: search
title: Search | חיפוש
lead: Finding words in the texts, and narrowing down what was found | איך מוצאים מילים בטקסטים, ואיך מצמצמים את מה שנמצא

@section search-basics
title: How to search | איך מחפשים

@en
Type the words as they would stand in the manuscript, and press **Search**. Each page that has them is a result.

- **Begin with few words:** two or three that are not common. One word that the computer misread is enough to hide a page from an Exact search.
- **Too few results?** Choose **Variants** as the mode, and in it **Fuzzy**: it also finds words whose spelling is close. See [the search modes](#search-modes).
- **Words that need not be adjacent:** **Gap** is how many other words may stand between them, up to 10[[desktop]] (in **Advanced**, any number)[[/desktop]]. The box is shown only in the modes that use it.
- **A shelfmark:** typed in the box, it is searched as a shelfmark, and a line above the results offers **Search as text instead**. A system number opens its manuscript in [Browse by Shelfmark](#browse).
- **Nothing found?** You are offered the same words in another mode[[if catalog]] or in the catalogue[[/if catalog]][[if passage]], and a long passage in [Parallels Search](#parallels)[[/if passage]].
[[web]]
- **Search History**, the clock icon, runs a recent search again, with its mode, its gap and its choices in **Search only in...**. Excluded words and Lab Mode stay as they are now.
[[/web]]
[[desktop]]
- **Where to search:** the list beside the mode chooses the Genizah, your own documents in [My Library](#my-library), or both.
- **Recent searches:** the arrow at the end of the query box, or the Down key in it, lists them; click one to run it again with the settings it had. ☆ keeps a search at the top of the list.
[[/desktop]]

@he
הקלידו את המילים כפי שהן אמורות להיות כתובות בכתב היד, ולחצו על **חפש**. כל עמוד שהמילים נמצאות בו הוא תוצאה.

- **התחילו במילים מעטות:** שתיים או שלוש שאינן נפוצות. די במילה אחת שהמחשב קרא לא נכון כדי שחיפוש מדויק לא ימצא את העמוד.
- **יש מעט מדי תוצאות?** בחרו במצב **וריאנטים**, ובתוכו **מקורב**: הוא מוצא גם מילים שהכתיב שלהן קרוב. ראו [מצבי החיפוש](#search-modes).
- **מילים שאינן צמודות:** **מרווח** הוא מספר המילים האחרות שיכולות לעמוד ביניהן, עד 10[[desktop]] (במצב **מתקדם**, כל מספר)[[/desktop]]. התיבה מופיעה רק במצבים שמשתמשים בה.
- **מספר מדף:** כשמקלידים אותו בתיבה מחפשים אותו כמספר מדף, ושורה מעל התוצאות מציעה **חפשו כטקסט במקום זאת**. מספר מערכת פותח את כתב היד שלו ב[עיון לפי מספר מדף](#browse).
- **לא נמצא דבר?** מוצע לכם לחפש את אותן מילים במצב אחר[[if catalog]] או בקטלוג[[/if catalog]][[if passage]], וקטע ארוך ב[חיפוש מקבילות](#parallels)[[/if passage]].
[[web]]
- **היסטוריית חיפוש**, סמל השעון, מריצה שוב חיפוש קודם, עם המצב, המרווח והבחירות של **חפש רק ב...** שהיו לו. המילים להחרגה ומצב מעבדה נשארים כפי שהם עכשיו.
[[/web]]
[[desktop]]
- **היכן לחפש:** ברשימה שליד מצב החיפוש בוחרים אם לחפש בגניזה, במסמכים שלכם שב[ספרייה המקומית](#my-library), או בשתיהן.
- **חיפושים אחרונים:** החץ שבקצה תיבת החיפוש, או מקש החץ למטה בתוכה, מציג אותם; לחצו על אחד מהם כדי להריץ אותו שוב עם ההגדרות שהיו לו. ☆ משאיר חיפוש בראש הרשימה.
[[/desktop]]

@section search-modes
title: The search modes | מצבי החיפוש

@en
Choose a mode from the list beside the search box, or type its sign and a space before the words.

| Sign | Mode |
|---|---|
| `=` | Exact |
| `?` | Variants, Basic |
| `??` | Variants, Extended |
| `???` | Variants, Maximum |
| `~` | Variants, Fuzzy |
| `&` | Advanced |
| `$` | Title |
[[if catalog]]
| `%` | Catalog |
[[/if catalog]]
| `#` | Shelfmark |

{{options:search_tab_mode,variant_options}}

More on [Advanced Search](#responsa), on [regular expressions](#regex) and on the [Princeton data](#pgp).

**Title** has a **Fuzzy search** box: with it, each word may stand anywhere in the title, in any order, in plene or defective spelling.

[[if catalog]]
**Catalog** reads the FJMS catalogue, the PGP descriptions and the library titles, with their automatic translations unless you clear **Automatic translations**. **Fuzzy search** adds plene and defective spellings, and close spellings in Latin letters. Each result shows the catalogue text that matched and its source, and the manuscript opens [[web]]with those catalogue records.[[/web]][[desktop]]with [**Info**](#browse) at those records, your words marked in red. Records that Info does not have are in the box **Found in the catalogue records**.[[/desktop]]
[[/if catalog]]

[[web]]
In [Settings](/settings) you choose the mode a new search opens with.
[[/web]]
[[desktop]]
In [the search settings](#search-settings) you choose the mode the program opens with.
[[/desktop]]

@he
בחרו מצב ברשימה שליד תיבת החיפוש, או הקלידו את הסימן שלו ורווח לפני המילים.

| סימן | מצב |
|---|---|
| `=` | מדויק |
| `?` | וריאנטים, בסיסי |
| `??` | וריאנטים, מורחב |
| `???` | וריאנטים, מרבי |
| `~` | וריאנטים, מקורב |
| `&` | מתקדם |
| `$` | כותרת |
[[if catalog]]
| `%` | קטלוג |
[[/if catalog]]
| `#` | מספר מדף |

{{options:search_tab_mode,variant_options}}

עוד על [חיפוש מתקדם](#responsa), על [ביטויים רגולריים](#regex) ועל [נתוני פרינסטון](#pgp).

במצב **כותרת** יש תיבת סימון **חיפוש מקורב**: כשהיא מסומנת, כל מילה יכולה להופיע בכל מקום בכותרת, בכל סדר, בכתיב מלא או חסר.

[[if catalog]]
במצב **קטלוג** מחפשים בקטלוג FJMS, בתיאורי PGP ובכותרות הספריות, וגם בתרגומים האוטומטיים שלהם, אלא אם הסרתם את הסימון מ**תרגומים אוטומטיים**. **חיפוש מקורב** מוסיף כתיב מלא וחסר, וכתיב קרוב באותיות לטיניות. כל תוצאה מציגה את הטקסט מהקטלוג שבו נמצאה ההתאמה ואת מקורו, וכתב היד נפתח [[web]]עם רשומות הקטלוג האלה.[[/web]][[desktop]]עם החלונית [**מידע**](#browse), ברשומות האלה, והמילים מסומנות בהן באדום. רשומות שאינן בחלונית מופיעות בתיבה **נמצא ברשומות הקטלוג**.[[/desktop]]
[[/if catalog]]

[[web]]
ב[הגדרות](/settings) בוחרים באיזה מצב נפתח חיפוש חדש.
[[/web]]
[[desktop]]
ב[הגדרות החיפוש](#search-settings) בוחרים באיזה מצב נפתחת התוכנה.
[[/desktop]]

@section results
title: The results | התוצאות

@en
The line above the results says how many there are, and in how many shelfmarks. A **+** after the number means that the list is not complete.

![Results of a search, with the names of their buttons](picture:result)

[[web]]
- **To read a result,** click it: its text and image open under it. **Quick View** shows them larger, over the list, and **Browse the shelfmark** opens the manuscript in [Browse](#browse). The [keys](#shortcuts) of Quick View go from result to result. The two arrows beside the shelfmark go along the shelf instead, to the previous and next shelfmark, whether or not the search found it; a button over the text then leads back to the result.
- **To filter,** use the buttons beside the number: **Domains**, **Prints**, **PGP**, **Scholarly transcriptions** and **Filter by library**. The menu of each says how many results every choice leaves.
- **Badges:** the coloured badges on a result have the same choices: show only the results like it, or hide them. Most of them also lead to [Browse by Identification](#catalog-browse).
- **Filter Results** filters by words in the shelfmark, the title or the text, and by the measurements of the page.
- The filters stay on for your next search; for words you typed in **Filter Results**, press **Apply Filters** again. **Reset filters** clears them all.
[[/web]]
[[desktop]]
- **To read a result,** double-click it or press the eye beside it: it opens in the Manuscript Viewer. The open book opens it in [Browse by Shelfmark](#browse). In the viewer, the two arrows beside the shelfmark go along the shelf instead, to the previous and next shelfmark, whether or not the search found it; a button over the text then leads back to the result.
- **To filter by a column,** press the funnel in its header. In **Library**, **Shelfmark**, **Title**, **Snippet** and **Domain** you type what to look for. **Exact phrase** looks for it just as you typed it; with **All words** or **Any of the words**, put spaces between words, or commas between terms of several words, such as T-S 12, ENA 2. In **Printed**, each press goes on to the next choice: without prints, only prints, everything.
- **Filter:**, above the results, has **Domains** and **Measurements**, and also **Filter Local** when documents of your own are among the results.
- A right click on the header chooses which columns are shown.
[[/desktop]]
- **Add to List**, the star, keeps a result in one of your [lists](#lists).
- **Export** saves all the results, or only those you ticked, [[web]]for Word or Excel, or as JSON[[/web]][[desktop]]as XLSX, CSV, TXT or DOCX[[/desktop]].

**Stop** ends a search.[[web]] The first results stay, if they are on the page by then.[[/web]][[desktop]] What it has found stays, and its number is marked **Partial results**.[[/desktop]]

[[desktop]]
⏸ pauses a long search, and ▶ goes on from the same point. Closing the program ends a paused search. Parallels Search has the same buttons, but a letter-level search of one text cannot be paused or stopped.
[[/desktop]]

@he
השורה שמעל התוצאות אומרת כמה תוצאות יש, ובכמה מספרי מדף. **+** אחרי המספר אומר שהרשימה אינה מלאה.

![תוצאות של חיפוש, ושמות הכפתורים שלהן](picture:result)

[[web]]
- **כדי לקרוא תוצאה,** לחצו עליה: הטקסט והתמונה שלה נפתחים מתחתיה. **מבט מהיר** מציג אותם בגדול מעל הרשימה, ו**עיון במספר המדף** פותח את כתב היד ב[עיון](#browse). ה[מקשים](#shortcuts) של המבט המהיר עוברים מתוצאה לתוצאה. שני החצים שליד מספר המדף עוברים על המדף עצמו, אל מספר המדף הקודם והבא, גם אם החיפוש לא מצא אותו; כפתור שמעל הטקסט מחזיר אתכם אל התוצאה.
- **כדי לסנן,** השתמשו בכפתורים שליד המספר: **תחומים**, **דפוסים**, **PGP**, **תעתיקים מדעיים** ו**סינון לפי ספרייה**. בתפריט של כל אחד כתוב כמה תוצאות משאירה כל בחירה.
- **תגיות:** התגיות הצבעוניות שעל תוצאה מציעות אותן בחירות: להציג רק תוצאות כמוה, או להסתיר אותן. רובן מובילות גם אל [עיון לפי זיהוי](#catalog-browse).
- **סנן תוצאות** מסנן לפי מילים במספר המדף, בכותרת או בטקסט, ולפי מידות העמוד.
- הסינונים נשארים גם בחיפוש הבא; את המילים שהקלדתם ב**סנן תוצאות** יש להחיל שוב, בלחיצה על **החל מסננים**. **נקה סינונים** מבטל את כולם.
[[/web]]
[[desktop]]
- **כדי לקרוא תוצאה,** לחצו עליה לחיצה כפולה, או לחצו על העין שלידה: היא נפתחת במציג כתבי היד. הספר הפתוח פותח אותה ב[עיון לפי מספר מדף](#browse). במציג, שני החצים שליד מספר המדף עוברים על המדף עצמו, אל מספר המדף הקודם והבא, גם אם החיפוש לא מצא אותו; כפתור שמעל הטקסט מחזיר אתכם אל התוצאה.
- **כדי לסנן לפי עמודה,** לחצו על המשפך שבכותרת שלה. ב**ספרייה**, ב**מספר מדף**, ב**כותרת**, ב**קטע** וב**תחום** מקלידים מה לחפש. **ביטוי מדויק** מחפש אותו בדיוק כפי שהקלדתם; ב**כל המילים** או ב**אחת המילים** שימו רווח בין מילים, או פסיק בין מונחים של כמה מילים, כמו T-S 12, ENA 2. ב**דפוס** כל לחיצה עוברת לבחירה הבאה: בלי דפוסים, דפוסים בלבד, הכול.
- בשורת **סינון:**, מעל התוצאות, נמצאים **תחומים** ו**מידות**, וגם **סנן מקומי** כשיש בתוצאות מסמכים שלכם.
- לחיצה ימנית על כותרות העמודות בוחרת אילו עמודות מוצגות.
[[/desktop]]
- **הוספה לרשימה**, הכוכב, שומרת תוצאה באחת מה[רשימות](#lists) שלכם.
- **ייצוא** שומר את כל התוצאות, או רק את אלה שסימנתם, [[web]]ל-Word או ל-Excel, או כקובץ JSON[[/web]][[desktop]]כקובץ XLSX, CSV, TXT או DOCX[[/desktop]].

**עצור** מפסיק את החיפוש.[[web]] התוצאות הראשונות נשארות, אם כבר הופיעו בעמוד.[[/web]][[desktop]] מה שכבר נמצא נשאר, וליד המספר כתוב **תוצאות חלקיות**.[[/desktop]]

[[desktop]]
⏸ משהה חיפוש ארוך, ו-▶ ממשיך מאותה נקודה. סגירת התוכנה מסיימת חיפוש מושהה. בחיפוש מקבילות יש אותם כפתורים, אבל חיפוש ברמת האות של טקסט אחד אי אפשר להשהות או לעצור.
[[/desktop]]

@section filters
title: Search only in... | חפש רק ב...

@en
Before a search you can choose the manuscripts it reads: of one domain, by one author, from one period. [[web]]Open **Search only in...**, the funnel beside the search box.[[/web]][[desktop]]Press **Focus Search**, under the search box; its window is **Search only in...**.[[/desktop]] It counts the manuscripts that fit your choices.

- [[web]]**Domain**[[/web]][[desktop]]**Subject Domain**[[/desktop]], **Author** and **Work** take one choice or more. **Include** searches only in what you chose, **Exclude** in everything else.
- **Manuscript features** opens a window of what the catalogue says of a manuscript and what the computer measured in it: period, language, script, vocalization, columns, lines, size, material and more. In each list choose **Only these** or **All except these**.
- [[web]]**Catalog description**[[/web]][[desktop]]**Catalog Data Text**[[/desktop]] asks for words in the catalogue's description of the manuscript, or rules them out.
- [[web]]**Exclude Printed** leaves out printed books.[[/web]][[desktop]]**Type** leaves out printed books, or searches only in them.[[/desktop]]

Your choices are shown as tags [[web]]above the results[[/web]][[desktop]]under the search box, all but **Printed only**[[/desktop]], and hold for the next searches too until you remove them.

**By words:** [[web]]**Exclude words in the text**, under **More options**,[[/web]][[desktop]]**Exclude words**, under the search box,[[/desktop]] leaves out the pages whose text has any of the words you type there.

**By library:** the library is chosen after the search. [[web]]In **Filter by library**, above the results, choose **Show only selected** or **Hide selected**, tick the libraries and press **Apply**; your choice is kept for later searches. Hide RNL, for example, when its complete manuscripts, most of them not from the Cairo Genizah, get in the way.[[/web]][[desktop]]Press the funnel in the header of the **Library** column, and type the libraries to show. For several, choose **Any of the words**; to hide them, tick the box that excludes matches.[[/desktop]]

@he
לפני החיפוש אפשר לבחור באילו כתבי יד הוא ייעשה: מתחום אחד, של מחבר אחד, מתקופה אחת. [[web]]פתחו את **חפש רק ב...**, המשפך שליד תיבת החיפוש.[[/web]][[desktop]]לחצו על **מקד חיפוש**, מתחת לתיבת החיפוש; נפתח החלון **חפש רק ב...**.[[/desktop]] מוצג בו כמה כתבי יד מתאימים לבחירות שלכם.

- ב[[web]]**תחום**[[/web]][[desktop]]**תחום נושא**[[/desktop]], ב**מחבר** וב**חיבור** בוחרים אפשרות אחת או יותר. **כלול** מחפש רק במה שבחרתם, ו**שלילה** בכל השאר.
- **מאפייני כתב היד** פותח חלון של מה שהקטלוג אומר על כתב היד ושל מה שמדד בו המחשב: תקופה, שפה, כתב, ניקוד, טורים, שורות, גודל, חומר ועוד. בכל רשימה בחרו **רק אלה** או **הכול חוץ מאלה**.
- [[web]]**תיאור בקטלוג**[[/web]][[desktop]]**טקסט נתוני קטלוג**[[/desktop]] דורש מילים שיופיעו בתיאור של כתב היד בקטלוג, או שולל אותן.
- [[web]]**הסתר מודפסים** משאיר בחוץ ספרים מודפסים.[[/web]][[desktop]]**סוג** משאיר בחוץ ספרים מודפסים, או מחפש רק בהם.[[/desktop]]

הבחירות שלכם מוצגות כתגיות [[web]]מעל התוצאות[[/web]][[desktop]]מתחת לתיבת החיפוש, חוץ מ**דפוסים בלבד**[[/desktop]], וחלות גם על החיפושים הבאים עד שתסירו אותן.

**לפי מילים:** [[web]]**החרג מילים בטקסט**, תחת **אפשרויות נוספות**,[[/web]][[desktop]]**החרגת מילים**, מתחת לתיבת החיפוש,[[/desktop]] משאיר בחוץ עמודים שיש בטקסט שלהם אחת מן המילים שתקלידו שם.

**לפי ספרייה:** את הספרייה בוחרים אחרי החיפוש. [[web]]ב**סינון לפי ספרייה**, מעל התוצאות, בחרו **הצג רק נבחרות** או **הסתר נבחרות**, סמנו את הספריות ולחצו על **החל**; הבחירה נשמרת לחיפושים הבאים. הסתירו למשל את RNL, כשכתבי היד השלמים שלה, שרובם אינם מן הגניזה הקהירית, מפריעים לכם.[[/web]][[desktop]]לחצו על המשפך שבכותרת העמודה **ספרייה**, והקלידו אילו ספריות להציג. לכמה ספריות בחרו **אחת המילים**; כדי להסתיר אותן, סמנו שם את התיבה שמוציאה את ההתאמות.[[/desktop]]

@section search-within
title: Search within the results | חיפוש בתוך התוצאות

@en
To find manuscripts that have two things, search for the first, press **Search within the results**, and search for the second: the second search reads only the manuscripts found in the first. You can go on like this, and change the mode on the way, from a shelfmark to words, for example.

- The steps stand in a row. [[web]]The × on a step[[/web]][[desktop]]A click on a step[[/desktop]] removes it and those after it; **Clear all** goes back to searching everything.
- The words may stand on different pages of a manuscript, "חנוכה" on one and "נרות" on another. **Only results with all terms**, shown from the second step on, leaves only the pages that have them all.

@he
כדי למצוא כתבי יד שיש בהם שני דברים, חפשו את הראשון, לחצו על **חפש בתוך התוצאות**, וחפשו את השני: החיפוש השני נעשה רק בכתבי היד שנמצאו בראשון. אפשר להמשיך כך הלאה, וגם להחליף מצב בדרך, למשל ממספר מדף למילים.

- השלבים מופיעים בשורה. [[web]]ה-× שעל שלב מסיר[[/web]][[desktop]]לחיצה על שלב מסירה[[/desktop]] אותו ואת אלה שאחריו; **נקה הכל** מחזיר לחיפוש בכל החומר.
- המילים יכולות להופיע בעמודים שונים של כתב היד, "חנוכה" בעמוד אחד ו"נרות" בעמוד אחר. **רק תוצאות עם כל המונחים**, שמופיע מן השלב השני, משאיר רק עמודים שכל המילים נמצאות בהם.

@section exclude-manuscripts
title: Leaving out shelfmarks you know | החרגת מספרי מדף מוכרים

@en
When you already know some of the fragments, leave them out and see only the rest. [[web]]**Exclude known shelfmarks** is in **Search only in...** and in **Filter Results**.[[/web]][[desktop]]Press **Exclude shelfmarks**, under the search box.[[/desktop]]

[[if shelf]]
- **Pick from the shelf:** whole volumes or single shelfmarks, library by library.
[[/if shelf]]
[[web]]
- **Paste Shelfmarks:** one on each line.
- **From List:** a whole [list](#lists) of yours, or part of it.
- **From File:** a text file with one shelfmark on each line, or a CSV file. Before you apply it, you see which shelfmarks were recognized.
[[/web]]
[[desktop]]
- **From File / Manual:** type or paste shelfmarks or system numbers, one on each line, or load them from a file. **Resolve Shelfmarks** says which of them were recognized.
- **From List:** choose one of your [lists](#lists) and press **Load to Editor**; its shelfmarks join those you typed.
[[/desktop]]

Each source then has a red tag with the number of its shelfmarks; click the tag to bring them back. Until then they stay out of later searches as well, and out of the exports.[[web]] **Excluded shelfmarks**, after the last result, lists the results that were hidden.[[/web]]

@he
כשחלק מן הקטעים כבר מוכרים לכם, השאירו אותם בחוץ וראו רק את השאר. [[web]]**החרג מספרי מדף מוכרים** נמצא ב**חפש רק ב...** וב**סנן תוצאות**.[[/web]][[desktop]]לחצו על **החרגת מספרי מדף**, מתחת לתיבת החיפוש.[[/desktop]]

[[if shelf]]
- **בחירה מהמדף:** כרכים שלמים או מספרי מדף בודדים, ספרייה אחר ספרייה.
[[/if shelf]]
[[web]]
- **הדבק מספרי מדף:** אחד בכל שורה.
- **מרשימה:** [רשימה](#lists) שלמה שלכם, או חלק ממנה.
- **מקובץ:** קובץ טקסט עם מספר מדף אחד בכל שורה, או קובץ CSV. לפני שמחילים אותו רואים אילו מספרי מדף זוהו.
[[/web]]
[[desktop]]
- **מקובץ / ידני:** הקלידו או הדביקו מספרי מדף או מספרי מערכת, אחד בכל שורה, או טענו אותם מקובץ. **אתר מספרי מדף** מראה אילו מהם זוהו.
- **מרשימה:** בחרו אחת מן ה[רשימות](#lists) שלכם ולחצו על **טען לעורך**; מספרי המדף שלה מצטרפים לאלה שהקלדתם.
[[/desktop]]

לכל מקור יש אז תגית אדומה עם מספר מספרי המדף שבו; לחיצה על התגית מחזירה אותם. עד אז הם נשארים בחוץ גם בחיפושים הבאים, וגם בקובצי הייצוא.[[web]] **מספרי מדף שהוחרגו**, אחרי התוצאה האחרונה, מציג את התוצאות שהוסתרו.[[/web]]

@section scholarly-transcriptions
title: Scholarly transcriptions in the search | תעתיקים מדעיים בחיפוש
when: editions

@en
The search also reads what scholars transcribed: the editions of the Friedberg Genizah Project (FGP) and of the Princeton Geniza Project (PGP), and their translations, most of them into English or modern Hebrew. **Transcriptions**, under the search box, chooses what is read: **All**, **Scholarly**, **Scholarly and translations**, **Translations only** or **Automatic only**. [[web]]Each visit starts with **All**, unless you chose otherwise in [Settings](/settings).[[/web]][[desktop]]The program always opens with **All**.[[/desktop]] Any other choice is highlighted.

- **Each page is one result.** [[web]]Its card says[[/web]][[desktop]]The **Src** column says[[/desktop]] where the words were found and, [[web]]for an edition,[[/web]][[desktop]]when you point at it,[[/desktop]] whom to credit. An edition opens with the words marked in it. When it is not known which page an edition belongs to, it is shown beside the page the manuscript opens on.
- **Points and signs:** those in an edition do not matter. A pointed word is found by its plain spelling.
- **English words:** they are found in the translations, in capital or small letters. A match there is named **English Translation** or **Hebrew Translation**, with its translator. When the page matched in a transcription as well, the result shows the transcription.
- **Matched in**, [[web]]beside the number of results,[[/web]][[desktop]]on the line above the results,[[/desktop]] leaves only the results found in one kind of text.
[[web]]
- **Pages no one has edited yet:** in the **Scholarly transcriptions** filter choose **No scholarly transcription**. This filter asks whether the page has an edition, wherever your words were found.
[[/web]]
[[desktop]]
- The program prepares these texts for searching by itself, after the first start and after each update of the data. Until then the search reads the automatic transcriptions, and says so above the results.
[[/desktop]]

@he
מחפשים גם במה שתעתקו חוקרים: במהדורות של פרויקט הגניזה של פרידברג (FGP) ושל פרויקט הגניזה של פרינסטון (PGP), ובתרגומים שלהם, רובם לאנגלית או לעברית בת ימינו. **תעתיקים**, מתחת לתיבת החיפוש, קובע במה מחפשים: **הכל**, **מדעיים**, **מדעיים ותרגומים**, **תרגומים בלבד** או **אוטומטיים בלבד**. [[web]]כל ביקור מתחיל ב**הכל**, אלא אם בחרתם אחרת ב[הגדרות](/settings).[[/web]][[desktop]]התוכנה נפתחת תמיד עם **הכל**.[[/desktop]] כל בחירה אחרת מודגשת.

- **כל עמוד הוא תוצאה אחת.** [[web]]בכרטיס שלה כתוב[[/web]][[desktop]]בעמודה **מקור** כתוב[[/desktop]] היכן נמצאו המילים, [[web]]ובמהדורה גם[[/web]][[desktop]]וכשמצביעים עליה גם[[/desktop]] למי יש לייחס את הטקסט. מהדורה נפתחת כשהמילים מסומנות בה. כשלא ידוע לאיזה עמוד שייכת המהדורה, היא מוצגת לצד העמוד שבו נפתח כתב היד.
- **ניקוד וסימנים:** אלה שבמהדורה אינם מפריעים. מילה מנוקדת נמצאת לפי הכתיב שלה בלי ניקוד.
- **מילים באנגלית:** הן נמצאות בתרגומים, באותיות גדולות או קטנות. התאמה כזאת נקראת **תרגום אנגלי** או **תרגום עברי**, עם שם המתרגם. כשנמצאה בעמוד התאמה גם בתעתיק, התוצאה מציגה את התעתיק.
- **מקורות ההתאמה**, [[web]]ליד מספר התוצאות,[[/web]][[desktop]]בשורה שמעל התוצאות,[[/desktop]] משאיר רק תוצאות שנמצאו בסוג אחד של טקסט.
[[web]]
- **עמודים שאיש עוד לא ההדיר:** בסינון **תעתיקים מדעיים** בחרו **ללא תעתיק מדעי**. הסינון הזה בודק אם יש לעמוד מהדורה, בלי קשר למקום שבו נמצאו המילים.
[[/web]]
[[desktop]]
- התוכנה מכינה את הטקסטים האלה לחיפוש בעצמה, אחרי ההפעלה הראשונה ואחרי כל עדכון של הנתונים. עד אז מחפשים בתעתיקים האוטומטיים, וזה כתוב מעל התוצאות.
[[/desktop]]

@section automatic-transcriptions
title: The automatic transcriptions | התעתיקים האוטומטיים
when: readings

@en
The automatic transcription of the MiDRASH project is named **MiDRASH-v0.8**. **MiDRASH-Dicta** is a newer one: MiDRASH's, as improved by Dicta with Gemini 3.8 Flash. It is added in batches, so not every page has it yet. Both are machine readings and may contain errors: check them against the image.

Pages that had no automatic transcription are being added gradually. They were read from the photographs by AI (Gemini 3.8 Flash), with the help of Kraken's automatic reading. Their transcription is named Dicta. Some of these transcriptions were later corrected against the photographs by other methods.

In MiDRASH-Dicta, [..] or [....] marks letters or words that were not read: check them against the image. In MiDRASH-v0.8, […] marks a passage that was taken out because it belongs to another manuscript.

[[desktop]]
- **Getting it:** in Settings, under **Manage data...**, install **New automatic readings (MiDRASH-Dicta)**. The program prepares it for searching in the background; until then, searches read MiDRASH-v0.8.
[[/desktop]]
- **Searching:** a page that has both is searched in both, and is still one result; [[web]]its card[[/web]][[desktop]]the **Src** column[[/desktop]] names the text that matched. Parallels Search reads MiDRASH-v0.8 only.
- **Reading:** a page that has it opens on MiDRASH-Dicta, unless a scholarly edition comes first, and [[web]]the version chooser[[/web]][[desktop]]**Version:**[[/desktop]] has both. **All pages**[[desktop]], like the Reading Desk,[[/desktop]] shows MiDRASH-v0.8.
- **What is new:** a result found in MiDRASH-Dicta alone, and not in MiDRASH-v0.8 or in a scholarly transcription, is marked **New result**, with the month its text was added. **Matched in / What's new**, [[web]]beside the number of results,[[/web]][[desktop]]on the line above the results,[[/desktop]] shows **New results only**, or **New results since** a month: those added in that month or later.
- **Credit:** citations, copies, prints and exports name MiDRASH and Dicta where the text is theirs.

@he
התעתיק האוטומטי של פרויקט מדרש נקרא **MiDRASH-v0.8**. לצדו יש תעתיק חדש יותר, **MiDRASH-Dicta**: התעתיק של מדרש בשיפורים של דיקטה באמצעות Gemini 3.8 Flash. הוא נוסף במקבצים, ולכן עדיין אינו קיים לכל עמוד. שניהם קריאה של מחשב ועלולות להיות בהם טעויות: בדקו אותם מול התמונה.

עמודים שלא היה להם תעתיק אוטומטי נוספים בהדרגה. הם נקראו מן התצלום על ידי בינה מלאכותית (Gemini 3.8 Flash), בעזרת תעתיק אוטומטי של Kraken. שם התעתיק הוא Dicta. חלק מהתעתיקים האלה תוקנו אחר כך מול התצלומים בשיטות נוספות.

ב־MiDRASH-Dicta, הסימן [..] או [....] מציין אותיות או מילים שלא נקראו, וכדאי לבדוק אותן מול התמונה. ב־MiDRASH-v0.8, הסימן […] מציין קטע טקסט שהוסר כי הוא שייך לכתב יד אחר.

[[desktop]]
- **התקנה:** בהגדרות, תחת **ניהול נתונים...**, התקינו את **תעתיקים אוטומטיים חדשים (MiDRASH-Dicta)**. התוכנה מכינה אותם לחיפוש ברקע; עד אז מחפשים ב-MiDRASH-v0.8.
[[/desktop]]
- **חיפוש:** עמוד שיש לו שני התעתיקים נבדק בשניהם, והוא עדיין תוצאה אחת; [[web]]בכרטיס שלה[[/web]][[desktop]]בעמודה **מקור**[[/desktop]] כתוב באיזה טקסט נמצאה ההתאמה. חיפוש מקבילות קורא את MiDRASH-v0.8 בלבד.
- **קריאה:** עמוד שיש לו התעתיק החדש נפתח על MiDRASH-Dicta, אלא אם מהדורה מדעית קודמת לו, וב[[web]]בורר הגרסאות[[/web]][[desktop]]**גרסה:**[[/desktop]] יש את שניהם. **כל העמודים**[[desktop]], כמו שולחן העיון,[[/desktop]] מציג את MiDRASH-v0.8.
- **מה חדש:** תוצאה שנמצאה רק ב-MiDRASH-Dicta, ולא ב-MiDRASH-v0.8 או בתעתיק מדעי, מסומנת **תוצאה חדשה**, עם החודש שבו נוסף הטקסט שלה. **מקורות ההתאמה / מה חדש**, [[web]]ליד מספר התוצאות,[[/web]][[desktop]]בשורה שמעל התוצאות,[[/desktop]] מציג **תוצאות חדשות בלבד**, או **תוצאות חדשות מ**חודש מסוים: אלה שנוספו בחודש הזה או אחריו.
- **ייחוס:** ציטוטים, העתקות, הדפסות וקובצי ייצוא מציינים את מדרש ואת דיקטה כשהטקסט שלהם.

@section responsa
title: Advanced Search | חיפוש מתקדם

@en
For the forms of a word, parts of words and words near each other. Choose **Advanced** in the list of modes and type the signs below, or build the query [in a table](#tabular) without them.

{{options:standard_syntax}}

Two more signs stand between words:

| Typed | Finds |
|---|---|
| `ראובן [3] שמעון` | both, with up to three other words between them |
| `ראובן AND שמעון` | both on the same page, in any order |

For words in lines that follow each other, see [Position](#position).

- **Signs can be joined:** `#%word*` is the word with prefixes, in plene or defective spelling, and with any ending.
- **A word is a whole word:** `כהנים גדול` does not find `כהנים גדולים`. Square brackets in the transcription do not get in the way: `שלום` finds `של[ו]ם`.
- **A star by itself:** `*` alone matches every word. To let any one word stand between two others, use `[1]`. With only a letter or two beside it, `*` finds so many words that the list may not be complete.
- **Across pages:** a match that runs on to the next page is found too.
- **Too many forms:** a query whose words have too many forms runs without some of the options, and a note says which.

The boxes under the search box act on every word:

{{options:responsa_options}}

@he
לצורות של מילה, לחלקי מילים ולמילים קרובות זו לזו. בחרו **מתקדם** ברשימת המצבים והקלידו את הסימנים שלהלן, או בנו את השאילתה [בטבלה](#tabular) בלעדיהם.

{{options:standard_syntax}}

שני סימנים נוספים באים בין מילים:

| מקלידים | מוצאים |
|---|---|
| `ראובן [3] שמעון` | את שתיהן, עם עד שלוש מילים אחרות ביניהן |
| `ראובן AND שמעון` | את שתיהן באותו עמוד, בכל סדר |

למילים בשורות שבאות זו אחר זו ראו [מיקום](#position).

- **אפשר לצרף סימנים:** `#%מילה*` היא המילה עם תחיליות, בכתיב מלא או חסר, ועם כל סיומת.
- **מילה היא מילה שלמה:** `כהנים גדול` אינו מוצא `כהנים גדולים`. סוגריים מרובעים בתעתיק אינם מפריעים: `שלום` מוצא `של[ו]ם`.
- **כוכבית לבדה:** `*` בלי אותיות מתאימה לכל מילה. כדי שמילה אחת כלשהי תוכל לעמוד בין שתי מילים, השתמשו ב-`[1]`. כשיש לידה רק אות או שתיים, `*` מוצאת כל כך הרבה מילים שהרשימה עשויה שלא להיות מלאה.
- **בין עמודים:** גם התאמה שנמשכת אל העמוד הבא נמצאת.
- **יותר מדי צורות:** שאילתה שלמילים שלה יש יותר מדי צורות רצה בלי חלק מן האפשרויות, והודעה אומרת אילו.

תיבות הסימון שמתחת לתיבת החיפוש פועלות על כל מילה:

{{options:responsa_options}}

@section tabular
title: Tabular Search | חיפוש טבלאי

@en
Builds an Advanced query in a table, with no signs to type. Press **Tabular Search**, under the search box; from another mode it moves you to Advanced.

1. Write a word in the first **Component**, and in the next one a word that should stand near it. **Add Component** adds a third and a fourth. Words you add to a component with **Add Word** are alternatives: one of them is enough.
2. Click in a word and tick its **Modifiers**: prefixes, suffixes, any letters before or after it, plene and defective spelling. **Negation** rules the word out.
3. Choose the **Scope**, from the table below, and press **Search**. **Preview** shows the query as it would be typed.

| Scope | Where the components stand |
|---|---|
| **Word Range** | in the order of the table, with up to the number of words you set between them |
| **Within Document** | on the same page, in any order |
| **Lines** | in different lines, with the number of lines you set between them. Here a word can also be made to open or close its line. |

@he
בונה שאילתה של חיפוש מתקדם בטבלה, בלי להקליד סימנים. לחצו על **חיפוש טבלאי**, מתחת לתיבת החיפוש; ממצב אחר הוא מעביר אתכם למתקדם.

1. כתבו מילה ב**רכיב** הראשון, וברכיב הבא מילה שאמורה להיות קרובה אליה. **הוסף רכיב** מוסיף שלישי ורביעי. מילים שמוסיפים לרכיב ב**הוסף מילה** הן חלופות: די באחת מהן.
2. לחצו בתוך מילה וסמנו את ה**שינויים** שלה: קידומות, סיומות, אותיות כלשהן לפניה או אחריה, כתיב מלא וחסר. **שלילה** פוסלת תוצאות שהמילה מופיעה בהן.
3. בחרו **טווח**, לפי הטבלה שלהלן, ולחצו על **חפש**. **תצוגה מקדימה** מראה את השאילתה כפי שהייתה מוקלדת.

| טווח | היכן נמצאים הרכיבים |
|---|---|
| **טווח מילים** | בסדר שלהם בטבלה, וביניהם עד מספר המילים שקבעתם |
| **בתוך מסמך** | באותו עמוד, בכל סדר |
| **שורות** | בשורות שונות, עם מספר השורות שקבעתם ביניהן. כאן אפשר גם לקבוע שמילה תפתח את השורה או תסגור אותה. |

@section position
title: Position in the text and in the line | מיקום בטקסט ובשורה

@en
The last words of a torn fragment often go on in another. To look for it, search for the words that should come next at the **Start of text**; for what came before, search at the **End of text**. **Line starts** and **Line ends** look at the edges of every line. The choice is [[web]]**Text Position**, under **More options**[[/web]][[desktop]]**Position**, under the search box[[/desktop]]. The [Joins Lab](#joins-lab) has more ways to look for the other pieces.

In [Advanced Search](#responsa) the sign `|` stands for the end of a line:

| Typed | Finds |
|---|---|
| `ראובן\| \|שמעון` | ראובן closing a line and שמעון opening the next one |
| `ראובן \| שמעון` | שמעון anywhere in the line after the line of ראובן |
| `ראובן [\|2] שמעון` | שמעון after ראובן, with exactly two lines between their lines |

[Tabular Search](#tabular) builds such queries with the scope **Lines**.

@he
המילים האחרונות של קטע קרוע נמשכות לא פעם בקטע אחר. כדי למצוא אותו, חפשו את המילים שאמורות לבוא אחריהן ב**תחילת טקסט**; את מה שבא לפני הקטע חפשו ב**סוף טקסט**. **תחילת שורה** ו**סוף שורה** בודקים את הקצוות של כל שורה. הבחירה היא [[web]]**מיקום בטקסט**, תחת **אפשרויות נוספות**[[/web]][[desktop]]**מיקום**, מתחת לתיבת החיפוש[[/desktop]]. ב[מעבדת הצירופים](#joins-lab) יש דרכים נוספות לחפש את החלקים האחרים.

ב[חיפוש מתקדם](#responsa) הסימן `|` מציין סוף שורה:

| מקלידים | מוצאים |
|---|---|
| `ראובן\| \|שמעון` | ראובן שחותם שורה ושמעון שפותח את השורה הבאה |
| `ראובן \| שמעון` | שמעון בכל מקום בשורה שאחרי השורה של ראובן |
| `ראובן [\|2] שמעון` | שמעון אחרי ראובן, כשבין השורות שלהם יש בדיוק שתי שורות |

[חיפוש טבלאי](#tabular) בונה שאילתות כאלה בטווח **שורות**.

@section regex
title: Regular expressions | ביטויים רגולריים

@en
For those who know regular expressions. In Advanced, choose **Regex**. The syntax is that of Python's `re`; the signs and the boxes of Advanced Search do not act in it.

{{options:regex}}

@he
למי שמכיר ביטויים רגולריים. במצב מתקדם בחרו **ביטוי רגולרי**. התחביר הוא של `re` ב-Python; הסימנים ותיבות הסימון של החיפוש המתקדם אינם פועלים בו.

{{options:regex}}

@section lab
title: Lab Mode | מצב מעבדה

@en
For copies in which [Fuzzy](#search-modes) does not find enough. [[web]]Turn on **Enable Lab Mode algorithms**, under **More options**.[[/web]][[desktop]]Press **Lab Mode**, under the search box.[[/desktop]] Parallels Search has it too.

{{options:lab_mode}}

It reads the automatic transcriptions only. The choices in [Search only in...](#filters), the position and the excluded words do not act in it.

[[desktop]]
In the panel that opens, point at a number to read what it does. A lower **Minimum Match %** and a higher **Max Results to Process** find more, and take longer. **Advanced Scoring...** sets how the results are ranked.
[[/desktop]]

@he
לעותקים שבהם [מקורב](#search-modes) אינו מוצא מספיק. [[web]]הפעילו את **הפעל אלגוריתמים של מצב מעבדה**, תחת **אפשרויות נוספות**.[[/web]][[desktop]]לחצו על **מצב מעבדה**, מתחת לתיבת החיפוש.[[/desktop]] הוא קיים גם בחיפוש מקבילות.

{{options:lab_mode}}

מצב המעבדה קורא את התעתיקים האוטומטיים בלבד. הבחירות ב[חפש רק ב...](#filters), המיקום והמילים שהוחרגו אינם פועלים בו.

[[desktop]]
בלוח שנפתח, הצביעו על מספר כדי לקרוא מה הוא עושה. **אחוז התאמה מינימלי** נמוך יותר ו**מקסימום תוצאות לעיבוד** גבוה יותר מוצאים יותר, ולוקחים יותר זמן. **ניקוד מתקדם...** קובע איך מדורגות התוצאות.
[[/desktop]]

@section search-settings
title: Search settings | הגדרות החיפוש
app: desktop

@en
They are in **Settings** › **Search**; in Variants, the **Settings** button beside the levels opens them. What you change is kept when you press **OK**.

- **Defaults:** where to search, the mode, the level of Variants, and how Parallels Search works, when the program opens without restoring the last session. **New Search** keeps the mode in use.
- **Variants:** three fixed **Levels**, or a **Slider** that sets how many pairs of letters may be exchanged.
- **Advanced variant settings...** opens the rest:
    - **Pairs at each level...** shows which letters each level exchanges.
    - **Additional pairs of letters or letter groups:** pairs of your own, one on each line, such as `ק=א`; two letters can stand for one, as in `כו=מ`.
    - **Max changes per word, at each level:** the same number as the × box beside the levels.
    - **Short word length (letters):** words of up to this length get one change at most, unless you tick **Apply the max changes to short words too**.
    - **Advanced Scoring...** belongs to [Lab Mode](#lab).

@he
הן נמצאות ב**הגדרות** › **חיפוש**; במצב וריאנטים, הכפתור **הגדרות** שליד הרמות פותח אותן. מה ששיניתם נשמר כשלוחצים על **אישור**.

- **ברירות מחדל:** היכן לחפש, מצב החיפוש, הרמה של הווריאנטים ואופן הפעולה של חיפוש המקבילות, כשהתוכנה נפתחת בלי לשחזר את המצב הקודם. **חיפוש חדש** שומר על המצב שבשימוש.
- **וריאנטים:** שלוש **רמות קבועות**, או **סרגל בחירה** שקובע כמה זוגות אותיות יכולים להתחלף.
- **הגדרות וריאנטים מתקדמות...** פותח את השאר:
    - **הזוגות בכל רמה...** מראה אילו אותיות מתחלפות בכל רמה.
    - **זוגות נוספים של אותיות או צירופי אותיות:** זוגות משלכם, אחד בכל שורה, כמו `ק=א`; שתי אותיות יכולות לבוא מול אחת, כמו `כו=מ`.
    - **מספר השינויים המרבי למילה בכל רמה:** אותו מספר שבתיבת ה-× שליד הרמות.
    - **אורך מילה קצרה (באותיות):** במילים שאורכן עד המספר הזה יש לכל היותר שינוי אחד, אלא אם סימנתם **החלת מספר השינויים המרבי גם על מילים קצרות**.
    - **ניקוד מתקדם...** שייך ל[מצב מעבדה](#lab).
