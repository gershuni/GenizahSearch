@topic api
icon: api
title: AI tools and the public API | כלי בינה מלאכותית וה-API הציבורי
lead: Ask an AI assistant to search the Genizah, or write a program that does | לבקש מעוזר בינה מלאכותית לחפש בגניזה, או לכתוב תוכנה שעושה זאת

@section ai-assistants
title: From an AI assistant | מתוך עוזר בינה מלאכותית

@en
An AI assistant that is connected to GenizahSearch can search for you. Ask in your own words for manuscripts of a piyyut, for parallels to a passage, or for what is known of a page. It answers with shelfmarks and links.

[[web]]
[AI tools](/ai) lists the assistants it works in, and how to connect each.
[[/web]]
[[desktop]]
This works through the website, not in the program. [genizahsearch.com/ai](https://genizahsearch.com/ai) lists the assistants it works in, and how to connect each.
[[/desktop]]

Assistants make mistakes. Before you rely on an answer, open the manuscript and check it against the image.

@he
עוזר בינה מלאכותית שמחובר ל-GenizahSearch יכול לחפש בשבילכם. בקשו במילים שלכם כתבי יד של פיוט, מקבילות לקטע, או את מה שידוע על עמוד מסוים. הוא משיב במספרי מדף ובקישורים.

[[web]]
ב[כלי AI](/ai) רשום באילו עוזרים זה פועל, וכיצד מחברים כל אחד.
[[/web]]
[[desktop]]
זה פועל דרך האתר, לא בתוכנה. ב-[genizahsearch.com/ai](https://genizahsearch.com/ai) רשום באילו עוזרים זה פועל, וכיצד מחברים כל אחד.
[[/desktop]]

גם עוזר כזה טועה. לפני שתסתמכו על תשובה, פתחו את כתב היד ובדקו אותה מול התמונה.

@section api-developers
title: The public API | ה-API הציבורי

@en
A program of your own can use the same data over HTTP, in JSON:

| Address | What it does |
|---|---|
| `POST /api/search` | searches the transcriptions |
| `GET /api/browse` | gives a page of a manuscript: its text, its details and its image |
| `POST /api/parallels` | finds manuscripts with passages that match a long text |

[[web]]
[The API's schema](/api/openapi.json) (OpenAPI) describes every request and answer.
[[/web]]
[[desktop]]
The addresses are on genizahsearch.com. [The API's schema](https://genizahsearch.com/api/openapi.json) (OpenAPI) describes every request and answer.
[[/desktop]]

Each manuscript also has a plain page in English, which a program can read without JavaScript: `/manuscript/` and the system number, or `/manuscript?shelfmark=` and the shelfmark.[[web]] Browse links to it as **Plain record**.[[/web]]

Whatever you publish from the transcriptions must name their source: see [Citing](#cite).

@he
גם תוכנה שלכם יכולה להשתמש באותם נתונים, ב-HTTP ובפורמט JSON:

| כתובת | מה היא עושה |
|---|---|
| `POST /api/search` | מחפשת בתעתיקים |
| `GET /api/browse` | נותנת עמוד של כתב יד: הטקסט, הפרטים והתמונה |
| `POST /api/parallels` | מוצאת כתבי יד שיש בהם קטעים המקבילים לטקסט ארוך |

[[web]]
[הסכמה של ה-API](/api/openapi.json) (OpenAPI) מתארת כל בקשה ותשובה.
[[/web]]
[[desktop]]
הכתובות הן באתר genizahsearch.com. [הסכמה של ה-API](https://genizahsearch.com/api/openapi.json) (OpenAPI) מתארת כל בקשה ותשובה.
[[/desktop]]

לכל כתב יד יש גם עמוד פשוט באנגלית, שתוכנה יכולה לקרוא בלי JavaScript: `/manuscript/` ואחריו מספר המערכת, או `/manuscript?shelfmark=` ואחריו מספר המדף.[[web]] בעיון יש קישור אליו בשם **Plain record**.[[/web]]

כשמפרסמים משהו מתוך התעתיקים חובה לציין את מקורם: ראו [איך מצטטים](#cite).
