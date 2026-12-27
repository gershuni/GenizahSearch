@topic my-library
icon: folder_open
title: My Library | הספרייה שלי
lead: Search your own documents together with the Genizah | לחפש במסמכים שלכם יחד עם הגניזה

@section my-library-web
title: Your own documents | המסמכים שלכם
app: web

@en
The [downloadable program](/download) for Windows can search your own files too: transcriptions, articles and notes in Word, PDF, text, HTML, Excel or CSV. You choose the folders, and their contents stay on your computer. The website searches the Genizah only.

@he
[התוכנה להורדה](/download), ל-Windows, יכולה לחפש גם בקבצים שלכם: תעתיקים, מאמרים והערות בקובצי Word, PDF, טקסט, HTML, Excel או CSV. אתם בוחרים את התיקיות, ותוכנן נשאר במחשב שלכם. האתר מחפש בגניזה בלבד.

@section my-library-folders
title: Adding your documents | הוספת המסמכים שלכם
app: desktop

@en
Press **Add Folder…** and choose a folder. The program reads the files in it, and from then on you can search them as you search the Genizah.

It reads Word (.docx), PDF, text, HTML, Excel (.xlsx) and CSV files. A scanned PDF that is only pictures has no text to read, and is marked **No text layer**.

A large folder takes time. You can go on working meanwhile, or press **Cancel** and choose whether to keep what was read so far.

- **To leave a folder or a file out of the searches,** untick it.
- **Remove** takes a folder off the list. Your files are never changed or deleted.

@he
לחצו על **הוסף תיקייה…** ובחרו תיקייה. התוכנה קוראת את הקבצים שבה, ומכאן ואילך אפשר לחפש בהם כמו שמחפשים בגניזה.

היא קוראת קובצי Word (.docx), PDF, טקסט, HTML, Excel (.xlsx) ו-CSV. ב-PDF סרוק שיש בו תמונות בלבד אין טקסט לקרוא, והוא מסומן **אין שכבת טקסט**.

תיקייה גדולה דורשת זמן. אפשר להמשיך לעבוד בינתיים, או ללחוץ על **ביטול** ולבחור אם לשמור את מה שכבר נקרא.

- **כדי להוציא תיקייה או קובץ מן החיפושים,** בטלו את הסימון שלידם.
- **הסר** מוציא תיקייה מן הרשימה. הקבצים שלכם לעולם אינם משתנים או נמחקים.

@section my-library-search
title: Searching in them | חיפוש במסמכים
app: desktop

@en
In Search and in Parallels Search, choose where to look: **Genizah**, **My Library**, or **Genizah and My Library**. Results from your documents are marked **LOCAL**. After a search of both, the **Filter Local** button shows only them, or only the Genizah.

A result from a document opens in the Manuscript Viewer, where **Open file** opens the document itself and **Open file location** its folder.

[Letter-level search](#search-method) needs an index of its own for your documents. Build it in [Settings › Indexes](#settings-indexes), and build it again after you add or change documents.

@he
בחיפוש ובחיפוש מקבילות בחרו היכן לחפש: **בגניזה**, **בספרייה שלי** או **בגניזה ובספרייה שלי**. תוצאות מן המסמכים שלכם מסומנות **LOCAL**. אחרי חיפוש בשניהם, הכפתור **סנן מקומי** מציג רק אותן, או רק את הגניזה.

תוצאה ממסמך נפתחת במציג כתבי היד. שם **פתח קובץ** פותח את המסמך עצמו, ו**פתח את מיקום הקובץ** את התיקייה שלו.

[חיפוש ברמת האות](#search-method) צריך אינדקס נפרד למסמכים שלכם. בנו אותו ב[הגדרות › אינדקסים](#settings-indexes), ובנו אותו שוב אחרי שהוספתם מסמכים או שיניתם אותם.

@section my-library-again
title: When your files change | כשהקבצים משתנים
app: desktop

@en
Each time it starts, the program looks in your folders for new and changed files. **Refresh** does so now.

If something looks wrong, **Re-index All** reads every file again. **Reset My Library** deletes all that the program read, and you begin anew. Your own files are not touched.

@he
בכל פעם שהתוכנה נפתחת היא בודקת אם יש בתיקיות שלכם קבצים חדשים או קבצים שהשתנו. **רענן** עושה זאת מיד.

אם משהו אינו נראה תקין, **אנדקס מחדש הכל** קורא שוב את כל הקבצים. **אפס את הספרייה המקומית** מוחק את כל מה שהתוכנה קראה, ומתחילים מחדש. הקבצים שלכם אינם נפגעים.

@section my-library-privacy
title: Privacy | פרטיות
app: desktop

@en
Your documents are not uploaded to GenizahSearch, and neither are their names or their text. They cannot be sent as corrections, and [your lists](#lists-sync) go to your account without them.

The text that was read is kept on this computer, in the file `local_index.sqlite3`. It is compressed (zstd), which is not encryption: whoever can open your files can read it. If you need encryption, use your computer's own, such as BitLocker.

This feature was inspired by Yehuda Seewald's GenizahLocal prototype.

@he
המסמכים שלכם אינם עולים ל-GenizahSearch, וגם לא שמותיהם או הטקסט שלהם. אי אפשר לשלוח אותם כתיקונים, ו[הרשימות שלכם](#lists-sync) עוברות לחשבון בלעדיהם.

הטקסט שנקרא נשמר במחשב הזה, בקובץ `local_index.sqlite3`. הוא דחוס (zstd), והדחיסה אינה הצפנה: מי שיכול לפתוח את הקבצים שלכם יכול לקרוא אותו. אם דרושה לכם הצפנה, השתמשו בזו של המחשב, למשל BitLocker.

הכלי נוצר בהשראת אב-טיפוס GenizahLocal של יהודה זייבלד.
