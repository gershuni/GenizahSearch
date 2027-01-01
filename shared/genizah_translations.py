# -*- coding: utf-8 -*-
from version import APP_VERSION

TRANSLATIONS = {
    "No match for all selected words. Related components:": "לא נמצאה התאמה לכל המילים שנבחרו. צירופים לפי חלק מהמילים:",
    "No match was retrieved for this spelling. Try another reading or the root.": "לא נמצאה תוצאה לכתיב זה. אפשר לנסות קריאה אחרת או את השורש.",
    "Lane supports single-word lookup. Use the other tabs for expressions.": "במילון ליין אפשר לחפש מילה אחת. לחיפוש ביטויים יש לעבור ללשוניות האחרות.",

    "Construction with inherited verb": "צירוף עם הפועל של הערך הראשי",
    "Show examples ({n})": "הצג דוגמאות ({n})",
    "Show examples and additional information": "הצג דוגמאות ומידע נוסף",
    "Could not load dictionary details. Try again.": "לא ניתן לטעון את פרטי המילון. נסו שוב.",
    "No additional examples or notes for this sense.": "אין דוגמאות או הערות נוספות לערך משנה זה.",
    "Any order": "בכל סדר",
    "Show more examples": "הצג דוגמאות נוספות",
    "This dictionary is currently unavailable.": "מילון זה אינו זמין כרגע.",
    "Enter a word or expression in Hebrew or Arabic letters.": "יש להזין מילה או ביטוי באותיות עבריות או ערביות.",
    "Expressions support up to 12 words. Edit the full selection above.": "אפשר לחפש ביטוי בן עד 12 מילים. ניתן לערוך למעלה את הקטע המלא שנבחר.",
    "This search exceeded the component limit. Reduce the gap or use fewer words.": "החיפוש חרג ממגבלת צירופי המרכיבים. יש להקטין את המרווח או לחפש פחות מילים.",
    "The dictionary lookup failed. Please try again.": "החיפוש במילון נכשל. נא לנסות שוב.",

    # --- General ---
    f"Dicta Genizah Search Pro V{APP_VERSION}": f"Dicta Genizah Search Pro V{APP_VERSION}",
    "Initializing components... Please wait.": "מאתחל רכיבים... אנא המתן.",
    "Fatal Error": "שגיאה קריטית",
    "Failed to initialize:\n{}": "אתחול נכשל:\n{}",
    "Failed to start initialization:\n{}": "התחלת האתחול נכשלה:\n{}",
    "Failed to finalize initialization:\n{}": "סיום האתחול נכשל:\n{}",
    "OK": "אישור",
    "Actions": "פעולות",
    "Apply": "החל",
    "Error": "שגיאה",
    "Error.": "שגיאה.",
    "Warning": "אזהרה",
    "Information": "מידע",
    "Success": "הצלחה",
    "Ready.": "מוכן.",
    "Starting...": "מתחיל...",
    "Please wait while components load...": "אנא המתן בעת טעינת הרכיבים...",
    "Stopped": "נעצר",
    "Stopping...": "עוצר...",
    "Search stopped": "החיפוש נעצר",
    "Searches are busy. Please try again shortly.": "החיפושים עמוסים כרגע. נסו שוב בעוד זמן קצר.",
    "Reset": "אפס",
    "Unknown Shelfmark": "מספר מדף לא ידוע",
    "◀": "▶",
    "▶": "◀",
    
    # --- Connectivity / Status ---
    "Online": "מקוון",
    "Offline": "לא מקוון",
    "Degraded": "זמין חלקית",
    "Checking connectivity...": "בודק קישוריות...",
    "All external services responding.": "כל השירותים החיצוניים מגיבים.",
    "All services healthy": "כל השירותים תקינים",
    "No internet connection": "אין חיבור לאינטרנט",
    "NLI service unavailable": "שירות הספרייה הלאומית אינו זמין",
    "AI provider unavailable": "ספק הבינה המלאכותית אינו זמין",
    "Connectivity Error": "שגיאת קישוריות",
    "Components loaded. Ready.": "הרכיבים נטענו. המערכת מוכנה.",
    "Search engine not loaded.": "מנוע החיפוש לא נטען.",
    "Tantivy library missing. Please install it.": "ספריית Tantivy חסרה. אנא התקן אותה.",

    # --- Tabs ---
    "Browse Manuscript": "עיון בכתב יד",
    "Settings & About": "הגדרות ואודות",

    # --- Main Search Tab ---
    # The query box's shortcuts (desktop/catalog_search.py::signs_tooltip); the modes' names
    # are the mode lists' own ("Exact", "Variants Basic", ...).
    "Search Shortcuts (type the sign before the term):": "קיצורי דרך לחיפוש (הקלידו את הסימן לפני המונח):",
    "{sign} and a space": "{sign} ורווח",
    "Query:": "שאילתא:",
    "Mode:": "מצב:",
    "Gap:": "מרחק:",
    "Maximum word distance (0 = Exact phrase)": "מרחק מקסימלי בין מילים (0 = ביטוי מדויק)",
    "Search": "חפש",
    "🤖 AI Assistant": "🤖 עוזר AI",
    "Generate Regex with Gemini AI": "צור ביטוי רגולרי באמצעות AI",
    "Search Help": "עזרה בחיפוש",
    "Genizah Help": "עזרה בגניזה",
    "Please enter text to search.": "אנא הזינו טקסט לחיפוש.",
    "No Results": "אין תוצאות",
    "Found {} results.": "נמצאו {} תוצאות.",
    "Found {} results. Loading metadata...": "נמצאו {} תוצאות. טוען נתוני מטא...",
    "System ID:": "מספר מערכת:",
    "FL:": "מס' קובץ:",
    "Enter FL ID...": "הכנס מספר קובץ...",
    "Img": "תמונה",
    "Src": "מקור",
    "Export Results": "יצא תוצאות",
    "Export selected results": "יצא תוצאות נבחרות",
    "Reload shelfmark/title metadata": "רענן נתוני מספר מדף/כותרת",
    "Stop metadata loading": "עצור טעינת נתונים",
    "No results found.": "לא נמצאו תוצאות.",
    "Loading metadata...": "טוען נתוני מטא...",
    "Found {}. Loading metadata...": "נמצאו {}. טוען נתונים...",
    "Fetching metadata...": "טוען נתוני מטא...",
    "Metadata already loaded for {} items.": "נתונים נטענו עבור {} פריטים.",
    "Stopping metadata load...": "עוצר טעינת נתונים...",
    "Metadata loaded: {}/{}": "נתונים נטענו: {}/{}",
    "Metadata Error": "שגיאת נתונים",
    "Metadata load cancelled. Loaded {}/{}.": "טעינת נתונים בוטלה. נטענו {}/{}.",
    "Loaded {} items.": "נטענו {} פריטים.",
    "Search for parallels": "חפש מקבילות",
    "External Website": "אתר חיצוני",
    "Cambridge": "קיימברידג'",
    "Oxford": "אוקספורד",
    "Cambridge Website": "אתר קיימברידג'",
    "Oxford Website": "אתר אוקספורד",
    "External Metadata": "מידע חיצוני",
    "Ktiv Info": "מידע מכתיב",
    "Oxford Info": "מידע מאוקספורד",
    "Cambridge Info": "מידע מקמברידג'",
    "Codicological Part": "חלק קודיקולוגי",
    "Folio Range": "טווח דפים",
    "Oxford Title": "כותרת אוקספורד",
    "Contents": "תוכן",
    "No System ID found for this result.": "לא נמצא מספר מערכת עבור תוצאה זו.",
    "Toggle Image Pane": "הצג/הסתר תמונה",
    "Select Image": "בחר תמונה",
    "Show entries:": "הצג פריטים:",
    "In selected lists": "ברשימות הנבחרות",
    "Not in selected lists": "שאינם ברשימות הנבחרות",
    "All Lists": "כל הרשימות",
    "Filter configuration": "סנן",
    "Filter by List (Click to enable)": "סנן לפי רשימה (לחץ כדי להפעיל)",

    # --- Search Modes & Tooltips ---
    "Exact": "מדויק",
    "Exact (=)": "מדויק (=)",
    "Variants (?)": "וריאנטים (?)",
    "Variants": "וריאנטים",
    "Variants Basic": "וריאנטים בסיסי",
    "Variants Extended": "וריאנטים מורחב",
    "Variants Maximum": "וריאנטים מרבי",
    "Variants Fuzzy": "וריאנטים מקורב",
    "Basic": "בסיסי",
    "Extended (??)": "מורחב (??)",
    "Extended": "מורחב",
    "Maximum (???)": "מרבי (???)",
    "Maximum": "מרבי",
    "Fuzzy (~)": "מקורב (~)",
    "Fuzzy": "מקורב",
    "Regex": "ביטוי רגולרי",
    "Regex (/)": "ביטוי רגולרי (/)",
    "Title ($)": "כותרת ($)",
    "Shelfmark (#)": "מספר מדף (#)",
    "Exact match": "התאמה מדויקת",
    "Level": "דרגה",
    "Changes": "שינויים",
    "Num Changes": "מס' שינויים",
    "Max character changes per word": "שינויי תווים מקסימליים למילה",
    "Variant Level": "דרגת וריאנטים",
    "Current level": "דרגה נוכחית",
    "Max changes:": "שינויים:",
    "Fuzzy search": "חיפוש מקורב",
    "Fuzzy search: near spellings, 1 letter different (2 in words of 5+ letters)": "חיפוש מקורב: כתיב קרוב, הבדל של אות אחת (שתיים במילים של 5 אותיות ומעלה)",
    "Regex: Use AI Assistant for complex patterns": "ביטוי רגולרי: השתמש בעוזר ה-AI לתבניות מורכבות",
    "Search in Title metadata": "חיפוש בכותרות (Metadata)",
    "Search in Shelfmark metadata": "חיפוש במספרי מדף (Metadata)",

    # --- Responsa Mode ---
    "Responsa": "פרויקט השו\"ת",
    "Advanced": "מתקדם",
    "Advanced search": "חיפוש מתקדם",
    "Formerly Responsa Project": "לשעבר פרויקט השו\"ת",
    "Advanced (&)": "מתקדם (&)",
    "Responsa-Project style grammatical expansion for Hebrew search": "הרחבה דקדוקית בסגנון פרויקט השו\"ת לחיפוש עברי",
    "Judeo-Arabic": "ערבית-יהודית",
    "Flex Spacing": "ריווח גמיש",
    "Bidirectional Gap": "פער דו-כיווני",
    "Bidirectional": "דו-כיווני",
    "prefix": "קידומת",
    "suffix": "סיומת",
    "both": "שניהם",
    "plene": "מלא/חסר",
    "wildcard": "תו כללי",
    "OR": "או",
    "Prefix expansion (e.g., #word adds prefix forms)": "הרחבת קידומות (למשל #מילה מוסיף צורות עם קידומות)",
    "Suffix expansion": "הרחבת סיומות",
    "Both prefix and suffix expansion": "הרחבת קידומות וסיומות",
    "Plene/defective variants": "וריאנטים מלא/חסר",
    "Wildcard (prefix or suffix)": "תו כללי (קידומת או סיומת)",
    "OR alternatives": "חלופות או",
    "Variant search with configurable intensity": "חיפוש וריאנטים עם עוצמה מתכווננת",

    # --- Composition Tab ---
    "Paste source text...": "הדבק טקסט מקור...",
    "Load Text File": "טען קובץ טקסט",
    "Exclude Shelfmarks": "החרג מספרי מדף",
    "Enter system IDs or shelfmarks to exclude (one per line). Matching values are filled automatically.": "הכנס מספרי מערכת או מספרי מדף להחרגה (אחד בשורה). הערכים המקבילים ימולאו אוטומטית.",
    # Exclude from the shelf on the desktop; the rest are the web's keys
    "The list could not be saved.": "לא ניתן היה לשמור את הרשימה.",
    "System IDs": "מספרי מערכת",
    "Shelfmarks": "מספרי מדף",
    "Filter Text": "סנן טקסט",
    "Filter {}": "סנן {}",
    "Filter by List": "סנן לפי רשימה",
    "Show entries in selected lists": "הצג פריטים ברשימות נבחרות",
    "Hide entries in selected lists": "הסתר פריטים מרשימות נבחרות",
    "Select Lists": "בחר רשימות",
    "Projects": "פרויקטים",
    "Enter text to filter this column:": "הכנס טקסט לסינון העמודה:",
    "Filter text...": "טקסט לסינון...",
    "Exclude matches (must NOT contain the text)": "סנן התאמות (חייב לא להכיל את הטקסט)",
    "Excluded: {}": "הוחרגו: {}",
    "Chunk: ": "מקטע: ",
    "Max Freq: ": "תדירות מקס': ",
    "Ignore phrases appearing > X times (filters common phrases)": "התעלם מביטויים המופיעים מעל X פעמים (מסנן ביטויים נפוצים)",
    "Filter > ": "סינון > ",
    "Move titles appearing > X times to Appendix": "העבר כותרות המופיעות מעל X פעמים לנספח",
    "Sort by System ID/Shelfmark only": "מיין לפי מספר מערכת/מדף בלבד",
    "Sort by shelfmark only": "מיין לפי מספר מדף בלבד",
    "Disable Main/Appendix grouping": "בטל חלוקה לראשי/נספח",
    "Deep Scan": "סריקה עמוקה",
    "Deep Limit:": "מגבלת עומק:",
    "Slower but checks deeper. Use for common phrases/quotes": "איטי יותר אך בודק לעומק. השתמש בביטויים/ציטוטים נפוצים.",
    "Lower values prevent the app from freezing. All results are still exported.": "ערכים נמוכים מונעים קפיאה של התוכנה. כל התוצאות עדיין מיוצאות.",
    "Context": "הקשר",
    "MS Context": "הקשר כתב יד",
    "Main Results ({})": "תוצאות ראשיות ({})",
    "Save Report": "שמור דוח",
    "Composition Help": "עזרה בחיפוש מקבילות",
    "Scanning chunks...": "סורק...", 
    "Grouping results...": "מקבץ תוצאות...",
    "Waiting for the catalogue to load...": "ממתין לטעינת הקטלוג...",
    "Grouping Error": "שגיאה בקיבוץ",
    "Grouping stopped. Showing ungrouped results.": "הקיבוץ נעצר. מציג תוצאות לא מקובצות.",
    "Appendix - Grouped ({})": "נספח - מקובץ ({})",
    "Main ({})": "ראשי ({})",
    "Appendix ({})": "נספח ({})",
    "Main Appendix (Groups)": "נספח ראשי (קבוצות)",
    "Filtered by Text ({})": "סונן לפי טקסט ({})",
    "Filtered ({})": "מסוננים ({})",
    "Filtered by Text (Shelfmarks)": "סונן לפי טקסט (מספרי מדף)",
    # LOCAL-only composition export terminology. Selected
    # only when EVERY exported comp item is a LOCAL "My Library" document — the
    # Genizah/mixed exports keep the "...Manuscripts" labels above.
    "Documents Found": "מסמכים שנמצאו",
    "Main Documents": "מסמכים עיקריים",
    "Filtered by Text (Documents)": "סוננו לפי טקסט (מסמכים)",
    "Excluded Documents": "מסמכים שלא נכללו",
    "EXCLUDED DOCUMENTS": "מסמכים שלא נכללו",
    "Matched Text": "טקסט תואם",
    "EXCLUDED SHELFMARKS": "מספרי מדף מוחרגים",
    "Excluded ({})": "מוחרגים ({})",
    "Excluded Shelfmarks": "מספרי מדף מוחרגים",
    "MAIN APPENDIX": "נספח ראשי",
    "Filtered": "מסוננים",
    "FILTERED": "מסוננים",
    "FILTERED APPENDIX": "נספח מסונן",
    "Filtered Main": "ראשי מסונן",
    "Filtered Appendix": "נספח מסונן",
    "Filtered Main ({})": "ראשי מסונן ({})",
    "Filtered Appendix ({})": "נספח מסונן ({})",
    "Filtered Results (found in source texts)": "תוצאות מסוננות (נמצאו בטקסטים מקוריים)",
    "All Results ({})": "כל התוצאות ({})",
    "All Results": "כל התוצאות",
    "ALL RESULTS": "כל התוצאות",
    "Metadata Missing": "חסרים נתונים",
    "Shelfmark/Title/Page info missing for some items.\nContinue using system IDs? Choose No to load metadata first.": "חסרים פרטי מספר מדף/כותרת/עמוד לחלק מהפריטים.\nלהמשיך עם מספרי מערכת? בחר 'לא' כדי לטעון נתונים תחילה.",
    "Loading shelfmarks and titles...": "טוען מספרי מדף וכותרות...",
    "Loading metadata was cancelled.": "טעינת הנתונים בוטלה.",
    "Fetching metadata before export...": "טוען נתונים לפני ייצוא...",
    "Loading missing metadata...": "טוען נתונים חסרים...",
    "No items.": "אין פריטים.",
    "No Selections": "אין בחירה",
    "No Data": "אין נתונים",
    "Could not load full text for selected results.": "לא ניתן לטעון טקסט מלא עבור התוצאות שנבחרו.",

    # --- Browse Tab ---
    "Select Manuscript": "בחר כתב יד",
    "Multiple matches found for": "נמצאו מספר התאמות עבור",
    "Enter System ID...": "הכנס מספר מערכת...",
    "Go": "עבור",
    "Enter ID to browse.": "הכנס מספר לדפדוף.",
    "Ktiv": "כתיב",
    "View on Ktiv": "עיון בכתיב",
    "View image in Ktiv": "צפה בתמונה בכתיב",
    "Find parallels": "מצא מקבילות",
    "Open in Ktiv Website": "פתח באתר 'כתיב'",
    "< Prev": "< הקודם ",
    "Next >": "הבא >",
    "View All": "הכל",
    "Per page": "לדף",
    "Chunk": "מקטע",
    "Large file": "קובץ גדול",
    "This file has {n} pages. Viewing all at once may freeze the window.": "קובץ זה מכיל {n} עמודים. הצגתם יחד עלולה להקפיא את החלון.",
    "Show first {cap} pages": "הצג {cap} עמודים ראשונים",
    "Browse by List": "עיון לפי רשימה",
    "Lists are not available.": "רשימות אינן זמינות.",
    "Items": "פריטים",
    "External Viewer": "מציג חיצוני",
    "Show full text continuously (Infinite Scroll)": "הצג טקסט מלא ברצף (גלילה אינסופית)",
    "Save Image As...": "שמור תמונה בשם...",
    "Could not save the image to {path}.": "לא ניתן היה לשמור את התמונה ב-{path}.",
    "Show/Hide Image": "הצג/הסתר תמונה",
    "Save full manuscript to file": "שמור כתב יד מלא לקובץ",
    "No Preview": "אין תצוגה",
    "Loading Meta...": "טוען מידע...",
    "No Image": "אין תמונה",
    "No images available": "אין תמונות זמינות",
    "Waiting...": "ממתין...",
    "Page not found.": "דף לא נמצא.",
    "Not found or end.": "לא נמצא או סוף הקובץ.",
    "FL not found.": "מספר קובץ לא נמצא.",
    "Shelfmark not found.": "מספר המדף לא נמצא.",
    "Multiple shelfmarks found. Select one:": "נמצאו מספר מספרי מדף. בחר אחד:",
    "Nav": "ניווט",
    "Previous Manuscript (File Order)": "כתב היד הקודם (סדר קבצים)",
    "Next Manuscript (File Order)": "כתב היד הבא (סדר קבצים)",
    "Total Shelfmarks Found": "סה\"כ מספרי מדף שנמצאו",
    "Bibliography": "ביבליוגרפיה",
    "English Title": "כותרת באנגלית",
    "People": "אנשים",
    "Physical Description": "תיאור פיזי",
    "Subjects": "נושאים",
    "Loading full manuscript...": "טוען כתב יד מלא...",
    "Could not load full text.": "לא ניתן לטעון טקסט מלא.",
    "Continuous View": "תצוגה רציפה",
    "Save Manuscript": "שמור כתב יד",
    "Saved": "נשמר",
    "Manuscript saved to:\n{}": "כתב היד נשמר אל:\n{}",
    "<< Prev": ">> הקודם", 
    "Next >>": "הבא <<",
    "<< Prev Page": "<< הדף הקודם",
    "Next Page >>": "הדף הבא >>",
    "Page / Image": "עמוד / תמונה",
    "Reset rotation": "אפס סיבוב",
    "Rotate image (0-360°)": "סובב תמונה (0-360°)",
    "Rotate Left 90°": "סובב שמאלה 90°",
    "Rotate Right 90°": "סובב ימינה 90°",

    # --- Settings Tab ---
    "Data & Index": "נתונים ואינדקס",
    "Build / Rebuild Index": "בנייה / בנייה מחדש של אינדקס",
    "Search index: current format.": "אינדקס החיפוש: בפורמט העדכני.",
    "Search index: built by an earlier version. It works as before; rebuilding it makes a * at the start of a word fast in Advanced search.": "אינדקס החיפוש נבנה בגרסה קודמת. הוא פועל כמו קודם; בנייה מחדש תאיץ בחיפוש המתקדם כוכבית בתחילת מילה.",
    "Search index": "אינדקס החיפוש",
    "The search index on this computer was built by an earlier version. It works as before.": "אינדקס החיפוש במחשב זה נבנה בגרסה קודמת. הוא פועל כמו קודם.",
    "Rebuilding it makes Advanced search fast for a * at the start of a word, and reads matches that run across a page break from the pages that follow each other in each manuscript. A rebuild takes about 20-25 minutes on a recent laptop.": "בנייה מחדש תאיץ בחיפוש המתקדם כוכבית בתחילת מילה, ותקרא התאמות שעוברות מעמוד לעמוד מן העמודים הסמוכים זה לזה בכל כתב יד. הבנייה נמשכת כ-20-25 דקות במחשב נייד חדש.",
    "Rebuild now builds the new index beside the current one: searching keeps working meanwhile, and the new index takes over when the build ends. Rebuild when I exit runs the build after you close the program, in a small window whose Cancel keeps the index you have. Later leaves the index as it is; you can rebuild it at any time from Settings.": "\"לבנות מחדש עכשיו\" בונה את האינדקס החדש לצד הנוכחי: החיפוש ממשיך לפעול בינתיים, והאינדקס החדש נכנס לשימוש כשהבנייה מסתיימת. \"לבנות מחדש ביציאה\" מריץ את הבנייה אחרי סגירת התוכנה, בחלון קטן שכפתור הביטול שבו משאיר את האינדקס שיש לך. \"מאוחר יותר\" משאיר את האינדקס כמות שהוא; אפשר לבנות אותו מחדש בכל עת מההגדרות.",
    "There is not enough free disk space to build the new index beside the current one (about {} GB needed, {} GB free), so Rebuild now rebuilds it in place: searching waits until the build ends. Later leaves the index as it is; you can rebuild it at any time from Settings.": "אין די מקום פנוי בדיסק לבניית האינדקס החדש לצד הנוכחי (דרושים כ-{} GB, פנויים {} GB), ולכן \"לבנות מחדש עכשיו\" בונה אותו מחדש במקומו: החיפוש ימתין עד סיום הבנייה. \"מאוחר יותר\" משאיר את האינדקס כמות שהוא; אפשר לבנות אותו מחדש בכל עת מההגדרות.",
    "Rebuild now": "לבנות מחדש עכשיו",
    "Rebuild when I exit": "לבנות מחדש ביציאה",
    # The build: its confirmation, the line in the main window (desktop/index_rebuild_bar.py),
    # the exit window, and what the Search buttons say while an in-place build runs.
    "The search index is already being rebuilt.": "אינדקס החיפוש כבר נבנה מחדש כעת.",
    "The new index is built beside the current one, so searching keeps working meanwhile; the new index takes over when the build ends.": "האינדקס החדש נבנה לצד האינדקס הנוכחי, כך שהחיפוש ממשיך לפעול בינתיים; האינדקס החדש נכנס לשימוש כשהבנייה מסתיימת.",
    "There is not enough free disk space to build the new index beside the current one (about {} GB needed, {} GB free). The index is rebuilt in place: searching is unavailable until the build ends.": "אין די מקום פנוי בדיסק לבניית האינדקס החדש לצד הנוכחי (דרושים כ-{} GB, פנויים {} GB). האינדקס ייבנה מחדש במקומו: החיפוש לא יהיה זמין עד סיום הבנייה.",
    "Searching is unavailable until the build ends.": "החיפוש אינו זמין עד סיום הבנייה.",
    "Searching uses the current index meanwhile.": "החיפוש משתמש בינתיים באינדקס הנוכחי.",
    "Rebuilding the search index: {}%": "בונה מחדש את אינדקס החיפוש: {}%",
    "Rebuilding the search index: {}%, writing it to disk": "בונה מחדש את אינדקס החיפוש: {}%, כותב אותו לדיסק",
    "estimating the time left": "מעריך את הזמן שנותר",
    "less than a minute left": "נותרה פחות מדקה",
    "about a minute left": "נותרה כדקה",
    "about {} minutes left": "נותרו כ-{} דקות",
    "Finishing the index... %p%": "משלים את האינדקס... %p%",
    # New texts on their way into the search, over the tabs (PreparingBar there)
    "Preparing the improved transcriptions for search: {}%": "מכין את התעתיקים המשופרים לחיפוש: {}%",
    "Preparing the scholarly transcriptions for search: {}%": "מכין את התעתיקים המדעיים לחיפוש: {}%",
    "Keep the program open; you can search meanwhile.": "השאירו את התוכנה פתוחה; אפשר לחפש בינתיים.",
    "The improved transcriptions (MiDRASH-Dicta) are ready, and searches include them.": "התעתיקים המשופרים (MiDRASH-Dicta) מוכנים, והחיפוש כולל אותם.",
    "The scholarly transcriptions are ready for search.": "התעתיקים המדעיים מוכנים לחיפוש.",
    "The improved transcriptions (MiDRASH-Dicta) could not be prepared for search. The program tries again when it next starts.": "הכנת התעתיקים המשופרים (MiDRASH-Dicta) לחיפוש לא הצליחה. התוכנה תנסה שוב בהפעלה הבאה.",
    "The scholarly transcriptions could not be prepared for search. The program tries again when it next starts.": "הכנת התעתיקים המדעיים לחיפוש לא הצליחה. התוכנה תנסה שוב בהפעלה הבאה.",
    "The new search index is ready; it takes over when the current search ends.": "אינדקס החיפוש החדש מוכן; הוא ייכנס לשימוש כשהחיפוש הנוכחי יסתיים.",
    "The new search index could not be put in place; the index you had is still in use.": "לא ניתן היה להעמיד את אינדקס החיפוש החדש במקומו; האינדקס שהיה לך עדיין בשימוש.",
    "Indexing cancelled": "האינדוקס בוטל",
    "Index rebuild cancelled. The index you had is unchanged.": "בניית האינדקס מחדש בוטלה. האינדקס שהיה לך לא השתנה.",
    "Rebuilding the search index before closing: {}%": "בונה מחדש את אינדקס החיפוש לפני הסגירה: {}%",
    "Cancel keeps the index you have; the program closes either way.": "ביטול משאיר את האינדקס שיש לך; התוכנה תיסגר בכל מקרה.",
    "This build runs in place and cannot be cancelled; the program closes when it is done.": "בנייה זו מתבצעת במקום האינדקס הקיים ואי אפשר לבטלה; התוכנה תיסגר כשתסתיים.",
    "Cancelling... the index you have is kept.": "מבטל... האינדקס שיש לך נשמר.",
    "AI Configuration": "הגדרות AI",
    "Provider:": "ספק:",
    "Model:": "מודל:",
    "API Key:": "מפתח API:",
    "Save Settings": "שמור הגדרות",
    "About": "אודות",
    "Citation:": "ציטוט:",
    "Copy": "העתק",
    "Copy Image": "העתק תמונה",
    "Copy Citation": "העתק ציטוט",
    # The citation bar's menu (genizah_app.py::_create_citation_bar). Two
    # citations, because a reader who worked across many manuscripts wants the
    # site and a reader on a folio wants the folio -- same split as the web chip.
    "Citation for this page": "ציטוט לדף זה",
    # The Browse toolbar's own cite button: the page
    # citation lives on the surface that HAS a page, not on the window-wide bar.
    "Cite this page": "צטט דף זה",
    # v9.2.0 What's New. The desktop bar
    # and dialog are read in Hebrew by Hebrew users; `tr()` falls back to the
    # KEY, so a missing entry here is silent English rather than an error.
    "New: a \"Cite this page\" button, prominent PGP links, and fixes to composition search and Oxford image links":
        "חדש: כפתור \"צטט דף זה\", קישורים ל-PGP במיקום בולט, ותיקונים בחיפוש חיבורים ובקישורים לתמונות אוקספורד",
    "Prominent links to the Princeton Geniza Project (PGP) - in the search result window, on the Browse tab, and on the PGP badge in the results table.":
        "קישורים בולטים לפרויקט הגניזה של פרינסטון (PGP) — בחלונית תוצאות החיפוש ובטאב העיון, וכן בתגית PGP בטבלת התוצאות",
    "A new \"Cite this page\" button, naming whoever made the transcription - MiDRASH, Princeton, Friedberg, a translator, or a community correction.":
        "נוסף כפתור \"צטט דף זה\", המזכיר את מי שיצר את התעתוק — מדרש, פרינסטון, פרידברג, מתרגם או תיקון קהילתי",
    "The citation bar at the foot of the app now also credits the application version.":
        "באנר הציטוט בתחתית התוכנה מכיל כעת גם קרדיט לגרסת התוכנה",
    "The Search tab and the Composition Search tab now have separate exclusion lists (until now they shared one).":
        "לשונית החיפוש ולשונית חיפוש החיבורים קיבלו רשימות החרגה נפרדות (עד כה הן חלקו רשימה אחת)",
    "Assorted composition-search bug fixes, and Bodleian (Oxford) images now carry a prominent link to their site.":
        "תיקוני באגים שונים בחיפוש חיבורים, ותמונות ספריות הבודליאנה באוקספורד קיבלו קישור בולט לאתר",
    "New: a print-view button, and a prominent citation button - for the site as a whole and for each page.":
        "חדש: לחצן תצוגת הדפסה, וכפתור ציטוט בולט לאתר כולו ולכל דף בנפרד",
    # The desktop cites SOFTWARE, not a website: a reader here never
    # visited an address on a date. The product NAME stays Latin in both
    # languages, as it does in the window title and the export header.
    "Citation for this application": "ציטוט לתוכנה זו",
    "Copy a citation for the folio on screen": "העתק ציטוט לדף שעל המסך",
    "There is no manuscript page to cite. Use Copy Citation at the bottom of the window to cite the site.":
        "אין דף כתב-יד לצטט. השתמשו בהעתק ציטוט בתחתית החלון כדי לצטט את האתר.",
    "Citation for the site": "ציטוט לאתר כולו",
    "Citation copied to clipboard!": "הציטוט הועתק ללוח!",
    "Missing Key": "מפתח חסר",
    "Please configure your AI Provider & Key in Settings.": "אנא הגדר ספק AI ומפתח בהגדרות.",
    "Saved to {}": "נשמר אל {}",
    "Open File": "פתח קובץ",
    "Open Folder": "פתח תיקייה",

    # --- Updates ---
    "Download Update": "הורד עדכון",
    "Update Now": "עדכן עכשיו",
    "Dismiss until next version": "הסתר עד לגרסה הבאה",
    "New version available: {}": "גרסה חדשה זמינה: {}",
    "Application": "יישום",
    "Check for Updates": "בדוק עדכונים",
    "Checking...": "בודק...",
    "Update Available": "עדכון זמין",
    "A new version is available: {}": "גרסה חדשה זמינה: {}",
    "Would you like to update now?": "האם ברצונך לעדכן כעת?",
    "Open download page?": "לפתוח את דף ההורדה?",
    "Up to date": "התוכנה מעודכנת",
    "You are using the latest version.": "הגרסה שברשותך היא העדכנית ביותר.",
    "Update Error": "שגיאה בבדיקת עדכונים",

    # --- In-App Update Dialog ---
    "Updating Dicta Genizah Search Pro": "מעדכן את Dicta Genizah Search Pro",
    "Updating to version {}": "מעדכן לגרסה {}",
    "Preparing download...": "מכין הורדה...",
    "Downloading: {:.1f} MB / {:.1f} MB": "מוריד: {:.1f} מ\"ב / {:.1f} מ\"ב",
    "Downloaded: {:.1f} MB": "הורד: {:.1f} מ\"ב",
    "Download complete. Installing update...": "ההורדה הושלמה. מתקין עדכון...",
    "Launching installer...": "מפעיל תוכנת התקנה...",
    "Download Error": "שגיאת הורדה",
    "No direct download available. Opening browser instead...": "הורדה ישירה אינה זמינה. פותח דפדפן...",
    "Download Failed": "ההורדה נכשלה",
    "Failed to download update: {}": "נכשל בהורדת העדכון: {}",
    "Would you like to download manually from the website?": "האם ברצונך להוריד ידנית מהאתר?",
    "Update Ready": "העדכון מוכן",
    "The update has been downloaded to:": "העדכון הורד אל:",
    "The installer has been downloaded to:": "תוכנת ההתקנה הורדה אל:",
    "Please run the installer manually.": "אנא הפעל את תוכנת ההתקנה ידנית.",
    "Development Mode": "מצב פיתוח",
    "Auto-update is not available in development mode.": "עדכון אוטומטי אינו זמין במצב פיתוח.",
    "Could not start installer: {}": "לא ניתן להפעיל את תוכנת ההתקנה: {}",
    "Cancel Download": "ביטול הורדה",
    "Are you sure you want to cancel the update?": "האם אתה בטוח שברצונך לבטל את העדכון?",
    "Download is in progress. Cancel and close?": "הורדה בתהליך. לבטל ולסגור?",

    # --- Indexing ---
    "Index not found.\nWould you like to build it now?\n(It is built from 'Transcriptions.txt'. If the file is not next to the app, you will be asked where it is.)": "האינדקס לא נמצא.\nהאם ברצונך לבנות אותו כעת?\n(הוא נבנה מהקובץ 'Transcriptions.txt'. אם הקובץ אינו לצד התוכנה, תתבקשו לציין היכן הוא.)",
    "Index Missing": "אינדקס חסר",
    "Start indexing?": "להתחיל ביצירת אינדקס?",
    "Index": "אינדקס",
    "Index is ready.": "האינדקס מוכן.",
    "Index missing or outdated.": "האינדקס חסר או לא מעודכן.",
    "Indexing... %p%": "בונה אינדקס... %p%",
    "Indexing complete": "הבנייה הושלמה",
    "Indexing failed": "הבנייה נכשלה",
    "Indexing Error": "שגיאה בבנייה",
    "Indexing failed - another program is blocking file access.": "בניית האינדקס נכשלה - תוכנה אחרת חוסמת את הגישה לקבצים.",
    "Solution:": "פתרון:",
    "• Close file manager programs (Total Commander, Directory Opus, etc.)": "• סגור תוכנות ניהול קבצים (Total Commander, Directory Opus וכו׳)",
    "• Close Windows Explorer windows open to the application folder": "• סגור חלונות של סייר Windows שפתוחים על תיקיית התוכנה",
    "• Try again": "• נסה שוב",
    "Done": "בוצע",
    "Done. {} docs.": "בוצע. {} מסמכים.",
    "Processing docs: {}": "מעבד מסמכים: {}",
    "End of file list.": "סוף רשימת הקבצים.",
    "Indexing complete. Documents indexed: {}": "בניית האינדקס הושלמה. מסמכים שמופתחו: {}",

    # --- Lab Settings ---
    "Lab Mode Settings": "הגדרות מצב מעבדה",
    "Lab Mode": "מצב מעבדה",
    "Search Parameters": "פרמטרי חיפוש",
    "Max number of variants to search per term.": "מספר וריאנטים מקסימלי לחיפוש לכל מילה.",
    "Size of the window to check for matches.": "גודל החלון לבדיקת התאמות.",
    "Candidate Limit:": "מגבלת מועמדים:",
    "Max Stage 1 candidates (default 2000, max 50000).": "מקסימום מועמדי שלב 1 (ברירת מחדל 2000, מקסימום 50000).",
    "Advanced Scoring...": "ניקוד מתקדם...",
    "Advanced Scoring": "ניקוד מתקדם",
    "Search Settings": "הגדרות חיפוש",
    "Configure variant search behavior for Standard Search modes.": "הגדירו את התנהגות חיפוש הווריאנטים במצבי החיפוש הרגיל.",
    "Variant Search Limits:": "מגבלות חיפוש וריאנטים:",
    "Variant search settings": "הגדרות חיפוש וריאנטים",
    "A slider instead of fixed levels (Basic, Extended, Maximum)": "סרגל בחירה במקום רמות קבועות (בסיסי, מורחב, מרבי)",
    "The search bar shows a slider for the number of letter pairs instead of the level buttons": "בשורת החיפוש מוצג סרגל בחירה של מספר זוגות האותיות במקום כפתורי הרמות",
    "Additional pairs of letters or letter groups:": "זוגות נוספים של אותיות או צירופי אותיות:",
    "Enter one pair per line:\nק=א\nכו=מ\nב=פ": "הזינו זוג אחד בכל שורה:\nק=א\nכו=מ\nב=פ",
    "Minimum Match %:": "אחוז התאמה מינימלי:",
    "Minimum percent of query terms required for Stage 1 candidates.": "אחוז מינימלי של מונחי שאילתה הדרוש למועמדי שלב 1.",
    "Use Standard Variants": "השתמש בווריאנטים סטנדרטיים",
    "Standard visual swaps like ד/ר.": "חילופים חזותיים סטנדרטיים כמו ד/ר.",
    "Use Custom Variants": "השתמש בווריאנטים מותאמים",
    "Use your custom char=char replacements.": "השתמש בהחלפות מותאמות אישית מסוג תו=תו.",
    "Use Double Scan (Stage 2)": "סריקה כפולה (שלב 2)",
    "Run Stage 2 re-ranking (slower but more precise).": "הרץ דירוג מחדש בשלב 2 (איטי יותר אך מדויק).",
    "Use Slop Window": "השתמש בחלון גמיש (Slop)",
    "Enable sliding window density check.": "הפעל בדיקת צפיפות בחלון גולש.",
    "Use Rare Word Filtering": "השתמש בסינון על ידי מילים נדירות",
    "Boost score for rare words found in document.": "העלה ציון עבור מילים נדירות שנמצאו במסמך.",
    "Prefix Mode (Begins with...)": "מצב קידומת (מתחיל ב...)",
    "Search for words starting with the query terms (e.g. 'lam' matches 'lama').": "חפש מילים המתחילות במונחי השאילתא (למשל 'למ' ימצא 'למה').",
    "Prefix Length:": "אורך קידומת:",
    "How many letters from the start of each word to match in Prefix Mode.": "כמה אותיות מתחילת כל מילה להתאמה במצב קידומת.",
    "Order Tolerance": "סדר מילים",
    "Require N words to appear in the same order within a window of N+M words.": "דרוש הופעה של N מילים באותו סדר בתוך חלון של N+M מילים.",
    "Find": "חיפוש",
    "Find:": "מצא:",
    "Find in text...": "חיפוש בטקסט...",
    "words in order out of": "מילים לפי סדר מתוך",
    "extra words (Window N+M)": "מילים נוספות (חלון N+M)",
    "Custom Variants (char=char, word=word)": "ווריאנטים מותאמים (תו=תו, מילה=מילה)",
    "Lab Index": "אינדקס מעבדה",
    "Rebuild Lab Index": "בנה מחדש אינדקס מעבדה",
    "Max Candidates per Chunk:": "מקסימום מועמדים למקטע:",
    "Max Results to Display:": "מקסימום תוצאות להצגה:",
    "Max Results to Process:": "מקסימום תוצאות לעיבוד:",
    "Min Chunk Score:": "ציון מקטע מינימלי:",
    "Max Final Results:": "מקסימום תוצאות סופיות:",
    "Sequential Order Bonus:": "בונוס רצף מילים:",
    "Coverage Penalty Power:": "מקדם קנס כיסוי:",
    "Stop-Word Suppression:": "סינון מילות עצירה:",
    "Score for Short Words (<3):": "ניקוד למילים קצרות (<3):",
    "Score for Common 3-Letter:": "ניקוד למילים נפוצות בנות 3 אותיות:",
    "Standard Weights:": "משקלים רגילים:",
    "Long Word Bonus:": "בונוס מילה ארוכה:",
    "Unique Match Base Score:": "ניקוד בסיס להתאמה ייחודית:",
    "Distance Penalty:": "קנס מרחק:",
    "Repeated Word Factor:": "קנס על מילים חוזרות:",
    "Adjust how the algorithm prioritizes results.": "כווננו כיצד האלגוריתם מתעדף תוצאות.",
    "Points given for very short words (<3 letters). Keep low to reduce noise.": "נקודות הניתנות למילים קצרות מאוד (פחות מ-3 אותיות). השאר נמוך להפחתת רעש.",
    "Points for common 3-letter words (e.g. 'ליה', 'הכי').": "נקודות למילים נפוצות בנות 3 אותיות (למשל 'ליה', 'הכי').",

    # --- Variant Search Settings ---
    "Standard Search - Variant Limits:": "חיפוש רגיל - הגבלות וריאנטים:",
    "(Affects regular search modes: Variants (?), Extended (??), Maximum (???))": "(משפיע על מצבי חיפוש רגילים: וריאנטים (?), מורחב (??), מקסימלי (???))",
    "Short word length (letters):": "אורך מילה קצרה (באותיות):",
    "Max changes per word, at each level:": "מספר השינויים המרבי למילה בכל רמה:",
    "Apply the max changes to short words too": "החלת מספר השינויים המרבי גם על מילים קצרות",
    "Words of up to this many letters get at most one change": "במילים שאורכן עד מספר זה של אותיות: לכל היותר שינוי אחד",
    "Maximum character substitutions per word. Higher = more results but slower.": "מספר החלפות תווים מקסימלי למילה. גבוה יותר = יותר תוצאות אך איטי יותר.",

    "Save & Close": "שמור וסגור",
    "Copied": "הועתק",
    "Configuration JSON copied to clipboard.": "קובץ תצורה JSON הועתק ללוח.",
    "Lab Engine not initialized.": "מנוע המעבדה לא אותחל.",
    "Lab Index rebuilt successfully.": "אינדקס המעבדה נבנה מחדש בהצלחה.",

    # --- Lab Tooltips ---
    "Minimum percentage of query terms required to consider a result relevant.": "אחוז מינימלי של מונחי שאילתה הדרוש כדי להחשיב תוצאה כרלוונטית.",
    "Maximum number of raw candidates to fetch from the index before detailed scoring.": "מספר מקסימלי של מועמדים גולמיים לשליפה מהאינדקס לפני ניקוד מפורט.",
    "Maximum number of documents to scan in Deep Scan mode.": "מספר מקסימלי של מסמכים לסריקה במצב סריקה עמוקה.",
    "Maximum number of index hits to process per text chunk.": "מספר מקסימלי של תוצאות אינדקס לעיבוד עבור כל מקטע טקסט.",
    "Minimum score required for a chunk to be considered a match.": "ציון מינימלי הדרוש למקטע כדי להיחשב כהתאמה.",
    "Maximum number of results to display in the tree (prevents freezing). All results are exported.": "מספר מקסימלי של תוצאות להצגה בעץ (מונע קפיאה). כל התוצאות מיוצאות.",

    # --- Result Dialog ---
    "Manuscript Viewer": "צפייה בכתב יד",
    "Result {} of {}": "תוצאה {} מתוך {}",
    "Go to Ktiv": "עיון בכתיב",
    "Sys": "מס' מערכת",
    "FL": "מס' קובץ",
    "Image:": "תמונה:",
    "Show More": "הצג עוד", 

    "◀ Prev Result": "▶ לתוצאה קודמת",
    "Next Result ▶": "לתוצאה הבאה ◀",
    "◀◀ Prev Manuscript": "▶▶ לכתב היד הקודם",
    "Next Manuscript ▶▶": "לכתב היד הבא ◀◀",
    "Skip to the previous manuscript in the results": "דלג לכתב היד הקודם ברשימת התוצאות",
    "Skip to the next manuscript in the results": "דלג לכתב היד הבא ברשימת התוצאות",
    "View result": "הצג תוצאה",
    "Showing top {} of {} results. (Export for full list)": "מציג {} הראשונות מתוך {} תוצאות. (לייצוא הרשימה המלאה)",

    "Match Context (Source)": "הקשר (מקור)",

    # --- AI Dialog ---
    "AI Regex Assistant ({})": "עוזר ביטויים רגולריים - AI ({})",
    "Describe pattern (e.g. 'Word starting with Aleph')...": "תאר תבנית (למשל 'מילה המתחילה באות א')...",
    "Send": "שלח",
    "Generated Regex will appear here.": "הביטוי הרגולרי שיופק יופיע כאן.",
    "Thinking...": "חושב...",
    "Use this Regex": "השתמש בביטוי זה",
    "Hello! I can help you build Regex for Hebrew manuscripts.": "שלום! אני יכול לעזור לך לבנות ביטויים רגולריים לכתבי יד עבריים.",
    "System": "מערכת",
    "You": "אתה",
    "Gemini": "ג'מיני",

    # --- Exclude Dialog ---
    "Enter system IDs or shelfmarks to exclude (one per line).": "הכנס מספרי מערכת או מספרי מדף להחרגה (אחד בשורה).",

    # --- Filter Text Dialog ---
    "Enter text to filter results (results found in this text will be moved to a separate list):": "הכנס טקסט לסינון תוצאות (תוצאות שיימצאו בטקסט זה יועברו לרשימה נפרדת):",
    "Paste text here...": "הדבק טקסט כאן...",
    "Load Text": "טען טקסט",

    # --- Sefaria Sources ---
    "Load from Sefaria": "טען מספריא",
    "Tanakh": "תנ\"ך",
    "Mishnah": "משנה",
    "Talmud": "תלמוד בבלי",
    "Load Bible text from Sefaria": "טען טקסט תנ\"ך מספריא",
    "Load Mishnah text from Sefaria": "טען טקסט משנה מספריא",
    "Load Talmud Bavli text from Sefaria": "טען טקסט תלמוד בבלי מספריא",
    "Select Books": "בחר ספרים",
    "Category:": "קטגוריה:",
    "Select All": "בחר הכל",
    "Selected: {} / {}": "נבחרו: {} / {}",
    "Load Selected": "טען נבחרים",
    "Please select at least one book.": "אנא בחר לפחות ספר אחד.",
    "Loading: {}": "טוען: {}",
    "Error: {}": "שגיאה: {}",
    "Clear": "נקה",
    "Loaded": "נטענו",
    "texts": "טקסטים",
    "failed": "נכשלו",
    "Failed to load": "הטעינה נכשלה",
    "Starting search...": "מתחיל חיפוש...",
    "More Sources...": "עוד מקורות...",
    "More Sources": "עוד מקורות",
    "Browse all available Sefaria sources": "עיון בכל המקורות הזמינים מספריא",
    "Source Type:": "סוג מקור:",
    "Tosefta": "תוספתא",
    "Jerusalem Talmud": "תלמוד ירושלמי",
    "Midrash Rabbah": "מדרש רבה",
    "Midrash Tanchuma": "מדרש תנחומא",
    "Sifra": "ספרא",
    "Sifrei": "ספרי",
    "Mekhilta": "מכילתא",
    "Select sources to filter results (matches found in checked sources will be moved to a separate list):": "בחר מקורות לסינון תוצאות (התאמות שנמצאות במקורות המסומנים יועברו לרשימה נפרדת):",
    "Loaded Sources": "מקורות שנטענו",
    "Deselect All": "בטל בחירה",
    "Remove Unchecked": "הסר לא מסומנים",
    "Active: {} / {}": "פעילים: {} / {}",
    "Info": "מידע",
    "All selected sources are already loaded.": "כל המקורות שנבחרו כבר נטענו.",
    "No sources loaded yet": "עדיין לא נטענו מקורות",
    "Search Sefaria": "חפש בספריא",
    "Custom source": "מקור מותאם",
    "Add Custom Text": "הוסף טקסט מותאם",
    "Enter a name for this source:": "הזינו שם למקור זה:",
    "e.g., My Commentary": "לדוגמה: פירוש שלי",
    "Paste your text (will be cleaned automatically):": "הדבק את הטקסט (ינוקה אוטומטית):",
    "Paste Hebrew text here...": "הדבק טקסט עברי כאן...",
    "Please enter a name for the source": "אנא הזינו שם למקור",
    "Please enter at least 10 characters of text": "אנא הזינו לפחות 10 תווים של טקסט",
    "No valid Hebrew text found": "לא נמצא טקסט עברי תקין",
    "Added": "נוסף",
    "Enter a Sefaria reference (e.g., \"Genesis 1\", \"Berakhot 2a\", \"Rashi on Genesis 1\"):": "הזינו הפניה לספריא (לדוגמה: \"Genesis 1\", \"Berakhot 2a\", \"Rashi on Genesis 1\"):",
    "Examples:": "דוגמאות:",
    "Please enter a Sefaria reference": "אנא הזינו הפניה לספריא",
    "Not found. Try a different reference.": "לא נמצא. נסה הפניה אחרת.",
    "Text not found": "הטקסט לא נמצא",
    "Search for any Sefaria text by reference": "חפש כל טקסט בספריא לפי הפניה",
    "Add your own text as a filter source": "הוסף טקסט משלך כמקור סינון",
    "Load": "טען",
    "Sefaria Library": "ספריית ספריא",
    "Search texts...": "חפש טקסטים...",
    "Categories": "קטגוריות",
    "Select All in Category": "בחר הכל בקטגוריה",
    "Selected: {}": "נבחרו: {}",
    "Loading library...": "טוען ספרייה...",
    "Failed to load library. Check internet connection.": "טעינת הספרייה נכשלה. בדוק חיבור לאינטרנט.",

    # --- Export Report Headers ---
    "Total Results": "סך כל התוצאות",
    "Main Manuscripts": "כתבי יד ראשיים",
    "Main Appendix": "נספח ראשי",
    "MAIN APPENDIX SUMMARY": "סיכום נספח ראשי", 
    "FILTERED APPENDIX SUMMARY": "סיכום נספח מסונן", 
    "KNOWN MANUSCRIPTS SUMMARY": "סיכום כתבי יד ידועים", 
    "No known manuscripts were excluded.": "לא הוחרגו כתבי יד ידועים.", 
    "MAIN MANUSCRIPTS": "כתבי יד ראשיים", 
    "Known Manuscripts": "כתבי יד ידועים",
    "Excluded": "הוחרגו", 
    "Filtered by Text": "סונן לפי טקסט",
    "Search_Results": "תוצאות_חיפוש",
    "Manuscript": "כתב יד",
    "MS": "כ\"י",
    "Browse Help": "עיון בכתב יד - עזרה",
    "Settings Help": "הגדרות - עזרה",
    
    # --- Indexing / File Selection ---
    "The transcriptions file ('Transcriptions.txt') was not found in the application folder.": "קובץ התעתיקים ('Transcriptions.txt') לא נמצא בתיקיית התוכנה.",
    "Would you like to locate it manually?": "האם ברצונך לאתר אותו ידנית?",
    "File Not Found": "קובץ לא נמצא",
    "Select Transcriptions File": "בחר קובץ תעתיקים",
    "Input file not found: {}\nPlease place 'Transcriptions.txt' next to the executable.": "קובץ הקלט לא נמצא: {}\nאנא הנח את 'Transcriptions.txt' לצד קובץ ההפעלה.",
    "Input file not found: {}": "קובץ קלט לא נמצא: {}",
    "Please place 'Transcriptions.txt' next to the executable.": "אנא הנח את 'Transcriptions.txt' לצד התוכנה.",

    # --- HTML About ---
    "ABOUT_HTML": f"""
        <style>
            h3 {{ margin-bottom: 0px; margin-top: 10px; }}
            p {{ margin-top: 5px; margin-bottom: 5px; line-height: 1.4; }}
            a {{ color: #2980b9; text-decoration: none; }}
        </style>
        <div style='font-family: Arial; font-size: 13px;' dir='rtl'>
            <div style='text-align:center;'>
                <h2 style='margin-bottom:5px;'>Dicta Genizah Search Pro {APP_VERSION}</h2>
                <p style='color: #7f8c8d;'>פותח על ידי הלל גרשוני (<a href='mailto:gershuni@gmail.com'>gershuni@gmail.com</a>)</p>
                <p>אתר: <a href='https://genizahsearch.com'>GenizahSearch.com</a> &mdash; אתר הגניזה של דיקטה</p>
            </div>
            <hr>

            <h3>מוקדש לזכרו של מורנו האהוב, פרופ' מנחם כהנא ז\"ל</h3>
            <h3>קרדיטים</h3>
            <p>כלי זה נבנה בסיוע <b>Claude</b> (Anthropic), <b>Gemini</b> (Google) ו-<b>ChatGPT</b> (OpenAI).</p>
            <p>תודה מיוחדת לפרופ' משה קופל ול<a href='https://dicta.org.il/'>דיקטה</a> על התמיכה הנדיבה וההכוונה.</p>
            <p>תודה גם לאבי שמידמן, ג'וש גדליה, אלישע רוזנצוייג, אפרים מאירי, אלעזר גרשוני, איתי קגן, אלנתן חן ועדיאל ברויאר על עצותיהם ותמיכתם.</p>
            <p>חיפוש בקבצים מקומיים (תכונת "הספרייה שלי") קיבל השראה מהאב-טיפוס GenizahLocal של יהודה זייבלד.</p>

            <h3>פרטיות מטמון האינדקס המקומי</h3>
            <p>הטקסט שחולץ מהמסמכים שלכם נשמר בקובץ <code>local_index.sqlite3</code> בתוך תיקיית האינדקס המקומי שלכם.
            הטקסט דחוס באמצעות <b>zstd</b> (דחיסה בלבד, לא הצפנה).
            מידע מטמון זה <b>אינו מועלה</b> לשרתי GenizahSearch.
            להצפנה בעת מנוחה, השתמשו בהצפנת דיסק ברמת מערכת ההפעלה (BitLocker / FileVault).</p>

            <h3>מקור הנתונים ותודות</h3>
            <p>תוכנה זו מבוססת על מאגר התעתיקים שנוצר במסגרת <b>פרויקט MiDRASH</b>. אני מודה לראשי הפרויקט – דניאל שטוקל בן עזרא, מרינה רוסטוב, נחום דרשוביץ, אבי שמידמן ויהודית שלנגר – ולצפרה זיו וליצחק גילה מהספרייה הלאומית. תודות רבות גם לשאר חברי הצוות: לואיג'י במבאצ'י, שרווה גוגאוולה, דריה וסיוטינסקי שפירא, משה לביא, אלנה לולי, חיים לפין, נורית עזר, בראת קוראר-ברכאת, בנימין קיסלינג וורד רזיאל קרצ'מר.</p>
            <p>הנגשת מאגר כה מורכב וערך לציבור היא צעד משמעותי למדע הפתוח, ואני מעריך מאוד את נדיבותם.</p>

            <h3>רישיון</h3>

            <p>המאגר הבסיסי מופץ תחת רישיון Creative Commons Attribution 4.0 International (<a href='https://creativecommons.org/licenses/by/4.0/'>CC BY 4.0</a>)</p>

            <h3>ציטוט</h3>
            <p>אם אתם משתמשים בתוצאות אלו למחקרכם, אנא צטטו את יוצרי המאגר: Stoekl Ben Ezra, Daniel, Luigi Bambaci, Benjamin Kiessling, Hayim Lapin, Nurit Ezer, Elena Lolli, Marina Rustow, et al. MiDRASH Automatic Transcriptions. Data set. Zenodo, 2025. <a href='https://doi.org/10.5281/zenodo.17734473'>https://doi.org/10.5281/zenodo.17734473</a>. ניתן לציין גם שהשתמשתם בתוכנה זו: Dicta Genizah Search Pro של הלל גרשוני.</p>
        </div>
        """,

    "נדרש אתחול מחדש": "Restart Required",
    "אנא הפעילו מחדש את התוכנה כדי שהשינוי בשפה ייכנס לתוקף." : "Please restart the application for the language change to take effect.",

    # --- Export Labels ---
    "Search Results": "תוצאות חיפוש",
    "Report View": "תצוגת דו\"ח",
    "Raw Data": "נתונים גולמיים",
    "Query information": "מידע על השאילתה",
    "Search Text": "טקסט החיפוש",
    "Search Query": "שאילתת חיפוש",
    "Search Mode": "מצב חיפוש",
    "Gap": "מרווח",
    "Report Summary": "תקציר דוח",
    "System ID": "מספר מערכת",
    "Title": "כותרת",
    "Image/Page": "תמונה/עמוד",
    "Snippet": "קטע",
    "Category": "קטגוריה",
    "Group": "קבוצה",
    "Source Context": "הקשר חיפוש",
    "Manuscript Text": "תוכן כתב יד",
    "Appendix": "נספח",
    "See Appendix for query information and excluded shelfmarks.": "ראו נספח למידע על השאילתה ומספרי המדף המוחרגים.",

    # --- Report Headers ---
    "REPORT_CREDIT_TXT": """הופק באמצעות Dicta Genizah Search Pro
מקור הנתונים: תעתיקי MiDRASH (שטוקל בן עזרא ואח', 2025)
המאגר זמין בכתובת: https://doi.org/10.5281/zenodo.17734473
================================================================================
""",

    # --- Personal Lists Tab ---
    "Personal Lists": "רשימות אישיות",
    "General": "כללי",
    "Recently Viewed": "נצפו לאחרונה",
    "New List...": "רשימה חדשה...",
    "Create New List": "צור רשימה חדשה",
    "List Name:": "שם הרשימה:",
    "Add list...": "הוסף רשימה...",
    "Add project...": "הוסף פרויקט...",
    "Create New Project": "צור פרויקט חדש",
    "Project Name:": "שם הפרויקט:",
    "Rename Project": "שנה שם פרויקט",
    "Delete Project (Keep Lists)": "מחק פרויקט (השאר רשימות)",
    "Delete Project and Lists": "מחק פרויקט ורשימות",
    "List Color:": "צבע:",
    "Duplicate List": "שכפל רשימה",
    "Merge Lists": "מזג רשימות",
    "Fix Duplicates": "תקן כפילויות",
    "Merge duplicate lists created by sync issues": "מזג רשימות כפולות שנוצרו מבעיות סנכרון",
    "No duplicate lists found.": "לא נמצאו רשימות כפולות.",
    "Cleanup complete:\n": "הניקוי הושלם:\n",
    "- Removed {} duplicate lists\n": "- הוסרו {} רשימות כפולות\n",
    "- Merged {} items total\n": "- מוזגו {} פריטים בסך הכל\n",
    "items merged": "פריטים מוזגו",
    "- Restored {} lists to their projects\n": "- שוחזרו {} רשימות לפרויקטים שלהן\n",
    "No changes made.": "לא בוצעו שינויים.",
    "Resolve Duplicate: {}": "פתור כפילות: {}",
    "Found {} lists named '{}' with different projects.\nChoose which to keep:": "נמצאו {} רשימות בשם '{}' עם פרויקטים שונים.\nבחר איזו לשמור:",
    "Under '{}' ({} items)": "תחת '{}' ({} פריטים)",
    "(no project)": "(ללא פרויקט)",
    " [System]": " [מערכת]",
    "Items from other lists will be merged into the selected one.": "פריטים מרשימות אחרות ימוזגו לרשימה שנבחרה.",
    "Delete List": "מחק רשימה",
    "Edit List": "עריכת רשימה",
    "Rename List": "שנה שם רשימה",
    "Add to List": "הוספה לרשימה",
    "Previous Folio": "עמוד קודם",
    "Next Folio": "עמוד הבא",
    "Cycle Background": "החלף רקע",
    "Toggle BG": "החלף רקע",
    "☆ Add to List": "☆ הוספה לרשימה",
    "List": "רשימה",
    "Imported List": "רשימה מיובאת",
    "Remove from List": "הסר מרשימה",
    "Move to List...": "העבר לרשימה...",
    "Add Tag...": "הוסף תגית...",
    "Add Tag": "הוסף תגית",
    "Enter tag:": "הכנס תגית:",
    "selected": "נבחרו",
    "No items in this list.": "אין פריטים ברשימה זו.",
    "Edit Item": "עריכת פריט",
    "Copy Info": "העתק מידע",
    "Copy Info...": "העתק מידע...",
    "Detailed": "מפורט",
    "With Link": "עם קישור",
    "Info copied to clipboard.": "המידע הועתק ללוח.",
    "Link copied to clipboard": "הקישור הועתק ללוח",
    "Item Details": "פרטי הפריט",
    "Preview": "תצוגה מקדימה",
    "Select an item to preview": "בחר פריט להצגה מקדימה",
    "No image": "אין תמונה",
    "Toggle Preview Panel": "הצג/הסתר תצוגה מקדימה",
    "Could not load text": "לא ניתן לטעון טקסט",
    "Lists:": "רשימות:",
    "Tags:": "תגיות:",
    "Note:": "הערה:",
    "Link:": "קישור:",
    "Added:": "נוסף:",
    "Modified:": "עודכן:",
    "Save Changes": "שמור שינויים",
    "Unidentified": "לא מזוהה",
    "(unidentified)": "(לא מזוהה)",
    "Edit Shelfmark": "עריכת מספר מדף",
    "Enter shelfmark manually:": "הכנס מספר מדף ידנית:",

    # --- Sorting ---
    "Sort by": "מיין לפי",
    "Sort:": "מיון:",
    "By count": "לפי כמות",
    "A–Z": "א–ת",  # A–Z (EN-DASH U+2013) → א–ת; shared key with web tr('A–Z')
    "Shelfmark": "מספר מדף",
    "Date Added": "תאריך הוספה",
    "Filter...": "סנן...",
    "Filter items...": "סנן פריטים...",

    # --- Export/Import ---
    "Export List": "ייצוא רשימה",
    "Export List...": "ייצוא רשימה...",
    "Import List": "ייבוא רשימה",
    "Import List...": "ייבוא רשימה...",
    "Export Options": "אפשרויות ייצוא",
    "What to include:": "מה לכלול:",
    "IDs only (for transfer)": "מזהים בלבד (להעברה)",
    "With metadata (shelfmark, title)": "עם מטאדאטה (מספר מדף, כותרת)",
    "Full (with snippets)": "מלא (כולל קטעים)",
    "Save to File": "שמור לקובץ",
    "Copy to Clipboard": "העתק ללוח",
    "Send by Email": "שלח בדוא\"ל",
    "The items have been copied to your clipboard.\n\nYour email client will now open.\nPlease paste (Ctrl+V) the text into the message body.": 
        "הפריטים הועתקו ללוח.\n\nתוכנת הדוא\"ל תיפתח כעת.\nאנא הדבק (Ctrl+V) את הטקסט בגוף ההודעה.",
    "List exported successfully.": "הרשימה יוצאה בהצלחה.",
    "The list could not be exported:\n{detail}": "לא ניתן היה לייצא את הרשימה:\n{detail}",
    "List imported successfully.": "הרשימה יובאה בהצלחה.",
    "Imported {} items ({} unidentified).": "יובאו {} פריטים ({} לא מזוהים).",
    "Import Error": "שגיאה בייבוא",
    "Invalid file format.": "פורמט קובץ לא תקין.",
    "Select List File": "בחר קובץ רשימה",
    "JSON Files": "קבצי JSON",
    "Text (plain)": "טקסט (רגיל)",
    "Excel (.xlsx)": "אקסל (.xlsx)",
    "Word (.docx)": "וורד (.docx)",
    "Excel Files": "קבצי אקסל",
    "Word Files": "קבצי וורד",
    "Text Files": "קבצי טקסט",
    "List is empty.": "הרשימה ריקה.",
    "Total items": "סה\"כ פריטים",
    "Export Error": "שגיאה בייצוא",
    "Copied to clipboard.": "הועתק ללוח.",
    "View Error": "שגיאה בתצוגה",
    "Could not load manuscript data.": "לא ניתן לטעון את נתוני כתב היד.",

    # --- Confirmations ---
    "Delete List?": "למחוק רשימה?",
    "Are you sure you want to delete '{}'?\nAll items in this list will be deleted.": "האם אתה בטוח שברצונך למחוק את '{}'?\nכל הפריטים ברשימה זו יימחקו.",
    "Move '{}' to trash?\nYou can restore it later from the Trash.": "להעביר את '{}' לסל האשפה?\nתוכל לשחזר אותה מאוחר יותר מסל האשפה.",
    "Delete Items?": "למחוק פריטים?",
    "Remove {} items from this list?": "להסיר {} פריטים מרשימה זו?",
    "Item already in list": "הפריט כבר ברשימה",
    "This item is already in '{}'. Would you like to update its note and tags?": "פריט זה כבר נמצא ב-'{}'. האם לעדכן את ההערה והתגיות שלו?",
    "Update": "עדכן",

    # --- Merge Dialog ---
    "Select Target List": "בחר רשימת יעד",
    "Merge '{}' into:": "מזג את '{}' לתוך:",
    "Delete source list after merge": "מחק רשימת מקור לאחר מיזוג",
    "Merge": "מזג",

    # --- Recently Viewed ---
    "This is an automatic list of recently viewed manuscripts.": "זוהי רשימה אוטומטית של כתבי יד שנצפו לאחרונה.",
    "Cannot modify this list manually.": "לא ניתן לערוך רשימה זו ידנית.",

    # --- Trash ---
    "Trash": "סל אשפה",
    "View and restore deleted lists": "צפה ושחזר רשימות שנמחקו",
    "Trash is empty.": "סל האשפה ריק.",
    "{} deleted lists": "{} רשימות נמחקו",
    "Restore": "שחזר",
    "Delete Permanently": "מחק לצמיתות",
    "Empty Trash": "רוקן סל אשפה",
    "Please select a list to restore.": "אנא בחר רשימה לשחזור.",
    "Please select a list to delete.": "אנא בחר רשימה למחיקה.",
    "Are you sure you want to permanently delete this list?\nThis cannot be undone.": "האם אתה בטוח שברצונך למחוק רשימה זו לצמיתות?\nלא ניתן לשחזר פעולה זו.",
    "Are you sure you want to permanently delete all lists in trash?\nThis cannot be undone.": "האם אתה בטוח שברצונך למחוק את כל הרשימות בסל האשפה לצמיתות?\nלא ניתן לשחזר פעולה זו.",
    "Deleted {} lists permanently.": "נמחקו {} רשימות לצמיתות.",

    # --- Add to project ---
    "Add to project...": "הוסף לפרויקט...",
    "No project": "ללא פרויקט",
    "Add new...": "הוסף חדש...",
    "Add to New Project": "הוסף לפרויקט חדש",
    "Create a new project and move this list to it.": "צור פרויקט חדש והעבר אליו את הרשימה.",
    "Create & Add": "צור והוסף",
    "List moved to project": "הרשימה הועברה לפרויקט",
    "List removed from project": "הרשימה הוסרה מהפרויקט",
    "List added to project": "הרשימה נוספה לפרויקט",
    "Feature not available": "תכונה לא זמינה",
    "Select project": "בחר פרויקט",
    "Or create new project:": "או צור פרויקט חדש:",
    "New project name": "שם פרויקט חדש",
    "Move": "העבר",

    # --- Item exists dialog ---
    "Already in list": "כבר ברשימה",

    # --- Search source ---
    "from search: {}": "מחיפוש: {}",
    "from browse": "מעיון",
    "Added to list.": "נוסף לרשימה.",
    "Items are already in this list.": "הפריטים כבר נמצאים ברשימה זו.",
    "Need at least two lists to merge.": "נדרשות לפחות שתי רשימות למיזוג.",
    "Select list:": "בחר רשימה:",
    "Add a note...": "הוסף הערה...",

    # --- Edit Mode ---
    "Edit": "עריכה",
    "Edit Mode": "מצב עריכה",
    "Make corrections directly in the text": "בצע תיקונים ישירות בטקסט",
    "Exit Edit": "צא מעריכה",
    "Save Correction": "שמור תיקון",
    "No changes were made to the text.": "לא בוצעו שינויים בטקסט.",
    "Correction Notes": "הערות לתיקון",

    # --- Discoveries ---
    "by": "מאת",

    # --- Corrections ---
    "Corrections": "תיקונים",
    "View Corrections": "צפה בתיקונים",
    "View Corrections...": "צפה בתיקונים...",
    "Submit Correction...": "הגש תיקון...",

    # --- Comments ---
    "Comment": "תגובה",
    "View Comments...": "צפה בתגובות...",
    "You can view document comments via View Comments button": "ניתן לצפות בתגובות למסמכים דרך כפתור 'צפייה בתגובות'",
    "Please login to add a comment.": "אנא התחבר כדי להוסיף תגובה.",

    # --- Community General ---
    "Please login to submit a correction.": "אנא התחבר כדי להגיש תיקון.",
    "Logged Out": "התנתקת",
    "You have been logged out.": "התנתקת מהמערכת.",
    "View community corrections for this document": "צפה בתיקוני הקהילה למסמך זה",
    "View comments on this document": "צפה בתגובות על מסמך זה",
    "View Document": "צפה במסמך",
    "Check for updates": "בדוק עדכונים",
    "Correction not found": "התיקון לא נמצא",
    "Failed to load correction": "טעינת התיקון נכשלה",
    # Discovery types
    "Discovery": "תגלית",
    "Question": "שאלה",
    "Note": "הערה",
    # Edit mode
    "Save": "שמור",
    "Submit": "שלח",
    "Save & Submit": "שמור ושלח",
    "Save as draft for later editing": "שמור כטיוטה לעריכה מאוחרת",
    "Submit correction for review": "שלח תיקון לבדיקה",
    "Draft Saved": "הטיוטה נשמרה",
    "Your correction has been saved as a draft. You can continue editing later.": "התיקון שלך נשמר כטיוטה. תוכל להמשיך לערוך מאוחר יותר.",
    # Dialog icons
    "View in Result Dialog": "צפה בתיבת תוצאות",
    "Browse Document": "עיון במסמך",
    # Version selector
    "Version:": "גרסה:",
    "Edited": "מתוקן",
    "User Edit": "עריכת משתמש",
    # Discovery dialog - document selection
    "Document Reference (optional)": "הפניה למסמך (אופציונלי)",
    "Shelfmark:": "מספר מדף:",
    "View": "צפה",
    "Browse": "עיון",
    # Comments panel
    "My Comments": "ההערות שלי",
    # Discovery manuscripts
    "Manuscripts": "כתבי יד",

    # ==================== Login/Register ====================
    "Login to Corrections System": "התחברות למערכת התיקונים",
    "Login to submit corrections and comments": "התחבר כדי לשלוח תיקונים והערות",
    "Email:": "אימייל:",
    "Password:": "סיסמה:",
    "Register": "הרשמה",
    "Login": "התחבר",
    "Please enter email and password": "אנא הזינו אימייל וסיסמה",
    "Logging in...": "מתחבר...",
    "Login Failed": "ההתחברות נכשלה",
    "Remember me": "זכור אותי",
    "Save login credentials for next time": "שמור את פרטי ההתחברות לפעם הבאה",
    "Forgot password?": "שכחת סיסמה?",
    "Forgot Password": "שכחתי סיסמה",
    "Enter your email address:": "הזינו את כתובת האימייל:",
    "Email Sent": "האימייל נשלח",
    "A password reset link has been sent to your email.\n\nIf you signed up with Google, this will let you set a password for desktop login.": "קישור לאיפוס סיסמה נשלח לאימייל שלך.\n\nאם נרשמת דרך Google, זה יאפשר לך להגדיר סיסמה לכניסה מהתוכנה.",
    "Failed to send reset email": "שליחת האימייל לאיפוס נכשלה",
    "Create Account": "יצירת חשבון",
    "Create a new account to contribute corrections": "צור חשבון חדש כדי לתרום תיקונים",
    "Email*:": "אימייל*:",
    "Username*:": "שם משתמש*:",
    "Choose a username": "בחר שם משתמש",
    "Password*:": "סיסמה*:",
    "Confirm Password*:": "אימות סיסמה*:",
    "Full Name:": "שם מלא:",
    "Affiliation:": "שיוך מוסדי:",
    "University, institute, etc.": "אוניברסיטה, מכון וכיוצא בזה'",
    "Password: 8+ characters, uppercase letter, number": "סיסמה: 8+ תווים, אות גדולה, מספר",
    "Please fill all required fields": "אנא מלא את כל השדות הנדרשים",
    "Passwords do not match": "הסיסמאות אינן תואמות",
    "Registering...": "נרשם...",
    "Account created! You can now login.": "החשבון נוצר! כעת ניתן להתחבר.",
    "Registration Failed": "ההרשמה נכשלה",
    "Logout": "התנתקות",
    "Not logged in": "לא מחובר",
    "Login with Google": "התחבר עם Google",
    "Sign up with Google": "הרשם עם Google",
    "For desktop app login, set a password in your profile after signing up.": "לכניסה מתוכנת המחשב, הגדר סיסמה בפרופיל לאחר ההרשמה.",
    # Web sign-up with email confirmation: the Register answer, and the two sign-in errors people hit.
    'Check your inbox at {email} (and the spam folder). A new account gets a confirmation link: open it, then sign in here. If this address already has an account, sign in, or use "Forgot password?".': 'בדוק את תיבת הדואר של {email} (וגם את תיקיית הספאם). לחשבון חדש נשלח קישור אישור: פתח אותו ואז התחבר כאן. אם כבר יש חשבון בכתובת הזו, התחבר, או השתמש ב"שכחת סיסמה?".',
    "Your email address is not confirmed yet. Open the confirmation link we sent you (check the spam folder too), then sign in.": "כתובת האימייל שלך עדיין לא אושרה. פתח את קישור האישור ששלחנו אליך (בדוק גם בתיקיית הספאם) ואז התחבר.",
    'Wrong email or password. If you signed up with Google, use "Login with Google". To set a new password, use "Forgot password?".': 'אימייל או סיסמה שגויים. אם נרשמת דרך Google, השתמש ב"התחבר עם Google". להגדרת סיסמה חדשה, השתמש ב"שכחת סיסמה?".',
    # Sign-in dead ends: resend the confirmation mail.
    "Resend confirmation email": "שלח שוב דוא\"ל אישור",
    "If that address is registered, a new confirmation email is on its way.": "אם הכתובת הזו רשומה, דוא\"ל אישור חדש בדרך אליה.",
    "Please wait a minute before sending another.": "נא להמתין דקה לפני שליחה נוספת.",

    # ==================== Password Reset (web recovery-link landing) ====================
    "Set a new password": "הגדר סיסמה חדשה",
    "Set Password": "הגדר סיסמה",
    "This password reset link has expired or was already used.": "קישור איפוס הסיסמה הזה פג תוקף או שכבר נעשה בו שימוש.",
    "Send reset link": "שלח קישור איפוס",
    "Please enter your email address": "אנא הזינו את כתובת האימייל",
    "If an account exists for that email, a password reset link has been sent.": "אם קיים חשבון עבור כתובת אימייל זו, נשלח אליו קישור לאיפוס סיסמה.",

    # ==================== Submit Correction ====================
    "Submit Correction": "שלח תיקון",
    "Submit a Transcription Correction": "שלח תיקון תמלול",
    "Original Text:": "טקסט מקורי:",
    "Corrected Text:": "טקסט מתוקן:",
    "Text Correction": "תיקון טקסט",
    "Text Addition": "הוספת טקסט",
    "Text Deletion": "מחיקת טקסט",
    "Reading Suggestion": "הצעת קריאה",
    "Paleographic Note": "הערה פליאוגרפית",
    "Uncertain Reading": "קריאה לא ודאית",
    "Confidence:": "רמת ביטחון:",
    "Source/Reference (optional):": "מקור/הפניה (אופציונלי):",
    "Academic source, manuscript comparison, etc.": "מקור אקדמי, השוואת כתבי יד וכו'",
    "Notes (optional):": "הערות (אופציונלי):",
    "Explain the reasoning for this correction...": "הסבר את הסיבה לתיקון זה...",
    "Save as Draft": "שמור כטיוטה",
    "Submit for Review": "שלח לבדיקה",
    "Your correction has been saved as a draft. You can submit it later.": "התיקון שלך נשמר כטיוטה. תוכל לשלוח אותו מאוחר יותר.",
    "Submitted": "נשלח",
    "Your correction has been submitted for review. Thank you!": "התיקון שלך נשלח לבדיקה. תודה!",
    "Please enter the corrected text": "אנא הזינו את הטקסט המתוקן",
    "The corrected text must be different from the original": "הטקסט המתוקן חייב להיות שונה מהמקור",

    # ==================== Document Corrections ====================
    "Document Corrections": "תיקוני מסמך",
    "Corrections for {}": "תיקונים עבור {}",
    "Status": "סטטוס",
    "Corrected": "מתוקן",
    "Score": "ניקוד",
    "Refresh": "רענן",
    "Correction Details": "פרטי תיקון",
    "No correction data": "אין נתוני תיקון",
    "Correction": "תיקון",
    "Corrected:": "מתוקן:",
    "Source:": "מקור:",
    "Also found in:": "נמצא גם ב:",

    # ==================== Voting ====================
    "Community Rating": "דירוג קהילה",
    "Upvote": "הצבע בעד",
    "Downvote": "הצבע נגד",
    "Login Required": "נדרשת התחברות",
    "Please login to vote": "אנא התחבר כדי להצביע",

    # ==================== My Corrections ====================
    "Draft": "טיוטה",
    "Pending": "ממתין",
    "Approved": "אושר",
    "Rejected": "נדחה",
    "Document": "מסמך",
    "Search:": "חיפוש:",

    # ==================== Discoveries ====================
    "Discoveries": "תגליות",
    "Anonymous": "אנונימי",
    "Please login to share a discovery.": "אנא התחבר כדי לשתף תגלית.",
    "Title:": "כותרת:",
    "Share": "שתף",
    "Please fill in title and description": "אנא מלא כותרת ותיאור",

    # ==================== Comments ====================
    "General Comment": "הערה כללית",
    "Scholarly Note": "הערה מדעית",
    "Suggestion": "הצעה",
    "Issue Report": "דיווח על בעיה",
    "Write your comment here...": "כתוב את הערתך כאן...",
    "Please enter a comment": "אנא הזינו הערה",
    "Comment submitted successfully": "ההערה נשלחה בהצלחה",
    "Document Comments": "הערות למסמך",
    "No comments yet": "אין הערות עדיין",
    "Private": "פרטי",

    # ==================== Edit Transcription ====================
    "Edit Transcription": "עריכת העתקה",
    "Original Text": "טקסט מקורי",
    "Copy to Editor": "העתק לעורך",
    "Your Correction": "התיקון שלך",
    "Ready to edit": "מוכן לעריכה",
    "Notes (explain your correction)": "הערות (הסבר את התיקון שלך)",
    "Explain what you changed and why...": "הסבר מה שינית ומדוע...",
    "Reset to Original": "אפס למקור",
    "Save Draft": "שמור טיוטה",
    "Unsaved changes": "שינויים לא שמורים",
    "No changes": "אין שינויים",
    "Are you sure you want to reset to the original text?": "האם אתה בטוח שברצונך לאפס לטקסט המקורי?",
    "Your draft has been saved locally": "הטיוטה שלך נשמרה מקומית",
    "No Changes": "אין שינויים",
    "No changes to submit": "אין שינויים לשליחה",

    # ==================== Community Hub ====================
    "Comments": "הערות",
    "Reputation": "מוניטין",
    "View Comments": "צפה בהערות",
    "✏️ Edit": "✏️ עריכה",
    "✏️ Editing...": "✏️ עורך...",
    "✓ Saved": "✓ נשמר",
    "No Document": "אין מסמך",
    "Please load a document first.": "אנא טען מסמך קודם.",

    # Additional community UI translations
    "💬 Comment": "💬 הערה",
    "Please provide a brief explanation for your correction (optional):": "אנא ספק הסבר קצר לתיקון שלך (אופציונלי):",
    "Please login to edit.": "אנא התחבר כדי לערוך.",
    "Please login to make corrections.": "אנא התחבר כדי לבצע תיקונים.",
    "Enable edit mode to make corrections": "הפעל מצב עריכה כדי לבצע תיקונים",
    "Failed to save correction": "שמירת התיקון נכשלה",
    "Failed to submit correction": "שליחת התיקון נכשלה",
    "Correction Submitted": "התיקון נשלח",
    "Your correction has been submitted for review. Thank you for your contribution!": "התיקון שלך נשלח לבדיקה. תודה על תרומתך!",
    "Default": "ברירת מחדל",
    "Modified": "השתנה",
    "❌ Exit Edit": "❌ יציאה מעריכה",

    # ==================== Fragment Joins (צירופים) ====================
    "Fragment Joins": "צירופי קטעים",
    "Connected Fragments for {}": "קטעים מצורפים ל-{}",
    "No joins found": "לא נמצאו צירופים",
    "No joins found (offline)": "לא נמצאו צירופים (לא מקוון)",
    "{} fragments in cluster, {} joins": "{} קטעים בקבוצה, {} צירופים",
    "Connected Fragments": "קטעים מצורפים",
    "Navigate to Selected": "נווט לנבחר",
    "Join Details": "פרטי צירוף",
    "Fragment A": "קטע א",
    "Fragment B": "קטע ב",
    "Relationship": "קשר",
    "Source": "מקור",
    "Created By": "נוצר על ידי",
    "Create New Join": "צור צירוף חדש",
    "Fragment A:": "קטע א:",
    "Fragment B:": "קטע ב:",
    "Start typing shelfmark...": "התחל להקליד מספר מדף...",
    "Pick from personal list": "בחר מרשימה אישית",
    "Relationship:": "קשר:",
    "Not sure / Related": "לא בטוח / קשור",
    "Physical join": "צירוף פיזי",
    "Same composition": "אותו חיבור",
    "Optional notes about this join": "הערות אופציונליות על צירוף זה",
    "Create Join": "צור צירוף",
    "Login to create joins": "התחבר כדי ליצור צירופים",
    "Delete Selected Join": "מחק צירוף נבחר",
    "Delete selected join (admin only)": "מחק צירוף נבחר (מנהלים בלבד)",
    "Confirm Delete": "אישור מחיקה",
    "Are you sure you want to delete this join?": "האם אתה בטוח שברצונך למחוק צירוף זה?",
    "Join created successfully": "הצירוף נוצר בהצלחה",
    "Join deleted": "הצירוף נמחק",
    "Saved Offline": "נשמר באופן לא מקוון",
    "Join saved locally. Will sync when connection is restored.": "הצירוף נשמר מקומית. יסתנכרן כשהחיבור יחזור.",
    "Deleted Locally": "נמחק מקומית",
    "Join deleted locally. Will sync when connection is restored.": "הצירוף נמחק מקומית. יסתנכרן כשהחיבור יחזור.",
    "Failed to create join: {}": "יצירת הצירוף נכשלה: {}",
    "Failed to delete: {}": "המחיקה נכשלה: {}",
    "Please enter both fragment shelfmarks": "אנא הזינו את מספרי המדף של שני הקטעים",
    "Cannot join a fragment to itself": "לא ניתן לצרף קטע לעצמו",
    "View joined fragments": "צפה בקטעים מצורפים",
    "{} connected fragments": "{} קטעים מצורפים",
    "No joined fragments": "אין קטעים מצורפים",
    "current": "נוכחי",
    "Unknown": "לא ידוע",
    "Pick from List": "בחר מרשימה",
    "Joins": "צירופים",
    "My Joins": "הצירופים שלי",
    "Failed to load joins. Server may be unavailable.": "טעינת הצירופים נכשלה. ייתכן שהשרת אינו זמין.",
    "Author": "מחבר",
    "Type:": "סוג:",
    "Open": "פתח",
    "Open {name}": "פתח את {name}",
    "No joins yet": "אין צירופים עדיין",
    "List:": "רשימה:",
    "-- Select list --": "-- בחר רשימה --",
    "Select": "בחר",
    "Cancel": "ביטול",
    "Navigate": "נווט",
    "To view {}, search for it in the Browse tab": "כדי לצפות ב-{}, חפש אותו בלשונית עיון",
    "Server unavailable": "השרת אינו זמין",

    # --- Web Specific Translations ---
    "Search...": "חיפוש...",
    "Results": "תוצאות",
    "No results found": "לא נמצאו תוצאות",
    "Back": "חזרה",
    "Page": "דף",
    "Settings": "הגדרות",
    "Options": "אפשרויות",
    "Hebrew": "עברית",
    "English": "אנגלית",
    "Create": "צור",
    "Show": "הצג",
    "recommended": "מומלץ",
    "results": "תוצאות",
    "Community": "קהילה",
    "Dashboard": "לוח בקרה",
    "Home": "בית",
    "About the Genizah": "על הגניזה",
    # The About page's heading and opening sentence, as web/pages/about.py shows them; also its
    # plain block and meta description (web/site_head.py::INFO_PAGES).
    "The Cairo Genizah": "הגניזה הקהירית",
    "When they opened the attic of the Ben Ezra Synagogue in Cairo, they found the largest archive of medieval Jewish life ever discovered — over 350,000 pages spanning a thousand years.":
        "כשפתחו את עליית הגג של בית הכנסת בן עזרא בקהיר, מצאו שם את הארכיון הגדול ביותר של ימי הביניים היהודיים — למעלה מ-350,000 דפים שמספרים על אלף שנים של חיים.",
    "Help": "עזרה",
    "Lab Settings": "הגדרות מעבדה",
    "Help Center": "מרכז עזרה",
    # The Help page's meta description and plain block (web/site_head.py::INFO_PAGES).
    "User guide for Dicta Genizah Search: full-text search, Advanced (Responsa-style) syntax, catalog browsing, manuscript viewer, fragment puzzle, and research tools.":
        "מדריך למשתמש באתר הגניזה של דיקטה: חיפוש בטקסט מלא, תחביר מתקדם (בסגנון פרויקט השו\"ת), עיון בקטלוג, מציג כתבי היד, פאזל הקטעים וכלי מחקר.",
    "Genizah Search": "חיפוש גניזה",
    "Cairo Genizah Search Engine": "מנוע חיפוש לגניזת קהיר",
    "Welcome to Dicta Genizah Search": "ברוכים הבאים לאתר הגניזה של דיקטה",
    "Dicta Genizah Search: Full-Text Manuscript Search": "אתר הגניזה של דיקטה: חיפוש בגניזה הקהירית",
    "Advanced research tools for Cairo Genizah manuscripts": "כלי מחקר מתקדמים לכתבי יד מגניזת קהיר",
    "Search MiDRASH transcriptions across 255,000+ manuscripts: text, variants, parallels, joins, and images": "חיפוש בתעתוקי MiDRASH של למעלה מ-255,000 כתבי יד: טקסט, וריאנטים, מקבילות, צירופים ותמונות",
    "What is the Cairo Genizah?": "מהי גניזת קהיר?",
    "Over 350,000 medieval manuscript fragments from a Cairo synagogue attic, now searchable for the first time": "למעלה מ-350,000 קטעי כתבי יד מימי הביניים מעליית גג של בית כנסת בקהיר, זמינים לחיפוש לראשונה",
    "What can I do here?": "מה אפשר לעשות כאן?",
    "Search MiDRASH transcriptions of ~255,000 Genizah manuscripts with variants, find textual parallels, locate joins, browse images alongside text, and share discoveries with the research community.": "חיפוש בתעתוקי MiDRASH של כ-255,000 קטעי גניזה עם וריאנטים, מציאת מקבילות טקסטואליות, איתור צירופים, עיון בתמונות לצד טקסט ושיתוף תגליות עם קהילת המחקר.",
    "Free Text Search": "חיפוש טקסט חופשי",
    "Spelling Variants": "וריאנטים",
    "Parallel Detection": "מקבילות",
    "Advanced Search": "חיפוש מתקדם",
    "Images + Text": "תמונות וטקסט",
    "Downloadable App": "תוכנה להורדה",
    "Community Discoveries": "תגליות הקהילה",
    "Transcriptions: MiDRASH. Manuscript images: NLI, Cambridge, Oxford, and others. Scholarly descriptions, bibliography, and catalog data: NLI, FGP, PGP, Oxford, Cambridge, and others.": "תעתוקים: MiDRASH. תמונות כתבי יד: הספרייה הלאומית, קיימברידג', אוקספורד ועוד. תיאורים מדעיים, ביבליוגרפיה ונתוני קטלוג: הספרייה הלאומית, פרויקט פרידברג, PGP, אוקספורד, קיימברידג' ועוד.",
    "Researchers are already finding new joins and parallels. Share your own discoveries, suggest corrections, and contribute to the research community.": "חוקרים כבר מוצאים צירופים ומקבילות חדשות. שתפו את התגליות שלכם, הציעו תיקונים ותרמו לקהילת המחקר.",
    "Research Tools": "כלי מחקר",
    "Pages": "עמודים",
    "Volume": "כרך",
    "This manuscript has multiple volumes (IEs)": "לכתב יד זה מספר כרכים (IEs)",
    "Lists": "רשימות",
    "Latest Data": "נתונים עדכניים",
    "Chunk Analysis": "ניתוח קטעים",
    "Scoring": "ניקוד",
    "Transcriptions": "תעתיקים",
    "Start Search": "התחל חיפוש",
    "Recent Activity": "פעילות אחרונה",
    "No recent activity": "אין פעילות אחרונה",
    "System Status": "סטטוס מערכת",
    "Indexed Pages": "עמודים באינדקס",
    "Cached Metadata": "מטא-דאטא במטמון",
    "Rebuild Needed": "נדרשת בנייה מחדש",
    "Line/position search requires a rebuilt index. Please rebuild the index from Settings to use this feature.": "חיפוש לפי מיקום בשורה/טקסט דורש בניית אינדקס מחדש. אנא בנו מחדש את האינדקס מההגדרות כדי להשתמש בתכונה זו.",
    "Configure advanced search parameters": "הגדר פרמטרים מתקדמים לחיפוש",
    "Learn how to use the Genizah site": "למד כיצד להשתמש באתר הגניזה",

    # --- Transcription Disclaimer ---
    "The texts in this database were generated by automatic transcription and contain errors. Use the variant search modes to help find results despite mistakes.": "הטקסטים במאגר זה נוצרו באמצעות תמלול אוטומטי ומכילים שגיאות. השתמשו בחיפוש וריאנטים כדי למצוא תוצאות למרות השגיאות.",
    "Computer-read manuscripts; expect some reading errors!": "כתבי יד שנקראו על ידי מחשב; צפו לשגיאות קריאה!",
    "The texts were transcribed automatically by AI. Our smart search tools help find results despite mistakes.": "הטקסטים תועתקו אוטומטית על ידי בינה מלאכותית. כלי החיפוש החכמים שלנו עוזרים למצוא תוצאות למרות השגיאות.",
    "Learn more →": "← למידע נוסף",
    "Got it": "הבנתי",

    "Minimum match score": "ציון התאמה מזערי",
    "Additional pairs of letters or letter groups": "זוגות נוספים של אותיות או צירופי אותיות",
    "One pair per line, e.g. ק=א or כו=מ. The list starts with the pairs the website adds.": "זוג אחד בכל שורה, למשל ק=א או כו=מ. הרשימה מתחילה בזוגות שהאתר מוסיף.",
    "Custom Variants": "וריאנטים מותאמים אישית",
    "Variant Search Limits": "מגבלות חיפוש וריאנטים",
    "Short word length (letters)": "אורך מילה קצרה (באותיות)",
    "Words this length or shorter get only 1 character change": "מילים באורך זה או קצר יותר מקבלות שינוי תו אחד בלבד",
    "Max changes per word, at each level": "מספר השינויים המרבי למילה בכל רמה",
    "The same setting as the × box beside the variant levels in the search bar": "אותה הגדרה כמו תיבת ה-× שליד רמות הווריאנטים בשורת החיפוש",
    "Maximum character substitutions per word": "החלפות תווים מקסימליות למילה",
    "More results, but also more noise": "יותר תוצאות, אבל גם יותר רעש",
    "Save Variant Settings": "שמור הגדרות וריאנטים",
    "Variant settings saved": "הגדרות וריאנטים נשמרו",
    "Variant Pairs Level": "רמת זוגות וריאנטים",
    "Controls how many character substitution pairs to use. Higher values find more variants but are slower.": "קובע כמה זוגות החלפת תווים לשימוש. ערכים גבוהים יותר מוצאים יותר וריאנטים אך איטיים יותר.",
    "Based on frequency analysis of HTR confusions. Top pairs are most common substitutions.": "מבוסס על ניתוח תדירות של טעויות HTR. הזוגות העליונים הם ההחלפות הנפוצות ביותר.",
    "Top Variant Pairs (by frequency)": "זוגות וריאנטים מובילים (לפי תדירות)",
    "Pairs are sorted by frequency from HTR analysis. The slider above controls how many to use.": "הזוגות ממוינים לפי תדירות מניתוח HTR. הסליידר למעלה קובע כמה מהם לשימוש.",
    "Most common": "הנפוצים ביותר",
    "Similar tops": "חלקים עליונים דומים",
    "2↔1 merge": "מיזוג 2↔1",
    "Common Built-in Variant Pairs": "זוגות וריאנטים מובנים נפוצים",
    "Search Index": "אינדקס חיפוש",
    "Active": "פעיל",
    "Not loaded": "לא נטען",
    "Documents": "מסמכים",
    "Text Search": "חיפוש טקסט",
    "Search in manuscripts": "חיפוש בכתבי יד",
    # The home page's cards (web/pages/home.py): the text, and beside it the catalogue.
    "Words and phrases in the manuscripts' transcriptions": "מילים וביטויים בתעתיקי כתבי היד",
    "Catalogue Search": "חיפוש בקטלוג",
    "Titles and descriptions in the catalogue records": "כותרות ותיאורים ברשומות הקטלוג",
    "Manuscripts by domain, author or work": "כתבי יד לפי תחום, מחבר או יצירה",
    "More tools": "כלים נוספים",
    "Enter search terms and find matching manuscripts": "הזינו מילות חיפוש ומצאו כתבי יד תואמים",
    "Find Parallels": "מציאת מקבילות",
    "Find similar texts": "מצא טקסטים דומים",
    "Enter a long text and find parallel texts in the Genizah": "הזינו טקסט ארוך ומצאו טקסטים מקבילים בגניזה",
    "Paste your text to discover parallels": "הדבק טקסט כדי לגלות מקבילות",
    "Browse Manuscripts": "דפדוף בכתבי יד",
    "Browse by shelfmark": "דפדוף לפי מספר מדף",
    "Enter a shelfmark to browse the manuscript": "הזינו מספר מדף כדי לעיין בכתב היד",
    "Navigate through manuscript pages": "נווט בין דפי כתב היד",
    "Enter search terms": "הזינו מילות חיפוש",
    "Enter Hebrew text to search": "הזינו טקסט עברי לחיפוש",
    # The search box's lead in each mode, and its example (shared/search_mode_examples.py).
    "Type a term to search": "הקלידו מונח לחיפוש",
    # Search with an empty box / no tag chosen (web/pages/search.py::execute_search).
    "Type words to search": "הקלידו מילים לחיפוש",
    "Choose a tag to search": "בחרו תגית לחיפוש",
    "Type words with operators for an advanced search": "הקלידו מילים עם אופרטורים לחיפוש מתקדם",
    "Type a term to search the titles": "הקלידו מונח לחיפוש בכותרות",
    "Type a term to search the catalog data": "הקלידו מונח לחיפוש במידע הקטלוגי",
    "Type a string to search the shelfmarks": "הקלידו מחרוזת לחיפוש במספרי המדף",
    "For example: {query}": "לדוגמה: {query}",
    "Search manuscripts...": "חיפוש בכתבי יד...",
    # Replaces "Search manuscripts..." on the homepage hero box. Both the English and the Hebrew read as "search FOR a
    # manuscript", so readers typed shelfmarks into a full-text box. The old key
    # stays registered because tests/e2e/conftest.py still builds a stub page
    # with that placeholder. The box also opens a shelfmark or
    # sys_id (routing in web/home_query.py), so the placeholder names all three
    # inputs -- in few enough words to fit the box on a 360px phone (measured).
    "Text, shelfmark or system ID": "טקסט, מספר מדף או מספר מערכת",
    # The header's go-to box (web/main.py::render_header_center), on every page.
    "Search text or go to a shelfmark...": "חפשו טקסט או עברו למספר מדף...",
    "Search mode": "מצב חיפוש",
    "results found": "תוצאות נמצאו",
    "Advanced options": "אפשרויות מתקדמות",
    "Advanced Options": "אפשרויות מתקדמות",
    "Word gap": "מרווח מילים",
    "Gap description": "מספר המילים המותר בין מילות החיפוש (0 = רק מילים צמודות)",
    "Start search": "התחל חיפוש",
    "Search tips": "טיפים לחיפוש",
    "Try different search mode": "נסה מצב חיפוש אחר",
    "Check spelling": "בדוק את האיות",
    "Use fewer words": "השתמש בפחות מילים",
    "Text copied": "הטקסט הועתק",
    "Copy text": "העתק טקסט",
    "Search functionality is currently unavailable": "פונקציית החיפוש אינה זמינה כרגע",
    "Mode": "מצב",
    "Enable Lab Mode algorithms": "הפעל אלגוריתמים של מצב מעבדה",
    "Searches more candidates for comprehensive results": "מחפש יותר מועמדים לתוצאות מקיפות",
    "Export Word": "יצא Word",
    "Export Info (Word)": "ייצוא המידע (Word)",
    "Export the text (Word)": "ייצוא הטקסט (Word)",
    "Print / Save as PDF": "הדפסה / שמירה כ-PDF",
    "Show facing pages": "הצג שני עמודים זה לצד זה",
    "Print this page": "הדפסת הדף הנוכחי",
    # the print menu by the text
    "Print this page image and text": "הדפסת תמונה וטקסט של הדף הנוכחי",
    "Print this page image": "הדפסת תמונת הדף הנוכחי",
    "Print this page text": "הדפסת טקסט הדף הנוכחי",
    "Copy shelfmark": "העתק מספר מדף",
    # The "How to cite" chip that replaced the citation footer.
    # The citations themselves are assembled bilingually in
    # shared/transcription_credits.py, which shared/ code cannot get from tr().
    "How to cite": "כיצד לצטט",
    "Print all manuscript pages": "הדפסת כל דפי כתב היד",
    # The one-page entries' tooltip while they are off (web/pages/browse.py).
    "Leave Full Manuscript View or finish editing to print one page":
        "כדי להדפיס דף אחד יש לצאת מתצוגת כתב יד מלא או לסיים את העריכה",
    "Export Excel": "יצא Excel",
    "Export JSON": "יצוא ל-JSON",
    "Download JSON": "הורד JSON",
    "Advanced Filters": "סינונים מתקדמים",
    "Search only in...": "חפש רק ב...",
    # /search box input: a shelfmark typed into the box runs in Shelfmark
    # mode and says so; a Latin query that spells Hebrew on the Hebrew keyboard layout
    # is offered under "0 Results" (shared/search_box_input.py, shared/keyboard_layout.py).
    "Searched as a shelfmark.": "החיפוש נערך כמספר מדף.",
    "Search as text instead": "חפשו כטקסט במקום זאת",
    "Did you mean {query}?": "האם התכוונתם ל{query}?",
    "Include": "כלול",
    "Search only in selected": "חפש רק בנבחרים",
    "Exclude selected": "החרג נבחרים",
    "All words": "כל המילים",
    "Any word": "כל מילה",
    "Not these words": "ללא מילים אלה",
    "Add term": "הוסף מונח",
    "Boolean Operators": "אופרטורים בוליאניים",
    "Shortcuts": "קיצורי דרך",
    "Engine not ready.": "המנוע אינו מוכן.",
    "Ready to search.": "מוכן לחיפוש.",
    # Before a search (web/pages/search_empty_state.py::render_idle_state):
    "Type words or a phrase to search the transcriptions": "הזינו מילים או ביטוי לחיפוש בתעתיקים",
    "Or try an example search ({mode}):": "או נסו חיפוש לדוגמה ({mode}):",
    "More ways to start:": "עוד דרכים להתחיל:",
    # After a search that found nothing (web/pages/search_empty_state.py, GS-104):
    "No results for {query} in {mode}.": "אין תוצאות עבור {query} במצב {mode}.",
    "Search again in:": "חיפוש חוזר במצב:",
    "Search as a passage in Parallels Search": "חפשו כקטע בחיפוש מקבילות",
    "The filters hide all {count} results.": "המסננים מסתירים את כל {count} התוצאות.",
    # Links to MiDRASH's Hebrew Manuscripts Search (web/components/midrash_link.py):
    "full manuscripts from Paris, the Vatican and Oxford": "כתבי יד שלמים מפריז, מהוותיקן ומאוקספורד",
    "Search these words in {manuscripts}": "חפשו את המילים האלה ב{manuscripts}",
    "Search {manuscripts}": "חפשו ב{manuscripts}",
    "Find parallels in {manuscripts}": "חפשו מקבילות ב{manuscripts}",
    "on MiDRASH's site": "באתר MiDRASH",
    "On MiDRASH's site": "באתר MiDRASH",
    "opens MiDRASH's site in a new tab": "נפתח באתר MiDRASH בלשונית חדשה",
    "Hide the links to MiDRASH's site": "הסתרת הקישורים לאתר MiDRASH",
    "The links to MiDRASH's site are hidden. You can show them again in Settings.":
        "הקישורים לאתר MiDRASH הוסתרו. אפשר להציג אותם שוב בהגדרות.",
    "Show the links to MiDRASH's search of full manuscripts": "הצגת הקישורים לחיפוש כתבי היד השלמים של MiDRASH",
    "Small notes on the home page, under the search box and under Parallels Search's text box, leading to MiDRASH's own site":
        "הערות קטנות בדף הבית, מתחת לתיבת החיפוש ומתחת לתיבת הטקסט של חיפוש מקבילות, המובילות לאתר של MiDRASH",
    "Select a result to view": "בחר תוצאה לצפייה",
    "Showing first 200 results. Refine search.": "מציג 200 תוצאות ראשונות. דייק את החיפוש.",
    "Browse the shelfmark": "עיון במספר המדף",
    "Done. Found {} results.": "סיים. נמצאו {} תוצאות.",

    # Collapsible Search Panel
    "Expand search options": "הרחב אפשרויות חיפוש",
    # On-screen Hebrew keyboard (web/hebrew_keyboard.py)
    "Hebrew keyboard": "מקלדת עברית",
    "Final form of {}": "{} סופית",
    "Space": "רווח",
    "Wildcard: any letters": "תו כללי: אותיות כלשהן",
    "Apostrophe (geresh)": "גרש",
    "Quotation mark (abbreviation)": "מירכאות (ראשי תיבות)",
    "Collapse search panel": "כווץ את חלונית החיפוש",
    "Enter search query": "הזינו שאילתת חיפוש",
    "New": "חדש",
    "New Search": "חיפוש חדש",
    "Clear and start a new search": "נקה והתחל חיפוש חדש",
    "Search reset": "החיפוש אופס",
    "Enter a search query": "הזינו שאילתת חיפוש",
    "Filter by lists": "סינון לפי רשימות",
    "All results": "כל התוצאות",
    "Favorites only": "מועדפים בלבד",
    "Full text not available": "טקסט מלא לא זמין",
    "Quick View": "מבט מהיר",
    "Match Context": "הקשר התאמה",
    "View in Browse": "עיון בכתב יד",
    "Copy Text": "העתק טקסט",
    "Text copied to clipboard": "הטקסט הועתק ללוח",
    "No text to copy": "אין טקסט להעתקה",
    "Copy failed. Select the text and copy it manually.": "ההעתקה נכשלה. סמן את הטקסט והעתק אותו ידנית.",
    "Could not confirm the copy.": "לא ניתן היה לאשר את ההעתקה.",
    "Add Selected to List": "הוסף נבחרים לרשימה",
    "Copy Selected Text": "העתק טקסט נבחר",
    "No results selected": "לא נבחרו תוצאות",
    "No valid selections": "אין בחירות תקפות",
    "items selected": "פריטים נבחרו",
    "items added to list": "פריטים נוספו לרשימה",
    "results copied to clipboard": "תוצאות הועתקו ללוח",
    "Enter text to search for parallels": "הזינו טקסט לחיפוש מקבילות",
    "Source text": "טקסט מקור",
    "Filter text": "טקסט סינון",
    "Optional: exclude matches from this text": "אופציונלי: סנן התאמות מטקסט זה",
    "Chunk size": "גודל מקטע",
    "Match": "התאמה",
    "Manuscript text": "טקסט כתב היד",
    "Your text": "הטקסט שלך",
    "Discover parallel texts in the Genizah corpus": "גלה טקסטים מקבילים בגניזה",
    "Words": "מילים",
    "Characters": "תווים",
    "Paste your Hebrew text here (minimum 10 words)...": "הדבק טקסט עברי כאן (מינימום 10 מילים)...",
    "Filter text (exclude known sources)": "טקסט סינון (הסרת מקורות ידועים)",
    "Matches containing text from this field will be filtered out": "התאמות המכילות טקסט משדה זה יסוננו",
    "Paste text to exclude from results...": "הדבק טקסט להסרה מהתוצאות...",
    "Words per search chunk": "מילים לכל קטע חיפוש",
    "Skip common phrases": "דלג על ביטויים נפוצים",
    "Overlap": "חפיפה",
    "Maximum (step=1)": "מקסימלית (צעד=1)",
    "Medium (step=2)": "בינונית (צעד=2)",
    "Minimal (step=4)": "מינימלית (צעד=4)",
    "Searching for parallels...": "מחפש מקבילות...",
    "Cancelling...": "מבטל...",
    "Stop": "עצור",
    "and show partial results": "והצג תוצאות חלקיות",
    "This may take a while...": "פעולה זו עשויה לקחת זמן...",
    "This may take a while for long texts...": "פעולה זו עשויה לקחת זמן לטקסטים ארוכים...",
    "Choose known sources to exclude from results (e.g., Bible verses, Mishnah). Matches found in these sources will be moved to a separate list.": "בחר מקורות ידועים לסנן מהתוצאות (כגון תנ״ך, משנה, תלמוד). התאמות שנמצאו במקורות אלה יועברו לרשימה נפרדת.",
    "Initializing search...": "מאתחל חיפוש...",
    "Search cancelled": "החיפוש בוטל",
    "No parallels found": "לא נמצאו מקבילות",
    "Try adjusting your search parameters": "נסה לשנות את הגדרות החיפוש",
    "parallels found": "מקבילות נמצאו",
    "in": "ב",
    "All results filtered": "כל התוצאות סוננו",
    "in filtered sources": "במקורות המסוננים",
    "of": "מתוך",
    "filtered manuscripts": "כתבי יד מסוננים",
    "Load more": "טען עוד",
    "partial results": "תוצאות חלקיות",
    "partial": "חלקי",
    "Partial results (search cancelled)": "תוצאות חלקיות (החיפוש בוטל)",
    "Partial results (search stopped)": "תוצאות חלקיות (החיפוש נעצר)",
    "Showing partial results": "מציג תוצאות חלקיות",
    "Stops the search and shows partial results": "עוצר את החיפוש ומציג תוצאות חלקיות",
    "Search cancelled - no results yet": "החיפוש בוטל - אין תוצאות עדיין",
    "Top score": "ציון גבוה ביותר",
    "Sort by score": "מיון לפי ציון",
    "Sort by shelfmark": "מיון לפי מספר מדף",
    "Sort by matches": "מיון לפי מספר התאמות",
    "Min score": "ציון מינימלי",
    "matches": "התאמות",
    "and": "ו",
    "more matches": "התאמות נוספות",
    "View manuscript": "צפה בכתב היד",
    "No context available": "אין הקשר זמין",
    "Please ensure the search index is loaded": "אנא ודא שאינדקס החיפוש נטען",
    "Showing first 100 of": "מציג 100 ראשונות מתוך",
    "Export coming soon": "ייצוא בקרוב",
    "Enter shelfmark": "הזינו מספר מדף",
    "Enter shelfmark or NLI system ID": "הזינו מספר מדף או מספר מערכת של הספרייה הלאומית",
    "Go to shelfmark": "מעבר למספר מדף",
    "Print": "הדפסה",
    "e.g. T-S 8J6.1": "לדוגמה: T-S 8J6.1",
    "First page": "עמוד ראשון",
    "Last page": "עמוד אחרון",
    "Jump to page": "קפוץ לעמוד",
    "Show image": "הצג תמונה",
    "Hide image": "הסתר תמונה",
    "Open in Ktiv": "פתח בכתיב",
    "Open in NLI KTIV": "פתח בכתיב NLI",
    "Open in Cambridge Digital Library": "פתח בספריה הדיגיטלית של קיימברידג'",
    "Open in Bodleian Libraries": "פתח בספריות הבודליאנה",
    "Bodleian": "הבודליאנה",
    "Whole volume": "הכרך השלם",
    "Bodleian part": "החלק בקטלוג הבודליאנה",
    "Katz Center": "מרכז כ״ץ",
    "View Katz Center images": "הצג תמונות ממרכז כ״ץ",
    "Viewing Katz Center images": "מוצגות תמונות ממרכז כ״ץ",
    "Open in Penn Libraries": "פתח בספריות אוניברסיטת פנסילבניה",
    "Katz Center image unavailable": "התמונה ממרכז כ״ץ אינה זמינה",
    "Oxford image unavailable — showing the NLI image instead": "תמונת אוקספורד אינה זמינה — מוצגת במקומה התמונה מהספרייה הלאומית",
    "Oxford image unavailable — the Bodleian site shows it only in a web browser": "תמונת אוקספורד אינה זמינה — אתר הבודליאנה מציג אותה רק בדפדפן",
    "Oxford image unavailable, and the National Library copy could not be loaded": "תמונת אוקספורד אינה זמינה, וגם העותק שבספרייה הלאומית לא נטען",
    "External link": "קישור חיצוני",
    "Material Type": "סוג חומר",
    "Parchment": "קלף",
    "Folios": "דפים",
    "Bifolios": "ביפוליו",
    "Size": "גודל",
    "View in Library Catalog": "צפה בקטלוג הספרייה",
    "pages": "עמודים",
    "Examples": "דוגמאות",
    "Folio": "דף",
    "Previous manuscript": "כתב היד הקודם",
    "Next manuscript": "כתב היד הבא",
    "Show Full Manuscript": "הצג כתב יד מלא",
    "Hide Full Manuscript": "הסתר כתב יד מלא",
    "Search for Parallels": "חפש מקבילות",
    "Full Manuscript View": "תצוגת כתב יד מלא",
    "Back to Page View": "חזרה לתצוגת עמוד",
    "Back to the Reading Desk ({n})": "חזרה לשולחן העיון ({n})",
    "No more manuscripts": "אין עוד כתבי יד",
    "At first manuscript": "בכתב היד הראשון",
    "Could not load full manuscript": "לא ניתן לטעון את כתב היד המלא",
    "Manuscript Image": "תמונת כתב היד",
    "Toggle Image": "הצג/הסתר תמונה",
    "Show Metadata": "הצג מטא-דאטא",
    "Hide Metadata": "הסתר מטא-דאטא",
    "Zoom": "זום",
    "Zoom in": "הגדל",
    "Zoom out": "הקטן",
    "Zoom level": "רמת זום",
    "Reset zoom": "אפס זום",
    "Fit to width": "התאם לרוחב",
    "Fit to height": "התאם לגובה",
    "Fullscreen": "מסך מלא",
    "Exit fullscreen": "צא ממסך מלא",
    "Image not available": "תמונה לא זמינה",
    # the image viewer when the library's server does not answer (manuscript_viewer.js)
    "The library's image server is not answering.": "שרת התמונות של הספרייה אינו עונה.",
    "Trying again within a minute.": "ננסה שוב בתוך דקה.",
    "Try again now": "ניסיון חוזר עכשיו",
    "Full Text": "טקסט מלא",
    "Metadata": "מטא-דאטא",
    "The information could not be loaded. Try again.": "לא הצלחנו לטעון את המידע. נסו שוב.",
    "Library": "ספרייה",
    "Library:": "ספרייה:",
    "Cross-page match": "התאמה חוצת עמודים",
    "Showing match context only": "מציג הקשר התאמה בלבד",
    "Click \"Browse the shelfmark\" to view the complete page with navigation": "לחץ על \"עיון במספר המדף\" לצפייה בעמוד המלא עם ניווט",
    "View Complete Page": "צפה בעמוד המלא",
    "Manuscript Match": "התאמה בכתב יד",
    "View Result": "צפה בתוצאה",
    "Add to Favorites": "הוסף למועדפים",
    "How does it work?": "איך זה עובד?",
    "found": "נמצאו",
    "Data Source": "מקור נתונים",
    "Transcriptions provided by the MiDRASH Project": "התעתיקים מסופקים על ידי פרויקט MiDRASH",
    "View Dataset on Zenodo": "צפה במאגר הנתונים ב-Zenodo",
    "Licensed under CC BY 4.0": "ברישיון CC BY 4.0",
    # The home page's "Data Sources" box (web/pages/home.py::DATA_SOURCES, data_sources).
    "Catalogue data, images and texts": "נתוני קטלוג, תמונות וטקסטים",
    "National Library of Israel (Ktiv)": "הספרייה הלאומית של ישראל (כתיב)",
    "The catalogue, the Ktiv bibliography, the cross-reference of manuscript images, and images "
    "wherever the holding library's own are not shown. The Friedberg Genizah Project's data came "
    "to this site through it.":
        "הקטלוג, הביבליוגרפיה של כתיב, ההצלבה לתמונות כתבי היד, ותמונות בכל מקום שתמונות הספרייה "
        "המחזיקה אינן מוצגות. נתוני פרויקט הגניזה של פרידברג הגיעו לאתר דרכה.",
    "Friedberg Genizah Project (FGP)": "פרויקט הגניזה של פרידברג (FGP)",
    "Catalogue records and descriptions, domains, bibliography, measurements, the shelf order, "
    "joins and suggested joins, and scholarly transcriptions and translations.":
        "רשומות ותיאורים קטלוגיים, תחומים, ביבליוגרפיה, מידות, סדר המדפים, צירופים והצעות "
        "לצירופים, ותעתיקים ותרגומים מדעיים.",
    "Princeton Geniza Project (PGP)": "פרויקט הגניזה של פרינסטון (PGP)",
    "Scholarly editions and translations, document descriptions, dates and tags, and the "
    "grouping of fragments into documents.":
        "מהדורות ותרגומים מדעיים, תיאורי מסמכים, תאריכים ותגיות, וקיבוץ הקטעים למסמכים.",
    "Bodleian Libraries": "ספריות הבודליאנה",
    "The catalogue and images of the Oxford fragments.": "הקטלוג והתמונות של קטעי אוקספורד.",
    "Cambridge Digital Library": "הספרייה הדיגיטלית של קיימברידג'",
    "Some catalogue data, and images of manuscripts of Cambridge University Library and the "
    "Mosseri Collection.":
        "חלק מנתוני הקטלוג, ותמונות של כתבי יד מספריית אוניברסיטת קיימברידג' ומאוסף מוסרי.",
    "University of Manchester Library": "ספריית אוניברסיטת מנצ'סטר",
    "University of Pennsylvania Libraries": "ספריות אוניברסיטת פנסילבניה",
    "Jewish Theological Seminary Library": "ספריית בית המדרש לרבנים באמריקה",
    "Images of manuscripts they hold; the Seminary's through Princeton's digital library.":
        "תמונות של כתבי יד שבאוספיהן; של בית המדרש לרבנים דרך הספרייה הדיגיטלית של פרינסטון.",
    "Classical Jewish texts for the Parallels Search.":
        "טקסטים של הספרות היהודית הקלסית לחיפוש המקבילות.",
    "Classical Jewish texts for the Parallels Search and Computed Identifications.":
        "טקסטים של הספרות היהודית הקלסית לחיפוש המקבילות ולזיהויים המחושבים.",
    "Dicta Translation": "מנוע התרגום של דיקטה",
    "Machine translation of the catalogue data between Hebrew and English.":
        "תרגום ממוחשב של נתוני הקטלוג בין עברית לאנגלית.",
    "When publishing material from this site, please cite:": "בכל פרסום של החומר המוצג כאן, אנא צטטו את:",
    "Citation copied!": "הציטוט הועתק!",
    "Copy citation": "העתק ציטוט",
    "Dismiss": "סגור",
    "Toggle Filters": "הצג/הסתר מסננים",
    "Filter Results": "סנן תוצאות",
    "Filter by shelfmark": "סנן לפי מספר מדף",
    "Filter by title": "סנן לפי כותרת",
    "Exact phrase": "ביטוי מדויק",
    "Any of the words": "אחת המילים",
    "Words are separated by spaces; for terms of several words, separate them with commas":
        "מילים מופרדות ברווח; לביטוי של כמה מילים הפרידו בפסיקים",
    "Filter by text": "סנן לפי טקסט",
    "Apply Filters": "החל מסננים",
    "Clear Filters": "נקה מסננים",
    "results match filters": "תוצאות תואמות למסננים",
    "Filters cleared": "מסננים נוקו",
    "matches in": "התאמות ב",
    "Max": "מקס'",
    "Avg": "ממוצע",
    "Reconnecting...": "מתחבר מחדש...",
    "Connecting...": "מתחבר...",
    "Initializing...": "מאתחל...",
    "Service not available": "השירות אינו זמין",
    "Index not found": "האינדקס לא נמצא",
    "No manuscript found": "לא נמצא כתב יד",
    "Enter at least 10 words": "הזינו לפחות 10 מילים",
    "Enter at least 3 words": "הזינו לפחות 3 מילים",
    # Composition search notices (shared/composition_windows.py)
    "The text has {words} words, fewer than the chunk size ({chunk_size}), so it was searched as one chunk of {words} words.":
        "בטקסט {words} מילים, פחות מגודל המקטע ({chunk_size}), ולכן הוא נבדק כמקטע אחד בן {words} מילים.",
    "The text is too short to search: enter at least {minimum} words.":
        "הטקסט קצר מכדי לחפש: הזינו לפחות {minimum} מילים.",
    "This search uses at least {effective_chunk_size} words per chunk, so the chunk size was raised from {chunk_size} to {effective_chunk_size}.":
        "חיפוש זה בודק לפחות {effective_chunk_size} מילים בכל מקטע, ולכן גודל המקטע הוגדל מ-{chunk_size} ל-{effective_chunk_size}.",
    "The text has {windows} chunk(s) in all, so the minimum chunk matches was lowered from {min_chunk_matches} to {windows}.":
        "בטקסט יש {windows} מקטעים שונים בסך הכול, ולכן מינימום התאמות המקטע הורד מ-{min_chunk_matches} ל-{windows}.",
    "Every chunk of the text is made of very common words, so Lab Mode did not search it. Try a longer or more distinctive text.":
        "כל מקטעי הטקסט מורכבים ממילים נפוצות מאוד, ולכן מצב מעבדה לא חיפש בו. נסה טקסט ארוך או ייחודי יותר.",
    "Lab Mode searched only {windows} of the text's chunks (the others are made of very common words), so the minimum chunk matches was lowered from {min_chunk_matches} to {windows}.":
        "מצב מעבדה חיפש רק {windows} ממקטעי הטקסט (האחרים מורכבים ממילים נפוצות מאוד), ולכן מינימום התאמות המקטע הורד מ-{min_chunk_matches} ל-{windows}.",
    "Lab Engine not initialized": "מנוע המעבדה לא אותחל",
    "Paste your Hebrew text here...": "הדבק טקסט עברי כאן...",
    "Final forms": "צורות סופיות",
    "Theme changed": "ערכת הנושא שונתה",
    "Configure search and display preferences": "הגדר העדפות חיפוש ותצוגה",
    "Extended Variants": "וריאנטים מורחבים",
    "Exclude Words": "מילים להחרגה",
    "Exclude words in the text": "החרג מילים בטקסט",
    "Space-separated words": "מילים מופרדות ברווח",
    "Results whose text contains one of these words are hidden": "תוצאות שהטקסט שלהן מכיל אחת מהמילים האלה יוסתרו",
    "Exclude:": "החרג:",
    "Words to exclude (space separated)": "מילים להחרגה (מופרדות ברווח)",
    "Results containing these words will be filtered out": "תוצאות המכילות מילים אלה יסוננו",
    "Display settings": "הגדרות תצוגה",
    "Search settings": "הגדרות חיפוש",
    "Theme": "ערכת צבעים",
    "Light": "בהיר",
    "Dark": "כהה",
    "Configure advanced search parameters and algorithms": "הגדר פרמטרים ואלגוריתמים מתקדמים לחיפוש",
    "Min Should Match (%)": "אחוז התאמה מינימלי (%)",
    "Percentage of query terms that must match": "אחוז מילות החיפוש שחייבות להתאים",
    "Gap Penalty": "עונש מרווח",
    "Penalty applied for gaps between matched terms": "עונש על פערים בין מילים שנמצאו",
    "Variant Search": "חיפוש וריאנטים",
    "Common Variant Pairs": "זוגות וריאנטים נפוצים",
    "Common HTR confusion": "טעות HTR נפוצה",
    "Similar shapes": "צורות דומות",
    "Vertical strokes": "קווים אנכיים",
    "Gutturals": "גרוניות",
    "Index Management": "ניהול אינדקס",
    "Index Status": "סטטוס אינדקס",
    "Not available": "לא זמין",
    "Rebuilding Lab Index...": "בונה מחדש אינדקס מעבדה...",
    "Lab Index rebuilt": "אינדקס המעבדה נבנה מחדש",
    "Learn how to use Genizah Search effectively": "למד כיצד להשתמש ב-Genizah Search ביעילות",
    "Quick Start": "התחלה מהירה",
    "Getting Started": "להתחיל",
    "Search Modes": "מצבי חיפוש",
    "Keyboard Shortcuts": "קיצורי מקלדת",
    "Focus search": "מיקוד חיפוש",
    "Execute search": "הפעל חיפוש",
    "Close dialogs": "סגור דיאלוגים",
    "Navigate results": "נווט בתוצאות",
    "Open selected result": "פתח תוצאה נבחרת",
    "Parallels Search": "חיפוש מקבילות",
    "Data Sources": "מקורות נתונים",
    "Feedback": "משוב",
    "My Lists": "הרשימות שלי",
    "Remove Selected": "הסר נבחרים",
    "Fit All": "התאם הכל",
    "There is an unsaved puzzle on screen.": "יש על המסך פאזל שלא נשמר.",
    "Replace it with this join, or add the join's fragments to it?": "להחליף אותו בצירוף הזה, או להוסיף אליו את קטעי הצירוף?",
    "Replace": "החלף",
    "Add to it": "הוסף אליו",
    "Show Original": "הצג מקור",
    "Scale": "קנה מידה",
    "Rotation": "סיבוב",
    "Threshold": "סף",
    "No images found": "לא נמצאו תמונות",
    "Loading fragment...": "טוען קטע...",
    "Manage lists": "ניהול רשימות",
    "Select a document": "בחר מסמך",
    "Select a document:": "בחר מסמך:",
    "Create new list": "צור רשימה חדשה",
    "Create List": "יצירת רשימה",
    "Add from the shelf": "הוספה מהמדף",
    "Add them to this list": "הוסף אותם לרשימה זו",
    "{n} added to the list": "{n} נוספו לרשימה",
    "Create and Add": "צור והוסף",
    "Failed to create list": "יצירת הרשימה נכשלה",
    "Failed to add item": "הוספת הפריט נכשלה",
    "List Name": "שם הרשימה",
    "Please enter a list name": "אנא הזינו שם לרשימה",
    "List created": "הרשימה נוצרה",
    "Are you sure you want to delete": "האם אתה בטוח שברצונך למחוק",
    "All items in this list will be removed.": "כל הפריטים ברשימה זו יוסרו.",
    "List deleted": "הרשימה נמחקה",
    "Delete list": "מחק רשימה",
    "Delete": "מחק",
    "Lists manager not available": "מנהל הרשימות אינו זמין",
    "No lists yet. Create your first list!": "אין רשימות עדיין. צור את הרשימה הראשונה שלך!",
    "Select a list to view its contents": "בחר רשימה כדי לצפות בתוכן שלה",
    "List not found": "הרשימה לא נמצאה",
    "System List": "רשימת מערכת",
    "This list is empty": "הרשימה הזו ריקה",
    "Add items from search results": "הוסף פריטים מתוצאות החיפוש",
    "Organize and save manuscripts for easy access": "ארגן ושמור כתבי יד לגישה נוחה",
    "Color": "צבע",
    "Export": "יצא",
    "Export functionality coming soon": "פונקציית הייצוא תגיע בקרוב",
    "Add to list": "הוספה לרשימה",
    "Item": "פריט",
    "Select List": "בחר רשימה",
    "Note (optional)": "הערה (אופציונלי)",
    "Add": "הוסף",
    "Added to list": "נוסף לרשימה",
    "Cannot add: missing system ID": "לא ניתן להוסיף: חסר מזהה מערכת",
    "No lists available. Create a list first.": "אין רשימות זמינות. צור רשימה תחילה.",
    "Go to Lists": "עבור לרשימות",
    "Tags (comma-separated)": "תגיות (מופרדות בפסיקים)",
    "Item updated": "הפריט עודכן",
    "Remove": "הסר",
    "Item removed from list": "הפריט הוסר מהרשימה",

    # --- Lists Sync ---
    "Sync Your Lists": "סנכרן את הרשימות שלך",
    "Move to account": "העבר לחשבון",
    "Lists auto-sync between this site and the desktop app": "הרשימות מסונכרנות אוטומטית בין האתר לאפליקציה",
    "Refresh lists from cloud": "טען רשימות מהענן",
    "Later": "מאוחר יותר",
    "Your lists are synced across all your devices": "הרשימות שלך מסונכרנות בכל המכשירים שלך",
    "Lists are stored locally.": "הרשימות מאוחסנות מקומית.",
    "Log in to sync across devices": "התחבר לסנכרון בין מכשירים",
    "lists": "רשימות",
    "Please load a manuscript first": "אנא טען כתב יד תחילה",

    "My Edits & Comments": "העריכות וההערות שלי",
    "Manage your edits and comments": "נהל את העריכות וההערות שלך",
    "My Edits": "העריכות שלי",
    "Submit and review transcription corrections": "שלח ובדוק תיקוני תעתיק",
    "Edit your version": "עריכת הגרסה שלך",
    "You already have a version for this page": "כבר יש לך גרסה לעמוד זה",
    "No edits yet": "אין עריכות עדיין",
    "Edit transcriptions to help improve the corpus": "ערכו תעתיקים כדי לעזור לשפר את המאגר",
    "Share your insights and questions": "שתף את התובנות והשאלות שלך",
    "Edit Comment": "עריכת הערה",
    "Delete Comment": "מחק הערה",
    "Delete Comment?": "למחוק את ההערה?",
    "Comment deleted": "ההערה נמחקה",
    "Comment updated": "ההערה עודכנה",
    "Nothing was changed. You may not have permission.": "לא בוצע שינוי. ייתכן שאין לך הרשאה לכך.",
    "The change could not be saved. Check your connection and try again.": "לא ניתן היה לשמור את השינוי. בדקו את החיבור ונסו שוב.",
    "Private comment (only visible to me)": "הערה פרטית (גלויה רק לי)",
    "Please login to view your edits": "התחבר כדי לצפות בעריכות שלך",
    "Email": "אימייל",
    "Password": "סיסמה",
    "Username": "שם משתמש",
    "Full Name": "שם מלא",
    "Affiliation (optional)": "שיוך (אופציונלי)",
    "Confirm Password": "אישור סיסמה",
    "Login successful": "התחברת בהצלחה",
    "Registration successful": "נרשמת בהצלחה",
    "Logged out": "התנתקת",
    "Role": "תפקיד",
    "Review": "סקירה",
    "Submit your first correction to help improve transcriptions": "שלח את התיקון הראשון שלך כדי לשפר תעתיקים",
    "Error loading corrections": "שגיאה בטעינת התיקונים",
    "Submit New Correction": "שלח תיקון חדש",
    "Document ID (System ID)": "מזהה מסמך (מזהה מערכת)",
    "Page Number (optional)": "מספר עמוד (אופציונלי)",
    "Line Number (optional)": "מספר שורה (אופציונלי)",
    "Corrected Text": "טקסט מתוקן",
    "Correction Type": "סוג תיקון",
    "Metadata Correction": "תיקון מטא-דאטא",
    "Translate": "תרגם",
    "Show original": "הצג מקור",
    "Translation failed": "התרגום נכשל",
    "Please fill in Document ID and Corrected Text": "אנא מלא מזהה מסמך וטקסט מתוקן",
    "Correction submitted successfully": "התיקון נשלח בהצלחה",
    "Error loading pending corrections": "שגיאה בטעינת תיקונים ממתינים",
    "No pending corrections": "אין תיקונים ממתינים",
    "corrections pending review": "תיקונים ממתינים לסקירה",
    "Review notes": "הערות סקירה",
    "Approve": "אשר",
    "Reject": "דחה",
    "Correction approved": "התיקון אושר",
    "Correction rejected": "התיקון נדחה",
    "pts": "נקודות",
    "Loading corrections...": "טוען תיקונים...",
    "Loading pending corrections...": "טוען תיקונים ממתינים...",
    "Admin Panel": "פאנל ניהול",
    "Please fill in all fields": "אנא מלא את כל השדות",
    "Please fill in required fields": "אנא מלא את השדות הנדרשים",
    "Session expired. Please login again.": "פג תוקף החיבור. אנא התחבר מחדש.",
    "Edit Text": "עריכת טקסט",
    "Save Locally": "שמור אצלך",
    "Comment Scope": "היקף ההערה",
    "This page only": "דף זה בלבד",
    "Entire manuscript": "כל כתב היד",
    "Public": "ציבורי",
    "Comment visibility": "נראות ההערה",
    "Your changes have been saved locally": "השינויים שלך נשמרו מקומית",
    "Your changes have been submitted for review": "השינויים שלך נשלחו לבדיקה",
    "Version": "גרסה",
    "Current version": "גרסה נוכחית",
    "Pending approval": "ממתין לאישור",
    "Local draft": "טיוטה מקומית",
    "Discard local changes": "בטל שינויים מקומיים",
    "Apply local changes": "החל שינויים מקומיים",
    "Changes apply immediately": "השינויים יושמו מיד",
    "Your corrections will be reviewed before publishing": "התיקונים שלך יבדקו לפני פרסום",
    "Correction published successfully": "התיקון פורסם בהצלחה",
    "Access Denied": "הגישה נדחתה",
    "You need admin privileges to access this page": "נדרשות הרשאות מנהל כדי לגשת לדף זה",
    "Go Home": "חזור לדף הבית",
    "User management and system administration": "ניהול משתמשים ומערכת",
    "Users": "משתמשים",
    "Pending Approval": "ממתינים לאישור",
    "Statistics": "סטטיסטיקות",
    "No pending users": "אין משתמשים ממתינים",
    "All registration requests have been processed": "כל בקשות ההרשמה טופלו",
    "users pending approval": "משתמשים ממתינים לאישור",
    "User approved": "המשתמש אושר",
    "User rejected": "המשתמש נדחה",
    "No users found": "לא נמצאו משתמשים",
    "Search users...": "חפש משתמשים...",
    "No name set": "לא הוגדר שם",
    "Emails could not be loaded: the server has no signed-in session for this page. Sign out and sign in again.": "לא ניתן היה לטעון את כתובות הדוא\"ל: השרת לא מזהה חיבור לחשבון בדף הזה. יש להתנתק ולהתחבר מחדש.",
    "Emails could not be loaded: the database does not list this account as an admin.": "לא ניתן היה לטעון את כתובות הדוא\"ל: במסד הנתונים החשבון הזה אינו רשום כמנהל.",
    "Emails could not be loaded: migrations/admin_list_user_emails.sql has not been run.": "לא ניתן היה לטעון את כתובות הדוא\"ל: הקובץ migrations/admin_list_user_emails.sql עוד לא הורץ.",
    "Emails could not be loaded. The server log has the reason (\"Account emails unavailable\").": "לא ניתן היה לטעון את כתובות הדוא\"ל. הסיבה מופיעה ביומן השרת (\"Account emails unavailable\").",
    "How should your name appear?": "באיזה שם להציג אותך?",
    "Your corrections, comments and joins are credited to the name you choose: your own name, or an alias the site gave you.": "התיקונים, ההערות והצירופים שלך יופיעו בשם שתבחר/י: השם שלך, או כינוי שהאתר נתן לך.",
    "Your name": "השם שלך",
    "Your alias:": "הכינוי שלך:",
    "You can change it later in My Profile.": "אפשר לשנות אותו בהמשך בדף \"הפרופיל שלי\".",
    "Use the alias": "להשתמש בכינוי",
    "Use my name": "להשתמש בשם שלי",
    "Name saved": "השם נשמר",
    "A public name cannot contain @.": "השם לא יכול לכלול את התו @.",
    "Please enter your name, or use the alias.": "נא להזין את שמך, או להשתמש בכינוי.",
    "The account is deleted: they can no longer sign in, and their lists and votes go with it. Their corrections, comments and joins stay, without a name.": "החשבון יימחק: לא ניתן יהיה להתחבר אליו, והרשימות וההצבעות שלו יימחקו איתו. התיקונים, ההערות והצירופים שלו יישארו, ללא שם.",
    "No such account: it may already have been deleted.": "החשבון לא נמצא: ייתכן שכבר נמחק.",
    "The name this account signed in with. Not public unless they choose it.": "השם שאיתו החשבון נכנס לאתר. אינו מוצג לציבור אלא אם בעל/ת החשבון בוחר/ת בו.",
    "Your name could not be saved. You can set it in My Profile.": "לא ניתן היה לשמור את השם. אפשר להגדיר אותו בדף \"הפרופיל שלי\".",
    "All Roles": "כל התפקידים",
    "User": "משתמש",
    "Editor": "עורך",
    "Filter by role": "סנן לפי תפקיד",
    "Set as User": "הגדר כמשתמש",
    "Set as Editor": "הגדר כעורך",
    "Set as Admin": "הגדר כמנהל",
    "Role updated": "התפקיד עודכן",
    "Total Users": "סך המשתמשים",
    "Editors & Admins": "עורכים ומנהלים",
    "Total Corrections": "סך התיקונים",
    "User Corrections": "תיקוני משתמשים",
    "No other versions": "אין גרסאות אחרות",
    "User correction": "תיקון משתמש",

    # --- PGP Metadata ---
    "Princeton Geniza Project": "פרויקט הגניזה של פרינסטון",
    "PGP Details": "פרטי PGP",
    "FJMS Details": "פרטי FJMS",
    "Document Type": "סוג מסמך",
    "Tags": "תגיות",
    "Description": "תיאור",
    "Tag": "תגית",
    "No results for tag": "אין תוצאות לתגית",
    "Searching by tag...": "מחפש לפי תגית...",
    "PGP Tags": "תגיות PGP",
    "Select a tag...": "בחר תגית...",
    "Search by topic tags from the Princeton Geniza Project": "חיפוש לפי תגיות נושא מפרויקט הגניזה של פרינסטון",
    "Tag:": "תגית:",
    "Princeton Geniza Project (PGP) tags:": "תגיות פרויקט הגניזה של פרינסטון (PGP):",
    "Scholarly transcriptions/data available from the Princeton Geniza Project": "קיים מידע/תעתיקים מפרויקט הגניזה של פרינסטון",
    "Search Tag": "חפש תגית",
    "Search by tag...": "חפש לפי תגית...",
    "Searching tag: {}...": "מחפש תגית: {}...",
    "No results for tag: {}": "אין תוצאות לתגית: {}",
    "No local results for tag: {}": "אין תוצאות מקומיות לתגית: {}",

    # --- PGP Transcription ---
    "Has PGP info": "יש מידע PGP",
    # source-agnostic "has manual transcription" indicator tooltip.
    "scholarly transcription/translation available": "תעתיק/תרגום מדעי זמין",
    # desktop results-table column header for the above (concise).
    "Edition": "מהדורה",
    # homepage corpus-stats band labels ("Manuscripts"/"Images" already exist).
    "Catalog entries": "רשומות קטלוג",
    "Scholarly transcriptions": "תעתיקים מדעיים",
    "Automatic transcriptions": "תעתיקים אוטומטיים",
    # Editions search on the website
    "The scholarly transcriptions index must be rebuilt": "יש לבנות מחדש את אינדקס התעתיקים המדעיים",
    "Changed since it was built": "השתנו מאז שנבנה",
    "the FGP sidecar": "קובץ התעתיקים של FGP",
    "the PGP sidecar": "קובץ הנתונים של PGP",
    "the main browse map": "מפת העיון של האינדקס הראשי",
    "the NLI crossref": "קובץ ההצלבה עם הספרייה הלאומית",
    "the cleaner": "גרסת ניקוי הטקסט",
    "the builder": "גרסת בונה האינדקס",
    # The Transcriptions selector's options ("Transcriptions" and "All" are above): plural,
    # agreeing with תעתיקים.
    "Scholarly": "מדעיים",
    "Automatic": "אוטומטיים",
    "Search the automatic transcriptions, the scholarly transcriptions (FGP and PGP), or both": "חיפוש בתעתיקים האוטומטיים, בתעתיקים המדעיים (FGP ו-PGP) או בשניהם",
    "Matched in": "מקורות ההתאמה",
    "What's new": "מה חדש",
    "New results only": "תוצאות חדשות בלבד",
    "New results since {month}": "תוצאות חדשות מ{month}",
    "New result": "תוצאה חדשה",
    "new": "חדשות",
    "Automatic transcription": "תעתיק אוטומטי",
    "FGP edition": "מהדורת FGP",
    "PGP edition": "מהדורת PGP",
    "Page not identified": "העמוד לא זוהה",
    "Other parts of this document": "חלקים נוספים של המסמך",
    "in scholarly transcriptions": "בתעתיקים מדעיים",
    "The scholarly transcriptions could not be searched this time": "לא ניתן היה לחפש בתעתיקים המדעיים הפעם",
    # Over the results of a search of one kind only (web/pages/search_editions.py::SOURCES_NOTICES).
    "Search restricted to the scholarly transcriptions (FGP and PGP)": "החיפוש מוגבל לתעתיקים המדעיים (FGP ו-PGP)",
    "Search restricted to the automatic transcriptions": "החיפוש מוגבל לתעתיקים האוטומטיים",
    "Search all transcriptions": "חפש בכל התעתיקים",
    # The translations (FGP and PGP) in the text search: the selector's two more options
    # (and Automatic only), its tip, the notices and the count line.
    "Scholarly and translations": "מדעיים ותרגומים",
    "Translations only": "תרגומים בלבד",
    "Automatic only": "אוטומטיים בלבד",
    "Search the automatic transcriptions, the scholarly transcriptions (FGP and PGP), their translations, or some of them": "חיפוש בתעתיקים האוטומטיים, בתעתיקים המדעיים (FGP ו-PGP), בתרגומיהם, או בחלק מהם",
    "Search restricted to the scholarly transcriptions and their translations": "החיפוש מוגבל לתעתיקים המדעיים ולתרגומיהם",
    "Search restricted to the translations (FGP and PGP)": "החיפוש מוגבל לתרגומים (FGP ו-PGP)",
    "in translations": "בתרגומים",
    # The "Matched in" result filter: its tag reuses "Matched in" and the
    # names of the kinds of text ("Automatic transcription", "Scholarly transcription", "Translation").
    "Show only the results that matched in this kind of text": "הצגת התוצאות שנמצאה בהן התאמה בסוג טקסט זה בלבד",
    # A search with a Transcriptions choice other than All that found nothing:
    # the other choices offered, by their own names, beside the catalogue offer.
    "No matches with this choice of transcriptions.": "אין התאמות בבחירת התעתיקים הזו.",
    "Try:": "נסו:",
    "The scholarly transcription has changed since the search; the manuscript is shown":"התעתיק המדעי השתנה מאז החיפוש; מוצג כתב היד",
    "The page of this match could not be identified; the edition is shown with the page the manuscript opens on": "לא ניתן היה לזהות את העמוד של התאמה זו; המהדורה מוצגת לצד העמוד שבו נפתח כתב היד",
    "PGP Transcription": "תעתיק PGP",
    "PGP Transcriptions": "תעתיקי PGP",
    # --- FGP (Friedberg Genizah Project) Transcription ---
    "FGP Transcription": "תעתיק FGP",
    "FGP Transcriptions": "תעתיקי FGP",
    "Transcription by": "תעתיק מאת",
    "View on PGP": "צפה ב-PGP",
    "Translations": "תרגומים",
    "Hebrew Translation": "תרגום עברי",
    "English Translation": "תרגום אנגלי",
    "Translation by": "תרגום מאת",
    "Notes & Comments": "הערות ותגובות",
    "Draft saved": "טיוטה נשמרה",
    "You have unsaved changes. Are you sure you want to close?": "יש לך שינויים שלא נשמרו. האם אתה בטוח שברצונך לסגור?",
    "Close without saving": "סגור בלי לשמור",
    "characters": "תווים",
    "words": "מילים",
    "words changed": "מילים שונו",
    "Reset to original": "אפס למקור",
    "Keyboard shortcuts": "קיצורי מקלדת",
    "read-only": "קריאה בלבד",
    "unsaved": "לא נשמר",
    "Add notes about your correction": "הוסף הערות על התיקון שלך",
    "Explain what you changed and why (optional)": "הסבר מה שינית ולמה (אופציונלי)",
    "Login to submit corrections to the system": "התחבר כדי לשלוח תיקונים למערכת",
    "Your account is pending approval": "החשבון שלך ממתין לאישור",
    "Ready to submit": "מוכן לשליחה",
    "Discard draft": "מחק טיוטה",
    "Draft saved locally": "הטיוטה נשמרה מקומית",
    "No changes to save": "אין שינויים לשמירה",
    "Correction submitted for review": "התיקון נשלח לבדיקה",
    "Original text copied": "הטקסט המקורי הועתק",
    "Auto-saved": "נשמר אוטומטית",
    "Save draft locally": "שמור טיוטה מקומית",
    "Submit correction": "שלח תיקון",
    "Undo": "בטל",
    "Redo": "בצע שנית",
    "Close editor": "סגור עורך",
    "draft": "טיוטה",
    "Local draft deleted": "הטיוטה המקומית נמחקה",
    "Community discoveries, questions, and contributions": "חידושים, שאלות ותרומות הקהילה",
    "All Items": "הכל",
    "Questions": "שאלות",
    "Please login to create a discovery": "אנא התחבר כדי ליצור חידוש",
    "Discoveries Shared": "חידושים ששותפו",
    "Active Contributors": "תורמים פעילים",
    "Could not load statistics": "לא ניתן לטעון סטטיסטיקות",
    "Error loading feed": "שגיאה בטעינת הפיד",
    "Be the first to share a discovery or ask a question!": "היה הראשון לשתף חידוש או לשאול שאלה!",
    "Showing": "מציג",
    "Delete Discovery?": "למחוק את החידוש?",
    "Discovery updated": "החידוש עודכן",
    "Discovery deleted": "החידוש נמחק",
    "Write a reply...": "כתוב תגובה...",
    "Reply anonymously": "ענה באנונימיות",
    "Reply": "תגובה",
    "Reply posted": "התגובה נשלחה",
    "Please enter a reply": "אנא הכנס תגובה",
    "Login to reply": "התחבר כדי להגיב",
    "Could not post the reply. Try again later.": "לא ניתן לשלוח את התגובה. נסה שוב מאוחר יותר.",
    "Delete this reply?": "למחוק תגובה זו?",
    "Reply deleted": "התגובה נמחקה",
    "Could not delete the reply. Try again later.": "לא ניתן למחוק את התגובה. נסה שוב מאוחר יותר.",
    "Pinned": "מוצמד",
    "Pin": "הצמד",
    "Unpin": "בטל הצמדה",
    "Pin toggled": "ההצמדה שונתה",
    "Hide": "הסתר",
    "Hidden": "מוסתר",
    "Item hidden": "הפריט הוסתר",
    "Item unhidden": "הפריט הוצג מחדש",
    "Items in": "פריטים ב",
    "Select a list": "בחר רשימה",
    "Add shelfmark reference": "הוסף הפניה למספר מדף",
    "No items in this list": "אין פריטים ברשימה זו",
    "Delete this comment?": "למחוק הערה זו?",
    "Delete this correction?": "למחוק תיקון זה?",
    "Delete comment": "מחק הערה",
    "Delete correction": "מחק תיקון",
    "Correction deleted": "התיקון נמחק",
    "Document reference": "הפניה למסמך",
    "Document link": "קישור למסמך",
    "No document linked": "אין מסמך מקושר",
    "Mark as answered": "סמן כנענה",
    "Mark as unanswered": "סמן כלא נענה",
    "Status updated": "הסטטוס עודכן",
    "Vote recorded": "ההצבעה נרשמה",
    "Vote removed": "ההצבעה בוטלה",
    "Could not record your vote. Try again later.": "לא ניתן לרשום את ההצבעה. נסה שוב מאוחר יותר.",
    "Login to vote": "התחבר כדי להצביע",
    "No matching document found": "לא נמצא מסמך מתאים",
    "Question - Need help reading/understanding": "שאלה - צריך עזרה בקריאה/הבנה",
    "Period": "תקופה",
    "Link to document (optional)": "קישור למסמך (אופציונלי)",
    "Your name will not be shown publicly": "השם שלך לא יוצג בפומבי",
    "Error submitting": "שגיאה בשליחה",
    "View document": "צפה במסמך",
    "Showing version by": "מציג גרסה מאת",
    "Additional shelfmarks (optional)": "מספרי מדף נוספים (אופציונלי)",
    "Add shelfmark": "הוסף מספר מדף",
    "Related manuscripts (optional)": "כתבי יד קשורים (אופציונלי)",
    "Add related manuscript": "הוסף כתב יד קשור",
    "Parallel text": "טקסט מקביל",
    "Continuation": "המשך",
    "Fragment of": "קטע מ",
    "Related": "קשור",
    "Citation": "ציטוט",
    "Optional notes about the relationship": "הערות אופציונליות על הקשר",
    "Related Shelfmarks": "מספרי מדף קשורים",
    "Change highlighted": "השינוי מודגש",
    "more": "עוד",
    "Correction in": "תיקון ב-",
    "View and manage your submitted corrections": "צפה ונהל את התיקונים שהגשת",
    "View community discoveries, questions, and share your own findings": "צפה בחידושים של הקהילה, שאלות, ושתף את התגליות שלך",
    "View corrections from all contributors": "צפה בתיקונים מכל התורמים",
    "Shelfmark, e.g., T-S 13J1.1": "מספר מדף, למשל T-S 13J1.1",
    "Joined Fragments": "קטעים מצורפים",
    "This fragment is part of a group of": "קטע זה חלק מקבוצה של",
    "Current": "נוכחי",
    "Join Another Fragment": "צרף קטע נוסף",
    "Join Fragment": "צרף קטע",
    "Join": "צרף",
    "to another fragment": "לקטע אחר",
    "Relationship (optional)": "קשר (אופציונלי)",
    "Not sure / just related": "לא בטוח / קשור",
    "Physical join - fragments of same original document": "צירוף פיזי - קטעים מאותו מסמך מקורי",
    "Same composition - different copies of same text": "אותו חיבור - עותקים שונים של אותו טקסט",
    "Add notes about this join...": "הוסף הערות על צירוף זה...",
    "Please enter a shelfmark": "אנא הזינו מספר מדף",
    "Join created": "הצירוף נוצר",
    # A join from several fragments picked on the shelf
    "Add them to the join": "הוסף אותם לצירוף",
    "A join takes at most {n} fragments at a time": "לכל היותר {n} קטעים בצירוף אחד בכל פעם",
    "{n} joins created": "{n} צירופים נוצרו",
    "Selected fragments:": "קטעים שנבחרו:",
    "joined fragments": "קטעים מצורפים",
    "No joins": "אין צירופים",
    "View cluster": "הצג אשכול",
    "Delete this join?": "למחוק צירוף זה?",
    "joins": "צירופים",
    "fragments": "קטעים",
    "1 fragment": "קטע אחד",
    "Fragments in cluster": "קטעים באשכול",
    "View in browser": "הצג בדפדפן",
    "By": "על ידי",
    "My Profile": "הפרופיל שלי",
    "Edit your details and password": "עריכת הפרטים והסיסמה שלך",
    "Profile Details": "פרטי פרופיל",
    "Please login to view your profile": "אנא התחבר כדי לצפות בפרופיל שלך",
    "Profile updated": "הפרופיל עודכן",
    "Bio": "אודות",
    "Change Password": "שנה סיסמה",
    "Current Password": "סיסמה נוכחית",
    "New Password": "סיסמה חדשה",
    "Confirm New Password": "אשר סיסמה חדשה",
    "Please enter current password": "אנא הזינו סיסמה נוכחית",
    "Please enter new password": "אנא הזינו סיסמה חדשה",
    "Password must be at least 8 characters": "הסיסמה חייבת להכיל לפחות 8 תווים",
    "Password changed successfully": "הסיסמה שונתה בהצלחה",
    "Account Information": "מידע על החשבון",
    "Member Since": "חבר מאז",
    "Delete User?": "למחוק משתמש?",
    "User deleted": "המשתמש נמחק",
    "Delete User": "מחק משתמש",
    "Pending Corrections": "תיקונים ממתינים",
    "Identification Reviews": "סקירות זיהויים",
    "All corrections have been reviewed": "כל התיקונים נבדקו",
    "Accessibility Statement": "הצהרת נגישות",
    "Privacy Policy": "מדיניות פרטיות",
    "Created by Hillel Gershuni": "נוצר על ידי הלל גרשוני",
    "Conformance Status": "סטטוס תאימות",
    "Measures to Support Accessibility": "אמצעים לתמיכה בנגישות",
    "Known Limitations": "מגבלות ידועות",
    "Feedback and Contact": "משוב ויצירת קשר",
    "Last Updated": "עודכן לאחרונה",
    "The Web Content Accessibility Guidelines (WCAG) defines requirements for designers and developers to improve accessibility for people with disabilities. It defines three levels of conformance: Level A, Level AA, and Level AAA.": "הנחיות נגישות תכנים באינטרנט (WCAG) מגדירות דרישות למעצבים ומפתחים לשיפור הנגישות לאנשים עם מוגבלות. הן מגדירות שלוש רמות תאימות: רמה A, רמה AA ורמה AAA.",
    "Dicta Genizah Search is committed to ensuring digital accessibility for people with disabilities.": "אתר הגניזה של דיקטה מחויב להבטיח נגישות דיגיטלית לאנשים עם מוגבלות.",
    "We are continually improving the user experience for everyone, and applying the relevant accessibility standards.": "אנו משפרים ללא הרף את חווית המשתמש לכולם, ומיישמים את תקני הנגישות הרלוונטיים.",
    "Dicta Genizah Search is partially conformant with WCAG 2.0 Level AA and Israeli Standard 5568.": "אתר הגניזה של דיקטה תואם חלקית לתקן WCAG 2.0 רמה AA ולתקן הישראלי 5568.",
    "\"Partially conformant\" means that some parts of the content do not fully conform to the accessibility standard, primarily due to the nature of historical manuscript images.": "\"תואמת חלקית\" משמעו שחלקים מהתוכן אינם תואמים באופן מלא לתקן הנגישות, בעיקר בשל אופיים של תמונות כתבי היד ההיסטוריים.",
    "We have taken the following measures to ensure accessibility:": "נקטנו באמצעים הבאים להבטחת נגישות:",
    "Keyboard Navigation": "ניווט מקלדת",
    "Most of the site can be navigated using a keyboard, and we continue to expand keyboard support.": "ניתן לנווט ברוב חלקי האתר באמצעות מקלדת, ואנו ממשיכים להרחיב את התמיכה במקלדת.",
    "Focus Visibility": "נראות פוקוס",
    "Focus indicators are visible on interactive elements.": "מחווני פוקוס נראים ברכיבים האינטראקטיביים.",
    "Text Alternatives": "חלופות טקסט",
    "Controls and images are given alternative text or labels where applicable.": "פקדים ותמונות מקבלים טקסט חלופי או תוויות במקומות הרלוונטיים.",
    "Colors have been chosen to meet contrast requirements.": "הצבעים נבחרו כדי לעמוד בדרישות הניגודיות.",
    "Zoom Support": "תמיכה בזום",
    "The site supports standard browser zoom up to 200% without loss of functionality.": "האתר תומך בזום דפדפן סטנדרטי עד 200% ללא אובדן פונקציונליות.",
    "Semantic Structure": "מבנה סמנטי",
    "We use semantic HTML headings and landmarks to aid screen reader navigation.": "אנו משתמשים בכותרות וציוני דרך סמנטיים ב-HTML כדי לסייע בניווט קוראי מסך.",
    "Despite our best efforts, there may be some limitations:": "למרות מאמצינו הטובים ביותר, ייתכנו מספר מגבלות:",
    "Manuscript Images": "תמונות כתבי יד",
    "Scanned historical manuscripts are images of text and cannot be read directly by screen readers. We provide machine-generated transcriptions where available to assist with access.": "כתבי יד היסטוריים סרוקים הם תמונות של טקסט ואינם ניתנים לקריאה ישירה על ידי קוראי מסך. אנו מספקים תעתיקים שנוצרו על ידי מכונה היכן שזמין כדי לסייע בגישה.",
    "Generated Transcriptions": "תעתיקים שנוצרו",
    "The OCR (Optical Character Recognition) text may contain errors and might not perfectly reflect the manuscript content.": "טקסט ה-OCR (זיהוי תווים אופטי) עשוי להכיל שגיאות וייתכן שלא ישקף באופן מושלם את תוכן כתב היד.",
    "We welcome your feedback on the accessibility of Dicta Genizah Search. Please let us know if you encounter accessibility barriers:": "אנו מברכים על המשוב שלך לגבי הנגישות של אתר הגניזה של דיקטה. אנא הודע לנו אם נתקלת בחסמי נגישות:",
    "We try to respond to feedback within 5 business days.": "אנו משתדלים להגיב למשוב תוך 5 ימי עסקים.",

    # --- Download Page ---
    "Visit Website": "בקר באתר",
    "Visit our website": "בקר באתר שלנו",
    "Download App": "הורד אפליקציה",
    "Get Dicta Genizah Search Pro": "הורדת Dicta Genizah Search Pro",
    "Download Desktop App": "הורדת Dicta Genizah Search Pro",       # the page's title in the browser's tab
    "Desktop Application": "אפליקציית שולחן עבודה",
    "Download for Windows": "הורד לחלונות",
    "Download for offline research": "הורד למחקר ללא אינטרנט",
    "Fast, powerful, works offline": "מהיר, רב עוצמה, עובד ללא אינטרנט",
    "More search options and filters": "אפשרויות חיפוש ומסננים נוספים",
    "Community updates synced regularly": "עדכוני קהילה מסונכרנים באופן קבוע",
    "System Requirements": "דרישות מערכת",
    "Works offline": "עובד ללא אינטרנט",
    "Full search capabilities": "יכולות חיפוש מלאות",
    "Why use the desktop app?": "למה להשתמש באפליקציה?",
    # The Download page's top block (web/pages/download.py), and the app's own files.
    "The desktop app for Windows: the same Genizah, searched on your own computer.":
        "האפליקציה למחשבי Windows: אותה גניזה, בחיפוש במחשב שלכם.",
    "Search your own files too (My Library)": "חיפוש גם בקבצים שלכם (הספרייה שלי)",
    "Installation Steps": "שלבי התקנה",
    "Step": "שלב",
    "Download the installer": "הורד את קובץ ההתקנה",
    "Run the setup wizard": "הפעל את אשף ההתקנה",
    "Download transcriptions from Zenodo": "הורד תעתיקים מ-Zenodo",
    "Desktop App": "אפליקציה",
    "Access your research offline with full functionality": "גישה למחקר שלך ללא אינטרנט עם פונקציונליות מלאה",
    "No internet required after setup": "לא נדרש אינטרנט לאחר ההתקנה",
    "Fast local search": "חיפוש מקומי מהיר",
    "Private - data stays on your computer": "פרטי - המידע נשאר במחשב שלך",
    "Regular updates via built-in updater": "עדכונים שוטפים דרך מעדכן מובנה",
    "Windows 10 or Windows 11": "ווינדוס 10 או ווינדוס 11",
    "8 GB RAM minimum": "מינימום 8 גיגה זיכרון",
    "2 GB free disk space": "2 גיגה מקום פנוי בדיסק",
    "Download from GitHub Releases": "הורד מ-GitHub Releases",
    "Follow the installation prompts": "עקוב אחר הנחיות ההתקנה",
    "On first launch, download the transcription data from Zenodo": "בהפעלה הראשונה, הורד את נתוני התעתיק מ-Zenodo",

    # --- Search Mode ---
    "Searching...": "מחפש...",
    "Searching": "מחפש",
    # Web search page, rows shown while the search still runs.
    "Still searching. The first results:": "החיפוש עדיין נמשך. התוצאות הראשונות:",
    "Max frequency": "תדירות מקסימלית",
    "Filter common phrases (lower = stricter)": "סנן ביטויים נפוצים (נמוך = מחמיר יותר)",
    # The old wording said "manuscripts", but the engine
    # counts PAGE HITS inside a top-50 retrieval, and 50 or above never fires.
    # Kept as a key so an already-open page still renders Hebrew.
    "Skip phrases found in more than this many manuscripts (lower = stricter)":
        "דלג על ביטויים המופיעים ביותר כתבי יד ממספר זה (נמוך = מחמיר יותר)",
    "Lab Mode (experimental)": "מצב מעבדה (ניסיוני)",

    # --- Boundary Search ---
    "More options": "אפשרויות נוספות",
    "Paragraph search": "חיפוש פסקאות",
    "Full search": "חיפוש מלא",
    "Cross-paragraph only": "חוצה-פסקאות בלבד",
    "Full + Cross-paragraph boost": "מלא + העדפת חוצה-פסקאות",
    "Paragraph separator": "מפריד פסקאות",
    "Blank line (paragraph)": "שורה ריקה (פסקה)",
    "Line break": "מעבר שורה",
    "Period (.)": "נקודה (.)",
    "Colon (:)": "נקודתיים (:)",
    "Advanced settings": "הגדרות מתקדמות",
    "Cross-paragraph boost": "תוספת חוצה-פסקאות",
    "Score multiplier for cross-paragraph matches": "מכפיל ניקוד להתאמות חוצות-פסקאות",
    "Min. cross-paragraph matches": "מינימום התאמות חוצות-פסקאות",
    "Min. words between separators": "מינימום מילים בין מפרידים",
    "{} boundaries detected, {} chunks will cross them": "זוהו {} גבולות, {} מקטעים חוצי-גבול",
    "No paragraph breaks detected in text!": "לא זוהו מעברי פסקה בטקסט!",
    "Cross-paragraph": "חוצה-פסקה",
    "cross-paragraph matches": "התאמות חוצות-פסקאות",
    "Advanced cross-paragraph settings": "הגדרות חוצה-פסקאות מתקדמות",
    "Minimum number of cross-paragraph matches required": "מספר מינימלי של התאמות חוצות-פסקאות נדרש",
    "Ignore separators that are too close together": "התעלם ממפרידים קרובים מדי",

    # --- Fragment Joins UI ---
    "Related Fragments": "קטעים קשורים",
    "View whole document": "צפה במסמך המלא",
    "Full Transcription": "תמלול מלא",
    "Recto": "רקטו",
    "Verso": "ורסו",
    "This action cannot be undone.": "פעולה זו אינה ניתנת לביטול.",
    "Failed to delete join": "מחיקת הצירוף נכשלה",
    "Select fragment to join:": "בחר קטע לצירוף:",
    "That is this fragment itself": "זהו הקטע עצמו",
    "Selected fragment:": "קטע נבחר:",
    "Notes (optional)": "הערות (אופציונלי)",
    "direct": "ישיר",
    "Delete join (admin)": "מחק צירוף (מנהל)",
    "Change selection": "שנה בחירה",
    "View All Fragments": "הצג את כל הקטעים",
    "All Fragments": "כל הקטעים",
    "Full PGP Transcription": "תמלול PGP מלא",

    # --- Tabular Query Builder ---
    "Query Builder": "בונה שאילתות",
    "Tabular Search": "חיפוש טבלאי",
    "Search Options": "אפשרויות חיפוש",
    "Word Range": "טווח מילים",
    "Within Document": "בתוך מסמך",
    "Component": "רכיב",
    "Distance": "מרחק",
    "Prefixes": "קידומות",
    "Suffixes": "סיומות",
    "Wildcard Start": "תחילית *",
    "Wildcard End": "סיומת *",
    "Plene/Defective": "מלא/חסר",
    "Exclude": "שלילה",
    "Clear All": "ניקוי הכל",
    "Add Word": "הוסף מילה",
    "Add Component": "הוסף רכיב",
    "Scope": "טווח",
    "Modifiers": "שינויים",
    "No words entered": "לא הוזנו מילים",

    # --- Query Builder (Desktop) ---
    "Word": "מילה",
    "Open the tabular query builder": "פתח את בונה השאילתות הטבלאי",

    # --- Modifier checkbox labels (builder dialog) ---
    "Prefixes #_": "קידומות #_",
    "Suffixes _#": "סיומות _#",
    "Wildcard *_": "*_ תחילית",
    "Wildcard _*": "_* סופית",
    "Plene/Defective %": "מלא/חסר %",
    "Negation −": "שלילה −",
    "Start of line |_": "תחילת שורה |_",
    "End of line _|": "סוף שורה _|",
    "Word must appear at start of line": "המילה חייבת להופיע בתחילת השורה",
    "Word must appear at end of line": "המילה חייבת להופיע בסוף השורה",
    "Lines": "שורות",
    "lines": "שורות",
    "Text Position": "מיקום בטקסט",
    "Anywhere": "בכל מקום",
    "Start of text": "תחילת טקסט",
    "End of text": "סוף טקסט",
    "Line starts": "תחילת שורה",
    "Line ends": "סוף שורה",
    # --- Joins Lab builder collapsed-summary bar ---
    "{n} line": "שורה אחת",
    "{n} lines": "{n} שורות",
    "Text Position: {pos}": "מיקום בטקסט: {pos}",
    "Constrain matches to text boundaries (for join detection)": "הגבל התאמות לגבולות טקסט (לזיהוי צירופים)",
    "Position:": "מיקום:",
    "Processing": "מעבד תוצאות",
    "Grammatical prefixes tooltip": "קידומות דקדוקיות (ו/ה/ב/כ/ל/מ/ש)",
    "Grammatical suffixes tooltip": "סיומות דקדוקיות",
    "Words ending with...": "מילים שמסתיימות ב...",
    "Words starting with...": "מילים שמתחילות ב...",
    "Plene/defective spelling tooltip": "כתיב מלא/חסר (ו/י)",
    "Negation tooltip": "שלילה — הוצא מילה זו",

    # --- Word-box builder — symbol table + UI labels ---
    # Modifier labels (shown in per-word modifier menus)
    "Prefix": "קידומת",
    "Suffix": "סיומת",
    "Plene / defective": "מלא/חסר",
    "Wildcard before": "תו כללי לפני",
    "Wildcard after": "תו כללי אחרי",
    "Negation": "שלילה",
    # Modifier symbol tooltips (shown on hover over symbol indicators beneath word boxes)
    "May carry a prefix": "יכול לשאת קידומת",
    "May carry a suffix": "יכול לשאת סיומת",
    "Plene / defective spelling variants": "וריאנטים מלא/חסר",
    "Must NOT appear": "חייב להיות נעדר",
    # Line-level anchor labels + tooltips
    "Line start (⊢)": "תחילת שורה (⊢)",
    "Line end (⊣)": "סוף שורה (⊣)",
    "Line starts here": "השורה מתחילה כאן",
    "Line ends here": "השורה מסתיימת כאן",
    # Word-box UI action labels
    "+ Add word": "+ הוסף מילה",
    "+ Add line": "+ הוסף שורה",
    "Remove word": "הסר מילה",
    "Remove line": "הסר שורה",
    "Word options": "אפשרויות מילה",
    # Misc builder labels
    "Words on this line (space = sequence, a/b = alternatives)":
        "מילים בשורה זו (רווח = רצף, א/ב = חלופות)",
    "Words on this side (space = sequence, a/b = alternatives)":
        "מילים בצד זה (רווח = רצף, א/ב = חלופות)",
    "Fuzzy search is slower and uses more server resources.":
        "חיפוש מקורב איטי יותר ועמוס יותר על השרת.",
    "↕ gap": "↕ מרווח",
    # New Search (reset) button
    "New Search — clear the query and results (keeps the anchor)":
        "חיפוש חדש — ניקוי השאילתה והתוצאות (העוגן נשמר)",

    # --- Joins Lab page + search-type selector — full HE i18n sweep ---
    "Search type": "סוג חיפוש",
    "Search types": "סוגי חיפוש",
    "About search types": "אודות סוגי החיפוש",
    "Advanced — the structured builder: build the line word-by-word with gaps, "
    "line anchors and per-word modifiers. Turn on Variants to also match spelling variants.":
        "מתקדם — הבנאי המובנה: בניית השורה מילה-אחר-מילה עם מרווחים, עוגני שורה "
        "ומשַני-מילה. הפעילו \"וריאנטים\" כדי להתאים גם לווריאנטי כתיב.",
    "Exact / Variants / Fuzzy / Regex — a single free-text line that searches like the "
    "main search bar (Fuzzy = approximate, within 1–2 letter changes; Regex = a regular expression).":
        "מדויק / וריאנטים / מקורב / ביטוי רגולרי — שורת טקסט חופשי אחת שמחפשת כמו שורת החיפוש "
        "הראשית (מקורב = במרחק 1–2 אותיות; ביטוי רגולרי = regex).",
    "Search in Advanced syntax": "חיפוש בתחביר המתקדם",
    "Advanced syntax": "התחביר המתקדם",
    "Space separates words; click the gear icon for the same options per word.":
        "רווח מפריד בין מילים; לחצו על סמל גלגל השיניים לאותן אפשרויות לכל מילה.",
    "with variants": "עם וריאנטים",
    "exact": "מדויק",
    # Run / Stop / reset / anchor controls
    "Run Search": "הרצת חיפוש",
    "Stop search and show partial results": "עצור חיפוש והצג תוצאות חלקיות",
    "Stopping…": "עוצר…",
    "Load Anchor": "טעינת עוגן",
    "Change anchor": "החלפת עוגן",
    "Edit search": "עריכת החיפוש",
    "Pin an Anchor Fragment": "קביעת קטע עוגן",
    "Enter a shelfmark or fragment ID to begin hunting for physical joins.":
        "הזינו סימן או מזהה קטע כדי להתחיל באיתור צירופים פיזיים.",
    "Shelfmark or fragment ID (e.g. T-S 12.123)": "סימן או מזהה קטע (לדוגמה T-S 12.123)",
    "Restored your last anchor": "העוגן האחרון שלך שוחזר",
    # Advanced options + other side
    "Flexible spacing": "ריווח גמיש",
    "Search the other side of the leaf": "חיפוש בצד השני של הדף",
    "Other side": "הצד השני",
    "Combine mode": "אופן השילוב",
    "Narrow (AND)": "צמצום (AND)",
    "Widen (OR)": "הרחבה (OR)",
    # Lists / sign-in
    "Choose from my lists": "בחירה מהרשימות שלי",
    "Sign in to access your saved research lists": "התחברו כדי לגשת לרשימות המחקר השמורות שלכם",
    "Sign in to access your saved research lists.": "התחברו כדי לגשת לרשימות המחקר השמורות שלכם.",
    "Sign in required": "נדרשת התחברות",
    "Sign in": "התחברות",
    "Full list picker is available in the next phase. Go to /lists to pick a fragment, "
    "then return here.":
        "בורר הרשימות המלא יהיה זמין בשלב הבא. עברו אל /lists כדי לבחור קטע, ואז חזרו לכאן.",
    # Choose-from-lists picker
    "Choose a List": "בחרו רשימה",
    "Filter lists…": "סינון רשימות…",
    "Back to lists": "חזרה לרשימות",
    "Filter fragments…": "סינון קטעים…",
    "No lists found.": "לא נמצאו רשימות.",
    "No fragments in this list.": "אין קטעים ברשימה זו.",
    "No matches.": "אין התאמות.",
    # Open in Joins Lab button on /lists
    "Open in Joins Lab": "פתיחה במעבדת הצירופים",
    # Validation / status / error toasts
    "Enter at least one search line to run": "יש להזין לפחות שורת חיפוש אחת",
    "Enter a search query to run": "יש להזין שאילתת חיפוש",
    "Text Position requires content on that line. Add a word to the first/last line "
    "or set Text Position to Anywhere.":
        "מיקום בטקסט מחייב תוכן באותה שורה. הוסיפו מילה לשורה הראשונה/אחרונה "
        "או הגדירו את מיקום הטקסט ל\"בכל מקום\".",
    "Search timed out. Try fewer or shorter lines.":
        "החיפוש חרג מהזמן המוקצב. נסו פחות שורות או שורות קצרות יותר.",
    "Search failed. Check your connection and try again.":
        "החיפוש נכשל. בדקו את החיבור ונסו שוב.",
    "Other-side search timed out — showing this-side results only.":
        "חיפוש הצד השני חרג מהזמן — מוצגות תוצאות הצד הזה בלבד.",
    "Could not resolve the other side of this leaf. Try navigating to a specific folio first.":
        "לא ניתן לזהות את הצד השני של הדף. נסו לנווט תחילה לדף מסוים.",
    "No candidates found. Try different lines.": "לא נמצאו מועמדים. נסו שורות אחרות.",
    "Fragment not found. Check the shelfmark and try again.":
        "הקטע לא נמצא. בדקו את הסימן ונסו שוב.",
    "Could not load joins. Check your connection.":
        "לא ניתן לטעון צירופים. בדקו את החיבור.",
    # Anchor viewer
    "No more folios in this direction": "אין דפים נוספים בכיוון זה",
    "Fragment not found": "הקטע לא נמצא",
    # Candidate grid
    "Candidates": "מועמדים",
    "No candidates found. Try different lines or broader terms.":
        "לא נמצאו מועמדים. נסו שורות אחרות או מונחים רחבים יותר.",
    "Showing the first {n} results — refine your search to narrow them down.":
        "מוצגות {n} התוצאות הראשונות — דייקו את החיפוש כדי לצמצם אותן.",
    # Known-joins group
    "Re-anchor to this fragment": "קביעת קטע זה כעוגן",
    "No known joins": "אין צירופים ידועים",
    "Only confirmed public joins are shown": "מוצגים רק צירופים ציבוריים מאומתים",
    # Joins panel (cross-links into the Lab)
    "Find Joins in the Joins Lab": "איתור צירופים במעבדת הצירופים",
    "Go to Joins Lab to find more joins": "עברו למעבדת הצירופים לאיתור צירופים נוספים",
    "Find more joins": "איתור צירופים נוספים",

    # --- Refused star shapes and short star words (shared/responsa_match.py) ---
    "(searching {} expanded terms + {} patterns)": "(מחפש {} ביטויים מורחבים + {} תבניות)",
    "patterns": "תבניות",
    # --- Matches across pages not searched (shared/search_engine.py) ---
    "Matches across a page break with more than {k} words on one side of it "
    "were not searched (a query with *).":
        "התאמות שעוברות מעמוד לעמוד ובהן יותר מ-{k} מילים בצד אחד של המעבר "
        "לא נחפשו (שאילתא עם *).",
    "Matches that run across pages were not searched: a query with * reached {n:,} shelfmarks, more than the {limit:,} that can be read in time.": "התאמות שעוברות בין עמודים לא נחפשו: שאילתא עם * הגיעה ל-{n:,} מספרי מדף, יותר מ-{limit:,} שאפשר לקרוא בזמן סביר.",
    "Matches across a page break could not be searched; the list may be incomplete.":
        "לא ניתן היה לחפש התאמות שעוברות מעמוד לעמוד; ייתכן שהרשימה חסרה.",
    "A * alone, or a word made only of *s, matches every word. "
    "For any one word, use a gap such as [1].":
        "כוכבית לבדה, או מילה שכולה כוכביות, מתאימה לכל מילה. "
        "למילה אחת כלשהי השתמשו במרווח, למשל [1].",
    "A word with * holds letters only: a * never reaches past a space or punctuation. "
    "Write the punctuation as a separate word, or leave it out.":
        "מילה עם כוכבית מכילה אותיות בלבד: כוכבית אינה עוברת רווח או סימן פיסוק. "
        "כתבו את סימן הפיסוק כמילה נפרדת, או השמיטו אותו.",
    "A * word with only one or two letters of its own matches very many words: "
    "the list may be cut short (N+).":
        "מילה עם כוכבית ובה רק אות אחת או שתיים משלה מתאימה למילים רבות מאוד: "
        "הרשימה עשויה להיקטע (N+).",
    "This query is too long for Advanced search. Use fewer or shorter words "
    "(Parallels Search takes a longer passage).":
        "השאילתא ארוכה מדי לחיפוש מתקדם. השתמשו במילים מעטות או קצרות יותר "
        "(חיפוש מקבילות מקבל קטע ארוך יותר).",

    # --- Explosion guard warnings ---
    "Variant mode downgraded to basic (30 pairs)": "מצב וריאנטים הורד לרמה בסיסית (30 זוגות)",
    "Spelling variants disabled": "וריאנטים כתיביים בוטלו",
    "Judeo-Arabic expansion disabled": "הרחבת ערבית-יהודית בוטלה",
    "Plene/defective expansion disabled": "הרחבת מלא/חסר בוטלה",
    "Grammatical suffix expansion disabled": "הרחבת סיומות דקדוקיות בוטלה",
    "Grammatical prefix expansion disabled": "הרחבת קידומות דקדוקיות בוטלה",
    "Query exceeds the limit of {limit} expanded terms (estimated {count} terms). "
    "Please simplify your query by using fewer OR-group alternatives or "
    "removing the # (grammatical prefixes) modifier from some terms.":
        "השאילתא חורגת ממגבלת {limit} מונחים מורחבים (כ-{count} מונחים). "
        "אנא פשט את השאילתא על ידי הפחתת חלופות בקבוצות OR או "
        "הסרת הסימן # (קידומות דקדוקיות) ממונחים מסוימים.",

    # --- What's New notifications ---
    # v8.0.0 — Joins Lab & enhanced Local Library
    "v8.0: Joins Lab — hunt physical joins, plus an expanded Local Library: more file types and Composition Search (desktop app)": "v8.0: מעבדת צירופים — איתור צירופים פיזיים, והרחבת החיפוש בקבצים מקומיים לסוגי קבצים נוספים וגם לחיפוש חיבורים (אפליקציית שולחן העבודה)",
    "New: Joins Lab for hunting physical joins, plus an expanded Local Library — more file types and Composition Search": "חדש: מעבדת צירופים לאיתור צירופים פיזיים, והרחבת החיפוש בקבצים מקומיים לסוגי קבצים נוספים וגם לחיפוש חיבורים",
    "Joins Lab — a dedicated workspace for hunting physical joins: pin a fragment as the anchor, build a line-by-line query for the joining fragment, and triage candidates Yes / Maybe / No.": "מעבדת צירופים — מרחב עבודה ייעודי לאיתור צירופים פיזיים: קביעת קטע כעוגן, בניית שאילתה שורה-אחר-שורה לטקסט הצפוי בקטע המצורף, ומיון המועמדים (כן / אולי / לא).",
    "Visual Similarity is built into the Lab — surface fragments that look alike, alone or combined with a text query.": "דמיון חזותי משולב במעבדה — הצגת קטעים הדומים חזותית, לבד או בשילוב עם שאילתת טקסט.",
    "Composition Search now runs over your Local Library too, and My Library searches more file types: xlsx, CSV, HTML.": "ניתן לבצע גם חיפוש חיבורים בספרייה המקומית, וכן לחפש בסוגי קבצים נוספים: xlsx, csv, html",
    # v8.1.0 — Telemetry & API enhancements
    "New: Experiment with GenizahSearch using AI tools and the public API.": "חדש: התנסו ב‑GenizahSearch בעזרת כלי בינה מלאכותית וה‑API הציבורי.",
    "Use the Claude skill to intelligently search for phrases or parallels and surface images and information — you can also point other AI engines, including local ones, at the same skill. See Help → Public API & AI Tools.": "השתמשו בסקיל של קלוד כדי לחפש באופן חכם ביטויים או מקבילות ולהציג תמונות ומידע; תוכלו להפנות גם מנועי בינה מלאכותית מקומיים אחרים לסקיל זה. ראו עזרה ← ממשק API וכלי בינה מלאכותית.",
    "A public HTTP/JSON API (POST /api/search, POST /api/parallels, GET /api/browse) gives programmatic access to the corpus, documented by an OpenAPI schema.": "ממשק HTTP/JSON ציבורי (POST /api/search, POST /api/parallels, GET /api/browse) מספק גישה תכנותית לקורפוס, עם סכמת OpenAPI.",
    "Data collection — with your consent, the app can collect general usage data and crash reports, without compromising the privacy of your searches or your personal data, to help improve the app.": "איסוף נתונים — בהסכמתכם, ניתן לאפשר לתוכנה לאסוף נתונים כלליים על דרך השימוש שלכם ועל נתוני קריסה, בלי לפגוע בפרטיות החיפושים שלכם או המידע האישי שלכם, לצורך שיפור התוכנה.",
    # v8.2.0 — Web Joins Lab, FGP transcriptions & Hebrew/Judeo-Arabic search
    "New features: Friedberg (FGP) transcriptions are now available; search now finds Judeo-Arabic letters with an upper dot, without typing the dot; and the Joins Lab is now on the web too — give it a try!": "תכונות חדשות: תעתיקי פרידברג (FGP) זמינים כעת; החיפוש שופר ומאפשר מציאה של אותיות בערבית-יהודית עם נקודה עליונה, בלי להקליד אותה; ומעבדת צירופים זמינה גם באתר - מוזמנים לנסות אותה!",
    "New features: Friedberg (FGP) transcriptions are now available in the app; and search is improved — it now finds Judeo-Arabic letters with an upper dot (without typing it) and words attached to punctuation, including searches in My Library.": "תכונות חדשות: תעתיקי פרידברג (FGP) זמינים כעת באפליקציה; והחיפוש שופר - מוצא כעת אותיות בערבית-יהודית עם נקודה עליונה (בלי להקליד אותה) ומילים הצמודות לסימני פיסוק, גם בחיפוש בספרייה שלי.",
    "Friedberg Genizah Project (FGP) transcriptions are now available as a selectable source in the version chooser, shown on the matching manuscript image.": "תעתיקי פרויקט הגניזה של פרידברג (FGP) זמינים כעת כמקור נבחר בבורר הגרסאות, ומוצגים על גבי תמונת כתב היד המתאימה.",
    "Search is improved: it now finds words attached to punctuation (searching \"בסגן\" also finds \"בסגן,\") and Judeo-Arabic letters written with an upper dot (without typing the dot). In My Library this works automatically — the index rebuilds itself.": "החיפוש שופר: מאתר כעת מילים הצמודות לסימני פיסוק (חיפוש \"בסגן\" מאתר גם \"בסגן,\") ואותיות בערבית-יהודית עם נקודה עליונה (בלי להקליד אותה). בספרייה שלי השיפור פועל אוטומטית — האינדקס נבנה מחדש מעצמו.",
    "Recommended: to enjoy the improved search on the Genizah corpus too — especially for Judeo-Arabic texts — rebuild your Genizah index from Settings, via \"Build / Rebuild Index\". It's a one-time action, and highly recommended.": "מומלץ: כדי ליהנות מהחיפוש המשופר גם בקורפוס הגניזה — ובמיוחד בטקסטים בערבית-יהודית — בנו מחדש את אינדקס הגניזה דרך ההגדרות, בכפתור \"בנה / בנייה מחדש של אינדקס\". זוהי פעולה חד-פעמית, ומומלצת בחום.",
    "Responsa search operators — # (prefixes/suffixes), * (wildcard), % (plene/defective) and (א/ב) alternation — now work when searching My Library.": "אופרטורים של חיפוש שו״ת — # (תחיליות/סופיות), * (תו כללי), % (כתיב מלא/חסר) וחלופות (א/ב) — פועלים כעת גם בחיפוש בספרייה שלי.",
    # v8.4.0 — Dual-mode library filter (Show-only / Hide)
    "New: choose Show only or Hide for the library filter — on Search, Browse, and now Parallels — with live per-library counts, sorting, and type-to-find. Give it a try!": "חדש: בסינון לפי ספרייה אפשר עכשיו לבחור בין 'הצג רק' ל'הסתר' — בחיפוש, בקטלוג, ועכשיו גם במקבילות — עם מונה כתבי יד לכל ספרייה (מתעדכן בזמן אמת), מיון וחיפוש מהיר בהקלדה. מוזמנים לנסות!",
    # v8.4.0 — Desktop What's New (bar + dialog bullets)
    "New: the library filter now has two modes — Show only or Hide — with live per-library counts, sort, and type-to-find in Browse by Identification.": "חדש: לסינון לפי ספרייה נוספו שני מצבים — 'הצג רק' או 'הסתר' — עם מונה כתבי יד לכל ספרייה, מיון וחיפוש מהיר בהקלדה, ב'עיון לפי זיהוי'.",
    "Show only or Hide: the 'Browse by Identification' library filter now has two modes — show only the libraries you pick, or hide them. In Hide mode a newly-appearing library stays visible unless you've hidden it, and your choice is remembered.": "'הצג רק' או 'הסתר': לסינון הספריות ב'עיון לפי זיהוי' נוספו שני מצבים — הצגת רק הספריות שבחרת, או הסתרתן. במצב 'הסתר' ספרייה שמופיעה מחדש נשארת גלויה אלא אם הסתרת אותה, והבחירה נשמרת.",
    "Per-library counts: each library shows how many manuscripts it holds, updating live as you toggle the PGP and scholarly-edition filters.": "מונה כתבי יד לכל ספרייה: לצד כל ספרייה מוצג מספר כתבי היד שברשותה, והוא מתעדכן בזמן אמת כשמפעילים את סינוני ה-PGP והמהדורות המדעיות.",
    "Sort and type-to-find: sort the library list by count or A–Z, and type to filter it. Each row shows its English code (e.g. CUL) in both the Hebrew and English interface.": "מיון וחיפוש מהיר בהקלדה: אפשר למיין את רשימת הספריות לפי מספר או לפי א-ב, ולסנן אותה בהקלדה. לצד כל ספרייה מוצג הקוד האנגלי שלה (למשל CUL) גם בממשק העברי וגם באנגלי.",
    # v8.3.0 — Library filter, Space-scroll, Joins Lab viewers
    "New features: filter your search results and the catalog by holding library; press Space to page through results; and the Joins Lab viewers gained rotate and fullscreen. Give it a try!": "תכונות חדשות: אפשר לסנן את תוצאות החיפוש ואת הקטלוג לפי ספרייה; ללחוץ על מקש הרווח כדי לדפדף בתוצאות; ומציגי התמונות במעבדת הצירופים קיבלו סיבוב ותצוגת מסך מלא. מוזמנים לנסות!",
    "New features: filter the catalog by library, press Space to page through search results, and rotate / view images fullscreen in the Joins Lab.": "תכונות חדשות: סינון הקטלוג לפי ספרייה, דפדוף בתוצאות החיפוש בעזרת מקש הרווח, וסיבוב ותצוגת מסך מלא של תמונות במעבדת הצירופים.",
    "Filter by library: the 'Browse by Identification' catalog now has a library filter — narrow results to Cambridge, JTS, Oxford, and other holding libraries.": "סינון לפי ספרייה: בקטלוג 'עיון לפי זיהוי' נוסף סינון לפי ספרייה — אפשר לצמצם את התוצאות לקיימברידג', JTS, אוקספורד וספריות נוספות.",
    "Press Space to page down through search results (Shift+Space to page up), unless a result control is focused.": "לחיצה על מקש הרווח מדפדפת מטה בתוצאות החיפוש (Shift+רווח מדפדף מעלה), אלא אם הפוקוס נמצא על אחת הפעולות שבתוצאה.",
    "Joins Lab improvements: rotate and fullscreen in the anchor and Compare viewers, the web's full set of search modes (Exact, Variants, Fuzzy, Regex, Responsa), inline search options, a Stop button, and candidate export to Excel.": "שיפורים במעבדת הצירופים: סיבוב ותצוגת מסך מלא במציגי העוגן וההשוואה, כל מצבי החיפוש של גרסת האתר (מדויק, וריאנטים, מקורב, ביטוי רגולרי, שו״ת), אפשרויות חיפוש מוטמעות, כפתור עצירה, וייצוא מועמדים לאקסל.",
    "More resilient image loading: an outage of the National Library's image servers no longer stalls loading of images from other libraries.": "טעינת תמונות עמידה יותר: תקלה בשרתי התמונות של הספרייה הלאומית כבר לא תתקע טעינת תמונות מספריות אחרות.",
    "v7.15: PDF page images and Hebrew text fixes in My Library (desktop)": "גרסה 7.15: תמונות עמודי PDF ותיקוני טקסט עברית ב\"הספרייה שלי\" (אפליקציית שולחן עבודה)",
    "v7.15: PDF page images in My Library, Hebrew text fixes, and a new Re-index All button": "גרסה 7.15: תמונות עמודי PDF ב\"הספרייה שלי\", תיקוני טקסט עברית, וכפתור 'אנדקס מחדש הכל'",
    "PDF page image in My Library: a LOCAL PDF search result now shows the original PDF page alongside the extracted text. Navigation between results and pages syncs the image automatically.": "תמונות עמודי PDF ב\"הספרייה שלי\" — תוצאת חיפוש בקובץ PDF מקומי מציגה כעת את עמוד ה-PDF המקורי לצד הטקסט שחולץ. הניווט בין תוצאות ובין עמודים מסנכרן את התמונה אוטומטית.",
    "Hebrew text extraction quality: two bugs that hurt search in Hebrew books are fixed — left-to-right word order is now correct, and fragmented text (single word or punctuation per line) joins back into continuous paragraphs.": "שיפור איכות חילוץ טקסט עברי — תוקנו שני באגים שפגעו בחיפוש בספרים עבריים: סדר מילים שמאל-לימין הפך לעברית, וקטעי טקסט מקוטעים (מילה או סימן פיסוק לשורה) מתאחדים שוב לפסקאות רציפות.",
    "To apply the fixes to an existing library, click \"Re-index All\" in the My Library tab.": "כדי להחיל את התיקונים על ספרייה קיימת, לחצו על \"אנדקס מחדש הכל\" בלשונית \"הספרייה שלי\".",
    # v7.16 What's New — bar + dialog (Hebrew PDF Text Quality)
    "Improved text processing in My Library — click Re-index All to enjoy the improvement": "שיפור בעיבוד טקסטים מ'הספרייה שלי' - לחצו על אנדקס מחדש הכול כדי ליהנות מן השיפור",
    "Hebrew text from PDF files in My Library is now processed so that letter-spacing used for emphasis no longer splits words into separate pieces.": "טקסטים עבריים מקובצי פדף מעובדים כך שריווח בין אותיות לשם הדגשה אינו מפריד אותן למילים נפרדות",
    "Improved handling of maqaf hyphens and numbers.": "תיקון בעיבוד של מקפים ומספרים",
    "To apply the improvement to your existing library, click \"Re-index All\" in the My Library tab.": "כדי להחיל את השיפור על הספרייה הקיימת, לחצו על \"אנדקס מחדש הכל\" בלשונית \"הספרייה שלי\"",
    "Catalog Browse: browse manuscripts by domain hierarchy, author, or work title with combined filtering and free text search":
        "עיון לפי זיהוי: עיון בכתבי יד לפי היררכיית תחומים, מחבר או כותרת יצירה עם סינון משולב וחיפוש טקסט חופשי",
    "Cross-links: domain and author labels on browse pages link directly to catalog browse filtered by that value":
        "קישורים צולבים: תוויות תחום ומחבר בעמודי עיון מקשרות ישירות לעיון בקטלוג המסונן לפי אותו ערך",
    "New: Catalog browse by domain, author, and work with free text filter and cross-links":
        "חדש: עיון בקטלוג לפי תחום, מחבר ויצירה עם סינון טקסט חופשי וקישורים צולבים",
    "Composition Search UX: elapsed timer, cancel with partial results, printed badge and filter":
        "חיפוש מקבילות: טיימר, ביטול עם תוצאות חלקיות, תגית וסינון דפוס",
    "Session Persistence: search state saved and restored across restarts, search history dropdown in search bar":
        "שמירת מצב: מצב חיפוש נשמר ומשוחזר בין הפעלות, תפריט היסטוריית חיפושים בשורת החיפוש",
    "Desktop Notifications: taskbar flash on search completion, sleep prevention, copy context menu":
        "התראות שולחן עבודה: הבהוב בשורת המשימות בסיום חיפוש, מניעת שינה, תפריט העתקה",
    "Hebrew Library Names: full Hebrew names for all library codes":
        "שמות ספריות בעברית: שמות עבריים מלאים לכל קודי הספריות",
    "New: Session persistence, search history dropdown, composition UX improvements, desktop notifications, Hebrew library names":
        "חדש: שמירת מצב, תפריט היסטוריית חיפושים, שיפורי חיפוש מקבילות, התראות שולחן עבודה, שמות ספריות בעברית",
    "Session persistence, search history dropdown, composition UX improvements, desktop notifications, Hebrew library names":
        "שמירת מצב, תפריט היסטוריית חיפושים, שיפורי חיפוש מקבילות, התראות שולחן עבודה, שמות ספריות בעברית",
    "Focused search by manuscript properties (domain, author, work, date, material), catalog & metadata translations (Hebrew/English)":
        "חיפוש ממוקד לפי מאפייני כתב יד (תחום, מחבר, יצירה, תאריך, חומר), תרגומי קטלוג ומטא-נתונים (עברית/אנגלית)",
    "Focused search by manuscript properties (domain, author, work, date, material), catalog & metadata translations (Hebrew/English), line-boundary search for join detection":
        "חיפוש ממוקד לפי מאפייני כתב יד (תחום, מחבר, יצירה, תאריך, חומר), תרגומי קטלוג ומטא-נתונים (עברית/אנגלית), חיפוש לפי גבולות שורה לזיהוי צירופים",
    "New: Focused search by manuscript properties, catalog & metadata translations, line-boundary search for join detection":
        "חדש: חיפוש ממוקד לפי מאפייני כתב יד, תרגומי קטלוג ומטא-נתונים, חיפוש לפי גבולות שורה לזיהוי צירופים",
    "Fragment Puzzle — create composite images of manuscript fragments that form a single document. Edit, share, and export.":
        "פאזל קטעים — צרו תמונת תצרף של כמה קטעי כתבי יד המהווים מסמך אחד. ערכו, שתפו ויצאו.",
    "38,673 new Genizah manuscripts added — images and metadata for fragments without transcriptions. 255K+ records across 52 libraries.":
        "נוספו 38,673 כתבי יד חדשים מהגניזה — תמונות ומטא-נתונים לקטעים ללא תעתיקים. 255K+ רשומות מ-52 ספריות.",
    "38,673 new Genizah manuscripts added — images and metadata for fragments without transcriptions. 255,615 records across 52 libraries.":
        "נוספו 38,673 כתבי יד חדשים מהגניזה — תמונות ומטא-נתונים לקטעים ללא תעתיקים. 255,615 רשומות מ-52 ספריות.",
    "7 new library collections: Solomon Halberstam, Reinach, Vatican, Central Archives, JC Mainz, Corwin, Mehlman.":
        "7 אוספי ספריות חדשים: שלמה הלברשטם, ריינך, הוותיקן, הארכיון המרכזי, קהילת מיינץ, קורווין, מהלמן.",
    "Search by shelfmark or title now finds manuscripts even without transcription text — with images and scholarly catalog data.":
        "חיפוש לפי מספר מדף או כותרת מוצא כעת כתבי יד גם ללא תעתיקים — עם תמונות ונתוני קטלוג.",
    "Shelfmark normalization: Yevr/Halper aliases for cross-collection search compatibility.":
        "נרמול סימני מדף: כינויי Yevr/Halper לתאימות חיפוש בין אוספים.",
    "New: Manuscript measurements — dimensions, margins, line counts & material via Measurements button in browse. 400K bibliography duplicates removed.":
        'חדש: מידות פיזיות של כתבי יד — מידות, שוליים, שורות וחומר בלחצן ייעודי בעיון. 400 אלף כפילויות ביבליוגרפיות הוסרו.',
    "Manuscript measurements — new Measurements button in browse shows physical dimensions, margins, writing area, line counts, text density and material for 231K manuscripts.":
        'מידות כתבי יד — לחצן "מידות" חדש בעיון מציג מידות פיזיות, שוליים, שטח כתיבה, מספר שורות, צפיפות טקסט וחומר עבור 231 אלף כתבי יד.',
    "Bibliography cleanup — removed over 400,000 duplicate entries (48% reduction) for cleaner scholarly references.":
        "ניקוי ביבליוגרפיה — הוסרו למעלה מ-400 אלף רשומות כפולות (הפחתה של 48%), להצגה נקייה יותר של מקורות מדעיים.",
    "55,000 new Hebrew translations — English catalog free descriptions now available in Hebrew via Dicta Translation.":
        "55 אלף תרגומים חדשים לעברית — תיאורים חופשיים מהקטלוג זמינים כעת בעברית באמצעות דיקטה תרגום.",
    "Desktop stability — fixed crash when rapidly navigating between manuscripts in the browse tab.":
        "יציבות שולחן העבודה — תוקנה קריסה בניווט מהיר בין כתבי יד בלשונית העיון.",
    "Focused Search: filter manuscripts by domain, author, work, date, and material before searching":
        "חיפוש ממוקד: סינון כתבי יד לפי תחום, מחבר, יצירה, תאריך וחומר לפני החיפוש",
    "Catalog & Metadata Translations: Hebrew/English translations for titles, descriptions, and catalog data via Dicta Translation":
        "תרגומי קטלוג ומטא-נתונים: תרגומים עברית/אנגלית לכותרות, תיאורים ונתוני קטלוג באמצעות תרגום דיקטה",
    "Line-Boundary Search: find words at start/end of lines or text for join detection. Requires index rebuild.":
        "חיפוש לפי גבולות שורה: מציאת מילים בתחילת/סוף שורות או טקסט לזיהוי צירופים. דורש בניית אינדקס מחדש.",

    # --- Feature discovery hints ---
    "Try the Responsa-project style search mode!": "נסו את מצב חיפוש בסגנון פרויקט השו\"ת!",
    "Try the Tabular Search!": "נסו את החיפוש הטבלאי!",

    # --- Domain Filter ---
    "Filter by domains": "סנן לפי תחומים",
    "Filter by Domain": "סנן לפי תחום",
    "Domains": "תחומים",
    "domains excluded": "תחומים הוחרגו",
    "Search domains:": "חפש תחומים:",
    "Type to filter...": "הקלד לסינון...",
    "Uncheck All": "בטל הכל",
    "Select None": "בטל בחירה",
    "Showing all domains": "מציג את כל התחומים",
    "Excluding": "מחריג",
    "domains": "תחומים",
    "Uncategorized": "ללא סיווג",
    "Subject Domains": "תחומי נושא",
    "Filter results by subject domain": "סנן תוצאות לפי תחום נושא",
    "excluded": "מוחרגים",
    "Filter results by subject domain (post-search)": "סנן תוצאות לפי תחום (לאחר חיפוש)",
    "Filter by Subject Domain": "סנן לפי תחום נושא",
    "Run a search first to see domain options.": "בצע חיפוש תחילה כדי לראות אפשרויות תחום.",

    # --- Bibliography Split ---
    "Article": "מאמר",
    "Article/Title": "מאמר/כותרת",
    "Vol.": "כרך",
    "Reference": "הפניה",
    "Filter references...": "סנן הפניות...",
    "Has Transcription": "יש העתקה",
    "Has Translation": "יש תרגום",
    "Has Image": "יש תמונה",
    "Transcription": "העתקה",
    "Year": "שנה",
    "Filter by author, title...": "סנן לפי מחבר, כותרת...",
    "Bibliography FJMS": "ביבליוגרפיה פרידברג",
    "Bibliography Ktiv": "ביבליוגרפיה כתיב",
    "Bib. FJMS": "ביבל' פרידברג",
    "Bib. Ktiv": "ביבל' כתיב",
    # /browse, under the image, when the NLI record and image list came from the
    # copies kept on disk because NLI could not answer (shared/nli_metadata_store.py)
    "Catalogue details from {date}": "פרטי הקטלוג מתאריך {date}",
    "Catalog rec.": "קטלוגים",
    "Catalog": "קטלוג",
    "Discussion": "דיון",
    "Mentioned": "איזכור",
    "Open in KTIV": "פתח בכתיב",
    "Image": "תמונה",
    "Partial": "חלקית",
    "Full": "מלאה",
    "Records per page": "רשומות לעמוד",
    "col_D": "ד",
    "col_T": "ע",
    "col_S": "ר",
    "col_I": "מ",

    # --- Measurements Dialog ---
    "Measurements": "מידות",
    "No measurement data available": "אין נתוני מידות זמינים",
    "Catalog Dimensions": "מידות קטלוג",
    "Computed Dimensions": "מידות מחושבות",
    "Physical Measurements": "מידות פיזיות",
    "Page Size": "גודל עמוד",
    "Written Area": "שטח כתיבה",
    "Margins": "שוליים",
    "Text Density": "צפיפות טקסט",
    "Size Category": "קטגוריית גודל",
    "per 10cm": 'ל-10 ס"מ',
    "Width": "רוחב",
    "Height": "גובה",
    "Inner": "פנימי",
    "DPI Quality": "איכות DPI",
    "Grid calibrated": "מכויל רשת",
    "Ruler only": "סרגל בלבד",
    "Fragment Dimensions (no text block)": "מידות הקטע (ללא גוש טקסט)",
    "Incomplete fragment": "קטע חלקי",
    "Line Height": "גובה שורה",
    "Fragment": "קטע",
    "Images": "תמונות",
    "avg": "ממוצע",
    "total": "סה״כ",
    "with text": "עם טקסט",
    "blank": "ריק",
    # Measurement filter labels
    "Material (measured)": "חומר",
    "Density": "צפיפות",
    "Min": "מינ'",
    "cm": 'ס"מ',
    "mm": 'מ"מ',
    "Paper": "נייר",
    "Vellum": "קלף",
    "Papyrus": "פפירוס",
    "Mix": "מעורב",
    "Wood": "עץ",
    "Width (cm)": 'רוחב (ס"מ)',
    "Height (cm)": 'גובה (ס"מ)',
    "Line Height (mm)": 'גובה שורה (מ"מ)',

    # --- Metadata Enrichment ---
    "Bibliography References": "הפניות ביבליוגרפיות",
    "Catalog References": "הפניות קטלוגיות",
    "Scholarly Sources": "מקורות מדעיים",
    "Collection & Storage": "אוסף ואחסון",

    # --- FJMS Catalog ---
    "FJMS Catalog": "קטלוג FJMS",
    "Content Identification": "זיהוי תוכן",
    "Copy Date": "תאריך העתקה",
    "Place": "מקום",
    "identifications": "זיהויים",
    "Catalog Records": "מידע קטלוגי",
    "Running Title": "כותרת רצה",
    "Free Description": "תיאור חופשי",
    "Script Type": "סוג כתב",
    "Script Style": "סגנון כתב",
    "Vocalization": "ניקוד",
    "Physical Status": "מצב פיזי",
    "Number of Folios": "מספר דפים",
    "Number of Bifolios": "מספר ביפוליו",
    "Number of Columns": "מספר טורים",
    "Number of Lines": "מספר שורות",
    "Script Place": "מקום כתב",

    # --- Catalog Dialog Sections ---
    "Shelfmark Description": "תיאור מספר מדף",
    "Content Description": "תיאור תוכן",
    "Script Description": "תיאור כתב",
    "Format Description": "תיאור פורמט",
    "Miscellaneous": "שונות",
    "Inner Size": "גודל פנימי",
    "No catalog data available": "אין נתוני קטלוג זמינים",
    "Scholarly Description": "תיאור מדעי",
    "Detailed Content": "תוכן מפורט",
    "Mentions": "אזכורים",
    "Personalities": "אישים",
    "Places": "מקומות",
    "Creations": "יצירות",
    "Dates": "תאריכים",
    "Groups": "קבוצות",

    # --- Compact Mode ---
    "Compact": "צמצם",
    "Expand": "הרחב",

    # --- Catalog Browse (Desktop & Web) ---
    "Browse by Shelfmark": "עיון לפי מספר מדף",
    "Browse by Identification": "עיון לפי זיהוי",
    "Domains, authors & works": "תחומים, מחברים וחיבורים",
    "Authors": "מחברים",
    "Work / Title": "חיבור / כותרת",
    "Search authors...": "חיפוש מחברים...",
    "Search works...": "חיפוש חיבורים...",
    "Previous": "הקודם",
    "Next": "הבא",
    "Domain": "תחום",
    "Identification": "זיהוי",
    "Date": "תאריך",
    "No results": "אין תוצאות",
    "Unclassified": "לא מסווג",
    "Browse the manuscript corpus by scholarly domain classifications, author attributions, and work identifications.": "עיון בקורפוס כתבי היד לפי סיווגי תחום מדעיים, שיוכי מחבר וזיהויי חיבורים.",
    "Text Preview": "תצוגה מקדימה",
    "10th": "10",
    "11th": "11",
    "12th": "12",
    "13th": "13",
    "14th": "14",
    "15th": "15",
    "16th": "16",
    "16-19": "16-19",
    "Text Filter": "סינון טקסט",
    "Catalog description": "תיאור בקטלוג",
    "Type term, press Enter": "הקלד מונח, לחץ Enter",
    "containing": "מכיל",
    "at least one of": "לפחות אחד מ",
    "excluding": "ללא",
    "or": "או",
    "ALL": "כל",
    "ANY": "אחד מ-",
    "NOT": "ללא",
    "Must contain ALL terms": "חייב להכיל את כל המונחים",
    "Must contain at least ONE term": "חייב להכיל לפחות מונח אחד",
    "Must NOT contain the term": "לא יכיל את המונח",

    # --- Search UX & Composition Polish ---
    # Timer / progress
    "Search completed in": "החיפוש הושלם בתוך",
    "chunks": "מקטעים",
    "chunks searched": "מקטעים נסרקו",
    "searching": "מחפש",
    "expanded terms": "ביטויים מורחבים",
    # Cancel / partial results
    "Partial results": "תוצאות חלקיות",
    "no results yet": "אין תוצאות עדיין",
    # Excluded section
    "Excluded Results": "תוצאות שהוחרגו",
    # Printed filter
    "Printed": "דפוס",
    "Filter Printed": "סנן דפוסים",
    "Showing all": "מציג הכל",
    "Hiding printed": "מסתיר דפוסים",
    "Only printed": "דפוסים בלבד",
    # Library filter (dual-mode)
    # Single consistent base label in neutral state; active states use Showing/Hiding.
    "Filter by library": "סינון לפי ספרייה",
    "Filter results by library": "סינון התוצאות לפי ספרייה",
    # Dual-mode dialog labels and button states.
    # EN key + HE value so Hebrew UI does not fall back to English.
    "Hiding": "מסתיר",
    # Pluralized library/libraries noun on filter button (EN+HE).
    # Format templates — call .format(shown=N, total=M) or .format(n=N) after tr().
    # Keys ARE the English template text (tr() in 'en' mode returns the key itself).
    # HE word-order for hide: singular is noun-then-number (ספרייה {n}), plural is number-then-noun.
    "Showing {shown}/{total} library": "מציג {shown}/{total} ספרייה",
    "Showing {shown}/{total} libraries": "מציג {shown}/{total} ספריות",
    "Hiding {n} library": "מסתיר ספרייה {n}",
    "Hiding {n} libraries": "מסתיר {n} ספריות",
    "Show only selected": "הצג רק נבחרות",
    "Hide selected": "הסתר נבחרות",
    "Search libraries...": "חיפוש ספריות...",
    # Catalog→parallels handoff drops library (parallels can't scope by it)
    "Library filter is not applied to parallel search": "מסנן הספרייה אינו חל על חיפוש מקבילות",
    "Library filter": "מסנן ספרייה",
    # Both capitalisations, deliberately. The dialog's "show the rest of the
    # libraries" expander calls tr('All libraries') (sentence case) in
    # web/pages/{parallels,search,catalog_browse}.py, but only the title-case
    # key existed -- so the summary line rendered in English on an otherwise
    # Hebrew page, in all three. Nothing calls tr('All Libraries') today;
    # it is kept because a lookup miss is silent (tr falls back to the key),
    # so dropping it would risk re-opening the same class of bug for the
    # cost of one line.
    "All libraries": "כל הספריות",
    "All Libraries": "כל הספריות",
    "Libraries": "ספריות",
    # Dialog (title-case dialog header + hint)
    "Filter by Library": "סינון לפי ספרייה",
    "Select at least one library, or check all to clear the filter": "יש לבחור לפחות ספרייה אחת, או לסמן הכל כדי לבטל את הסינון",
    # PGP filter
    "Filter PGP": "סנן PGP",
    "Has PGP": "PGP בלבד",
    "No PGP": "ללא PGP",
    "Only PGP": "PGP בלבד",
    "Hiding PGP": "ללא PGP",
    "Filter by PGP coverage": "סנן לפי כיסוי PGP",
    "Filter scholarly transcriptions": "סנן תעתיקים מדעיים",
    "Has scholarly transcription": "תעתיק מדעי",
    "No scholarly transcription": "ללא תעתיק מדעי",
    "Reset filters": "נקה סינונים",
    "Prints": "דפוסים",
    "Without prints": "ללא דפוסים",
    "Show every result again: clear the result filters": "הצג שוב את כל התוצאות: נקה את סינוני התוצאות",
    "Filter by whether the result's page has a scholarly transcription": "סינון לפי קיומו של תעתיק מדעי לעמוד התוצאה",
    # Catalog browse availability filters
    "Filter by availability": "סינון לפי זמינות",
    "Filter Scholarly Transcriptions": "סנן לפי תעתיק מדעי",
    "Has Scholarly Transcription": "יש תעתיק מדעי",
    "No Scholarly Transcription": "אין תעתיק מדעי",
    "Filter by PGP information": "סנן כתבי יד לפי מידע PGP",
    "Filter by scholarly transcription (PGP or FGP edition)":
        "סנן לפי תעתיק מדעי (מהדורת PGP או FGP)",
    # Composition / parallels min-chunks
    "Min. chunk matches": "מינ' התאמות מקטע",
    # Desktop search status strings
    "Showing {} of {} results": "מציג {} מתוך {} תוצאות",
    # The Search tab's results line, above the table (desktop/search_results_line.py).
    "{} results": "{} תוצאות",
    "1 result": "תוצאה אחת",
    "(searching {} expanded terms)": "(מחפש {} ביטויים מורחבים)",
    "(filtering {} domains)": "(מסנן {} תחומים)",
    "Nothing to export: every result in the table is hidden by a filter or an exclusion.":
        "אין מה לייצא: כל התוצאות בטבלה מוסתרות בסינון או בהחרגה.",
    "Load more results ({} not loaded)": "טען תוצאות נוספות ({} לא נטענו)",
    # Desktop-specific strings
    "Min chunks: ": "מינ' מקטעים: ",
    "Minimum chunk matches per manuscript": "מינימום התאמות מקטע לכתב יד",
    "Printed material (not handwritten manuscript)": "חומר דפוס (לא כתב יד)",
    # Excluded section reason sub-headers
    "Found in source text": "נמצא בטקסט המקור",
    "High frequency": "תדירות גבוהה",
    # Session persistence
    "Session Persistence": "שמירת מצב",
    "Saved work and search history": "שמירת העבודה והיסטוריית החיפוש",
    "Keep the state of your work for later": "שמירת מצב העבודה להמשך",
    "Keeps searches, filters and where you are reading for your next visit": "לשמירת החיפושים, המסננים ומצב הקריאה לקראת הביקור הבא",
    "Recent searches kept": "מספר החיפושים האחרונים לשמירה",
    "Search and Parallels Search each keep their own list": "לחיפוש ולחיפוש המקבילות יש רשימה נפרדת",
    "Session restored": "המצב שוחזר",
    "Restoring previous session...": "משחזר מצב קודם...",
    "Save and restore search state across restarts": "שמור ושחזר מצב חיפוש בין הפעלות",
    "Search History": "היסטוריית חיפוש",
    "No search history": "אין היסטוריית חיפוש",
    "Search restored from history": "חיפוש שוחזר מהיסטוריה",
    "Clear all": "נקה הכל",
    "Recent searches — click to restore": "חיפושים אחרונים — לחץ לשחזור",
    "Clear search history": "ניקוי היסטוריית החיפוש",
    "Delete this entry": "מחק רשומה זו",
    "Clear all history": "נקה את כל ההיסטוריה",
    "Clear History": "ניקוי היסטוריה",
    "Clear all search history?": "לנקות את כל היסטוריית החיפוש?",
    "Resume Search": "חידוש חיפוש",
    "History Limit:": "מגבלת היסטוריה:",
    "Maximum search history entries per type": "מספר מרבי של רשומות היסטוריה לכל סוג חיפוש",
    "Last Searches": "חיפושים אחרונים",
    "Recent searches": "חיפושים אחרונים",
    "{count} results": "{count} תוצאות",
    "Restore State:": "שחזור מצב:",
    "Ask": "שאל",
    "Always": "תמיד",
    "Never": "אף פעם",
    "Whether to restore previous search state on startup": "האם לשחזר מצב חיפוש קודם בהפעלה",
    "Restore State": "שחזור מצב",
    "Restore previous search state?": "לשחזר מצב חיפוש קודם?",
    "Don't ask me again": "אל תשאל אותי שוב",
    "Yes": "כן",
    "No": "לא",

    # Notification & Copy
    "Desktop Notifications": "התראות שולחן עבודה",
    "Flash taskbar when search completes while app is in background": "הבהב בשורת המשימות כשחיפוש מסתיים בזמן שהאפליקציה ברקע",
    "Copy Shelfmark": "העתק מספר מדף",
    "Copy Title": "העתק כותרת",
    "Copy Result": "העתק תוצאה",
    "Copy Library": "העתק ספרייה",

    # Filtered Search Context
    # Filter panel strings
    "Date from": "מתאריך",
    "Date to": "עד תאריך",
    "Exclude Printed": "הסתר מודפסים",
    "Material": "חומר",
    "manuscripts match": "כתבי יד תואמים",
    "No shelfmarks match the current filters.": "אין מספרי מדף התואמים לסינון הנוכחי.",
    "No shelfmarks match the current filters": "אין מספרי מדף התואמים לסינון הנוכחי",
    # Chip bar strings
    "Clear all filters": "נקה את כל הסינונים",
    # Per-manuscript exclusion strings
    "Exclude this manuscript": "הסתר כתב יד זה",
    "Source manuscript": "כתב היד המקורי",
    "Import exclusions": "ייבא רשימת הסתרה",
    "Import from word search": "ייבא מחיפוש מילים",
    "Import from parallels": "ייבא ממקבילות",
    "exclusions from word search": "הסתרות מחיפוש מילים",
    # Path B (browse-to-search) strings
    "Search in these results": "חפש בתוצאות אלה",
    "Parallel search in these results": "חפש מקבילות בתוצאות אלה",
    # Filter history strings
    "filtered": "מסונן",
    "with filters": "עם סינון",
    # Pre-search filter dialog (desktop)
    "Set pre-search filters (domain, author, date, material)": "הגדר סינון מקדים (תחום, מחבר, תאריך, חומר)",
    "Filters": "סינון",
    "Focus Search": "מקד חיפוש",
    "Narrow search scope by domain, author, date, material": "צמצם טווח חיפוש לפי תחום, מחבר, תאריך, חומר",
    "Type to select author...": "הקלד לבחירת מחבר...",
    "Type to select work...": "הקלד לבחירת חיבור...",
    "Catalog Data Text": "טקסט נתוני קטלוג",
    "Type": "סוג",
    "Show all": "הצג הכל",
    "Exclude printed": "ללא דפוסים",
    "No printed": "ללא דפוסים",
    "Printed only": "דפוסים בלבד",
    "include": "כולל",
    "exclude": "ללא",
    "Work": "חיבור",

    # Dicta Translation Integration
    "Show translations": "הצגת תרגומים",
    "Hide translations": "הסתר תרגומים",
    "Don't show translations": "אל תציג תרגומים",
    "Translated": "מתורגם",
    "Original": "מקור",
    "Translated match": "התאמה בתרגום",
    "Original text": "טקסט מקורי",
    "Machine translated via Dicta": "תורגם אוטומטית באמצעות דיקטה",
    "Translation": "תרגום",
    "Translations ON": "תרגומים מופעלים",
    "Translations OFF": "תרגומים כבויים",

    # Line-number gutter
    "Toggle line numbers": "הצג/הסתר מספרי שורות",
    "Show words on the image": "הצגת מקום המילים בתמונה",
    "How a word is shown on the image": "איך מילה מוצגת בתמונה",
    "Enlarge the word where it stands": "הגדלת המילה במקומה",
    "Enlarge it in a corner of the image": "הגדלת המילה בפינת התמונה",
    "Do not enlarge": "ללא הגדלה",
    "How many times larger": "פי כמה להגדיל",
    "A light band along the line": "פס בהיר לאורך השורה",
    "Words on image": "מילים בתמונה",
    "The word on the image": "המילה בתמונה",
    "Text: the arrow keys show each word on the image": "הטקסט: מקשי החיצים מראים כל מילה בתמונה",
    "Word places: Friedberg Genizah Project": "מקום המילים: פרויקט הגניזה של פרידברג",
    "Word places: {who}": "מקום המילים: {who}",
    "Lines: {who}": "השורות: {who}",
    "Kraken, with the PP-OCRv6 model (B. Kiessling).": "Kraken, במודל PP-OCRv6 (B. Kiessling).",
    "Lines found with isaacmg's Cairo Genizah segmenter, trained on pages from Ktiv, the National Library of Israel.":
        "השורות אותרו במודל של isaacmg לזיהוי שורות בכתבי הגניזה הקהירית, שאומן על דפים מאתר ״כתיב״ של הספרייה הלאומית.",

    # The words of an automatic reading that no other reading has (web and desktop reading_differences.py)
    "Where the readings differ": "הבדלים בין התעתיקים",
    "Underlined: no other automatic reading of this page has the word. It may still be right.":
        "מסומן בקו: באף תעתיק אוטומטי אחר של העמוד אין המילה הזאת. ייתכן שהיא נכונה.",
    "Press a marked word to see the other readings.": "לחיצה על מילה מסומנת מציגה את התעתיקים האחרים.",
    "The word in each automatic reading": "המילה בכל אחד מן התעתיקים האוטומטיים",
    "no word here": "אין כאן מילה",
    "line not found": "השורה לא נמצאה",
    "Previous marked word": "המילה המסומנת הקודמת",
    "Next marked word": "המילה המסומנת הבאה",
    "Turn the marks off": "כיבוי הסימון",
    "About the readings": "על התעתיקים",

    # The scale bar and the measuring tool on Browse's image (web/components/image_scale.py)
    "Measure": "מדידה",
    "Drag between two points on the image: the distance, and the angle to the horizontal.":
        "גוררים בין שתי נקודות בתמונה: המרחק ביניהן, והזווית לקו האופקי.",
    "The scale of this photograph is not known. A drag between two points shows the angle to the horizontal.":
        "אין נתון קנה מידה לתצלום הזה. גרירה בין שתי נקודות מראה את הזווית לקו האופקי.",
    "Drag along a known length on the ruler in the photograph, and type that length.":
        "גוררים לאורך קטע ידוע על הסרגל שבתצלום, ומקלידים את אורכו.",
    "The scale was set by hand, for this photograph only.": "קנה המידה נקבע ידנית, לתצלום הזה בלבד.",
    "Set the scale by hand": "כיול ידני",
    "Length in cm": 'אורך בס"מ',
    "Scale: {length}": "קנה מידה: {length}",
    "Scale: FGP measurements": "קנה מידה: מדידות FGP",
    "Scale: set by hand": "קנה מידה: כיול ידני",
    # The desktop's own: its image is moved by a drag, but not while Measure is on (desktop/image_measure.py)
    "Ctrl and the wheel zoom. The middle button, or Space with a drag, moves the image.":
        "גלגלת העכבר עם Ctrl משנה את הגודל. גרירה בלחצן האמצעי, או גרירה עם מקש הרווח, מזיזה את התמונה.",

    # A press on a line of writing, while the measuring tool is on (web/components/line_measure.py)
    "Press a line of writing: its length, the height of its letters and the distance to the next line.":
        "לוחצים על שורת כתב: אורכה, גובה האותיות והמרחק לשורה הבאה.",
    "Set the scale by hand, and a press on a line of writing shows its length.":
        "אחרי כיול ידני, לחיצה על שורת כתב מראה את אורכה.",
    "The lines of writing are not marked on this image.": "שורות הכתב אינן מסומנות בתמונה הזאת.",
    "Length {cm} cm": 'אורך {cm} ס"מ',
    "Letters {mm} mm high": 'גובה האותיות {mm} מ"מ',
    "Next line {mm} mm away": 'המרחק לשורה הבאה {mm} מ"מ',
    "The size is not known": "הגודל לא ידוע",
    "1 line": "שורה אחת",
    "Line spacing {mm} mm": 'מרווח בין השורות {mm} מ"מ',
    "Written area {width} cm wide, {height} cm high": 'שטח הכתיבה: רוחב {width} ס"מ, גובה {height} ס"מ',
    "Measured by the Friedberg Genizah Project": "המדידות: פרויקט הגניזה של פרידברג",
    # The Fragment Puzzle at true size (web/components/puzzle_true_size.py)
    "Size not known": "גודל לא ידוע",
    "Not at true size": "לא בגודל אמיתי",
    "True size": "גודל אמיתי",
    "Not all fragments are at one scale: a fit may mislead.": "לא כל הקטעים באותו קנה מידה, וההתאמה ביניהם עלולה להטעות.",
    "Brought to true size": "הותאם לגודל אמיתי",
    "Same scale": "אותו קנה מידה",
    "On: resizing one fragment resizes them all, and they stay at one scale. Off: each is resized alone.":
        "פועל: שינוי הגודל של קטע אחד משנה את כולם, והם נשארים באותו קנה מידה. כבוי: כל קטע משנה גודל לבדו.",
    "Brought to one scale.": "הקטעים הובאו לאותו קנה מידה.",
    "Size not known, left as they are: {n}": "גודל לא ידוע, לא שונו: {n}",
    "No fragment here has a known size, so there is nothing to align by.": "לאף קטע כאן אין גודל ידוע, ולכן אין לפי מה להשוות.",
    "All were resized together.": "כל הקטעים שינו גודל יחד.",
    "Extend the lines": "הארכת השורות",
    "Each line of writing goes on, as a thin line, past the fragment's edges.": "כל שורת כתב נמשכת בקו דק אל מעבר לשולי הקטע.",
    "Fragments whose lines are not known: {n}": "קטעים ששורותיהם לא ידועות: {n}",
    "Draw a line": "סימון שורה",
    "Drag along a line of writing.": "גוררים לאורך שורת כתב.",

    # ... and in the Joins Lab, whose Compare shows two fragments at one scale
    "The two fragments at their true sizes beside each other: zooming one zooms the other.":
        "שני הקטעים בגודלם האמיתי זה לצד זה: הגדלה או הקטנה של אחד משנה גם את השני.",
    "The lines of this photograph are not known.": "אין נתונים על מיקום השורות בתצלום הזה.",
    # ... and the line spacing of its results beside that of the reader's fragment (web/components/line_spacing.py)
    "Line spacing": "מרווח בין השורות",
    "Letter height": "גובה האותיות",
    "Similar line spacing": "מרווח דומה בין השורות",
    "Different line spacing": "מרווח שונה בין השורות",
    "Line spacing not measured": "המרווח בין השורות לא נמדד",
    "Similar": "דומה",
    "Different": "שונה",
    "{n} mm, yours {own}": '{n} מ"מ, בקטע שלך {own}',
    "Line spacing was not measured on your fragment.": "המרווח בין השורות בקטע שלך לא נמדד.",
    "Line spacing is the distance from one line of writing to the next. It is known for about a third of the "
    "Genizah fragments at most: one that was not measured may match too.":
        "המרווח בין השורות הוא המרחק משורת כתב אחת לבאה אחריה. הוא ידוע לכל היותר בכשליש מקטעי הגניזה: גם קטע שלא נמדד "
        "יכול להתאים.",
    "Similar pages are looked for only among the fragments with a whole page that was measured, about a sixth of "
    "the Genizah fragments.":
        "עמודים דומים מחפשים רק בקטעים שנמדד בהם עמוד שלם, כשישית מקטעי הגניזה.",
    "Similar page: perhaps the same book": "עמוד דומה: אולי מאותו ספר",
    "Similar page": "עמוד דומה",
    "Same book?": "אותו ספר?",
    "No whole page of your fragment was measured: there is no similar page to sort by.":
        "לא נמדד עמוד שלם של הקטע שלך, ולכן אין לפי מה למיין.",
    "Measure it on the image": "למדידה בתצלום",
    "Your fragment's line spacing: {n} mm, measured by you.": 'המרווח בין השורות בקטע שלך: {n} מ"מ, לפי מדידה שלך.',
    "Measure again": "מדידה חוזרת",
    "Drag straight down across ten lines or fewer, and type the number of gaps between them.":
        "גוררים ישר למטה על פני עשר שורות או פחות, ומקלידים כמה רווחים יש ביניהן.",
    "Number of gaps": "מספר הרווחים",
    "Hide a different line spacing ({n})": "הסתרת מרווח שורות שונה ({n})",
    "Hide fragments with a different line spacing": "הסתרת קטעים שהמרווח בין השורות בהם שונה",
    "Fragments that were not measured stay.": "קטעים שלא נמדדו נשארים.",
    "Hidden for a different line spacing: {n}": "הוסתרו בגלל מרווח שונה בין השורות: {n}",
    "The scale of this photograph is not known.": "אין נתון קנה מידה לתצלום הזה.",

    # What could have stood in a gap, on the image (web/components/gap_tool.py, desktop/gap_tool.py)
    "What fits in a gap": "מה נכנס בפער",
    "Drag across a gap, from one letter in sight to the next: about how many letters it held, counting spaces.":
        "גוררים לרוחב הפער, מהאות הנראית שלפניו עד האות הנראית שאחריו: בערך כמה אותיות היו בו, כולל הרווחים.",
    "Press a word for a copy of it, to lay over the gap.":
        "לחצו על מילה כדי לקבל עותק שלה ולהניח אותו על הפער.",
    "Drag across a gap, from one letter in sight to the next: about how many letters it held, counting spaces, by the writing you marked.":
        "גוררים לרוחב הפער, מהאות הנראית שלפניו עד האות הנראית שאחריו: בערך כמה אותיות היו בו, כולל הרווחים, לפי הכתב שסימנתם.",
    "First mark some clear writing: drag along it, and type what is written there, or how many letters it has, counting spaces.":
        "תחילה מסמנים קטע של כתב ברור: גוררים לאורכו, ומקלידים מה כתוב שם, או כמה אותיות יש בו, כולל הרווחים.",
    "Drag along some clear writing, and correct the words if they were misread.":
        "גוררים לאורך קטע של כתב ברור, ומתקנים את המילים אם לא נקראו נכון.",
    "About {low} to {high} letters": "בערך {low} עד {high} אותיות",
    "About {n} letters": "בערך {n} אותיות",
    "Up to {n} letters": "עד {n} אותיות",
    "About one letter": "בערך אות אחת",
    "No room for a letter": "אין מקום לאות",
    "Do these words fit?": "האם המילים האלה נכנסות?",
    "Yes, they fit": "כן, נכנסות",
    "Perhaps too long": "אולי ארוך מדי",
    "Perhaps too short": "אולי קצר מדי",
    "Too long by about {n} letters": "ארוך מדי, בערך ב-{n} אותיות",
    "Too long by about one letter": "ארוך מדי, בערך באות אחת",
    "Too short: room for about {n} more letters": "קצר מדי: יש מקום לעוד {n} אותיות בערך",
    "Too short: room for about one more letter": "קצר מדי: יש מקום לעוד אות אחת בערך",
    "What is written there": "מה כתוב שם",
    "Copy a piece": "העתקת קטע",
    "Drag a box round a piece of the image, for a copy of the ink in it, to lay over the gap.":
        "גוררים מלבן סביב קטע בתמונה, ומקבלים עותק של הדיו שבו, להנחה על הפער.",
    "Measure by other writing": "מדידה לפי כתב אחר",
    "Mark other writing": "סימון כתב אחר",
    "Remove the mark": "הסרת הסימון",
    "Remove the copies": "הסרת העותקים",
    "Copy {n}: the arrow keys move it, Delete removes it": "עותק {n}: מקשי החיצים מזיזים אותו, ומקש Delete מסיר אותו",
    "Hide the number on the image": "הסתרת המספר שעל התמונה",
    "Show the number on the image": "הצגת המספר על התמונה",
    "Turn the copy left": "סיבוב העותק שמאלה",
    "Turn the copy right": "סיבוב העותק ימינה",
    "Remove the copy": "הסרת העותק",
    "# Lines": "# שורות",
    "Show translated descriptions when available": "הצג תיאורים מתורגמים כאשר זמינים",

    # Extended field translations
    "Abstract": "תקציר",
    "Condition": "מצב",
    "Provenance": "מקור",
    "Language": "שפה",
    "Script": "כתב",
    "Decoration": "עיטור",
    "Translating...": "מתרגם...",

    # Translation QA & User Safety
    "Machine-generated translation": "תרגום ממוחשב",
    "Translations are machine-generated scholarly aids and may contain errors. Always verify against the original text.": "התרגומים הם כלי עזר ממוחשבים ועלולים להכיל שגיאות. יש לאמת תמיד מול הטקסט המקורי.",
    "Report translation issue": "דווח על בעיה בתרגום",
    "Report an issue with this translation": "דווח על בעיה בתרגום זה",
    "Translation issue reported. Thank you!": "הבעיה בתרגום דווחה. תודה!",
    "Please describe the issue": "אנא תאר/י את הבעיה",
    "The translation is incorrect or misleading": "התרגום שגוי או מטעה",
    "The translation contains hallucinated content": "התרגום מכיל תוכן שאינו במקור",
    "The translation is a copy of the source text": "התרגום הוא העתק של טקסט המקור",
    "Other issue": "בעיה אחרת",
    "Issue type": "סוג הבעיה",
    "Submit report": "שלח דיווח",
    "Translation reports help us improve quality": "דיווחי תרגום מסייעים לנו לשפר את האיכות",

    # --- Quick-21: Short button labels for icon+text compact ---
    "Parallels": "מקבילות",
    "Trans ON": "תרגום פעיל",
    "Trans OFF": "תרגום כבוי",
    "External": "חיצוני",
    "Bib FJMS": "ביבל׳ פרידברג",
    "Bib Ktiv": "ביבל׳ כתיב",
    "Toggle translations": "הפעל/כבה תרגומים",
    # Puzzle canvas
    "Fragment Puzzle": "פאזל קטעים",
    "Enter shelfmark...": "הכנס מספר מדף...",
    "Fragments on canvas": "קטעים על הקנבס",
    "No selection": "אין בחירה",
    "{} selected": "{} נבחרו",
    "Threshold:": "סף:",
    "Scale:": "גודל:",
    "Background": "רקע",
    "Flip": "הפוך",
    "Flip selected fragment (recto/verso)": "הפוך קטע נבחר (רקטו/ורסו)",
    "Flip Puzzle": "הפוך פאזל",
    "Flip all fragments — show other side of joined page": "הפוך את כל הקטעים — הצג את הצד השני של הדף המחובר",
    "Rotate left 90°": "סובב שמאלה 90°",
    "Rotate right 90°": "סובב ימינה 90°",
    "Add to Puzzle": "הוספה לפאזל",
    "Add current manuscript to Fragment Puzzle": "הוסף כתב יד נוכחי לפאזל קטעים",
    "Resolving images...": "מאתר תמונות...",
    "Shelfmark not found": "מספר מדף לא נמצא",
    "No images found for this manuscript": "לא נמצאו תמונות לכתב יד זה",
    "No folio list available": "אין רשימת דפים זמינה",
    "No more folios": "אין עוד דפים",
    "Loading...": "טוען...",
    "Ready": "מוכן",
    "Puzzle": "פאזל",
    "Add to Fragment Puzzle": "הוספה לפאזל קטעים",
    "Flip Horizontal": "הפוך אופקית",
    "Flip Vertical": "הפוך אנכית",
    "Delete Fragment": "מחק קטע",
    "Toggle checkerboard background": "החלף רקע משבצות",
    "Puzzle requires NLI images": "הפאזל דורש תמונות NLI",
    "Crop": "חתוך",
    "Trim borders from selected fragment": "חתוך שוליים מקטע נבחר",
    "Border crop amount (pixels)": "כמות חיתוך שוליים (פיקסלים)",
    "Cropped {} px from borders": "נחתכו {} פיקסלים מהשוליים",
    "Crop:": "חיתוך:",
    "Crop {} edge": "חתוך צד {}",
    "Crop all edges": "חתוך את כל הצדדים",
    "All": "הכל",
    "Revert": "שחזר",
    "Revert to original image": "שחזר לתמונה המקורית",
    "Crop reverted": "החיתוך שוחזר",
    "Rotate left 1°": "סובב שמאלה 1°",
    "Rotate right 1°": "סובב ימינה 1°",
    "Add from personal list": "הוסף מרשימה אישית",
    "Add connected fragments (joins)": "הוסף קטעים מחוברים (צירופים)",
    "No personal lists found": "לא נמצאו רשימות אישיות",
    "Add from Personal List": "הוסף מרשימה אישית",
    "Add Selected": "הוסף נבחרים",
    "Add All": "הוסף הכל",
    "Close": "סגור",
    "Select a fragment first to find its joins": "בחר קטע קודם כדי למצוא צירופים",
    "Joins data not available": "נתוני צירופים לא זמינים",
    "No joins found for {}": "לא נמצאו צירופים עבור {}",
    "Add Joined Fragments": "הוסף קטעים מצורפים",
    "Joins for: {}": "צירופים עבור: {}",
    "Could not resolve: {}": "לא ניתן לזהות: {}",
    "Dark Gray": "אפור כהה",
    "Black": "שחור",
    "White": "לבן",
    "Checkerboard": "משבצות",
    "Light Table": "שולחן אור",
    "Grid": "רשת",
    "Cycle background: dark gray → black → white → checkerboard → light table → grid": "החלף רקע: אפור כהה → שחור → לבן → משבצות → שולחן אור → רשת",
    "Enter crop mode — drag edges to trim": "מצב חיתוך — גרור שוליים לחיתוך",
    "Crop mode: drag edges with arrow keys (↑↓←→), Enter=OK, Esc=revert": "מצב חיתוך: גרור שוליים עם חצים (↑↓←→), Enter=אישור, Esc=ביטול",
    "All joined fragments are already on canvas": "כל הקטעים המצורפים כבר על הקנבס",

    # --- Puzzle Document Management ---
    "Saved Joins": "צירופים שמורים",
    "Save Puzzle": "שמור פאזל",
    "Save Puzzle Document": "שמור מסמך פאזל",
    "Rename": "שנה שם",
    "No saved joins": "אין צירופים שמורים",
    "No fragments": "אין קטעים",
    "Fragments:": "קטעים:",
    "Export PNG": "ייצוא PNG",
    "New Puzzle": "פאזל חדש",
    "Details": "פרטים",
    "Notes": "הערות",
    'Delete "{}"?': 'למחוק "{}"?',
    "Deleted": "נמחק",
    "Loaded: {}": "נטען: {}",
    "Saved: {}": "נשמר: {}",
    "Add fragments before saving": "הוסף קטעים לפני שמירה",
    "Add fragments before exporting": "הוסף קטעים לפני ייצוא",
    "Could not load document": "לא ניתן לטעון מסמך",
    "Saved joins are unavailable right now. Please reload the page.": "הצירופים השמורים אינם זמינים כרגע. נא לטעון את הדף מחדש.",
    "Only you can see your saved joins until you publish them.": "רק אתה רואה את הצירופים השמורים שלך, עד שתפרסם אותם.",
    "Saved in this browser only. Only you can see them. Sign in to keep them in your account.": "נשמרים בדפדפן זה בלבד. רק אתה רואה אותם. התחבר כדי לשמור אותם בחשבון שלך.",
    "Drafts saved in this browser were added to your account ({}).": "טיוטות שנשמרו בדפדפן זה נוספו לחשבון שלך ({}).",
    "Could not save this join": "לא ניתן לשמור את הצירוף",
    "Opened the published version: {}. Save to keep your own copy.": "נפתחה הגרסה שפורסמה: {}. שמור כדי לשמור עותק משלך.",
    "You signed in or out since this page opened. Reload the page to continue.": "התחברת או התנתקת מאז שהדף נפתח. נא לטעון את הדף מחדש כדי להמשיך.",
    "Export failed": "הייצוא נכשל",
    "Add fragment": "הוסף קטע",
    "Add them to the puzzle": "הוסף אותם לפאזל",
    "Delete selected fragment": "מחק קטע נבחר",
    "Crop — drag edges to trim": "חיתוך — גרור קצוות לחיתוך",
    "Cycle background: dark gray / black / white / checkerboard / light table / grid": "החלף רקע: אפור כהה / שחור / לבן / משבצות / שולחן אור / רשת",
    "Previous page": "עמוד קודם",
    "Next page": "עמוד הבא",
    "Save current puzzle as a join document": "שמור פאזל נוכחי כמסמך צירוף",
    "Clear canvas and start a new puzzle": "נקה קנבס והתחל פאזל חדש",
    "Export composite image at full resolution": "ייצוא תמונה מורכבת ברזולוציה מלאה",
    "Notes:": "הערות:",
    "Optional notes about this join...": "הערות אופציונליות על צירוף זה...",
    "Bring Forward": "הבא קדימה",
    "Send Backward": "העבר אחורה",
    "Select resolution:": "בחר רזולוציה:",
    "Draft (1000 px)": "טיוטה (1000 פיקסלים)",
    "Standard (2000 px)": "רגיל (2000 פיקסלים)",
    "Full (3000 px)": "מלא (3000 פיקסלים)",
    # Community Publishing
    "Publish to Community": "פרסם לקהילה",
    "This will make your puzzle join visible to all users.": "פעולה זו תהפוך את צירוף הפאזל שלך לנראה לכל המשתמשים.",
    "Publish": "פרסם",
    "Publishing...": "מפרסם...",
    "Published successfully! Share link: {}": "פורסם בהצלחה! קישור לשיתוף: {}",
    "Published successfully!": "פורסם בהצלחה!",
    "Share this link:": "שתף קישור זה:",
    "Copy Link": "העתק קישור",
    "Link copied!": "הקישור הועתק!",
    "Publish failed: {}": "הפרסום נכשל: {}",
    "Published -- click to unpublish": "פורסם — לחץ לביטול פרסום",
    "Unpublished": "בוטל פרסום",
    "Unpublish failed: {}": "ביטול הפרסום נכשל: {}",
    "Please log in to publish": "יש להתחבר כדי לפרסם",
    "Add fragments before publishing": "הוסף קטעים לפני פרסום",
    "Save the puzzle first": "שמור את הפאזל תחילה",
    "Published Puzzles": "פאזלים שפורסמו",
    "Open in Puzzle": "פתח בפאזל",
    "Download Full Resolution": "הורד ברזולוציה מלאה",
    "Could not fork join": "לא ניתן להעתיק צירוף",
    "Fork failed: {}": "ההעתקה נכשלה: {}",
    "Community Puzzle Joins": "צירופי פאזל קהילתיים",
    "Untitled": "ללא כותרת",
    "Forked": "הועתק",
    "New: Fragment Puzzle — create composite images of manuscript fragments that form a single document. Edit, share, and export.":
        "חדש: פאזל קטעים — צרו תמונת תצרף של כמה קטעי כתבי יד המהווים מסמך אחד. ערכו, שתפו ויצאו.",
    "New: 38,673 Genizah manuscripts added — images and metadata for fragments without transcriptions. 255K+ records across 52 libraries.":
        "חדש: נוספו 38,673 כתבי יד מהגניזה — תמונות ומטא-נתונים לקטעים ללא תעתיקים. 255K+ רשומות מ-52 ספריות.",
    "Fragment Puzzle: visual canvas for arranging manuscript fragments. Background removal, zoom, rotate, crop, folio navigation. Save as join documents with auto-save. Export composite PNG.":
        "פאזל קטעים: קנבס חזותי לסידור קטעי כתבי יד. הסרת רקע, זום, סיבוב, חיתוך, ניווט דפים. שמירה כמסמכי צירוף עם שמירה אוטומטית. ייצוא תמונה מורכבת.",
    "Community Publishing: share puzzle joins with the research community. Published joins appear in Discoveries with thumbnails. Fork and open any published join.":
        "פרסום לקהילה: שתפו צירופי פאזל עם קהילת המחקר. צירופים שהתפרסמו מופיעים במרכז החידושים עם תמונות ממוזערות. העתקה ופתיחה של כל צירוף שהתפרסם.",
    "Recto/Verso: automatic verso view from recto arrangement with correct verso images.":
        "רקטו/ורסו: תצוגת ורסו אוטומטית מסידור הרקטו עם תמונות ורסו נכונות.",
    "Fragment Selector: combobox with all canvas fragments and Browse button to open in browse view.":
        "בורר קטעים: תיבת בחירה עם כל קטעי הקנבס וכפתור עיון לפתיחה בתצוגת הגלישה.",
    "Select fragment": "בחר קטע",
    "Select a fragment first": "בחר קטע תחילה",
    "Browse this fragment": "עיון בקטע זה",
    "Puzzle join hidden": "צירוף הפאזל הוסתר",
    "Failed to hide: {}": "ההסתרה נכשלה: {}",
    "Hide (admin)": "הסתר (מנהל)",
    # Missing puzzle/community translations
    "Save current work?": "לשמור עבודה נוכחית?",
    "Save current puzzle before loading?": "לשמור פאזל נוכחי לפני טעינה?",
    "Save current puzzle before starting new?": "לשמור פאזל נוכחי לפני התחלת חדש?",
    "Save current puzzle before quitting?": "לשמור פאזל נוכחי לפני היציאה?",
    "Discard": "אל תשמור",
    "The last changes to this join could not be saved.": "השינויים האחרונים בצירוף זה לא נשמרו.",
    "The puzzle could not be saved. It is still on the canvas.": "לא ניתן היה לשמור את הפאזל. הוא עדיין על הקנבס.",
    "Auto-save failed: the latest changes to this join are not saved.":
        "השמירה האוטומטית נכשלה: השינויים האחרונים בצירוף זה לא נשמרו.",
    "Auto-save failed": "השמירה האוטומטית נכשלה",
    "The latest changes to this join could not be saved. They are still on the canvas. Saving is tried again after your next change, and you will be asked before you leave this join.":
        "השינויים האחרונים בצירוף זה לא נשמרו. הם עדיין על הקנבס. השמירה תנוסה שוב אחרי השינוי הבא, ולפני שתעזבו את הצירוף תישאלו מה לעשות בהם.",
    "The join could not be renamed.": "לא ניתן היה לשנות את שם הצירוף.",
    "Fragments whose images could not be loaded: {}. They stay in the join.":
        "קטעים שתמונותיהם לא נטענו: {}. הם נשארים בצירוף.",
    "image not loaded": "התמונה לא נטענה",
    "The canvas is empty, so the saved join keeps its fragments. Title and notes were saved.":
        "הקנבס ריק, ולכן הצירוף השמור שומר על הקטעים שלו. הכותרת וההערות נשמרו.",
    "The canvas is empty. Save only the title and notes? The saved join keeps its fragments.":
        "הקנבס ריק. לשמור רק את הכותרת וההערות? הצירוף השמור ישמור על הקטעים שלו.",
    "Folio {} of this manuscript is already in the puzzle.": "הדף {} של כתב יד זה כבר נמצא בפאזל.",
    "Delete fragments?": "למחוק קטעים?",
    "Remove {} fragments from the puzzle?": "להסיר {} קטעים מהפאזל?",
    "Fragment deleted. Press Ctrl+Z to undo.": "הקטע נמחק. לחצו Ctrl+Z כדי לבטל.",
    "{} fragments deleted. Press Ctrl+Z to undo.": "נמחקו {} קטעים. לחצו Ctrl+Z כדי לבטל.",
    "Nothing to undo": "אין מה לבטל",
    "Save the puzzle before publishing": "שמרו את הפאזל לפני פרסום",
    "Save First": "שמירה תחילה",
    "No Fragments": "אין קטעים",
    "Empty": "ריק",
    "Are you sure you want to delete this join document?": "האם למחוק מסמך צירוף זה?",
    "Delete join?": "למחוק צירוף?",
    "New title:": "כותרת חדשה:",
    "Join title": "כותרת צירוף",
    "Notes and observations...": "הערות ותצפיות...",
    "An export is already in progress": "ייצוא כבר מתבצע",
    "Export Composite Image": "ייצוא תמונה מורכבת",
    "Preparing export...": "מכין ייצוא...",
    "Cancelling export...": "מבטל ייצוא...",
    "Exported to": "יוצא אל",
    "Export cancelled": "הייצוא בוטל",
    "Exporting {} results...": "מייצא {} תוצאות...",
    "{} results written.": "נכתבו {} תוצאות.",
    "Unpublish": "ביטול פרסום",
    "Remove this join from community view?": "להסיר צירוף זה מתצוגת הקהילה?",
    "Published": "פורסם",
    "Your puzzle join is now visible to the community": "צירוף הפאזל שלך נראה כעת לקהילה",
    "Your puzzle join is no longer visible to the community": "צירוף הפאזל שלך אינו נראה עוד לקהילה",
    "Added {} ({} folios)": "נוסף {} ({} דפים)",
    "Failed to resolve images: {}": "נכשל בפענוח תמונות: {}",
    "Failed to load image: {}": "נכשל בטעינת תמונה: {}",
    "All joined fragments already on canvas": "כל הקטעים המצורפים כבר על הקנבס",
    "Generating export...": "מייצר ייצוא...",
    "Export ready": "הייצוא מוכן",
    "Apply crop": "החל חיתוך",
    "Revert crop": "בטל חיתוך",
    "Crop edges of selected fragment": "חתוך קצוות של קטע נבחר",
    "Show other side (recto/verso)": "הצג צד שני (רקטו/ורסו)",
    "Flip all + mirror positions": "הפוך הכל + שיקוף מיקומים",
    "Cycle background": "החלף רקע",
    "Add from Known Joins": "הוסף מצירופים ידועים",
    "Add from List": "הוסף מרשימה",
    "Select list": "בחר רשימה",
    "Empty list": "רשימה ריקה",
    "Please log in to access lists": "יש להתחבר כדי לגשת לרשימות",
    "Fragments": "קטעים",
    "Could not load join details": "לא ניתן לטעון פרטי צירוף",
    "OFF": "כבוי",
    "Could not fork puzzle join": "לא ניתן להעתיק צירוף פאזל",
    "Join forked to local workspace. Open Fragment Puzzle to view it.": "הצירוף הועתק לסביבת העבודה המקומית. פתחו פאזל קטעים לצפייה.",
    "Loading feed...": "טוען פיד...",
    "Unpublishing...": "מבטל פרסום...",
    "Original (MiDRASH-v0.8)": "מקור (MiDRASH-v0.8)",
    "This will make your puzzle join visible to all users.\n\nPublish now?":
        "פעולה זו תהפוך את צירוף הפאזל שלך לנראה לכל המשתמשים.\n\nלפרסם עכשיו?",
    "(no original text)": "(אין טקסט מקורי)",
    "View all joins...": "הצג את כל הצירופים...",
    "No joined fragments found.": "לא נמצאו קטעים מצורפים.",
    "Could not resolve fragment identifiers.": "לא ניתן לפענח מזהי קטעים.",

    # --- Image Adjustment Controls ---
    "Brightness": "בהירות",
    "Contrast": "ניגודיות",
    "Gamma": "גמא",
    "Invert Colors": "הפוך צבעים",
    "Reset Image": "איפוס תמונה",
    "Image adjustment controls — brightness, contrast, gamma & invert on all image viewers. Better reading of difficult manuscripts.": "בקרות התאמת תמונה — בהירות, ניגודיות, גמא והיפוך צבעים בכל מציגי התמונות. קריאה טובה יותר של כתבי יד קשים.",
    "Manuscript measurements — physical dimensions, margins, line counts & material now visible via Measurements button in browse. Plus 400K bibliography duplicates removed.": "מידות כתבי יד — מידות פיזיות, שוליים, מספר שורות וחומר זמינים כעת בלחצן מידות בעיון. בנוסף הוסרו 400 אלף כפילויות ביבליוגרפיות.",
    "Search within results — progressively narrow your search by restricting follow-up queries to manuscripts from your current result set.": "חיפוש בתוך תוצאות — צמצום הדרגתי של תוצאות חיפוש על ידי הגבלת שאילתות המשך לכתבי היד שנמצאו.",
    # Search within results. The count line says how many shelfmarks the results
    # are in ("133 Results, in 113 shelfmarks"): a shelfmark is the unit counted (one
    # catalogue record), whether a leaf or a codex; the button only names the action.
    "Search within the results": "חפש בתוך התוצאות",
    "in {} shelfmarks": "ב־{} מספרי מדף",
    "in 1 shelfmark": "במספר מדף אחד",
    # One result, one match: singular, not "1 Results"
    "1 Result": "תוצאה אחת",
    "Showing {} of 1 result": "מציג {} מתוך תוצאה אחת",
    "Tag: {} - 1 result": "תגית: {} - תוצאה אחת",
    "1 match": "התאמה אחת",
    "{n} matches": "{n} התאמות",
    "shelfmarks": "מספרי מדף",
    "Searching within": "מחפש בתוך",
    "Searching within 1 shelfmark": "מחפש בתוך מספר מדף אחד",
    "manuscripts": "כתבי יד",
    "Re-evaluating refinement...": "מעריך מחדש צמצום...",
    "Restoring refinement chain...": "משחזר שרשרת צמצום...",
    "Completing the cut-off results": "משלים את התוצאות שנקטעו",
    "The search stopped after {minutes} minutes; showing the results found so far.": "החיפוש נעצר אחרי {minutes} דקות; מוצגות התוצאות שנמצאו עד כה.",
    "Could not complete the cut-off results; searching within the shown ones.": "לא ניתן היה להשלים את התוצאות שנקטעו; החיפוש יתבצע בתוך התוצאות המוצגות.",
    "Could not complete the cut-off results; the \"Only results with all terms\" filter was not applied.": "לא ניתן היה להשלים את התוצאות שנקטעו; המסנן \"רק תוצאות עם כל המונחים\" לא הוחל.",
    "A search with a line break, or one that leaves matches across pages out, cannot be "
    "completed; searching within the shown results.":
        "לא ניתן להשלים חיפוש עם מעבר שורה, או חיפוש שמשאיר בחוץ התאמות החוצות עמודים; "
        "החיפוש יתבצע בתוך התוצאות המוצגות.",
    "Back to previous step": "חזרה לשלב הקודם",
    "Scope changed \u2014 results will update on next search": "הטווח השתנה \u2014 התוצאות יתעדכנו בחיפוש הבא",
    "0 results within current scope": "0 תוצאות בטווח הנוכחי",
    "Only results with all terms": "רק תוצאות עם כל המונחים",
    "still loading": "עדיין בטעינה",
    "0 results \u2014 no manuscripts match all terms": "0 תוצאות \u2014 אין כתבי יד התואמים לכל המונחים",
    "New: Search within results — progressively narrow your search by restricting follow-up queries to manuscripts from your current result set.": "חדש: חיפוש בתוך תוצאות — צמצום הדרגתי של תוצאות חיפוש על ידי הגבלת שאילתות המשך לכתבי היד שנמצאו.",
    'Search within results — click "Search within N manuscripts" to restrict your next search to the manuscripts found. Works with all search modes.': 'חיפוש בתוך תוצאות — לחצו "חפש בתוך N כתבי יד" כדי לצמצם חיפוש לכתבי היד שנמצאו. תומך בכל מצבי החיפוש.',
    'Refinement chain — a tag strip shows all refinement steps. Click × to remove a step, or "Clear all" to reset.': 'שרשרת צמצום — פס תגיות מציג את כל שלבי הצמצום. לחצו × להסרת שלב, או "נקה הכל" לאיפוס.',
    '"Only results with all terms" filter — a checkbox that shows only pages from manuscripts that appeared in all search steps.': 'מסנן "רק תוצאות עם כל המונחים" — תיבת סימון המציגה רק דפים מכתבי יד שהופיעו בכל שלבי החיפוש.',
    'All chain terms highlighted — text snippets highlight terms from all refinement steps, not just the last one.': 'הדגשת כל מונחי השרשרת — קטעי טקסט מדגישים מונחים מכל שלבי הצמצום, לא רק מהאחרון.',

    # --- Exclude Known Manuscripts ---
    "Exclude shelfmarks": "החרג מספרי מדף",
    "Exclude known shelfmarks": "החרג מספרי מדף מוכרים",
    'From List': 'מרשימה',
    'From File': 'מקובץ',
    'From File / Manual': 'מקובץ / ידני',
    'Paste Shelfmarks': 'הדבק מספרי מדף',
    'Paste shelfmarks, one per line. Lines starting with # are ignored.': 'הדבק מספרי מדף, אחד בכל שורה. שורות המתחילות ב-# יתעלמו.',
    'Pasted shelfmarks': 'מספרי מדף שהודבקו',
    "Excluded shelfmarks": "מספרי מדף שהוחרגו",
    "shelfmarks excluded": "מספרי מדף הוחרגו",
    'excluded by': 'הוחרג על ידי',
    'Select a list first': 'בחר רשימה תחילה',
    'Upload a file first': 'העלה קובץ תחילה',
    'No shelfmarks entered': 'לא הוזנו מספרי מדף',
    'No shelfmarks found in file': 'לא נמצאו מספרי מדף בקובץ',
    'no matches found': 'לא נמצאו התאמות',
    'not found': 'לא נמצא',
    'duplicates': 'כפולים',
    'Resolved': 'אותרו',
    'resolved': 'אותרו',
    'Resolve Shelfmarks': 'אתר מספרי מדף',
    'Log in to use saved lists': 'התחבר כדי להשתמש ברשימות שמורות',
    'Lists not available': 'רשימות לא זמינות',
    'Lists not available (not logged in)': 'רשימות לא זמינות (לא מחובר)',
    'No lists found': 'לא נמצאו רשימות',
    'Your lists could not be loaded. Check your connection and try again.': 'לא ניתן היה לטעון את הרשימות שלך. בדקו את החיבור ונסו שוב.',
    'This list could not be loaded. Check your connection and try again.': 'לא ניתן היה לטעון את הרשימה. בדקו את החיבור ונסו שוב.',
    'Load from File': 'טען מקובץ',
    'Load to Editor': 'טען לעורך',
    'Load selected list items into the editor tab so you can review and modify them': 'טען את פריטי הרשימה שנבחרו לעורך כדי שתוכל לעיין ולערוך אותם',
    'Select lists to exclude their manuscripts:': 'בחר רשימות להחרגת כתבי היד שלהן:',
    "Select a list and click 'Load to Editor' to add its shelfmarks to the exclusion list.": "בחר רשימה ולחץ 'טען לעורך' כדי להוסיף את מספרי המדף שלה לרשימת ההחרגה.",
    'Previous session': 'שיחה קודמת',
    'Manual entry': 'הזנה ידנית',
    'Resolve entered shelfmarks and show per-row status report': 'אתר מספרי מדף שהוזנו והצג דו"ח סטטוס לכל שורה',
    'Shelf map not available': 'מפת מספרי מדף לא זמינה',
    'No shelfmarks to resolve': 'אין מספרי מדף לאיתור',
    "Exclude specific shelfmarks, by shelfmark or system ID": "החרג מספרי מדף מסוימים, לפי מספר מדף או מספר מערכת",
    'Remove all exclusions': 'הסר את כל ההחרגות',
    'Select all': 'בחר הכל',
    'New: Search within results to narrow your search. Exclude known manuscripts from results via lists, files, or pasted shelfmarks.': 'חדש: חיפוש בתוך תוצאות לצמצום החיפוש. החרגת כתבי יד מוכרים מתוצאות באמצעות רשימות, קבצים או מספרי מדף.',
    'New: Visual Similarity — discover related manuscripts by image analysis. Search within results to narrow your search. Exclude known manuscripts from results.': 'חדש: חיפוש בתוך תוצאות, החרגת כתבי יד מוכרים מהחיפוש, ודמיון חזותי - עיון וחיפוש בכתבי יד דומים לפי האלגוריתם החזותי של פרויקט פרידברג',
    'New: Search within results, exclude known manuscripts from search, and Visual Similarity — browse and search similar manuscripts using FJMS visual analysis.': 'חדש: חיפוש בתוך תוצאות, החרגת כתבי יד מוכרים מהחיפוש, ודמיון חזותי - עיון וחיפוש בכתבי יד דומים לפי האלגוריתם החזותי של פרויקט פרידברג',
    'New: Browse different volumes in multi-scan manuscripts — fixes image-to-text mismatch, and Visual Similarity suggestions for discovering related manuscripts.': 'חדש: עיון בכרכים שונים בכתבי יד מרובי סריקות — תיקון התאמת תמונות לתעתוק, והצעות דמיון חזותי לגילוי כתבי יד קשורים.',
    'New: Public Search API — programmatic access to search, browse, and parallels for researchers and AI tools. See the API section in the README.': 'חדש: ממשק API ציבורי — גישה פרוגרמטית לחיפוש, עיון, והקבלות לחוקרים ולכלי AI. ראו את חלק ה-API בקובץ README.',
    # v7.14.0 What's New (My Library — Local Document Search) — web banner
    'New feature in desktop app: My Library — index your own .docx / .pdf / .txt files and search them alongside the Genizah corpus': 'חדש בגרסת שולחן העבודה: הספרייה שלי — סרקו קבצי .docx / .pdf / .txt משלכם וחפשו בהם לצד תעתיקי הגניזה',
    # v7.14.0 What's New — desktop bar + dialog
    'New: My Library — index your own documents and search them alongside the Genizah corpus.': 'חדש: הספרייה שלי — סרקו את המסמכים שלכם וחפשו בהם לצד תעתיקי הגניזה.',
    "My Library: new desktop tab that indexes your own .docx, .pdf, and .txt files into a private side-index. Your documents never leave your machine.": 'הספרייה שלי: לשונית חדשה הסורקת קבצי .docx, .pdf ו־.txt משלכם לאינדקס פרטי. המסמכים נשארים אצלכם במחשב.',
    "Scope your search two ways: pre-search dropdown (Genizah / Local / All) next to the Search button, and post-search filter (Filter Local / Only Local / No Local) on Search, Composition Search, and Parallels.": 'שתי דרכים להגדיר היכן לחפש: תפריט נפתח לצד כפתור החיפוש (גניזה / מקומי / הכול) וכפתור סינון אחרי החיפוש (סנן מקומי / רק מקומי / ללא מקומי) בכרטיסיות החיפוש, הצירופים והמקבילות.',
    "LOCAL hits show inline with a blue badge. Double-click opens the text with an Open File button. Inspired by Yehuda Seewald's GenizahLocal prototype.": 'תוצאות מקומיות מופיעות עם תג כחול. לחיצה כפולה פותחת את הטקסט עם כפתור "פתח קובץ". בהשראת אב-טיפוס GenizahLocal של יהודה זייבלד.',
    # v7.13.0 What's New (Research-Grade Export & Polish)
    'New: improved Excel downloads, transcription line numbers, PGP filter': 'חדש: הורדות אקסל משופרות, מספור שורות בתעתיקים, סינון לפי PGP',
    # v7.9.2 What's New (PGP data refresh)
    'Updated PGP data, catalog sources for 30,000 manuscripts, and Cambridge image alignment.': 'עדכון נתוני PGP, מקורות קטלוג ל-30,000 כתבי יד, ויישור תמונות קיימברידג\'.',
    'Updated Princeton Geniza Project (PGP) data — hundreds of new documents, transcriptions, and scholarly footnotes.': 'עדכון נתוני פרויקט הגניזה של פרינסטון \u200E(PGP)\u200E — מאות מסמכים, תעתיקים והפניות מדעיות חדשים.',
    'Catalog dialog — about 30,000 manuscripts that previously showed empty dialogs now display proper sources (GRU Cambridge, Schocken-Zulay, Fleischer Piyut Project, and more).': 'דיאלוג קטלוג — כ-30,000 כתבי יד שהציגו דיאלוג ריק מציגים כעת מקורות: GRU קיימברידג\', שוקן-זולאי, פרויקט פיוטי פליישר ועוד.',
    'Bug fixes for navigation and image display on Cambridge and JTS manuscripts.': 'תיקון באגים הנוגעים לניווט והצגה של תמונות מקמברידג\' וJTS.',
    # v7.11.1 What's New (CUDL synthetic manuscripts on desktop)
    'Additional Cambridge CUDL manuscripts are now available with images and information.': 'כתבי יד נוספים מקטלוג קיימברידג\' זמינים כעת עם תמונות ומידע',
    '108 manuscripts from the Cambridge CUDL catalog that did not previously appear in the app — because they have no record in the National Library of Israel catalog — are now available for viewing. You can see images, catalog, and bibliographic information (including T-S NS 329.96 and about 100 others).': '108 כתבי-יד מקטלוג ‎CUDL‎ של ספריית קיימברידג\', שלא הופיעו עד כה באפליקציה כיוון שאין להם רשומה בקטלוג הספרייה הלאומית, זמינים כעת לעיון. ניתן לראות תמונות, קטלוג ומידע ביבליוגרפי (כולל ‎T-S NS 329.96‎ וכמאה נוספים).',
    'Automatic recognition of alternative shelfmark forms for manuscripts from the Mosseri collection and other collections. Shelfmark search now finds thousands of manuscripts that previously could not be found due to differences in writing convention.': 'זיהוי אוטומטי של שמות חלופיים לכתבי יד מאוסף מוצרי ומאוספים אחרים. חיפוש מספר מדף מאתר כעת אלפי כתבי יד שקודם לא נמצאו בגלל הבדלים בקונוונציית הכתיבה.',
    'Bug fix in submitting user comments on manuscripts.': 'תיקון באג בשליחת הערות משתמש על כתבי יד.',
    # v7.13.0 What's New (Research-Grade Export & Polish) — desktop bar + dialog
    'New: improved Excel downloads and transcription line numbers.': 'חדש: הורדות אקסל משופרות ומספור שורות בתעתיקים.',
    "Excel downloads are now a 4-sheet research workbook: Search Results, Manuscripts, Bibliography, and Credits and Info. Includes full text plus links to library viewers and images.": 'הורדות אקסל הופכות לחוברת מחקרית בת 4 גיליונות: תוצאות חיפוש, כתבי יד, ביבליוגרפיה וקרדיטים ומידע. כולל טקסט מלא וקישורים לצפייה בספרייה ולתמונות.',
    "Line numbering in transcriptions: when viewing a manuscript, line numbers appear beside the text. Toggle via the '# Lines' button.": "מספור שורות בתעתיקים: בעיון בכתב יד מופיעים מספרי שורות לצד הטקסט. ניתן להפעיל ולכבות בכפתור '# שורות'.",
    "Bug fix: when merging lists between the website and the desktop app, items no longer duplicate in the desktop app. Pre-existing duplicates from past syncs clean up automatically on the next sync.": "תוקן באג: בעת מיזוג רשימות בין האתר לתוכנה, פריטים אינם משוכפלים עוד בתוכנה. כפילויות קיימות מסנכרונים קודמים יתאחדו אוטומטית בסנכרון הבא.",
    'Volume-Aware Browse — manuscripts with multiple microfilm scans now show a volume selector. This fixes a bug where images did not match the transcription text. Each volume displays its own images and text, with navigation that stays within the active volume.': 'עיון מודע כרכים — כתבי יד עם מספר סריקות מיקרופילם מציגים כעת בורר כרכים. תיקון באג שבו התמונות לא התאימו לטקסט התעתוק. כל כרך מציג את התמונות והטקסט שלו, עם ניווט שנשאר בתוך הכרך הפעיל.',
    'Visual Similarity — a new button in Browse shows similar manuscripts based on the FJMS (Friedberg Genizah Project) visual analysis algorithm, with similarity score, domain, and library. You can search within the suggestions or add to puzzle.': 'דמיון חזותי — כפתור חדש בעיון מציג כתבי יד דומים על בסיס אלגוריתם הניתוח החזותי של פרויקט פרידברג (FJMS), עם ציון דמיון, תחום וספרייה. ניתן לחפש בתוך ההצעות או להוסיף לפאזל.',
    'Visual Similarity — a new button in Browse shows similar manuscripts from the Friedberg Project visual algorithm, with similarity score, domain, and library. You can search within the suggestions or add to puzzle.': 'דמיון חזותי — כפתור חדש בדפדוף מציג כתבי יד דומים לפי האלגוריתם החזותי של פרויקט פרידברג, עם ציון דמיון, תחום וספרייה. ניתן לחפש בתוך ההצעות או להוסיף לפאזל.',
    'Auto-default to available images — when NLI images are unavailable, the system automatically loads from Manchester, Cambridge, or JTS sources.': 'מעבר אוטומטי לתמונות זמינות — כאשר תמונות הספרייה הלאומית אינן זמינות, המערכת טוענת אוטומטית ממנצ\'סטר, קיימברידג\' או JTS.',
    'Volume-aware community data — corrections and comments are now tagged per volume, so notes on Volume 2 only appear when browsing Volume 2.': 'נתוני קהילה מודעי כרכים — תיקונים והערות מתויגים כעת לפי כרך, כך שהערות על כרך 2 מופיעות רק בעיון בכרך 2.',
    'Exclude known manuscripts — hide manuscripts you already reviewed from results. Choose from saved lists, upload a file, or paste shelfmarks.': 'החרגת כתבי יד — הסתירו כתבי יד שכבר סקרתם מתוצאות החיפוש. בחרו מרשימות שמורות, העלו קובץ או הדביקו מספרי מדף.',
    'Exclude known manuscripts — hide known manuscripts from search results. Choose from saved lists, upload a file, or paste shelfmarks.': 'החרגת כתבי יד מוכרים — הסתירו כתבי יד ידועים מתוצאות החיפוש. בחרו מרשימות שמורות, העלו קובץ, או הדביקו סימני מדף.',
    'Resolution report — before applying exclusions, see per-row status: found, not found, or duplicate.': 'דו"ח איתור — לפני ההחרגה, צפו בסטטוס לכל שורה: נמצא, לא נמצא, כפול.',
    'WYSIWYG export — Excel, CSV, and Word exports include only visible (non-excluded) manuscripts.': 'ייצוא WYSIWYG — ייצוא לאקסל, CSV או Word כולל רק כתבי יד גלויים.',
    'items': 'פריטים',
    # Visual Similarity translations
    'Visual Similarity': 'דמיון חזותי',
    'No visual similarity suggestions': 'אין הצעות דמיון חזותי',
    'No visual similarity suggestions are available for this manuscript.': 'אין הצעות דמיון חזותי זמינות עבור כתב יד זה.',
    'Could not load visual similarity data. Try again later.': 'לא ניתן לטעון נתוני דמיון חזותי. נסה שוב מאוחר יותר.',
    'Loading visual similarity suggestions...': 'טוען הצעות דמיון חזותי...',
    'Visual similarity suggestions from FJMS image analysis': 'הצעות דמיון חזותי מניתוח תמונות של פרידברג',
    'Search in visual suggestions': 'חפש בהצעות דמיון חזותי',
    'Browse suggestions': 'עיון בהצעות',
    'Search within suggestions': 'חפש בתוך ההצעות',
    'Union (any manuscript)': 'איחוד (כל כתב יד)',
    'Intersection (all manuscripts)': 'חיתוך (כל כתבי היד)',
    'Browse manuscript': 'עיון בכתב יד',
    'Add to puzzle': 'הוספה לפאזל',
    'Visual Similarity results for': 'תוצאות דמיון חזותי עבור',
    'Has visual suggestions': 'יש הצעות דמיון חזותי',
    'Visual similarity partners': 'שותפים לדמיון חזותי',
    'Rank': 'דירוג',
    'Sort': 'מיון',
    'Could not load data': 'לא ניתן לטעון נתונים',
    'suggestions': 'הצעות',
    'Sort by:': 'מיון לפי:',
    'Search restricted to visual suggestions for': 'חיפוש מוגבל להצעות חזותיות עבור',
    'Clear VS restriction': 'נקה הגבלת דמיון חזותי',
    'Downloading...': 'מוריד...',
    'Download failed': 'ההורדה נכשלה',
    'Visual suggestions for': 'הצעות חזותיות עבור',
    'No visual suggestions found for this manuscript.': 'לא נמצאו הצעות דמיון חזותי לכתב יד זה.',
    'Add as Join': 'הוסף כצירוף',
    'Pick from visual suggestions': 'בחר מהצעות דמיון חזותי',
    # Visual Similarity dialog enrichment (web)
    'Original manuscript': 'כתב יד מקורי',
    'Show details': 'הצג פרטים',
    'No image available': 'אין תמונה זמינה',
    'No text available': 'אין טקסט זמין',
    'Show more': 'הצג עוד',
    'remaining': 'נותרו',
    'from visual similarity': 'מדמיון חזותי',
    # Tooltip for the per-card image-number chip after the shelfmark
    'Image number': 'מספר תמונה',

    # MyLibraryTab UI strings
    "My Library": "הספרייה שלי",
    "Indexed folders:": "תיקיות באינדקס:",
    "File status:": "סטטוס קבצים:",
    "Add Folder…": "הוסף תיקייה…",
    "Select folder to index": "בחר תיקייה לאינדקס",
    "Folder already covered": "תיקייה כבר מכוסה",
    "Already registered": "כבר רשום",
    "This folder is already registered.": "תיקייה זו כבר רשומה.",
    "My Library Error": "שגיאה בספרייה המקומית",
    "Remove folder": "הסר תיקייה",
    "Remove '{}' from My Library?\n\nAll indexed files from this folder will be removed from search results.": "להסיר את '{}' מהספרייה המקומית?\n\nכל הקבצים שאינדוקסו בתיקייה זו יוסרו מתוצאות החיפוש.",
    "Remove failed": "ההסרה נכשלה",
    "Add folder — pre-scan": "הוסף תיקייה — סריקה מוקדמת",
    "Refresh — pre-scan": "רענן — סריקה מוקדמת",
    "Too large (>100 MB)": "גדול מדי (>100 מ\"ב)",
    "Suspicious archive": "ארכיון חשוד",
    "Index size: — / — free": "גודל אינדקס: — / — פנוי",
    "⚠ low merge headroom": "⚠ מעט מקום למיזוג",
    "Scanning folder — please wait…": "סורק תיקייה — נא להמתין…",
    "Filename": "שם קובץ",
    "Files: {:,}": "קבצים: {:,}",
    "Total size: {}": "גודל כולל: {}",
    "Performance may degrade. Do you want to continue?": "הביצועים עלולים להיפגע. האם להמשיך?",
    "Adding folder '{}' will index {:,} files ({}).": "הוספת תיקייה '{}' תאנדקס {:,} קבצים ({}).",
    "Refreshing {:d} folder(s) will index {:,} files total ({}).": "רענון {:d} תיקיות יאנדקס {:,} קבצים בסך הכול ({}).",
    "Folder not found at {} — files remain indexed from last scan.": "תיקייה לא נמצאה ב-{} — הקבצים ממשיכים להיות מאונדקסים מהסריקה האחרונה.",
    "Cancelled": "בוטל",
    "Encoding error": "שגיאת קידוד",
    "Corrupt encoding": "קידוד פגום",
    "No text layer": "אין שכבת טקסט",
    "Unsupported": "לא נתמך",
    "Indexed LOCAL file — no extracted text available. Use 'Open file' to view the original.": "קובץ מאונדקס — אין טקסט מחולץ זמין. השתמש ב'פתח קובץ' לצפייה במקור.",
    "Local file": "קובץ מקומי",
    "Open file": "פתח קובץ",
    "Open this file with the default application (LOCAL documents only)": "פתח קובץ זה עם היישום ברירת המחדל (מסמכים מקומיים בלבד)",
    # v7.16 — "Open file location" / "Copy file location" (LOCAL file actions)
    "Open file location": "פתח את מיקום הקובץ",
    "Copy file location": "העתק את מיקום הקובץ",
    "Copy filename": "העתק שם קובץ",
    "Open the containing folder and select this file": "פתח את התיקייה המכילה ובחר את הקובץ",
    "Open the containing folder and select this file (LOCAL documents only)": "פתח את התיקייה המכילה ובחר את הקובץ (מסמכים מקומיים בלבד)",
    "Last scan: {} new files indexed, {} up to date": "סריקה אחרונה: {} קבצים חדשים אונדקסו, {} מעודכנים",
    # Opt-out tree widget UI strings
    "File status & opt-outs:": "סטטוס קבצים ואפשרויות ביטול:",
    "Folder contents": "תכולת תיקייה",
    # Per-folder opt-out checkbox in the My Library folders list
    "Uncheck to exclude this whole folder from search": "בטלו את הסימון כדי להחריג את כל התיקייה מהחיפוש",
    # Reset My Library bilingual strings (registered
    # for tr() callers; the confirm dialog body uses inline EN/HE branching
    # per CURRENT_LANG since the QLineEdit accepts both literal tokens).
    "Reset My Library": "אפס את הספרייה המקומית",
    "Stop or resolve the active scan first": "עצור או פתור את הסריקה הפעילה תחילה",
    "Delete all LOCAL index data and start fresh": "מחק את כל המידע של הספרייה המקומית והתחל מחדש",
    # "Re-index All" forces re-extraction of every committed file
    # to pick up extractor improvements (e.g. RTL word-order + intra-block
    # newline collapse fixes). Goes through the normal
    # background worker so it stays cancellable and progress-tracked.
    "Re-index All": "אנדקס מחדש הכל",
    "Re-extract all indexed files? This may take a while on large libraries.": "לאנדקס מחדש את כל הקבצים? פעולה זו עלולה לקחת זמן רב בספריות גדולות.",
    "Confirm re-index": "אישור אינדוקס מחדש",
    "Nothing to re-index": "אין מה לאנדקס מחדש",
    "Force re-extraction of every indexed file": "כפה אינדוקס מחדש של כל הקבצים",
}

# === Tier-3 i18n coverage ===
# Strings previously absent from TRANSLATIONS so Hebrew users saw English (and a
# few where English users saw Hebrew). Added via .update() to avoid editing the
# 2,700-key literal above. See docs/OPEN_ISSUES.md "Pre-existing i18n coverage gaps".
TRANSLATIONS.update({
    # --- Lists / Projects (web project_tree, add_to_list_dialog) ---
    "(No project - standalone)": "(ללא פרויקט - עצמאי)",
    "Add to project (optional)": "הוסף לפרויקט (אופציונלי)",
    "Color is inherited from project, or gold for standalone lists.": "הצבע נורש מהפרויקט, או זהב לרשימות עצמאיות.",
    "Color will be inherited from the project, or gold for standalone lists.": "הצבע יירש מהפרויקט, או זהב לרשימות עצמאיות.",
    "In List": "ברשימה",
    "Create project": "צור פרויקט",
    "Create Project": "צור פרויקט",
    "Standalone Lists": "רשימות עצמאיות",
    "Choose a shelfmark in the list to preview it here.": "בחרו מספר מדף ברשימה כדי לראות כאן תצוגה מקדימה שלו.",
    # My Lists: several items chosen at once (web/pages/lists.py)
    "Choose": "בחירה",
    "Choose all shelfmarks": "בחירת כל מספרי המדף",
    "{n} chosen": "נבחרו {n}",
    "Open in the Reading Desk": "פתיחה בשולחן העיון",
    "Add to the Puzzle": "הוספה לפאזל",
    "Remove from the list": "הסרה מהרשימה",
    "Remove 1 item from this list?": "להסיר פריט אחד מהרשימה?",
    "Remove {n} items from this list?": "להסיר {n} פריטים מהרשימה?",
    "{n} items removed from the list": "{n} פריטים הוסרו מהרשימה",
    "No lists yet": "אין רשימות עדיין",
    "Create a project or list to get started": "צור פרויקט או רשימה כדי להתחיל",
    "No lists in this project": "אין רשימות בפרויקט זה",
    "Projects group related lists together. Color is assigned automatically.": "פרויקטים מקבצים יחד רשימות קשורות. הצבע מוקצה אוטומטית.",
    "Please enter a project name": "אנא הזינו שם פרויקט",
    "Project created": "הפרויקט נוצר",
    "Failed to create project": "יצירת הפרויקט נכשלה",
    "Project renamed to": "שם הפרויקט שונה ל-",
    "Failed to rename project": "שינוי שם הפרויקט נכשל",
    "List renamed to": "שם הרשימה שונה ל-",
    "Failed to rename list": "שינוי שם הרשימה נכשל",
    "Delete Project?": "למחוק פרויקט?",
    "This project has": "לפרויקט זה יש",
    "Also delete all lists in this project": "מחק גם את כל הרשימות בפרויקט זה",
    "If unchecked, lists will become standalone.": "אם לא מסומן, הרשימות יהפכו לעצמאיות.",
    "Project deleted": "הפרויקט נמחק",
    "Failed to delete project": "מחיקת הפרויקט נכשלה",
    "Failed to delete list": "מחיקת הרשימה נכשלה",
    "Failed to update list": "עדכון הרשימה נכשל",
    "Project": "פרויקט",

    # --- Corrections / Discoveries / Comments ---
    "Error submitting report": "שגיאה בשליחת הדיווח",
    "My Pending Corrections": "התיקונים הממתינים שלי",
    "Correction published": "התיקון פורסם",
    "Correction updated": "התיקון עודכן",
    "Please login to submit corrections": "אנא התחבר כדי לשלוח תיקונים",
    "Notes about your correction": "הערות על התיקון שלך",
    "Rejected by reviewer": "נדחה על ידי הבודק",
    "Delete Correction?": "למחוק תיקון?",
    "Loading your edits...": "טוען את העריכות שלך...",
    "Loading your comments...": "טוען את ההערות שלך...",
    "Login / Register": "התחברות / הרשמה",
    "Login to submit comments": "התחבר כדי לשלוח הערות",
    "Please login first": "אנא התחבר תחילה",
    "User not found": "המשתמש לא נמצא",
    "Discovery pinned": "התגלית ננעצה",
    "Discovery hidden": "התגלית הוסתרה",
    "Discovery unhidden": "הסתרת התגלית בוטלה",
    "Discovery unpinned": "נעיצת התגלית בוטלה",
    "Comments for": "הערות עבור",
    "replies": "תגובות",
    "Your correction has been submitted for review": "התיקון שלך נשלח לבדיקה",
    "Issue": "בעיה",
    "(no corrected text)": "(אין טקסט מתוקן)",

    # --- Reading Desk ---
    "Add current manuscript to Reading Desk": "הוסף את כתב היד הנוכחי לשולחן העיון",
    "Add to Desk": "הוסף לשולחן",
    "Add to Reading Desk": "הוסף לשולחן העיון",
    "Open the Reading Desk with this manuscript, and add others beside it": "פתיחת שולחן העיון עם כתב היד הזה, והוספת כתבי יד נוספים לצידו",
    "Add a manuscript": "הוספת כתב יד",
    "1 manuscript": "כתב יד אחד",
    "Add them all to the Reading Desk": "הוסף את כולם לשולחן העיון",
    # Browse's shelf picker, its switch for several at once
    "Open more than one": "פתיחת כמה כתבי יד",
    "Open them in the Reading Desk": "פתח אותם בשולחן העיון",
    "Several to the Reading Desk": "כמה לשולחן העיון",
    "Pick several from the shelf for the Reading Desk": "בחירת כמה כתבי יד מהמדף לשולחן העיון",
    "{n} added to the Reading Desk": "{n} נוספו לשולחן העיון",
    "At most {n} are added at a time": "לכל היותר {n} נוספים בכל פעם",
    "Add to View": "הוסף לתצוגה",
    "Already in Reading Desk": "כבר בשולחן העיון",
    "All items already in Reading Desk": "כל הפריטים כבר בשולחן העיון",
    "Exit Reading Desk": "צא משולחן העיון",
    "Open in Reading Desk": "פתח בשולחן העיון",
    "Reading Desk": "שולחן עיון",
    "added to Reading Desk": "נוסף לשולחן העיון",
    # Reading Desk, document mode: the document's text once (web/pages/browse_desk_document.py)
    "By fragment": "לפי קטע",
    # Reading Desk, image side (web/pages/browse_desk_images.py)
    "One at a time": "תמונה אחת",
    "All images": "כל התמונות",
    "images": "תמונות",
    "Image Adjustments": "התאמות תמונה",
    # The desk's order: a fragment up or down (web/pages/browse_desk_images.py::move_buttons)
    "Move up": "העבר למעלה",
    "Move down": "העבר למטה",
    # Each desk image's links menu (web/pages/browse_desk_links.py)
    "No links": "אין קישורים",
    # Reading Desk, puzzle images: the pictures of a join's saved puzzles, several at once
    # (web/pages/browse_desk_puzzle.py)
    "Puzzle images": "תמונות פאזל",
    "Looking for puzzles of these fragments…": "מחפש פאזלים של הקטעים…",
    "No puzzle of these fragments yet.": "עדיין אין פאזל של הקטעים האלה.",
    "Arrange in Puzzle": "סידור בפאזל",
    "Preparing the puzzle image…": "מכין את תמונת הפאזל…",
    "The puzzle image could not be prepared.": "לא ניתן היה להכין את תמונת הפאזל.",
    "Puzzles shown": "פאזלים מוצגים",
    "Choose the puzzles to show.": "בחרו את הפאזלים להצגה.",
    "Arrange the fragments on the desk in another puzzle: another page, or the other side":
        "סידור הקטעים שבשולחן בפאזל נוסף: דף אחר, או הצד השני",
    "This join has too many fragments to show here. Open it in the Puzzle.": "בצירוף הזה יותר מדי קטעים להצגה כאן. פתחו אותו בפאזל.",
    "Your saved join": "צירוף שמור שלך",
    "Published by {}": "פורסם על ידי {}",
    "{on} of this document's {total} fragments are on the desk": "{on} מתוך {total} קטעי המסמך בשולחן העיון",

    # --- Browse / image controls ---
    "Add Notes": "הוסף הערות",
    "Add by shelfmark...": "הוסף לפי מספר מדף...",
    "Fullscreen Edit": "עריכה במסך מלא",
    "Fullscreen Image": "תמונה במסך מלא",
    "Close fullscreen (Esc)": "סגור מסך מלא (Esc)",
    "Reset View": "אפס תצוגה",
    "Reset view": "אפס תצוגה",
    "Reset adjustments": "אפס התאמות",
    "Rotate Left": "סובב שמאלה",
    "Rotate Right": "סובב ימינה",
    "Rotate left": "סובב שמאלה",
    "Rotate right": "סובב ימינה",
    "Rotate Left 90": "סובב שמאלה 90°",
    "Rotate Right 90": "סובב ימינה 90°",
    "Next image": "התמונה הבאה",
    "Previous image": "התמונה הקודמת",
    "Show original title": "הצג כותרת מקורית",
    "Part Title": "כותרת החלק",
    "No text for this page": "אין טקסט לעמוד זה",
    "View Cambridge images": "צפה בתמונות קיימברידג׳",
    "View JTS images": "צפה בתמונות JTS",
    "View Manchester images": "צפה בתמונות מנצ׳סטר",
    "View NLI images": "צפה בתמונות הספרייה הלאומית",
    "View Oxford images": "צפה בתמונות אוקספורד",
    "Viewing Cambridge images": "מציג תמונות קיימברידג׳",
    "Viewing JTS images": "מציג תמונות JTS",
    "Viewing Manchester images": "מציג תמונות מנצ׳סטר",
    "Viewing NLI images": "מציג תמונות הספרייה הלאומית",
    "Viewing Oxford images": "מציג תמונות אוקספורד",
    "Open in Manchester LUNA": "פתח ב-Manchester LUNA",
    "Open in Princeton Digital Library": "פתח בספריית פרינסטון הדיגיטלית",
    "Open in external library website": "פתח באתר הספרייה החיצוני",

    # --- Search / variant / filter controls ---
    "Select which corpus to search": "בחר באיזה מאגר לחפש",
    "Regex: Advanced pattern matching": "Regex: התאמת תבניות מתקדמת",
    "Variant intensity: more pairs = more results but slower": "עוצמת וריאנטים: יותר זוגות = יותר תוצאות אך איטי יותר",
    "Total estimated variants for all words in query": "סך הווריאנטים המשוערים לכל המילים בשאילתה",
    "Max character changes per word (1-3)": "מקסימום שינויי תווים למילה (1-3)",
    "Letter changes per word at this level (1-3)": "שינויי אותיות למילה ברמה זו (1-3)",
    "Filter results by physical measurements (post-search)": "סנן תוצאות לפי מידות פיזיות (לאחר החיפוש)",
    "Variant search (uses slider level)": "חיפוש וריאנטים (משתמש ברמת סרגל הבחירה)",
    "Variant intensity": "עוצמת וריאנטים",
    "Number of variant pairs to use. Higher = more substitutions but slower search.\nBased on frequency: top pairs are most common HTR confusions.": "מספר זוגות הווריאנטים לשימוש. גבוה יותר = יותר תחליפים אך חיפוש איטי יותר.\nמבוסס על תדירות: הזוגות המובילים הם בלבולי ה-HTR הנפוצים ביותר.",
    "Use Dynamic Corpus Stats (HTR-Aware)": "השתמש בסטטיסטיקת מאגר דינמית (מודעת HTR)",
    "Analyzes the corpus to detect and penalize HTR errors (e.g., if 'Tet' appears 4x more than expected, it is treated as noise). Saves a report to Reports folder.": "מנתח את המאגר כדי לזהות ולקנוס שגיאות HTR (לדוגמה, אם 'טית' מופיעה פי 4 מהצפוי, היא נחשבת לרעש). שומר דוח בתיקיית הדוחות.",
    "Subject Domain": "תחום נושא",
    "Filter domains...": "סנן תחומים...",
    "Date Range": "טווח תאריכים",
    "Counting...": "סופר...",
    "No shelfmarks match": "אין מספרי מדף תואמים",
    "All shelfmarks (no filters)": "כל מספרי המדף (ללא סינון)",
    "From": "מ-",
    "To": "עד",
    "Normalized": "מנורמל",
    "Click to remove this filter": "לחץ כדי להסיר סינון זה",
    "Active exclusions": "החרגות פעילות",
    "Removed": "הוסר",
    "All exclusions cleared": "כל ההחרגות נוקו",
    "Excluded {} shelfmarks from results": "הוחרגו {} מספרי מדף מהתוצאות",
    "No word search exclusions to import": "אין החרגות מחיפוש מילים לייבוא",
    "Imported": "יובא",
    "Selected: 0": "נבחרו: 0",
    "Clear All Exclusions": "נקה את כל ההחרגות",
    "Re-running search from history": "מריץ מחדש חיפוש מההיסטוריה",
    "sources": "מקורות",

    # --- List cloud-sync dialog (desktop) ---
    "Could not load cloud lists. You can still upload your local lists.": "לא ניתן לטעון רשימות מהענן. עדיין ניתן להעלות את הרשימות המקומיות שלך.",
    "Your account has lists in the cloud. How would you like to sync?": "בחשבונך יש רשימות בענן. כיצד תרצה לסנכרן?",
    "Upload your local lists to the cloud?": "להעלות את הרשימות המקומיות שלך לענן?",
    "Local Lists (this device)": "רשימות מקומיות (מכשיר זה)",
    "No local lists": "אין רשימות מקומיות",
    "Cloud Lists (your account)": "רשימות בענן (החשבון שלך)",
    "No cloud lists": "אין רשימות בענן",
    "Download from Cloud": "הורד מהענן",
    "Add cloud lists to this device (keeps both)": "הוסף רשימות מהענן למכשיר זה (שומר את שתיהן)",
    "Upload to Cloud": "העלה לענן",
    "Push local lists to your account": "דחוף רשימות מקומיות לחשבונך",
    "Merge Both": "מזג את שתיהן",
    "Download cloud AND upload local (combine everything)": "הורד מהענן וגם העלה מקומי (שלב הכול)",
    "Skip": "דלג",
    "Don't download from your account now. Uploads continue: until you log out or close the program, your lists are uploaded to your account after each change.":
        "לא להוריד מהחשבון כעת. ההעלאות נמשכות: עד שתתנתק או תסגור את התוכנה, הרשימות יועלו לחשבונך אחרי כל שינוי.",
    "Syncing lists...": "מסנכרן רשימות...",
    "Sync": "סנכרן",
    "Sync Complete": "הסנכרון הושלם",
    "Sync Error": "שגיאת סנכרון",
    "Downloaded {lists} lists and {items} items from cloud.": "הורדו {lists} רשימות ו-{items} פריטים מהענן.",
    "Uploaded {lists} lists and {items} items to cloud.": "הועלו {lists} רשימות ו-{items} פריטים לענן.",
    "Lists merged successfully! Downloaded {dl} lists, uploaded {ul} lists.": "הרשימות מוזגו בהצלחה! הורדו {dl} רשימות, הועלו {ul} רשימות.",
    "Your lists on this computer could not be backed up, so nothing was downloaded. Check that the data folder can be written to, then try again.":
        "לא ניתן היה לגבות את הרשימות שבמחשב הזה, ולכן לא הורד דבר. יש לוודא שאפשר לכתוב לתיקיית הנתונים, ולנסות שוב.",
    "The cloud lists were downloaded, but the upload failed: {}": "הרשימות מהענן הורדו, אבל ההעלאה נכשלה: {}",
    # Result lines about notes, each with its count, under the dialog's message (success or failure)
    "Notes that differ between this computer and your account: {}. They were left as they are; Merge Both keeps both versions.":
        "הערות שונות בין המחשב הזה לחשבונך: {}. הן נשארו כפי שהן; 'מזג את שתיהן' ישמור את שתי הגרסאות.",
    "Notes that differed between this computer and your account: {}. Both versions were kept; the account's text is under the line \"--- {} ---\".":
        "הערות שהיו שונות בין המחשב הזה לחשבונך: {}. שתי הגרסאות נשמרו; הנוסח מהחשבון מופיע מתחת לשורה \"--- {} ---\".",
    "Tags that differed between this computer and your account: {}. The tags from both were kept.":
        "תגיות שהיו שונות בין המחשב הזה לחשבונך: {}. התגיות משניהם נשמרו.",
    "Notes too long to update safely in your account: {}. They were not changed there and are kept on this computer.":
        "הערות ארוכות מכדי לעדכן אותן בבטחה בחשבונך: {}. הן לא שונו שם ונשמרות במחשב הזה.",
    # ...the same while lists.pkl cannot be saved, when nothing is kept on this computer
    "Notes too long to update safely in your account: {}. They were not changed there.":
        "הערות ארוכות מכדי לעדכן אותן בבטחה בחשבונך: {}. הן לא שונו שם.",
    # List sync off the UI thread: the preview, progress and cancel lines
    "Checking the lists in your account...": "בודק את הרשימות בחשבונך...",
    "Waiting for the list sync that is already running...": "ממתין לסיום סנכרון הרשימות שכבר פועל...",
    "Downloading list {} of {}...": "מוריד רשימה {} מתוך {}...",
    "Uploading list {} of {}...": "מעלה רשימה {} מתוך {}...",
    "Removing entries from your account...": "מסיר פריטים מחשבונך...",
    "List sync cancelled. Nothing was changed on this computer.": "סנכרון הרשימות בוטל. דבר לא שונה במחשב הזה.",
    "Upload stopped. The rest of your changes are saved on this computer but have not reached your account yet.":
        "ההעלאה נעצרה. שאר השינויים שמורים במחשב הזה, אבל עדיין לא הגיעו לחשבונך.",
    "The cloud lists were downloaded, but the upload was stopped. The rest of your changes are saved on this computer but have not reached your account yet.":
        "הרשימות מהענן הורדו, אבל ההעלאה נעצרה. שאר השינויים שמורים במחשב הזה, אבל עדיין לא הגיעו לחשבונך.",
    "Some notes differ from your account and were not uploaded. To keep both versions, use Sync lists now, then Merge Both.":
        "יש הערות ששונות מאלה שבחשבונך ולכן לא הועלו. כדי לשמור את שתי הגרסאות, לחץ על 'סנכרן רשימות עכשיו' ואז על 'מזג את שתיהן'.",
    # The Lists tab's button, its tooltip, and its tooltip while logged out
    "Sync lists now": "סנכרן רשימות עכשיו",
    "Download, upload or merge your lists with your account on genizahsearch.com":
        "הורדה, העלאה או מיזוג של הרשימות עם החשבון שלך באתר genizahsearch.com",
    "Log in to sync your lists with your account": "יש להתחבר כדי לסנכרן את הרשימות עם החשבון שלך",
    # The website-removal prompt (desktop/lists_web_removals_dialog.py) and the line after it
    "Entries removed on the website": "פריטים שהוסרו באתר",
    "These entries were removed from your lists on genizahsearch.com. They are still on this computer, and until you choose they stay here and are not uploaded again.":
        "הפריטים האלה הוסרו מהרשימות שלך באתר genizahsearch.com. הם עדיין במחשב הזה, ועד שתבחר הם יישארו כאן ולא יועלו שוב.",
    "Decide later": "להחליט אחר כך",
    "Remove from this computer too": "להסיר גם מהמחשב הזה",
    "Keep it (and add it back on the website)": "להשאיר (ולהוסיף שוב לאתר)",
    "Remove all from this computer too": "להסיר את כולם גם מהמחשב הזה",
    "Keep all (and add them back on the website)": "להשאיר את כולם (ולהוסיף שוב לאתר)",
    "Choice": "בחירה",
    "Removed from their lists on this computer: {}. To be added back on the website: {}.":
        "הוסרו מהרשימות במחשב הזה: {}. יתווספו שוב לאתר: {}.",
    # A restored log-in at startup whose preview failed (offline): status bar
    "Could not reach your account to check the lists. List sync stays on; Sync lists now tries again.":
        "לא ניתן היה להתחבר לחשבונך כדי לבדוק את הרשימות. סנכרון הרשימות נשאר פעיל; 'סנכרן רשימות עכשיו' ינסה שוב.",
    # Log-out: the corner button while it runs, and the notice's paragraphs
    "Logging out...": "מתנתק...",
    "These lists were not uploaded before you logged out: {}. Your changes to them are saved on this computer and are uploaded after you next log in.":
        "הרשימות האלה לא הועלו לפני שהתנתקת: {}. השינויים בהן שמורים במחשב הזה ויועלו אחרי שתתחבר שוב.",
    "Your latest list changes were not uploaded before you logged out. They are saved on this computer and are uploaded after you next log in.":
        "השינויים האחרונים ברשימות לא הועלו לפני שהתנתקת. הם שמורים במחשב הזה ויועלו אחרי שתתחבר שוב.",
    "List sync was not on in this session, so your list changes were not uploaded. They are saved on this computer and are uploaded after you next log in.":
        "סנכרון הרשימות לא פעל בהפעלה הזו, ולכן השינויים ברשימות לא הועלו. הם שמורים במחשב הזה ויועלו אחרי שתתחבר שוב.",
    "Some notes differ from your account and were not uploaded. They are kept on this computer; after you next log in, use Sync lists now, then Merge Both, to keep both versions.":
        "יש הערות ששונות מאלה שבחשבונך ולכן לא הועלו. הן נשמרות במחשב הזה; אחרי שתתחבר שוב, לחץ על 'סנכרן רשימות עכשיו' ואז על 'מזג את שתיהן' כדי לשמור את שתי הגרסאות.",
    "Your lists cannot be saved on this computer at the moment ({} cannot be written). List changes that did not reach your account before you logged out are lost if you close the program before the file can be saved again.":
        "לא ניתן לשמור כרגע את הרשימות במחשב הזה (לא ניתן לכתוב את {}). שינויים ברשימות שלא הגיעו לחשבונך לפני שהתנתקת יאבדו אם תסגור את התוכנה לפני שיהיה אפשר לשמור את הקובץ שוב.",
    # The sync choice dialog's list rows: "• <name> (<n> items)", and "... and <k> more"
    "{} ({} items)": "{} ({} פריטים)",
    "... and {} more": "ועוד {}...",
    # The label between a note's two versions after a Download or Merge: "--- from the cloud ---"
    "from the cloud": "מהענן",
    # The sync layer's own messages (shared/lists_sync.py, shared/lists_manager.py)
    "Sync already in progress": "סנכרון כבר מתבצע",
    "Sync not available": "הסנכרון אינו זמין",
    "No Supabase client": "אין חיבור לשרת הענן",
    "Cloud sync not available": "הסנכרון לענן אינו זמין",
    "Unknown error": "שגיאה לא ידועה",
    "Sync stopped": "הסנכרון נעצר",
    "Uploaded {} item(s), but {} failed to upload to the cloud.": "הועלו {} פריטים, אבל {} לא הועלו לענן.",
    # lists.pkl could not be read at startup (desktop notice)
    "Lists restored from a backup": "הרשימות שוחזרו מגיבוי",
    "Your saved lists could not be read, so they were restored from a backup saved on {}. Changes made after that may be missing. The unreadable file is kept as {} in:\n{}":
        "לא ניתן היה לקרוא את הרשימות השמורות, ולכן הן שוחזרו מגיבוי שנשמר ב-{}. ייתכן ששינויים שנעשו אחרי מועד זה חסרים. הקובץ שלא ניתן היה לקרוא נשמר בשם {} בתיקייה:\n{}",
    "Lists could not be loaded": "לא ניתן היה לטעון את הרשימות",
    "Your saved lists could not be read and no readable backup was found, so your lists are empty. The unreadable file is kept as {} in:\n{}":
        "לא ניתן היה לקרוא את הרשימות השמורות ולא נמצא גיבוי קריא, ולכן הרשימות ריקות. הקובץ שלא ניתן היה לקרוא נשמר בשם {} בתיקייה:\n{}",
    # ...and lists.pkl could not even be copied aside, so no save can replace it
    "Lists cannot be saved": "לא ניתן לשמור את הרשימות",
    "Your saved lists could not be read, so they were restored from a backup saved on {}. Another program appears to be using the lists file, and until it can be read your lists cannot be saved: changes you make now may be lost. Close any other program that may be using the file and restart the application. The file is in:\n{}":
        "לא ניתן היה לקרוא את הרשימות השמורות, ולכן הן שוחזרו מגיבוי שנשמר ב-{}. נראה שתוכנה אחרת משתמשת בקובץ הרשימות, ועד שניתן יהיה לקרוא אותו לא ניתן לשמור את הרשימות: שינויים שייעשו עכשיו עלולים ללכת לאיבוד. יש לסגור כל תוכנה אחרת שעשויה להשתמש בקובץ ולהפעיל מחדש את התוכנה. הקובץ נמצא בתיקייה:\n{}",
    "Your saved lists could not be read and no readable backup was found, so your lists are empty. Another program appears to be using the lists file, and until it can be read your lists cannot be saved: changes you make now may be lost. Close any other program that may be using the file and restart the application. The file is in:\n{}":
        "לא ניתן היה לקרוא את הרשימות השמורות ולא נמצא גיבוי קריא, ולכן הרשימות ריקות. נראה שתוכנה אחרת משתמשת בקובץ הרשימות, ועד שניתן יהיה לקרוא אותו לא ניתן לשמור את הרשימות: שינויים שייעשו עכשיו עלולים ללכת לאיבוד. יש לסגור כל תוכנה אחרת שעשויה להשתמש בקובץ ולהפעיל מחדש את התוכנה. הקובץ נמצא בתיקייה:\n{}",
    # ...and a save during the session did not reach lists.pkl
    "Your lists could not be saved to {} in:\n{}\n\nChanges you make now may be lost until the file can be written. Another program may be using it or one of its backup files (.bak). Each later change tries again and saves everything once it succeeds.\n\nDetails: {}":
        "לא ניתן היה לשמור את הרשימות בקובץ {} בתיקייה:\n{}\n\nשינויים שייעשו עכשיו עלולים ללכת לאיבוד עד שניתן יהיה לכתוב את הקובץ. ייתכן שתוכנה אחרת משתמשת בו או באחד מקובצי הגיבוי שלו (.bak). כל שינוי נוסף ינסה לשמור שוב, וכשהשמירה תצליח יישמר הכול.\n\nפרטים: {}",
    "Your lists are not being saved: changes may be lost until {} can be written.":
        "הרשימות אינן נשמרות: שינויים עלולים ללכת לאיבוד עד שניתן יהיה לכתוב את {}.",

    # --- Data-update notification (desktop) ---
    "New research data available:": "נתוני מחקר חדשים זמינים:",
    "Total download:": "סך ההורדה:",
    "Download now?": "להוריד עכשיו?",
    "Data Update Available": "עדכון נתונים זמין",
    "Update Complete": "העדכון הושלם",
    "Research data has been updated. New data will be used immediately.": "נתוני המחקר עודכנו. הנתונים החדשים ישמשו באופן מיידי.",
    # The research-data update's progress and summary (desktop/data_update.py)
    "Research data update": "עדכון נתוני מחקר",
    "Preparing...": "בהכנה...",
    "Downloading {name} ({n} of {total})...": "מוריד את {name} ({n} מתוך {total})...",
    "Verifying {name} ({n} of {total})...": "בודק את {name} ({n} מתוך {total})...",
    "Waiting": "ממתין",
    "Downloading": "בהורדה",
    "Verifying": "בבדיקה",
    "Updated": "עודכן",
    "Not installed.": "לא מותקן.",
    "Not updated; version {version} stays in use.": "לא עודכן; גרסה {version} נשארת בשימוש.",
    "Not updated; the installed copy stays in use.": "לא עודכן; העותק המותקן נשאר בשימוש.",
    "none": "אין",
    "Some of the research data could not be updated.": "חלק מנתוני המחקר לא עודכנו.",
    "The research data could not be updated.": "לא ניתן היה לעדכן את נתוני המחקר.",
    "The update was cancelled. The files already updated are in use.": "העדכון בוטל. הקבצים שכבר עודכנו נמצאים בשימוש.",
    "The update was cancelled. Nothing was changed.": "העדכון בוטל. דבר לא שונה.",
    "installed, but the app still reads version {version}": "הותקן, אך התוכנה עדיין קוראת את גרסה {version}",
    "The download link is not a GenizahSearch release.": "קישור ההורדה אינו מגרסה רשמית של GenizahSearch.",
    "Network error: {detail}": "שגיאת רשת: {detail}",
    "The download stopped: {detail}": "ההורדה נעצרה: {detail}",
    "The download is incomplete: {got} of {want} bytes.": "ההורדה לא הושלמה: {got} מתוך {want} בתים.",
    "The server's file size ({got} bytes) does not match the update list ({want} bytes).": "גודל הקובץ בשרת ({got} בתים) אינו תואם לרשימת העדכונים ({want} בתים).",
    "The downloaded file's size ({got} bytes) does not match the update list ({want} bytes).": "גודל הקובץ שהורד ({got} בתים) אינו תואם לרשימת העדכונים ({want} בתים).",
    "The downloaded file's checksum does not match the update list.": "סכום הביקורת של הקובץ שהורד אינו תואם לרשימת העדכונים.",
    "The downloaded file is not a database.": "הקובץ שהורד אינו מסד נתונים.",
    "The downloaded database is damaged: {detail}": "מסד הנתונים שהורד פגום: {detail}",
    "Not enough disk space: {need} needed, {free} free.": "אין די מקום בכונן: נדרשים {need}, פנויים {free}.",
    "The installed file is in use. Restart the app and update again.": "הקובץ המותקן נמצא בשימוש. יש להפעיל את התוכנה מחדש ולעדכן שוב.",
    "Could not install the file: {detail}": "לא ניתן היה להתקין את הקובץ: {detail}",
    "Unexpected error: {detail}": "שגיאה לא צפויה: {detail}",
    # The Data Manager (desktop/data_manager.py, desktop/data_wording.py) and its items
    # (shared/data_catalog.py::SPECS)
    "Data Manager": "מנהל הנתונים",
    "Manage data...": "ניהול נתונים...",
    "Open Data Manager": "פתח את מנהל הנתונים",
    "Version: {version}": "גרסה: {version}",
    "Data": "נתונים",
    "Installed": "מותקן",
    "Not installed": "לא מותקן",
    "Damaged": "פגום",
    "Incompatible": "לא תואם",
    "Installed (removable)": "מותקן (ניתן להסרה)",
    "Failed (try again)": "נכשל (נסה שוב)",
    "from an earlier version of the app": "מגרסה קודמת של התוכנה",
    "in the program folder": "בתיקיית התוכנה",
    "downloaded": "הורד",
    "built here": "נבנה במחשב זה",
    "missing": "חסר",
    "Install {label} data": "התקן נתוני {label}",
    "Download": "הורד",
    "Cancel download": "בטל הורדה",
    "Repair": "תקן",
    "Check": "בדוק",
    "Build from Transcriptions.txt": "בנה מתוך Transcriptions.txt",
    "Update all": "עדכן הכול",
    "Reading the update list...": "קורא את רשימת העדכונים...",
    "Update list {seq} verified.": "רשימת העדכונים מס' {seq} אומתה.",
    "This version of the app cannot download data updates: it has no key to verify the update list. Your installed data stays in use.":
        "גרסה זו של התוכנה אינה יכולה להוריד עדכוני נתונים: אין בה מפתח לאימות רשימת העדכונים. הנתונים המותקנים נשארים בשימוש.",
    "The update list could not be verified; nothing was downloaded and the installed data stays in use.":
        "לא ניתן היה לאמת את רשימת העדכונים; דבר לא הורד, והנתונים המותקנים נשארים בשימוש.",
    "The update list is unavailable right now; try later. Your installed data is unchanged.":
        "רשימת העדכונים אינה זמינה כרגע; נסו מאוחר יותר. הנתונים המותקנים לא השתנו.",
    "GitHub is limiting requests from this address; try again later.":
        "שירות GitHub מגביל כרגע בקשות מכתובת זו; נסו שוב מאוחר יותר.",
    "The update list could not be read; your installed data is unchanged.":
        "לא ניתן היה לקרוא את רשימת העדכונים; הנתונים המותקנים לא השתנו.",
    "The update list could not be read. Check your connection and try again.":
        "לא ניתן היה לקרוא את רשימת העדכונים. בדקו את החיבור ונסו שוב.",
    "The update list was read but could not be saved on this computer. Check that the data folder can be written to and that the disk has free space, then try again.":
        "רשימת העדכונים נקראה, אך לא ניתן היה לשמור אותה במחשב הזה. יש לוודא שאפשר לכתוב לתיקיית הנתונים ושיש מקום פנוי בכונן, ולנסות שוב.",
    "An update is already running.": "עדכון כבר מתבצע.",
    "checking...": "בבדיקה...",
    "in progress: see the bar at the top of the main window": "בתהליך: ראו את הסרגל בראש החלון הראשי",
    "{mb} to download": "{mb} להורדה",
    "{size} / {mb} to download": "{size} / {mb} להורדה",
    "{done} of {total}": "{done} מתוך {total}",
    "The file is in use. Restart the app and remove it again.":
        "הקובץ נמצא בשימוש. יש להפעיל את התוכנה מחדש ולהסיר אותו שוב.",
    "{label} data is not installed on this computer.": "נתוני {label} אינם מותקנים במחשב זה.",
    "Open the Data Manager to install it?": "לפתוח את מנהל הנתונים כדי להתקין אותם?",
    "Remove the downloaded version {version} of {label}? The app will then use the copy an earlier version of the app left, version {bundled}.":
        "להסיר את גרסה {version} של {label} שהורדה? לאחר מכן התוכנה תשתמש בעותק שנשאר מגרסה קודמת של התוכנה, גרסה {bundled}.",
    "Remove the downloaded version {version} of {label}? The app will then use the copy an earlier version of the app left.":
        "להסיר את גרסה {version} של {label} שהורדה? לאחר מכן התוכנה תשתמש בעותק שנשאר מגרסה קודמת של התוכנה.",
    "Remove the downloaded version {version} of {label}? The app will then use the copy in the program folder, version {bundled}.":
        "להסיר את גרסה {version} של {label} שהורדה? לאחר מכן התוכנה תשתמש בעותק שבתיקיית התוכנה, גרסה {bundled}.",
    "Remove the downloaded version {version} of {label}? The app will then use the copy in the program folder.":
        "להסיר את גרסה {version} של {label} שהורדה? לאחר מכן התוכנה תשתמש בעותק שבתיקיית התוכנה.",
    "Remove the downloaded version {version} of {label}? The app will have none until it is downloaded again.":
        "להסיר את גרסה {version} של {label} שהורדה? לאחר מכן לא יהיה בתוכנה עותק כלשהו עד להורדה חוזרת.",
    "Remove the downloaded copy of {label}? The app will then use the copy an earlier version of the app left, version {bundled}.":
        "להסיר את העותק של {label} שהורד? לאחר מכן התוכנה תשתמש בעותק שנשאר מגרסה קודמת של התוכנה, גרסה {bundled}.",
    "Remove the downloaded copy of {label}? The app will then use the copy an earlier version of the app left.":
        "להסיר את העותק של {label} שהורד? לאחר מכן התוכנה תשתמש בעותק שנשאר מגרסה קודמת של התוכנה.",
    "Remove the downloaded copy of {label}? The app will then use the copy in the program folder, version {bundled}.":
        "להסיר את העותק של {label} שהורד? לאחר מכן התוכנה תשתמש בעותק שבתיקיית התוכנה, גרסה {bundled}.",
    "Remove the downloaded copy of {label}? The app will then use the copy in the program folder.":
        "להסיר את העותק של {label} שהורד? לאחר מכן התוכנה תשתמש בעותק שבתיקיית התוכנה.",
    "Remove the downloaded copy of {label}? The app will have none until it is downloaded again.":
        "להסיר את העותק של {label} שהורד? לאחר מכן לא יהיה בתוכנה עותק כלשהו עד להורדה חוזרת.",
    # The startup offer names an installed copy whose version cannot be read
    "installed (version unknown)": "מותקן (גרסה לא ידועה)",
    # The search index as a download, and no index at all (desktop/index_download.py)
    "There is no search index on this computer, and searching needs one.":
        "אין אינדקס חיפוש במחשב זה, והחיפוש זקוק לו.",
    "The search index is being built on this computer; download it when the build has ended.":
        "אינדקס החיפוש נבנה כעת במחשב זה; הורד אותו כשהבנייה תסתיים.",
    "The search index is being downloaded. Build it on this computer when the download has ended, or cancel the download in the Data Manager.":
        "אינדקס החיפוש מורד כעת. בנה אותו במחשב זה כשההורדה תסתיים, או בטל את ההורדה במנהל הנתונים.",
    "Downloading the search index...": "מוריד את אינדקס החיפוש...",
    "Downloading the search index: {pct}% ({done} of {total} GB). {keep}":
        "מוריד את אינדקס החיפוש: {pct}% ({done} מתוך {total} GB). {keep}",
    "Unpacking the search index: {pct}%. {keep}": "פורס את אינדקס החיפוש: {pct}%. {keep}",
    "Checking the downloaded search index... {keep}": "בודק את אינדקס החיפוש שהורד... {keep}",
    "Searching is unavailable until it is installed.": "החיפוש אינו זמין עד שהאינדקס יותקן.",
    "Not enough disk space: {need} GB needed, {free} GB free.": "אין די מקום בכונן: נדרשים {need} GB, פנויים {free} GB.",
    "A part of the search index does not match the update list.": "חלק מאינדקס החיפוש אינו תואם לרשימת העדכונים.",
    "Could not put the downloaded index in place: {detail}": "לא ניתן היה להציב את האינדקס שהורד במקומו: {detail}",
    "The downloaded search index is ready; it takes over when the local build ends.":
        "אינדקס החיפוש שהורד מוכן; הוא ייכנס לשימוש כשהבנייה המקומית תסתיים.",
    "The search index is installed.": "אינדקס החיפוש הותקן.",
    "The search index could not be downloaded; the index you had is unchanged.":
        "לא ניתן היה להוריד את אינדקס החיפוש; האינדקס שהיה לך לא השתנה.",
    "Note: {note}": "הערה: {note}",
    # The first run without research data (desktop/first_run_data.py)
    "Set up the research data": "הגדרת נתוני המחקר",
    "The search index and the research databases are not on this computer yet.":
        "אינדקס החיפוש ומאגרי המחקר עדיין אינם במחשב זה.",
    "Some of the research databases are not on this computer yet.": "חלק ממאגרי המחקר עדיין אינם במחשב זה.",
    "Download what you need now; the recommended items are ticked. You can add or remove data later in the Data Manager.":
        "הורד עכשיו את מה שדרוש לך; הפריטים המומלצים מסומנים. אפשר להוסיף או להסיר נתונים בהמשך במנהל הנתונים.",
    "The update list offers none of the missing data now.": "רשימת העדכונים אינה מציעה כעת אף אחד מהנתונים החסרים.",
    "The update list does not offer these now: {names}.": "רשימת העדכונים אינה מציעה כעת את אלה: {names}.",
    "{download} to download, {disk} on disk": "{download} להורדה, {disk} בכונן",
    "In all: {download} to download, about {disk} on disk.": "בסך הכול: {download} להורדה, כ-{disk} בכונן.",
    "Download ({size})": "הורד ({size})",
    # The index row's two ways: download it, or build it here from the transcriptions
    "Download the search index ({size})": "הורד את אינדקס החיפוש ({size})",
    "Slow connection? Download the transcriptions ({size}) and build the index on this computer":
        "חיבור איטי? הורד את התעתיקים ({size}) ובנה את האינדקס במחשב זה",
    "The build starts when the download ends; it takes a while and keeps the processor busy.":
        "הבנייה תתחיל כשההורדה תסתיים; היא אורכת זמן ומעסיקה את המעבד.",
    "Catalog mode, the PGP tags list and title translations will be ready the next time you start the app.": "מצב קטלוג, רשימת תגיות PGP ותרגומי הכותרות יהיו זמינים בהפעלה הבאה של התוכנה.",
    "Choose in the Data Manager...": "בחר במנהל הנתונים...",
    "Do not ask again": "אל תשאל שוב",
    "Some parts of the app read their data only when it starts (Catalog mode, the PGP tags list, title translations). Restart now?":
        "חלקים מהתוכנה קוראים את הנתונים רק בעת ההפעלה (מצב קטלוג, רשימת תגיות PGP, תרגומי כותרות). להפעיל מחדש כעת?",
    "The application cannot restart itself right now. The new data will be used the next time you start it.":
        "התוכנה אינה יכולה להפעיל את עצמה מחדש כרגע. הנתונים החדשים ישמשו בהפעלה הבאה.",
    # Offline data packs: From a folder or zip file, and the pack files beside the program
    # (shared/offline_pack.py, desktop/offline_pack.py)
    "All files": "כל הקבצים",
    "Install": "התקן",
    "Install research data from these files": "התקנת נתוני מחקר מקבצים אלה",
    "Reading the files...": "קורא את הקבצים...",
    "Update list {seq} verified. Tick what to install; what is not complete in these files cannot be installed from them.":
        "רשימת העדכונים מס' {seq} אומתה. סמן את מה שברצונך להתקין; מה שאינו שלם בקבצים אלה אי אפשר להתקין מהם.",
    "complete in these files: install version {version}": "שלם בקבצים אלה: התקנת גרסה {version}",
    "complete in these files: update to version {version}": "שלם בקבצים אלה: עדכון לגרסה {version}",
    "complete in these files: install version {version} again (repair)":
        "שלם בקבצים אלה: התקנה חוזרת של גרסה {version} (תיקון)",
    "incomplete: part {n} is in another file of this pack": "לא שלם: חלק {n} נמצא בקובץ אחר של החבילה",
    "incomplete: part {n} is in another file of this pack ({file})":
        "לא שלם: חלק {n} נמצא בקובץ אחר של החבילה ({file})",
    "not for this version of the app": "לא מיועד לגרסה זו של התוכנה",
    "the installed version is newer": "הגרסה המותקנת חדשה יותר",
    "not in these files": "לא נמצא בקבצים אלה",
    "not chosen": "לא נבחר",
    "Installing from the file...": "מתקין מהקובץ...",
    "Installing {name} from the file ({n} of {total})...": "מתקין את {name} מהקובץ ({n} מתוך {total})...",
    "Installing the research data from the files...": "מתקין את נתוני המחקר מהקבצים...",
    "Installing the research data from the data pack files beside the program...":
        "מתקין את נתוני המחקר מקובצי חבילת הנתונים שליד התוכנה...",
    "Installing the search index from the file...": "מתקין את אינדקס החיפוש מהקובץ...",
    "Copying the search index from the file: {pct}% ({done} of {total} GB). {keep}":
        "מעתיק את אינדקס החיפוש מהקובץ: {pct}% ({done} מתוך {total} GB). {keep}",
    "The search index could not be installed from the file; the index you had is unchanged.":
        "לא ניתן היה להתקין את אינדקס החיפוש מהקובץ; האינדקס שהיה לך לא השתנה.",
    "The search index is already being downloaded.": "אינדקס החיפוש כבר מורד כעת.",
    "The file could not be read: {detail}": "לא ניתן היה לקרוא את הקובץ: {detail}",
    "The research data from the files is installed.": "נתוני המחקר מהקבצים הותקנו.",
    "Some of the research data could not be installed from the files.": "חלק מנתוני המחקר לא הותקנו מהקבצים.",
    "The research data could not be installed from the files.": "לא ניתן היה להתקין את נתוני המחקר מהקבצים.",
    "The installation was cancelled. What was already installed is in use.":
        "ההתקנה בוטלה. מה שכבר הותקן נמצא בשימוש.",
    "The installation was cancelled. Nothing was changed.": "ההתקנה בוטלה. דבר לא שונה.",
    "The data pack files beside the program": "קובצי חבילת הנתונים שליד התוכנה",
    "The data pack files beside the program hold none of the missing data.":
        "קובצי חבילת הנתונים שליד התוכנה אינם מכילים אף אחד מהנתונים החסרים.",
    "These files could not be read.": "לא ניתן היה לקרוא את הקבצים האלה.",
    "{name} is not a GenizahSearch data pack.": "{name} אינו חבילת נתונים של GenizahSearch.",
    "{name} could not be read: {detail}": "לא ניתן היה לקרוא את {name}: {detail}",
    "These files hold different update lists ({a} and {b}).": "בקבצים אלה יש רשימות עדכונים שונות ({a} ו-{b}).",
    "No file was chosen.": "לא נבחר קובץ.",
    # A row's detail (the status's tooltip)
    "not installed": "לא מותקן",
    "not a database": "אינו מסד נתונים",
    "installed version is newer than the update list": "הגרסה המותקנת חדשה מזו שברשימת העדכונים",
    "downloaded copy; the update list does not offer it now": "עותק שהורד; רשימת העדכונים אינה מציעה אותו כעת",
    "no search index on this computer": "אין אינדקס חיפוש במחשב זה",
    "built on this computer (no build record)": "נבנה במחשב זה (ללא רישום של הבנייה)",
    "built on this computer": "נבנה במחשב זה",
    "Letter-level search in Parallels Search: parallels found letter by letter":
        "חיפוש ברמת האות בחיפוש מקבילות: מקבילות שנמצאות אות אחר אות",
    "Putting it in place": "מתקין",
    "The letter-level index is already being downloaded or built.": "האינדקס לחיפוש ברמת האות כבר יורד או נבנה.",
    "being built on this computer": "נבנה עכשיו במחשב הזה",
    "no letter-level index on this computer": "אין במחשב הזה אינדקס לחיפוש ברמת האות",
    "the update list's copy is for another version of the app": "העותק שברשימת העדכונים מיועד לגרסה אחרת של התוכנה",
    "A part of the letter-level index does not match the update list.": "חלק מהאינדקס לחיפוש ברמת האות אינו תואם לרשימת העדכונים.",
    "The letter-level index is being built on this computer; download it when the build has ended.":
        "האינדקס לחיפוש ברמת האות נבנה עכשיו במחשב הזה; הורידו אותו כשהבנייה תסתיים.",
    "Installing the letter-level index from the file...": "מתקין את האינדקס לחיפוש ברמת האות מהקובץ...",
    "Downloading the letter-level index...": "מוריד את האינדקס לחיפוש ברמת האות...",
    "The letter-level index is being built or replaced by another window; download it again when that has ended.":
        "האינדקס לחיפוש ברמת האות נבנה או מוחלף עכשיו בחלון אחר; הורידו אותו שוב כשזה יסתיים.",
    "The downloaded letter-level index could not be put in place; the index you had is still in use.":
        "לא ניתן היה להציב את האינדקס לחיפוש ברמת האות שהורד; האינדקס הקודם עדיין בשימוש.",
    "The letter-level index is installed.": "האינדקס לחיפוש ברמת האות הותקן.",
    "The letter-level index's folder cannot be written to: {detail}":
        "אי אפשר לכתוב לתיקייה של האינדקס לחיפוש ברמת האות: {detail}",
    "The letter-level index is being downloaded by another window of the app.":
        "האינדקס לחיפוש ברמת האות יורד עכשיו בחלון אחר של התוכנה.",
    "The letter-level index could not be installed from the file; the index you had is unchanged.":
        "לא ניתן היה להתקין את האינדקס לחיפוש ברמת האות מהקובץ; האינדקס הקודם לא השתנה.",
    "The letter-level index could not be downloaded; the index you had is unchanged.":
        "לא ניתן היה להוריד את האינדקס לחיפוש ברמת האות; האינדקס הקודם לא השתנה.",
    "the letter-level index is being downloaded": "האינדקס לחיפוש ברמת האות יורד",
    "The letter-level index is being downloaded. Build it on this computer when the download has ended, or cancel the download in the Data Manager.":
        "האינדקס לחיפוש ברמת האות יורד עכשיו. בנו אותו במחשב הזה כשההורדה תסתיים, או בטלו את ההורדה במנהל הנתונים.",
    "built on this computer, with the V0.7 transcriptions": "נבנה במחשב זה, עם התעתיקים של V0.7",
    "Replace the search index?": "להחליף את אינדקס החיפוש?",
    "Replace it": "להחליף",
    "Keep the one built here": "להשאיר את מה שנבנה כאן",
    "The search index on this computer was built here, and it includes the older V0.7 transcriptions. The downloaded index has the V0.8 transcriptions only, so searches would no longer find the V0.7 pages. To get them back, the index would have to be built here again.":
        "אינדקס החיפוש במחשב הזה נבנה כאן, והוא כולל גם את התעתיקים הישנים של V0.7. האינדקס שיורד כולל רק את התעתיקים של V0.8, ולכן החיפוש לא ימצא עוד את הדפים של V0.7. כדי להחזיר אותם, יהיה צורך לבנות את האינדקס כאן מחדש.",
    "The search index on this computer was built here, and there is no record of what it was built from. If it includes the older V0.7 transcriptions, those pages would be lost: the downloaded index has the V0.8 transcriptions only.":
        "אינדקס החיפוש במחשב הזה נבנה כאן, ואין רישום של מה שממנו נבנה. אם הוא כולל את התעתיקים הישנים של V0.7, הדפים האלה יאבדו: האינדקס שיורד כולל רק את התעתיקים של V0.8.",
    "The search index on this computer was built here. The downloaded index will replace it.":
        "אינדקס החיפוש במחשב הזה נבנה כאן. האינדקס שיורד יחליף אותו.",
    "version {version} available": "גרסה {version} זמינה",
    "downloaded, built {date}": "הורד, נבנה בתאריך {date}",
    "damaged": "פגום",
    "cannot be read": "לא ניתן לקרוא",
    "could not be inspected": "לא ניתן היה לבדוק",
    # Why a download failed (after "Network error:" / "The download stopped:")
    "the connection was lost.": "החיבור לשרת נותק.",
    "could not connect to the server.": "לא ניתן היה להתחבר לשרת.",
    "the server did not answer in time.": "השרת לא הגיב בזמן.",
    "the server refused the download ({code}).": "השרת סירב לבקשת ההורדה ({code}).",
    "the server refused the download.": "השרת סירב לבקשת ההורדה.",
    "an unexpected network problem.": "תקלת רשת לא צפויה.",
    "This version of the app cannot read the downloaded file: {detail}":
        "גרסה זו של התוכנה אינה יכולה לקרוא את הקובץ שהורד: {detail}",
    "The downloaded file is damaged (it does not decompress): {detail}":
        "הקובץ שהורד פגום (לא ניתן לפרוס אותו): {detail}",
    "The downloaded file is larger than the update list says.": "הקובץ שהורד גדול מהגודל שברשימת העדכונים.",
    # The items
    "Every text search in the transcriptions": "כל חיפוש טקסט בתעתיקים",
    "PGP documents": "מסמכי PGP",
    "PGP Documents": "מסמכי PGP",
    "Princeton Geniza Project descriptions, dates, people and tags":
        "תיאורים, תאריכים, אנשים ותגיות מפרויקט הגניזה של פרינסטון",
    "Friedberg catalogue details and joins": "פרטי קטלוג וצירופים מפרידברג",
    "From the Friedberg Genizah Project (FJMS): catalogue details, criteria filters and joins":
        "מפרויקט הגניזה של פרידברג (FJMS): פרטי קטלוג, סינון לפי קריטריונים וצירופים",
    "Visual similarity": "דמיון חזותי",
    "Similar-looking fragments (join suggestions)": "קטעים דומים במראם (הצעות לצירופים)",
    "National Library of Israel links": "קישורים לספרייה הלאומית",
    "NLI Crossref": "קישורים לספרייה הלאומית",
    "National Library of Israel record links": "קישורים לרשומות הספרייה הלאומית",
    "FGP transcriptions": "תעתיקי FGP",
    "Pages without a MiDRASH-v0.8 text": "דפים שאין להם טקסט של MiDRASH-v0.8",
    "New automatic readings of pages that MiDRASH-v0.8 has no transcription of":
        "תעתיקים אוטומטיים חדשים של דפים שאין להם תעתיק ב־MiDRASH-v0.8",
    "No MiDRASH-v0.8 text for this page": "אין לדף הזה טקסט של MiDRASH-v0.8",
    "Corrections to the transcriptions": "תיקונים לתעתיקים",
    "Takes out of a page's transcription a text that belongs to another manuscript": "מוציא מתעתיק של דף טקסט ששייך לכתב יד אחר",
    "Word places on the images": "מיקומי המילים בתמונות",
    "On Browse, point at a word to see it on the image, or at the image to find its word":
        "בעיון: הצבעה על מילה מסמנת אותה בתמונה, והצבעה על התמונה מסמנת את המילה בטקסט",
    "New automatic readings (MiDRASH-Dicta)": "תעתיקים אוטומטיים חדשים (MiDRASH-Dicta)",
    "Newer automatic transcriptions, searched and shown beside MiDRASH-v0.8":
        "תעתיקים אוטומטיים חדשים יותר, לחיפוש ולתצוגה לצד MiDRASH-v0.8",
    "Friedberg Genizah Project transcriptions and the scholarly transcriptions search":
        "תעתיקי פרויקט הגניזה של פרידברג והחיפוש בתעתיקים המדעיים",
    "Catalogue text": "טקסט הקטלוג",
    "Catalog mode: search in catalogue descriptions": "מצב קטלוג: חיפוש בתיאורי הקטלוג",
    "Shelfmark map": "מפת מספרי המדף",
    "Pick from the shelf; previous and next in shelf order": "בחירה מהמדף; הקודם והבא לפי סדר המדף",
    "Title translations": "תרגומי כותרות",
    "English and Hebrew translations of catalogue titles": "תרגומים לאנגלית ולעברית של כותרות הקטלוג",
    "Transcriptions (MiDRASH)": "תעתיקים (MiDRASH)",
    # The first-run window and the Data Manager after the first clean-machine test (2026-12-07)
    "Before you can search, the app needs its research data": "כדי לחפש, התוכנה צריכה את נתוני המחקר שלה",
    "MiDRASH transcriptions file": "קובץ התעתיקים של MiDRASH",
    "Recommended: the search index will be built from it on this computer.": "מומלץ: אינדקס החיפוש ייבנה ממנו במחשב הזה.",
    "Without it, nothing is built now; you can set it up later.": "בלעדיו לא ייבנה כלום עכשיו; אפשר להגדיר זאת מאוחר יותר.",
    "Not needed: the search index will be downloaded. Useful if you ever want to rebuild it.": "לא הכרחי: אינדקס החיפוש יגיע בהורדה. שימושי לבנייה מחדש שלו בעתיד.",
    "Letter-level search index": "אינדקס לחיפוש ברמת האות",
    "Fast parallels in Parallels Search": "מקבילות מהירות בחיפוש מקבילות",
    "Recommended: both indexes will be built from it on this computer.": "מומלץ: שני האינדקסים ייבנו ממנו במחשב הזה.",
    "Recommended: the letter-level index will be built from it on this computer (about 10 minutes).":
        "מומלץ: האינדקס לחיפוש ברמת האות ייבנה ממנו במחשב הזה (כ-10 דקות).",
    "Not needed: both indexes will be downloaded. Useful if you ever want to rebuild them.":
        "לא הכרחי: שני האינדקסים יורדו. שימושי לבנייה מחדש של האינדקסים בעתיד.",
    "Not needed: the letter-level index will be downloaded. Useful if you ever want to rebuild it.":
        "לא הכרחי: האינדקס לחיפוש ברמת האות יגיע בהורדה. שימושי לבנייה מחדש שלו בעתיד.",
    "Letter-level search works now.": "החיפוש ברמת האות פועל עכשיו.",
    "Letter-level search needs its index": "החיפוש ברמת האות צריך את האינדקס שלו",
    "It finds parallels in Parallels Search much faster than chunk search, with far fewer unrelated results. Its index is not on this computer yet.":
        "הוא מוצא מקבילות בחיפוש מקבילות מהר בהרבה מחיפוש מקטעים, עם הרבה פחות תוצאות לא רלוונטיות. האינדקס שלו עדיין לא נמצא במחשב הזה.",
    "Download: {download}, about {disk} on disk.": "הורדה: {download}, כ-{disk} בכונן.",
    "Build here instead: about 10 minutes, with about {need} GB free while it runs.":
        "בנייה כאן במקום זאת: כ-10 דקות, עם כ-{need} GB פנויים בזמן הבנייה.",
    "Build here: about 10 minutes, with about {need} GB free while it runs.":
        "בנייה כאן: כ-10 דקות, עם כ-{need} GB פנויים בזמן הבנייה.",
    "The transcriptions ({size}) are downloaded first, as they are not on this computer.":
        "קובץ התעתיקים של MiDRASH ({size}) יורד קודם, כי הוא לא נמצא במחשב הזה.",
    "Letter-level search needs its index, which is not on this computer. The update list does not offer it now, and the transcriptions it is built from are not here either; Settings › Data › Manage data shows both when they are offered.":
        "החיפוש ברמת האות צריך את האינדקס שלו, והוא לא נמצא במחשב הזה. רשימת העדכונים לא מציעה אותו עכשיו, וגם קובץ התעתיקים שממנו הוא נבנה לא נמצא כאן; כששניהם מוצעים, הם מופיעים בהגדרות › נתונים › ניהול נתונים.",
    "Build here instead": "לבנות כאן במקום זאת",
    "Build here": "לבנות כאן",
    "The letter-level index could not be downloaded now.": "לא ניתן להוריד עכשיו את האינדקס לחיפוש ברמת האות.",
    "The letter-level index is built on this computer after the search index (about 10 minutes more).":
        "האינדקס לחיפוש ברמת האות ייבנה במחשב הזה אחרי אינדקס החיפוש (כ-10 דקות נוספות).",
    "The letter-level index is being built on this computer (about 10 minutes); its window shows how far it is.":
        "האינדקס לחיפוש ברמת האות נבנה עכשיו במחשב הזה (כ-10 דקות); החלון שלו מראה את ההתקדמות.",
    "Indexes": "אינדקסים",
    "Slow connection? Leave an index out, and it is built on this computer from the transcriptions file instead.": "חיבור איטי? אפשר להשאיר אינדקס לא מסומן, והוא ייבנה במחשב הזה מקובץ התעתיקים במקום להוריד אותו.",
    "choose one by one": "בחירה אחד אחד",
    "hide the list": "הסתרת הרשימה",
    "No internet on this computer?": "אין אינטרנט במחשב הזה?",
    "Choose the folder...": "בחירת התיקייה...",
    "Choose a zip file...": "בחירת קובץ zip...",
    "Bring the research data from another computer, on a USB drive or a shared folder.": "אפשר להביא את נתוני המחקר ממחשב אחר, בכונן USB או בתיקייה משותפת.",
    "On a computer with internet, open {url} and download all the files of the newest offline data pack. Do not unzip them.": "במחשב עם אינטרנט, פתחו את {url} והורידו את כל הקבצים של חבילת הנתונים הלא-מקוונת החדשה ביותר. אל תחלצו אותם.",
    "Save them all in one folder, for example on a USB drive. A zip file of that folder works too.": "שמרו את כולם בתיקייה אחת, למשל בכונן USB. אפשר גם קובץ zip של התיקייה.",
    "Bring it to this computer and choose the folder or the zip file here. The program checks every file before it uses it, as it checks a download.": "הביאו אותה למחשב הזה ובחרו כאן את התיקייה או את קובץ ה-zip. התוכנה בודקת כל קובץ לפני השימוש בו, כפי שהיא בודקת הורדה.",
    "Installing the program on a computer without internet? Put these files in the same folder as the installer and run it there: they go in with it, with no clicks.": "מתקינים את התוכנה במחשב בלי אינטרנט? שימו את הקבצים האלה באותה תיקייה עם קובץ ההתקנה והפעילו אותו משם: הם יותקנו יחד איתו, בלי ללחוץ על כלום.",
    "Choose a zip file": "בחירת קובץ zip",
    "Zip files": "קובצי zip",
    "Choose the folder": "בחירת התיקייה",
    "Unpacking {name}... This takes a few minutes.": "מחלץ את {name}... זה לוקח כמה דקות.",
    "{name} holds no GenizahSearch data pack files.": "{name} אינו מכיל קבצים של חבילת נתונים של GenizahSearch.",
    "Not enough disk space to unpack {name}: {need} needed, {free} free.": "אין מספיק מקום בכונן לחילוץ {name}: נדרשים {need}, פנויים {free}.",
    "From a folder or zip file...": "מתיקייה או מקובץ zip...",
    "From a folder or zip file": "מתיקייה או מקובץ zip",
    "A folder...": "תיקייה...",
    "A zip file...": "קובץ zip...",
    "It is downloaded once and checked before use.": "הנתונים יורדים פעם אחת ונבדקים לפני השימוש.",
    "{download} to download, about {disk} on disk": "{download} להורדה, כ-{disk} בכונן",
    "{download} to download, about {disk} on disk once built. The build takes a while; you can keep using the app.": "{download} להורדה, כ-{disk} בכונן אחרי הבנייה. הבנייה לוקחת זמן, ואפשר להמשיך לעבוד בתוכנה בינתיים.",
    "Research databases ({count})": "מאגרי המחקר ({count})",
    "The app restarts in the language you choose.": "התוכנה תופעל מחדש בשפה שתבחר.",
    "The language changes the next time you start the app.": "השפה תשתנה בהפעלה הבאה של התוכנה.",
    "Downloading the research data": "מוריד את נתוני המחקר",
    "You can hide this window and keep using the app; the bar at the top of the main window shows the search index's download.": "אפשר להסתיר את החלון ולהמשיך לעבוד בתוכנה; הפס בראש החלון הראשי מראה את הורדת אינדקס החיפוש.",
    "about {n} minutes left": "נותרו כ-{n} דקות",
    "about {n} hours left": "נותרו כ-{n} שעות",
    "Downloading: {amount}": "מוריד: {amount}",
    "Downloading {pct}%: {amount}": "מוריד {pct}%: {amount}",
    "Installing from the file: {pct}%": "מתקין מהקובץ: {pct}%",
    "Unpacking": "פורס",
    "Checking": "בודק",
    "{done} of {count} installed": "{done} מתוך {count} הותקנו",
    "Restart now": "הפעל מחדש עכשיו",
    "Restart later": "הפעל מחדש מאוחר יותר",
    "The research data is installed": "נתוני המחקר הותקנו",
    "The research data is installed.": "נתוני המחקר הותקנו.",
    "Searching works now.": "החיפוש פועל עכשיו.",
    "Catalog mode, the PGP tags list and the title translations start working after a restart.": "מצב קטלוג, רשימת תגיות PGP ותרגומי הכותרות יתחילו לפעול אחרי הפעלה מחדש.",
    "Catalog mode, the PGP tags list and the title translations start working the next time you start the app.": "מצב קטלוג, רשימת תגיות PGP ותרגומי הכותרות יתחילו לפעול בהפעלה הבאה של התוכנה.",
    "Later updates are offered at startup, and Settings › Data › Manage data shows everything that is installed.": "עדכונים יוצעו בהפעלת התוכנה, וכל מה שמותקן מופיע בהגדרות › נתונים › ניהול נתונים.",
    "The download was cancelled": "ההורדה בוטלה",
    "What was already installed stays in use. The rest can be downloaded from Settings › Data › Manage data, or at the next start.": "מה שכבר הותקן נשאר בשימוש. את השאר אפשר להוריד בהגדרות › נתונים › ניהול נתונים, או בהפעלה הבאה.",
    "Some of the research data could not be installed": "חלק מנתוני המחקר לא הותקנו",
    "You can try again from Settings › Data › Manage data.": "אפשר לנסות שוב בהגדרות › נתונים › ניהול נתונים.",
    "The search index is being built": "אינדקס החיפוש נבנה",
    "There is no search index on this computer yet, so searching is off.": "אין עדיין אינדקס חיפוש במחשב הזה, ולכן החיפוש כבוי.",
    "Set up the research data...": "הגדרת נתוני המחקר...",
    "The search index is not built yet; the bar at the top of the main window offers to set it up again.": "אינדקס החיפוש עדיין לא נבנה; הפס בראש החלון הראשי מציע להגדיר אותו שוב.",
    "Research data": "נתוני המחקר",
    "Research databases": "מאגרי המחקר",
    "Installed · {version}": "מותקן · {version}",
    "Not installed (optional)": "לא מותקן (רשות)",
    "Download, update, check or remove each item, or install from a file.": "הורדה, עדכון, בדיקה והסרה של כל פריט, וגם התקנה מקובץ.",
    "Indexes built on this computer": "אינדקסים שנבנים במחשב הזה",
    "Letter-level index": "אינדקס לחיפוש ברמת האות",
    "Letter-level index for My Library": "אינדקס ברמת האות לספרייה שלי",
    "Build / Rebuild": "בנייה / בנייה מחדש",
    "Usually downloaded. Building it here reads the transcriptions and takes a while.": "בדרך כלל מורידים אותו. בנייה כאן היא מהתעתיקים, ולוקחת זמן.",
    "Usually downloaded. Building it here reads the transcriptions: about 10 minutes, with about {} GB free while it runs; the index is about 3.5 GB.":
        "בדרך כלל מורידים אותו. בנייה כאן היא מהתעתיקים: כ-10 דקות, עם כ-{} גיגהבייט פנויים בזמן הבנייה; האינדקס תופס כ-3.5 גיגהבייט.",
    "Download...": "הורדה...",
    "For the texts in My Library. It does not update by itself: rebuild it after My Library changes.": "לטקסטים שבספרייה שלי. אינו מתעדכן לבד: בונים אותו מחדש אחרי שינוי בספרייה.",
    "The search index is being built on this computer; the bar at the top of the main window shows how far it is.": "אינדקס החיפוש נבנה עכשיו במחשב הזה; הפס בראש החלון הראשי מראה את ההתקדמות.",
    "The research data is installed, and the search index is being built on this computer; the bar at the top of the main window shows how far it is. Searching works when it ends.": "נתוני המחקר הותקנו, ואינדקס החיפוש נבנה עכשיו במחשב הזה; הפס בראש החלון הראשי מראה את ההתקדמות. החיפוש יפעל כשהבנייה תסתיים.",
    "The search index could not be downloaded now.": "לא ניתן להוריד את אינדקס החיפוש כעת.",
    "Checked just now: OK": "נבדק עכשיו: תקין",
    "Not needed: the index is installed": "לא נדרש: האינדקס מותקן",
    "Only to build the index on this computer": "רק לבניית האינדקס במחשב הזה",
    "The text the search index is built from on this computer (CC BY 4.0, doi.org/10.5281/zenodo.17734473)":
        "הטקסט שממנו נבנה אינדקס החיפוש במחשב זה (CC BY 4.0, doi.org/10.5281/zenodo.17734473)",

    # --- Export ---
    "Excel export requires the 'openpyxl' package. Install it with: pip install openpyxl": "ייצוא ל-Excel דורש את החבילה 'openpyxl'. התקן אותה באמצעות: pip install openpyxl",
    "Word export requires the 'python-docx' package. Install it with: pip install python-docx": "ייצוא ל-Word דורש את החבילה 'python-docx'. התקן אותה באמצעות: pip install python-docx",
    "Domain enrichment is still running. Exporting now will produce empty Domains cells. Continue?": "העשרת התחומים עדיין פועלת. ייצוא כעת יפיק תאי תחומים ריקים. להמשיך?",
    "Domain enrichment pending": "העשרת תחומים ממתינה",
    "Main Results": "תוצאות עיקריות",
    "Appendix - Grouped": "נספח - מקובץ",
    "None": "ללא",
    "Completed in": "הושלם תוך",
    "{} cross-paragraph matches": "{} התאמות חוצות-פסקה",
    "{} fragments in cluster, {} joins (PGP)": "{} קטעים באשכול, {} צירופים (PGP)",

    # --- Misc desktop / web ---
    "Admin": "ניהול",
    "Copy full citation": "העתק ציטוט מלא",
    "Dark theme": "ערכת צבעים: כהה",
    "Light theme": "ערכת צבעים: בהירה",
    "Parchment theme": "ערכת צבעים: קלף",
    "Switch language": "החלף שפה",
    "Switch to the light theme": "מעבר לערכת הצבעים הבהירה",
    "Switch to the dark theme": "מעבר לערכת הצבעים הכהה",
    "Open navigation menu": "פתח תפריט ניווט",
    "Toggle sidebar": "הצג/הסתר סרגל צד",
    "February 2025": "פברואר 2025",
    "Document not found": "המסמך לא נמצא",
    "Document not found: {}": "המסמך לא נמצא: {}",
    "No Shelfmark": "אין מספר מדף",
    "Could not determine shelfmark for this document.": "לא ניתן לקבוע מספר מדף למסמך זה.",
    "No PGP sources available for this fragment.": "אין מקורות PGP זמינים לקטע זה.",
    "Version Selector": "בורר גרסה",
    "Select Version": "בחר גרסה",
    "Choose a text version for {}:": "בחר גרסת טקסט עבור {}:",
    "No folios found for this Part.": "לא נמצאו דפים עבור חלק זה.",
    "End of Parts in this volume.": "סוף החלקים בכרך זה.",
    "Loading catalog data...": "טוען נתוני קטלוג...",
    "Corrections not available": "תיקונים אינם זמינים",
    "Corrections cannot be added to synthetic-row manuscripts (FJMS-only inventories without NLI Alma records). This restriction is tracked for a future release.": "לא ניתן להוסיף תיקונים לכתבי יד מסוג שורה סינתטית (רשומות FJMS בלבד ללא רשומות Alma של הספרייה הלאומית). הגבלה זו מתועדת לקראת גרסה עתידית.",
    "Img {}": "תמונה {}",
    "My Library filter inactive — no LOCAL hits in this query": "מסנן הספרייה שלי אינו פעיל — אין תוצאות מקומיות בשאילתה זו",
    "Index size: {} / {} free": "גודל אינדקס: {} / {} פנוי",
    "Meas.": "מידות",
    "Open the source file in the default OS application": "פתח את קובץ המקור ביישום ברירת המחדל של מערכת ההפעלה",
    "No document ID": "אין מזהה מסמך",
    "No shelfmark available": "אין מספר מדף זמין",
    "Shelfmark not found: {}": "מספר מדף לא נמצא: {}",
    "Looking for {shelfmark}…": "מחפש את {shelfmark}…",
    "Failed to change password": "שינוי הסיסמה נכשל",
    "Bib": "ביבל׳",
    "Cat": "קטלוג",
    "Result": "תוצאה",
    "Recent": "אחרונים",
    "Recent items not available": "פריטים אחרונים אינם זמינים",
    "Please select a fragment": "אנא בחר קטע",
    "No text preview available": "אין תצוגה מקדימה של טקסט זמינה",
    "Show less": "הצג פחות",
    "Show text preview": "הצג תצוגה מקדימה של טקסט",
    "Trash not available": "סל המחזור אינו זמין",
    "List deleted permanently": "הרשימה נמחקה לצמיתות",
    "List restored": "הרשימה שוחזרה",
    "No items selected": "לא נבחרו פריטים",
    "shelfmarks added": "מספרי מדף נוספו",
    "Session expired. Please log out and log back in, then try again.": "פג תוקף ההתחברות. אנא התנתק והתחבר מחדש, ואז נסה שוב.",
    "Please login to save drafts": "אנא התחבר כדי לשמור טיוטות",
    "Please login to save": "אנא התחבר כדי לשמור",
    "Please login to submit": "אנא התחבר כדי לשלוח",
    "Applies the next time a search page opens": "ההגדרה תחול בפתיחה הבאה של דף חיפוש",
    'Used only by Parallels Search with "Lab Mode (experimental)" ticked (the Shmidman-Koppel-Porat algorithm).': 'משמש רק את חיפוש המקבילות כשמסומן "מצב מעבדה (ניסיוני)" (האלגוריתם של שמידמן, קופל ופורת).',
    "Visual Similarity Database": "מסד נתוני דמיון חזותי",
    "Unnamed": "ללא שם",

    # --- Near-miss reuses (case/punctuation variants of existing keys) ---
    "Add list": "הוסף רשימה",
    "Add shelfmark...": "הוסף מספר מדף...",
    "Affiliation": "שיוך מוסדי",
    "Any": "הכול",
    "Author:": "מחבר:",
    "Create list": "יצירת רשימה",
    "Exit Fullscreen": "צא ממסך מלא",
    "From Year": "משנה",
    "To Year": "עד שנה",
    "Hide Image": "הסתר תמונה",
    "Show Image": "הצג תמונה",
    "Next Page": "עמוד הבא",
    "Previous Page": "עמוד קודם",
    "No items": "אין פריטים",
    "Not Found": "לא נמצא",
    "Please login to add a comment": "אנא התחבר כדי להוסיף תגובה",
    "Please login to edit": "אנא התחבר כדי לערוך",
    "Project Name": "שם הפרויקט",
    "Unsaved": "לא נשמר",
    "Variant Pairs Level:": "רמת זוגות וריאנטים:",
    "Zoom In": "הגדל",
    "Zoom Out": "הקטן",
    "users": "משתמשים",
})

# Hebrew library display names (keyed by library_code)
LIBRARY_CODES_HE = {
    'CUL': 'ספריית אוניברסיטת קיימברידג׳',
    'JTS': 'בית המדרש לרבנים של אמריקה',
    'RNL': 'הספרייה הלאומית של רוסיה',
    'Oxford': 'ספריות הבודליאנה, אוניברסיטת אוקספורד',
    'Manchester': 'ספריית אוניברסיטת מנצ׳סטר',
    'BL': 'הספרייה הבריטית',
    'AIU': 'כל ישראל חברים',
    'Westminster': 'מכללת ווסטמינסטר',
    'Freer': 'גלריית פריר לאמנות',
    'Mosseri': 'אוסף מוצרי',
    'Gaster': 'אוסף גסטר',
    'Katz': 'מרכז כ״ץ',
    'Halper': 'קטלוג הלפר',
    'HUC': 'ספריית המכון העברי',
    'HAS': 'ספריית האקדמיה ההונגרית למדעים',
    'Vienna': 'הספרייה הלאומית של אוסטריה',
    'Strasbourg': 'הספרייה הלאומית והאוניברסיטאית של שטרסבורג',
    'InstFrance': 'ספריית מכון צרפת',
    'Warsaw': 'הקהילה היהודית של ורשה',
    'ASL': 'האקדמיה למדעים ולספרות',
    'Schoeyen': 'אוסף שויין',
    'Harkavy': 'אוסף הרכבי',
    'Combs': 'אוסף קומבס',
    'Lehnardt': 'אוסף להנרדט',
    'Allony': 'אוסף אלוני',
    'Boesky': 'אוסף בוסקי',
    'Bisno': 'אוסף ביסנו',
    'UPenn': 'אוניברסיטת פנסילבניה',
    'BnF': 'הספרייה הלאומית של צרפת',
    'Toronto': 'ספריית אוניברסיטת טורונטו',
    'Dropsie': 'מכללת דרופסי',
    'Princeton': 'ספריית אוניברסיטת פרינסטון',
    'Columbia': 'ספריית אוניברסיטת קולומביה',
    'Harvard': 'ספריית אוניברסיטת הרווארד',
    'Yale': 'ספריית אוניברסיטת ייל',
    'Rylands': 'ספריית ג׳ון ריילנדס',
    'Senckenberg': 'ספריית אוניברסיטת יוהאן כריסטיאן זנקנברג (פרנקפורט)',
    'Geneva': 'ספריית ז׳נבה',
    'Munich': 'ספריית המדינה הבוורית (מינכן)',
    'BNF': 'הספרייה הלאומית של צרפת',
    'RSL': 'ספריית המדינה הרוסית',
    'SBB': 'ספריית המדינה של ברלין',
    'Birmingham': 'ספריית אוניברסיטת בירמינגהם',
    'Heidelberg': 'ספריית אוניברסיטת היידלברג',
    'Turin': 'ספריית המחקר המזרחני, טורינו',
    'Basel': 'ספריית אוניברסיטת באזל',
    'IOM': 'המכון לכתבי יד מזרחיים (סנט פטרבורג)',
    'Leeds': 'ספריית אוניברסיטת לידס',
    'Chetham': 'ספריית צ׳תהם (מנצ׳סטר)',
    'Wellcome': 'ספריית וולקאם',
    'TCD': 'טריניטי קולג׳ דבלין',
    'TAU': 'ספריית אוניברסיטת תל אביב',
    'Haifa': 'ספריית אוניברסיטת חיפה',
    'BenZvi': 'מכון בן צבי',
    'Schocken': 'מכון שוקן למחקר יהדות',
    'BarIlan': 'ספריית אוניברסיטת בר אילן',
    'NLI': 'הספרייה הלאומית של ישראל',
    'UChicago': 'ספריית אוניברסיטת שיקגו',
    'McGill': 'ספריית אוניברסיטת מקגיל',
    'Duke': 'ספריות אוניברסיטת דיוק',
    'YU': 'ספריית אוניברסיטת ישיבה',
    'UMich': 'ספריית אוניברסיטת מישיגן',
    'Sassoon': 'אוסף ששון',
    'Wallach': 'אוסף וולך',
    'Lutzki': 'אוסף לוצקי',
    'Adler': 'אוסף אדלר',
    'Lehmann': 'קרן מנפרד ואן להמן',
    'JCBerlin': 'הקהילה היהודית של ברלין',
    'JCErfurt': 'הקהילה היהודית של ארפורט',
    'AllonyLoew': 'קטלוג אלוני-לוינגר',
    'AllonyKupf': 'קטלוג אלוני-קופר',
    'Benayahu': 'אוסף בניהו',
    'Nahum': 'אוסף יהודה נחום',
    'Salmon': 'אוסף חוה סלמון',
    'Sofer': 'אוסף דוד סופר',
    'Shapira': 'אוסף ברנרד שפירא',
    'Weiss': 'אוסף סטיב וייס',
    'Karp': 'אוסף אברהם קרפ',
    'Goldsmith': 'מוזיאון גולדסמית',
    'SOS': 'החברה האורתודוקסית הנפרדת',
    'MotB': 'מוזיאון התנ״ך',
    # New codes for FIST gap records
    'Solomon': 'אוסף שלמה הלברשטם',
    'Reinach': 'אוסף ריינך',
    'Vatican': 'ספריית הוותיקן',
    'Mehlman': 'אוסף מהלמן',
    'CentralArch': 'הארכיון המרכזי לתולדות העם היהודי',
    'JCMainz': 'הקהילה היהודית של מיינץ',
    'Corwin': 'אוסף קורווין',
    # My Library namespace (LOCAL sys_ids start with 97).
    'LOCAL': 'הספרייה שלי',
}

# === Join Workbench i18n ===
# 11 NEW keys. "Add as Join" is REUSED (already at genizah_translations.py:3226) — NOT in this block.
TRANSLATIONS.update({
    # --- UI labels ---
    "Find joins":       "מצא צירופים",
    "Joins Lab":        "מעבדת צירופים",
    "ANCHOR":           "עוגן",
    "Known Joins":      "צירופים ידועים",
    "Make anchor":      "הגדר כעוגן",
    "Known join":       "צירוף ידוע",
    "Open fragment":    "פתח קטע",
    "Enter shelfmark…": "הזינו מספר מדף…",
    # --- helper / panel strings (bootstrapped HERE, used there) ---
    "img":              "תמונה",                       # meta_brief image-count unit
    "Could not load joins. Click to retry.": "לא ניתן לטעון צירופים. לחץ לניסיון חוזר.",  # known-joins retry affordance
    # --- Left-pane joins panel + puzzle multi-add) ---
    "Add selected to puzzle": "הוסף נבחרים לפאזל",
    "Joins context":          "הקשר הצירופים",
    "No lists available":     "אין רשימות זמינות",
})

# === JoinQueryBuilder i18n (builder widget) ===
# All new tr() keys introduced by JoinQueryBuilder in desktop/join_workbench.py.
TRANSLATIONS.update({
    # --- Row controls ---
    "+ or":                  "+ או",
    "+ Add Line":            "+ הוסף שורה",
    "Add another single word that may appear INSTEAD (OR) on this same line":
        "הוסף מילה נוספת שיכולה להופיע במקום (OR) על אותה שורה",
    "Add an OR alternative to this line":
        "הוסף חלופת OR לשורה זו",
    "Add another manuscript line to the query":
        "הוסף שורת כתב יד נוספת לשאילתה",
    "Remove row":            "הסר שורה",
    "Remove this OR alternative": "הסר חלופת OR זו",
    "ends line ⊣":           "מסיים שורה ⊣",
    "The LAST word must be at the END of the line (left edge in Hebrew) — a torn line ending":
        "המילה האחרונה חייבת להיות בסוף השורה (קצה שמאל בעברית) — שורה קרועה בסופה",
    "⊢ starts line":         "⊢ מתחיל שורה",
    "The FIRST word must be at the START of the line (right edge in Hebrew) — a torn line beginning":
        "המילה הראשונה חייבת להיות בתחילת השורה (קצה ימין בעברית) — שורה קרועה בתחילתה",
    "Lines to skip before the next line (0 = the very next line)":
        "שורות לדלג לפני השורה הבאה (0 = השורה הבאה ממש)",
    "↓ ":                    "↓ ",
    " ln":                   " שורות",

    # --- Variants / global options ---
    "variants":              "וריאנטים",
    "Expand spelling variants (responsa variant expansion)":
        "הרחב וריאנטים כתיביים (הרחבת וריאנטים של פרויקט השו\"ת)",

    # --- New global Search options button + dialog ---
    "Search options ▾":     "אפשרויות חיפוש ▾",
    "Global search options (variants, Judeo-Arabic, flex spacing, bidirectional)":
        "אפשרויות חיפוש גלובליות (וריאנטים, ערבית-יהודית, רווח גמיש, דו-כיווני)",
    "Search options":        "אפשרויות חיפוש",
    "Expand spelling variants": "הרחב וריאנטים כתיביים",

    # --- Per-row ⚙ line options dialog ---
    "Line options":          "אפשרויות שורה",
    "Line options (modifiers, starts/ends line)":
        "אפשרויות שורה (מאפיינים, התחלת/סיום שורה)",
    "Wildcard-prefix disabled for multi-box OR lines":
        "תחילית ג'וקר מושבתת לשורות OR עם תיבות מרובות",
    "⊣ ends line":           "⊣ מסיים שורה",
    "The FIRST word must be at the START of the line (right edge in Hebrew)":
        "המילה הראשונה חייבת להיות בתחילת השורה (קצה ימין בעברית)",
    "The LAST word must be at the END of the line (left edge in Hebrew)":
        "המילה האחרונה חייבת להיות בסוף השורה (קצה שמאל בעברית)",

    # --- ⓘ typed-sign legend tooltip (real multi-line legend; replaced placeholder) ---
    "Type signs directly in a word box:\n  #word — grammatical prefixes\n  word# — grammatical suffixes\n  %word — plene/defective spelling\n  *word / word* — wildcard\n  −word — exclude\n(the same options are available via the line's ⚙)":
        "הקלד סימנים ישירות בתיבת המילה:\n  #מילה — קידומות דקדוקיות\n  מילה# — סיומות דקדוקיות\n  %מילה — כתיב מלא/חסר\n  *מילה / מילה* — ג'וקר\n  −מילה — שלילה\n(אותן אפשרויות זמינות דרך ⚙ בשורה)",

    # --- Modifier row (PER-ROW — legacy, kept for backward compat) ---
    "(modifiers apply to the focused line)":
        "(המאפיינים חלים על השורה הממוקדת)",
    "Wildcard-prefix can't apply to an OR group — use it on a single-word line":
        "ג'וקר-תחילי לא חל על קבוצת OR — השתמש בו על שורה עם מילה אחת",

    # --- Page-position control (anchor side) ---
    "page: anywhere":        "עמוד: בכל מקום",
    "page: start of text":   "עמוד: תחילת הטקסט",
    "page: end of text":     "עמוד: סוף הטקסט",
    "Match must fall at the START or END of the page text (like the main search). Realizes the page-anchored first/last line.":
        "ההתאמה חייבת להיות בתחילת או סוף הטקסט בעמוד (כמו בחיפוש הרגיל). מממשת שורה ראשונה/אחרונה מעוגנת לעמוד.",

    # --- Preview ---
    "Preview:":              "תצוגה מקדימה:",
    "(query preview — fill in at least one word box)":
        "(תצוגה מקדימה של השאילתה — מלא לפחות תיבת מילה אחת)",
    "(page anchor needs a non-empty anchored line)":
        "(עיגון עמוד דורש שורה מעוגנת עם תוכן)",

    # --- Placeholder ---
    "word(s) on this line…":           "מילה/ות בשורה זו…",
    "word(s) required on the OTHER side…": "מילה/ות נדרשת בצד השני…",
    "or…":                   "או…",
    "word…":                 "מילה…",
})

# === JoinCandidatePane / CandidateCard i18n (candidate surface) ===
# All new tr() keys introduced by workers, pane, and cards in desktop/join_workbench.py.
TRANSLATIONS.update({
    # --- Image/thumb states ---
    "loading…":         "טוען…",     # loading…
    "(no image)":            "(אין תמונה)",  # (אין תמונה)

    # --- CandidateCard triage + action buttons ---
    "Mark yes":              "סמן כן",     # סמן כן
    "Mark maybe":            "סמן אולי",   # סמן אולי
    "Mark no":               "סמן לא",     # סמן לא
    "Compare":               "השוואה",
    "Re-anchor":             "עגן מחדש",   # עגן מחדש
    "Compare side-by-side with anchor":
        "השווה זה לצד עם העוגן",
    "Set this candidate as the new anchor":
        "הגדר מועמד זה כעוגן חדש",

    # --- CandidateCard provenance badges ---
    "  ⚓ self":         "  ⚓ עצמו",    # ⚓ עצמו
    "  ⇄ other side":   "  ⇄ צד שני",   # ⇄ צד שני

    # --- CandidateCard dimension/material labels ---
    "⚠ size mismatch":  "⚠ אי-התאמת גודל",
    "Size may not match anchor":
        "ייתכן שהגודל אינו תואם לעוגן",

    # --- CandidateCard action row ---
    "Browse":                "עיון",             # עיון
    "Puzzle":                "פאזל",             # פאזל
    "List":                  "רשימה",       # רשימה
    "Add as Join":           "הוסף כצירוף",  # הוסף כצירוף
    # Icon-only button tooltips
    "Add to Puzzle (with anchor)":  "הוספה לפאזל (עם עוגן)",
    "Add to list":                  "הוספה לרשימה",
    "Select this candidate":        "בחר מועמד זה",

    # --- JoinCandidatePane section tag ---
    "THIS SIDE — find candidate pages matching, line by line (hunt the MISSING continuation):":
        "צד זה — מצא עמודים מתאימים, שורה אחר שורה (חפש את ההמשך חסר):",

    # --- Other-side collapsible ---
    "Also constrain the OTHER side of the leaf (adjacent image p+/-1):":
        "הגבל גם את הצד השני (תמונה סמוכה p±1):",
    # Relabeled
    "search also on the other side of the leaf (p ±1)":
        "חפש גם בצד השני של הדף (p ±1)",
    "AND narrows: only candidates whose adjacent page ALSO matches. OR widens: include adjacent pages as extra candidates.":
        "AND מצמצם: רק מועמדים שהעמוד הסמוך שלהם גם תואם. OR מרחיב: כלול עמודים סמוכים כמועמדים נוספים.",
    # Feature 6 (Polish 3): Latin-free combo items + tooltip
    "Narrow: keep only candidates whose adjacent page also matches. Widen: include adjacent pages as extra candidates.":
        "צמצום: שמור רק מועמדים שהעמוד הסמוך שלהם גם תואם. הרחבה: כלול עמודים סמוכים כמועמדים נוספים.",
    "Narrow":                "צמצום",
    "Widen":                 "הרחבה",
    "word(s) on this line…":   "מילה/ות בשורה זו…",

    # --- Source selector ---
    "Include anchor itself": "כלל את העוגן עצמו",
    "Find Candidates":       "מצא מועמדים",
    "Visual similarities":   "דמיון חזותי",
    "Search + visual":       "חיפוש + חזותי",
    "Visual similarity candidates — arrives in Phase 109":
        "מועמדים בדמיון חזותי — יגיע בשלב 109",
    "Visual source (coming soon)":
        "מקור חזותי (בקרוב)",
    "Combined source (coming soon)":
        "מקור משולב (בקרוב)",
    "Text source (active)":  "מקור טקסט (פעיל)",

    # --- Refine bar ---
    "Filter by shelfmark, text, or title…":
        "סנן לפי מספר מדף, טקסט או כותר…",
    "any library":           "כל ספרייה",
    # Joins Lab Domain filter: show only the chosen domains, or hide them
    "Show only":             "הצג רק",
    "Has dimensions":        "יש מידות",
    "all triage":            "כל סיווג",
    "Y — kept":         "Y — נשמר",
    "? — maybe":        "? — אולי",
    "N — dismissed":    "N — נדחה",
    "untriaged":             "ללא סיווג",

    # --- Status / view toggle / pagination ---
    "Build a line-by-line query, then Find Candidates.":
        "בנה שאילתה שורה-אחר-שורה, אחר מצא מועמדים.",
    "Table view":            "תצוגת טבלה",
    "Grid view":             "תצוגת רשת",
    "working…":         "עובד…",
    "shown":                 "מוצגים",
    # Feature 7 (Polish 3): RTL-correct glyphs — Prev points right, Next points left
    "Prev →":           "→ קודם",
    "← Next":           "הבא ←",

    # --- Table headers ---
    "Shelfmark":             "מספר מדף",
    "Score":                 "ציון",
    "Snippet":               "קטע",
    "Material":              "חומר",
    "Dimensions":            "מידות",
    "Source":                "מקור",
    "Page":                  "עמוד",

    # --- Anchor pane icon-only tooltips ---
    "Browse this fragment":  "עיון בקטע זה",
    "Add anchor to a Puzzle": "הוסף עוגן לפאזל",
    "Add anchor to a list":  "הוסף עוגן לרשימה",
    "Start a join from this anchor": "התחל צירוף מעוגן זה",

    # --- Results toolbar + Filter dialog + bulk bar ---
    "Browse results ▶":      "◀ עיון בתוצאות",
    "Open Browse results compare window":
        "פתח חלון השוואה לעיון בתוצאות",
    "Filter ▾":              "סנן ▾",
    # The Filter button with how many filters are on (.format(n=N))
    "Filter ({n}) ▾":        "סנן ({n}) ▾",
    "Open filter dialog":    "פתח תיבת סינון",
    "Filter candidates":     "סנן מועמדים",
    "Current fragment":      "קטע נוכחי",
    "match material":        "התאם חומר",
    "width ±2 cm of anchor": "רוחב ±2 ס\"מ מהעוגן",
    "min":                   "מינ",
    "max":                   "מקס",
    "Reset":                 "איפוס",
    "Triage":                "סיווג",  # already exists but safe duplicate

    # --- Bulk bar ---
    "selected":              "נבחרו",
    "Browse — select exactly one":
        "עיון — בחרו בדיוק אחד",
    "Add all to Puzzle (with anchor)":
        "הוספת הכול לפאזל (עם עוגן)",
    "Add all to list":       "הוסף הכל לרשימה",
    "Add as join — select exactly one":
        "הוסף כצירוף — בחר בדיוק אחד",
    "✕ clear":               "✕ נקה",

    # --- Open-compare stub ---
    "TODO: open_compare stub (Plan 04 will implement CompareDialog)":
        "TODO: פעולת השוואה (תוכנן בשלב 104)",
})

# === CompareDialog i18n (two-pane compare) ===
# All new tr() keys introduced by CompareDialog in desktop/join_workbench.py.
TRANSLATIONS.update({
    # --- Navigation buttons (RTL-correct glyphs) ---
    # Buttons are forced LTR so the stored string renders verbatim:
    # prev (right) = "<הקודם" (arrow before word); next (left) = "הבא>" (arrow after the word).
    "prev >":                     "<הקודם",
    "Previous candidate":         "מועמד קודם",
    "< next":                     "הבא>",
    "Next candidate":             "מועמד הבא",

    # --- Triage buttons (emoji + label) ---
    "Y yes":                      "Y כן",
    "? maybe":                    "? אולי",
    "N no":                       "N לא",

    # --- Action row ---
    "📖 Browse":                  "📖 עיון",
    "🧩 Puzzle":                  "🧩 פאזל",
    "📋 Add to List":             "📋 הוספה לרשימה",
    "🔗 Add as Join":             "🔗 הוסף כצירוף",
    "⚓ Re-anchor":               "⚓ עגן מחדש",

    # --- Pane placeholders ---
    "…":                          "…",

    # --- Candidate pane meta ---
    "other side matched":         "הצד השני תאם",

    # --- Position label prefix ---
    "candidate":                  "מועמד",
})

# === Polish — new tr() keys ===
TRANSLATIONS.update({
    # --- Feature 3: per-card folio browse ---
    "Previous folio":             "עמוד קודם",
    "Next folio":                 "עמוד הבא",

    # --- Feature 4: CompareDialog per-pane folio browse ---
    "◄ anchor folio":             "עמוד עוגן קודם ◄",
    "anchor folio ►":             "עמוד עוגן הבא ►",
    "◄ candidate folio":          "עמוד מועמד קודם ◄",
    "candidate folio ►":          "עמוד מועמד הבא ►",

    # --- Feature 5: Clear button ---
    "Clear":                      "נקה הכל",
    "Clear anchor, builders, candidates, triage and session state":
        "נקה עוגן, בוני שאילתות, מועמדים, סיווג ומצב הפעלה",

    # --- Feature 6: corner Joins icon ---
    "Joins Lab":                  "מעבדת צירופים",  # already exists, safe duplicate
})

# === Polish (continued) — new tr() keys ===
TRANSLATIONS.update({
    # --- Latin-free combine combo + tooltip (already inserted above inline) ---
    # (keys added inline in the block above to avoid duplication)

    # --- Feature 3: compare pane zoom + dims label (new keys) ---
    # "Zoom in" and "Zoom out" already exist in TRANSLATIONS (line ~1761)

    # --- Feature 7: RTL nav glyphs (already inserted above inline) ---
    # (pagination + compare nav keys updated inline)

    # --- Feature 9: material display (pure Python helper, no new tr() keys) ---

    # --- Feature 1: card text worker feedback ---
    # "loading…" already exists

    # --- Anchor pane zoom buttons (now tr()-wrapped) ---
    # "Zoom in" / "Zoom out" already in TRANSLATIONS

    # Placeholder — keep block non-empty for future additions
})

# === Visual-Similarity source wiring ===
TRANSLATIONS.update({
    # Provenance badges appended to CandidateCard shelf text (note leading 2 spaces).
    # Review #6: NO "  ✎ text" badge — text-only candidates render UNBADGED (CONTEXT ✎text RESOLVED).
    "  ★ both": "  ★ שניהם",
    "  ⊙ VS": "  ⊙ דמיון",
    # Source selector labels (radio buttons)
    "Text": "טקסט",
    # Source state / status messages
    "Visual look-alikes loaded": "דמיון חזותי נטען",
    "No visual similarity data for this manuscript": "אין נתוני דמיון חזותי עבור כתב יד זה",
    # Compact rank/score label on VS cards (Claude's discretion C — shown as plain text, formatted at call site)
    "VS rank": "דירוג דמיון",
})

# === Toggle + pick ===
TRANSLATIONS.update({
    # G-04: the single "Visual Similarity" toggle tooltip (the LABEL key "Visual Similarity"
    # already exists at line 3194 -> "דמיון חזותי"; do NOT re-add it).
    "Show only visual look-alikes; with a search term, only look-alikes that also match":
        "הצג רק דומים חזותית; עם מונח חיפוש, רק דומים חזותית שגם מתאימים",
    # G-03/G-04: empty-intersection state (toggle ON + term with no look-alike match)
    "No look-alikes match this search": "אין דומים חזותית התואמים לחיפוש זה",
    # G-05: pick-mode affordance + JoinsDialog tooltip
    "Select as partner": "בחר כשותף",
    "Pick a partner in the Join Lab": "בחר שותף במעבדת הצירופים",
})

# === Eye badge / hint+empty / link tooltip ===
TRANSLATIONS.update({
    # G-06.2: tooltip on the single eye 👁 badge (replaces ★both / ⊙VS badges) AND on the
    # eye-prefixed toggle. Reuse חזותי (NOT חיצוני).
    "visual similarity": "דמיון חזותי",
    # G-13.1: the distinct, subtly-styled hint line shown near the grid whenever the toggle is ON
    # and results are shown (pure-VS OR intersection). Eye-prefixed at the call site.
    "Turn off Visual Similarity to see more results":
        "כבו את הדמיון החזותי כדי לראות יותר תוצאות",
    # G-13.3: combined empty-intersection message (toggle ON + term yields zero look-alikes).
    # Takes precedence over the bare "No look-alikes match this search" key.
    "No look-alikes match this search — turn off Visual Similarity to see all results":
        "אין דומים חזותית התואמים לחיפוש זה — כבו את הדמיון החזותי כדי לראות הכל",
    # G-08.1: the JoinsDialog VS button's new tooltip (icon 🔍→🔗; the button now leaves the dialog
    # and opens the anchor PLAIN in the Join Lab).
    "find joins in joins lab": "מצא צירופים במעבדת הצירופים",
})

# === Grid/Table toggle + VS-unavailable affordance ===
TRANSLATIONS.update({
    # View mode toggle button labels (current state shows the OTHER mode as the action)
    "Table": "טבלה",
    "Grid": "רשת",
    "Switch between Grid and Table view": "החלף בין תצוגת רשת לתצוגת טבלה",
    # F-VSavail: VS service unavailable (distinct from 'no data for this fragment')
    "Visual similarity unavailable": "דמיון חזותי אינו זמין",
    # Strings for the Compare anchor and the visual-similarity metadata
    "No visual similarity data for this fragment": "אין נתוני דמיון חזותי עבור קטע זה",
})

# === Missing Hebrew translations for Compare modal ===
# Under the Hebrew UI these strings would leak in English.
# "Yes"→כן / "No"→לא / "Compare"→השווה / "Mark yes/maybe/no" / "View in Browse" /
# "Filter candidates" are already present — DO NOT re-add.
TRANSLATIONS.update({
    # --- Compare pane labels (compare_modal.py:482, 502) ---
    "Anchor":           "עוגן",
    "Candidate":        "מועמד",
    # --- Verdict bar label (compare_modal.py:534; candidate_grid.py:700) ---
    "Maybe":            "אולי",
    # --- Navigation buttons (compare_modal.py:524/550; candidate_grid.py:1060/1064)
    # The chevrons are mirrored in right-to-left text, so they stand as in English: ‹ before
    # Prev is drawn at its right, pointing right, and › after Next at its left, pointing left.
    "Next ›":           "הבא ›",
    "‹ Prev":           "‹ הקודם",
    # --- Card actions + pagination (candidate_grid.py:764/1063) ---
    "Compare fragment": "השווה קטע",
    # N and M are placeholder literals replaced by the caller via .replace("N",...).replace("M",...)
    "Page N of M":      "עמוד N מתוך M",
})

# === Restore indicator + Clear/Reset control ===
TRANSLATIONS.update({
    # --- Restore indicator (joins_lab.py _bootstrap_anchor restore path) ---
    "Restoring your search…":    "משחזר את החיפוש שלך…",
    "(from last session)":             "(מהפעם הקודמת)",
    # --- Image sizes in Visual Similarity and the Joins Lab ---
    "Small":                           "קטן",
    "Medium":                          "בינוני",
    "Large":                           "גדול",
    "Extra large":                     "גדול מאוד",
    "Thumbnail size":                  "גודל התמונות הממוזערות",
    "Larger or smaller original":      "הגדלה או הקטנה של המקור",
    "Card size":                       "גודל הכרטיסים",
    # --- Joins Lab toolbar: Library and Domain out of the Filter dialog ---
    "More filters…":                   "סינונים נוספים…",
    "No candidates match these filters.": "אין מועמדים שמתאימים לסינון הזה.",
    # --- Joins Lab shared link ---
    "(from a shared link)":            "(מקישור ששותף)",
    "Copy a link that opens this screen": "העתקת קישור שפותח את המסך הזה",
    "Include my marks":                "כולל הסימונים שלי",
    "Load an anchor first":            "יש לטעון קודם קטע עוגן",
    "Showing {n} marks from the shared link (not saved)":
        "מוצגים {n} סימונים מהקישור ששותף (לא נשמרים)",
    "The Compare candidate from the link is not in these results":
        "המועמד להשוואה שבקישור אינו בתוצאות האלה",
    "The link could not be read in full: opening its fragment only":
        "לא ניתן היה לקרוא את הקישור במלואו: נפתח רק הקטע שלו",
    "Too many marks for a link: the link leaves them out":
        "יותר מדי סימונים לקישור: הקישור אינו כולל אותם",
    "This search is too long for a link: the link opens the fragment only":
        "החיפוש ארוך מדי לקישור: הקישור פותח רק את הקטע",
    # --- Clear/Reset control (joins_lab.py summary bar) ---
    "Reset":                           "איפוס",
    "Clear all Joins Lab state: anchor, builder, triage, filters":
                                       "נקה את כל מצב מעבדת הצירופים: עוגן, בונה, מיון וסננים",
    "Clear Joins Lab":                 "נקה את מעבדת הצירופים",
    "This clears your anchor, builder lines, triage verdicts, and filters. You will start fresh. This cannot be undone.":
                                       "הפעולה הזאת מאפסת את העוגן, שורות הבונה, חוות המיון והסננים. החיפוש יתחיל מחדש. אין אפשרות לבטל.",
    "Clear everything":                "נקה הכל",
})

# === Add-as-Join, remove-join, selection substrate ===
TRANSLATIONS.update({
    # --- Known-joins empty state (proposed joins shown in Lab) ---
    "Community-proposed joins are shown":
                                       "מוצגים חיבורים שהוצעו על ידי הקהילה",
    # --- Add-as-Join ---
    "Add as Join":                     "הוסף כצירוף",
    "Sign in to add this join to the community record":
                                       "התחבר להוספת החיבור לרשומת הקהילה",
    "Could not add join. Check your connection.":
                                       "לא ניתן להוסיף את החיבור. בדוק את החיבור לאינטרנט.",
    "This records a scholarly claim that {a} and {b} physically join. It will be immediately visible to all users.":
                                       "האם אתה מעוניין לפרסם לכלל המשתמשים כי {a} ו-{b} מצטרפים?",
    # --- Remove-join ---
    "Remove this join (only your own joins can be removed)":
                                       "הסר חיבור זה (ניתן להסיר רק חיבורים שלך)",
    "Remove Join":                     "הסר חיבור",
    "Remove":                          "הסר",
    "Could not remove join. Check your connection.":
                                       "לא ניתן להסיר את החיבור. בדוק את החיבור לאינטרנט.",
    "Remove the join between {a} and {b}? This cannot be undone.":
                                       "להסיר את החיבור בין {a} ל-{b}? לא ניתן לבטל פעולה זו.",
})

# === Bulk Add-to-Puzzle (anchor + selected candidates) ===
TRANSLATIONS.update({
    # --- Bulk Add-to-Puzzle button (bulk action bar) ---
    "Add to Puzzle":                    "הוספה לפאזל",
    "Add anchor + selected candidates to the Fragment Puzzle":
                                        "הוסף עוגן ומועמדים נבחרים לפאזל הקטעים",
    "Only the first 20 selected candidates will be added to the Puzzle.":
                                        "רק 20 המועמדים הנבחרים הראשונים יתווספו לפאזל.",
})

# === Add-to-List (login-gated) + Export (CSV/XLSX) ===
TRANSLATIONS.update({
    # --- Add-to-List bulk bar button (TABLE view only — selection-scoped) ---
    "Add to List":                          "הוספה לרשימה",
    "Sign in to add candidates to a list":  "התחבר להוספת מועמדים לרשימה",
    "Add N candidates to list:":            "הוסף N מועמדים לרשימה:",
    "{N} candidates added to \"{list_name}\"":
                                            "{N} מועמדים נוספו לרשימה \"{list_name}\"",
    "Could not add to list. Check your connection.":
                                            "לא ניתן להוסיף לרשימה. בדוק את החיבור לאינטרנט.",
    "No lists found. Create a list first.":
                                            "לא נמצאו רשימות. צור רשימה תחילה.",
    # --- Export (persistent toolbar — full filtered set, NOT selection) ---
    "Export":                               "ייצוא",
    "Export candidates to CSV or Excel":    "ייצא מועמדים ל-CSV או Excel",
    "CSV":                                  "CSV",
    "Excel (XLSX)":                         "Excel (XLSX)",
    "Exporting the first 500 candidates.":  "מייצא את 500 המועמדים הראשונים.",
    "Preparing export…":                    "מכין ייצוא…",
    "results fetched":                      "תוצאות נשלפו",
    "Export failed. Check your connection and try again.":
                                            "הייצוא נכשל. בדוק את החיבור לאינטרנט ונסה שוב.",
    "Retry":                                "נסה שוב",
    # --- Saving over a file open in Word / Excel (desktop/export_save.py) ---
    "File in use":                          "הקובץ בשימוש",
    'Could not save "{name}". It may be open in another program, such as Word or Excel.':
        'לא ניתן לשמור את "{name}". ייתכן שהקובץ פתוח בתוכנה אחרת, כגון Word או Excel.',
    "Close it and choose Retry, or save it under another name.":
        'סגור אותו ובחר "נסה שוב", או שמור אותו בשם אחר.',
    "Save under another name":              "שמור בשם אחר",
    "Collapse":                             "כווץ",
    "No candidates to export":              "אין מועמדים לייצוא",
    # --- Export column headers ---
    "Shelfmark":                            "מספר מדף",
    "Library":                              "ספרייה",
    "Title":                                "כותרת",
    "Triage":                               "מיון",
    "Score":                                "ציון",
    "Material":                             "חומר",
    "Dimensions":                           "מידות",
    "Page":                                 "עמוד",
    "Transcription (page)":                 "תמלול (עמוד)",
    "Image URL":                            "כתובת תמונה",
})

# === Selection bulk-action toolbar (next to Export) ===
TRANSLATIONS.update({
    # Count label — "N" is replaced with the live selected count at runtime.
    "N selected":                           "נבחרו N",
    "Clear selection":                      "נקה בחירה",
})

# === Set-as-Anchor + Browse-in-Compare + Info buttons ===
TRANSLATIONS.update({
    # --- Set-as-Anchor button on candidate cards ---
    "Set as Anchor":
        "הגדר כעוגן",
    "Pivot the workbench: make this fragment the new anchor":
        "הפוך קטע זה לעוגן החדש",
    # --- Browse-in-Compare per-pane open buttons ---
    "Open anchor in Browse (new tab)":
        "פתח עוגן בדפדפן (לשונית חדשה)",
    "Open candidate in Browse (new tab)":
        "פתח מועמד בדפדפן (לשונית חדשה)",
    # --- Phone: the Compare "Show text" toggle, the Lab's anchor strip ---
    "Show text":
        "הצג טקסט",
    "Back to the anchor":
        "חזרה לעוגן",
    # --- Compare pane info buttons ---
    "FJMS Catalog":
        "קטלוג FJMS",
    "View FJMS catalog data for this fragment":
        "הצג נתוני קטלוג FJMS עבור קטע זה",
    "No FJMS catalog data for this fragment":
        "אין נתוני קטלוג FJMS עבור קטע זה",
    "PGP / Bibliography":
        "PGP / ביבליוגרפיה",
    "View PGP and bibliography data for this fragment":
        "הצג נתוני PGP וביבליוגרפיה עבור קטע זה",
    "No PGP data for this fragment":
        "אין נתוני PGP עבור קטע זה",
})

# === Joins Lab i18n gap closure ===
TRANSLATIONS.update({
    # --- Anchor guard ---
    "No anchor loaded":
        "לא נטען עוגן",
    # --- Bulk action guard (joins_lab.py:1936) ---
    "No candidates selected":
        "לא נבחרו מועמדים",
    # --- VS spinner label (joins_lab.py:2568, 3360) — U+2026 ellipsis ---
    "Loading visual similarity…":
        "טוען דמיון חזותי…",
    # --- VS empty-state (joins_lab.py:2581, 2740) ---
    "No candidates match both text and visual similarity. Try clearing the builder for VS-only browse.":
        "אין מועמדים התואמים גם לטקסט וגם לדמיון החזותי. נסו לנקות את הבונה לעיון בדמיון חזותי בלבד.",
    # --- Add-to-List error (joins_lab.py:3142) ---
    "Could not load your lists. Please try again.":
        "לא ניתן לטעון את הרשימות שלכם. נסו שוב.",
    # --- Table checkbox tooltip (candidate_grid.py:712) ---
    "Select for bulk actions":
        "בחר לפעולות קבוצתיות",
    # --- Filter dropdown label (candidate_grid.py:1003) ---
    "Triage state":
        "מצב מיון",
    # --- Filter input placeholder (candidate_grid.py:1009) — U+2026 ellipsis ---
    "Filter by shelfmark…":
        "סנן לפי מספר מדף…",
    # --- Bulk triage label (candidate_grid.py:1116, 1208) — N is replaced at runtime ---
    "Mark N selected as:":
        "סמן N שנבחרו כ:",
    # --- Add-as-Join guard (candidate_grid.py:1176, 1219) ---
    "Select exactly one candidate to add as a join":
        "בחרו מועמד אחד בלבד כדי להוסיף כצירוף",
    # --- Per-card puzzle button tooltip (candidate_grid.py:949, compare_modal.py:648) ---
    "Add anchor + this candidate to the Fragment Puzzle":
        "הוסף את העוגן ואת המועמד הזה לפאזל הקטעים",
    # --- Badge strings from shared/joins_lab.py::badge_and_tooltip() ---
    # Wrapped via tr(tooltip_text) at candidate_grid.py:760 — variable arg, not AST-catchable.
    "Anchor fragment":
        "קטע עוגן",
    "Found via other side":
        "נמצא דרך הצד השני",
    "Visually similar":
        "דומה חזותית",
})

# --- a11y/RTL audit: web search-results + filter-panel
#     strings that were leaking English to Hebrew users ---
TRANSLATIONS.update({
    # web/components/visual_similarity_dialog.py — restriction-clear control
    "Clear visual similarity restriction":
        "נקה הגבלת דמיון חזותי",
    # web/pages/search_results.py — joins-presence hint failure tooltip
    "Could not check for joins — open the Joins Lab to search":
        "לא ניתן לבדוק צירופים — פתחו את מעבדת הצירופים כדי לחפש",
    # web/pages/search_results.py — lazy full-text load failure
    "Could not load full text. Try again later.":
        "לא ניתן לטעון את הטקסט המלא. נסו שוב מאוחר יותר.",
    # web/components/filter_panel.py — filter-count recompute failure (#11)
    "Could not update filter count":
        "לא ניתן לעדכן את מניין הסינון",
    # #17 — web /search and /parallels, desktop Search and Composition: the
    # filter lookup failed, so the search was not started
    "The filters could not be applied, so the search was not run. Try again, or remove the filters.":
        "לא ניתן היה להחיל את הסינון, ולכן החיפוש לא הורץ. נסו שוב, או הסירו את הסינון.",
    # #17 — web: the catalog data a filter needs is missing, search not started
    "The catalog data these filters need is not available, so the search was not run. Remove the filters to search.":
        "נתוני הקטלוג שהסינון זקוק להם אינם זמינים, ולכן החיפוש לא הורץ. הסירו את הסינון כדי לחפש.",
    # #17 — desktop: same, pointing to the Focus Search button ("מקד חיפוש")
    "The catalog data these filters need is not available, so the search was not run. Remove the filters with Focus Search to search.":
        "נתוני הקטלוג שהסינון זקוק להם אינם זמינים, ולכן החיפוש לא הורץ. הסירו את הסינון דרך \"מקד חיפוש\" כדי לחפש.",
    # #17 — web notice and desktop status bar: saved measurement filters
    # dropped because the open catalog is known to lack that data
    "Some saved filters were removed: this catalog data is not available.":
        "חלק מהסינונים השמורים הוסרו: נתוני קטלוג אלה אינם זמינים.",
    # #17 (K-14) — desktop status bar: Search/Composition pressed while the
    # pre-search filters are still being computed; it runs when they are ready
    "The filters are still being applied; the search will start as soon as they are ready.":
        "תנאי הסינון עדיין נבדקים; החיפוש יתחיל מיד עם סיום הבדיקה.",
    # web/pages/search.py — search-history entry delete control
    "Delete history entry":
        "מחק רשומת היסטוריה",
    # web/pages/search_results.py — expanded result region label
    "Full text and image":
        "טקסט מלא ותמונה",
    # web/pages/search_results.py — lazy full-text loading spinner label
    "Loading full text…":
        "טוען טקסט מלא…",
    # web/pages/search.py — refinement-chain component remove control
    "Remove component":
        "הסר רכיב",
    # web/pages/search_results.py — expansion toggle accessible name
    "Toggle full text and image":
        "הצג/הסתר טקסט מלא ותמונה",
    # web/components/filter_panel.py — filter-count recompute pending (#11)
    "Updating filter count…":
        "מעדכן את מניין הסינון…",
})


# Desktop Joins-Lab search-mode parity + candidate xlsx export.
TRANSLATIONS.update({
    "Search terms for the joining fragment…":
        "מילות חיפוש עבור הקטע המצורף…",
    "Type a query for the joining fragment, then Find Candidates.":
        "הקלידו שאילתה עבור הקטע המצורף, ואז מִצאו מועמדים.",
    "Advanced: structured line-by-line builder. Exact / Variants / Fuzzy / Regex: a single free-text query (like the main search).":
        "מתקדם: בונה שאילתה מובְנה שורה־אחר־שורה. מדויק / צורות / מקורב / Regex: שאילתת טקסט חופשי אחת (כמו החיפוש הראשי).",
    "Export XLSX":
        "ייצוא XLSX",
    "Export candidates to an Excel workbook — checked rows, or all shown if none checked":
        "ייצוא מועמדים לחוברת Excel — שורות מסומנות, או כל המוצגות אם אין סימון",
    "Export candidates to XLSX":
        "ייצוא מועמדים ל־XLSX",
    "No candidates to export.":
        "אין מועמדים לייצוא.",
    "Saved:":
        "נשמר:",
    "candidates":
        "מועמדים",
    # Stop-search (parity with the main desktop search).
    "Stopping…":
        "עוצר…",
    "Search stopped.":
        "החיפוש הופסק.",
})

# === FGP default demotion via coverage ratio ===
TRANSLATIONS.update({
    # Version-menu hint on an FGP edition demoted below V0.8 for low folio
    # coverage (a partial/selected excerpt). Phrased against the V0.8 baseline,
    # not "partial", since the HTR baseline is imperfect.
    "shorter than MiDRASH-v0.8":
        "קצר מ־MiDRASH-v0.8",
})

# === Generic NLI image credit ===
TRANSLATIONS.update({
    "From the collections of the National Library of Israel":
        "מאוספי הספרייה הלאומית",
})

# === Oxford Genizah Fragments licence credit ===
TRANSLATIONS.update({
    "Image provided by the Bodleian Libraries, University of Oxford":
        "התמונה באדיבות ספריות הבודליאנה, אוניברסיטת אוקספורד",
})

# === Search-scoped source selection ===
TRANSLATIONS.update({
    # Shown (web: as a tooltip on the version indicator; desktop: as a tooltip
    # on the version combo) when the reading-view default was chosen because
    # it is the source that actually contains the phrase the user searched
    # for -- not the usual PGP-first / FGP-coverage order.
    "showing the version containing your search":
        "מוצגת הגרסה שמכילה את החיפוש שלך",
})

# === v8.5.0 What's New — Smarter Default Transcription ===
TRANSLATIONS.update({
    # Web What's New banner
    "New: when an FGP transcription covers only a small part of the folio, the reading view now shows the fuller MiDRASH transcription by default — the FGP text is still available in the version menu.":
        "חדש: כאשר תעתוק ה־FGP מכסה רק חלק קטן מהדף, תצוגת הקריאה מציגה כעת את תעתוק ה־MiDRASH המלא כברירת מחדל — תעתוק ה־FGP עדיין זמין בתפריט הגרסאות.",
    # Desktop What's New bar
    "New: when an FGP transcription covers only a small part of the folio, the fuller MiDRASH (V0.8) transcription now shows by default. FGP stays available in the version chooser.":
        "חדש: כאשר תעתוק ה־FGP מכסה רק חלק קטן מהדף, מוצג כעת תעתוק ה־MiDRASH (V0.8) המלא כברירת מחדל. ה־FGP נשאר זמין בבורר הגרסאות.",
    # Desktop What's New dialog bullets
    "Smarter default transcription: when an FGP transcription covers only a small part of the folio, the fuller MiDRASH (V0.8) transcription is shown by default instead.":
        "ברירת מחדל חכמה לתעתוק: כאשר תעתוק FGP מכסה רק חלק קטן מהדף, מוצג במקומו תעתוק ה־MiDRASH (V0.8) המלא.",
    "The FGP transcription stays available in the version chooser, tagged “shorter than V0.8”.":
        "תעתוק ה־FGP נשאר זמין בבורר הגרסאות, מסומן \"קצר מ־V0.8\".",
    "Manuscripts where FGP is a full transcription are unchanged — FGP still shows by default there.":
        "כתבי יד שבהם ה־FGP הוא תעתוק מלא — ללא שינוי; ה־FGP נשאר ברירת המחדל שם.",
    "Applies across search, browse, and the reading views.":
        "חל בחיפוש, בעיון ובתצוגות הקריאה.",
})

# === Telemetry re-ask consent bar ===
TRANSLATIONS.update({
    # Non-modal re-invite bar (desktop/update_ui.py::TelemetryConsentBar)
    "Help improve Dicta Genizah Search Pro? You can share anonymous usage data — never your searches or your library.":
        "לעזור לשפר את Dicta Genizah Search Pro? אפשר לשתף נתוני שימוש אנונימיים — לעולם לא את החיפושים או הספרייה שלכם.",
    "Enable":
        "הפעל",
    "Learn more":
        "מידע נוסף",
    "Don't ask again":
        "אל תשאל שוב",
})

# === Discovery Review deck (same-work discovery review) ===
# English is the source/key; Hebrew pulled from here by the deck builder and by
# the future in-app component via tr(). Reuses existing keys where present
# (Author, Score, Bibliography, All, Sort, Discovery, Mishnah, Loading..., Next,
# Suggestion, Continuation, Citation, Tosefta, Judeo-Arabic).
TRANSLATIONS.update({
    # bar
    "Discovery Register": "מאגר תגליות",
    "Card": "כרטיס",
    "Prev": "הקודם",
    "Next ungraded": "הבא ללא דירוג",
    "Browse server:": "שרת עיון:",
    "Graded": "דורגו",
    "Ungraded": "לא דורגו",
    "current:": "נוכחי:",
    "of {total} · {removed} removed (edition source)":
        "מתוך {total} · {removed} הוסרו (מקור מהדורה)",
    # rail facet headers / controls
    "Relation": "סוג יחס",
    "Corpus type": "סוג קורפוס",
    "Genre / work": "סוגה / חיבור",
    "Search genre/work…": "חיפוש סוגה/חיבור…",
    "Search author…": "חיפוש מחבר…",
    "Grade state": "מצב דירוג",
    "Score (desc)": "ציון (יורד)",
    "Work, then score": "חיבור, ואז ציון",
    "Clear filters": "נקה סינון",
    # suggestion / grade vocab
    "Witness": "עד נוסח",
    "Other": "אחר",
    "Known": "ידוע",
    "Other (citation/shared source)": "אחר (ציטוט/מקור משותף)",
    "Needs review": 'צ"ע',
    "Print / late": "דפוס/מאוחר",
    # relation (flank) facet values
    "Mixed": "משולב",
    "Undetermined": "לא הוכרע",
    # corpus-type facet values
    "Bible": "מקרא",
    "Targum": "תרגום",
    "Bavli": "בבלי",
    "Yerushalmi": "ירושלמי",
    "Liturgy": "ליטורגיה",
    "Sefaria": "ספריא",
    # bibliography facet values
    "Has bibliography": "יש ביבליוגרפיה",
    "No bibliography": "ללא ביבליוגרפיה",
    # card body
    "letters": "אותיות",
    "witnesses": "עדים",
    "⚠ possibly already catalogued:": "⚠ ייתכן שכבר בקטלוג:",
    "(→ usually 'Known')": "(→ לרוב ״ידוע״)",
    "NLI catalog:": "קטלוג NLI:",
    "Open full browse ↗": "פתח בעיון מלא ↗",
    "Parallel in the edition": "המקבילה במהדורה",
    "Open in Sefaria ↗": "פתח בספריא ↗",
    "Open source ↗": "פתח מקור ↗",
    "(not located for display)": "(לא אותרה לתצוגה)",
    "Genizah excerpt (index text — may differ from the live transcription at right):":
        "קטע הגניזה (טקסט האינדוקס — עשוי להיות שונה מהתמלול החי מימין):",
    # flank verdict labels (card)
    "Strong witness (continuation)": "עד־נוסח חזק (רצף)",
    "Continuation to work": "רצף לחיבור",
    "Mixed text": "טקסט משולב",
    "Undetermined (short run)": "לא הוכרע (רצף קצר)",
    "Possibly citation": "אולי ציטוט",
    "Citation (rejected)": "ציטוט (דחוי)",
    # suggestion reasons (suggest_bucket)
    "Witness (title predicts content)": "עד נוסח (הכותרת צופה את התוכן)",
    "Witness (likely catalogued)": "עד נוסח (כנראה בקטלוג)",
    "Other (mixed text)": "אחר (טקסט משולב)",
    "Other (citation — catalogued as {w})": "אחר (ציטוט — הקטלוג מזהה כ״{w}״)",
    # grade state / misc
    "(prior)": "(דירוג קודם)",
    "Select a card…": "בחר/י כרטיס…",
    "Loading browse…": "טוען עיון…",
    "Load error": "שגיאת טעינה",
    "(no cards in current filter)": "(אין כרטיסים בסינון הנוכחי)",
    "Free note (autosaved)": "הערה חופשית (נשמר אוטומטית)",
})

# === Connections Atlas / Visual Atlas Preview ===
# English is the source/key; every new string gets a real
# Hebrew value here so web/pages/atlas.py chrome, the renderer
# interactions can tr() them without
# English leaking under HE. Reuses existing keys where present (Title,
# Shelfmark, Domain, Library, Home). No claim-bearing source strings — this is our own
# claim-free UI copy.
TRANSLATIONS.update({
    # chrome (133-03)
    "Beta": "בטא",
    "Positions and clusters are algorithmically derived from textual "
    "connections — proximity reflects textual similarity, not physical provenance.":
        "המיקומים והאשכולות מחושבים אלגוריתמית מתוך חיבורים טקסטואליים — "
        "הקִרבה משקפת דמיון טקסטואלי, לא מקור פיזי משותף.",
    "Loading the atlas…": "טוען את האטלס…",
    # interactions
    "Search by title or shelfmark…": "חיפוש לפי כותרת או סימן מדף…",
    "Color by domain": "צביעה לפי תחום",
    "Color by library": "צביעה לפי ספרייה",
    "Hide library": "הסתר ספרייה",
    "Show only this library": "הצגת ספרייה זו בלבד",
    "Focus constellation": "מיקוד קבוצה",
    "Connections": "חיבורים",
    "Continuation (same-work evidence)": "המשך (עדות לאותו חיבור)",
    "Citation / quotation": "ציטוט / מובאה",
    "Skip intro": "דלג על ההקדמה",
    # === Post-launch corrections ===
    # Rename: sidebar uses the short name, the page title/announcement the full.
    "The Genizah Atlas": "אטלס הגניזה",
    "The Visual Genizah Atlas": "אטלס הגניזה החזותי",
    "Explore the Genizah Atlas": "סיור באטלס הגניזה",
    # elaborated intro / how-to — two paragraphs; replaces the old one-liner.
    "A graphical view of textual connections between manuscripts across the Genizah. Manuscripts containing similar text are grouped together into clusters, and connections between manuscripts are marked with a thin line. Alongside the clusters and manuscripts, catalogue information from the National Library and the Friedberg Genizah Project is shown. You can zoom in and out, focus on a particular cluster, and open a preview of a specific manuscript to read it. For the best experience on a phone, tap Full screen — there you can pan and zoom the map freely; a larger screen simply shows more of it at once.": "תצוגה גרפית של קשרים טקסטואליים בין כתבי יד ברחבי הגניזה. כתבי יד המכילים טקסט דומה מקובצים יחד לאשכולות. קשרים בין כתבי יד מסומנים בקו דק. לצד הקבוצות וכתבי היד מובא המידע הקטלוגי מהספרייה הלאומית ומפרויקט הגניזה של פרידברג. ניתן להתמקד או להתרחק, לעיין בקבוצה מסוימת, לפתוח בתצוגה מקדימה כתב יד מסוים ולעיין בו. לחוויה הטובה ביותר בטלפון, לחצו על 'מסך מלא' — שם ניתן להזיז את המפה ולהתמקד בה בחופשיות; מסך גדול יותר פשוט מציג יותר ממנה בבת אחת.",
    "Use the atlas to get an overall sense of the structure of the Genizah corpus and the connections within it, and to discover new, previously unknown connections. For example, if within a cluster of linguistics manuscripts you find a manuscript identified as 'Biblical fragments,' this manuscript too may be a work of linguistics.": 'השתמשו באטלס כדי להתרשם כללית ממבנה קורפוס הגניזה ומן הקשרים בתוכו, וכן למציאת קשרים חדשים ולא ידועים. לדוגמה, אם מצאתם בקבוצה המכילה כתבי יד של בלשנות כתב יד המזוהה כ"קטעי מקרא", ייתכן שגם כתב יד זה הוא חיבור בבלשנות.',
    # new renderer controls (#3 fullscreen, #4 domain-label toggle)
    "Full screen": "מסך מלא",
    "Exit full screen": "יציאה ממסך מלא",
    "Hide domain labels": "הסתר שמות תחומים",
    "Show domain labels": "הצג שמות תחומים",
    # in-atlas browse pane (#6) — click a dot to open the manuscript in a drawer
    # (an ?embed=1 iframe) instead of leaving the atlas.
    "Manuscript viewer": "מציג כתב היד",
    "Open full browse ↗": "פתח בעיון מלא ↗",
    # mobile/narrow focus controls — Back exits the cluster; Titles
    # toggles the member-list sheet (auto-hidden on narrow so it never blocks).
    "Back to map": "חזרה למפה",
    "Titles": "כותרות",
    "Hide titles": "הסתר כותרות",
    # homepage launch announcement (#7)
    "New": "חדש",
    "A new interactive map of textual connections across the Cairo Genizah.":
        "מפה אינטראקטיבית חדשה של חיבורים טקסטואליים ברחבי גניזת קהיר.",
    "The Genizah Atlas is temporarily unavailable": "אטלס הגניזה אינו זמין כרגע",
    # error / unavailable copy
    "The preview will appear here as soon as it is ready.":
        "התצוגה המקדימה תופיע כאן ברגע שהיא תהיה מוכנה.",
    "The atlas could not be loaded.": "לא ניתן היה לטעון את האטלס.",
})

# === Desktop What's New — v8.5.1 (2026-07-21 bug-fix patch) ===
TRANSLATIONS.update({
    "Fixed: some manuscripts showed each folio twice in Browse. This is now corrected.":
        "תוקן: בחלק מכתבי היד הופיע כל דף פעמיים בתצוגת העיון. התקלה תוקנה.",
    "Browse no longer shows doubled folios: manuscripts with a single image set could display each page twice. This is now fixed.":
        "תצוגת העיון אינה מציגה עוד דפים כפולים: בכתבי יד עם סדרת תמונות אחת הופיע לעתים כל דף פעמיים. התקלה תוקנה.",
    "No changes to search or transcriptions — this release is a targeted fix.":
        "אין שינוי בחיפוש או בתמלולים — מהדורה זו היא תיקון ממוקד.",
})

# === Web deferred-render failure notice (v8.5.2 hotfix) ===
TRANSLATIONS.update({
    "Could not load this section. Please refresh the page.":
        "לא ניתן היה לטעון את החלק הזה. נסו לרענן את הדף.",
})

# === Desktop What's New — v8.5.2 (2026-07-31 bug-fix patch) ===
TRANSLATIONS.update({
    "Fixed: the Printed filter in Composition Search had no effect — it now filters correctly.":
        "תוקן: סינון הדפוסים בחיפוש חיבורים לא פעל — כעת הסינון עובד כראוי.",
    "Composition Search: the Printed filter had no effect — “Only printed” hid everything and “Exclude printed” hid nothing. Filtering by Library, Shelfmark and Title now works too, including on the fragment rows under a manuscript.":
        "חיפוש חיבורים: מסנן הדפוסים לא פעל — ״דפוסים בלבד״ הסתיר הכול ו״ללא דפוסים״ לא הסתיר דבר. גם הסינון לפי ספרייה, מספר מדף וכותרת פועל כעת, לרבות בשורות הקטעים שתחת כתב היד.",
    "Focus Search: you can no longer confirm before the manuscript count finishes — that could quietly run a search over the whole corpus instead of the scope you chose.":
        "מקד חיפוש: לא ניתן עוד לאשר לפני שחישוב מספר כתבי היד הסתיים — הדבר עלול היה להריץ חיפוש על כל הקורפוס במקום על התחום שבחרתם.",
})

# ===========================================================================
# Discovery surfaces — PAGE CHROME ONLY
#
# THE SPLIT, stated once:
#
#   * `tr()` (this file) owns PAGE CHROME — the nav label, the page title and
#     meta description, the panel's entry-control label, the mode-strip
#     labels and their phase tags, the "Show as" control and its row-unit
#     options, the sort options, the result-bar count phrasing, and the
#     page-level availability card.
#   * `shared/discovery_display_strings.py` owns the CLAIM VOCABULARY — the
#     relation chips and their tooltips, the row headlines, coverage labels,
#     section headers, disclosure toggles, the novelty candidacy wording and
#     the panel's own service-state copy.
#
# A string lives in EXACTLY ONE of the two.
# `tests/test_discovery_display_strings.py::test_no_translation_key_duplicates_a_display_string`
# fails if one is ever defined in both.
#
# Naming note: the nav label survived
# a three-way constraint. "Discoveries" is already taken by the pre-existing
# Community page at `/discoveries`; a bare "Identifications" collides with the
# existing "Browse by Identification" entry; and the wording rules bar "new", so
# "New Findings" is out. Do NOT add a "Discoveries" entry and do NOT reuse
# the existing one.
# ===========================================================================
TRANSLATIONS.update({
    # === v9.0.0 "What's New" toast (web/main.py) — the three new surfaces ===
    # Hebrew is the DEFAULT language here, so an unregistered string does not fall
    # back gracefully — it shows English to most of the site's readers.
    #
    # The toast reads: New Features! <intro> * <atlas> * <computed identifications>.
    # The atlas and identification NAMES are already registered further down and in
    # the atlas block, so only the introduction needs an entry. The Hebrew is
    # deliberately DESCRIPTIVE rather than
    # the nav label "Start Here" / "התחילו כאן": a What's New line has to say what
    # the new thing IS to a reader who has never seen it, and "Start Here" does not.
    "An introduction to the Genizah and this site": "דף היכרות עם הגניזה ואתר הגניזה",
    # --- Nav entry + page title (the nav tag reuses the existing "Beta") ---
    "Computed Identifications": "זיהויים מחושבים",
    # --- Page meta description ---
    "Computed identifications across the Cairo Genizah corpus, produced by text matching. "
    "Every row is an algorithmic match, not a reviewed identification.":
        "זיהויים מחושבים ברחבי קורפוס גניזת קהיר, שהופקו בהתאמת טקסט. "
        "כל שורה היא התאמה אלגוריתמית, לא זיהוי שנבדק.",
    # --- The browse-panel entry control (sentence case — the panel title
    #     stays "Computed identifications") ---
    "Computed identifications": "זיהויים מחושבים",
    # The SAME control on a folio whose own total is a true zero while the
    # manuscript-level read came back non-empty. It carries no number: the only
    # count available there is this page's zero, and a bare "(0)" on a
    # manuscript with identifications on hundreds of its pages is the false
    # impression the state exists to prevent. The scope is in the words instead.
    "Computed identifications elsewhere in this manuscript":
        "זיהויים מחושבים במקומות אחרים בכתב־היד",
    # --- Mode strip: "All findings" is live; the other two ship visible,
    #     inert and phase-tagged, so 137/138 add a tab rather than a page ---
    "All findings": "כל הממצאים",
    "Screening leads": "כיווני סינון",
    "My saved": "השמורים שלי",
    # The inert mode tabs are badged "Coming soon", never with a plan number:
    # a plan number would be internal planning vocabulary on a reader-facing
    # surface. Those two keys are deliberately gone rather than left orphaned.
    "Coming soon": "בקרוב",
    # --- "Show as": the row unit is a reader choice, not a design pick ---
    "Show as": "הצג כ",
    "One row per identification": "שורה לכל זיהוי",
    "One row per manuscript": "שורה לכל כתב יד",
    "One row per work": "שורה לכל חיבור",
    # --- Sort options. Novelty is deliberately NOT one of them (absence from a
    #     finding aid is not evidence a match is correct) ---
    "Strongest first": "החזקים תחילה",
    "Pages matched": "דפים שהותאמו",
    "Matched text": "טקסט שהותאם",
    # --- Result bar. The default view is narrowed, and the bar SAYS SO
    #     rather than silently narrowing; {bucket} is filled from
    #     shared.discovery_display_strings.bucket_name so the bucket name has
    #     exactly one definition ---
    "Showing {shown} of {total} findings": "מוצגים {shown} מתוך {total} ממצאים",
    "Showing the {bucket} by default.": "מוצג {bucket} כברירת מחדל.",
    # A hide that failed (web/pages/findings.py).
    "Could not hide this finding. Please try again.": "לא ניתן היה להסתיר ממצא זה. נא לנסות שוב.",
    # --- Availability card. Distinct from the panel's own service-state copy
    #     in shared/discovery_display_strings.py: this is the PAGE-level card
    #     shown when the availability predicate is False ---
    "Computed Identifications is not available right now":
        "הזיהויים המחושבים אינם זמינים כעת",
    "This page will return as soon as the data is ready.":
        "הדף יחזור ברגע שהנתונים יהיו מוכנים.",
})

# --- Guided welcome launchpad ---
TRANSLATIONS.update({
    "Start Here": "התחילו כאן",
    "Not sure what to search? Start here": "לא יודעים מה לחפש? התחילו כאן",
    # The home page's two boxes: a question, then where to go for the answer.
    "What's on this website?": "מה יש באתר?",
    "Start here to explore the Cairo Genizah": "התחילו כאן כדי להכיר את גניזת קהיר",
    "Frequently Asked Questions": "שאלות נפוצות",
    # The home page's search button and the quiet one beside it: what each searches.
    "Search the text": "חיפוש בטקסט",
    "Search the catalogue": "חיפוש בקטלוג",
    "Start Here | Dicta Genizah Search": "התחילו כאן | אתר הגניזה של דיקטה",
    "A guided introduction to the Cairo Genizah, prepared searches, selected manuscripts, and research tools.":
        "מבוא מודרך לגניזת קהיר, חיפושים מוכנים, כתבי יד נבחרים וכלי מחקר.",
    "Pin an anchor fragment, build a line-by-line query, and compare possible physical joins.":
        "קבעו קטע עוגן, בנו שאילתה שורה־אחר־שורה והשוו בין צירופים פיזיים אפשריים.",
    "Review algorithmic text matches": "בחנו התאמות טקסטואליות אלגוריתמיות",
    "Text matching": "התאמת טקסט",
    "Requires review": "טעון בדיקה",
})

# --- Pause/Resume for desktop searches -------------------------------------
# "Resume" is deliberately a NEW key and NOT the existing "Resume Search", which
# titles the session-restore "a composition search was interrupted last time"
# dialog and means something else entirely.
# ASCII "..." (not U+2026) to match the dominant "Stopping..." / "Cancelling..."
# forms already in this file.
# Forms follow the existing Stop family: imperative for the buttons (like "עצור"),
# present participle while it is happening (like "עוצר..."), passive participle
# for the settled state (like "נעצר").
TRANSLATIONS.update({
    "Pause": "השהה",
    "Resume": "המשך",
    "Pausing...": "משהה...",
    "Paused": "מושהה",
    "Searching My Library...": "מחפש בספרייה המקומית...",
    "Pause — the search stops at the next checkpoint and keeps what it found":
        "השהיית החיפוש — הוא ייעצר בנקודת הביקורת הבאה והתוצאות שנמצאו יישמרו",
    "Resume the search from where it paused":
        "המשך את החיפוש מהנקודה שבה הושהה",
    "Waiting for the search to reach a checkpoint...":
        "ממתין שהחיפוש יגיע לנקודת ביקורת...",
    "Still stopping the previous search — try again in a moment.":
        "עדיין עוצר את החיפוש הקודם — נסו שוב בעוד רגע.",
})


# === Desktop What's New — v8.6.0 (2026-08-20 Pause/Resume) ===
TRANSLATIONS.update({
    "New: pause and resume long searches":
        "חדש: אפשר להשהות ולהמשיך חיפושים ארוכים",
    "Pause and Resume: a long search can be paused at any point and continues from exactly where it stopped — nothing is re-scanned. The clock stops while paused, and a paused search lets the computer sleep. A paused search lives in memory only: closing the program ends it.":
        "השהיה והמשך: אפשר להשהות חיפוש ארוך בכל שלב, והוא ממשיך בדיוק מהנקודה שבה נעצר — שום דבר לא נסרק מחדש. השעון עוצר בזמן ההשהיה, וחיפוש מושהה מאפשר למחשב להיכנס לשינה. חיפוש מושהה קיים בזיכרון בלבד: סגירת התוכנה מסיימת אותו.",
    "Stop now works in Lab Mode. It previously did nothing at all, and could show an error message instead of stopping.":
        "“עצור” עובד עכשיו במצב מעבדה. עד כה הוא לא עשה דבר, ולעתים הציג הודעת שגיאה במקום לעצור.",
    "Stopping a search keeps what it already found. Title, Shelfmark and My Library searches used to discard every result when stopped, even though the results header said “Partial results”.":
        "עצירת חיפוש שומרת על מה שנמצא עד כה. חיפושי כותר, סימן מדף ו“הספרייה שלי” השמיטו את כל התוצאות בעצירה, גם כשכותרת התוצאות הכריזה “תוצאות חלקיות”.",
})


# === Web parallels — passage matching ===
# These strings were never translated (an i18n leak found while
# wiring the GUI truncation notice); Hebrew users saw English notifies.
TRANSLATIONS.update({
})


# === Web parallels — letter-level search rename + controls ===
TRANSLATIONS.update({
    "Letter-level parallels search — faster and more precise":
        "חיפוש מקבילות ברמת האות - חיפוש מהיר ומדויק יותר",
    "Get the most from the parallels search by entering several textual witnesses":
        "מצו את חיפוש המקבילות בעזרת הזנת כמה עדי נוסח לחיפוש",
    # v9.1.0 desktop What's New bar. It does not say that letter-level search is now
    # the default: the release changes the default without advertising it.
    "New in Composition Search! Search using several witnesses of the same work":
        "חדש בחיפוש חיבורים! חיפוש באמצעות כמה עדי נוסח של אותו טקסט",
    "Chunk search (slower)":
        "חיפוש מקטעים (איטי יותר)",
    # v9.1.0 desktop What's New dialog. ONE bullet. The two v9.0.0 bullets it
    # replaces are deleted rather than kept -- one of them asserted "Chunk search
    # stays the default", which this release makes false, and a false claim left
    # in the table is one a future surface can copy back out of it.
    "Several witnesses of one work: letter-level search can now be given more than one copy of the text you are looking for. Paste them one at a time, load a whole file split on blank lines, or promote manuscripts straight from your own results. Each is searched on its own and the results are merged into one list.":
        "כמה עדי נוסח של יצירה אחת: אפשר לתת לחיפוש ברמת האות יותר מעותק אחד של הטקסט שאתם מחפשים. הדביקו אותם אחד אחד, טענו קובץ שלם המחולק בשורות ריקות, או קדמו כתבי יד ישירות מתוך התוצאות שלכם. כל אחד נבדק בנפרד והתוצאות מתמזגות לרשימה אחת.",
    # Second bullet: the viewer fixes folded into 9.1.0 before its tag --
    # letter-level highlighting, and the
    # manuscript-level nav. The button names inside it match the tr() entries
    # the buttons themselves use.
    "The manuscript viewer now highlights letter-level matches in the page text — they used to open unmarked — and new Prev / Next Manuscript buttons skip the remaining pages of a manuscript you have already read.":
        "צפיין כתב היד מסמן כעת התאמות של חיפוש ברמת האות בטקסט העמוד — עד כה הן נפתחו ללא סימון — ולחצנים חדשים, לכתב היד הבא ולכתב היד הקודם, מדלגים על שאר עמודי כתב היד שכבר קראתם.",
    "Match width":
        "רוחב התאמה",
    "Narrow (near-exact)":
        "צר (כמעט מדויק)",
    "Medium width":
        "בינוני",
    "Wide width":
        "רחב",
    "Maximal (may add noise)":
        "מרבי (עלול להוסיף רעש)",
    "Very wide":
        "רחב מאוד",
    "Passage length":
        "אורך הקטע",
    "Normal passages":
        "קטעים רגילים",
    "Also short passages":
        "גם קטעים קצרים",
    "Only long passages":
        "רק קטעים ארוכים",
    "Search depth":
        "עומק החיפוש",
    "Normal (fast)":
        "רגיל (מהיר)",
    "Deep (slower, more witnesses)":
        "עמוק (איטי יותר, יותר עדים)",
    "Deepest (slowest, most)":
        "עמוק ביותר (הכי איטי, הכי הרבה)",
    # The Search depth tooltip's second sentence, both apps
    # (shared/passage_policy.py::SHORT_RULE_CAPS); Hebrew approved 2026-12-03.
    "Letter-level search is busy right now — please try again in a moment.":
        "החיפוש ברמת האות עמוס כרגע — נסו שוב בעוד רגע.",
    "Letter-level search timed out — try a shorter text.":
        "החיפוש ברמת האות חרג מהזמן המוקצב — נסו טקסט קצר יותר.",
    "Letter-level search failed.":
        "החיפוש ברמת האות נכשל.",
    "Letter-level search checked the {n} best-evidenced candidates of {m}.":
        "החיפוש ברמת האות בדק את {n} המועמדים המבוססים ביותר מתוך {m}.",
    # The promise is conditional on the ORIGINAL
    # settings -- after a reload the controls are at defaults, and an
    # unconditional "run it again" would run a different search.
    "Restored {shown} of {total} results from the last search — to see the full list, run the search again with its original settings.":
        "שוחזרו {shown} מתוך {total} תוצאות מהחיפוש האחרון — לרשימה המלאה יש להריץ את החיפוש שוב עם ההגדרות המקוריות.",
    "Letter-level search matched more than {cap} shelfmarks — showing the strongest {cap}.": "החיפוש ברמת האות מצא יותר מ־{cap} מספרי מדף — מוצגים ה־{cap} החזקים ביותר.",
    # --- Multi-witness letter-level search ---------------------------------
    # One work survives in many manuscripts and no single witness of it
    # retrieves every other. "עדים" is the standard textual-criticism
    # term for manuscript witnesses of a work.
    "Witnesses": "עדים",
    "Add other copies of this work to search with. Each is searched on its own and the results are merged.":
        "הוסף עותקים נוספים של החיבור לחפש איתם. כל אחד נבדק בנפרד והתוצאות ממוזגות.",
    "Add witness text": "הוספת עד נוסח",
    "This paste contains several witnesses separated by blank lines":
        "הטקסט מכיל כמה עדים המופרדים בשורות ריקות",
    "Preview split": "תצוגה מקדימה של הפיצול",
    "{n} witnesses detected": "זוהו {n} עדים",
    "({n} skipped: already added)": "({n} דולגו: כבר נוספו)",
    "({n} skipped: too short)": "({n} דולגו: קצרים מדי)",
    "Pasted text": "טקסט שהודבק",
    "Pending": "ממתין",
    "Failed": "נכשל",
    "{n} matches found": "נמצאו {n} התאמות",
    "Search now ({n} pending)": "חפש עכשיו ({n} ממתינים)",
    "Search with these too": "חפש גם עם אלו",
    "Search with this manuscript too": "חפש גם עם כתב יד זה",
    "Clear selection": "נקה את הבחירה",
    "{n} shelfmarks selected": "נבחרו {n} מספרי מדף",
    "Added {n} witnesses — found {m} new matches.":
        "נוספו {n} עדים — נמצאו {m} התאמות חדשות.",
    "Could not load text for this manuscript.":
        "לא ניתן לטעון את הטקסט של כתב יד זה.",
    "Could not load text for {n} shelfmarks: {names}": "לא ניתן לטעון את הטקסט של {n} מספרי מדף: {names}",
    "Auto-expand (optional)": "הרחבה אוטומטית (לא חובה)",
    "Repeatedly search with the best results as new witnesses. Reach goes up and top-of-list precision goes down.":
        "חיפוש חוזר ונשנה עם התוצאות הטובות ביותר כעדים חדשים. ההיקף גדל והדיוק בראש הרשימה יורד.",
    "Rounds": "סבבים",
    "Top-K per round": "כמה לקחת בכל סבב",
    "Run auto-expand now": "הפעל הרחבה אוטומטית",
    # The metadata-prefetch dialog shown before an export: its title
    # was already translated while its body was a bare f-string, so
    # the window showed two languages at once.
    "Loaded {curr}/{total} (ID: {sid})": "נטענו {curr}/{total} (מזהה: {sid})",
    "Round {r}/{n}": "סבב {r}/{n}",
    "Witness {i}/{k}: {label}": "עד {i}/{k}: {label}",
    "Auto-expand stopped: witness cap reached.":
        "ההרחבה האוטומטית נעצרה: הושג המקסימום של עדים.",
    "{n} witnesses could not be searched — use Retry.":
        "לא ניתן היה לחפש ב־{n} עדים — נסה שוב.",
    "Run a letter-level search first.": "יש להריץ תחילה חיפוש ברמת האות.",
    "Sort by combined score": "מיון לפי ציון משולב",
    "Sort by number of witnesses": "מיון לפי מספר העדים",
    "{n} of {m} witnesses": "{n} מתוך {m} עדים",
    "{n} witnesses are waiting, but only {cap} can be searched at this depth — remove some, or choose a shallower depth.":
        "{n} עדים ממתינים, אך בעומק זה ניתן לחפש רק {cap} — הסר חלק מהם או בחר עומק רדוד יותר.",
    "Witness removed. The results on screen were found with the previous witness list — run the search again to update them.":
        "העד הוסר. התוצאות המוצגות נמצאו עם רשימת העדים הקודמת — הרץ את החיפוש שוב כדי לעדכן אותן.",
    "Witness list is full (max {n})": "רשימת העדים מלאה (עד {n})",
    "Search now": "חפש עכשיו",
    "Other source text": "טקסט מקור אחר",
    "{n} witnesses": "{n} עדים",
    "{n} from another text": "{n} מטקסט אחר",
    "{n} pending": "{n} ממתינים",
    "{n} failed": "{n} נכשלו",
    "This witness was added for a different source text, so it was not searched.":
        "עד זה נוסף עבור טקסט מקור אחר, ולכן לא נבדק.",
    "{n} witnesses were added for a different source text.":
        "{n} עדים נוספו עבור טקסט מקור אחר.",
    "Use them anyway": "השתמש בהם בכל זאת",
    "Remove them": "הסר אותם",
    "Label (optional)": "תוית (לא חובה)",
})


# --- Desktop letter-level (passage) search ---------------
# Strings the WEB already has
# are deliberately absent: both surfaces call tr() against this one
# table, so the desktop reuses the web's exact English and inherits
# its Hebrew (see tests/test_desktop_passage_gate.py, which fails if
# either surface reworders a shared string on its own).
TRANSLATIONS.update({
    'Builds the index used by letter-level search, from the transcriptions already on this computer. Needs about {} GB free while it runs; the finished index is about 3.5 GB.':
        'בונה את האינדקס המשמש לחיפוש ברמת האות, מתוך התעתיקים שכבר נמצאים במחשב הזה. דורש כ‑{} גיגהבייט פנויים בזמן הריצה; האינדקס המוגמר תופס כ‑3.5 גיגהבייט.',
    'Build letter-level index':
        'בניית אינדקס לחיפוש ברמת האות',
    'This builds the index used by letter-level search.\n\n• About {} GB of free disk space is needed while it runs\n• The finished index is about 3.5 GB\n• It took about 10 minutes on a fast machine, and may take longer here\n\nYou can keep using the program, and you can cancel at any time. Your existing index is not touched until the new one is complete.':
        'פעולה זו בונה את האינדקס המשמש לחיפוש ברמת האות.\n\n• דרושים כ‑{} גיגהבייט פנויים בדיסק בזמן הריצה\n• האינדקס המוגמר תופס כ‑3.5 גיגהבייט\n• הבנייה ארכה כ‑10 דקות במחשב מהיר, וייתכן שתארך כאן יותר\n\nאפשר להמשיך להשתמש בתוכנה, ואפשר לבטל בכל שלב. האינדקס הקיים יישאר כפי שהוא עד שהחדש יושלם.',
    'Letter-level index':
        'אינדקס לחיפוש ברמת האות',
    'Building the letter-level index...':
        'בונה את האינדקס לחיפוש ברמת האות...',
    'Reading transcriptions: {}% ({} records so far)':
        'קורא תעתיקים: {}% ({} רשומות עד כה)',
    'Building index: part {} of {}':
        'בונה אינדקס: חלק {} מתוך {}',
    'The letter-level index is ready.':
        'האינדקס לחיפוש ברמת האות מוכן.',
    'Letter-level index build cancelled. Your existing index was not changed.':
        'בניית האינדקס לחיפוש ברמת האות בוטלה. האינדקס הקיים לא השתנה.',
    'Letter-level search covers the Genizah corpus only. My Library and All-corpora searches use chunk search; letter-level search for My Library is planned for a later version.':
        'חיפוש ברמת האות מכסה את קורפוס הגניזה בלבד. חיפושים בספרייה שלי ובכל הקורפוסים משתמשים בחיפוש מקטעים; חיפוש ברמת האות עבור הספרייה שלי מתוכנן לגרסה עתידית.',
    'The letter-level index has not been built on this computer yet. You can build it from Settings.':
        'האינדקס לחיפוש ברמת האות עדיין לא נבנה במחשב הזה. אפשר לבנות אותו מההגדרות.',
    'Lab Mode is on. Turn Lab Mode off to use letter-level search.':
        'מצב מעבדה פעיל. יש לכבות את מצב המעבדה כדי להשתמש בחיפוש ברמת האות.',
    'The letter-level index is being built right now. It will be available when the build finishes.':
        'האינדקס לחיפוש ברמת האות נבנה כעת. הוא יהיה זמין בסיום הבנייה.',
    'The main index is not ready yet. Letter-level search needs it to load the text of its results.':
        'האינדקס הראשי עדיין אינו מוכן. חיפוש ברמת האות זקוק לו כדי לטעון את הטקסט של התוצאות.',
    'Please wait':
        'נא להמתין',
    'The application is still starting up. Try again in a moment.':
        'התוכנה עדיין עולה. נסה שוב בעוד רגע.',
    'Already running':
        'כבר פועל',
    # A second copy of the desktop app refuses to start (it would overwrite
    # the first one's lists and settings). Hebrew-first so it lays out RTL.
    "Dicta Genizah Search Pro is already open. Only one copy can run at a time, because two copies would overwrite each other's lists and settings. Switch to the open window. If none is visible, it is still starting or closing; try again in a moment.":
        'התוכנה Dicta Genizah Search Pro כבר פתוחה. רק עותק אחד יכול לפעול בכל פעם, כי כל עותק שומר את הרשימות וההגדרות שלו על גבי אלה של העותק האחר. עברו לחלון הפתוח. אם אין חלון גלוי, התוכנה עדיין נפתחת או נסגרת; נסו שוב בעוד רגע.',
    # The language-change restart cannot start the new copy: checked before
    # the window closes (it stays open), or failed after it closed.
    'Could not restart':
        'לא ניתן להפעיל מחדש',
    'The application cannot restart itself right now. The language will change to {} the next time you start it.':
        'התוכנה אינה יכולה להפעיל את עצמה מחדש כעת. השפה תשתנה ל-{} בהפעלה הבאה.',
    'The application could not restart itself. Start it again to use the new language.':
        'התוכנה לא הצליחה להפעיל את עצמה מחדש. יש להפעיל אותה שוב כדי לעבור לשפה החדשה.',
    'The letter-level index is already being built.':
        'האינדקס לחיפוש ברמת האות כבר נבנה כעת.',
    'Transcriptions needed':
        'דרושים תעתיקים',
    'The letter-level index is built from the transcriptions file on this computer, and it was not found. Download or locate it first.':
        'האינדקס לחיפוש ברמת האות נבנה מתוך קובץ התעתיקים שבמחשב הזה, והוא לא נמצא. יש להוריד או לאתר אותו תחילה.',
    'The letter-level search could not be completed. Details have been written to the log.':
        'לא ניתן היה להשלים את החיפוש ברמת האות. הפרטים נכתבו ליומן.',
    '{} results could not load their text and were left out. Re-index from Settings if this persists.':
        '{} תוצאות לא הצליחו לטעון את הטקסט שלהן והושמטו. אם התופעה נמשכת, יש לבנות מחדש את האינדקס מההגדרות.',
    'This letter-level search cannot be stopped once it has started. It is nearly done — please wait a moment.':
        'לא ניתן להפסיק חיפוש ברמת האות לאחר שהתחיל. הוא כמעט הסתיים — נא להמתין רגע.',
    'Closing once the current work finishes — {}. A letter-level search cannot be interrupted once it has started, and is usually done within a few seconds.':
        'ייסגר עם סיום הפעולה הנוכחית — {}. לא ניתן להפסיק חיפוש ברמת האות לאחר שהתחיל, והוא מסתיים בדרך כלל תוך שניות ספורות.',
    'the letter-level index is being built':
        'האינדקס לחיפוש ברמת האות נבנה כעת',
    # Multi-witness batches. A batch CAN be stopped -- its loop
    # checkpoints between witnesses -- but the witness already running
    # finishes first, up to ~19s at Deepest. Both messages say so rather
    # than promising an instant stop and then taking twenty seconds.
    'Stopping after the current witness finishes. Results found so far are kept.':
        'העצירה תתבצע בסיום חיפוש העד הנוכחי. התוצאות שנמצאו עד כה נשמרות.',
    # Loading witnesses from disk: witness sets are files,
    # not clipboard contents -- seventeen rites in one file, or a
    # transcription per file.
    'Load from files...':
        'טען מקבצים...',
    'Load witness files':
        'טען קובצי עדים',
    'Split each file on blank lines':
        'פצל כל קובץ לפי שורות ריקות',
    'Remove selected':
        'הסר את הנבחרים',
    'Remove all':
        'הסר את כולם',
    'Remove all {n} witnesses?':
        'להסיר את כל {n} העדים?',
    'Choose one or more files. Each file becomes a witness.':
        'בחר קובץ אחד או יותר. כל קובץ הופך לעד.',
    'Text files (*.txt);;All files (*)':
        'קובצי טקסט (*.txt);;כל הקבצים (*)',
    'Could not read {n} files: {names}':
        'לא ניתן היה לקרוא {n} קבצים: {names}',
    # Used by the WEB page too (three call sites in
    # web/pages/parallels.py), which had no entry for it -- so Hebrew
    # readers there saw English until this was approved.
    'Witness text is too long (max {cap} characters)':
        'טקסט העד ארוך מדי (עד {cap} תווים)',
    'a letter-level search is running':
        'חיפוש ברמת האות פועל כעת',
    'Build now':
        'בנה עכשיו',
    'Ask me later':
        'שאל אותי מאוחר יותר',
    'the letter-level index is being opened':
        'האינדקס לחיפוש ברמת האות נפתח כעת',
    'Letter-level search':
        'חיפוש ברמת האות',
    'Chunk search':
        'חיפוש מקטעים',
    'The letter-level index could not be replaced. Reloading the existing index.':
        'לא היה ניתן להחליף את האינדקס לחיפוש ברמת האות. האינדקס הקיים נטען מחדש.',
    'Search method':
        'שיטת חיפוש',
    'Letter-level options':
        'אפשרויות חיפוש ברמת האות',
    'Not enough disk space':
        'אין מספיק מקום בדיסק',
    'Building the letter-level index needs about {} GB free on this drive, and there is about {} GB. Free some space and try again.':
        'בניית האינדקס לחיפוש ברמת האות דורשת כ‑{} גיגהבייט פנויים בכונן הזה, וישנם כ‑{} גיגהבייט. פנו מקום ונסו שוב.',
})


# --- What a letter-level build's end says when it brings no new index
# (desktop/passage_build_end.py). Every key here is said by that module
# (tests/test_passage_build_end_messages.py); the two cancel lines it shares
# with genizah_app.py stay in their blocks.
TRANSLATIONS.update({
    'Build failed':
        'הבנייה נכשלה',
    'The letter-level index could not be replaced. The previous index is still in use.':
        'לא ניתן היה להחליף את האינדקס לחיפוש ברמת האות. האינדקס הקודם עדיין בשימוש.',
    'The letter-level index could not be built. Details have been written to the log. Your existing index was not changed.':
        'לא ניתן היה לבנות את האינדקס לחיפוש ברמת האות. הפרטים נכתבו ליומן. האינדקס הקיים לא השתנה.',
    'Letter-level index build cancelled.':
        'בניית האינדקס לחיפוש ברמת האות בוטלה.',
    'The letter-level index could not be built. Details have been written to the log.':
        'לא ניתן היה לבנות את האינדקס לחיפוש ברמת האות. הפרטים נכתבו ליומן.',
    'The letter-level index could not be built: another window or program is working on it right now. Details have been written to the log.':
        'לא ניתן היה לבנות את האינדקס לחיפוש ברמת האות: חלון אחר או תוכנה אחרת עובדים עליו עכשיו. הפרטים נכתבו ליומן.',
    'My Library letter-level index build cancelled.':
        'בניית האינדקס לחיפוש ברמת האות בספרייה המקומית בוטלה.',
    'The My Library letter-level index could not be built. Details have been written to the log.':
        'לא ניתן היה לבנות את האינדקס לחיפוש ברמת האות בספרייה המקומית. הפרטים נכתבו ליומן.',
    'The My Library letter-level index could not be built: another window or program is working on it right now. Details have been written to the log.':
        'לא ניתן היה לבנות את האינדקס לחיפוש ברמת האות בספרייה המקומית: חלון אחר או תוכנה אחרת עובדים עליו עכשיו. הפרטים נכתבו ליומן.',
    'The My Library letter-level index could not be replaced. The previous index is still in use.':
        'לא ניתן היה להחליף את האינדקס לחיפוש ברמת האות בספרייה המקומית. האינדקס הקודם עדיין בשימוש.',
})


# Desktop PGP link buttons (ResultDialog + Browse) and the clickable PGP
# badge in the search results table. Reuses the existing 'View on PGP'
# label; only the shared tooltip is new.
TRANSLATIONS.update({
    'Open on the Princeton Geniza Project website':
        'פתיחה באתר של פרויקט הגניזה של פרינסטון',
})


# Desktop Search tab: a zero-result search while the corpus scope is "Local"
# shows a strip above the (empty) results table offering the same query
# against the Genizah corpus in one click.
TRANSLATIONS.update({
    'No results in My Library. This search looked only at your local files.':
        'אין תוצאות בספרייה המקומית. החיפוש הזה בדק רק את הקבצים המקומיים שלך.',
    'Search the Genizah corpus instead':
        'לחפש במאגר הגניזה במקום',
})


# v9.4.0 desktop What's New bar and dialog (2026-09-28).
TRANSLATIONS.update({
    "New: improvements to personal list sync, and more":
        "חדש: שיפורים בסנכרון רשימות אישיות ועוד.",
    "List sync keeps everything: an entry in two lists, and two pages of one manuscript, each keep their own copy in your account, and a note that differs is never overwritten; both versions are kept.":
        "סנכרון הרשימות שומר על הכול: פריט שנמצא בשתי רשימות, ושני עמודים של אותו כתב יד, נשמרים כל אחד בנפרד בחשבונך, והערה שונה לעולם אינה נדרסת – שתי הגרסאות נשמרות.",
    "List sync runs in the background: every change uploads by itself, \"Sync lists now\" is on the Lists tab, and entries you remove here are removed from your account too. Entries removed on the website are shown to you and never removed silently.":
        "הסנכרון פועל ברקע: כל שינוי עולה לחשבון מעצמו, „סנכרן רשימות עכשיו\" נמצא בלשונית הרשימות, ופריטים שהסרת כאן מוסרים גם מחשבונך. פריטים שהוסרו באתר מוצגים לך לבחירה, ולעולם אינם מוסרים בשקט.",
    "Your work stays saved: lists, settings and language are saved safely and restored from a backup if a file is damaged; New keeps your Joins Lab work; excluded manuscripts stay hidden until New; only one copy of the program runs at a time.":
        "העבודה שלך נשמרת: הרשימות, ההגדרות והשפה נשמרות בבטחה ומשוחזרות מגיבוי אם קובץ נפגע; „חדש\" שומר את העבודה במעבדת צירופים; כתבי יד שהוחרגו נשארים מוסתרים עד „חדש\"; ורק עותק אחד של התוכנה פועל בכל פעם.",
})

# v9.5.0 desktop What's New bar and dialog, and the web What's New entry
# (2026-10-04).
TRANSLATIONS.update({
    "New: much faster search, and more comprehensive results, also in searches with many results":
        "חדש: חיפוש מהיר בהרבה, ותוצאות מקיפות יותר גם בחיפושים מרובי תוצאות",
    "Faster search: the first results appear while the search is still running, and Exact and Variants searches take a fraction of the time (Exact שלום: from 10 seconds to under 2).":
        "חיפוש מהיר יותר: התוצאות הראשונות מופיעות כבר בזמן החיפוש, וחיפושים מדויקים ובווריאנטים נמשכים זמן קצר בהרבה (שלום בחיפוש מדויק: מ־10 שניות לפחות מ־2).",
    "Whole words: Exact, Variants and Fuzzy match whole words (שלום, not בשלום), and Fuzzy finds near spellings: one letter different, two in words of five letters or more.":
        "מילים שלמות: מדויק, וריאנטים ומקורב מוצאים מילים שלמות (שלום, ולא בשלום), והחיפוש המקורב מוצא כתיב קרוב: הבדל של אות אחת, או שתיים במילים של חמש אותיות ומעלה.",
    "More comprehensive results, also in searches with many results: \"Search within\", \"Only results with all terms\" and Composition Search with filters work on the whole set, at any size, and a long list shows \"N+\".":
        "תוצאות מקיפות יותר, גם בחיפושים מרובי תוצאות: „חפש בתוך\", „רק תוצאות עם כל המונחים\" וחיפוש חיבורים עם מסננים פועלים על הקבוצה כולה, בכל גודל, ורשימה ארוכה מסומנת „N+\".",
    "New: faster search, more comprehensive results in searches with many results, and whole-word matching in Variants and Fuzzy":
        "חדש: חיפוש מהיר יותר, תוצאות מקיפות יותר בחיפושים מרובי תוצאות, והתאמה למילים שלמות בווריאנטים ובמקורב",
    "New: first results while the search runs, and further improvements to search quality":
        "חדש: תוצאות ראשונות כבר בזמן החיפוש, ושיפורים נוספים באיכות החיפוש",
})

# v9.6.1 desktop What's New bar and dialog, and the web What's New entry
# (2026-10-11).
TRANSLATIONS.update({
    "New: Extended and Maximum variant searches are much faster":
        "חדש: חיפוש בווריאנטים מורחבים ומרביים מהיר בהרבה",
    "Extended and Maximum, much faster: each word's thousands of spellings are now searched as one compact pattern, with the same results. A four-word Maximum search is ready in about 4 seconds instead of about 22, and each page is checked tens of times faster.":
        "וריאנטים מורחבים ומרביים – מהר בהרבה: אלפי הכתיבים של כל מילה נבדקים עכשיו כתבנית אחת קומפקטית, עם אותן תוצאות. חיפוש מרבי בן ארבע מילים מוכן בתוך כ־4 שניות במקום כ־22, וכל עמוד נבדק מהר פי עשרות מונים.",
    "Composition Search with Extended or Maximum variants is faster too.":
        "גם חיפוש חיבורים בווריאנטים מורחבים או מרביים מהיר יותר.",
    "Stop answers sooner during a slow search.":
        "„עצור\" מגיב מהר יותר בחיפוש איטי.",
})

# Composition Manuscript Viewer: result category, the frozen result-list filter strip,
# and the way back to the list.
TRANSLATIONS.update({
    "Main results group": "תוצאות ראשיות",
    "Appendix group": "נספח",
    "Filtered group": "מסוננים",
    "Excluded group": "מוחרגים",
    "All results group": "כל התוצאות",
    "Back to results": "חזרה לתוצאות",
    "Show the results list, where the filters can be changed": "הצגת רשימת התוצאות, שבה אפשר לשנות את הסינונים",
    "This result is hidden by the current filters": "תוצאה זו מוסתרת על ידי הסינונים הנוכחיים",
    "Filters from the results list: {}": "סינונים מרשימת התוצאות: {}",
    '{} contains "{}"': '{} מכיל "{}"',
    '{} does not contain "{}"': '{} אינו מכיל "{}"',
    "My Library only": "הספרייה שלי בלבד",
    "My Library hidden": "הספרייה שלי מוסתרת",
    "{} domains excluded": "{} תחומים הוחרגו",
})

# Composition flat view ("Sort by shelfmark only"): the per-row marker that replaces
# the Filtered/Excluded groups the flat list does not have.
TRANSLATIONS.update({
    "{} filtered": "{} מסוננות",
    "{} excluded": "{} מוחרגות",
    "Filtered result": "תוצאה מסוננת",
    "Filtered result: {}": "תוצאה מסוננת: {}",
    "Excluded from the results by you": "הוחרגה על ידך מן התוצאות",
})

# Desktop layout for low-resolution / high-zoom screens: overflow
# menus, the Manuscript Viewer's reading views and image controls.
TRANSLATIONS.update({
    "More": "עוד",
    "Sources": "מקורות",
    "Show the image": "הצגת התמונה",
    "Show the text": "הצגת הטקסט",
    "Image adjustments": "כוונון תמונה",
    "{} matching pages": "{} עמודים תואמים",
    "All sections": "כל הלשוניות",
    # The menu layouts (desktop/widgets/side_nav.py): ☰, the
    # Settings choice between them, and the account menu.
    "Menu": "תפריט",
    "Collapse menu": "כיווץ התפריט",
    "Expand menu": "הרחבת התפריט",
    "Menu:": "תפריט:",
    "Tabs at the top": "לשוניות למעלה",
    "Side menu": "תפריט צד",
    "Move the menu to the side": "העברת התפריט לצד",
    "Move the menu to tabs": "העברת התפריט לתצורת לשוניות",
    "Account": "חשבון",
    # The Go to box (Ctrl+G).
    "Go to": "מעבר אל",
    "Go to...": "מעבר אל...",
    "A shelfmark or system number opens the manuscript. "
    "Hebrew or Arabic words are searched.":
        "מספר מדף או מספר מערכת פותחים את כתב היד. "
        "מילים בעברית או בערבית נשלחות לחיפוש.",
    "For example T-S 12.123": "למשל T-S 12.123",
    "Recent shelfmarks": "מספרי מדף אחרונים",
    # The keyboard shortcuts card (Ctrl+/; desktop/shortcuts_dialog.py).
    "In a text box, such as Find, Ctrl with the arrows moves the cursor word by word, as usual.":
        "בתיבת טקסט, כמו מצא, Ctrl עם החצים מזיז את הסמן מילה אחר מילה, כרגיל.",
    "Put the cursor in the results list of the section in front":
        "העברת הסמן לרשימת התוצאות של הלשונית הפתוחה",
    "Put the cursor in the search box of the section in front":
        "העברת הסמן לתיבת החיפוש של הלשונית הפתוחה",
    "In the search box: the search history (Enter runs a search, Delete removes it)":
        "בתיבת החיפוש: היסטוריית החיפושים (Enter מריץ חיפוש, Delete מוחק אותו)",
    "Go to: open a manuscript by its shelfmark or system number":
        "מעבר אל: פתיחת כתב יד לפי מספר מדף או מספר מערכת",
    "Larger, smaller or normal text": "טקסט גדול יותר, קטן יותר או בגודל הרגיל",
    "Help, at the section in front": "עזרה, בפרק של הלשונית הפתוחה",
    "This list": "הרשימה הזו",
    # Its sections, and the keys of the result lists, Browse and the Manuscript
    # Viewer.
    "In the whole window": "בכל החלון",
    "In a list of results": "ברשימת תוצאות",
    "Tick or untick the result (Search)": "סימון התוצאה או ביטול הסימון (חפש)",
    "Tick every result, or untick them all (Search)": "סימון כל התוצאות, או ביטול כל הסימונים (חפש)",
    "Open it in Browse by Shelfmark": "פתיחה בעיון לפי מספר מדף",
    "In the source text: run the search": "בטקסט המקור: הרצת החיפוש",
    "Next / previous image": "התמונה הבאה / הקודמת",
    "Next / previous manuscript": "כתב היד הבא / הקודם",
    "Next / previous result": "התוצאה הבאה / הקודמת",
    "Find in the text": "חיפוש בטקסט",
    "Close the window": "סגירת החלון",
    "Next result": "התוצאה הבאה",
    "Previous result": "התוצאה הקודמת",
    # Find in text: the arrows through the matches.
    "Next match": "ההתאמה הבאה",
    "Previous match": "ההתאמה הקודמת",
    "In the Find box: the next / previous match": "בתיבת החיפוש בטקסט: ההתאמה הבאה / הקודמת",
    # Saved searches: the star in the search history menus.
    "Saved searches": "חיפושים שמורים",
    "Clear history (saved searches stay)": "ניקוי ההיסטוריה (החיפושים השמורים נשארים)",
    "Remove from saved searches": "הסרה מהחיפושים השמורים",
    "Save this search: it stays at the top of this list and is never dropped from it":
        "שמירת החיפוש: הוא יישאר בראש הרשימה ולא יימחק ממנה",
    "Clear the search history? Your saved searches stay.":
        "לנקות את היסטוריית החיפוש? החיפושים השמורים יישארו.",
    "How many recent searches each history list keeps. Saved (starred) searches are not counted.":
        "כמה חיפושים אחרונים שומרת כל רשימת היסטוריה. חיפושים שמורים (בכוכב) אינם נספרים.",
    # Text size: the program's, and the result lists' by larger steps (Settings, Ctrl+= / Ctrl+- / Ctrl+0).
    "Text size:": "גודל הטקסט:",
    "Normal": "רגיל",
    "Larger": "גדול יותר",
    "Largest": "הגדול ביותר",
    "Columns": "עמודות",
    "Show all columns": "הצגת כל העמודות",
    "Fit columns to window": "התאמת העמודות לחלון",
    "Open on the website": "פתיחה באתר",
    "Copy link": "העתקת קישור",
    "Link copied": "הקישור הועתק",
    "Open this page on genizahsearch.com": "פתיחת עמוד זה באתר genizahsearch.com",
    "Copy a link to this page on genizahsearch.com": "העתקת קישור לעמוד זה באתר genizahsearch.com",
    "This page is not on genizahsearch.com.": "עמוד זה אינו נמצא באתר genizahsearch.com.",
    "Smaller text": "הקטנת הטקסט",
    "Larger text": "הגדלת הטקסט",
    "Smaller transcription": "הקטנת התעתיק",
    "Larger transcription": "הגדלת התעתיק",
})

# Composition Search tooltips in plain words.
TRANSLATIONS.update({
    "How many kinds of letter swap to try, the most common first. Higher finds "
    "more spellings, more slowly and with more noise. The slider in the Search "
    "tab moves with it.":
        "כמה סוגים של חילופי אותיות לנסות, הנפוצים קודם. ערך גבוה מוצא יותר צורות "
        "כתיב, לאט יותר ועם יותר רעש. סרגל הבחירה בלשונית החיפוש זז יחד איתו.",
    "When more than this many results share one catalog title (many copies of "
    "one prayer book, for example), they are gathered under that title in the "
    "Appendix, so they do not crowd the main results.":
        "כאשר ליותר תוצאות ממספר זה יש אותה כותרת בקטלוג (למשל עותקים רבים של "
        "סידור אחד), הן מקובצות תחת הכותרת הזאת בנספח, כדי שלא יציפו את התוצאות הראשיות.",
    "Show every result in one list, without the Main Results, Appendix and "
    "Filtered groups. Filtered and excluded results are marked in the list "
    "instead.":
        "הצגת כל התוצאות ברשימה אחת, בלי הקבוצות תוצאות ראשיות, נספח ומסוננים. "
        "תוצאות מסוננות ומוחרגות מסומנות ברשימה עצמה.",
    "Search the corpus for parallels to the text in the box.":
        "חיפוש מקבילות לטקסט שבתיבה.",
    "Which texts to search:": "באילו טקסטים לחפש:",
    "Genizah: the Genizah transcriptions.": "בגניזה: התעתיקים של הגניזה.",
    "My Library: your own documents.": "בספרייה שלי: המסמכים שלך.",
    "Genizah and My Library: both, in one list.": "בגניזה ובספרייה שלי: בשניהם, ברשימה אחת.",
    "Put the text of a file in the box, instead of pasting it.":
        "הכנסת הטקסט של קובץ לתיבה, במקום להדביק אותו.",
    "Shelfmarks you already know: they are kept out of the results and listed under Excluded.": "מספרי מדף שכבר ידועים לך: הם מוצאים מהתוצאות ומופיעים תחת מוחרגים.",
    "Keep other texts out of your results: texts your composition quotes, works "
    "that quote it, or a text that must appear. Hover over an item for an example.":
        "הרחקת טקסטים אחרים מהתוצאות: טקסטים שהחיבור שלך מצטט, חיבורים שמצטטים אותו, "
        "או טקסט שחייב להופיע. העבירו את העכבר מעל פריט כדי לראות דוגמה.",
    "Search, then search again with the full text of the pages found "
    "added to yours, to reach copies your text alone does not find. "
    "Tick results first to use only those.":
        "חיפוש, ואחריו חיפוש נוסף שבו הטקסט המלא של העמודים שנמצאו מתווסף לטקסט שלך, "
        "כדי להגיע לעותקים שהטקסט שלך לבדו אינו מוצא. סמנו תוצאות קודם כדי להשתמש רק בהן.",
    "Search again with the full text of the ticked results added to "
    "yours.":
        "חיפוש נוסף שבו הטקסט המלא של התוצאות המסומנות מתווסף לטקסט שלך.",
    "Search again with the best results as more witnesses, merged into "
    "one list.":
        "חיפוש נוסף שבו התוצאות הטובות ביותר משמשות עדים נוספים, ממוזגות לרשימה אחת.",
})

# Startup tips (desktop/startup_tips.py). **bold**
# marks a name on screen, as Hebrew has no capitals to mark one.
TRANSLATIONS.update({
    "Show me": "הראו לי",
    "Previous tip": "הטיפ הקודם",
    "Next tip": "הטיפ הבא",
    "Don't show tips": "לא להציג טיפים",
    "Build the index": "בניית האינדקס",
    "Tips are off. You can turn them on again in Settings.":
        "הטיפים כבויים. אפשר להפעיל אותם שוב בהגדרות.",
    "Show a tip when the program starts": "הצגת טיפ בפתיחת התוכנה",
    "Show all tips again": "הצגת כל הטיפים מחדש",
    "The tips are reset and all of them are shown again.": "תצוגת הטיפים תתאפס וכל הטיפים יוצגו מחדש",
    "Ctrl+G opens any manuscript from anywhere: type a shelfmark or system number, or pick one of the last ten you opened.":
        "Ctrl+G פותח כל כתב יד מכל מקום: הקלידו מספר מדף או מספר מערכת, או בחרו אחד מעשרת כתבי היד האחרונים שפתחתם.",
    "The arrow at the end of the query box reruns a recent search; ☆ keeps it at the top of the list for good.":
        "החץ בקצה תיבת החיפוש מריץ שוב אחד מהחיפושים האחרונים; ☆ מצמיד אותו לראש הרשימה לצמיתות.",
    "**Letter-level search** finds parallels much faster than chunk search, with fewer unrelated results. Its index is built once, from **Settings**.":
        "**חיפוש ברמת האות** מוצא מקבילות מהר בהרבה מחיפוש מקטעים, ועם פחות תוצאות לא רלוונטיות. את האינדקס שלו בונים פעם אחת, בחלון **הגדרות**.",
    "Have several textual witnesses of the work you are looking for? Add each one in the **Witnesses** window: each copy is searched separately and the results are merged, which finds more than any single copy.":
        "יש לכם כמה עדי נוסח של החיבור שאתם מחפשים? הוסיפו כל אחד מהם בחלון **עדים**: החיפוש נעשה בכל עותק בנפרד והתוצאות ממוזגות, וכך מוצאים יותר מאשר בכל עותק לבדו.",
    "In **Advanced** search, * stands for any letters inside a word: כהנ* גדו* finds both כהן גדול and כהנים גדולים.":
        "בחיפוש **מתקדם**, הסימן * מייצג אותיות כלשהן בתוך מילה: כהנ* גדו* מוצא גם כהן גדול וגם כהנים גדולים.",
    # The website's Catalog item's tooltip (web/components/mode_list.py).
    "Search the catalogue information": "חיפוש במידע קטלוגי",
    # The catalogue search and Title's Fuzzy search.
    "**Catalog** mode searches what the catalogues say about each manuscript: the FJMS catalogue, PGP's descriptions and the library titles, in Hebrew and English. Type % and a space to switch to it.":
        "סוג החיפוש **קטלוג** מחפש במה שכתוב על כל כתב יד בקטלוגים: קטלוג FJMS, התיאורים של PGP וכותרות הספריות, בעברית ובאנגלית. הקלידו % ורווח כדי לעבור אליו.",
    "Opened a manuscript from a **Catalog** search? **Info** opens at the catalogue record your words were found in, with the words marked.":
        "פתחתם כתב יד מתוצאות חיפוש **קטלוג**? **מידע** נפתח ברשומת הקטלוג שבה נמצאו המילים, והן מסומנות בה.",
    "In **Title** search, **Fuzzy search** finds each word anywhere in the title, in any order, and in plene or defective spelling.":
        "בחיפוש **כותרת**, **חיפוש מקורב** מוצא כל מילה בכל מקום בכותרת, בכל סדר, ובכתיב מלא או חסר.",
    "Type a sign followed by a space to pick the search mode: ? שלום for **Variants**, ~ for **Fuzzy** (in Variants), $ for titles, % for the catalogues, # for shelfmarks, and & for **Advanced** search.":
        "הקלידו סימן ואחריו רווח כדי לבחור את סוג החיפוש: ? שלום לחיפוש **וריאנטים**, ~ לחיפוש **מקורב** (במצב וריאנטים), $ לכותרות, % לקטלוגים, # למספרי מדף, ו-& לחיפוש **מתקדם**.",
    "#שלום# finds the word with every prefix and suffix (600 forms), and %שלום finds it with and without ו and י.":
        "#שלום# מוצא את המילה עם כל התחיליות והסיומות (600 צורות), ו-%שלום מוצא אותה בכתיב מלא ובכתיב חסר (עם ו' ו-י' ובלעדיהן).",
    "Not sure of the **Advanced** search syntax? **Tabular Search** builds the query from boxes, with a live preview.":
        "לא בטוחים בתחביר של **החיפוש המתקדם**? הכפתור **חיפוש טבלאי** בונה את השאילתה בעזרת תיבות, עם תצוגה מקדימה בזמן אמת.",
    "The position list beside the query box (**Anywhere**, **Start of text**, **End of text**, **Line starts**, **Line ends**) limits the search to the start or end of a text or of a line, which helps when hunting joins.":
        "רשימת המיקום שליד תיבת החיפוש (**בכל מקום**, **תחילת טקסט**, **סוף טקסט**, **תחילת שורה**, **סוף שורה**) מגבילה את החיפוש לתחילת טקסט או שורה, או לסופם – שימושי באיתור צירופים.",
    "**Focus Search** narrows a search before it runs: by subject, author, work, date, or printed versus handwritten.":
        "הכפתור **מקד חיפוש** מצמצם את החיפוש מראש: לפי תחום, מחבר, חיבור, תאריך, ודפוס או כתב יד.",
    "After a search, **Search within the results** searches again only in the shelfmarks it found.": "אחרי חיפוש, הכפתור **חפש בתוך התוצאות** מחפש שוב רק במספרי המדף שנמצאו.",
    "Click the filter mark in a column heading to filter the results by text; tick **Exclude matches** to hide the matching results instead.":
        "לחצו על סמן הסינון בראש העמודה כדי לסנן את התוצאות לפי טקסט; סמנו **סנן התאמות** כדי להסתיר דווקא את התוצאות התואמות.",
    "Right-click a result to hide that manuscript, copy its shelfmark, or send a correction or a comment.":
        "לחצו לחיצה ימנית על תוצאה כדי להסתיר את כתב היד, להעתיק את מספר המדף שלו, או לשלוח תיקון או תגובה.",
    "Tick results and press **Search with these too**: the pages that matched become more witnesses for the next round.":
        "סמנו תוצאות ולחצו על **חפש גם עם אלו**: העמודים התואמים יהפכו לעדים נוספים בסבב הבא.",
    "If your text contains verses or other quoted sources, you can filter them out with **Filter texts** > **Quoted texts**.":
        "אם הטקסט שלכם מכיל פסוקים או מקורות מצוטטים אחרים, תוכלו לסנן אותם בעזרת **סנן טקסטים** > **מקורות מצוטטים**.",
    "**Filter texts** > **Quoting texts** > **Load from Sefaria**: choose the passage of a work that quotes yours (the Rif on Berakhot, say), and that work's pages move out of the results.":
        "**סנן טקסטים** > **חיבורים מצטטים** > **טען מספריא**: בחרו את הקטע בחיבור שמצטט את הטקסט שלכם (למשל הרי\"ף לברכות), ועמודי החיבור הזה יוצאו מהתוצאות.",
    "**Filter texts** > **Add condition** shows only pages where another known text also appears: on the same image, on an adjacent one, or anywhere in the manuscript.":
        "**סנן טקסטים** > **הוסף תנאי** מציג רק עמודים שבהם מופיע גם טקסט ידוע נוסף: באותה תמונה, בתמונה סמוכה או בכל מקום בכתב היד.",
    "Already know some witnesses? List them in **Exclude Shelfmarks**: they move to the **Excluded** group and the new finds stand out.": "כבר מכירים חלק מהעדים? רשמו אותם בחלון **החרג מספרי מדף**: הם יעברו לקבוצת **מוחרגים**, והממצאים החדשים יבלטו.",
    "Shelfmarks needn't be exact: TS NS 13 15 finds T-S NS 13.15.":
        "אין צורך להקליד מספר מדף מדויק: TS NS 13 15 מוצא את T-S NS 13.15.",
    "**Find** on the Browse tab marks a word as you type it; **All pages** puts every page of the manuscript in one scroll.":
        "השדה **מצא** בלשונית **עיון לפי מספר מדף** מדגיש מילה תוך כדי הקלדה; הכפתור **כל העמודים** מציג את כל עמודי כתב היד בגלילה רציפה אחת.",
    "The **Reading Desk** shows several manuscripts side by side with their images: **Reading Desk** on the Browse tab opens it with the one on screen, and there you add others by shelfmark, from those you viewed recently, from the shelf or from a list.":
        "**שולחן עיון** מציג כמה כתבי יד זה לצד זה, עם התמונות שלהם: הכפתור **שולחן עיון** בלשונית **עיון לפי מספר מדף** פותח אותו עם כתב היד שעל המסך, ושם מוסיפים עוד כתבי יד: לפי מספר מדף, מאלה שנצפו לאחרונה, מהמדף או מרשימה.",
    "**Cite this page** copies a ready citation for the manuscript on screen.":
        "הכפתור **צטט דף זה** מעתיק הפניה ביבליוגרפית מוכנה לכתב היד המוצג.",
    "**Open on the website** and **Copy link** lead to the same page on genizahsearch.com, handy for sharing with others.":
        "הכפתורים **פתיחה באתר** ו-**העתקת קישור** מקשרים לאותו עמוד באתר genizahsearch.com, שימושי לשיתוף עם אחרים.",
    "Click a PGP tag on the Browse tab (a letter, a contract) to list every manuscript with that topic, or choose **PGP Tags** as the search mode.":
        "לחצו על תגית PGP בלשונית **עיון לפי מספר מדף** (למשל מכתב או חוזה) כדי להציג את כל כתבי היד בנושא הזה, או בחרו בסוג החיפוש **תגיות PGP**.",
    "**Browse by Identification** lists manuscripts by subject, author, work and date; **Search in these** then searches only them.":
        "הלשונית **עיון לפי זיהוי** מציגה כתבי יד לפי תחום, מחבר, חיבור ותאריך; אחר כך הכפתור **חיפוש באלה** מחפש רק בהם.",
    "The ☆ on each search result adds it to a personal list; signed in, your lists sync with genizahsearch.com.":
        "הכוכב ☆ שליד כל תוצאת חיפוש מוסיף אותה לרשימה אישית; כשאתם מחוברים לחשבון, הרשימות שלכם מסתנכרנות עם genizahsearch.com.",
    "Group your lists into projects, give items tags and notes, and save a list to Excel or Word with **Export List**.":
        "קבצו את הרשימות לפרויקטים, הוסיפו לפריטים תגיות והערות, ושמרו רשימה כקובץ Excel או Word בעזרת **ייצוא רשימה**.",
    "📋 **Copy Info** on a list item copies its details (short, detailed or with a link), ready to paste into an article.":
        "הכפתור 📋 **העתק מידע** שבפריט ברשימה מעתיק את פרטיו (בקצרה, בפירוט או עם קישור), מוכנים להדבקה במאמר.",
    "The **Joins Lab** helps you find the missing piece of a fragment, in three ways: **Visual similarity**, **Fill in the missing words** and **Search the texts**.":
        "**מעבדת צירופים** עוזרת לכם למצוא את החלק החסר של קטע, בשלוש דרכים: **דמיון חזותי**, **השלמת המילים החסרות** ו**חיפוש בטקסטים**.",
    "In the **Joins Lab**, **Visual similarity** suggests fragments that a computer algorithm finds similar to yours. It covers only about half of the Genizah, so its suggestions add matches but never rule one out.":
        "בחלון **מעבדת צירופים**, הכפתור **דמיון חזותי** מציע קטעים דומים לקטע שלכם לפי אלגוריתם הדמיון החזותי. זהו אלגוריתם ממוחשב שחל על כחצי מהגניזה בלבד, כך שהצעותיו מוסיפות אך לא פוסלות התאמות.",
    "Want to join fragments to each other physically? 🧩 **Puzzle** on the Browse tab puts the fragment on a canvas: remove the background, rotate and fit the pieces together, then export the result as one image.":
        "רוצים לצרף קטעים פיזית אחד לשני? הכפתור 🧩 **פאזל** בלשונית **עיון לפי מספר מדף** מניח את הקטע על משטח עבודה: הסירו את הרקע, סובבו והתאימו את החלקים זה לזה, ואז ייצאו את התוצאה כתמונה אחת.",
    "In the **Community** tab, **Ask a question** or **Share a finding** about a manuscript, and other researchers can reply.":
        "בלשונית **קהילה**, לחצו על **שאלה לקהילה** או על **שיתוף תגלית** כדי לכתוב על כתב יד, וחוקרים אחרים יוכלו להגיב.",
    "F1 opens Help at the section you are in; the orange **?** buttons do the same.":
        "F1 פותח את העזרה בפרק של הלשונית שבה אתם נמצאים; גם הכפתורים הכתומים **?** עושים זאת.",
    "Ctrl+1 to Ctrl+7 jump between the sections, and Ctrl+F puts the cursor in the section's own search box.":
        "הקישו Ctrl+1 עד Ctrl+7 כדי לעבור בין הלשוניות, ו-Ctrl+F כדי להעביר את הסמן לתיבת החיפוש של הלשונית.",
    "Ctrl+= and Ctrl+- make the program's text larger or smaller, and Ctrl+0 returns to normal; the **A−** and **A+** beside **Find** size the transcription.":
        "Ctrl+= ו-Ctrl+- מגדילים ומקטינים את הטקסט בתוכנה, ו-Ctrl+0 מחזיר לגודל הרגיל; **A−** ו-**A+** שליד **מצא** משנים את גודל התעתיק.",
    "Prefer a menu down the side of the window? ☰ > **Move the menu to the side**.":
        "מעדיפים תפריט לאורך צד החלון? ☰ > **העברת התפריט לצד**.",
    "In the search results, Space ticks a result, Enter opens it, and Ctrl+Enter or Ctrl+B opens it in **Browse by Shelfmark**.":
        "ברשימת תוצאות החיפוש, מקש הרווח מסמן תוצאה, Enter פותח אותה, ו-Ctrl+Enter או Ctrl+B פותחים אותה ב**עיון לפי מספר מדף**.",
    "The **XLSX** button exports a research workbook: the results, the manuscripts, a bibliography and credits, with a link to each image. Tick rows first to export only those.":
        "הכפתור **XLSX** מייצא חוברת עבודה למחקר: התוצאות, כתבי היד, ביבליוגרפיה וקרדיטים, עם קישור לכל תמונה. סמנו שורות מראש כדי לייצא רק אותן.",
    "Is a search taking a long time? ⏸ pauses it and ▶ resumes it from the same point; **Stop** keeps everything found so far.":
        "החיפוש נמשך זמן רב? ⏸ משהה אותו ו-▶ ממשיך אותו מאותה נקודה; הכפתור **עצור** שומר את כל מה שנמצא עד כה.",
    "You can add your own variant pairs, such as מ=נו, on the **Search** tab of Settings (⚙).":
        "תוכלו להוסיף זוגות וריאנטים משלכם, למשל מ=נו, בלשונית **חיפוש** בהגדרות (⚙).",
    "The automatic transcription sometimes splits or joins words. To get past this, choose **Advanced** search and tick **Flex Spacing**.":
        "התעתיק האוטומטי מפצל ומאחד לפעמים מילים. כדי להתגבר על כך, בחרו בחיפוש **מתקדם** וסמנו **ריווח גמיש**.",
    "Searching Judeo-Arabic? In **Advanced** search, tick **Judeo-Arabic** to add the article אל- to every word.":
        "מחפשים בערבית-יהודית? בחיפוש **מתקדם**, סמנו **ערבית-יהודית** כדי להוסיף לכל מילה את תווית היידוע אל-.",
    "In **Advanced** search, (שלום/שלומות) finds either word, and שלום [3] עולם allows up to three words between the two.":
        "בחיפוש **מתקדם**, (שלום/שלומות) מוצא כל אחת משתי המילים, והחיפוש שלום [3] עולם מתיר עד שלוש מילים ביניהן.",
    "Not sure which word comes first? In **Advanced** search, tick **Bidirectional** to find the words in either order.":
        "לא בטוחים איזו מילה באה קודם? בחיפוש **מתקדם**, סמנו **דו-כיווני** כדי למצוא את המילים בכל סדר.",
    "If you are looking for a work in several paragraphs, such as the Amidah or a piyyut, try **Cross-paragraph only**: the program looks only for phrases that link the paragraphs, which filters out quotations of a single paragraph.":
        "אם אתם מחפשים חיבור בן כמה פסקאות, כמו תפילת שמונה עשרה או פיוט, נסו את האפשרות **חוצה-פסקאות בלבד**: התוכנה תחפש רק ביטויים שמחברים בין הפסקאות וכך תסנן ציטוטים של פסקה בפני עצמה.",
    "Many textual witnesses in one file? In the **Witnesses** window, tick **Split each file on blank lines** and press **Load from files** to add them all at once.":
        "יש לכם עדי נוסח רבים בקובץ אחד? בחלון **עדים**, סמנו **פצל כל קובץ לפי שורות ריקות** ולחצו על **טען מקבצים** כדי להוסיף את כולם בבת אחת.",
    "**Ktiv**, on the Browse tab, opens the manuscript in the National Library of Israel's catalogue.":
        "הכפתור **כתיב** בלשונית **עיון לפי מספר מדף** פותח את כתב היד בקטלוג של הספרייה הלאומית.",
    "Can't find a manuscript you saw yesterday? **Personal Lists** keeps a **Recently Viewed** list with the last 50 you opened.":
        "לא מוצאים כתב יד שראיתם אתמול? בלשונית **רשימות אישיות** שמורה הרשימה **נצפו לאחרונה**, ובה 50 כתבי היד האחרונים שפתחתם.",
    "You can edit the transcription or post comments with the matching buttons on the Browse tab or in the results viewer.":
        "תוכלו לערוך את התעתיק או לפרסם הערות, בכפתורים המתאימים בלשונית העיון או בחלונית תצוגת התוצאות.",
    "In the **Joins Lab**, **Compare** shows a result beside your fragment, and the arrow keys go to the next one. **Rotation** turns either image by any angle, to set the lines of the two against each other.":
        "בחלון **מעבדת צירופים**, **השוואה** מציגה תוצאה לצד הקטע שלכם, ומקשי החיצים עוברים לתוצאה הבאה. **סיבוב** מסובב כל תמונה בכל זווית, כדי ליישר את השורות של שני הקטעים זו מול זו.",
    "Can you guess what the missing piece says on both of its sides? In the **Joins Lab**, tick **The other side of the leaf too** and describe both.":
        "אפשר לנחש מה כתוב בשני צדי החלק החסר? בחלון **מעבדת צירופים**, סמנו **גם בצד השני של הדף** ותארו את שניהם.",
    "The improved transcriptions, MiDRASH-Dicta, are searched too. **Matched in / What's new**, beside the count of results, can show only what was found in them and not in the earlier version, which is useful for running past searches again.":
        "החיפוש עובר גם על התעתיקים המשופרים, MiDRASH-Dicta. בלחיצה על **מקורות ההתאמה / מה חדש**, ליד מספר התוצאות, ניתן להציג רק את מה שנמצא בהם ולא בגרסה הקודמת. שימושי להרצה מחדש של חיפושים שנעשו בעבר.",
    "Point at a word of the text to see its place on the image, or at the image to find the word in the text. In the menu of **Words on image** you can also have the word enlarged, where it stands or in a corner. On some images so far.":
        "הצביעו על מילה בטקסט כדי לראות את מקומה בתמונה, או על התמונה כדי למצוא את המילה בטקסט. בתפריט של **מילים בתמונה** אפשר לבחור שהמילה גם תוגדל, במקומה או בפינת התמונה. קיים בחלק מהתמונות, ונוסף בהדרגה.",
    "The ruler among the image's tools, **Measure**, shows sizes in centimetres: drag between two points, or press a line of writing for its length, the height of its letters and the distance to the next line. On some images so far.":
        "הסרגל שבין כלי התמונה, **מדידה**, מראה גדלים בסנטימטרים: גררו בין שתי נקודות, או לחצו על שורת כתב כדי לראות את אורכה, את גובה האותיות ואת המרחק לשורה הבאה. קיים בחלק מהתמונות.",
    "What stood in the hole? **What fits in a gap**, among the image's tools, says about how many letters are missing, and whether the words you type would fit there in this scribe's hand. You can also lay copies of words from the page over the hole.":
        "מה היה כתוב בקרע או בקטע לא קריא? **מה נכנס בפער**, בין כלי התמונה, מראה כמה אותיות חסרות בערך, ואם המילים שתקלידו היו נכנסות שם בכתיבתו של הסופר הזה. אפשר גם להניח על הקרע או על הקטע הלא קריא עותקים של מילים מהעמוד.",
    "Can you guess what stood at the tear? In the **Joins Lab**, **Fill in the missing words** finds pages that have your words at that place. Two words beside each of three or four lines work best.":
        "אפשר לנחש מה היה כתוב במקום הקרע? בחלון **מעבדת צירופים**, **השלמת המילים החסרות** מוצאת עמודים שהמילים שלכם נמצאות בהם באותו מקום. מומלץ לכתוב שתי מילים ליד כל אחת משלוש או ארבע שורות.",
    "Do two pieces fit together? In the **Joins Lab**, press **Compare**: **Same scale** shows both at their true sizes, and **Extend the lines** draws the lines of writing of each on into the other, to see which of them meet.":
        "האם שני קטעים מתאימים זה לזה? בחלון **מעבדת צירופים** לחצו על **השוואה**: **אותו קנה מידה** מציג את שניהם בגודלם האמיתי, ו**הארכת השורות** ממשיכה את שורות הכתב של כל אחד אל תוך השני, כדי לראות אילו מהן נפגשות.",
    "Pieces of one manuscript usually have the same line spacing. Each result in the **Joins Lab** says whether its line spacing is like your fragment's, and **Hide a different line spacing**, above the results, leaves out those that differ.":
        "בחלקים של כתב יד אחד המרווח בין השורות הוא בדרך כלל זהה. ליד כל תוצאה בחלון **מעבדת צירופים** כתוב אם המרווח בה דומה למרווח שבקטע שלכם, ו**הסתרת מרווח שורות שונה**, מעל התוצאות, מסתירה את התוצאות שהמרווח בהן שונה.",
    "In the **Fragment Puzzle**, measured fragments come in at their true sizes. While **Same scale** is on, resizing one fragment resizes them all; **Extend the lines** shows which lines of writing meet.":
        "ב**פאזל קטעים**, קטעים שנמדדו נכנסים בגודלם האמיתי. כש**אותו קנה מידה** פועל, שינוי הגודל של קטע אחד משנה את כולם; **הארכת השורות** מראה אילו שורות כתב נפגשות.",
    "**Browse by Identification** can show its list as **Images** or as a **Table** too. Select several manuscripts to open them together, add them to a list or to the Puzzle, or export them.":
        "**עיון לפי זיהוי** יכול להציג את הרשימה גם כ**תמונות** או כ**טבלה**. סמנו כמה כתבי יד כדי לפתוח אותם יחד, להוסיף אותם לרשימה או לפאזל, או לייצא אותם.",
    "**Print**, on the Browse tab, prints the page's image and text together, either of them alone, or the text of the whole manuscript, with how to cite it. A preview opens first.":
        "הכפתור **הדפסה** בלשונית **עיון לפי מספר מדף** מדפיס את תמונת העמוד ואת הטקסט שלו יחד, אחד מהם לבדו, או את הטקסט של כתב היד כולו, עם אופן הציטוט. קודם נפתחת תצוגה מקדימה.",
    "📖 on a search result opens the whole manuscript on the Browse tab; a double-click opens the viewer at that page.":
        "הכפתור 📖 שבשורת התוצאה פותח את כל כתב היד בלשונית **עיון לפי מספר מדף**; לחיצה כפולה על התוצאה פותחת את חלון הצפייה באותו עמוד.",
})

# The word gap limit: at most 10 in Exact, Variants and Fuzzy;
# Advanced (Regex too) has none. The Search press, and a saved step that is not run again.
TRANSLATIONS.update({
    "In Exact, Variants and Fuzzy searches the word gap is at most {limit}; "
    "this search asks for {gap}.\n\nLower the gap, or search in Advanced "
    "mode, which has no limit.":
        "בחיפוש מדויק, וריאנטים ומקורב המרווח בין המילים הוא לכל היותר {limit}; "
        "בחיפוש הזה הוא {gap}.\n\nהקטינו את המרווח, או חפשו במצב מתקדם, "
        "שאין בו הגבלה.",
    "The saved search \"{query}\" uses a word gap of {gap}. In Exact, Variants "
    "and Fuzzy searches the gap is at most {limit}, so this step was not run "
    "again. Its gap was not changed.":
        "החיפוש השמור \"{query}\" משתמש במרווח של {gap} מילים. בחיפוש מדויק, "
        "וריאנטים ומקורב המרווח הוא לכל היותר {limit}, ולכן השלב הזה לא הורץ שוב. "
        "המרווח שלו לא שונה.",
    # v9.6.2 What's New (desktop bar and dialog).
    "New: Extended and Maximum searches run many times faster":
        "חדש: חיפושי וריאנטים מורחב ומרבי רצים מהר פי כמה",
    "Extended and Maximum searches are many times faster: for the patterns the app builds itself, each page is now checked with Python's own fast matcher, with the same results. Stop answers at once.":
        "חיפושי וריאנטים מורחב ומרבי מהירים פי כמה: בתבניות שהתוכנה בונה בעצמה, כל עמוד נבדק עכשיו במנוע המהיר של פייתון, עם אותן תוצאות. עצירה נענית מיד.",
    "The word gap (words allowed between the search words) is at most 10 in Exact, Variants and Fuzzy searches; Responsa-style and Regex searches have no limit.":
        "המרווח בין המילים (כמה מילים מותרות בין מילות החיפוש) הוא לכל היותר 10 בחיפוש מדויק, וריאנטים ומקורב; בחיפוש בסגנון פרויקט השו\"ת ובביטוי רגולרי אין מגבלה.",
    # re's own repeat ceiling, in every mode.
    "The word gap {gap} is too large; the most a search can take is {limit}.":
        "המרווח {gap} גדול מדי; המרב שחיפוש יכול לקבל הוא {limit}.",
    "The saved search \"{query}\" uses a word gap of {gap}, which is too "
    "large (the most is {limit}), so this step was not run again. Its gap "
    "was not changed.":
        "החיפוש השמור \"{query}\" משתמש במרווח של {gap} מילים, שהוא גדול מדי "
        "(המרב הוא {limit}), ולכן השלב הזה לא הורץ שוב. המרווח שלו לא שונה.",
})

# Composition Search conditions.
TRANSLATIONS.update({
    "Conditions": "תנאים",
    "Conditions work only with letter-level search. Switch the method to "
    "letter-level, or remove the conditions.":
        "תנאים פועלים רק בחיפוש ברמת האות. החלף את שיטת החיפוש לחיפוש ברמת "
        "האות, או הסר את התנאים.",
    "At most {} conditions.": "לכל היותר {} תנאים.",
    "Condition {}: at most {} versions.": "תנאי {}: לכל היותר {} נוסחים.",
    "This would run {} searches; the limit is {}. Remove a witness, a "
    "condition or a version.":
        'החיפוש יריץ {} חיפושים, והמגבלה היא {}. הסר אחד מהעדים, תנאי או נוסח.',
    "Condition {}, version {}: {} letters is too short for letter-level "
    "search.":
        "תנאי {}, נוסח {}: {} אותיות הן מעט מדי לחיפוש ברמת האות.",
    "Condition {}, version {}: {} letters is too long (the limit is {}).":
        "תנאי {}, נוסח {}: {} אותיות הן יותר מדי (המגבלה היא {}).",
    "Condition {} has no text.": "בתנאי {} אין טקסט.",
    "Condition {} is not valid.": "תנאי {} אינו תקין.",
    "Searching the main text ({}/{})": "מחפש את הטקסט הראשי ({}/{})",
    "Searching condition {} ({}/{})": "מחפש את תנאי {} ({}/{})",
    "Stopping. Results found so far are kept; conditions not yet searched "
    "are marked as not fully checked.":
        "עוצר. התוצאות שנמצאו עד כה נשמרות; תנאים שעדיין לא נבדקו יסומנו "
        "כ\"לא נבדקו עד הסוף\".",
})

# Composition Search conditions (strip, dialog, result groups).
TRANSLATIONS.update({
    'More conditions': 'תנאים נוספים',
    '+ Add condition': '+ הוסף תנאי',
    'Search condition': 'תנאי חיפוש',
    'Must appear': 'חייב להופיע',
    'Must not appear': 'אסור שיופיע',
    'On the same image': 'באותה תמונה',
    'On an adjacent image': 'בתמונה סמוכה',
    'Anywhere in the manuscript': 'באותו כתב יד',
    '({} versions)': '({} נוסחים)',
    'Name (optional), e.g. Halakhot Gedolot': 'שם (לא חובה), למשל הלכות גדולות',
    'Paste the text. To give several versions, separate them with a blank line; any one of them counts.': 'הדבק את הטקסט. כדי לתת כמה נוסחים, הפרד ביניהם בשורה ריקה; די שאחד מהם יימצא.',
    'For "must not appear", give the passages of the quoting work that are not quotations of your main text; otherwise the main text\'s own manuscripts are removed too.': 'ב"אסור שיופיע" תן את הקטעים של החיבור המצטט שאינם ציטוט של הטקסט הראשי; אחרת יוסרו גם כתבי היד של הטקסט הראשי עצמו.',
    'Version {} is too short ({} letters; at least {}).': 'נוסח {} קצר מדי ({} אותיות; נדרשות לפחות {}).',
    'Version {} is too long ({} letters; at most {}).': 'נוסח {} ארוך מדי ({} אותיות; לכל היותר {}).',
    'At most {} versions.': 'לכל היותר {} נוסחים.',
    '{} versions: {} letters': '{} נוסחים: {} אותיות',
    'Text files (*.txt);;All files (*)': 'קובצי טקסט (*.txt);;כל הקבצים (*)',
    '{} searches (limit {})': '{} חיפושים (מגבלה {})',
    'Conditions work only with letter-level search.': 'תנאים פועלים רק בחיפוש ברמת האות.',
    'Removed by a condition ({})': 'הוסרו בגלל תנאי ({})',
    'Not fully checked ({})': 'לא נבדקו עד הסוף ({})',
    '{} removed by a condition': '{} הוסרו בגלל תנאי',
    '{} not fully checked': '{} לא נבדקו עד הסוף',
    'Removed by a condition: {}': 'הוסר בגלל תנאי: {}',
    'Not fully checked: {}': 'לא נבדק עד הסוף: {}',
    'Condition {}': 'תנאי {}',
    'search limit reached': 'הגיע למגבלת החיפוש',
    'text too short': 'הטקסט קצר מדי',
    'stopped': 'נעצר',
    'search failed': 'החיפוש נכשל',
    'not searched': 'לא נבדק',
    'page not identified': 'העמוד לא זוהה',
    'Removed by a condition group': 'הוסרו בגלל תנאי',
    'Not fully checked group': 'לא נבדקו עד הסוף',
    '{} pages without {}': '{} עמודים בלי {}',
    '{} pages removed': '{} עמודים הוסרו',
    '{} pages not fully checked': '{} עמודים לא נבדקו עד הסוף',
})

# Composition Search conditions, step 6 (persistence and bypass paths).
TRANSLATIONS.update({
    'Auto-expand is not available while conditions are set.': 'הרחבה אוטומטית אינה זמינה כשמוגדרים תנאים.',
    'The saved conditions could not be read and were cleared.': 'לא ניתן היה לקרוא את התנאים השמורים, והם נוקו.',
    'Results of a search with conditions are not kept between sessions. Search again to see them.': 'תוצאות של חיפוש עם תנאים אינן נשמרות בין הפעלות. חפש שוב כדי לראות אותן.',
})

# Composition Search conditions, step 5 (Manuscript Viewer evidence strip).
TRANSLATIONS.update({
    'This image is not part of the result with conditions.': 'תמונה זו אינה חלק מהתוצאה עם התנאים.',
    '{} matched on this image.': '{} נמצא בתמונה זו.',
    'Main text: image {}': 'הטקסט הראשי: תמונה {}',
    '{}: found on image {}': '{}: נמצא בתמונה {}',
    '{}: not found in the searchable pages': '{}: לא נמצא בעמודים הניתנים לחיפוש',
    '({} pages of this manuscript could not be searched)': '(לא ניתן היה לחפש ב־{} עמודים של כתב היד הזה)',
    '{}: found on image {} (removed)': '{}: נמצא בתמונה {} (הוסר)',
    '{}: not fully checked': '{}: לא נבדק עד הסוף',
})

# Composition Search conditions, step 5 (export category names).
TRANSLATIONS.update({
    'Removed by a condition': 'הוסרו בגלל תנאי',
    'Not fully checked': 'לא נבדקו עד הסוף',
})

# Composition Search conditions, review fixes.
TRANSLATIONS.update({
    'Version {}': 'נוסח {}',
    'Conditions changed. Search again to apply them.': 'התנאים השתנו. חפש שוב כדי להחיל אותם.',
    '(image {} could not be searched)': '(לא ניתן היה לחפש בתמונה {})',
})

# Composition Search conditions: the "Filter texts" menu, replacing the old "Filter Text" button and the conditions
# strip's own "+ Add condition" with three fixed-requirement entry points.
TRANSLATIONS.update({
    'Filter texts': 'סנן טקסטים',
    'Quoted texts...': 'מקורות מצוטטים...',
    'Quoted texts': 'מקורות מצוטטים',
    'Quoted texts... ({})': 'מקורות מצוטטים... ({})',
    'Quoting texts...': 'חיבורים מצטטים...',
    'Quoting text': 'חיבור מצטט',
    'Add condition...': 'הוסף תנאי...',
    'For example, Bible verses quoted in the Talmud': 'למשל: פסוקי תנ"ך המצוטטים בתלמוד',
    'For example, the Rif quoting the Talmud': 'למשל: הרי"ף המצטט את התלמוד',
    'For example, show only results where an adjacent image (before or after) includes a certain text':
        'למשל: הצג רק תוצאות שבתמונה סמוכה (לפניה או אחריה) מופיע טקסט מסוים',
})

# "Own text": the must_not help line restates the new
# rule, and the OLD key above ('For "must not appear", give the passages...')
# is left in place, unreferenced, rather than removed or changed.
TRANSLATIONS.update({
    "Paste the quoting work's passage as it is. A page is removed only "
    "where the quoting work has on it one unbroken stretch of at least "
    "40 letters that are not also in your main text.":
        'הדבק את קטע החיבור המצטט כמות שהוא. עמוד יוסר רק אם יש בו רצף אחד של 40 אותיות לפחות מהחיבור המצטט שאינן גם בטקסט הראשי שלך.',
    'Checking your own text ({}/{})': 'בודק את הטקסט שלך ({}/{})',
})

# Quoting texts dialog: looks like the
# Quoted texts dialog and reuses its Sefaria library browser under
# "Load from Sefaria...". Reuses the existing "Add Custom Text",
# "Load from files...", "Remove", "OK" and "Cancel" keys.
TRANSLATIONS.update({
    "Quoting texts": "חיבורים מצטטים",
    "Load from Sefaria...": "טען מספריא...",
    "Which passage of {}?": "איזה קטע מתוך {}?",
    "For example: 1a-2b": "למשל: 1a-2b",
    "Choose a passage, not the whole book.": "בחר קטע, לא את כל הספר.",
    "{} is too long ({} letters; at most {}). Choose a shorter passage.":
        "{} ארוך מדי ({} אותיות; לכל היותר {}). בחר קטע קצר יותר.",
    "Not found on Sefaria: {}": "לא נמצא בספריא: {}",
    "Text {}": "טקסט {}",
    "{} · {} letters": "{} · {} אותיות",
    "Load or paste the passage of the quoting work that discusses your "
    "main text (for example Rif Berakhot 1a-2b), not the whole book. A "
    "page is removed only where the quoting work has on it one unbroken "
    "stretch of at least 40 letters that are not also in your main "
    "text.":
        'טען או הדבק את הקטע מהחיבור המצטט שעוסק בטקסט הראשי שלך (למשל רי"ף ברכות 1a-2b), ולא את כל הספר. עמוד יוסר רק אם יש בו רצף אחד של 40 אותיות לפחות מהחיבור המצטט שאינן גם בטקסט הראשי שלך.',
})

# Letter-level search for My Library (desktop/passage_local.py).
TRANSLATIONS.update({
    'Builds the index used by letter-level search in My Library, from the '
    'texts My Library has already extracted. It does not update by itself: '
    'rebuild it when My Library changes.':
        'בונה את האינדקס שמשמש לחיפוש ברמת האות בספרייה המקומית, מתוך הטקסטים '
        'שכבר חולצו מהספרייה המקומית. הוא אינו מתעדכן מעצמו: יש לבנות אותו מחדש '
        'כשהספרייה המקומית משתנה.',
    'Build letter-level index for My Library':
        'בניית אינדקס לחיפוש ברמת האות בספרייה המקומית',
    'Build letter-level index for My Library?':
        'לבנות אינדקס לחיפוש ברמת האות בספרייה המקומית?',
    'Build the letter-level index for My Library from {} indexed pages?\n\n'
    'This needs up to about {} of free disk space while it runs (the '
    'finished index is smaller) and can take an hour or more on a large '
    'library. The application stays usable meanwhile.\n\nThe index does not '
    'update by itself: when My Library changes, you will be told to rebuild '
    'it.':
        'לבנות את האינדקס לחיפוש ברמת האות בספרייה המקומית מתוך {} עמודים באינדקס?\n\n'
        'הבנייה דורשת עד כ-{} פנויים בדיסק בזמן הריצה (האינדקס הסופי קטן יותר), '
        'ובספרייה גדולה היא עשויה להימשך שעה ויותר. התוכנה נשארת זמינה לעבודה בינתיים.\n\n'
        'האינדקס אינו מתעדכן מעצמו: כשהספרייה המקומית משתנה, תוצג הודעה לבנות אותו מחדש.',
    'Build the letter-level index for My Library from {} indexed pages?\n\n'
    'This can take an hour or more on a large library and needs free disk '
    'space while it runs. The application stays usable meanwhile.\n\nThe '
    'index does not update by itself: when My Library changes, you will be '
    'told to rebuild it.':
        'לבנות את האינדקס לחיפוש ברמת האות בספרייה המקומית מתוך {} עמודים באינדקס?\n\n'
        'בספרייה גדולה הבנייה עשויה להימשך שעה ויותר, והיא דורשת מקום פנוי בדיסק '
        'בזמן הריצה. התוכנה נשארת זמינה לעבודה בינתיים.\n\n'
        'האינדקס אינו מתעדכן מעצמו: כשהספרייה המקומית משתנה, תוצג הודעה לבנות אותו מחדש.',
    'Building the letter-level index for My Library needs about {} free on '
    'this drive, and there is about {}. Free some space and try again.':
        'בניית האינדקס לחיפוש ברמת האות בספרייה המקומית דורשת כ‑{} פנויים בכונן הזה, '
        'וישנם כ‑{}. פנה מקום ונסה שוב.',
    'Building the My Library letter-level index...':
        'בונה את האינדקס לחיפוש ברמת האות בספרייה המקומית...',
    'Letter-level search in My Library needs its own index, built from the '
    'texts My Library has already extracted. The index does not update by '
    'itself: when My Library changes, you will be told to rebuild it.\n\nFor '
    'a large library this takes up to an hour or more and needs a lot of free '
    'disk space while it runs; you will see the figures before it starts. You '
    'can always build it later from Settings.':
        'חיפוש ברמת האות בספרייה המקומית צריך אינדקס משלו, שנבנה מהטקסטים שכבר חולצו '
        'מהספרייה המקומית. האינדקס אינו מתעדכן מעצמו: כשהספרייה המקומית משתנה, תוצג הודעה '
        'לבנות אותו מחדש.\n\n'
        'בספרייה גדולה הבנייה עשויה להימשך שעה ויותר ודורשת נפח דיסק פנוי רב בזמן '
        'הריצה; הנתונים יוצגו לפני תחילתה. תמיד אפשר לבנות אותו מאוחר יותר מההגדרות.',
    'My Library has changed since its letter-level index was built. Rebuild '
    'it from Settings to include the changes.':
        'הספרייה המקומית השתנתה מאז שנבנה האינדקס לחיפוש ברמת האות. בנה אותו מחדש '
        'מההגדרות כדי לכלול את השינויים.',
    'My Library is empty':
        'הספרייה המקומית ריקה',
    'My Library is not loaded. Letter-level search for My Library needs it '
    'to load the text of its results.':
        'הספרייה המקומית לא נטענה. חיפוש ברמת האות בספרייה המקומית צריך אותה כדי לטעון '
        'את הטקסט של התוצאות.',
    'My Library letter-level index':
        'אינדקס חיפוש ברמת האות - הספרייה המקומית',
    'My Library letter-level index build cancelled. Your existing index was '
    'not changed.':
        'בניית האינדקס לחיפוש ברמת האות בספרייה המקומית בוטלה. האינדקס הקיים לא השתנה.',
    'Reading My Library pages: {}% ({} pages so far)':
        'קורא את עמודי הספרייה המקומית: {}% ({} עמודים עד כה)',
    'All pages have been read. Arranging the index; this stage shows no '
    'percentage and can take a while on a large library.':
        'כל העמודים נקראו. כעת מתבצע סידור האינדקס; בשלב זה אין אחוזי התקדמות, '
        'ובספרייה גדולה הוא עשוי להימשך זמן מה.',
    'Reading the My Library catalogue...':
        'קורא את רשימת הקבצים של הספרייה המקומית...',
    'The My Library letter-level index could not be replaced. Reloading the '
    'existing index.':
        'לא ניתן היה להחליף את האינדקס לחיפוש ברמת האות בספרייה המקומית. טוען מחדש '
        'את האינדקס הקיים.',
    'The My Library letter-level index is already being built.':
        'בניית האינדקס לחיפוש ברמת האות בספרייה המקומית כבר מתבצעת.',
    'The My Library letter-level index is ready.':
        'האינדקס לחיפוש ברמת האות בספרייה המקומית מוכן.',
    'The letter-level index for My Library has not been built yet. You can '
    'build it from Settings.':
        'האינדקס לחיפוש ברמת האות בספרייה המקומית עדיין לא נבנה. אפשר לבנות אותו '
        'מההגדרות.',
    'There are no indexed My Library pages to build a letter-level index '
    'from. Add folders to My Library and index them first.':
        'אין בספרייה המקומית עמודים באינדקס שמהם אפשר לבנות אינדקס לחיפוש ברמת האות. '
        'הוסף תיקיות לספרייה המקומית ובנה להן אינדקס תחילה.',
    'the My Library letter-level index is busy':
        'האינדקס לחיפוש ברמת האות בספרייה המקומית עסוק',
    # The My Library scope with no indexed page (desktop/passage_local.py::REASON_LOCAL_EMPTY).
    'My Library has no documents yet, so letter-level search has nothing to search in it. Add '
    'folders in the My Library tab.':
        'בספרייה שלי עדיין אין מסמכים, ולכן אין בה מה לחפש ברמת האות. הוסיפו תיקיות בלשונית '
        'הספרייה שלי.',
    # The My Library question with the Genizah and My Library scope: letter-level search on the
    # Genizah alone instead (desktop/passage_local_question.py::search_genizah_only).
    'Search the Genizah only':
        'חפש רק בגניזה',
    # Conditions are Genizah-only.
    'Conditions work only when the corpus is Genizah. Switch the corpus to '
    'Genizah, or remove the conditions.':
        'תנאים פועלים רק כשהקורפוס הוא גניזה. החלף את הקורפוס לגניזה, '
        'או הסר את התנאים.',
    'Conditions work only when the corpus is Genizah.':
        'תנאים פועלים רק כשהקורפוס הוא גניזה.',
    'Measuring My Library for its letter-level index...':
        'מודד את הספרייה המקומית לקראת בניית האינדקס לחיפוש ברמת האות...',
})

# The notice HelpDialog shows when Help.html cannot be loaded.
TRANSLATIONS.update({
    'The Help file could not be loaded.':
        'לא ניתן היה לטעון את קובץ העזרה.',
    "Reinstall the application, or read the Help at <a href='https://genizahsearch.com/help'>genizahsearch.com/help</a>.":
        "התקן מחדש את התוכנה, או קרא את העזרה באתר <a href='https://genizahsearch.com/help'>genizahsearch.com/help</a>.",
})

# The Help window (desktop/help_window.py::HelpDialog): Forward beside Back, Find in Help, and
# the table of contents beside the text, with Home ('Home', 'Contents', 'Larger text' and
# 'Smaller text' are translated above).
TRANSLATIONS.update({
    'Forward': 'קדימה',
    'Find in Help': 'חיפוש בעזרה',
    'Not found': 'לא נמצא',
    'Table of contents': 'תוכן העניינים',
    'The start of Help': 'תחילת העזרה',
})

# Web Joins Lab: the Triage state filter choice that had no Hebrew.
TRANSLATIONS.update({
    'Not triaged': 'לא מוין',
})

# Web visual-similarity window: the List / Thumbnails view switch.
TRANSLATIONS.update({
    'Thumbnails': 'תמונות ממוזערות',
})

# v9.7.0 desktop What's New bar and dialog, and the web What's New entry
# (2026-10-18).
TRANSLATIONS.update({
    "New: more text filter options in Composition Search, and letter-level search in My Library":
        'חדש: אפשרויות סינון טקסטים חדשות בחיפוש חיבורים, וחיפוש ברמת האות בספרייה המקומית',
    'Conditions in Composition Search: from the new "Filter texts" menu, add up to four texts that must appear, or must not appear, on the same image, on an adjacent image or in the same manuscript — for example, set aside the works that quote your text, such as the Rif when you search the Talmud, or search only manuscripts that carry parallels to one text on one page and to another text on the other.':
        'תנאים בחיפוש חיבורים: מהתפריט החדש "סנן טקסטים" אפשר להוסיף עד ארבעה טקסטים שחייבים להופיע, או שאסור שיופיעו, באותה תמונה, בתמונה סמוכה או באותו כתב יד — למשל, להוציא מהתוצאות חיבורים המצטטים את הטקסט שלך, כמו הרי"ף כשמחפשים בתלמוד, או לחפש רק כתבי יד שמכילים מקבילות לטקסט מסוים בעמוד אחד ולטקסט אחר בעמוד השני.',
    "Fast letter-level search in My Library too: build the index once, and then you can search for compositions quickly in My Library as well (based on a prototype by Yehudah Seewald).":
        'חיפוש מהיר ברמת האות גם בספרייה המקומית. בונים את האינדקס פעם אחת, ואז ניתן לחפש חיבורים במהירות גם בספרייה המקומית (נוצר על פי אב-טיפוס שיצר יהודה זייבלד).',
    "Shelfmarks as the NLI catalogue writes them, such as \"Cambridge University Library, Ms. T-S K 08.026\", are found wherever you type or paste a shelfmark; when one fits several records, you choose from a list. A library name at the start, such as \"Halper 77\", leads to that library's record.":
        'מספרי מדף כפי שהם כתובים בקטלוג הספרייה הלאומית, כמו "Cambridge University Library, Ms. T-S K 08.026", נמצאים בכל מקום שבו מקלידים או מדביקים מספר מדף; כשמספר מדף מתאים לכמה רשומות, בוחרים מתוך רשימה. שם ספרייה בתחילתו, כמו "Halper 77", מוביל לרשומה של אותה ספרייה.',
    "New: support for shelfmarks in the NLI catalogue's style, and thumbnails in the visual join suggestions":
        'חדש: תמיכה במספרי מדף בסגנון קטלוג הספרייה הלאומית, והצגת תמונות ממוזערות בהצעות צירופים חזותיים',
})

# v9.8.0 desktop What's New bar and dialog, and the web What's New entry
# (2026-10-19).
TRANSLATIONS.update({
    "New in the Joins Lab: sort and filter by library and domain, card sizes, and a fuller Compare window":
        'חדש במעבדת הצירופים: מיון וסינון לפי ספרייה ותחום, גודל כרטיסים וחלון השוואה מלא יותר',
    'Sort and filter the Joins Lab by library and domain: next to "Table view", keep the search\'s order or group the candidates by library or by domain; the Filter dialog adds Library and Domain, and each card shows its library and domain.':
        'מיון וסינון במעבדת הצירופים לפי ספרייה ותחום: ליד "תצוגת טבלה" אפשר לשמור על סדר החיפוש או לקבץ את המועמדים לפי ספרייה או לפי תחום; בחלון הסינון נוספו ספרייה ותחום, וכל כרטיס מציג את הספרייה והתחום שלו.',
    "Three card sizes in the grid view: five, four or three cards in a row, with larger thumbnails in the largest size. The app remembers your choice.":
        'שלושה גדלים של כרטיסים בתצוגת הרשת: חמישה, ארבעה או שלושה כרטיסים בשורה, ובגודל הגדול התמונות גדולות יותר. התוכנה זוכרת את הבחירה.',
    "A fuller Compare window: each side has a copy button by the shelfmark, one line with library, domain, date, size and material, and links to Ktiv, the holding library's viewer, the Princeton Geniza Project and genizahsearch.com.":
        'חלון השוואה מלא יותר: בכל צד יש כפתור העתקה ליד מספר המדף, שורה אחת עם ספרייה, תחום, תאריך, גודל וחומר, וקישורים לכתיב, למציג של הספרייה שמחזיקה בקטע, לפרויקט הגניזה של פרינסטון ול-genizahsearch.com.',
    "New in the Joins Lab and the Visual Similarity window: sort and filter by library and domain, image and card sizes, a link to share the screen, and a fuller Compare window":
        'חדש במעבדת הצירופים ובחלונית הדמיון החזותי: מיון וסינון לפי ספרייה ותחום, בחירת גודל לתמונות ולכרטיסים, קישור לשיתוף המסך וחלון השוואה מלא יותר',
})

# v9.9.0 desktop What's New bar and dialog, and the two web What's New entries
# (2026-10-23).
TRANSLATIONS.update({
    'Better wildcard search in Responsa style (the * operator): the site now finds fuller results':
        'שיפור בחיפוש רצף תווים בסגנון פרויקט השו"ת (שימוש באופרטור *) - האתר מוצא כעת תוצאות מלאות יותר',
    'Better wildcard search in Responsa style (the * operator): the app now finds fuller results':
        'שיפור בחיפוש רצף תווים בסגנון פרויקט השו"ת (שימוש באופרטור *) - התוכנה מוצאת כעת תוצאות מלאות יותר',
    'The Joins Lab and Personal Lists now fit a phone: Compare shows the anchor and the candidate together, and the anchor stays in view while you scroll':
        'מעבדת צירופים ורשימות אישיות מותאמות כעת לטלפון: חלון "השווה" מציג את העוגן והמועמד יחד, והעוגן נשאר בטווח ראייה בזמן הגלילה',
    'Better wildcard search in Responsa style (the * operator): the app now finds fuller results. A star (*) stands for any sequence of letters, anywhere in a word, final letters included: search כהנ* גדו* and you get both כהן גדול and כהנים גדולים, and *א*תי קורי* also finds מאמתי קורין. Variants, grammatical prefixes and suffixes (#) and plene/defective spelling (%) work together with the star. The search also works across a page break in the same manuscript. Rebuilding the index speeds up searches with a star at the start of a word and completes the matches across page breaks.':
        'שיפור בחיפוש רצף תווים בסגנון פרויקט השו"ת (שימוש באופרטור *) - התוכנה מוצאת כעת תוצאות מלאות יותר. כוכבית (*) מייצגת כל רצף אותיות, בכל מקום במילה, כולל חלופות אותיות סופיות. נסו לחפש כהנ* גדו* ותקבלו גם כהן גדול וגם כהנים גדולים. חיפוש *א*תי קורי* ימצא גם מאמתי קורין. אופציות וריאנטים, קידומות וסיומות דקדוקיות (#) וכתיב מלא/חסר (%) פועלות יחד עם הכוכבית. החיפוש פועל גם במעבר בין עמודים באותו כתב יד. בנייה מחדש של האינדקס מאיצה את החיפוש עם כוכבית בתחילת מילה ומשלימה את ההתאמות במעבר בין עמודים.',
    'Every word in a Responsa-style search is a whole word, #word# searches every combination of prefixes and suffixes, and the search also finds a word with brackets inside it, such as של[ו]ם. An excluded word hides a result only when it is on the same page.':
        'כל מילה בחיפוש בסגנון פרויקט השו"ת היא מילה שלמה, #מילה# מחפש כל צירוף של תחיליות וסיומות, החיפוש מוצא גם מילה שיש בתוכה סוגריים, כגון של[ו]ם. מילה מוחרגת מסתירה תוצאה רק כשהיא באותו עמוד.',
    'Better search display: the highlighted words in the results are now centred in the Snippet column.':
        'שיפור בממשק החיפוש: המילים המודגשות בתוצאות החיפוש ממורכזות כעת בעמודת הקטע.',
})

# v9.10.0 desktop What's New bar and dialog (2026-10-25).
TRANSLATIONS.update({
    'New: a side menu as an option, Go to (Ctrl+G), saved searches, and larger text in the result lists':
        'חדש: אפשרות לתפריט צד, מעבר מהיר לכתב יד (Ctrl+G), חיפושים שמורים והגדלת הטקסט ברשימות התוצאות',
    'The menu can move to the side of the window: Settings > Menu: Side menu, or ☰ > Move the menu to the side. Ctrl+1 to Ctrl+7 open the sections, Ctrl+8 the Fragment Puzzle and Ctrl+9 the Joins Lab.':
        'אפשר להעביר את התפריט לצד החלון: הגדרות > תפריט: תפריט צד, או ☰ > העברת התפריט לצד. Ctrl+1 עד Ctrl+7 פותחים את הלשוניות, Ctrl+8 את פאזל קטעים ו-Ctrl+9 את מעבדת צירופים.',
    'Go to (Ctrl+G): type a shelfmark or system number, and the manuscript opens in Browse by Shelfmark from anywhere in the program; type Hebrew or Arabic words in the same box to search the corpus for them. The last ten manuscripts you opened are listed under the box, for quick access.':
        'מעבר אל (Ctrl+G): הקלידו מספר מדף או מספר מערכת, וכתב היד ייפתח בלשונית "עיון לפי מספר מדף" מכל מקום בתוכנה; הקלידו מילים בעברית או בערבית באותה תיבה לשם חיפוש מונחים בקורפוס. מתחת לתיבה מופיעים עשרת כתבי היד האחרונים שפתחתם, לגישה מהירה.',
    'Saved searches: click ☆ beside a search in the history menu of Search or Composition Search, and it stays at the top of the list; clearing the history leaves it.':
        'חיפושים שמורים: לחצו על ☆ ליד חיפוש בתפריט ההיסטוריה של "חפש" או של "חיפוש חיבורים", והוא יישאר בראש הרשימה; ניקוי ההיסטוריה אינו מוחק אותו.',
    'Text size: Settings > Text size in result lists, Ctrl+= / Ctrl+- (Ctrl+0 for normal), or A- / A+ beside the tabs. To enlarge or shrink the transcriptions, click the A- / A+ buttons beside them.':
        'גודל הטקסט: הגדרות > גודל הטקסט ברשימות התוצאות, Ctrl+= / Ctrl+- (Ctrl+0 לגודל הרגיל), או A- / A+ ליד הלשוניות. להגדלה או הקטנה של התעתיקים, לחצו על כפתורי A- / A+ לידם.',
    'More features: a short tip at each start (turn it off or on in Settings > Show a tip when the program starts), the window opens where and as large as it was closed, F1 opens Help at the section in front, clicking your name on the Login button opens an account menu so you no longer log out by accident, and clear explanations in the Composition Search tooltips.':
        'תכונות נוספות: טיפ קצר בכל פתיחה (ניתן לבטל או להפעיל בהגדרות > הצגת טיפ בפתיחת התוכנה), החלון נפתח במקום ובגודל שבו נסגר, F1 פותח את העזרה בנושא הלשונית הפתוחה, לחיצה על שמכם בכפתור הכניסה פותחת תפריט חשבון כדי למנוע התנתקות אקראית, ונוספו הסברים ברורים בחלוניות העזר של חיפוש חיבורים.',
})

# v9.11.0 desktop What's New bar and dialog, and the web What's New entry (2026-10-28).
TRANSLATIONS.update({
    'New: about 14,600 more Friedberg Genizah Project transcriptions, and cleaner text in about 27,800 more':
        'חדש: כ-14,600 העתקות נוספות של פרויקט פרידברג, וטקסט נקי יותר בכ-27,800 העתקות',
    'About 14,600 more transcriptions of the Friedberg Genizah Project (FGP), read from the project\'s own Word files and line data.':
        'כ-14,600 העתקות נוספות של פרויקט פרידברג לחקר הגניזה (FGP), שנקראו מקובצי הוורד ומנתוני השורות של הפרויקט עצמו.',
    'Cleaner text in about 27,800 FGP transcriptions that were already in the program: final and vocalised letters, the order of the lines, lines that mix Hebrew and Arabic, and Arabic script now appear as the transcriber wrote them; in about 1,900 more, letters that showed as boxes or wrong symbols are restored.':
        'טקסט נקי יותר בכ-27,800 העתקות FGP שכבר היו בתוכנה: אותיות סופיות ומנוקדות, סדר השורות, שורות המשלבות עברית וערבית, והכתב הערבי מופיעים עתה כפי שכתב אותם המתעתק; ובכ-1,900 העתקות נוספות שוחזרו אותיות שהופיעו כריבועים או כסימנים שגויים.',
    'Transcriptions of the Jerusalem Talmud now distinguish completions (in square brackets), doubtful letters (with a small circle above them) and additions between the lines. Please note: these transcriptions are not the final text, which is found in "Ginze Yerushalmi", edited by Y. Sussmann.':
        'בהעתקות התלמוד הירושלמי נערכת עתה הבחנה: השלמות בסוגריים מרובעים, אותיות מסופקות בעיגול קטן מעליהן, ותוספות בין השיטין. תשומת לב: העתקות אלה אינן הנוסח הסופי, שאותו ניתן למצוא ב"גנזי הירושלמי" בעריכת י\' זוסמן.',
    'A new "?" button beside transcriptions by FGP\'s Genuzot team explains the transcribers\' sigla.':
        'נוסף כפתור "?" ליד העתקות של צוות גנוזות של פרויקט פרידברג, המסביר את סימולי המתעתקים.',
    'In the Joins Lab and Visual Similarity, you can choose several libraries or domains, and show or hide them, to find matches faster.':
        'במעבדת הצירופים ובדמיון החזותי, תוכלו לבחור כמה ספריות או תחומים, ולבחור הצגה או הסתרה שלהם, לשם מציאת התאמות מהירה יותר.',
    'New: about 14,600 more Friedberg Genizah Project transcriptions, and cleaner text in about 27,800 more.':
        'חדש: כ-14,600 העתקות נוספות של פרויקט פרידברג, וטקסט נקי יותר בכ-27,800 העתקות.',
})

# v9.11.1 web What's New entry and desktop What's New bullet (2026-10-30).
TRANSLATIONS.update({
    'New: corrected and added links to the Cambridge Digital Library (CUDL)':
        "חדש: תיקון והוספה של קישורים לספרייה הדיגיטלית של קיימברידג' (CUDL)",
    'Corrected and added links to the Cambridge Digital Library (CUDL).':
        "תיקון והוספה של קישורים לספרייה הדיגיטלית של קיימברידג' (CUDL).",
})

# v9.12.0 desktop What's New bar and dialog (2026-10-30).
# The left-to-right marks after "Ctrl+/" and "A−" keep the "/" and "−" beside their keys.
TRANSLATIONS.update({
    'New: keyboard shortcuts, and the cursor waits in the search box from the moment the program opens':
        'חדש: קיצורי מקלדת, והסמן מחכה בתיבת החיפוש כבר בפתיחת התוכנה',
    'The cursor is in the search box as soon as the program opens, so you can type a search right away.':
        'הסמן נמצא בתיבת החיפוש מרגע פתיחת התוכנה, כך שאפשר להקליד חיפוש מיד.',
    'When a search finds results, the cursor moves to the results: Space ticks a result, Enter opens it, and Ctrl+Enter or Ctrl+B opens it in Browse; Ctrl+F or Ctrl+E brings you back to the search box.':
        'כשחיפוש מוצא תוצאות, הסמן עובר לרשימת התוצאות: מקש הרווח מסמן תוצאה, Enter פותח אותה, ו-Ctrl+Enter או Ctrl+B פותחים אותה בעיון לפי מספר מדף; Ctrl+F או Ctrl+E מחזירים לתיבת החיפוש.',
    # Mirrored in Hebrew: there Ctrl+Left goes to the next result.
    'In the Manuscript Viewer, Ctrl+Right and Ctrl+Left move to the next and previous result, Ctrl+PgDown and Ctrl+PgUp to the next and previous image, and Ctrl+B opens it in Browse.':
        'בחלון "צפייה בכתב יד", Ctrl+חץ שמאלה ו-Ctrl+חץ ימינה עוברים לתוצאה הבאה ולקודמת, Ctrl+PgDown ו-Ctrl+PgUp לתמונה הבאה ולקודמת, ו-Ctrl+B פותח אותה בעיון לפי מספר מדף.',
    'Ctrl+1 to Ctrl+7 open the tabs: in Search and Composition Search the cursor goes to the results when there are any, otherwise to the search box; Ctrl+R goes to the results list; Ctrl+O opens Go to, like Ctrl+G.':
        'Ctrl+1 עד Ctrl+7 פותחים את הלשוניות: בחפש ובחיפוש חיבורים הסמן עובר לתוצאות כשיש כאלה, ואחרת לתיבת החיפוש; Ctrl+R מעביר לרשימת התוצאות; Ctrl+O פותח את "מעבר אל", כמו Ctrl+G.',
    'All the keys on one card: Ctrl+/, the ⌨ button beside A−, or Keyboard shortcuts in the ☰ menu.':
        'כל המקשים בכרטיס אחד: Ctrl+/‎, הכפתור ⌨ ליד A−‎, או "קיצורי מקלדת" בתפריט ☰.',
})

# Catalogue criteria: the desktop's own strings for the
# Manuscript features window (desktop/dialogs_filter.py::CriteriaDialog). The
# strings it shares with the web panel are in the web panel's block below.
TRANSLATIONS.update({
    "This catalogue data file is too old for this criterion: it needs version 5.1.0 or later.":
        "קובץ נתוני הקטלוג ישן מדי למאפיין זה: נדרשת גרסה 5.1.0 ומעלה.",
    "{n} of the {total} shelfmarks in the results match": "{n} מתוך {total} מספרי המדף שבתוצאות מתאימים",
    "The catalog data these features need is not available.":
        "נתוני הקטלוג הדרושים למאפיינים אלה אינם זמינים.",
    "The measurement filters could not be applied: every result is shown.":
        "לא ניתן היה להחיל את סינון המידות: כל התוצאות מוצגות.",
    "The saved results were found with filters that have changed. Search again to see them.":
        "התוצאות השמורות נמצאו לפי מסננים שהשתנו. חפשו שוב כדי לראות אותן.",
    "Manuscripts of the corpus with no FJMS catalogue record: they are listed after the catalogued ones.":
        "כתבי יד שאין להם רשומה בקטלוג FJMS: הם מוצגים אחרי כתבי היד המקוטלגים.",
})

# Catalogue criteria: Catalog Browse lists the whole corpus,
# and a failed browse query is an error, not "no manuscripts match".
TRANSLATIONS.update({
    "No catalogue record": "אין רשומה בקטלוג",
    "The catalog could not be listed. Try again in a moment.":
        "לא ניתן היה להציג את רשימת כתבי היד. נסו שוב בעוד רגע.",
})

# Catalogue criteria, web: the "Manuscript features"
# button, its chips and panel (web/components/criteria_panel.py), on Catalog
# Browse, /search and /parallels.
TRANSLATIONS.update({
    "Manuscript features": "מאפייני כתב היד",
    "Clear section": "ניקוי הסעיף",
    "Catalogue or measured": "קטלוג או מדידה",
    "Catalogue only": "קטלוג בלבד",
    "Measured only": "מדידה בלבד",
    "Only these": "רק אלה",
    "All except these": "הכול חוץ מאלה",
    "A manuscript matches when any of its catalogue records gives a ticked value.":
        "כתב יד נכלל אם אחת מרשומות הקטלוג שלו נותנת ערך מסומן.",
    "Measured values: every range set here holds on one measured page.":
        "ערכים נמדדים: כל הטווחים שנבחרו כאן מתקיימים באותו עמוד נמדד.",
    "Any of the ticked attributes.": "אחת לפחות מהתכונות המסומנות.",
    "This catalogue data is not available on this site yet.":
        "נתוני קטלוג אלה עדיין אינם זמינים באתר.",
    "recorded for {n} of {total}": "רשום ל־{n} מתוך {total}",
    "The list of all manuscripts is still loading. Try again in a moment.":
        "רשימת כל כתבי היד עדיין נטענת. נסו שוב בעוד רגע.",
    "These values could not be read.": "לא ניתן היה לקרוא את הערכים.",
    "Filter values": "סינון ערכים",
    "or: not recorded": "או: ללא רישום",
    "per 10 cm": "ל־10 ס\"מ",
    "dpi": "dpi",
    "No features chosen.": "לא נבחרו מאפיינים.",
    "The count could not be computed.": "לא ניתן היה לחשב את המספר.",
    "{n} shelfmarks have these features": "ל־{n} מספרי מדף יש מאפיינים אלה",
    "1 shelfmark has these features": "למספר מדף אחד יש מאפיינים אלה",
    ", of which {m} have no {label} recorded": ", מהם {m} ללא רישום של {label}",
    "These criteria cover all {corpus} shelfmarks. {uncatalogued} have no FJMS catalogue "
    "record: they match 'Not recorded', 'all except' and measured data ({sized} also have a "
    "catalogue size).":
        "המאפיינים חלים על כל {corpus} מספרי המדף. ל־{uncatalogued} אין רשומה בקטלוג FJMS: "
        "הם נכללים ב'ללא רישום', ב'הכול חוץ מ' ובנתונים הנמדדים (ל־{sized} מהם יש גם מידה "
        "בקטלוג).",
    "Some criteria were removed: this catalogue data is not available on this site yet.":
        "חלק מהמאפיינים הוסרו: נתוני קטלוג אלה עדיין אינם זמינים באתר.",
    "Some parts of the address were not understood and were ignored: {names}":
        "חלקים מהכתובת לא הובנו והושמטו: {names}",
    "No catalogue record ({n})": "אין רשומה בקטלוג ({n})",
    "The manuscript features could not be applied to these results.":
        "לא ניתן היה להחיל את מאפייני כתב היד על התוצאות האלה.",
})

# Phone layout: the search toolbar's phone menu, the browse image
# panel's slider toggle, and the catalog-browse sidebar toggle.
TRANSLATIONS.update({
    "More actions": "פעולות נוספות",
    "Compact rows": "שורות צפופות",
    "Comfortable rows": "שורות מרווחות",
})

# v12.0.0 the website's Download page: the thin installer (2026-12-09).
TRANSLATIONS.update({
    'Up to about 28 GB for the indexes and research data, on any drive; you choose which parts':
        'עד כ-28 גיגה לאינדקסים ולנתוני המחקר, בכל כונן שתבחרו; אתם בוחרים אילו חלקים להוריד',
    'On first start, choose the indexes and research data to download, ready to use, and the drive they are kept on':
        'בהפעלה הראשונה בוחרים אילו אינדקסים ונתוני מחקר להוריד, מוכנים לשימוש, ובאיזה כונן לשמור אותם',
    'No internet on that computer? Install the offline data pack from the Releases page.':
        'אין אינטרנט במחשב? אפשר להתקין את חבילת הנתונים הלא מקוונת מדף ההורדות.',
})

# v12.0.0 desktop What's New bar and dialog (2026-12-09).
TRANSLATIONS.update({
    "New: interface and search improvements and fixes, and a choice of where the program's data is kept":
        'חדש: שיפורים ותיקונים בממשק ובחיפוש, ובחירת מיקום נתוני התוכנה',
    "The research data on the drive you choose: Settings → Data shows where the data is kept and how much room is left on the drive, and Move to another drive... moves it to any drive you choose, not only the one the program is installed on – for example when drive C is full. When a drive runs out of room, the program offers the move itself.":
        'נתוני המחקר בכונן שתבחרו: הגדרות ← נתונים מראה היכן הנתונים שמורים וכמה מקום פנוי בכונן, ו"העברה לכונן אחר..." מעביר אותם לכל כונן שתבחרו, לא רק לזה שהתוכנה מותקנת בו – למשל כשכונן C מלא. כשחסר מקום בכונן, התוכנה מציעה את ההעברה בעצמה.',
    'The search modes are simpler: Fuzzy search is now an option inside "Variants", and Regex an option inside "Advanced" (formerly "Responsa". New shortcut: &. The old shortcuts still work too).':
        'מצבי החיפוש עברו פישוט: חיפוש מקורב הוא כעת אופציה בתוך "וריאנטים", וביטוי רגולרי הוא אופציה בתוך "חיפוש מתקדם" (לשעבר "פרויקט השו״ת". קיצור דרך חדש: &. הקיצורים הישנים עובדים גם הם).',
    "Fuzzy search has been improved and finds more relevant results, and Advanced search (in both its forms) now explains its options more fully.":
        'חיפוש מקורב עבר שיפור ומוצא יותר תוצאות רלוונטיות, והחיפוש המתקדם (על שתי צורותיו) כולל כעת הסברים מלאים יותר על האפשרויות השונות.',
    '"Composition Search" is now called "Parallels Search", as on the website, in the same place (Ctrl+2). Its run button reads "Search".':
        '"חיפוש חיבורים" נקרא עכשיו "חיפוש מקבילות", כמו באתר, באותו מקום (Ctrl+2). כפתור ההרצה נקרא "חיפוש".',
    "Parallels Search now separates words joined by a maqaf. Re-index My Library for the fix to apply there.":
        'חיפוש המקבילות מפריד כעת בין מילים המחוברות במקף. בנו מחדש את אינדקס הספרייה המקומית כדי שהתיקון יחול שם.',
    "Manage data: Settings → Data → Manage data... shows every database and index with its version and source, installs updates only after checking them against a signed list, and lets you download the letter-level index for Parallels Search instead of building it.":
        'ניהול נתונים: הגדרות ← נתונים ← ניהול נתונים... מציג כל מאגר ואינדקס עם הגרסה והמקור, מתקין עדכונים רק אחרי שנבדקו מול רשימה חתומה, ומאפשר להוריד את האינדקס לחיפוש מקבילות ברמת האות במקום לבנות אותו.',
    'Settings in six tabs: the ⚙ beside the search box now opens the "Search" tab of Settings, in place of the Search Settings window. There you choose the defaults the program opens with (the search mode, the variants, the Parallels Search method).':
        'הגדרות בשש לשוניות: ⚙ שליד תיבת החיפוש פותח עכשיו את לשונית "חיפוש" בהגדרות, במקום חלון הגדרות החיפוש. שם בוחרים את ברירות המחדל שהתוכנה נפתחת בהן (מצב החיפוש, הווריאנטים, שיטת חיפוש המקבילות).',
    'Help beside the program: Help opens in a window beside the program, which keeps working, with a table of contents, Find in Help (Ctrl+F) and Back. Every tab has a "?" that opens it at the matching section.':
        'עזרה לצד התוכנה: העזרה נפתחת בחלון לצד התוכנה, שממשיכה לעבוד, עם תוכן עניינים, חיפוש בעזרה (Ctrl+F) וחזרה אחורה. בכל לשונית יש "?" שפותח אותה בסעיף המתאים.',
})

# v11.6.0 desktop What's New bar and dialog, and the web What's New line (2026-12-04).
TRANSLATIONS.update({
    'New in Composition Search: the search now also covers very short passages, and you can mark unique identifying words in your text':
        'חדש בחיפוש חיבורים: הרחבת החיפוש גם לקטעים קצרים מאוד, ואפשרות סימון מילות זיהוי ייחודיות בטקסט',
    'Letter-level search has a new Passage length choice, "Also very short passages", that also finds very short shared passages, such as short quotations and damaged parallels. Manuscripts found only this way appear in a group of their own, and further passages in manuscripts already listed appear under them.':
        'בחיפוש ברמת האות נוספה ב"אורך הקטע" אפשרות חדשה, "גם קטעים קצרים מאוד", שמוצאת גם קטעים משותפים קצרים מאוד, כגון ציטוטים קצרים ומקבילות פגומות. כתבי יד שנמצאו רק כך מוצגים בקבוצה משלהם, וקטעים נוספים בכתבי יד שכבר מופיעים ברשימה מוצגים תחתיהם.',
    'Marked words: mark a word or phrase unique to your text with an asterisk on each side, as in *word*. The search itself does not change, but a parallel with a marked word nearby shows it, and you can show only those parallels.':
        'מילות זיהוי: סמנו מילה או ביטוי ייחודיים לטקסט שלכם בכוכבית משני צדדיהם, למשל *מילה*. החיפוש עצמו אינו משתנה, אך מקבילה שלידה נמצאה מילת זיהוי מציגה אותה, ואפשר להציג רק מקבילות כאלה.',
    'Composition Search at normal depth checks more candidates, and its results are more comprehensive.':
        'הורחב מספר המועמדים לבדיקה בחיפושי חיבורים בעומק הרגיל, והתוצאות המתקבלות מקיפות יותר',
    'The Quoted texts filter works better: it now also filters out (to the filtered list) manuscripts that match only a short quotation from the text you are searching for.':
        'סינון מקורות מצוטטים פועל כעת בצורה טובה יותר והוא מסנן (ומעביר לנספח) גם כתבי יד שתואמים רק לציטוט קצר מתוך הטקסט שמחפשים.',
    'New "(?)" buttons give short explanations of the main features of the regular search and of Composition Search. Click them to learn more!':
        'נוספו כפתורי "(?)" להסברים קצרים על תכונות מרכזיות בחיפוש הרגיל ובחיפוש החיבורים. לחצו עליהם כדי לקבל מידע!',
})

# v11.5.0 desktop What's New bar and dialog (2026-11-29).
TRANSLATIONS.update({
    "New: search the translations of Genizah fragments by the Friedberg Genizah Project and the Princeton Geniza Project too":
        "חדש: חיפוש גם בתרגומי קטעי הגניזה של פרויקט הגניזה של פרידברג ושל פרויקט הגניזה של פרינסטון",
    'You can now also search the English and Hebrew translations of Genizah fragments by the Friedberg Genizah Project (FGP) and the Princeton Geniza Project (PGP). In the Transcriptions selector: "Scholarly and translations", "Translations only", and "All" searches the translations too.':
        'ניתן כעת לחפש גם בתרגומים לאנגלית ולעברית של קטעי הגניזה של פרויקט הגניזה של פרידברג (FGP) ושל פרויקט הגניזה של פרינסטון (PGP). בבורר "תעתיקים": "מדעיים ותרגומים", "תרגומים בלבד", וגם "הכל" מחפש בתרגומים.',
    'A result found in a translation is marked "English Translation" or "Hebrew Translation" with its translator, and opens with the translation.':
        'תוצאה שנמצאה בתרגום מסומנת "תרגום אנגלי" או "תרגום עברי" בציון שם המתרגם, ונפתחת עם התרגום.',
    'A new filter, "Matched in": only the results found in the automatic transcription, a scholarly transcription or a translation.':
        'מסנן חדש, "מקורות ההתאמה": רק התוצאות שנמצאו בתעתיק האוטומטי, בתעתיק מדעי או בתרגום.',
    "The result filters show beside each choice how many results it includes.":
        "מסנני התוצאות מציגים ליד כל אפשרות כמה תוצאות היא כוללת.",
    "The program rebuilds its index of the scholarly transcriptions by itself after the update; the translations are searched once it finishes.":
        "התוכנה בונה מחדש את אינדקס התעתיקים המדעיים בעצמה אחרי העדכון; התרגומים נמצאים בחיפוש כשהבנייה מסתיימת.",
})

# v11.4.0 desktop What's New bar and dialog (2026-11-26).
TRANSLATIONS.update({
    "Version 11.4.0: PGP data updated, export in the background, and filters over all the results":
        "גרסה 11.4.0: נתוני PGP מעודכנים, ייצוא ברקע וסינון על כל התוצאות",
    "Princeton Geniza Project data updated: 37,029 documents, 387 of them new, and 45 new joins.":
        "נתוני פרויקט הגניזה של פרינסטון עודכנו: 37,029 מסמכים, מהם 387 חדשים ו-45 צירופים חדשים.",
    "The Search tab's filters, counts and Export cover all the results; a large export runs in the background.":
        "הסינונים, הספירות והייצוא בלשונית החיפוש חלים על כל התוצאות; ייצוא גדול רץ ברקע.",
    "Stop, New and Close no longer freeze the window.":
        '"עצור", "חדש" וסגירת החלון כבר אינם מקפיאים אותו.',
    "The Search tab and the Composition Search tab each keep their own Focus Search.":
        'ללשונית החיפוש וללשונית חיפוש החיבורים יש כל אחת "מקד חיפוש" משלה.',
    "In PGP tag results, a joined document's fragments appear together, each labelled with its document and place.":
        "בתוצאות לפי תגית PGP, קטעי מסמך מצורף מופיעים יחד, וכל אחד מסומן במסמך ובמקומו בו.",
})

# v11.2.0 web What's New entry and desktop What's New bar and dialog (2026-11-25).
TRANSLATIONS.update({
    "New: Quick look in Pick from the shelf - press Q on a shelfmark to see its image filling the window, and move along the shelf with the arrows. Press W to open Pick from the shelf!":
        "חדש: מבט מהיר בבחירה מהמדף – הקישו Q על מספר מדף כדי לראות את התמונה שלו על כל החלון, ועברו לאורך המדף בעזרת החיצים. לחצו על W כדי לפתוח את הבחירה מהמדף!",
    "New: Quick look in Pick from the shelf - press Q on a shelfmark to see its image filling the window, and move along the shelf with the arrows. Press Ctrl+W to try it!":
        "חדש: מבט מהיר בבחירה מהמדף – הקישו Q על מספר מדף כדי לראות את התמונה שלו על כל החלון, ועברו לאורך המדף בעזרת החיצים. הקישו Ctrl+W כדי לנסות!",
    "In Pick from the shelf, Quick look (Q, or the full-screen button under the image): a shelfmark's image filling the window. The arrows move from shelfmark to shelfmark along the shelf; Shift + the right / left arrow moves between the manuscript's images; + / - zoom in and out, R / Shift+R rotate; Space chooses, Enter opens, Esc goes back to the list.":
        "בבחירה מהמדף, מבט מהיר (Q, או כפתור המסך המלא שמתחת לתמונה): התמונה של מספר המדף על כל החלון. החיצים עוברים ממספר מדף למספר מדף לאורך המדף; Shift עם חץ ימינה או שמאלה עובר בין התמונות של כתב היד; + / - מגדילים ומקטינים, R / Shift+R מסובבים; רווח בוחר, Enter פותח ו-Esc חוזר לרשימה.",
    "In the Details tab of Pick from the shelf: the manuscript's other images, zoom and rotate, with the same keys (Shift + the right / left arrow, + / -, R / Shift+R), and one box to choose all of a join's partners. Hide the details to give the thumbnails room, and try the Extra large thumbnails.":
        'בלשונית הפרטים בבחירה מהמדף: שאר התמונות של כתב היד, הגדלה וסיבוב, באותם מקשים (Shift עם חץ ימינה או שמאלה, + / -, R / Shift+R), ותיבה אחת לבחירת כל השותפים לצירוף. אפשר להסתיר את הפרטים כדי לפנות מקום לתמונות הממוזערות, ולנסות את הגודל "גדול מאוד".',
    "Faster search: in a search that includes the scholarly transcriptions and in Responsa-style search, the search runs faster and the first results appear as soon as they arrive.":
        'חיפוש מהיר יותר: גם בחיפוש הכולל את התעתיקים המדעיים וגם בחיפוש בסגנון פרויקט השו"ת, החיפוש מתבצע מהר יותר והתוצאות הראשונות מופיעות מיד כשהן מתקבלות.',
})

# v11.0.0 web What's New entry and desktop What's New bar and dialog (2026-11-22).
TRANSLATIONS.update({
    "New: Pick from the shelf - choose manuscripts by library and collection, preview them, and open one or several together.":
        "חדש: בחירה מהמדף - בחרו כתבי יד לפי ספריות ואוספים, ראו תצוגה מקדימה שלהם ופתחו אחד או כמה ביחד.",
    "New: Pick from the shelf - choose manuscripts by library and collection, preview them, and open one or several together. Press Ctrl+W to try it!":
        "חדש: בחירה מהמדף - בחרו כתבי יד לפי ספריות ואוספים, ראו תצוגה מקדימה שלהם ופתחו אחד או כמה ביחד. לחצו על Ctrl-W כדי לנסות!",
    "Pick from the shelf (Ctrl+W, or the shelf button on Browse and in Go to): find a manuscript where it stands on its library's shelf — library, collection, volume, shelfmark.":
        'בחירה מהמדף (Ctrl+W, או כפתור המדף בעיון לפי מספר מדף ובחלון "מעבר אל"): מצאו כתב יד במקומו על מדף הספרייה – ספרייה, אוסף, כרך, מספר מדף.',
    "Look before you open: beside the shelf, the shelfmark's image, title and the first pages of its text, its catalogue and bibliography entries, scholarly transcriptions, joins, and links to the library's own viewer. Signs on the shelfmarks mark PGP, scholarly transcriptions and joins.":
        "הצצה לפני פתיחה: לצד המדף מוצגים התמונה, הכותרת ותחילת הטקסט של מספר המדף, רשומות הקטלוג והביבליוגרפיה, תעתיקים מדעיים, צירופים וקישורים לאתר הספרייה. סימנים ליד מספרי המדף מראים PGP, תעתיקים מדעיים וצירופים.",
    "Several at once: open them together in the Reading Desk, add them to a list or to the Fragment Puzzle, add several fragments to one join, or exclude them from a search.":
        "כמה בבת אחת: פתחו אותם יחד בשולחן העיון, הוסיפו אותם לרשימה או לפאזל הקטעים, צרפו כמה קטעים בצירוף אחד, או החריגו אותם מחיפוש.",
    "Browse shows where the manuscript stands on the shelf, and Previous / Next manuscript follow the shelf.":
        'העיון לפי מספר מדף מראה היכן כתב היד עומד על המדף, ו"כתב היד הקודם" ו"כתב היד הבא" עוברים לפי סדר המדף.',
    "Faster browsing from manuscript to manuscript: the program prepares the next manuscripts while you read, and keeps the ones you have already viewed.":
        "שיפור במהירות התגובה בדפדוף בכתבי היד: התוכנה מכינה את כתבי היד הבאים בזמן שאתם קוראים, ושומרת את אלה שכבר צפיתם בהם.",
    "In Pick from the shelf, see the shelfmarks as a list, a table (title, a line of the text, subject, pages, printed, PGP, edition) or thumbnails in three sizes.":
        "בבחירה מהמדף אפשר לראות את מספרי המדף כרשימה, כטבלה (כותרת, שורה מהטקסט, נושא, עמודים, דפוס, PGP, מהדורה) או בתמונות ממוזערות בשלושה גדלים.",
    'A new Reading Desk: see the fragments one at a time, with a strip of thumbnails and the text of the fragment shown beside it; all the images together; or the join\'s puzzles ("Puzzle images"), each with Open in Puzzle, and New Puzzle to arrange another. Fragments can be moved up or down, and each image has its own adjustments.':
        'שולחן עיון חדש: ראו את הקטעים תמונה אחת בכל פעם, עם פס של תמונות מוקטנות והטקסט של הקטע המוצג לצידן; את כל התמונות יחד; או את הפאזלים של הצירוף ("תמונות פאזל"), לכל אחד "פתח בפאזל", ו"פאזל חדש" לסידור פאזל נוסף. אפשר להזיז קטעים למעלה ולמטה, ולכל תמונה התאמות משלה.',
    "Also new: Katz Center images, and the Bodleian's links to each leaf, part and volume.":
        'עוד חדש: תמונות ממרכז כ"ץ, וקישורים לכל דף, חלק וכרך בספרייה הבודליאנית.',
})

# v10.1.0 web What's New entry and desktop What's New bar and dialog (2026-11-18).
TRANSLATIONS.update({
    "New: search the catalogue information about the manuscripts. Choose Catalog search, or type % and a space.":
        'חדש: חפשו במידע הקטלוגי על כתבי היד. בחרו בחיפוש "קטלוג" או הקלידו % ורווח',
    "New: search the catalogue information about the manuscripts, and Fuzzy search in Title search":
        "חדש: חפשו במידע הקטלוגי על כתבי היד, וחיפוש מקורב בחיפוש כותרת",
    "Search the catalogue information about the manuscripts: the FJMS catalogue, the PGP descriptions and the library titles, in Hebrew and English. Choose Catalog search, or type % and a space.":
        'חפשו במידע הקטלוגי על כתבי היד: קטלוג FJMS, תיאורי PGP וכותרות הספריות, בעברית ובאנגלית. בחרו בחיפוש "קטלוג" או הקלידו % ורווח.',
    "Fuzzy search, in Title and Catalog search, also finds plene and defective spellings, and close spellings in Latin letters (Saadia, Saadya). In Title search, the words can appear anywhere in the title, in any order.":
        "חיפוש מקורב, בחיפוש כותרת ובחיפוש קטלוג, מוצא גם כתיב מלא וחסר, וכתיב קרוב באותיות לטיניות (Saadia, Saadya). בחיפוש כותרת המילים יכולות להופיע בכל מקום בכותרת ובכל סדר.",
    "When a text search finds nothing, it offers the manuscripts whose catalogue information mentions your words.":
        "חיפוש טקסט שלא מצא תוצאות מציע את כתבי היד שהמידע הקטלוגי עליהם מזכיר את המילים.",
    'Fixes: Title search now finds abbreviations (רי"ד), and a search that starts with R (such as Rashi) is no longer treated as a Responsa search.':
        'תיקונים: חיפוש כותרת מוצא כעת ראשי תיבות (רי"ד), וחיפוש שמתחיל ב-R (כמו Rashi) כבר לא נחשב לחיפוש שו"ת.',
})

# v10.0.0 web What's New entries and desktop What's New bar and dialog (2026-11-17).
TRANSLATIONS.update({
    "New: search the scholarly transcriptions (FGP and PGP) together with the automatic ones. You can choose to search all the transcriptions, only the scholarly ones, or only the automatic ones.":
        "חדש: חיפוש בתעתיקים המדעיים (FGP ו-PGP) יחד עם התעתיקים האוטומטיים. ניתן לבחור לחפש בכל התעתיקים, רק בתעתיקים המדעיים, או רק בתעתיקים האוטומטיים.",
    "New: Judeo-Arabic dictionaries (Blau and Friedman) and an Arabic one (Lane) in Browse and in Quick View. The dictionary also finds Judeo-Arabic expressions, and takes the words around into account. Press Alt and click an Arabic word, or press M/D and then click a word, and try it! The dictionary works better on scholarly transcriptions.":
        "חדש: מילוני ערבית-יהודית (בלאו ופרידמן) וערבית (ליין) בתצוגת עיון ובתצוגת מבט מהיר. המילון מחפש גם ביטויים בערבית-יהודית, ומתחשב במילים בסביבה. לחצו על ALT ועל מילה ערבית, או על M/D ואחר כך על מילה, ותנסו! המילון עובד טוב יותר בתעתיקים מדעיים.",
    "A Hebrew keyboard on screen (⌨) in every search box, and a theme button (light or dark) in the header":
        "מקלדת עברית על המסך (⌨) בכל תיבת חיפוש, וכפתור ערכת נושא (בהירה או כהה) בסרגל הכותרת",
    "New: search the scholarly transcriptions (FGP and PGP) together with the automatic ones":
        "חדש: חיפוש בתעתיקים המדעיים (FGP ו-PGP) יחד עם התעתיקים האוטומטיים",
    "The app now also searches the scholarly transcriptions (FGP and PGP). Choose which transcriptions to search in the Transcriptions box on the Search tab.":
        'התוכנה מחפשת כעת גם בתעתיקים המדעיים (FGP ו-PGP). ניתן לבחור בתיבת הבחירה "תעתיקים" בטאב החיפוש באילו תעתיקים יש לחפש.',
    "A result found in a scholarly transcription opens on that edition, with the match marked, in the Manuscript Viewer and in Browse. Lists keep it, and the exports name every text that matched.":
        "תוצאה שנמצאה בתעתיק מדעי נפתחת על אותה מהדורה, כשההתאמה מסומנת בה, בחלון צפייה בכתב יד ובלשונית העיון. הרשימות שומרות אותה, והייצוא מציין כל טקסט שנמצאה בו התאמה.",
    "PGP editions of both sides of a leaf now appear in the version chooser on each page.":
        "מהדורות PGP של שני צדי הדף מופיעות עכשיו בבורר הגרסאות בכל אחד מהעמודים.",
    "In Browse and in the Manuscript Viewer, Find in text now goes from match to match: Enter or ▼ to the next, Shift+Enter or ▲ to the previous, with a count of where you are.":
        "בעיון ובחלון צפייה בכתב יד, החיפוש בטקסט עובר כעת מהתאמה להתאמה: Enter או ▼ להתאמה הבאה, Shift+Enter או ▲ לקודמת, ומונה מראה באיזו התאמה אתם.",
    "The app keeps you logged in after an upgrade or a restart.":
        "התוכנה שומרת על החיבור לחשבון גם אחרי עדכון גרסה או הפעלה מחדש.",
})

# v9.16.0 web What's New entry and desktop What's New bar and dialog (2026-11-15).
TRANSLATIONS.update({
    'New: "Only long passages" in letter-level parallels search, to keep only manuscripts whose match covers a long passage of your text':
        'חדש: "רק קטעים ארוכים" בחיפוש מקבילות ברמת האות, כדי להשאיר רק כתבי יד שההתאמה בהם מכסה קטע ארוך מהטקסט שלכם',
    'New: "Only long passages" in letter-level Composition Search':
        'חדש: "רק קטעים ארוכים" בחיפוש חיבורים ברמת האות',
    'Letter-level Composition Search has a third Passage length choice, "Only long passages": it keeps only manuscripts whose match covers at least 120 letters of your text (half of it, if your text is shorter). It helps at Very wide and Maximal, where the list grows long.':
        'בחיפוש חיבורים ברמת האות יש אפשרות שלישית ב"אורך הקטע": "רק קטעים ארוכים" משאירה רק כתבי יד שההתאמה בהם מכסה 120 אותיות לפחות מהטקסט שלכם (או מחציתו, אם הוא קצר יותר). היא מועילה ב"רחב מאוד" וב"מרבי", שבהם הרשימה מתארכת.',
})
# v9.14.0 web What's New entry (2026-11-05).
TRANSLATIONS.update({
    "New: Judeo-Arabic dictionaries! On the manuscript page, press the dictionaries button (עع) at the bottom of the text pane; clicking a word then shows its entry in Blau's dictionary and in Lane's Lexicon":
        'חדש: מילונים לערבית־יהודית! בעיון בכתבי יד תוכלו ללחוץ על כפתור המילונים (עع) בתחתית חלונית הטקסט. לחיצה על מילה תציג את ערכה במילון בלאו ובלקסיקון ליין',
    "New: Friedman's Judeo-Arabic dictionary, beside Blau's, and expression search: select several words on the manuscript page to find them together in both dictionaries":
        'חדש: מילון פרידמן לערבית־יהודית לצד מילון בלאו, וחיפוש ביטויים: בחרו כמה מילים בעיון בכתב היד כדי למצוא אותן יחד בשני המילונים',
})
# v9.13.0 web What's New entry and desktop What's New bar and dialog (2026-11-01).
TRANSLATIONS.update({
    'New: find manuscripts by their features — script, region, period, vocalization, lines, size, material and more — with the Manuscript features button, on Browse by Identification and in Search only in...':
        'חדש: איתור כתבי יד לפי המאפיינים שלהם – כתב, אזור, תקופה, ניקוד, שורות, מידות, חומר ועוד – בכפתור "מאפייני כתב היד", בעיון לפי זיהוי וב"חפש רק ב..."',
    'New: find manuscripts by their features — script, region, period, vocalization, lines, size, material and more':
        'חדש: איתור כתבי יד לפי המאפיינים שלהם – כתב, אזור, תקופה, ניקוד, שורות, מידות, חומר ועוד',
    'The new Manuscript features button opens one window with what the catalogue records about each manuscript: period of copy, language and alphabet, script and region, vocalization, number of columns and lines, physical status, material, attributes, and measurements computed from the photographs.':
        'הכפתור החדש "מאפייני כתב היד" פותח חלון אחד ובו מה שהקטלוג מתעד על כל כתב יד: תקופת העתקה, שפה ואות, כתב ואזור, ניקוד, מספר טורים ושורות, מצב פיזי, חומר, תכונות ונתונים שחושבו מן הצילומים.',
    'Tick values, or choose "All except these"; "Not recorded" finds the manuscripts the catalogue says nothing about. Each value shows how many manuscripts have it, and the window counts the matches before you apply it.':
        'סמנו ערכים, או בחרו "הכול חוץ מאלה"; "ללא רישום" מוצא את כתבי היד שהקטלוג אינו מתעד בהם דבר. ליד כל ערך מופיע מספר כתבי היד שיש להם אותו, והחלון סופר את ההתאמות לפני שמחילים אותו.',
    'On the Browse by Identification tab the window lists the manuscripts; in Focus Search it limits a search to them. Browse by Identification now lists all 255,723 manuscripts, including the 29,169 without a catalogue record.':
        'בלשונית "עיון לפי זיהוי" החלון מציג את כתבי היד; ב"מקד חיפוש" הוא מגביל אליהם את החיפוש. "עיון לפי זיהוי" מציג עכשיו את כל 255,723 כתבי היד, ובהם 29,169 שאין להם רשומה בקטלוג.',
    'Lines, width, height and material come from the catalogue, from the measurements, or from either; when you set several measured values, they must all hold on the same page.':
        'שורות, רוחב, גובה וחומר נלקחים מהקטלוג, מהמדידה או מאחד מהם; כשקובעים כמה ערכים נמדדים, כולם צריכים להתקיים באותו עמוד.',
    "The period of copy now uses each catalogue record's full range of dates, shown in the results (for example 944–1100), and the catalogue records of about 30,600 more manuscripts show their source.":
        'תקופת ההעתקה מתחשבת עכשיו בטווח התאריכים המלא של כל רשומת קטלוג, והתוצאות מציגות אותו (למשל 944–1100); ורשומות הקטלוג של עוד כ־30,600 כתבי יד מציגות את מקורן.',
    # v9.13.1 (2026-11-03): the sixth bullet.
    'The Joins Lab can filter its candidates by Manuscript features too: Filter ▾ > Manuscript features, where material and size are now chosen.':
        'גם במעבדת הצירופים אפשר לסנן את המועמדים לפי מאפייני כתב היד: סנן ▾ > מאפייני כתב היד, ושם נבחרים עכשיו גם החומר והמידות.',
})

# v9.13.0 startup tips for the Manuscript features (desktop/startup_tips.py).
TRANSLATIONS.update({
    '**Focus Search** > **Manuscript features** searches only manuscripts of the kind you choose: script, region, period of copy, number of lines, size, material and more.':
        '**מקד חיפוש** > **מאפייני כתב היד** מחפש רק בכתבי יד מהסוג שתבחרו: כתב, אזור, תקופת העתקה, מספר שורות, מידות, חומר ועוד.',
    '**Manuscript features** on the **Browse by Identification** tab lists the manuscripts that have the features you choose, with how many manuscripts have each value; **Not recorded** finds those the catalogue says nothing about.':
        '**מאפייני כתב היד** בלשונית **עיון לפי זיהוי** מציג את כתבי היד שיש להם המאפיינים שבחרתם, וליד כל ערך כמה כתבי יד יש לו; **ללא רישום** מוצא את אלה שהקטלוג אינו מתעד בהם דבר.',
    'Hunting joins? **Focus Search** > **Manuscript features** can keep only manuscripts in the same script, with about the same number of lines and line height as your fragment.':
        'מחפשים צירופים? **מקד חיפוש** > **מאפייני כתב היד** יכול להשאיר רק כתבי יד באותו כתב ובמספר שורות ובגובה שורה קרובים לאלה של הקטע שלכם.',
})

# Manuscript features in the Joins Lab's filter dialogs, both apps:
# web/components/candidate_grid.py, web/pages/joins_lab.py, desktop/join_workbench.py.
TRANSLATIONS.update({
    "Features are checked per manuscript: every candidate page of a matching manuscript stays.":
        "המאפיינים נבדקים לפי כתב היד: כל הדפים המועמדים של כתב יד מתאים נשארים ברשימה.",
    "Checking manuscript features…": "בודק את מאפייני כתב היד…",
    "The catalogue data could not be read: the filters that need it are not applied.":
        "לא ניתן היה לקרוא את נתוני הקטלוג: המסננים שתלויים בהם לא הוחלו.",
})

# The Blau dictionary companion on /browse (web/components/blau_panel.py). "Blau's dictionary" is
# the panel's title when Blau is the only dictionary served; the credit line
# itself comes from the sidecar's meta.
TRANSLATIONS.update({
    "Blau's dictionary": "מילון בלאו",
    "Open on the dictionary site": "פתיחה באתר המילון",
    "more senses on the site": "משמעויות נוספות באתר",
    "more entries": "ערכים נוספים",
    "Also in the examples under": "מופיע גם בדוגמאות שבערכים",
    "Looked for": "חיפשנו",
    "matched": "התאמה",
    "via": "דרך",
    "see": "ראו",
    "binyan": "בניין",
    "classical": "קלאסי",
    "reconstructed": "משוחזר",
    "erroneous": "שגוי",
    "p.": "עמ׳",
})

# The reader's switch and the box (the page does not guess
# the text's language; the reader turns the lookup on and can type a word).
TRANSLATIONS.update({
    "Type a word to look up": "הקלדת מילה לחיפוש במילון",
    "A word in Hebrew or Arabic letters (ד' for ד̇)": "מילה באותיות עבריות או ערביות (ד' במקום ד̇)",
    "spelled without the dot": "נכתב בלי הנקודה",
    "Look up": "חיפוש",
    "Type a Judeo-Arabic word in Hebrew letters, or an Arabic word.":
        "אפשר להקליד מילה ערבית־יהודית באותיות עבריות, או מילה ערבית.",
    # The disclaimer on every panel.
    "Blau's dictionary records mainly meanings particular to Judeo-Arabic. "
    "To look up verbs and inflected forms, type the root or the base form.":
        "מילון בלאו מתעד בעיקר הוראות ייחודיות בערבית-יהודית. "
        "כדי לחפש פעלים ונטיות יש להקליד את השורש או את צורת הבסיס.",
    # A root typed with a stem its dictionary does not list under it ("דלל III"; the stem's numeral
    # goes in {stem}).
    "Stem {stem} is not listed under this root.": "בניין {stem} אינו מופיע תחת השורש הזה.",
    # The digital edition's credit under the print credit (the team is named).
    "The digital edition of the dictionary is courtesy of the MiDRASH project, "
    "funded by the European Union (ERC, MiDRASH, 101071829). Project team: from "
    "Bar-Ilan University, Dr. Vered Raziel Kretzmer, Dr. Elisha Rosensweig, "
    "Ephraim Meiri and Dr. Avi Shmidman; and from the Eliyahu Lab, University of "
    "Haifa, Dr. Eliezer Baumgarten, Dr. Yoav Phillips and Prof. Moshe Lavee.":
        "המהדורה הדיגיטלית של המילון היא באדיבות פרויקט 'מדרש' במימון האיחוד האירופי "
        "(ERC, MiDRASH, 101071829). צוות הפרויקט: מאוניברסיטת בר אילן: ד\"ר ורד רזיאל קרצמר, "
        "ד\"ר אלישע רוזנצוויג, אפרים מאירי, ד\"ר אבי שמידמן; וממעבדת אליהו, אוניברסיטת חיפה: "
        "ד\"ר אליעזר באומגרטן, ד\"ר יואב פיליפס, פרופ' משה לביא.",
})

# The dictionary panel holds every dictionary, one tab each: its title, the tabs, the hint and the
# switch name no one dictionary.
TRANSLATIONS.update({
    "Dictionaries": "מילונים",
    "Blau": "בלאו",
    "Lane": "ליין",
    "Click a word to look it up in the dictionaries": "לחיצה על מילה מחפשת אותה במילונים",
    "Turn on the dictionaries (Judeo-Arabic)": "הפעלת המילונים (ערבית־יהודית)",
    "Turn off the dictionaries": "כיבוי המילונים",
})
# The switch's label, from 640px, with the maqaf. "New!" until
# the visitor first turns the dictionaries on (web/components/blau_panel.py::NEW_LABEL).
TRANSLATIONS.update({
    "Judeo-Arabic dictionaries": "מילונים לערבית־יהודית",
})
# Lane's Lexicon in its tab (web/components/lane_panel.py), both source lines included. The Perseus credit
# line itself is not translated: it is shown verbatim.
TRANSLATIONS.update({
    "Lane's Arabic-English Lexicon": "הלקסיקון הערבי-אנגלי של ליין",
    "Arabic readings, commonest first": "קריאות בערבית, הנפוצה תחילה",
    "Look up this reading": "חיפוש קריאה זו",
    "root": "שורש",
    "All entries of this root": "כל הערכים של השורש",
    "more entries under this root": "ערכים נוספים תחת השורש",
    "full entry": "הערך המלא",
    "No root of this reading was found in Lane.": "לא נמצא במילון של ליין שורש לקריאה זו.",
    "Lane's entries from semitic.lang.emeiri.org (Ephraim Meiri).":
        "ערכי ליין מתוך semitic.lang.emeiri.org (אפרים מאירי).",
    "Readings ranked by a word count of the OpenITI corpus.":
        "הקריאות מדורגות לפי ספירת מילים בקורפוס OpenITI.",
})
# Friedman's dictionary in its tab (web/components/friedman_panel.py). The author's credit line is shown verbatim.
TRANSLATIONS.update({
    "Friedman's dictionary": "מילון פרידמן",
    "Friedman": "פרידמן",
    "Read by machine from the dictionary's PDF files and not checked; it may contain errors. "
    "Open the linked page to verify.":
        "פוענח אוטומטית מתוך קובצי ה-PDF ולא נבדק. פתחו את הקישור כדי לוודא",
    "entry": "ערך",
    "sub-entry": "ערך משנה",
    "verb stem": "בניין",
    "found by the word itself": "נמצא לפי המילה עצמה",
    "found by its base form": "נמצא לפי צורת הבסיס",
    "found through the book's index of forms": "נמצא דרך מפתח הערכים ושורשיהם שבספר",
    "Open the original page": "פתיחת העמוד המקורי",
    "under": "תחת",
    "more sub-entries and verb stems on the page": "ערכי משנה ובניינים נוספים בעמוד",
    "more quotations on the page": "מובאות נוספות בעמוד",
    "more units reached; narrow the word": "נמצאו ערכים נוספים; דייקו את המילה",
    # The expression search.
    "The words were not found together in the dictionary.": "המילים לא נמצאו יחד במילון.",
    "words allowed between": "מילים מותרות בין מילה למילה",
    "Matched words": "המילים שנמצאו",
    "in the headword": "בראש הערך",
    "more places in this unit": "מקומות נוספים בערך זה",
})
TRANSLATIONS.update({
    # The rest of a card's senses, quotations and sub-entries, in place on a click
    # (web/components/show_more.py). "הצג", not "הצגת".
    "Show {n} more senses": "הצג {n} משמעויות נוספות",
    "Show {n} more quotations": "הצג {n} מובאות נוספות",
    "Show {n} more sub-entries and verb stems": "הצג {n} ערכי משנה ובניינים נוספים",
    "Show {n} more entries": "הצג {n} ערכים נוספים",   # Lane's root card
    "Show the full entry": "הצג את הערך המלא",
    # A card or match found by the generated forms of a stem its entry lists (BlauCard.verb_form,
    # FriedmanService VIA_VERB_FORM).
    "found by its verb form": "נמצא לפי צורת הפועל",
    # Beside the entries the word itself reached: the other roots its verb forms give, as chips
    # (web/components/stem_buttons.py).
    "Other possible roots": "שורשים אפשריים נוספים",
})
TRANSLATIONS.update({
    # The line every dictionary tab opens with (web/components/expression_panel.py AUTOMATIC_NOTE), and
    # the head over the expressions a clicked word makes with the words beside it (CONTEXT_LABEL).
    "Found automatically from the word's letters: an entry may belong to another word"
    ", and the word's own entry may be missing. Check the dictionary.":
        "נמצא אוטומטית לפי אותיות המילה: ייתכן שערך שייך למילה אחרת, וייתכן שהערך של המילה חסר. בדקו במילון.",
    "As an expression with the words beside it": "כצירוף עם המילים הסמוכות",
    "Nearby words found together in a quotation": "המילים הסמוכות נמצאו יחד בדוגמה",
    "Possible spelling": "כתיב אפשרי",
    "Possible grammatical analysis": "ניתוח דקדוקי אפשרי",
    "Possible root from another dictionary": "שורש אפשרי על סמך מילון אחר",
    "Plural printed in this entry": "צורת רבים המובאת בערך",
    "Verbal noun printed in this entry": "מצדר המובא בערך",
    "Possible root; the word itself was not matched": "שורש אפשרי; המילה עצמה לא אותרה",
})
# What's New in every version (shared/whats_new_history.py; web /whats-new, the desktop dialog and
# update notice).
TRANSLATIONS.update({
    "What's New in every version": "מה חדש בכל גרסה",
    # The website's Help pages (web/pages/help.py)
    "Other topics": "נושאים אחרים",
    "Help for this page": "עזרה לעמוד הזה",
    "All of Help on one page": "כל העזרה בעמוד אחד",
    "Questions, problems and ideas:": "שאלות, תקלות ורעיונות:",
    "Nothing in Help has these words.": "אין בעזרה מקום שיש בו המילים האלה.",
    "New features": "תכונות חדשות",
    "Improvements": "שיפורים",
    "Fixes": "תיקונים",
    "Website": "אתר",
    "Desktop app": "אפליקציית שולחן עבודה",
    "Version {version}": "גרסה {version}",
    "What's new?": "מה חדש?",
    "What's new since your version ({version})": "מה חדש מאז הגרסה שלכם ({version})",
    "Loading the list of changes...": "טוען את רשימת השינויים...",
    "The list of changes could not be loaded.": "לא ניתן היה לטעון את רשימת השינויים.",
    "Release notes on GitHub": "פרטי הגרסה ב-GitHub",
})
# Before 9.14.0: the dictionaries' M key, the one sign-in button, and the
# card of keyboard shortcuts (web/keyboard_shortcuts.py).
# The touchpad pass (D or M tapped, Alt + a click, Esc): the key hint,
# worded word for word in the Help text; the phone chip's "Look up in the dictionary"; "or",
# "then", "Close the dictionary".
TRANSLATIONS.update({
    "Look up in the dictionary": "חיפוש במילון",
    "Press D or M, then click a word (or click it with Alt held); or select words and press D or M":
        "לחצו על D או M (או מ) ואז על מילה (או לחצו עליה כש-Alt לחוץ), או בחרו מילים ולחצו על D או M",
    "or": "או",
    "then": "ואז",
    "Close the dictionary": "סגירת המילון",
    "Sign in or register": "התחברות או הרשמה",
    "On every page": "בכל עמוד",
    "Show this list": "הצגת הרשימה הזאת",
    "Jump to the search box": "מעבר לתיבת החיפוש",
    "Look up a word in the dictionaries": "חיפוש מילה במילונים",
    "Look up the selected words": "חיפוש המילים המסומנות במילונים",
    "Run the search": "הפעלת החיפוש",
    "Scroll the results down": "גלילת התוצאות למטה",
    "Scroll the results up": "גלילת התוצאות למעלה",
    "click": "לחיצה",
    "Select words": "סימון מילים",
})

# The catalogue text search, web:
# the mode's switches, the lines under the count, the source line on a catalogue result.
TRANSLATIONS.update({
    'Fuzzy search: in Hebrew, a ו or י added or dropped (כתבה for כתובה); in Latin letters, one letter different in words of five letters or more, two in words of nine or more (Saadya for Saadia)':
        "חיפוש מקורב: בעברית ו' או י' שנוספה או נשמטה (כתבה במקום כתובה); באותיות לטיניות אות אחת שונה במילים של חמש אותיות ומעלה, ושתיים במילים של תשע ומעלה (Saadya במקום Saadia)",
    "Automatic translations": "תרגומים אוטומטיים",
    'Also search the automatic translations of the catalogue records (English to Hebrew and Hebrew to English)':
        "חיפוש גם בתרגומים האוטומטיים של רשומות הקטלוג (מאנגלית לעברית ומעברית לאנגלית)",
    "Also searched: {forms}": "החיפוש כלל גם: {forms}",
    "No matches in the transcriptions.": "אין התאמות בתעתיקים.",
    "{count} shelfmarks whose catalogue records mention {query}": "{count} מספרי מדף שרשומות הקטלוג שלהם מזכירות את {query}",
    "Also: {count} shelfmarks whose catalogue records mention {query}": "וגם: {count} מספרי מדף שרשומות הקטלוג שלהם מזכירות את {query}",
    "PGP description": "תיאור PGP",
    "Library catalogue title": "כותרת בקטלוג הספרייה",
    "Textual frame": "מסגרת טקסטואלית",
    "Colophon": "קולופון",
    "Full catalogue entry": "רשומת הקטלוג המלאה",
    "automatic translation": "תרגום אוטומטי",
})

# Fuzzy search (near spellings) in Title mode:
# added after the switch's tooltip above, in Title mode only.
TRANSLATIONS.update({
    "Each word anywhere in the title, in any order": "כל מילה בכל מקום בכותרת, בכל סדר",
})
# Where a catalogue search found a manuscript, in the views opened from its results.
TRANSLATIONS.update({
    "Found in the catalogue records": "נמצא ברשומות הקטלוג",
    "{shown} of {count} matching records": "{shown} מתוך {count} רשומות תואמות",
})

# Pick from the shelf (shelf tree picker).
TRANSLATIONS.update({
    "Pick from the shelf": "בחירה מהמדף",
    # Browse with no manuscript open (web/pages/browse_start.py):
    "For example": "למשל",
    "or an NLI system number (99…)": "או מספר מערכת של הספרייה הלאומית (99…)",
    "The manuscripts you open will be listed here.": "כתבי היד שתפתחו יופיעו כאן.",
    "The whole list": "כל הרשימה",
    "Start from a collection": "התחילו מאוסף",
    "All the collections, in Pick from the shelf": "כל האוספים, בבחירה מהמדף",
    "Not sure where to start?": "לא יודעים מאיפה להתחיל?",
    "Open a random fragment": "פתחו קטע גניזה אקראי",
    "A court record": "מעשה בית דין",
    "A receipt, Fustat 1095": "שובר, פסטאט 1095",
    "Musaf for Yom Kippur, the Avodah": "מוסף יום הכיפורים, סדר העבודה",
    # The Joins Lab with no anchor (web/pages/joins_start.py):
    "Torn fragments to try": "קטעים קרועים לדוגמה",
    "The manuscripts you open in Browse will be listed here.": "כתבי היד שתפתחו בעיון יופיעו כאן.",
    "A leaf of the Passover Haggadah, the ends of its lines missing": "דף מהגדה של פסח, סופי השורות חסרים",
    "A testimony in court, its left half missing": "שטר עדות, חציו השמאלי חסר",
    "A letter from Alexandria, its right side torn away": "מכתב מאלכסנדריה, צידו הימני נקרע ואיננו",
    "A Gaon's letter: one piece found, the rest still missing": "מכתב של גאון: חלק אחד נמצא, השאר עדיין חסר",
    # The Joins Lab: the fragment and the three ways to look for its other piece:
    "Change": "החלפה",
    "Choose another fragment": "בחירת קטע אחר",
    "Known joins": "צירופים ידועים",
    "This page has no transcription here.": "אין כאן העתקה של העמוד הזה.",
    "Find the other piece": "מציאת החלק החסר",
    "Suggestions": "הצעות",
    "1 suggestion": "הצעה אחת",
    "{n} suggestions": "{n} הצעות",
    "No suggestions for this fragment": "אין הצעות לקטע הזה",
    "The suggestions come from a computer algorithm that went over about half of the Genizah fragments. They should not be taken as complete.":
        "ההצעות מגיעות מאלגוריתם ממוחשב שעבר על כמחצית מקטעי הגניזה. אין לראות אותן כמקיפות.",
    "Not available now": "לא זמין כרגע",
    "Fill in the missing words": "השלמת המילים החסרות",
    "Missing words": "השלמת מילים",
    "What stood at the tear?": "מה היה כתוב במקום הקרע?",
    "Build a search": "בניית חיפוש",
    "Spelling may differ": "גם בכתיב אחר",
    "The other side of the leaf": "הצד השני של הדף",
    "The other side of the leaf too": "גם בצד השני של הדף",
    "Only visual similarity suggestions": "רק הצעות דמיון חזותי",
    "Clear the words, the options and the results. The fragment and your marks stay.":
        "ניקוי המילים, האפשרויות והתוצאות. הקטע והסימונים שלך נשארים.",
    "Write a word or two that stood at the tear": "כתבו מילה או שתיים שהיו במקום הקרע",
    "None of the fragments found is among the visual similarity suggestions.":
        "אף אחד מהקטעים שנמצאו אינו בין הצעות הדמיון החזותי.",
    "No joins are recorded for this fragment.": "לא רשומים צירופים לקטע הזה.",
    "Add a join": "הוספת צירוף",
    "Record a fragment that belongs with this one": "רישום קטע ששייך לקטע הזה",
    # Joins Lab, the missing words:
    "Left side": "צד שמאל",
    "Right side": "צד ימין",
    "Top": "למעלה",
    "Bottom": "למטה",
    "On this fragment": "בקטע הזה",
    "What stood there?": "מה היה כתוב שם?",
    "The other side of the leaf, page {n}": "הצד השני של הדף, עמוד {n}",
    "This page has no transcription here: write what you expect on the missing piece, line by line.":
        "אין כאן העתקה של העמוד הזה: כתבו מה צפוי בחלק החסר, שורה אחר שורה.",
    "Only the first {n} words of a box are searched.": "החיפוש כולל רק את {n} המילים הראשונות בכל תיבה.",
    "Only the first {n} boxes are searched.": "החיפוש כולל רק את {n} התיבות הראשונות.",
    "No fragment has these words": "אין קטע שיש בו המילים האלה",
    # Joins Lab, the search built line by line, and the sentence that says what it will find:
    "Matching": "התאמה",
    "About the kinds of matching": "על סוגי ההתאמה",
    "The words as you write them.": "המילים כפי שהן כתובות.",
    "Other spellings of the words count too.": "גם המילים בכתיב אחר.",
    "One text, with a letter or two different.": "טקסט אחד, גם אם אות או שתיים שונות בו.",
    "One text, written as a regular expression.": "טקסט אחד, שכתוב כביטוי רגולרי.",
    "Lines of words, with signs in the words: #, *, %, -.": "שורות של מילים, עם סימנים במילים: #, *, %, -.",
    "Place on the page": "מיקום בעמוד",
    "Place in the line": "מיקום בשורה",
    "Anywhere in the line": "בכל מקום בשורה",
    "Starts it": "בתחילתה",
    "Ends it": "בסופה",
    "Line {n}": "שורה {n}",
    "Words of line {n}": "המילים של שורה {n}",
    "Add a line": "הוספת שורה",
    "Add a word to this line": "הוספת מילה לשורה הזאת",
    "A word or a phrase": "מילה או כמה מילים",
    "on the next line": "בשורה הבאה",
    "1 line between": "שורה אחת ביניהן",
    "{n} lines between": "{n} שורות ביניהן",
    "right after it": "מיד אחריה",
    "up to 1 word between": "עד מילה אחת ביניהן",
    "up to {n} words between": "עד {n} מילים ביניהן",
    "Pages where {clauses}.": "עמודים שבהם {clauses}.",
    "{first} and {last}": "{first} ו{last}",
    "{words} without {others}": "{words} בלי {others}",
    "a line has {words}": "יש שורה ובה {words}",
    "a line starts with {words}": "יש שורה שמתחילה ב־{words}",
    "a line ends with {words}": "יש שורה שמסתיימת ב־{words}",
    "the next line has {words}": "בשורה הבאה יש {words}",
    "the next line starts with {words}": "השורה הבאה מתחילה ב־{words}",
    "the next line ends with {words}": "השורה הבאה מסתיימת ב־{words}",
    "after one more line": "אחרי עוד שורה אחת",
    "after {n} more lines": "אחרי עוד {n} שורות",
    "{gap}, a line has {words}": "{gap} יש שורה ובה {words}",
    "{gap}, a line starts with {words}": "{gap} יש שורה שמתחילה ב־{words}",
    "{gap}, a line ends with {words}": "{gap} יש שורה שמסתיימת ב־{words}",
    "The words open the page.": "המילים פותחות את העמוד.",
    "The words close the page.": "המילים חותמות את העמוד.",
    "Pages that have {words}, or nearly: a letter or two may differ.":
        "עמודים שיש בהם {words}, גם אם אות או שתיים שונות.",
    "Pages where something matches {words}.": "עמודים שמשהו בהם תואם לביטוי {words}.",
    "It opens a line.": "בתחילת שורה.",
    "It closes a line.": "בסוף שורה.",
    "Other spellings count too.": "גם בכתיב אחר.",
    "And on the other side of the leaf, {clauses}.": "ובצד השני של הדף {clauses}.",
    "Or, on the other side of the leaf, {clauses}.": "או שבצד השני של הדף {clauses}.",
    # Joins Lab, the results:
    "Most similar": "הדומים ביותר",
    "Smaller images": "תמונות קטנות יותר",
    "Larger images": "תמונות גדולות יותר",
    "Results with their images": "תוצאות עם התמונות",
    "Results in a table": "תוצאות בטבלה",
    "Fits": "מתאים",
    "Your marks": "הסימונים שלך",
    "Your fragment": "הקטע שלך",
    "{n} of {all} places": "{n} מתוך {all} מקומות",
    "{now} of {all} pages read": "נקראו {now} מתוך {all} עמודים",
    "Queued: {n}": "ממתין בתור: {n}",
    "Change the search": "שינוי החיפוש",
    "Pages that have {words}.": "עמודים שיש בהם {words}.",
    "Up to {n} words may stand between them.": "עד {n} מילים יכולות להפריד ביניהן.",
    "Words between them": "מילים ביניהן",
    "No page has the words exactly where the | puts them. Without it, words that stand near that place are found too.": "אין עמוד שהמילים עומדות בו בדיוק במקום שהסימן | מציין. בלי הסימן יימצאו גם מילים שעומדות בסמוך למקום.",
    "Go to these lines in the text": "מעבר לשורות האלה בטקסט",
    "Search without the |": "חיפוש בלי הסימן |",
    "No page has the words with the brackets as typed. Without the brackets, words that stand near that place are found too.": "אין עמוד שהמילים כתובות בו עם הסוגריים כפי שהוקלדו. בלי הסוגריים יימצאו גם מילים שעומדות בסמוך למקום.",
    "Search without the brackets": "חיפוש בלי הסוגריים",
    "No page has the words exactly as typed. Without the | and the brackets, words that stand near that place are found too.": "אין עמוד שהמילים כתובות בו בדיוק כפי שהוקלדו. בלי הסימן | והסוגריים יימצאו גם מילים שעומדות בסמוך למקום.",
    "Search without the signs": "חיפוש בלי הסימנים",
    "Brackets are looked for as typed: {word}.": "סוגריים נכללים בחיפוש כפי שהוקלדו: {word}.",
    "Compare (Joins Lab)": "השוואה (מעבדת צירופים)",
    "No page has two of these places near each other. Try other words, or more lines.": "אין עמוד שבו שניים מהמקומות האלה זה ליד זה. כדאי לנסות מילים אחרות, או עוד שורות.",
    "Text search": "חיפוש בטקסט",
    "Write {start} for words that start a line, {end} for words that end one.": "אפשר לכתוב {start} למילים שפותחות שורה, {end} למילים שסוגרות שורה.",
    "a line is {words}": "יש שורה שכולה {words}",
    "the next line is {words}": "השורה הבאה כולה {words}",
    "{gap}, a line is {words}": "{gap} יש שורה שכולה {words}",
    "a whole line": "שורה שלמה",
    "starts a line": "פותח שורה",
    "ends a line": "סוגר שורה",
    "Missing {places}": "חסר {places}",
    "on the left: {words}": "משמאל: {words}",
    "on the right: {words}": "מימין: {words}",
    "above: {words}": "מלמעלה: {words}",
    "below: {words}": "מלמטה: {words}",
    "on the other side of the leaf, ": "בצד השני של הדף, ",
    "The other side was not checked": "הצד השני לא נבדק",
    "Two words in each of three or four lines work best. They need not be beside exactly the right line: the transcription may count the lines differently.": "הכי טוב לכתוב שתי מילים בכל אחת משלוש או ארבע שורות. הן לא חייבות להיות בדיוק ליד השורה הנכונה: ייתכן שהתעתיק מונה את השורות אחרת.",
    "Above it, or at the end of the page before": "מעליו, או בסוף העמוד הקודם",
    "Below it, or at the start of the page after": "מתחתיו, או בתחילת העמוד הבא",
    "At the end of the page before": "בסוף העמוד הקודם",
    "At the start of the page after": "בתחילת העמוד הבא",
    "This is the page's first line": "זו השורה הראשונה בעמוד",
    "This is the page's last line": "זו השורה האחרונה בעמוד",
    "The words are then looked for at the same height on the page, give or take a few lines.": "החיפוש יהיה רק באותו גובה בעמוד, בהפרש של שורות אחדות לכל היותר.",
    "the page's first line is on the fragment": "השורה הראשונה של העמוד נמצאת בקטע",
    "the page's last line is on the fragment": "השורה האחרונה של העמוד נמצאת בקטע",
    "the page's first and last lines are on the fragment": "השורה הראשונה והשורה האחרונה של העמוד נמצאות בקטע",
    "No page has the words at this height. They may stand elsewhere on a page.": "אין עמוד שהמילים עומדות בו בגובה הזה. ייתכן שהן במקום אחר בעמוד.",
    "No page has the words exactly as typed at this height.": "אין עמוד שהמילים עומדות בו בגובה הזה בדיוק כפי שהוקלדו.",
    "Search the whole page": "חיפוש בכל העמוד",
    "Gap between words": "פער בין מילים",
    "A word is found with a grammatical prefix too.": "כל מילה תימצא גם עם קידומת דקדוקית.",
    "A word is found with a grammatical suffix too.": "כל מילה תימצא גם עם סיומת דקדוקית.",
    "Up to {n} other words may stand between two words typed beside one line.": "עד {n} מילים אחרות יכולות להפריד בין שתי מילים שנכתבו ליד אותה שורה.",
    "First lines": "השורות הראשונות",
    "Last lines": "השורות האחרונות",
    "The first or the last {n} lines of the page": "{n} השורות הראשונות או האחרונות של העמוד",
    "Only in the first {n} lines of a page.": "רק ב־{n} השורות הראשונות של העמוד.",
    "Only in the last {n} lines of a page.": "רק ב־{n} השורות האחרונות של העמוד.",
    "Where is it torn?": "איפה הוא קרוע?",
    "No fragment has these words. Try fewer or other words.": "אין קטע עם המילים האלה. כדאי לנסות פחות מילים, או מילים אחרות.",
    "Write a word or a phrase to look for": "כתבו מילה או כמה מילים לחיפוש",
    "The first results": "התוצאות הראשונות",
    "Search the texts": "חיפוש בטקסטים",
    "A word or a phrase, or line by line": "מילה, צירוף, או שורה אחר שורה",
    "Simple search": "חיפוש פשוט",
    "Line by line": "שורה אחר שורה",
    "Closest fit": "ההתאמה הקרובה ביותר",
    "Not marked": "בלי סימון",
    "Does it join your fragment?": "האם הוא מצטרף לקטע שלך?",
    "Compare side by side with your fragment": "השוואה זה לצד זה עם הקטע שלך",
    "Work from this fragment instead": "מעבר לעבודה מהקטע הזה",
    "Record it as a join of your fragment": "רישום כצירוף של הקטע שלך",
    "Open both in the Fragment Puzzle": "פתיחת שניהם בפאזל הקטעים",
    "Start over": "התחל מחדש",
    "Close the manuscript and the Reading Desk and show the start page. What you opened stays in Recently Viewed.":
        "סגירת כתב היד ושולחן העיון וחזרה לעמוד הפתיחה. מה שפתחתם נשאר בנצפו לאחרונה.",
    "Filter": "סינון",
    "Show more": "הצג עוד",
    "All other libraries, A-Z": "שאר הספריות, לפי סדר האלפבית",
    "Place on the shelf": "המקום על המדף",
    "{index} of {total}": "{index} מתוך {total}",
    "At the start of the shelf": "בתחילת המדף",
    "At the end of the shelf": "בסוף המדף",
    "Previous on the shelf: {shelfmark}": "הקודם על המדף: {shelfmark}",
    "Next on the shelf: {shelfmark}": "הבא על המדף: {shelfmark}",
    # Quick View and the Manuscript Viewer, after a step along the shelf: the way back to the result
    "Back to {shelfmark}": "חזרה אל {shelfmark}",
    "Back to the result you came from": "חזרה לתוצאה שממנה יצאתם",
    "Shown inside {place}": "מוצג בתוך {place}",
    "Part: {part}": "חלק: {part}",
})
# The desktop's Joins Lab (desktop/joins_*.py): what the website's has no words for.
TRANSLATIONS.update({
    "Fragment:": "קטע:",
    "Clear search": "נקה",
    "Close the fragment, with its results and your marks": "סגירת הקטע, עם התוצאות והסימונים שלך",
    "On a line": "בשורה אחת",
    "On the next line": "בשורה הבאה",
    "Which line": "באיזו שורה",
    "The whole line": "כל השורה",
    "It is a whole line.": "זו שורה שלמה.",
    "A word or a few on each line. A slash between words means or.":
        "מילה או כמה מילים בכל שורה. לוכסן בין מילים פירושו \"או\".",
    "Work from it": "עבודה מהקטע הזה",
    "Open a torn fragment, and look for its other piece: by what it looks like, by the words that stood at the tear, or by a search of the texts.":
        "פתחו קטע קרוע, וחפשו את החלק החסר: לפי המראה, לפי המילים שהיו במקום הקרע, או בחיפוש בטקסטים.",
})
# Browse opened from a search result: the bar to the search's other results.
TRANSLATIONS.update({
    "Search results": "תוצאות החיפוש",
    "Result {index} of {total}": "תוצאה {index} מתוך {total}",
    "Back to the search results": "חזרה לתוצאות החיפוש",
    "Back to Quick View": "חזרה למבט מהיר",
    "Shelfmark {index} of {total}": "מספר מדף {index} מתוך {total}",
})
# The shelf picker's limits when ticking (shared/shelfmark_tree_limits.py).
TRANSLATIONS.update({
    "Up to {n} shelfmarks here": "עד {n} מספרי מדף כאן",
    "Up to {n} fragments here": "עד {n} קטעים כאן",
    "The Reading Desk holds up to {n} pages; these would make {total}": "שולחן העיון מכיל עד {n} עמודים; אלה יגיעו ל־{total}",
    "Too many to choose here (up to {n})": "יותר מדי לבחירה כאן (עד {n})",
})
# The Reading Desk loading several from the shelf.
TRANSLATIONS.update({
    "Loading {n} shelfmarks...": "טוען {n} מספרי מדף...",
})
# Pick from the shelf, several at once (shelf tree picker).
TRANSLATIONS.update({
    "Save as a list": "שמירה כרשימה",
    "Tick shelfmarks, or a whole volume, to choose them.": "סמנו סימני מדף, או כרך שלם, כדי לבחור אותם.",
    "{n} shelfmarks chosen": "{n} מספרי מדף מסומנים",
    "1 shelfmark chosen": "מספר מדף אחד מסומן",
    "Select all in {name}": "בחירת הכל ב־{name}",
    "Choose all of it": "בחירת הכל",
    "You signed in or out in another tab. Open the shelf again.": "נכנסתם לחשבון או יצאתם ממנו בלשונית אחרת. פתחו את המדף מחדש.",
    "Your choice could not be kept in this browser; it stays while this window is open.": "לא ניתן לשמור את הבחירה בדפדפן זה; היא נשמרת כל עוד החלון פתוח.",
    "The choice could not be applied. It is kept; try again.": "לא ניתן היה להחיל את הבחירה. היא נשמרה; נסו שוב.",
    "{n} are still chosen": "{n} עדיין מסומנים",
    "List name": "שם הרשימה",
    "The list was made, but not everything was added to it. Try again to add the rest.": "הרשימה נוצרה, אך לא הכל נוסף אליה. נסו שוב כדי להוסיף את השאר.",
    "Saved as a list: {name}": "נשמר כרשימה: {name}",
    "From the shelf": "מהמדף",
    "Exclude shelfmarks from the shelf": "החרגת מספרי מדף מהמדף",
    "Exclude them": "החרגה",
    "Choose whole volumes or single shelfmarks, library by library": "בחירת כרכים שלמים או סימני מדף בודדים, ספרייה אחר ספרייה",
})
# Several at once from the shelf on the desktop: the Reading Desk, the Puzzle and a list (shelf tree
# picker; the web's keys and Hebrew, word for word)
TRANSLATIONS.update({
    "Add from the shelf": "הוספה מהמדף",
    "Add them to this list": "הוסף אותם לרשימה זו",
    "{n} added to the list": "{n} נוספו לרשימה",
    "Add them to the puzzle": "הוסף אותם לפאזל",
    "Add them all to the Reading Desk": "הוסף את כולם לשולחן העיון",
    "Several to the Reading Desk": "כמה לשולחן העיון",
    "Pick several from the shelf for the Reading Desk": "בחירת כמה כתבי יד מהמדף לשולחן העיון",
    "{n} added to the Reading Desk": "{n} נוספו לשולחן העיון",
    "At most {n} are added at a time": "לכל היותר {n} נוספים בכל פעם",
})
# Browse's one shelf button: the switch in its picker's header to several, opened in the
# Reading Desk (the web's keys and Hebrew, word for word)
TRANSLATIONS.update({
    "Open more than one": "פתיחת כמה כתבי יד",
    "Open them in the Reading Desk": "פתח אותם בשולחן העיון",
})
# A join from the shelf, several fragments at once: the Joins dialog's fragment B (shelf tree
# picker; a join holds any number of fragments; the web's keys and Hebrew, word for word)
TRANSLATIONS.update({
    "Add them to the join": "הוסף אותם לצירוף",
    "A join takes at most {n} fragments at a time": "לכל היותר {n} קטעים בצירוף אחד בכל פעם",
    "{n} joins created": "{n} צירופים נוצרו",
    "Not created: {}": "לא נוצרו: {}",
})
# The shelf picker: a click chooses and a button opens, whole
# nodes only by "Select all", and the pane that shows the shelfmark clicked last (both apps)
TRANSLATIONS.update({
    "Tick shelfmarks to choose them.": "סמנו סימני מדף כדי לבחור אותם.",
    "Choose a shelfmark to see it here": "בחרו מספר מדף כדי לראות אותו כאן",
    "Other shelfmarks": "מספרי מדף נוספים",
})
# The shelf picker: the pane's labelled fields and its text box, the joins
# and links blocks, and the signs on the rows (both apps)
TRANSLATIONS.update({
    "With text": "עם טקסט",
    "Pages with text": "עמודים עם טקסט",
    "Bibliography entries": "פריטי ביבליוגרפיה",
    "Page {n}": "עמוד {n}",
    "Links": "קישורים",
    "Scholarly transcription": "תעתיק מדעי",
})
# The shelf picker, web: the Puzzle takes what fits its canvas from a hand-off
TRANSLATIONS.update({
    "The puzzle holds up to {n} fragments. Not added: {m}": "הפאזל מכיל עד {n} קטעים. לא נוספו: {m}",
})
# The shelf picker, web: the pane's text box, page by page, and a join's box
TRANSLATIONS.update({
    "Choose {name}": "בחירת {name}",
})

# The desktop Reading Desk's image side (desktop/reading_desk_images.py, reading_desk_puzzles.py;
# GS-294). Its puzzle and move up / down strings are the website's, in the Reading Desk block above.
TRANSLATIONS.update({
    # The desk's text pane (genizah_app.py::_browse_rd_render_text): a fragment's line
    "Change version": "שנה גרסה",
    "fragment": "קטע",
    # The desktop composes a puzzle's picture itself, and says when fragments were left out of it.
    "Some fragments' images could not be loaded: {missing} of {total}.":
        "חלק מתמונות הקטעים לא נטענו: {missing} מתוך {total}.",
})

# The shelf picker's views: the shelfmarks as a list, a table or thumbnails (both apps)
TRANSLATIONS.update({
    "Show as a list": "הצגה כרשימה",
    "Show as a table": "הצגה כטבלה",
    "Show as thumbnails": "הצגה בתמונות ממוזערות",
})
# Browse on a phone: View All's words, which a phone now shows instead of its icon
# alone
TRANSLATIONS.update({
    "All pages": "כל העמודים",
    "One page": "עמוד אחד",
})
# The shelf picker: the details pane hidden or shown, its joins all at once,
# its pages, and the extra large thumbnails (both apps)
TRANSLATIONS.update({
    "Show or hide the details pane": "הצגה או הסתרה של חלונית הפרטים",
    "Choose all the joins": "בחר את כל הצירופים",
    "Untick all the joins": "בטל את סימון כל הצירופים",
    "Image {n} of {total}": "תמונה {n} מתוך {total}",
    "One image": "תמונה אחת",
    "All images": "כל התמונות",
    "One image of each manuscript, or all of its images": "תמונה אחת מכל כתב יד, או כל התמונות שלו",
    "+{n} more": "עוד {n}",
    "See the other images": "לראות את שאר התמונות",
    "Previous image": "תמונה קודמת",
    "Next image": "תמונה הבאה",
})
# The shelf picker's quick look: one shelfmark's picture filling the picker (both apps)
TRANSLATIONS.update({
    "Quick look": "מבט מהיר",
    "Previous shelfmark": "מספר המדף הקודם",
    "Next shelfmark": "מספר המדף הבא",
    "{n} of {total}": "{n} מתוך {total}",
    "Chosen": "נבחר",
    "Back to the list": "חזרה לרשימה",
})
# "Also very short passages": the second letter-level search and its group (both apps)
TRANSLATIONS.update({
    "Also very short passages": "גם קטעים קצרים מאוד",
    "Found only in very short passages": "נמצאו רק בקטעים קצרים מאוד",
    "Further very short passages": "קטעים קצרים מאוד נוספים",
    "Another page of this manuscript": "דף נוסף של כתב היד",
    "A further passage on this page": "קטע נוסף בדף זה",
    "Searching very short passages…": "מחפש קטעים קצרים מאוד…",
    "No further manuscripts were found in very short passages.":
        "לא נמצאו כתבי יד נוספים בקטעים קצרים מאוד.",
    "Very short passages were not searched: the first search did not finish.":
        "לא נעשה חיפוש בקטעים קצרים מאוד: החיפוש הראשון לא הסתיים.",
    "The search was stopped before very short passages were searched.":
        "החיפוש הופסק לפני החיפוש בקטעים קצרים מאוד.",
    "The search for very short passages was stopped; this group is incomplete.":
        "החיפוש בקטעים קצרים מאוד הופסק; הקבוצה חלקית.",
    "The search for very short passages failed for {n} of the witnesses; this group is incomplete.":
        "החיפוש בקטעים קצרים מאוד נכשל עבור {n} מהעדים; הקבוצה חלקית.",
    "Some pages could not be loaded; manuscripts may be missing from this group.":
        "חלק מהדפים לא נטענו; ייתכן שחסרים כתבי יד בקבוצה זו.",
    "Some pages of the first search could not be loaded; a manuscript listed above may appear here too.":
        "חלק מדפי החיפוש הראשון לא נטענו; ייתכן שכתב יד שמופיע למעלה מופיע גם כאן.",
    "Manuscripts found only in very short passages are not kept when the page reloads: search again to see them.":
        "כתבי יד שנמצאו רק בקטעים קצרים מאוד אינם נשמרים בטעינה מחדש של הדף: יש לחפש שוב כדי לראותם.",
    # The desktop's two groups, their Manuscript Viewer names, and conditions refused
    "Further very short passages, in manuscripts listed above":
        "קטעים קצרים מאוד נוספים, בכתבי יד שברשימה למעלה",
    "The search for very short passages failed; this group is incomplete.":
        "החיפוש בקטעים קצרים מאוד נכשל; הקבוצה חלקית.",
    "Found only in very short passages group": "נמצאו רק בקטעים קצרים מאוד",
    "Further very short passages group": "קטעים קצרים מאוד נוספים",
    "Conditions do not work with \"Also very short passages\". Choose another passage length, or remove the conditions.":
        "תנאים אינם פועלים עם \"גם קטעים קצרים מאוד\". יש לבחור אורך קטע אחר, או להסיר את התנאים.",
})
# Marked words in a letter-level search: *word* in the source text (both apps)
TRANSLATIONS.update({
    "Mark a word or phrase unique to the text you are searching for *with an asterisk on each side* to single out the passages that contain it":
        "סמנו מילה או ביטוי ייחודיים לטקסט שאתם מחפשים *בכוכביות משני צדדיהם* כדי לסמן במיוחד קטעים המכילים דווקא אותם",
    "Show only parallels with a marked word nearby": "הצג רק מקבילות שלידן נמצאה מילת זיהוי",
    "{n} of {m} shelfmarks": "{n} מתוך {m} מספרי מדף",
    "No manuscript in this list has a marked word beside its parallel.":
        "באף כתב יד ברשימה זו לא נמצאה מילת זיהוי ליד המקבילה.",
    "Marked word nearby: {words}": "מילת זיהוי בסמוך: {words}",
    "Marked word: {word}": "מילת זיהוי: {word}",
})
# The "?" help of the search options (shared/option_help.py; both apps and both Help pages)
TRANSLATIONS.update({
    "Help: {name}": "עזרה: {name}",
    # Search mode (the Search tab's list; "Search mode" and the labels are older keys)
    "Where the query is looked for, and how closely it must match.":
        "היכן מחפשים את השאילתה, ועד כמה עליה להתאים.",
    "The words exactly as typed, with no spelling variants. The fastest mode; it does not allow for misreadings.":
        "המילים בדיוק כפי שהוקלדו, בלי חילופי כתיב. המצב המהיר ביותר, לא מתחשב בשיבושי קריאה.",
    "Common spelling variants too, such as dalet for resh; a higher level finds more, more slowly and with more noise. For a word you expect in another spelling. Choose Fuzzy in it to find near spellings instead: when a phrase finds nothing, try it first.":
        'גם חילופי כתיב נפוצים, כמו ד\' במקום ר\'; רמה גבוהה יותר מוצאת יותר, לאט יותר ועם יותר רעש. למילה שאתם מצפים למצוא בכתיב אחר. בחרו בו "מקורב" כדי למצוא כתיב קרוב במקום זאת: כשצירוף מילים אינו מוצא דבר, נסו אותו קודם.',
    # Fuzzy inside Variants: the mode list's name for its hidden Fuzzy choice, and the line
    # under Variants.
    "Variants · Fuzzy (~)": "וריאנטים · מקורב (~)",
    "Includes Fuzzy (~)": "כולל מקורב (~)",
    "Formerly Responsa Project. Query syntax in the style of the Bar-Ilan Responsa Project: prefixes, suffixes, spellings, wildcards and distances, typed or built in a table. For word forms, wildcards and words near each other. Choose Regex in it to search with a regular expression instead.":
        'לשעבר פרויקט השו"ת. תחביר שאילתות בסגנון פרויקט השו"ת של אוניברסיטת בר-אילן: תחיליות, סיומות, כתיב, תווים כלליים ומרחקים, בהקלדה או בבונה שאילתות טבלאי. לצורות של מילה, לתווים כלליים ולמילים קרובות זו לזו. בחרו בו "ביטוי רגולרי" כדי לחפש בביטוי רגולרי במקום זאת.',
    "The catalogue titles of the works, not the text of the manuscripts.":
        "כותרות החיבורים בקטלוג, לא הטקסט של כתבי היד.",
    "Catalog (%)": "קטלוג (%)",
    "The catalogue records about the manuscripts, in Hebrew and English; one result per manuscript. For names, places, subjects and dates in the catalogue descriptions.":
        "רשומות הקטלוג על כתבי היד, בעברית ובאנגלית; תוצאה אחת לכל כתב יד. לשמות, מקומות, נושאים ותאריכים שבתיאורי הקטלוג.",
    "Manuscripts by their shelfmark.": "כתבי יד לפי מספר המדף שלהם.",
    "Manuscripts by the topic tags of the Princeton Geniza Project.":
        "כתבי יד לפי תגיות הנושא של פרויקט הגניזה של פרינסטון.",
    "The sign in brackets, typed before the query with a space after it, chooses that mode.":
        "הסימן שבסוגריים, כשמקלידים אותו לפני השאילתה ואחריו רווח, בוחר את המצב הזה.",
    # Variant Level (the Search tab; "Variant Level", the levels and "Num Changes" are older keys)
    "How widely letters are swapped, and how many letters in each word.":
        "עד כמה מחליפים אותיות, וכמה אותיות בכל מילה.",
    "Only the most common swaps.": "רק חילופי האותיות הנפוצים ביותר.",
    "More kinds of swap: more results, more slowly.":
        "סוגים נוספים של חילופים: יותר תוצאות, לאט יותר.",
    "The most kinds of swap: the most results, the slowest, with more noise.":
        "הכי הרבה סוגי חילופים: הכי הרבה תוצאות, הכי לאט, ועם יותר רעש.",
    "Where Settings turns on the slider, it sets the level in finer steps.":
        "כשסרגל הבחירה מופעל בהגדרות, הוא קובע את הרמה בצעדים קטנים יותר.",
    "The × box: how many letters in each word may be swapped. Each level keeps its own number.":
        "תיבת ה-×: כמה אותיות בכל מילה מותר להחליף. לכל רמה מספר משלה.",
    # Responsa-style search (the Search tab's Responsa row; the switches' labels are older keys)
    "Responsa-style search": 'חיפוש בסגנון פרויקט השו"ת',
    "Ways to widen the search for each word.":
        "דרכים להרחיב את החיפוש של כל מילה.",
    "Standard (Responsa Project style)": "סטנדרטי (סגנון פרויקט השו\"ת)",
    "Responsa Project style": "סגנון פרויקט השו\"ת",
    "Standard syntax": "תחביר סטנדרטי",
    "Words as typed, and signs that act on a single word.":
        "המילים כפי שהוקלדו, וסימנים שפועלים על מילה אחת.",
    "Common spelling variants of each word too.": "גם חילופי כתיב נפוצים של כל מילה.",
    "Each word also with the Arabic article before it, alone or after a preposition (ואל, באל, לל and the like).":
        "כל מילה גם עם תווית היידוע הערבית (אל) לפניה, לבדה או אחרי מילית (ואל, באל, לל וכדומה).",
    "A word also found when spaces split its letters, as in some automatic transcriptions.":
        "מילה נמצאת גם כשרווחים מפרידים בין אותיותיה, כמו בחלק מהתעתיקים האוטומטיים.",
    "The words in the order typed or in reverse.": "המילים בסדר שהוקלדו או בסדר ההפוך.",
    # one line per sign; the English labels are Latin. "*" is the same in both languages, and
    # is here because the Hebrew web Help looks every string up strictly.
    "*": "*",
    "#word": "#מילה",
    "word#": "מילה#",
    "%word": "%מילה",
    "(a/b)": "(א/ב)",
    "-word": "-מילה",
    "|word / word|": "|מילה / מילה|",
    "With grammatical prefixes too: ו, ה, ב, כ, ל, מ, ש and their combinations (\u200f#שלום: ושלום, השלום, בשלום).":
        "גם עם תחיליות דקדוקיות: ו, ה, ב, כ, ל, מ, ש וצירופיהן (#שלום: ושלום, השלום, בשלום).",
    "With grammatical suffixes too: plural endings and possessive suffixes (שלום#: שלומו, שלומם, שלומות).":
        "גם עם סיומות דקדוקיות: סיומות ריבוי וכינויי קניין (שלום#: שלומו, שלומם, שלומות).",
    "In plene and defective spelling too (\u200f%שלום: שלם).": "גם בכתיב מלא וחסר (%שלום: שלם).",
    "Any string of letters, even none, at the start of a word, inside it or at its end (כ*נים: כנים, כהנים, כוהנים).":
        "כל רצף של אותיות, גם ריק, בתחילת המילה, בתוכה או בסופה (כ*נים: כנים, כהנים, כוהנים).",
    "Any one of the words in the brackets.": "כל אחת מהמילים שבסוגריים.",
    "Rules the word out: results that contain it are not shown.":
        "שולל את המילה: תוצאות שהיא מופיעה בהן אינן מוצגות.",
    "The word opens a line (| before it) or ends one (| after it).":
        "המילה פותחת שורה (| לפניה) או חותמת שורה (| אחריה).",
    "Builds the same kind of query in a table, without typing the signs.":
        "בונה שאילתה כזאת בטבלה, בלי להקליד את הסימנים.",
    # The Advanced row's Regex choice, the mode list's name for it, and its "?" (a short tutorial)
    "Advanced (&) · Regex": "מתקדם (&) · ביטוי רגולרי",
    "Regular expressions": "ביטויים רגולריים",
    # The tutorial's labels are the signs themselves, the same in both languages.
    ".": ".", "[ ]": "[ ]", "[^ ]": "[^ ]", "?": "?", "+": "+", "{n,m}": "{n,m}", "|": "|",
    "( )": "( )", "\\b": "\\b", "\\w, \\s": "\\w, \\s", "^, $": "^, $",
    "A pattern that describes the text sought. It is found anywhere in the text, also inside a word.":
        "תבנית שמתארת את הטקסט המבוקש. היא נמצאת בכל מקום בטקסט, גם בתוך מילה.",
    "Any one character, a space too, but not a line break (ש.ם: שלם, שים).":
        "תו אחד כלשהו, גם רווח, אבל לא מעבר שורה (ש.ם: שלם, שים).",
    "Any one of the characters in the brackets; א-ת in them is any Hebrew letter (ה[מנ]ה: המה, הנה).":
        "אחד מהתווים שבסוגריים; א-ת בתוכם הוא כל אות עברית (ה[מנ]ה: המה, הנה).",
    "Any one character but those in the brackets, a line break too.":
        "תו אחד כלשהו חוץ מאלה שבסוגריים, גם מעבר שורה.",
    "What comes before it, once or not at all (שלו?ם: שלם, שלום).":
        "מה שלפניו, פעם אחת או אף לא פעם (שלו?ם: שלם, שלום).",
    "What comes before it, any number of times, even none (כו*הנים: כהנים, כוהנים).":
        "מה שלפניו, מספר פעמים כלשהו, גם אף לא פעם (כו*הנים: כהנים, כוהנים).",
    "What comes before it, once or more (הו+א: הוא, הווא).":
        "מה שלפניו, פעם אחת או יותר (הו+א: הוא, הווא).",
    "What comes before it, from n to m times ([א-ת]{3,5}: three to five letters in a row).":
        "מה שלפניו, בין n ל-m פעמים ([א-ת]{3,5}: שלוש עד חמש אותיות ברצף).",
    "The pattern before it or the one after it (שלום|שלם).":
        "התבנית שלפניו או התבנית שאחריו (שלום|שלם).",
    "A group: | and the repeat signs act on all of it ((ו|ה)?שלום: שלום, ושלום, השלום); \\1 finds again what the first group found.":
        "קבוצה: | וסימני החזרה פועלים על כולה ((ו|ה)?שלום: שלום, ושלום, השלום); \u2066\\1\u2069 מוצא שוב את מה שהקבוצה הראשונה מצאה.",
    "A word edge: \\bאב\\b finds אב as a word of its own, not inside אבא. Niqqud, quotation marks, geresh and maqaf are not part of a word.":
        "גבול מילה: \u2066\\bאב\\b\u2069 מוצא את אב כמילה בפני עצמה, לא בתוך אבא. ניקוד, מירכאות, גרש ומקף אינם חלק ממילה.",
    "A letter or a digit (\\w); a space or a line break (\\s).":
        "אות או ספרה (\u2066\\w\u2069); רווח או מעבר שורה (\u2066\\s\u2069).",
    "The start and the end of a page's text, not of each line; with (?m) at the start of the pattern, of each line.":
        "תחילת הטקסט של עמוד וסופו, לא של כל שורה; עם \u2066(?m)\u2069 בתחילת התבנית, של כל שורה.",
    "\\ before a sign finds the sign itself (\\. finds a full stop).":
        "\\ לפני סימן מוצא את הסימן עצמו (\u2066\\.\u2069 מוצא נקודה).",
    "The text is read as transcribed, niqqud included: a pattern without niqqud does not find a pointed word.":
        "הטקסט נקרא כפי שתועתק, עם הניקוד: תבנית בלי ניקוד אינה מוצאת מילה מנוקדת.",
    "A pattern with [ or ] in it reads the text with the square brackets of the transcription; any other pattern reads it without them.":
        "תבנית שיש בה \u2066[\u2069 או \u2066]\u2069 קוראת את הטקסט עם הסוגריים המרובעים של התעתיק; כל תבנית אחרת קוראת אותו בלעדיהם.",
    # Search method
    # This text names only what actually differs between the two engines --
    # speed, and how much of the result list is worth reading. It does not claim
    # as a DIFFERENCE something both of them do: nikkud and line breaks (the chunk
    # engine strips nikkud per token at tokenization, and both treat a newline as
    # an ordinary separator), or tolerance of spelling and transcription
    # differences (chunk search's Variants and Fuzzy modes do that job). Older
    # keys making those claims were deleted rather than kept for open pages:
    # nothing referenced them, and a rejected claim left in the table is one a
    # future surface can copy back out of it.
    "Two ways to look for parallels. Neither replaces the other.":
        "שתי דרכים לחפש מקבילות. אף אחת מהן אינה מחליפה את האחרת.",
    "Compares runs of letters. Faster, with fewer irrelevant results.":
        "משווה רצפי אותיות. מהיר יותר, עם פחות תוצאות לא רלוונטיות.",
    "Compares short runs of words. The older method: slower, but offers Exact / Variants / Fuzzy modes and cross-paragraph filtering.":
        "משווה רצפים קצרים של מילים. השיטה הוותיקה: איטית יותר, אך מציעה מצבי מדויק / וריאנטים / מקורב, וסינון חוצה-פסקאות.",
    "Pages with only a line or two of text are found only by chunk search.":
        "דפים שיש בהם רק שורה או שתיים של טקסט נמצאים רק בחיפוש מקטעים.",
    # Match width
    "How far a manuscript may differ from your text and still count as a match.":
        "עד כמה כתב יד יכול להיות שונה מהטקסט ועדיין להיחשב התאמה.",
    "Only copies almost identical to your text.": "רק עותקים כמעט זהים לטקסט.",
    "A little more difference allowed.": "מותרים קצת יותר הבדלים.",
    "More difference still.": "מותרים עוד יותר הבדלים.",
    "Damaged and reworked copies too; the strongest matches still come first.":
        "גם עותקים פגומים ומעובדים; ההתאמות החזקות עדיין ראשונות.",
    "The most difference; expect irrelevant results.": "הכי הרבה הבדלים; יותר תוצאות לא רלוונטיות.",
    # Passage length
    "Whether a short shared passage counts as a match.": "האם קטע משותף קצר נחשב התאמה.",
    "Substantial overlap only.": "רק חפיפה משמעותית.",
    "Piyyutim, quotations and badly damaged copies that share only a phrase too; more results to go through.":
        "גם פיוטים, ציטוטים ועותקים פגומים מאוד שחולקים צירוף אחד בלבד; יותר תוצאות לעבור עליהן.",
    "Possible short quotations and damaged parallels too, in a group of their own.":
        "גם ציטוטים קצרים ומקבילות פגומות אפשריים, בקבוצה משלהם.",
    "Only manuscripts whose match covers at least 120 letters of your text (half of it, if your text is shorter).":
        "רק כתבי יד שההתאמה בהם מכסה 120 אותיות לפחות מהטקסט (או מחציתו, אם הוא קצר יותר).",
    # Search depth
    "How much of the corpus the search examines.": "כמה מן הקורפוס החיפוש בודק.",
    "Enough for most texts.": "מספיק לרוב הטקסטים.",
    "More manuscripts, damaged and reworked copies too. Long texts gain the most.":
        "יותר כתבי יד, גם עותקים פגומים ומעובדים. טקסטים ארוכים מרוויחים הכי הרבה.",
    "The most manuscripts, in the longest time.": "הכי הרבה כתבי יד, בזמן הארוך ביותר.",
    "A deep search cannot be interrupted once it has started.": "לא ניתן להפסיק חיפוש עמוק לאחר שהתחיל.",
    # Search Mode
    "How closely the manuscripts must match the words of the text.":
        "עד כמה כתבי היד צריכים להתאים למילות הטקסט.",
    "The words as written, as whole words.": "המילים כפי שנכתבו, כמילים שלמות.",
    "Common spelling variants too.": "גם חילופי כתיב נפוצים.",
    "Near spellings too, with a letter added, dropped, changed or swapped (two in words of five letters or more).":
        "גם כתיב קרוב, עם אות שנוספה, נשמטה, הוחלפה או החליפה מקום (שתיים במילים של חמש אותיות ומעלה).",
    # Fuzzy in the Variant Level "?" (shared/option_help.py, variant_options)
    "Near spellings too, with a letter added, dropped, changed or swapped (two in words of five letters or more). A word of one or two letters is searched with the spelling variants of the Maximum level instead. A good next try when Exact finds nothing: it also finds words the automatic transcription misread.":
        'גם כתיב קרוב, עם אות שנוספה, נשמטה, הוחלפה או החליפה מקום (שתיים במילים של חמש אותיות ומעלה). במילה של אות אחת או שתיים החיפוש נעשה במקום זאת בחילופי הכתיב של הדרגה "מרבי". כדאי לנסות כש"מדויק" אינו מוצא דבר: הוא מוצא גם מילים שהתעתיק האוטומטי קרא לא נכון.',
    "The slider beside it: how many kinds of letter swap are tried, the most common first. Higher finds more spellings, more slowly and with more noise.":
        "סרגל הבחירה שלידו: כמה סוגים של חילופי אותיות לנסות, הנפוצים קודם. ערך גבוה מוצא יותר צורות כתיב, לאט יותר ועם יותר רעש.",
    "how many kinds of letter swap are tried.": "כמה סוגים של חילופי אותיות לנסות.",
    "how many letters in a word may change.": "כמה אותיות במילה מותר לשנות.",
    # Chunk size
    "The text is divided into chunks of this many words.": "הטקסט מחולק למקטעים באורך של מספר מילים זה.",
    "Fewer words: more results, including chance matches.": "פחות מילים: יותר תוצאות, כולל התאמות מקריות.",
    "More words: fewer results, and surer ones.": "יותר מילים: פחות תוצאות, ובטוחות יותר.",
    # Max frequency
    "A run of words found on more than this many pages counts as a common phrase, such as a verse or a formula.":
        "רצף מילים שנמצא ביותר עמודים ממספר זה נחשב לביטוי נפוץ, כגון פסוק או נוסחה.",
    "The pages where it is found go to the Filtered group.": "העמודים שבהם הוא נמצא עוברים לקבוצת המסוננים.",
    "Raise it if too much ends up there; at 50 or more, nothing is filtered this way.":
        "הגדילו את המספר אם יותר מדי עובר לשם; ב-50 ומעלה שום דבר אינו מסונן כך.",
    # Max frequency, counting pages that hold the phrase (COMPOSITION_PHRASE_CANDIDATES_ENABLED)
    "A run of words found, in this order, on more than this many pages counts as a common phrase, such as a verse or a formula.":
        "רצף מילים שנמצא, בסדר הזה, ביותר עמודים ממספר זה נחשב לביטוי נפוץ, כגון פסוק או נוסחה.",
    "The pages where it is found go to the Filtered group, unless a less common run of words from the text is found there too.":
        "העמודים שבהם הוא נמצא עוברים לקבוצת המסוננים, אלא אם נמצא בהם גם רצף מילים פחות נפוץ מן הטקסט.",
    "Raise it if too much ends up there.": "הגדילו את המספר אם יותר מדי עובר לשם.",
    # Min. chunk matches
    "A result is listed only when at least this many different chunks of the text are found in it.":
        "תוצאה מוצגת רק אם נמצאו בה לפחות מספר זה של מקטעים שונים מהטקסט.",
    "Raise it to drop results that share only one phrase with the text.":
        "הגדילו את המספר כדי להשמיט תוצאות שחולקות עם הטקסט ביטוי אחד בלבד.",
    "When Paragraph search is \"Cross-paragraph only\" or \"Full + Cross-paragraph boost\", this number is not used; \"Min. cross-paragraph matches\" in \"Advanced cross-paragraph settings\" takes its place.":
        "כשחיפוש הפסקאות מוגדר ל\"חוצה-פסקאות בלבד\" או ל\"מלא + העדפת חוצה-פסקאות\", המספר הזה אינו בשימוש; במקומו קובע \"מינימום התאמות חוצות-פסקאות\" שב\"הגדרות חוצה-פסקאות מתקדמות\".",
    # Paragraph search
    "Whether a match may, or must, run across a paragraph break in the text.":
        "האם התאמה רשאית, או חייבת, לחצות מעבר פסקה בטקסט.",
    "Useful when the text is made of several paragraphs, each of which may on its own be quoted in another work or quote one, while the sequence of paragraphs belongs to this work alone. For example: a sequence of blessings (the morning blessings, the Amidah), of piyyut stanzas, or of paragraphs in a Talmud commentary.":
        "שימושי כשהטקסט מורכב מכמה פסקאות, שכל אחת מהן לבדה יכולה להיות מצוטטת בחיבור אחר או לצטט חיבור אחר, אבל רצף הפסקאות מאפיין רק את החיבור עצמו. לדוגמה: רצף ברכות (ברכות השחר, שמונה עשרה), רצף בתי פיוט, או רצף פסקאות בפירוש על הגמרא.",
    "Every chunk of the text, regardless of paragraph breaks.": "כל מקטעי הטקסט, ללא קשר למעברי פסקה.",
    "Only matches whose text runs across a paragraph break in the text.":
        "רק התאמות שהטקסט התואם בהן חוצה מעבר פסקה בטקסט.",
    "Everything, with cross-paragraph matches ranked higher.": "הכול, והתאמות חוצות-פסקאות מדורגות גבוה יותר.",
    "The character that ends a paragraph in the text.": "התו שמסיים פסקה בטקסט.",
    # Lab Mode
    "An experimental search engine, for copies whose transcription is badly garbled.":
        "מנוע חיפוש ניסיוני, לעותקים שהתעתיק שלהם משובש מאוד.",
    "Each word is matched by its rarest letters, so a word with misread letters can still be found; expect more noise.":
        "כל מילה מותאמת לפי האותיות הנדירות שבה, כך שגם מילה שאותיות בה נקראו לא נכון יכולה להימצא; צפו ליותר רעש.",
    "Results with the words in order and close together come first.":
        "תוצאות שבהן המילים באות בסדרן וקרובות זו לזו מופיעות ראשונות.",
    "Checks far more candidates for each chunk. Much slower; helps when the text is made of common phrases or quotations.":
        "בודקת הרבה יותר מועמדים לכל מקטע. איטית בהרבה; עוזרת כשהטקסט עשוי מביטויים נפוצים או ציטוטים.",
    "Needs the Lab index: \"Rebuild Lab Index\", in the Lab Mode panel.":
        "דורש את אינדקס המעבדה: \"בנה מחדש אינדקס מעבדה\", בלוח מצב המעבדה.",
})

# Parallels Search: the desktop's Composition Search tab under the website's name,
# its run button (Search, not Analyze) and the chunk search's "Search again with
# the results" link under the results (genizah_app.py create_composition_tab).
TRANSLATIONS.update({
    "Open a section, with the cursor in its results (Search, Parallels Search) or its search box":
        "פתיחת לשונית, עם הסמן בתוצאות שלה (חפש, חיפוש מקבילות) או בתיבת החיפוש שלה",
    "Stop a running search (Search, Parallels Search)":
        "עצירת חיפוש שרץ (חפש, חיפוש מקבילות)",
    "Open the result (Search, Parallels Search, Personal Lists)":
        "פתיחת התוצאה (חפש, חיפוש מקבילות, רשימות אישיות)",
    "🔍 **Search for parallels**, on the Browse tab and in the viewer, sends the page you are reading to Parallels Search to find other copies of it.":
        "הכפתור 🔍 **חפש מקבילות**, בלשונית **עיון לפי מספר מדף** ובחלון הצפייה, שולח את העמוד שאתם קוראים ללשונית **חיפוש מקבילות** כדי למצוא עותקים נוספים שלו.",
    "You can search your own files! **My Library** indexes your Word, PDF, text and Excel files, so **Search** and **Parallels Search** search them too when you choose **My Library** or **Genizah and My Library**.":
        "תוכלו לחפש בקבצים שלכם! הלשונית **הספרייה שלי** מוסיפה לאינדקס את קובצי ה-Word, ה-PDF, הטקסט וה-Excel שלכם, כך שהלשוניות **חפש** ו-**חיפוש מקבילות** יחפשו גם בהם, אם בוחרים **בספרייה שלי** או **בגניזה ובספרייה שלי**.",
    "In the viewer opened from Parallels Search, **Next Manuscript ▶▶** skips the remaining pages of the fragment you are reading.":
        "בחלון הצפייה שנפתח מהלשונית **חיפוש מקבילות**, הכפתור **לכתב היד הבא ◀◀** מדלג על שאר העמודים של הקטע שאתם קוראים.",
    "The program's text (some small labels keep their size); the text in the search, parallels, identification and list results grows more. Also Ctrl+= and Ctrl+-, and Ctrl+0 for normal. The transcription has its own A- / A+ buttons.":
        "הטקסט בתוכנה (כמה תוויות קטנות נשארות בגודלן); הטקסט בתוצאות החיפוש, חיפוש המקבילות, העיון לפי זיהוי והרשימות גדל יותר. אפשר גם Ctrl+= ו-Ctrl+-, ו-Ctrl+0 לגודל הרגיל. לתעתיק יש כפתורי A- / A+ משלו.",
    "A Parallels search was interrupted last time. Resume from where it stopped?":
        "חיפוש מקבילות הופסק בפעם הקודמת. לחדש מהמקום שבו הופסק?",
    "PARALLELS REPORT SUMMARY":
        "סיכום דוח חיפוש מקבילות",
    "No Parallels Search history":
        "אין היסטוריית חיפוש מקבילות",
    # The website's Parallels Search page: its history button, and what it says on a re-run
    # from the history and on Reset.
    "Parallels Search History":
        "היסטוריית חיפוש מקבילות",
    "Re-running Parallels Search from history":
        "מריץ מחדש חיפוש מקבילות מההיסטוריה",
    "Parallels Search reset":
        "חיפוש מקבילות אופס",
    "Title of your text":
        "כותרת הטקסט",
    "Recent Parallels searches":
        "חיפושי מקבילות אחרונים",
    "Clear and start a new Parallels search":
        "נקה והתחל חיפוש מקבילות חדש",
    "Library Hide filter not applied to Search or Parallels Search":
        "הסתרת הספריות לא הוחלה על החיפוש ועל חיפוש המקבילות",
    "No results to export.":
        "אין תוצאות לייצוא.",
    "Parallels_Report":
        "דוח_חיפוש_מקבילות",
    "No parallels found.":
        "לא נמצאו מקבילות.",
    "Search again with the results":
        "חפש שוב בעזרת התוצאות",
    "Search again with the ticked results":
        "חפש שוב בעזרת התוצאות המסומנות",
    "Search again with the full text of the pages found added to yours, to reach copies your text alone does not find. Tick results first to use only those.":
        "חיפוש נוסף שבו הטקסט המלא של העמודים שנמצאו מתווסף לטקסט שלך, כדי להגיע לעותקים שהטקסט שלך לבדו אינו מוצא. סמנו תוצאות קודם כדי להשתמש רק בהן.",
    "Formerly Composition Search":
        "לשעבר: חיפוש חיבורים",
})


# --- Desktop start gate (desktop/data_location_gate.py) ---
# The data folder is missing, is an older copy or another data set, can be changed by other
# accounts, or is in use; and the answers. Hebrew-first, so each lays out RTL; folders, dates and
# drives sit in LTR isolates.
TRANSLATIONS.update({
    'Quit':
        'יציאה',
    'The program could not restart itself. Start it again.':
        'התוכנה לא הצליחה להפעיל את עצמה מחדש. הפעילו אותה שוב.',
    'Use this older copy':
        'שימוש בעותק הישן יותר',
    'Use this data':
        'שימוש בנתונים אלה',
    "The program's record of where its data is kept cannot be read.":
        'לא ניתן לקרוא את הרישום של התוכנה על המקום שבו נשמרים הנתונים שלה.',
    'If you know which folder holds your research data, choose it.':
        'אם ידוע לכם איזו תיקייה מכילה את נתוני המחקר שלכם, בחרו בה.',
    'A move of the research data has not finished, and this version of the program cannot finish it. Install the latest version of the program, then start it again.':
        'העברה של נתוני המחקר לא הסתיימה, וגרסה זו של התוכנה אינה יכולה להשלים אותה. התקינו את הגרסה העדכנית של התוכנה, ואז הפעילו אותה שוב.',
    '{folder} holds an older copy of your research data, from {date}, not the copy you were using. Lists and puzzles saved only in the copy you were using are not in it.':
        'התיקייה {folder} מכילה עותק ישן יותר של נתוני המחקר שלכם, מתאריך {date}, ולא את העותק שבו השתמשתם. רשימות ופאזלים שנשמרו רק בעותק שבו השתמשתם אינם נמצאים בו.',
    'To keep using the copy you were using, connect the drive that holds it and try again, or choose its folder.':
        'כדי להמשיך להשתמש בעותק שבו השתמשתם, חברו את הכונן שמכיל אותו ונסו שוב, או בחרו בתיקייה שלו.',
    '{folder} holds other research data, not the data you were using.':
        'התיקייה {folder} מכילה נתוני מחקר אחרים, ולא את הנתונים שבהם השתמשתם.',
    'To keep using your own data, connect the drive that holds it and try again, or choose its folder.':
        'כדי להמשיך להשתמש בנתונים שלכם, חברו את הכונן שמכיל אותם ונסו שוב, או בחרו בתיקייה שלהם.',
    '{folder} holds a copy of the research data that was being deleted.':
        'התיקייה {folder} מכילה עותק של נתוני המחקר שהיה בתהליך מחיקה.',
    'If your research data is in another folder, choose it.':
        'אם נתוני המחקר שלכם נמצאים בתיקייה אחרת, בחרו בה.',
    'Other accounts on this computer can change {folder}, so the program will not open the settings in it.':
        'חשבונות אחרים במחשב זה יכולים לשנות את התיקייה {folder}, ולכן התוכנה לא תפתח את ההגדרות שבה.',
    'The research data cannot be found. It is kept in {folder}, and drive {drive} is not connected. Connect the drive and try again.':
        'לא ניתן למצוא את נתוני המחקר. הם נשמרים בתיקייה {folder}, והכונן {drive} אינו מחובר. חברו את הכונן ונסו שוב.',
    "The research data cannot be found. It is kept in {folder}, which is not there or does not hold the program's data.":
        'לא ניתן למצוא את נתוני המחקר. הם נשמרים בתיקייה {folder}, אך התיקייה אינה קיימת או שאינה מכילה את נתוני התוכנה.',
    'If the drive now has another letter, choose the folder on it.':
        'אם לכונן יש כעת אות אחרת, בחרו בתיקייה שבו.',
    'Choose the folder that holds your research data':
        'בחירת התיקייה שמכילה את נתוני המחקר שלכם',
    'The program cannot change where its research data is kept, because it cannot write to {folder}.':
        'התוכנה אינה יכולה לשנות את המקום שבו נשמרים נתוני המחקר שלה, כי אינה יכולה לכתוב לתיקייה {folder}.',
    'The research data in this folder is in use by another copy of the program, perhaps one started by another user of this computer. Close it, then try again.':
        'נתוני המחקר בתיקייה זו נמצאים בשימוש בעותק אחר של התוכנה, אולי בעותק שהפעיל משתמש אחר במחשב זה. סגרו אותו ונסו שוב.',
    'The program cannot write to {folder}, so it cannot use it.':
        'התוכנה אינה יכולה לכתוב לתיקייה {folder}, ולכן אינה יכולה להשתמש בה.',
    'Other accounts on this computer can change this folder, so the program will not open the settings in it. Choose another folder.':
        'חשבונות אחרים במחשב זה יכולים לשנות תיקייה זו, ולכן התוכנה לא תפתח את ההגדרות שבה. בחרו בתיקייה אחרת.',
    'The folder changed while it was being checked. Choose it again.':
        'התיקייה השתנתה בזמן שנבדקה. בחרו בה שוב.',
    'The program could not record where its research data is kept. Try again.':
        'התוכנה לא הצליחה לרשום את המקום שבו נשמרים נתוני המחקר שלה. נסו שוב.',
    "This folder does not hold the program's research data. Choose the folder named GenizahSearchPro that holds it.":
        'תיקייה זו אינה מכילה את נתוני המחקר של התוכנה. בחרו בתיקייה בשם GenizahSearchPro שמכילה אותם.',
    'The record of the research data in this folder cannot be read.':
        'לא ניתן לקרוא את רישום נתוני המחקר בתיקייה זו.',
    'This folder holds a copy of the research data that was being deleted.':
        'תיקייה זו מכילה עותק של נתוני המחקר שהיה בתהליך מחיקה.',
    'This folder holds other research data, not the data you were using.':
        'תיקייה זו מכילה נתוני מחקר אחרים, ולא את הנתונים שבהם השתמשתם.',
    'This folder holds an older copy of your research data, from {date}, not the copy you were using. Lists and puzzles saved only in the copy you were using are not in it. Use this older copy?':
        'תיקייה זו מכילה עותק ישן יותר של נתוני המחקר שלכם, מתאריך {date}, ולא את העותק שבו השתמשתם. רשימות ופאזלים שנשמרו רק בעותק שבו השתמשתם אינם נמצאים בו. להשתמש בעותק הישן יותר?',
    'The research data in {folder} is in use by another copy of the program, perhaps one started by another user of this computer. Close it, then start the program again.':
        'נתוני המחקר בתיקייה {folder} נמצאים בשימוש בעותק אחר של התוכנה, אולי בעותק שהפעיל משתמש אחר במחשב זה. סגרו אותו, ואז הפעילו את התוכנה שוב.',
})


# --- Settings: where the data is kept (desktop/data_location_box.py) ---
# The first box of Data & Index. Hebrew-first, so each lays out RTL; folders, sizes, drives and
# the variable's name sit in LTR isolates.
TRANSLATIONS.update({
    'Where the data is kept':
        'מיקום הנתונים',
    'Open folder':
        'פתיחת התיקייה',
    'Uses {size}. Drive {drive} has {free} free.':
        'תופסים {size}. בכונן {drive} פנויים {free}.',
    'Drive {drive} has {free} free.':
        'בכונן {drive} פנויים {free}.',
    'Uses {size}.':
        'תופסים {size}.',
    'Indexes, settings and lists are kept in {folder}.':
        'האינדקסים, ההגדרות והרשימות נשמרים בתיקייה {folder}.',
    'Set by {name}.':
        'נקבע על ידי {name}.',
    'This copy keeps them beside the program.':
        'עותק זה שומר אותם לצד התוכנה.',
    'Earlier versions kept them there.':
        'שם שמרו אותם גרסאות קודמות.',
})


# --- Choosing a folder for the research data (desktop/data_location_pick.py) ---
# Why a folder cannot hold the data, or what to know before using it. Hebrew-first, so each lays
# out RTL; folders, sizes and file system names sit in LTR isolates.
TRANSLATIONS.update({
    '{folder} is on a network drive. The indexes and databases need a drive in this computer.':
        'התיקייה {folder} נמצאת בכונן רשת. האינדקסים ומסדי הנתונים צריכים כונן שבמחשב זה.',
    'The research data is already kept in {folder}.':
        'נתוני המחקר כבר נשמרים בתיקייה {folder}.',
    '{folder} is inside a folder that holds the research data now.':
        'התיקייה {folder} נמצאת בתוך תיקייה שמכילה כעת את נתוני המחקר.',
    '{folder} holds a folder of the research data now.':
        'התיקייה {folder} מכילה כעת תיקייה של נתוני המחקר.',
    'The program keeps its own records in {base}. Choose a folder that is neither inside it nor around it.':
        'התוכנה שומרת את הרישומים שלה בתיקייה {base}. בחרו תיקייה שאינה בתוכה ואינה מכילה אותה.',
    '{link} is a junction or a link. Choose a folder that is not reached through one.':
        'הנתיב {link} הוא צומת או קישור. בחרו תיקייה שהדרך אליה אינה עוברת דרך צומת או קישור.',
    'The program cannot check {folder}. Choose another folder.':
        'התוכנה אינה יכולה לבדוק את התיקייה {folder}. בחרו תיקייה אחרת.',
    '{folder} is reached through a drive letter that stands for another folder. Choose that folder itself.':
        'הגישה לתיקייה {folder} היא דרך אות כונן שמייצגת תיקייה אחרת. בחרו את התיקייה עצמה.',
    '{folder} is on a {fs} drive, which cannot hold a file larger than 4 GB. Choose a drive formatted as NTFS.':
        'התיקייה {folder} נמצאת בכונן {fs}, שאינו יכול להכיל קובץ גדול מ-4 GB. בחרו כונן שפורמט כ-NTFS.',
    '{folder} is on a removable drive. Keep it connected whenever you use the program.':
        'התיקייה {folder} נמצאת בכונן נשלף. השאירו אותו מחובר בכל פעם שאתם משתמשים בתוכנה.',
    '{folder} is on a drive without permissions (exFAT): anyone who has the drive can change what the program reads from it.':
        'התיקייה {folder} נמצאת בכונן ללא הרשאות (exFAT): כל מי שהכונן בידיו יכול לשנות את מה שהתוכנה קוראת ממנו.',
    "{folder} already holds folders of the program's data, without the record that says which data they are. Choose another folder.":
        'התיקייה {folder} כבר מכילה תיקיות של נתוני התוכנה, בלי הרישום שמציין של אילו נתונים הן. בחרו תיקייה אחרת.',
    "Some of the data's files would have paths longer than Windows allows in {folder}. Choose a folder with a shorter path.":
        'בתיקייה {folder} יהיו לחלק מקובצי הנתונים נתיבים ארוכים ממה ש-Windows מאפשר. בחרו תיקייה עם נתיב קצר יותר.',
    'There is not enough room for the data in {folder}: the move needs {need}, and the drive has {free} free.':
        'אין די מקום לנתונים בתיקייה {folder}: ההעברה צריכה {need}, ובכונן פנויים {free}.',
})

# --- Moving the research data (desktop/data_move.py) ---
# Why a move stopped, or what Cancel left. Hebrew-first; folders, files and errors sit in LTR
# isolates. "Nothing was changed" is said only where the move changed nothing on either disk.
TRANSLATIONS.update({
    '{folder} is not the folder the data was being moved from, or it cannot be reached. Nothing was changed.':
        'התיקייה {folder} אינה התיקייה שממנה מועברים הנתונים, או שאין אליה גישה. דבר לא שונה.',
    '{folder} is not the folder the data was being moved to, or it cannot be reached. Nothing was changed.':
        'התיקייה {folder} אינה התיקייה שאליה מועברים הנתונים, או שאין אליה גישה. דבר לא שונה.',
    '{folder} has changed since the data was copied there. Nothing was changed.':
        'התיקייה {folder} השתנתה מאז שהנתונים הועתקו אליה. דבר לא שונה.',
    'Where the data is kept has changed since the move began. Nothing was changed.':
        'מקום שמירת הנתונים השתנה מאז שההעברה התחילה. דבר לא שונה.',
    'Another copy of the program is using {folder}. Close it, then try again.':
        'עותק אחר של התוכנה משתמש בתיקייה {folder}. סגרו אותו ונסו שוב.',
    'The program cannot make its lock file in {folder}.':
        'התוכנה אינה יכולה ליצור את קובץ הנעילה שלה בתיקייה {folder}.',
    'Other accounts can change {folder}. Choose an empty folder or a new one.':
        'חשבונות משתמש אחרים יכולים לשנות את התיקייה {folder}. בחרו תיקייה ריקה או תיקייה חדשה.',
    'The older copy in {folder} cannot be deleted safely: {why}':
        'אי אפשר למחוק בבטחה את העותק הישן שבתיקייה {folder}: {why}',
    "The data's folders hold junctions or links, which cannot be moved: {paths}":
        'בתיקיות הנתונים יש צמתים או קישורים, ואי אפשר להעביר אותם: {paths}',
    'The copy of {file} does not match the original.':
        'העותק של {file} אינו תואם את המקור.',
    'The move stopped: {error}':
        'ההעברה נעצרה: {error}',
    'The data has already been moved to {folder}; there is nothing to cancel.':
        'הנתונים כבר הועברו לתיקייה {folder}; אין מה לבטל.',
    'What the move left in {folder} was not removed: that folder is not on the drive the data was being moved to, or the drive is not connected.':
        'מה שההעברה השאירה בתיקייה {folder} לא הוסר: התיקייה אינה בכונן שאליו מועברים הנתונים, או שהכונן אינו מחובר.',
})

# --- The move's window and the start gate's resume (desktop/data_move_window.py, data_location_gate.py) ---
# Hebrew-first, plural imperatives and verbal-noun buttons as in the gate's block; folders and
# files sit in LTR isolates. "Forget the move" drops the record only: ויתור, not מחיקה.
TRANSLATIONS.update({
    'Moving the research data': 'העברת נתוני המחקר',
    'Moving the research data to {folder}': 'מעבירים את נתוני המחקר לתיקייה {folder}',
    'Cancelling the move to {folder}': 'מבטלים את ההעברה לתיקייה {folder}',
    'Deleting the old copy of the research data in {folder}':
        'מוחקים את העותק הישן של נתוני המחקר בתיקייה {folder}',
    'Copy the data': 'העתקת הנתונים',
    'Check the copy': 'בדיקת העותק',
    'Delete the old copy': 'מחיקת העותק הישן',
    'Delete the older copy there': 'מחיקת העותק הישן יותר שם',
    'Cancel leaves everything in {folder}, as it was.': 'ביטול ישאיר הכול בתיקייה {folder}, כפי שהיה.',
    'The research data stays in {folder}, as it was.': 'נתוני המחקר נשארים בתיקייה {folder}, כפי שהיו.',
    'The research data is kept in {folder}.': 'נתוני המחקר נשמרים בתיקייה {folder}.',
    'The research data is now in {folder}. The old copy is being deleted.':
        'נתוני המחקר נמצאים עכשיו בתיקייה {folder}. העותק הישן נמחק כעת.',
    "The move stopped because of a fault in the program. The details are in the program's log.":
        'ההעברה נעצרה בגלל תקלה בתוכנה. הפרטים נמצאים ביומן של התוכנה.',
    'The research data was moved': 'נתוני המחקר הועברו',
    'The move was cancelled': 'ההעברה בוטלה',
    'The move did not finish': 'ההעברה לא הסתיימה',
    'The research data is now kept in {folder}.': 'נתוני המחקר נשמרים עכשיו בתיקייה {folder}.',
    'Some files of the old copy in {folder} could not be deleted yet. The program tries again each time it starts.':
        'חלק מקובצי העותק הישן שבתיקייה {folder} עדיין לא נמחקו. התוכנה תנסה שוב בכל הפעלה.',
    'The copy in {folder} was kept. It is an older copy now: what you save from now on is not in it.':
        'העותק שבתיקייה {folder} נשמר. מעתה הוא עותק ישן: מה שתשמרו מעכשיו לא יהיה בו.',
    'The copy in {folder} was deleted.': 'העותק שבתיקייה {folder} נמחק.',
    'These files of the old copy in {folder} were kept, because the new copy does not hold the same bytes:':
        'הקבצים האלה של העותק הישן שבתיקייה {folder} נשמרו, כי העותק החדש אינו מכיל אותם בדיוק כפי שהם:',
    'These folders in {folder} were kept, because they may hold work saved after the move stopped:':
        'התיקיות האלה שבתיקייה {folder} נשמרו, כי ייתכן שיש בהן עבודה שנשמרה אחרי שההעברה נעצרה:',
    'and {n} more': 'ועוד {n}',
    'The move was cancelled. The research data is still in {folder}, as it was.':
        'ההעברה בוטלה. נתוני המחקר עדיין בתיקייה {folder}, כפי שהיו.',
    'The research data is still in {folder}. The move is not finished: the program asks what to do with it.':
        'נתוני המחקר עדיין בתיקייה {folder}. ההעברה לא הסתיימה: התוכנה תשאל מה לעשות בה.',
    'The move did not run. Nothing was changed.': 'ההעברה לא בוצעה. דבר לא שונה.',
    'Continue the move': 'המשך ההעברה',
    'Cancel the move': 'ביטול ההעברה',
    'Forget the move': 'ויתור על ההעברה',
    'A move of the research data to {to} did not finish.': 'העברת נתוני המחקר לתיקייה {to} לא הסתיימה.',
    'Continue it, or cancel it: the data then stays in {folder}, as it was.':
        'אפשר להמשיך בה או לבטל אותה: אז הנתונים יישארו בתיקייה {folder}, כפי שהיו.',
    'A move of the research data to {to} did not finish, and the record of where the data is kept names neither the folder it was moving from nor the one it was moving to.':
        'העברת נתוני המחקר לתיקייה {to} לא הסתיימה, והרישום של המקום שבו נשמרים הנתונים אינו מציין לא את התיקייה שממנה הם הועברו ולא את התיקייה שאליה הם הועברו.',
    'The record of a move of the research data cannot be read.':
        'לא ניתן לקרוא את הרישום של העברת נתוני המחקר.',
    'Forget the move: nothing is deleted, and the program uses the folder the record names.':
        'ויתור על ההעברה: דבר אינו נמחק, והתוכנה משתמשת בתיקייה שמצוינת ברישום.',
    'The program could not remove its record of the move. Try again.':
        'התוכנה לא הצליחה למחוק את הרישום של ההעברה. נסו שוב.',
})


# --- Asking for a move in Settings (desktop/data_move_ask.py, data_location_box.py) ---
# The folder's questions, the confirmation (board 6) and the box's two lines. Hebrew-first as in
# the gate's block: plural imperatives, verbal-noun buttons; folders, drives, dates and sizes sit
# in LTR isolates. "Older copy" is עותק ישן יותר, as in the gate.
TRANSLATIONS.update({
    'Move the research data': 'העברת נתוני המחקר',
    'Move to another drive...': 'העברה לכונן אחר...',
    'The indexes, databases, settings, lists and My Library move together.':
        'האינדקסים, מסדי הנתונים, ההגדרות, הרשימות והספרייה שלי עוברים יחד.',
    'Login details and downloaded program updates are not moved: they stay on drive {drive}.':
        'פרטי ההתחברות ועדכוני התוכנה שהורדו אינם מועברים: הם נשארים בכונן {drive}.',
    'Login details and downloaded program updates are not moved: they stay on drives {drive} and {other}.':
        'פרטי ההתחברות ועדכוני התוכנה שהורדו אינם מועברים: הם נשארים בכוננים {drive} ו-{other}.',
    'Choose where to keep the research data': 'בחירת המקום לשמירת נתוני המחקר',
    'Checking the folder...': 'בודקים את התיקייה...',
    'Choose another folder...': 'בחירת תיקייה אחרת...',
    'Use this drive': 'שימוש בכונן הזה',
    '{folder} already holds an older copy of your research data, from {date} ({size}). Lists and puzzles saved only in the copy you use now are not in it.':
        'התיקייה {folder} כבר מכילה עותק ישן יותר של נתוני המחקר שלכם, מתאריך {date} ({size}). רשימות ופאזלים שנשמרו רק בעותק שבו אתם משתמשים עכשיו אינם נמצאים בו.',
    'Use it as it is (the copy you use now stays where it is), or delete it and move your data there, or choose another folder.':
        'אפשר להשתמש בו כפי שהוא (העותק שבו אתם משתמשים עכשיו נשאר במקומו), או למחוק אותו ולהעביר לשם את הנתונים שלכם, או לבחור תיקייה אחרת.',
    '{folder} already holds other research data, from {date} ({size}). Two sets of data are never merged.':
        'התיקייה {folder} כבר מכילה נתוני מחקר אחרים, מתאריך {date} ({size}). שני אוספי נתונים לעולם אינם מתמזגים.',
    'Use that data instead of yours (yours stays in {current}), or choose another folder.':
        'אפשר להשתמש בנתונים האלה במקום בנתונים שלכם (שלכם נשארים בתיקייה {current}), או לבחור תיקייה אחרת.',
    'Use the data already there': 'שימוש בנתונים שכבר נמצאים שם',
    'Delete the older copy, then move': 'מחיקת העותק הישן יותר, ואז העברה',
    'Delete the older copy of your research data in {folder}, from {date} ({size})? Lists and puzzles saved only in it are lost.':
        'למחוק את העותק הישן יותר של נתוני המחקר שלכם בתיקייה {folder}, מתאריך {date} ({size})? רשימות ופאזלים שנשמרו רק בו יאבדו.',
    'Delete it, then move': 'מחיקה, ואז העברה',
    'Move {size} to drive {drive}?': 'להעביר {size} לכונן {drive}?',
    'From: {folder}': 'מקור: {folder}',
    'To: {folder}': 'יעד: {folder}',
    'Change...': 'שינוי...',
    'The program closes, moves the data when it starts again, checks the copy, and then opens as usual.':
        'התוכנה תיסגר, תעביר את הנתונים כשתופעל שוב, תבדוק את העותק, ואז תיפתח כרגיל.',
    'If the move is cancelled or fails, nothing changes: the data stays in {folder}.':
        'אם ההעברה תבוטל או תיכשל, דבר לא ישתנה: הנתונים יישארו בתיקייה {folder}.',
    'Delete the copy on {drive} once the new one is checked (frees {size} on {drive})':
        'מחיקת העותק שבכונן {drive} אחרי שהעותק החדש נבדק (מפנה {size} בכונן {drive})',
    'Move and restart': 'העברה והפעלה מחדש',
    'The program did not close, so the research data was not moved.':
        'התוכנה לא נסגרה, ולכן נתוני המחקר לא הועברו.',
    'This copy of the program keeps its data in a folder it was given, so the data cannot be moved from here.':
        'עותק זה של התוכנה שומר את הנתונים שלו בתיקייה שהוגדרה לו, ולכן אי אפשר להעביר אותם מכאן.',
    'The program cannot restart itself right now, so it cannot move the research data.':
        'התוכנה אינה יכולה להפעיל את עצמה מחדש כרגע, ולכן אינה יכולה להעביר את נתוני המחקר.',
    'The program could not record the move, so the research data was not moved. Try again.':
        'התוכנה לא הצליחה לרשום את ההעברה, ולכן נתוני המחקר לא הועברו. נסו שוב.',
})

# The Settings window's six tabs (2026-12-08): Display, Search (the variant settings that
# were the Search Settings window), Data and Indexes; the pair list; "Do not ask again" answered.
# A command the app carries out may be masculine singular (שאל שוב); what tells the user to do
# something is plural (הוסיפו).
TRANSLATIONS.update({
    'Display': 'תצוגה',
    'Telemetry': 'טלמטריה',
    'When the program starts': 'בפתיחת התוכנה',
    'Side menu: names beside the icons': 'תפריט הצד: שמות ליד הסמלים',
    'Text size in the transcription:': 'גודל הטקסט בתעתיק:',
    'Line numbers in the transcription': 'מספרי שורות בתעתיק',
    'Questions answered \u201cDo not ask again\u201d: {count}': 'שאלות שסומן בהן ״אל תשאל שוב״: {count}',
    'Ask again': 'שאל שוב',
    'The research data setup at startup, and the offer of the letter-level index: each is asked again the next time.':
        'התקנת נתוני המחקר בפתיחת התוכנה, וההצעה של האינדקס לחיפוש ברמת האות: כל אחת מהן תוצג שוב בפעם הבאה.',
    'Pairs at each level...': 'הזוגות בכל רמה...',
    'the pairs Basic, Extended and Maximum use, and the calculated frequency of each':
        'הזוגות שבהם משתמשות הרמות בסיסי, מורחב ומרבי, ותדירות הווריאנטים המחושבת של כל אחד',
    'Add character pairs for the variant search to use (e.g. {first}, {second}).':
        'הוסיפו זוגות תווים שחיפוש הווריאנטים ישתמש בהם (למשל {first}, {second}).',
    'Variant pairs by level': 'זוגות הווריאנטים לפי רמה',
    "Calculated variant frequency: each pair's share of the letter differences between two versions of the machine transcription. A pair marked 2↔1 replaces two letters with one.":
        'תדירות וריאנטים מחושבת: חלקו של כל זוג מכלל הבדלי האותיות בין שתי גרסאות של התעתיק האוטומטי. זוג המסומן \u20662↔1\u2069 מחליף שתי אותיות באחת.',
    '{level} · pairs {first}–{last} · about {share} of the differences':
        '{level} · זוגות {first}–{last} · כ-{share} מההבדלים',
    '{level} · pairs {first}–{last} · with the levels before it, about {share} of the differences':
        '{level} · זוגות {first}–{last} · עם הרמות שלפניה, כ-{share} מההבדלים',
    'The slider · pairs \u20661–{last} · about {share} of the differences':
        'סרגל הבחירה · זוגות \u20661–{last} · כ-{share} מההבדלים',
    '… {count} more': '… ועוד {count}',
    'Show fewer': 'פחות',
})

# --- Not enough disk space: move the data to a drive with more room (desktop/data_move_ask.py, board 9) ---
TRANSLATIONS.update({
    'Move the data to another drive...': 'העברת הנתונים לכונן אחר...',
    'Or move the research data to a drive with more room.':
        'או העבירו את נתוני המחקר לכונן שיש בו יותר מקום.',
})

# --- The first-run window: where the data is kept (desktop/first_run_data.py, data location d3) ---
# Drives and sizes sit in LTR isolates.
TRANSLATIONS.update({
    'Kept in:': 'נשמרים בתיקייה:',
    'Keep it on another drive...': 'שמירה בכונן אחר...',
    'Not enough disk space on drive {drive}: {need} needed, {free} free.':
        'אין די מקום בכונן {drive}: נדרשים {need}, פנויים {free}.',
    # Pack files beside the program: where the data goes, asked first (d3b)
    'The research data that Setup copied beside the program is ready to install.':
        'נתוני המחקר שתוכנית ההתקנה העתיקה ליד התוכנה מוכנים להתקנה.',
    'Install here': 'התקנה כאן',
})

# --- The start gate: set the data up again, or use a drive without permissions (desktop/data_location_gate.py) ---
# Hebrew-first; folders and dates sit in LTR isolates.
TRANSLATIONS.update({
    'Set up the data again somewhere else...':
        'הגדרת הנתונים מחדש במקום אחר...',
    'Use it anyway':
        'שימוש בכל זאת',
    '{folder} already holds research data, from {date}. Use it?':
        'התיקייה {folder} כבר מכילה נתוני מחקר, מתאריך {date}. להשתמש בהם?',
    'Set up the research data again in {folder}? The program restarts and offers to download the data. The lists, puzzles and settings kept with the data you were using are not in the new folder.':
        'להגדיר את נתוני המחקר מחדש בתיקייה {folder}? התוכנה תופעל מחדש ותציע להוריד את הנתונים. הרשימות, הפאזלים וההגדרות שנשמרו עם הנתונים שבהם השתמשתם אינם נמצאים בתיקייה החדשה.',
    'Set up the data here':
        'הגדרת הנתונים כאן',
})

# Settings, Search, Defaults (2026-12-08): the modes a session opens with when the last
# one is not restored.
TRANSLATIONS.update({
    'Defaults': 'ברירות מחדל',
    'When the program opens without restoring the last session. New keeps the mode in use.':
        'כשהתוכנה נפתחת בלי לשחזר את המצב הקודם. "חדש" שומר על המצב שבשימוש.',
    'Search mode:': 'מצב חיפוש:',
    'Variants:': 'וריאנטים:',
    'Levels': 'רמות קבועות',
    'Slider': 'סרגל בחירה',
    'Variant default:': 'ברירת מחדל וריאנטים:',
    'Advanced variant settings...': 'הגדרות וריאנטים מתקדמות...',
    'Advanced variant settings': 'הגדרות וריאנטים מתקדמות',
    'Parallels Search method:': 'שיטת חיפוש המקבילות:',
    'Chunk search mode:': 'מצב חיפוש המקטעים:',
    'Letter-level search when its index is installed': 'חיפוש ברמת האות, כשהאינדקס שלו מותקן',
    'As last used': 'כמו בחיפוש האחרון',
    'Match width:': 'רוחב התאמה:',
    'Passage length:': 'אורך הקטע:',
    'Search depth:': 'עומק החיפוש:',
    # Which texts to search: its rows come from desktop/search_scope.py::SCOPE_LABELS, in both
    # languages, as the search tabs' boxes show them.
})

# Settings: "Restore default settings..." (General), and the Parallels rows' explanations (Search).
TRANSLATIONS.update({
    'Restore default settings...': 'שחזור הגדרות ברירת המחדל...',
    'Restore default settings?': 'לשחזר את הגדרות ברירת המחדל?',
    'Every setting goes back to its default, except the language, telemetry, where the data is kept and your custom variant pairs. If you click Cancel in the Settings window, the reset is undone.':
        'כל ההגדרות יחזרו לברירת המחדל, חוץ מהשפה, הטלמטריה, מיקום הנתונים וזוגות האותיות הנוספים שלכם. אם תלחצו על "ביטול" בחלון ההגדרות, האיפוס יתבטל.',
    'What was chosen the last time Parallels Search was used.':
        'מה שנבחר בפעם האחרונה שבה השתמשו בחיפוש מקבילות.',
})

# The variant level's "?" on the desktop: where its slider is chosen (Settings, Search, Variants).
TRANSLATIONS.update({
    'With Slider chosen under Settings › Search › Variants, a slider sets the level in finer steps.':
        'כשבוחרים סרגל בחירה בהגדרות › חיפוש › וריאנטים, הסרגל קובע את הרמה בצעדים קטנים יותר.',
    'Settings › Search › Advanced variant settings... shows the pairs each level uses, each with its calculated frequency, and takes pairs of your own.':
        'בהגדרות › חיפוש › הגדרות וריאנטים מתקדמות... מוצגים הזוגות שבהם משתמשת כל רמה, כל אחד עם התדירות המחושבת שלו, ואפשר להוסיף זוגות משלכם.',
})

# Parallels Search, opened with a text a page kept in this browser's storage (web/parallels_handoff.py).
TRANSLATIONS.update({
    'The text sent to Parallels Search is no longer available in this browser. Send it again from its page.':
        'הטקסט שנשלח לחיפוש מקבילות כבר אינו זמין בדפדפן זה. שלחו אותו שוב מהדף שלו.',
    "Only the first {n} of the text's {total} characters were sent.":
        'נשלחו רק {n} התווים הראשונים מתוך {total} התווים של הטקסט.',
})

# NiceGUI's own notices, which its template writes in English only (web/connection_notice.py).
TRANSLATIONS.update({
    'Connection lost.': 'החיבור נותק.',
    'Trying to reconnect...': 'מנסה להתחבר מחדש...',
    'Message too long': 'ההודעה ארוכה מדי',
    'The message is too large for WebSocket transmission.': 'ההודעה גדולה מדי למשלוח.',
    # The rebuilt web Settings page (web/pages/settings.py, 2026-12-11).
    "Size of the manuscripts' text": 'גודל הטקסט של כתבי היד',
    'A new search opens with these. A link, a search you go back to and one from your history keep their own.': 'חיפוש חדש נפתח עם ההגדרות האלה. קישור, חיפוש שחוזרים אליו וחיפוש מההיסטוריה נפתחים עם ההגדרות שלהם.',
    'Variant settings': 'הגדרות וריאנטים',
    'A Parallels Search page opens with these, unless it shows a search of its own.': 'דף חיפוש המקבילות נפתח עם ההגדרות האלה, אלא אם הוא מציג חיפוש משלו.',
    'Clear the recent searches of Search and of Parallels Search?': 'לנקות את החיפושים האחרונים של החיפוש ושל חיפוש המקבילות?',
    'Search history cleared': 'היסטוריית החיפוש נוקתה',
    'Restore default settings': 'שחזור הגדרות ברירת המחדל',
    "The display, search and Parallels Search settings go back to the website's. Your language, your additional pairs, your saved work and your search history are kept.": 'הגדרות התצוגה, החיפוש וחיפוש המקבילות יחזרו להגדרות של האתר. השפה, זוגות האותיות הנוספים, העבודה השמורה והיסטוריית החיפוש יישארו כפי שהם.',
})

# Browse's reading mode (web/pages/browse_reading.py)
TRANSLATIONS.update({
    "Reading mode": "מצב קריאה",
    "Exit reading mode": "צא ממצב קריאה",
    "New! Reading mode": "חדש! מצב קריאה",
})

# The desktop's icons (Settings > Display > Icons; desktop/widgets/icons.py)
TRANSLATIONS.update({
    "Icons:": "סמלים:",
    "Modern": "מודרני",
    "Classic": "קלאסי",
    "Modern: drawn icons in the window's colours, as on the website. "
    "Classic: the colour emoji the buttons had before.":
        "מודרני: סמלים מצוירים בצבעי החלון, כמו באתר. "
        "קלאסי: האימוג'י הצבעוניים שהיו על הכפתורים קודם.",
})

# Leaving a page being edited, with something not saved (desktop/edit_mode.py)
TRANSLATIONS.update({
    "The changes to the text are not saved. Save them as a draft?":
        "השינויים בטקסט לא נשמרו. לשמור אותם כטיוטה?",
    "Exit without saving": "יציאה בלי לשמור",
    "Keep editing": "המשך עריכה",
    # Quick View's list of manuscripts pressed while a page is edited (web/pages/search_results.py)
    "Finish editing before you go to another manuscript": "יש לסיים את העריכה לפני המעבר לכתב יד אחר",
})

# The menus on a search result's badges (web/pages/search_badge_menus.py)
TRANSLATIONS.update({
    "Hide this library": "הסתרת ספרייה זו",
    "Show only this domain": "הצגת תחום זה בלבד",
    "Hide this domain": "הסתרת תחום זה",
    "More domains": "תחומים נוספים",
    "{domain} only": "{domain} בלבד",
    "Results that also have another domain stay in the list.": "תוצאות שיש להן גם תחום אחר נשארות ברשימה.",
    "Show only printed": "הצגת דפוסים בלבד",
    "Hide printed": "הסתרת דפוסים",
    "Show only PGP results": "הצגת תוצאות PGP בלבד",
    "Hide PGP results": "הסתרת תוצאות PGP",
    "Only with a scholarly transcription": "רק עם תעתיק מדעי",
    "Without a scholarly transcription": "ללא תעתיק מדעי",
    "Not on this page: on another page of the manuscript, or a translation":
        "לא בעמוד זה: בעמוד אחר של כתב היד, או תרגום",
    "Clear this filter": "ביטול הסינון",
    "Open in Browse by Identification": "פתיחה בעיון לפי זיהוי",
})

# The bars of the desktop's Browse (desktop/browse_bars.py)
TRANSLATIONS.update({
    "Cite": "ציטוט",
    "Open in:": "פתיחה ב:",
})

# The desktop's Search tab (desktop/search_bars.py, search_chips.py, search_results_line.py)
TRANSLATIONS.update({
    "Words:": "מילים:",
    "Exclude words:": "החרגת מילים:",
    "Exclude shelfmarks": "החרגת מספרי מדף",
    "≈{} spellings": "≈{} כתיבים",
    "Changes per word:": "שינויים למילה:",
    "Click to search everything again": "לחיצה מחזירה לחיפוש בכל החומר",
    "Click to stop leaving these out": "לחיצה מבטלת את ההחרגה",
    "Click to remove this step and the ones after it": "לחיצה מסירה את השלב הזה ואת אלה שאחריו",
    "Excluding: {} ({})": "ללא: {} ({})",
    "Filter:": "סינון:",
    "Domains (1 hidden)": "תחומים (אחד מוסתר)",
    "Domains ({} hidden)": "תחומים ({} מוסתרים)",
    "Export selected ({}):": "ייצוא הנבחרות ({}):",
    "Hide the recent searches": "הסתרת החיפושים האחרונים",
    "Hide for now": "הסתרה לעת עתה",
    "Don't show again": "לא להציג שוב",
    "Hide what was viewed recently": "הסתרת מה שנצפה לאחרונה",
    "Recent searches and manuscripts will not be shown here. You can turn them back on in Settings.":
        "חיפושים אחרונים וכתבי יד שנצפו לאחרונה לא יוצגו כאן. אפשר להחזיר אותם בהגדרות.",
    "Show recent searches and manuscripts on the opening pages": "הצגת חיפושים וכתבי יד אחרונים בדפי הפתיחה",
    "The catalogue is still loading. {shelfmark} will open in a moment.":
        "הקטלוג עדיין נטען. {shelfmark} ייפתח בעוד רגע.",
    "Type words or a phrase to search My Library": "הזינו מילים או ביטוי לחיפוש בספרייה שלי",
    "Clear the filters": "ניקוי המסננים",
    "The filters hide the only result.": "המסננים מסתירים את התוצאה היחידה.",
    "All {count} results are in shelfmarks that are left out.": "כל {count} התוצאות הן ממספרי מדף שהוחרגו.",
    "The only result is in a shelfmark that is left out.": "התוצאה היחידה היא ממספר מדף שהוחרג.",
    "Stop leaving them out": "ביטול ההחרגה",
})

# The website's Community page, its form, and what a correction changed (web/pages/community*.py,
# web/components/changed_words.py, readers_line.py)
TRANSLATIONS.update({
    "What readers of the Genizah found, asked and joined.": "מה שקוראי הגניזה מצאו, שאלו וצירפו.",
    "What readers of the Cairo Genizah found, asked and joined: identifications, questions, joins, corrected readings and notes on manuscripts.": "מה שקוראי הגניזה הקהירית מצאו, שאלו וצירפו: זיהויים, שאלות, צירופים, תיקוני קריאה והערות על כתבי יד.",
    "Ask a question": "שאלה לקהילה",
    "Share a finding": "שיתוף תגלית",
    "Findings": "תגליות",
    "Finding": "תגלית",
    "Corrected readings": "תיקוני קריאה",
    "Mine": "שלי",
    "Open question": "שאלה פתוחה",
    "Answered question": "שאלה שנענתה",
    "Write an answer": "כתיבת תשובה",
    "More questions: {n}": "שאלות נוספות: {n}",
    "Notes on manuscripts": "הערות על כתבי יד",
    "Nothing here yet.": "אין כאן עדיין דבר.",
    "Possible join": "צירוף אפשרי",
    "1 answer": "תשובה אחת",
    "{n} answers": "{n} תשובות",
    "1 reply": "תגובה אחת",
    "{n} replies": "{n} תגובות",
    "image": "תמונה",
    "See the changes": "הצגת השינויים",
    "Taking part": "איך משתתפים",
    "Correct a reading": "תיקון קריאה",
    "On a manuscript page, press Edit.": "בעמוד של כתב יד לוחצים על עריכה.",
    "Propose a join": "הצעת צירוף",
    "In the Joins Lab, mark a fragment that fits.": "במעבדת הצירופים מסמנים קטע שמתאים.",
    "Publish a puzzle": "פרסום פאזל",
    "Lay the pieces together in the Fragment Puzzle.": "מניחים את הקטעים זה ליד זה בפאזל הקטעים.",
    "Leave a note": "כתיבת הערה",
    "On a manuscript page, press Comment or ask.": "בעמוד של כתב יד לוחצים על הערה או שאלה.",
    "Change or delete them in My Edits & Comments": "לשינוי או למחיקה: העריכות וההערות שלי",
    "Delete this note?": "למחוק את ההערה?",
    "Hide this puzzle?": "להסתיר את הפאזל?",
    "It will no longer be shown on the Community page.": "הוא לא יוצג עוד בעמוד הקהילה.",
    "Pages of this manuscript corrected by this reader: {n}. This cannot be undone.": "עמודים שתיקן הקורא בכתב היד: {n}. אי אפשר לבטל את הפעולה.",
    "Pages of this manuscript corrected by this reader: {n}. Saved versions that will be deleted: {versions}. This cannot be undone.":
        "עמודים שתיקן הקורא בכתב היד: {n}. גרסאות שמורות שיימחקו: {versions}. אי אפשר לבטל את הפעולה.",
    "The joins shown together here: {n}. This cannot be undone.": "צירופים שמוצגים כאן יחד: {n}. אי אפשר לבטל את הפעולה.",
    "It could not be saved. Try again later.": "השמירה לא הצליחה. נסו שוב מאוחר יותר.",
    "1 place changed": "שינוי במקום אחד",
    "{n} places changed": "שינויים ב־{n} מקומות",
    "and 1 more place": "ועוד מקום אחד",
    "and {n} more places": "ועוד {n} מקומות",
    "Only the line breaks changed": "רק חלוקת השורות השתנתה",
    "Most of the page read anew": "רוב העמוד נקרא מחדש",
    "{n} lines without a change": "{n} שורות ללא שינוי",
    "In one text": "בטקסט אחד",
    "Mark the changes": "סימון השינויים",
    "Side by side": "זה לצד זה",
    "Automatic reading": "קריאה אוטומטית",
    "Corrected reading": "קריאה מתוקנת",
    "Corrected reading: {shelfmark}": "תיקון קריאה: {shelfmark}",
    "Open in Browse": "פתיחה בעיון",
    "The manuscripts of this post": "כתבי היד שברשומה",
    "Dicta Genizah Search, Community": "אתר הגניזה של דיקטה, קהילה",
    "Open it again": "פתיחה מחדש",
    "Hide this post?": "להסתיר את הרשומה?",
    "No one will see it, and it cannot be shown again from here.": "איש לא יראה אותה, ואי אפשר להציג אותה שוב מכאן.",
    "Delete this post?": "למחוק את הרשומה?",
    "Helpful": "מועיל",
    "Do you know the answer?": "יודעים את התשובה?",
    "Anything to add?": "יש מה להוסיף?",
    "Do you know this text, or read a word differently? Write it here.": "מכירים את הטקסט, או קוראים מילה אחרת? כתבו כאן.",
    "Another copy, an edition, a correction: write it here.": "עותק נוסף, מהדורה, תיקון: כתבו כאן.",
    "Your answer": "התשובה שלכם",
    "Your reply": "התגובה שלכם",
    "Without my name": "ללא שמי",
    "Post the answer": "שליחת התשובה",
    "Post the reply": "שליחת התגובה",
    "Sign in and post": "התחברות ושליחה",
    "Write something first.": "כתבו קודם משהו.",
    "This is no longer here": "זה כבר לא נמצא כאן",
    "It was removed, or the address is not right.": "זה הוסר, או שהכתובת אינה נכונה.",
    "What the text is": "מהו הטקסט",
    "Something new in it": "משהו חדש שיש בו",
    "Ask other readers": "שאלה לקוראים אחרים",
    "What did you find, and how do you know?": "מה מצאתם, ועל סמך מה?",
    "What do you want to know, and what did you check?": "מה תרצו לדעת, ומה כבר בדקתם?",
    "Edit the post": "עריכת הרשומה",
    "Share with the community": "שיתוף עם הקהילה",
    "Which manuscript?": "איזה כתב יד?",
    "The shelfmark is put before it by itself.": "מספר המדף יופיע לפניה מעצמו.",
    "A link to a page in Browse is shown as its shelfmark. You can edit the post later.": "קישור לעמוד בעיון מוצג כמספר המדף שלו. אפשר לערוך את הרשומה גם אחר כך.",
    "How it will look": "כך זה ייראה",
    "Two fragments that belong together?": "שני קטעים ששייכים זה לזה?",
    "A word read wrong?": "מילה שנקראה לא נכון?",
    "Opened recently:": "נפתחו לאחרונה:",
    "It is already here.": "הוא כבר כאן.",
    "Could not look it up. Try again.": "החיפוש לא הצליח. נסו שוב.",
    "No manuscript with this shelfmark was found.": "מספר המדף הזה לא נמצא.",
    "Which one?": "איזה מהם?",
    "The whole manuscript": "כל כתב היד",
    "Post it": "שליחה",
    "Only its author can edit it. Sign in to the account that posted it.": "רק מי שכתב את הרשומה יכול לערוך אותה. התחברו לחשבון שממנו נשלחה.",
    "From readers:": "מן הקוראים:",
    "New for you": "חדש בשבילכם",
    "Your question was answered": "יש תשובה לשאלה שלכם",
    "A reply to your post": "תגובה לרשומה שלכם",
    "Another answer in a discussion you joined": "תשובה נוספת בדיון שהשתתפתם בו",
    "Your correction was approved": "התיקון שלכם אושר",
    "{n} of your corrections were approved": "{n} תיקונים שלכם אושרו",
    "Your correction was not accepted": "התיקון שלכם לא התקבל",
    "{n} of your corrections were not accepted": "{n} תיקונים שלכם לא התקבלו",
    "Answers to you and corrections that were approved will show here.": "כאן יופיעו תשובות שקיבלתם ותיקונים שלכם שאושרו.",
    "My contributions": "התרומות שלי",
    "Questions waiting for an answer": "שאלות שמחכות לתשובה",
    "Corrections to review": "תיקונים לבדיקה",
    "What you share, join, correct and note will be listed here.": "כאן יופיעו התגליות, הצירופים, התיקונים וההערות שלכם.",
    "Updates": "עדכונים",
    "Comment or ask": "הערה או שאלה",
    "Beside the manuscript": "ליד כתב היד",
    "Tell what you found": "לספר מה מצאתם",
    "You go on to the Community form, with the manuscript and your words in it.": "ממשיכים לטופס של עמוד הקהילה, וכתב היד ומה שכתבתם כבר בתוכו.",
    "Ask or share with the community": "שאלה או תגלית לקהילה",
    "Add a fragment first": "הוסיפו קודם קטע",
    "Continue": "המשך",
    # The desktop's Community tab (desktop/community_*.py)
    "Open all in the Reading Desk": "פתיחת הכול בשולחן העיון",
    "Copy the shelfmarks": "העתקת מספרי המדף",
    "Open a copy in the Fragment Puzzle": "פתיחת עותק בפאזל הקטעים",
    "only you see it": "לעיניכם בלבד",
    "in the list for all": "לעיני כולם",
    "waiting for review": "ממתינה לבדיקה",
    "under review": "בבדיקה",
    "merged": "מוזגה",
    "approved": "אושרה",
    "not accepted": "לא התקבלה",
    "The answers could not be loaded.": "התשובות לא נטענו.",
    "Up to {n} letters can be sent.": "אפשר לשלוח עד {n} אותיות.",
    "Load again": "טעינה מחדש",
    "image {n} of {m}": "תמונה {n} מתוך {m}",
    "Also here:": "גם כאן:",
    "Post the comment": "שליחת ההערה",
    "Close without sending?": "לסגור בלי לשלוח?",
    "What you wrote will be lost.": "מה שכתבתם לא יישמר.",
    "You have logged in to another account since you began writing.": "התחברתם לחשבון אחר מאז שהתחלתם לכתוב.",
    "It will be sent from the account of {name}.": "ההודעה תישלח מן החשבון של {name}.",
    "Posted": "נשלח",
    "No answer from the server. This is what was saved on this computer.": "לא התקבלה תשובה מן השרת. מוצג מה שנשמר במחשב הזה.",
    "The Community page could not be loaded": "עמוד הקהילה לא נטען",
    "No answer came from the server. Check the internet connection and try again.": "לא התקבלה תשובה מן השרת. בדקו את החיבור לאינטרנט ונסו שוב.",
    "This part could not be loaded": "החלק הזה לא נטען",
    "Some of this could not be loaded now.": "חלק מן הדברים לא נטענו כעת.",
    "The puzzle could not be opened. Try again later.": "הפאזל לא נפתח. נסו שוב מאוחר יותר.",
    "1 place": "מקום אחד",
    "{n} places": "{n} מקומות",
    "{n} images": "{n} תמונות",
    "{n} new": "{n} חדשים",
    "A comment, a question or a finding on this manuscript": "הערה, שאלה או תגלית על כתב היד הזה",
    "A comment": "הערה",
    "A question": "שאלה",
    "A finding": "תגלית",
    "Your comment": "ההערה שלכם",
    "Your question": "השאלה שלכם",
    "What you found": "מה מצאתם",
})

# The website's Browse by Identification (web/pages/catalog_browse.py, catalog_filters.py); the
# desktop's own words for the same things are used wherever there are any.
TRANSLATIONS.update({
    "Not applied there: {}": "לא חל שם: {}",
    "Choose a domain, author, work, library, words or manuscript features first":
        "בחרו קודם תחום, מחבר, חיבור, ספרייה, מילים או מאפיינים",
    "Choose a domain, author, work, words or manuscript features first":
        "בחרו קודם תחום, מחבר, חיבור, מילים או מאפיינים",
    "Show the list": "הצגת הרשימה",
    "Remove filter": "הסרת המסנן",
    "Search in these": "חיפוש באלה",
})

# Browse by Identification's start page (shared/catalog_start.py names the choices), the list's views,
# the manuscripts selected and the window that goes through them
TRANSLATIONS.update({
    "What are you looking for?": "מה מחפשים?",
    "Choose a subject, a work or an author, or type words from the catalogue description":
        "בחרו תחום, חיבור או מחבר, או כתבו מילים מתיאור הקטלוג",
    "Back to your last list": "חזרה לרשימה האחרונה",
    "Back to your last list: {}": "חזרה לרשימה האחרונה: {}",
    "All the subjects": "כל התחומים",
    "All the shelfmarks": "כל מספרי המדף",
    "All {} shelfmarks": "כל {} מספרי המדף",
    "Works": "חיבורים",
    "Out of the ordinary": "כתבי יד מיוחדים",
    "Bible and translations": "מקרא ותרגומים",
    "Talmud and Midrash": "תלמוד ומדרש",
    "Halakha": "הלכה",
    "Prayers and blessings": "תפילה וברכות",
    "Piyyut": "פיוט",
    "Hebrew grammar": "חכמת הלשון",
    "Letters": "מכתבים",
    "Legal documents": "שטרות",
    "Medicine": "רפואה",
    "Magic and amulets": "מאגיה וקמיעות",
    "Philosophy and ethics": "הגות ומוסר",
    "Writing exercises": "תרגילי כתיבה",
    "Mishneh Torah": "משנה תורה",
    "Hilkhot ha-Rif": 'הלכות הרי"ף',
    "Tafsir of Saadiah Gaon": 'תפסיר רס"ג',
    "Halakhot Gedolot": "הלכות גדולות",
    "Guide for the Perplexed (Arabic)": "דלאלה אלחאירין (מורה נבוכים)",
    "Maimonides": 'משה בן מימון (רמב"ם)',
    "Saadiah Gaon": "סעדיה גאון",
    "Isaac Alfasi (Rif)": 'יצחק אלפסי (רי"ף)',
    "Japheth b. Eli": "יפת בן עלי הלוי",
    "Samuel b. Hofni Gaon": "שמואל בן חפני גאון",
    "With illustrations": "עם איורים",
    "Babylonian vocalization": "ניקוד בבלי",
    "Dated before the year 1000": "מתוארכים לפני שנת 1000",
    "With a colophon": "עם קולופון",
    "Palestinian vocalization": "ניקוד ארץ־ישראלי",
    "Palimpsests": "פלימפססטים",
    "Image and text": "תמונה וטקסט",
    "Select {}": "בחירת {}",
    "Select this one": "בחירה",
    "Select all on this page": "בחירת כל מה שבעמוד",
    "{n} selected": "נבחרו {n}",
    "({n} selected)": "(נבחרו {n})",
    "Side by side": "זה לצד זה",
    "Go through them": "דפדוף בנבחרים",
    "Go through": "דפדוף בנבחרים",
    "To list": "לרשימה",
    "Only this library": "רק הספרייה הזאת",
    "Only this domain": "רק התחום הזה",
    "{n} of {total} shelfmarks": "{n} מתוך {total} מספרי מדף",
    "{n} of {total} selected": "{n} מתוך {total} שנבחרו",
    "Link": "קישור",
})

# The desktop's Browse by Identification (desktop/catalog_browse.py)
TRANSLATIONS.update({
    "Without the words": "בלי המילים",
    "For example ketubba": "למשל כתובה",
    "Library: all": "ספרייה: הכול",
    "Library: {} left out": "ספרייה: {} בחוץ",
    "Library: only {}": "ספרייה: רק {}",
    "PGP: all": "PGP: הכול",
    "PGP: with a record": "PGP: יש רשומה",
    "PGP: without a record": "PGP: אין רשומה",
    "Scholarly transcription: all": "תעתיק מדעי: הכול",
    "Scholarly transcription: with one": "תעתיק מדעי: יש",
    "Scholarly transcription: without one": "תעתיק מדעי: אין",
    "Find an author": "חיפוש מחבר",
    "Find a work": "חיפוש חיבור",
    "{} shelfmarks": "{} מספרי מדף",
    "1 shelfmark": "מספר מדף אחד",
    "Choose a domain, author, work, words or manuscript features first. Search cannot use the other filters.":
        "בחרו קודם תחום, מחבר, חיבור, מילים או מאפיינים. שאר המסננים אינם פועלים בחיפוש.",
    "Not applied to Search or Parallels Search: {}": "לא חל על חיפוש ועל חיפוש מקבילות: {}",
    "Parallels in these": "מקבילות באלה",
    "Clear the selection": "ניקוי הבחירה",
    "Also the last list in Browse by Identification.": "וגם הרשימה האחרונה בעיון לפי זיהוי.",
    "The manuscripts around this one": "כתבי היד הסמוכים",
    "A Reading Desk is already open, with {n} manuscripts.": "שולחן עיון כבר פתוח, ובו {n} כתבי יד.",
    "Open a new one instead": "פתיחת שולחן חדש במקומו",
    "Text filter": "מסנן טקסט",
    "Without the library": "בלי הספרייה",
    "The shelfmarks you selected": "מספרי המדף שבחרתם",
    "Cat.": "קטלוג",
    "Bib.": "ביבל׳",
    "Double-click to open": "לחיצה כפולה לפתיחה",
    "Double-click or Enter to open, Space to select": "לחיצה כפולה או Enter לפתיחה, רווח לבחירה",
    "Select the whole list": "בחירת כל הרשימה",
    "This list has {total} shelfmarks. Up to {n} can be selected at once. Narrow the list first.":
        "ברשימה הזאת {total} מספרי מדף. אפשר לבחור עד {n} בבת אחת. צמצמו קודם את הרשימה.",
    "Up to {n} shelfmarks can go to the Puzzle at once. {chosen} are selected.":
        "אפשר להוסיף לפאזל עד {n} מספרי מדף בבת אחת. נבחרו {chosen}.",
    "Show the images of the list": "הצגת תמונות הרשימה",
    "Hide the images of the list": "הסתרת תמונות הרשימה",
    "Selected in": "נבחרו מתוך",
    # The Manuscript Viewer's button that leaves only the text and the image
    "Hide the toolbars": "הסתרת סרגלי הכלים",
    "Show the toolbars": "הצגת סרגלי הכלים",
    "More room for the manuscript": "עוד מקום לכתב היד",
    "Images: University of Pennsylvania Libraries": "התמונות: ספריות אוניברסיטת פנסילבניה",
    # The credits of the Excel file of Browse by Identification (shared/best_text.py)
    'Whose edition each text is stands beside it, under "Source".': 'המהדיר של כל טקסט רשום לידו, בעמודה "מקור".',
    "Unselect {}": "ביטול הבחירה של {}",
    "Unselect these": "ביטול הבחירה באלה",
    "Search in them": "חיפוש בהם",
    "Searching only in the shelfmarks you selected": "חיפוש רק במספרי המדף שבחרתם",
    "This selection is no longer kept. Select the shelfmarks again.": "הבחירה הזאת כבר אינה שמורה. בחרו שוב את מספרי המדף.",
    "Search in it": "חיפוש בו",
    "To the opening page. Your last list can be opened from there.": "לדף הפתיחה. משם אפשר לחזור לרשימה האחרונה.",
    "Export to Excel": "ייצוא ל-Excel",
    "File name": "שם הקובץ",
    "A file has up to {n} shelfmarks. This one will have the first {n}.":
        "בקובץ אחד יש עד {n} מספרי מדף. בקובץ הזה יהיו {n} הראשונים.",
    "For each shelfmark: library, domain, author and work, date, description, the beginning of its text and whose text it "
    "is, number of pages, whether it is printed, in PGP or has a scholarly transcription, how many catalog records and "
    "bibliography entries it has, and a link.":
        "לכל מספר מדף: ספרייה, תחום, מחבר וחיבור, תאריך, תיאור, תחילת הטקסט ומקורו, מספר העמודים, אם הוא דפוס, אם הוא "
        "ב-PGP ואם יש לו תעתיק מדעי, כמה רשומות קטלוג ופריטי ביבליוגרפיה יש לו, וקישור.",
    "The bibliography too, on a sheet of its own": "גם הביבליוגרפיה, בגיליון נפרד",
    "The file could not be made. Try again in a moment.": "הקובץ לא נוצר. נסו שוב בעוד רגע.",
    "About this file": "על הקובץ",
    "Exported on": "תאריך הייצוא",
})
# An image without a transcription was asked for, and another is shown (shared/image_note.py).
TRANSLATIONS.update({
    "Image {n} has no transcription; image {shown} is shown.": "לתמונה {n} אין תעתיק; מוצגת תמונה {shown}.",
})
# What's New since a version: its cards and its tour, in both apps (shared/whats_new_tour.py; the
# stops' own words are in shared/whats_new_stops.py).
TRANSLATIONS.update({
    "AI tools": "כלי AI",
    "Throughout the program": "בכל התוכנה",
    "What's new, not opened yet": "מה חדש, עדיין לא נפתח",
    "The changes you can see, each shown in its place, then every change.":
        "השינויים שאפשר לראות, כל אחד במקומו, ואחריהם כל השינויים.",
    "Since version": "מאז גרסה",
    "Earlier": "מוקדם יותר",
    "Minimize": "מזעור",
    "Things to see": "מה אפשר לראות",
    "Every change": "כל השינויים",
    "Earlier versions": "גרסאות קודמות",
    "The latest changes": "השינויים האחרונים",
    "Nothing new to see since version {version}.": "אין דברים חדשים לראות מאז גרסה {version}.",
    # The website's line on the home page: in the release's own words, else by the number of stops.
    "New on the site: {names}, and more.": "חדש באתר: {names} ועוד.",
    "New on the site: {a}.": "חדש באתר: {a}.",
    "New on the site: {a}, {b}.": "חדש באתר: {a}, {b}.",
    "New on the site: {a}, {b} and one more.": "חדש באתר: {a}, {b} ועוד אחד.",
    "New on the site: {a}, {b} and {n} more.": "חדש באתר: {a}, {b} ועוד {n}.",
    # The desktop's bar, by the number of stops.
    "One new thing to see since version {version}.": "דבר חדש אחד מאז גרסה {version}.",
    "Two new things to see since version {version}.": "שני דברים חדשים מאז גרסה {version}.",
    "{n} new things to see since version {version}.": "{n} דברים חדשים מאז גרסה {version}.",
    "Hide this line": "הסתרת השורה",
    # The tour.
    "Take the tour": "לסיור",
    "Take the tour ({n} stops)": "סיור במה שהתחדש ({n} תחנות)",
    "Show me: {title}": "הראו לי: {title}",
    "What's new, {index} of {total}: {title}": "מה חדש, {index} מתוך {total}: {title}",
    "Before: {place}": "קודם: {place}",
    "Finish": "סיום",
    "Finish and close": "סיום וסגירה",
    "Back to where you were": "חזרה למקום שהייתם בו",
    "{n} more in What's new": "עוד {n} ב\"מה חדש\"",
    "One more in What's new": "עוד אחד ב\"מה חדש\"",
    "This is not on the screen right now.": "לא מוצג כרגע במסך.",
    "This cannot be used right now.": "האפשרות אינה זמינה כרגע.",
    "Open a manuscript to see this.": "האפשרות מופיעה כשכתב יד פתוח.",
    "Run a search to see this.": "האפשרות מופיעה אחרי חיפוש.",
    "Choose a subject to see this.": "האפשרות מופיעה אחרי בחירת תחום.",
    "To see this, search the texts with All chosen in Transcriptions.": "האפשרות מופיעה אחרי חיפוש בטקסטים, כשבתיבה \"תעתיקים\" נבחר \"הכל\".",
    "This will be here in a few minutes, when the scholarly transcriptions are ready for search.":
        "האפשרות תופיע כאן בעוד כמה דקות, כשהתעתיקים המדעיים יהיו מוכנים לחיפוש.",
    "To see this, search again.": "האפשרות תופיע אחרי חיפוש נוסף.",
    "The scholarly transcriptions cannot be searched now, so this is not shown.":
        "אי אפשר לחפש כרגע בתעתיקים המדעיים, ולכן האפשרות אינה מוצגת.",
    "An example is opening, one moment.": "דוגמה נפתחת, רק רגע.",
    "Sign in to see this.": "האפשרות מופיעה אחרי ההתחברות.",
})

# What is known about a manuscript, in one pane (desktop/info_pane.py)
TRANSLATIONS.update({
    "In brief": "בקצרה",
    "Content": "תוכן",
    "Catalogues": "קטלוגים",
    "1 record": "רשומה אחת",
    "{n} records": "{n} רשומות",
    "Also: {names}": "וגם: {names}",
    "Other descriptions": "תיאורים נוספים",
    "Compare in a table": "השוואה בטבלה",
    "by the catalogue": "לפי הקטלוג",
    "by the catalogues": "לפי הקטלוגים",
    "By the catalogues": "לפי הקטלוגים",
    "by the photograph": "לפי התצלום",
    "by the photographs": "לפי התצלומים",
    "up to {size}": "עד {size}",
    "All {n} publications": "כל {n} הפרסומים",
    "With a transcription": "עם העתקה",
    "{n} with a transcription": "{n} עם העתקה",
    "{n} discussion": "{n} דיון",
    "{n} index": "{n} אינדקס",
    "{n} mention": "{n} איזכור",
    "Also as": "רשום גם בשם",
    "Friedberg": "פרידברג",
    "Princeton": "פרינסטון",
    "This image": "התמונה הזאת",
    "above": "עליון",
    "below": "תחתון",
    "right": "ימני",
    "left": "שמאלי",
    "Sizes in cm, width by height; line spacing and letter height in mm; text density per 10 cm.":
        'הגדלים בס"מ, רוחב על גובה; המרווח בין השורות וגובה האותיות במ"מ; צפיפות הטקסט ל-10 ס"מ.',
    "Nothing found": "לא נמצאו תוצאות",
    "Nothing is recorded here.": "לא רשום כאן דבר.",
    "Search the records...": "חיפוש ברשומות...",
    "Author, title or year...": "מחבר, כותר או שנה...",
    "Copy the list": "העתקת הרשימה",
    "left leaf": "הדף השמאלי",
    "right leaf": "הדף הימני",
    "Read at {site}": "לקריאה ב-{site}",
})

# The Manuscript Viewer's bars (desktop/viewer_bars.py)
TRANSLATIONS.update({
    "Show:": "הצגה:",
    "Back to the viewer": "חזרה למציג כתבי היד",
    "Open the Manuscript Viewer again, at the result you came from": "פתיחת מציג כתבי היד מחדש, בתוצאה שממנה הגעתם",
    "Open in...": "פתיחה ב...",
    "The manuscript on other websites": "כתב היד באתרים אחרים",
    "Dicta Genizah website": "אתר הגניזה של דיקטה",
    "Ktiv: the manuscript": "כתיב: כתב היד",
    "Ktiv: this image": "כתיב: התמונה הזאת",
    "Library website: {name}": "אתר הספרייה: {name}",
    "Link to this page": "קישור לעמוד הזה באתר",
    "What is known about the manuscript: catalogues, bibliography, measurements":
        "מה שידוע על כתב היד: קטלוגים, ביבליוגרפיה, מידות",
})
