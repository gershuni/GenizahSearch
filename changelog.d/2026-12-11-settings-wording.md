## [Unreleased] -- The settings say what they do, in plain Hebrew (web + desktop, branch `claude/hebrew-settings-redesign-ad8fe3`)

Wording only: no setting, default or stored value changes. Step 1 of the web Settings page redesign.

- **Web Settings (`web/pages/settings.py`).** "Save search state between sessions" (Hebrew "בין מפגשים")
  is now "Keep the state of your work for later" / "שמירת מצב העבודה להמשך", under "Saved work and
  search history"; its hint names what it keeps (searches, filters, where you are reading). The history
  count says that Search and Parallels Search keep separate lists. The slider switch no longer says
  "preset" (Hebrew "פריסט"): "A slider instead of fixed levels" / "סרגל בחירה במקום רמות קבועות", and
  its notice says when it applies instead of asking for a refresh. Lab Mode's score is "Minimum match
  score" / "ציון התאמה מזערי", used only by Parallels Search with Lab Mode ticked, as the page now says.
  The changes-per-word row says it is the search bar's Num Changes.
- **Variant settings, both apps.** "Limit Short Words (≤N chars)" is "Short word length (letters)", with
  what it does: words of up to that many letters get at most one change. "Aggressive Mode" is "Apply
  the max changes to short words too". "Custom Variant Pairs" is "Additional pairs of letters or letter
  groups"; on the web its hint says the list starts with the website's pairs.
- **Desktop Defaults and theme.** Levels / Slider are "רמות קבועות" / "סרגל בחירה", and so is the
  variant slider wherever the Hebrew called it "מחוון" (both apps' "?" texts and the web Help);
  "As last used" is "כמו בחיפוש האחרון"; Theme is "ערכת צבעים" (and the header's theme buttons).
- `Help.html` follows the new labels. Unused translation entries of the old wording were removed.
