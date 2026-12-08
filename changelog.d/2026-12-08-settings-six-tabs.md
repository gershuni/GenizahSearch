## [Unreleased] -- Settings: six tabs, the variant settings in Settings, the pair list (desktop, branch `claude/settings-six-tabs`)

The Settings window has six tabs: **General** (the language, what happens when the program
starts, notifications, the history, updates and telemetry), **Display** (the menu, the text sizes,
line numbers and translations), **Search** (the variant search settings), **Data** (where the data
is kept, the research data and the image cache), **Indexes** (the indexes built on this computer)
and **About**.

- The ⚙ beside the search box opens Settings at **Search**, which replaces the Search Settings
  window; its settings are saved with OK, and Cancel leaves them as they were.
- **Defaults** on the Search tab: the Search mode, the default variant, the Parallels Search
  method, chunk search's mode and the letter-level options the program opens with when it does
  not restore the last session (a restored session keeps its own). The method and the
  letter-level options can stay "As last used" ("על פי השימוש האחרון"), as before.
- **Variants**: levels or slider, and the default of the one chosen (a level, or the slider's
  number of pairs). **Advanced variant settings...** opens a window with the rest: short words,
  changes per word, aggressive mode, the pair list, custom pairs and **Advanced Scoring...**. **New** now keeps the mode in use (it went
  back to Exact).
- **Pairs at each level...** lists the pairs Basic (30), Extended (70) and Maximum (150) use, or
  the slider's count, each with its calculated variant frequency; each level shows six and
  "… N more" opens the rest. Pairs that replace two letters with one are marked 2↔1.
- **Display** also has the transcription's text size, line numbers and the side menu's names,
  the same settings as Browse's A− / A+ and # Lines and the side menu's ☰.
- **Restore default settings...** (General): every setting of the window back to its default,
  but the language, telemetry, where the data is kept and the custom variant pairs; Cancel
  undoes it.
- The Parallels Search rows of the Search tab have the option's "?" and tooltips, as Parallels
  Search has. "(default)" is gone from three of the letter-level choices (Very wide, Normal
  passages, Normal (fast)), on the website too: the default is now the one set in Settings.
- **General** asks again the questions answered "Do not ask again" (the research data setup and
  the letter-level index offer). Usage data is under a **Telemetry** heading, and the About text
  names it there.
- **Data** has the image cache's limit (1024 MB unless changed; 0 for no limit).
- Hebrew: what tells the user to do something is plural (הגדירו, הוסיפו, הזינו, כווננו); the
  custom pairs read "הוסיפו זוגות תווים שחיפוש הווריאנטים ישתמש בהם (למשל ק=א, כו=מ)", and the
  variants "וריאנטים: רמות / סליידר" with "ברירת מחדל וריאנטים".
