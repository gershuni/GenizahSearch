## [Unreleased] -- Regex is a choice in Advanced search, with a short guide to regular expressions (web + desktop, branch `claude/regex-switch`)

- **Regex moved under Advanced.** The mode list no longer has a Regex row. The Advanced row now
  opens with a choice of two, **Standard (Responsa Project style)** / **סטנדרטי (סגנון פרויקט
  השו"ת)** (words, with the signs) and **Regex** /
  **ביטוי רגולרי** (a regular expression), each with its own "?": Standard's lists the signs,
  so the row's line of signs is gone. With Regex chosen, the four switches, the Gap field and the
  Tabular Search button are hidden (they act on words, which a pattern does not have), and the
  list reads "Advanced (&) · Regex". In the open mode list, two smaller lines under
  Advanced name the modes it took the place of: "Responsa Project style /" and "Regex" /
  "סגנון פרויקט השו"ת /" and "ביטוי רגולרי". Everything that chose Regex still does: the sign `/` and a space (no
  longer offered in the hints), links with `mode=Regex`, saved searches and history, Settings'
  start mode (now "Advanced (&) · Regex") and the API. The Joins Lab keeps its own Regex type.
- **A short guide to regular expressions.** Regex's "?" and a new Help section, Regular
  expressions / ביטויים רגולריים, in both apps and both languages, explain the main signs
  (`.`, `[ ]`, `[^ ]`, `?`, `*`, `+`, `{n,m}`, `|`, `( )`, `\b`, `\w`, `\s`, `^`, `$`) with
  Hebrew examples, and three things particular to this search: a line break is not matched by
  `.`, `^` and `$` mark the start and end of a page's text (each line's with `(?m)`), and the
  text is read with its niqqud and, for a pattern with `[` or `]`, with the transcription's
  square brackets. Every example is checked against the engine (`tests/test_regex_tutorial.py`).
  Each sign is shown in a code box, here and in Standard's "?". In Hebrew, the signs and the patterns with Latin letters in
  them read left to right (`\b`, not `b\`), in the "?" and in both Helps.
