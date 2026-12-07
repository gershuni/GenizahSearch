## [Unreleased] -- The installer's language reaches the program, and the uninstaller asks only the signed-in user (desktop, branch `claude/installer-user-check-1796625274`)

Found on a clean-machine test of the installer without research data.

- **The first start speaks Setup's language.** Setup leaves its language in `setup.ini` beside
  the program. With no language saved yet, the program's first start takes it, else the Windows
  display language, and saves it, so a later Setup in another language does not change it
  (`shared/first_language.py`, `genizah_core.load_language`). Before, every first start was in
  English, and while the first-run box was open the language button could not be reached. Only a
  first start does this: a returning user with no saved choice (its `config.pkl` is there) keeps
  English, since the in-app update runs Setup silently and Setup then takes the Windows language.
- **The uninstaller asks about the downloaded data only when it runs as the signed-in user.**
  When a standard user types an administrator's password, Windows runs the uninstaller as the
  administrator, and its question counted, and on Yes deleted, the administrator's data in the
  standard user's name. It now compares the uninstaller's account with the owner of the session's
  desktop and, when they differ or cannot be read, asks nothing and keeps everything.
- **The Hebrew question shows its size without boxes.** The size is wrapped in U+200E marks, which
  the Windows message box draws as nothing, instead of U+2066/U+2069, which it drew as boxes.
