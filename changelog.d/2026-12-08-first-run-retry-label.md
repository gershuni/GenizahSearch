## [Unreleased] -- The first-start data window's retry button reads "Retry" (desktop, branch `claude/first-run-retry-label`)

The first-start data window (#245) added the translation key "Try again", which
the website's discovery strings already own; `tests/test_discovery_display_strings.py`
failed on master-main from then on. The button now uses the existing "Retry" key,
as the save-error box in `desktop/export_save.py` already does, and the duplicate
key is gone from `shared/genizah_translations.py`. Hebrew is unchanged ("נסה שוב");
in English the button reads "Retry".
