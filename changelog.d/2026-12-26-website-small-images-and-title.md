## [Unreleased] -- Website: a list's small images when the National Library gives none; the Download page's Hebrew title (web, branch `claude/website-small-images-and-title`)

- **A list of results shows Cambridge's image of a page when the National Library's server does not
  give one.** That server sometimes answers, of images it has, that the record does not exist. Such
  an answer opens no breaker, so the Joins Lab's results said "no image" one after another while the
  fragment being compared, whose image comes from Cambridge, showed. `/api/nli_image_by_sysid` now
  sends a small image (up to 400 pixels wide, the first volume) of a manuscript Cambridge holds to
  `/api/cambridge_image`, which pairs pages by leaf and side; `nli=false` there keeps it from asking
  the National Library again. A large image is still the National Library's or none.
- **The Download page's title in the browser's tab is in the page's language**, and its description
  is the page's own first sentence.
