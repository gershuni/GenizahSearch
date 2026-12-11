## [Unreleased] -- A video tour of the site, from the Start page; each Start route ends with the other two (web, branch `claude/genizah-guide-video-placement-89d50a`)

A 25-minute video tour of the main features (in Hebrew, with Hebrew and English subtitles) is
offered on the website:

- **Start page:** a section at `/start#tour` lists the video's eight chapters, each a link that
  opens the video on YouTube at that chapter, with a link to the whole video.
- **Home page:** "Watch a video tour (25 min)" / "סיור מודרך בווידאו (25 דקות)" beside
  "Start here", leading to the Start page's chapters.
- **Help Center:** the same link under the page title.

Nothing from YouTube loads on the site: every link opens the video there. The address, the
chapter times and titles and the words are kept in one place (`web/video_tour.py`).

The Start page's three routes are easier to move between:

- Each route ends with "Continue with another route" / "המשיכו במסלול אחר" and the other two
  routes, so changing route no longer means scrolling back up to the choices.
- The open route now comes straight after the route choices; the video tour and "The four
  revolutions in Genizah Studies" follow the routes.
