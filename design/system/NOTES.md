# Parkana design system

Built from the heavy square mark in `../logo`. `src/system.py` writes `project/`: the tokens, fonts, README,
component previews and assets of the published design system. `src/harness.py` renders every preview in both
themes with headless Chrome, `src/iconsheet.py` draws the icon contact sheet, `src/banners.py` the banners.

Lessons from the rounds: an icon set holds the mark only when the mark is drawn in the set's own stroke; the
log-line pattern carries the brand only when the mark is drawn as one of the lines; text needs its own column,
64 px clear of any shape.

Colours: `src/colors.py` checks 54 pairs in both themes (all pass; lowest `text-muted` on `bg-sunken` light, 5.34:1).
