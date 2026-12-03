"""Parkana semantic colours per theme (dark first: the brand leads on ink) and the pairs that must pass."""
import sys, pathlib
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[2] / "logo" / "src"))
from palette import PALETTE, contrast
P = {k: v[0] for k, v in PALETTE.items()}
# name: (dark, light, usage)
SEM = [
  ("bg",           P["ink"],   P["paper"], "Page background."),
  ("bg-raised",    P["night"], "#fdfcf8", "Cards, code blocks, menus, the query bar: one step up from `bg`."),
  ("bg-sunken",    "#0f0d15", P["chalk"], "Wells below the page: table headers, the log list, inline code."),
  ("line",         "#36323f", P["chalk"], "Hairlines and card borders that only separate (decorative, no contrast floor)."),
  ("line-strong",  "#77738a", "#8a8797", "Borders of controls (inputs, outline buttons): 3:1 on `bg` and `bg-raised`."),
  ("text",         P["paper"], P["ink"], "Body copy and headings on `bg`, `bg-raised`, `bg-sunken`."),
  ("text-muted",   P["fog"],  P["slate"], "Secondary copy, captions, timestamps on `bg`, `bg-raised`, `bg-sunken`."),
  ("accent",       P["lime"], P["moss"], "Links, the active nav item, inline accents (text) on `bg`, `bg-raised`."),
  ("mark",         P["lime"], P["ink"], "The Parkana mark and the log-line pattern's lead line."),
  ("action",       P["lime"], P["ink"], "Primary button fill."),
  ("on-action",    P["ink"],  P["lime"], "Text and icons on `action`."),
  ("brand",        P["lime"], P["lime"], "Signal lime as a fill: the brand tile, highlight bars. Never text on `bg` in light."),
  ("on-brand",     P["ink"],  P["ink"], "Text and the mark on `brand`."),
  ("focus",        P["lime"], P["moss"], "Focus ring, 2px solid, 2px offset: 3:1 on every surface."),
  ("success",      P["lime"], P["moss"], "Success state text and icons (always with an icon or word)."),
  ("info",         "#9cc2ff", "#1f4f99", "Info state, log level info."),
  ("warning",      "#ffc96b", "#7a4d00", "Warning state, log level warn."),
  ("danger",       "#ff9b8a", "#a8261b", "Error state, log level error: always with the icon or the word."),
  ("debug",        P["fog"],  P["slate"], "Log level debug and trace."),
]
TEXTY = ["text", "text-muted", "accent", "success", "info", "warning", "danger", "debug"]
GROUNDS = ["bg", "bg-raised", "bg-sunken"]
if __name__ == "__main__":
    bad = 0
    for ti, theme in ((1, "dark"), (2, "light")):
        v = {n[0]: n[ti] for n in SEM}
        for t in TEXTY:
            for g in GROUNDS:
                c = contrast(v[t], v[g]); ok = c >= 4.5; bad += not ok
                print(f"{theme:5} {t:11} on {g:9} {c:5.2f} {'ok' if ok else 'FAIL'}")
        for a, b, floor in (("on-action", "action", 4.5), ("on-brand", "brand", 4.5), ("line-strong", "bg", 3), ("line-strong", "bg-raised", 3), ("focus", "bg", 3), ("focus", "bg-raised", 3), ("focus", "bg-sunken", 3), ("mark", "bg", 3)):
            c = contrast(v[a], v[b]); ok = c >= floor; bad += not ok
            print(f"{theme:5} {a:11} on {b:9} {c:5.2f} {'ok' if ok else 'FAIL'}")
    print("failures:", bad)
