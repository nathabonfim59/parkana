"""Parkana icon library: 24 px grid, 2 px stroke, round caps and joins, the mark's language.

Rules (from the mark, design/logo): one stroke weight; corners radius 2 (about the stroke, like
the mark's tight corners); a U-turn is a half circle (the fold); in an icon made of lines the last
line is short (the line still being written). Live area 3 to 21. Filled shapes only for a dot.
"""
W = 2
ICONS = {
    # the mark on the icon grid: stroke 2, gap 2 (pitch 4), tight corners, the fold, a short descender
    "parkana":    "MARK",
    # domain
    "logs":       "M4 6h16 M4 12h16 M4 18h9",
    "stream":     "M4 5h13a3.5 3.5 0 0 1 0 7H7a3.5 3.5 0 0 0 0 7h6",
    "live":       "M4 6h16 M4 12h16 M4 18h8 |dot:18,18",
    "search":     "M10.5 4a6.5 6.5 0 1 0 0 13a6.5 6.5 0 1 0 0-13Z M15.5 15.5 20 20",
    "query":      "M4 6h8 M4 11h5 M4 16h4 M15 10a4 4 0 1 0 0 8a4 4 0 1 0 0-8Z M18 17l2.5 2.5",
    "ingest":     "M3 12h10 M9.5 8.5 13 12l-3.5 3.5 M15 5h3a2 2 0 0 1 2 2v10a2 2 0 0 1-2 2h-3",
    "download":   "M12 3v11 M8 10l4 4 4-4 M4 16v2a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2v-2",
    "store":      "M5 4h14a1 1 0 0 1 1 1v2a1 1 0 0 1-1 1H5a1 1 0 0 1-1-1V5a1 1 0 0 1 1-1Z M5 8v10a2 2 0 0 0 2 2h10a2 2 0 0 0 2-2V8 M10 12h4",
    "file":       "M13 3H7a2 2 0 0 0-2 2v14a2 2 0 0 0 2 2h10a2 2 0 0 0 2-2V9Z M13 3v6h6 M9 13h6 M9 17h3",
    "catalog":    "M4 6h1 M9 6h11 M4 12h1 M9 12h11 M4 18h1 M9 18h6",
    "compact":    "M4 6h4c4 0 4 6 8 6h4 M4 18h4c4 0 4-6 8-6",
    "retention":  "M12 3a9 9 0 1 0 0 18a9 9 0 1 0 0-18Z M12 7.5V12l3 2",
    "pipeline":   "M3 7h6a3 3 0 0 1 3 3v4a3 3 0 0 0 3 3h6 M18 14l3 3-3 3",
    "redact":     "M4 6h16 M4 12h3 M4 18h11 |bar:10,10.5,10,3",
    "table":      "M6 4h12a2 2 0 0 1 2 2v12a2 2 0 0 1-2 2H6a2 2 0 0 1-2-2V6a2 2 0 0 1 2-2Z M4 10h16 M10 10v10",
    "tag":        "M4 4h7l9 9-7 7-9-9Z |dot:8.5,8.5",
    "tenant":     "M12 4a4 4 0 1 0 0 8a4 4 0 1 0 0-8Z M4.5 20a7.5 7.5 0 0 1 15 0",
    "alert":      "M6 16v-5a6 6 0 0 1 12 0v5l2 2H4Z M10 21h4",
    "dashboard":  "M5 4h4a1 1 0 0 1 1 1v5a1 1 0 0 1-1 1H5a1 1 0 0 1-1-1V5a1 1 0 0 1 1-1Z M15 4h4a1 1 0 0 1 1 1v2a1 1 0 0 1-1 1h-4a1 1 0 0 1-1-1V5a1 1 0 0 1 1-1Z M15 12h4a1 1 0 0 1 1 1v6a1 1 0 0 1-1 1h-4a1 1 0 0 1-1-1v-6a1 1 0 0 1 1-1Z M5 15h4a1 1 0 0 1 1 1v3a1 1 0 0 1-1 1H5a1 1 0 0 1-1-1v-3a1 1 0 0 1 1-1Z",
    "metrics":    "M4 4v16h16 M8 15l3-4 3 2 5-6",
    "node":       "M6 4h12a2 2 0 0 1 2 2v3a2 2 0 0 1-2 2H6a2 2 0 0 1-2-2V6a2 2 0 0 1 2-2Z M6 13h12a2 2 0 0 1 2 2v3a2 2 0 0 1-2 2H6a2 2 0 0 1-2-2v-3a2 2 0 0 1 2-2Z |dot:8,7.5 |dot:8,16.5",
    "shield":     "M12 3l7 3v5c0 5-3 8-7 10-4-2-7-5-7-10V6Z",
    "settings":   "M4 7h9 M19 7h1 M4 17h1 M11 17h9 M16 4.5a2.5 2.5 0 1 0 0 5a2.5 2.5 0 1 0 0-5Z M8 14.5a2.5 2.5 0 1 0 0 5a2.5 2.5 0 1 0 0-5Z",
    "terminal":   "M5 4h14a2 2 0 0 1 2 2v12a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2V6a2 2 0 0 1 2-2Z M7 9l3 3-3 3 M13 15h4",
    "code":       "M9 6l-6 6 6 6 M15 6l6 6-6 6",
    "agent":      "M12 3c.6 4.8 4.2 8.4 9 9-4.8.6-8.4 4.2-9 9-.6-4.8-4.2-8.4-9-9 4.8-.6 8.4-4.2 9-9Z",
    # interface
    "copy":       "M10 8h8a2 2 0 0 1 2 2v8a2 2 0 0 1-2 2h-8a2 2 0 0 1-2-2v-8a2 2 0 0 1 2-2Z M16 4H6a2 2 0 0 0-2 2v10",
    "check":      "M5 12.5l4.5 4.5L19 7",
    "close":      "M6 6l12 12 M18 6 6 18",
    "plus":       "M12 5v14 M5 12h14",
    "arrow-right":"M4 12h16 M14 6l6 6-6 6",
    "external":   "M14 4h6v6 M20 4l-9 9 M18 14v4a2 2 0 0 1-2 2H6a2 2 0 0 1-2-2V8a2 2 0 0 1 2-2h4",
    "chevron":    "M9 6l6 6-6 6",
    "info":       "M12 3a9 9 0 1 0 0 18a9 9 0 1 0 0-18Z M12 11v5 |dot:12,7.5",
    "warning":    "M10.3 4.9a2 2 0 0 1 3.4 0l7.1 12.2A2 2 0 0 1 19.1 20H4.9a2 2 0 0 1-1.7-2.9Z M12 9.5v4 |dot:12,16.8",
    "error":      "M12 3a9 9 0 1 0 0 18a9 9 0 1 0 0-18Z M9 9l6 6 M15 9l-6 6",
    "link":       "M10 14a4 4 0 0 0 5.7 0l3-3a4 4 0 0 0-5.7-5.7l-1 1 M14 10a4 4 0 0 0-5.7 0l-3 3a4 4 0 0 0 5.7 5.7l1-1",
    "filter":     "M4 5h16l-6 7v6l-4 2v-8Z",
    "menu":       "M4 6h16 M4 12h16 M4 18h16",
    "calendar":   "M5 5h14a2 2 0 0 1 2 2v12a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2V7a2 2 0 0 1 2-2Z M3 10h18 M8 3v4 M16 3v4",
}

def mark_path():
    """The heavy square p (design/logo) drawn on the icon grid: w 2, g 2.5, centred in 24 on its extents."""
    import sys, pathlib
    sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[2] / "logo" / "src"))
    from variants import square_v
    w, g = 2, 2.5
    d, x0, y0, x1, y1 = square_v(w, g, run=1.6, end=.4, tail=.4, rc=.85 * w)
    ox = 12 - (x0 + x1) / 2; oy = 12 - (y0 + y1) / 2
    return d, ox, oy


def svg(name, color="currentColor", size=24):
    if ICONS[name] == "MARK":
        d, ox, oy = mark_path()
        return (f'<svg xmlns="http://www.w3.org/2000/svg" width="{size}" height="{size}" viewBox="0 0 24 24" fill="none" '
                f'stroke="{color}" stroke-width="{W}" stroke-linecap="round" stroke-linejoin="round">'
                f'<path transform="translate({ox:.2f} {oy:.2f})" d="{d}"/></svg>\n')
    parts = ICONS[name].split("|")
    d = parts[0].strip(); extra = ""
    for p in parts[1:]:
        kind, args = p.strip().split(":"); v = [float(x) for x in args.split(",")]
        if kind == "dot": extra += f'<circle cx="{v[0]:g}" cy="{v[1]:g}" r="1.5" fill="{color}" stroke="none"/>'
        if kind == "bar": extra += f'<rect x="{v[0]:g}" y="{v[1]:g}" width="{v[2]:g}" height="{v[3]:g}" rx="1" fill="{color}" stroke="none"/>'
    return (f'<svg xmlns="http://www.w3.org/2000/svg" width="{size}" height="{size}" viewBox="0 0 24 24" fill="none" '
            f'stroke="{color}" stroke-width="{W}" stroke-linecap="round" stroke-linejoin="round"><path d="{d}"/>{extra}</svg>\n')
