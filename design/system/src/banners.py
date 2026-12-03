"""Parkana banners: social preview, README and docs hero, release. Built from the heavy square mark
(design/logo) and outlined Outfit / Red Hat Mono, so the files need no fonts.

The pattern is log lines: rounded bars on the mark's pitch (stroke w, gap 0.5 w, round caps), the last
line of a block short, and one line in lime that folds back into the mark.

python3 src/banners.py <outdir> [names...]
"""
import pathlib, subprocess, sys
D = pathlib.Path(__file__).resolve().parents[2] / "logo" / "src"; sys.path.insert(0, str(D))
import square_build as SQB
from variants import square_v
from wordmark import outline
from palette import PALETTE
C = {k: v[0] for k, v in PALETTE.items()}
HEAVY = SQB.SQ["heavy"]
OUTFIT = "outfit/Outfit[wght].ttf"; MONO = "redhatmono/RedHatMono[wght].ttf"
TAG = "Logs in Parquet, read through the Loki API"

def doc(body, w, h, bg):
    return (f'<svg xmlns="http://www.w3.org/2000/svg" width="{w}" height="{h}" viewBox="0 0 {w} {h}">'
            f'<rect width="{w}" height="{h}" fill="{bg}"/>{body}</svg>\n')

def mark(x, top, H, color):
    """The heavy mark with its outer height H, top-left at (x, top). Returns (svg, width, stroke)."""
    _, _, ratio, rc, cap, tail = HEAVY
    _, ow, oh = SQB.placed(1, ratio, rc, tail, cap, 0, 0, color); k = H / oh
    s, w, _ = SQB.placed(k, ratio * k, rc, tail, cap, x, top, color)
    return s, w, k

def text(s, font, size, x, y, color, wght, tracking=0):
    d, adv, m = outline(font, s, size, x=x, y=y, tracking=tracking, wght=wght)
    return f'<path d="{d}" fill="{color}"/>', adv

def lockup(x, base, size, mark_c, text_c):
    """Mark + 'parkana' set like the brand lockup: mark height 0.98 size, word at 0.3 size from it."""
    top = base - 0.72 * size
    m, mw, k = mark(x, top - 0.0, 0.98 * size, mark_c)
    t, adv = text("parkana", OUTFIT, size, x + mw + 0.3 * size, base, text_c, 500, -0.01)
    return m + t, mw + 0.3 * size + adv

def bar(x, y, length, w, color):
    return f'<line x1="{x:.1f}" y1="{y:.1f}" x2="{x + length:.1f}" y2="{y:.1f}" stroke="{color}" stroke-width="{w:.1f}" stroke-linecap="round"/>'

LENGTHS = [.92, .64, .78, .4, .86, .55, .7, .3, .9, .6, .48, .82, .36, .74, .58, .88]

def lines(x0, y0, x1, rows, w, color, skip=(), short_last=True):
    """Log lines: rows at pitch 1.5 w (gap 0.5 w), lengths from a fixed list, round caps inside the box."""
    out = []; pitch = 1.5 * w; span = x1 - x0 - w
    for i in range(rows):
        if i in skip: continue
        L = LENGTHS[i % len(LENGTHS)] * span
        out.append(bar(x0 + w / 2, y0 + w / 2 + i * pitch, L, w, color))
    return "".join(out)

W, H = 1280, 640

def slab():
    """Ink ground, lockup left, one lime mark bleeding off the right edge."""
    m, _, _ = mark(840, 150, 620, C["lime"])
    lk, _ = lockup(96, 300, 100, C["lime"], C["paper"])
    t, _ = text(TAG, MONO, 22, 100, 364, C["fog"], 450)
    return doc(m + lk + t, W, H, C["ink"])

MROWS = 5   # rows the mark takes in a field of log lines: it is 6.1 strokes tall, five rows give 7

def row_mark(x, row_top, w, color):
    """The mark in the bars' stroke, centred in the MROWS rows starting at row_top, so the gap above
    and below it is the same (0.95 of a stroke). Returns (svg, width)."""
    _, _, mh = stroke_mark(0, 0, w, color)
    m, mw, _ = stroke_mark(x, row_top + (MROWS * 1.5 * w - 0.5 * w - mh) / 2, w, color)
    return m, mw

def stroke_mark(x, top, w, color):
    """The heavy mark drawn with stroke w, so it is one of the log lines."""
    _, _, ratio, rc, cap, tail = HEAVY
    return SQB.placed(w, ratio * w, rc, tail, cap, x, top, color)

def ledger(bg="ink", line="night", accent="lime", word="paper", muted="fog", mark_c=None):
    """Log lines on the right; four rows give way to the mark, drawn in the lines' own stroke."""
    w = 32; pitch = 1.5 * w; x0 = 840; y0 = 40; rows = 13
    mrow = 4; skip = set(range(mrow, mrow + MROWS))
    body = lines(x0, y0, W + 260, rows, w, C[line], skip=skip)
    m, mw = row_mark(x0, y0 + mrow * pitch, w, C[mark_c or accent])
    body += m + bar(x0 + mw + w, y0 + w / 2 + (mrow + 1) * pitch, 220, w, C[line])
    lk, _ = lockup(96, 300, 100, C[accent], C[word])
    t, _ = text(TAG, MONO, 22, 100, 364, C[muted], 450)
    return doc(body + lk + t, W, H, C[bg])

def paper():
    """Paper ground, ink lockup, a lime slab on the right with the ink mark inside it."""
    sx = 800
    body = f'<rect x="{sx}" y="0" width="{W - sx}" height="{H}" fill="{C["lime"]}"/>'
    m, mw, k = mark(sx + 120, 170, 300, C["ink"])
    lk, _ = lockup(96, 300, 100, C["ink"], C["ink"])
    t, _ = text(TAG, MONO, 22, 100, 364, C["slate"], 450)
    return doc(body + m + lk + t, W, H, C["paper"])

def light():
    """The ledger on paper: chalk lines, the ink mark."""
    return ledger(bg="paper", line="chalk", accent="ink", word="ink", muted="slate")

THEMES = {"dark": dict(bg="ink", line="night", accent="lime", word="paper", muted="fog"),
          "light": dict(bg="paper", line="chalk", accent="ink", word="ink", muted="slate")}

def field(w, h, x0, theme, bar_w, mrow=None):
    """Log lines from x0 to past the right edge, filling the height; MROWS rows from mrow hold the mark."""
    t = THEMES[theme]; pitch = 1.5 * bar_w
    rows = int((h + bar_w) // pitch) + 1; y0 = (h - (rows - 1) * pitch - bar_w) / 2
    mrow = (rows - MROWS) // 2 if mrow is None else mrow
    body = lines(x0, y0, w + 260, rows, bar_w, C[t["line"]], skip=set(range(mrow, mrow + MROWS)))
    m, mw = row_mark(x0, y0 + mrow * pitch, bar_w, C[t["accent"]])
    return body + m + bar(x0 + mw + bar_w, y0 + bar_w / 2 + (mrow + 1) * pitch, w, bar_w, C[t["line"]])

def readme(theme):
    """README header, 1280 x 320: lockup and tagline left, the field right."""
    t = THEMES[theme]; w, h = 1280, 320
    lk, _ = lockup(64, 150, 88, C[t["accent"]], C[t["word"]])
    tg, _ = text(TAG, MONO, 20, 68, 210, C[t["muted"]], 450)
    return doc(field(w, h, 860, theme, 22) + lk + tg, w, h, C[t["bg"]])

def release(version="1.2.1", theme="dark"):
    """Release banner, 1280 x 640: the version is the headline, the lockup above it."""
    t = THEMES[theme]
    lk, _ = lockup(96, 180, 56, C[t["accent"]], C[t["word"]])
    v, _ = text(version, OUTFIT, 168, 90, 380, C[t["word"]], 600, -0.02)
    tg, _ = text("Release notes: github.com/nathabonfim59/parkana", MONO, 20, 100, 452, C[t["muted"]], 450)
    return doc(field(W, H, 840, theme, 32) + lk + v + tg, W, H, C[t["bg"]])

def hero(theme):
    """Docs home hero image, 560 x 560 on a transparent ground: whole log lines (round caps at both
    ends, nothing cut by an edge), the middle five rows given to the mark drawn in the bars' stroke."""
    t = THEMES[theme]; w = 40; pitch = 1.5 * w; rows = 9; size = 560
    y0 = (size - (rows - 1) * pitch - w) / 2; mrow = 2
    L = [1.0, .72, None, None, None, None, None, .64, .9]   # None: the mark's rows (MROWS)
    body = ""
    for i, frac in enumerate(L):
        if frac is None: continue
        body += bar(w / 2, y0 + w / 2 + i * pitch, (size - w) * frac, w, C[t["line"]])
    m, mw = row_mark(0, y0 + mrow * pitch, w, C[t["accent"]])
    x = mw + w + w / 2          # one gap after the bowl, then a whole bar to the edge
    body += m + bar(x, y0 + w / 2 + (mrow + 1) * pitch, size - w / 2 - x, w, C[t["line"]])
    return f'<svg xmlns="http://www.w3.org/2000/svg" width="{size}" height="{size}" viewBox="0 0 {size} {size}">{body}</svg>\n'

BANNERS = {"slab": slab, "ledger": ledger, "paper": paper, "light": light,
           "readme-dark": lambda: readme("dark"), "readme-light": lambda: readme("light"),
           "release": release, "hero-dark": lambda: hero("dark"), "hero-light": lambda: hero("light")}

if __name__ == "__main__":
    out = pathlib.Path(sys.argv[1]); out.mkdir(parents=True, exist_ok=True)
    for n in sys.argv[2:] or BANNERS:
        f = out / f"{n}.svg"; f.write_text(BANNERS[n]())
        subprocess.run(["rsvg-convert", "-o", str(out / f"{n}.png"), str(f)], check=True)
    print(out)
