"""Helpers for the square mark: placed, fitted, small, tile, wordmark and lockup. The heavy variant
(SQ["heavy"]) is the Parkana mark; build.py draws every final file with it. The other variants in SQ
are kept for comparison (python3 src/square_build.py writes them under variants/, which is ignored).
"""
import pathlib, subprocess, sys
HERE = pathlib.Path(__file__).resolve().parent; sys.path.insert(0, str(HERE))
from variants import square_v
from wordmark import outline
from variants_build import svgdoc, rsvg, TILES, C, OUTFIT, sizes, D, OUT

# name: title, note, ratio (g / w), corner radius as a multiple of w (None = p/2), caps, tail
SQ = {
    "base":  ("Base", "The square variation as you picked it: every corner the original's turn radius, round caps.", .7, None, "round", .4),
    "tight": ("Tight", "Outer corners hug the stroke (radius 0.85 w), the bowl becomes a crisp rounded rectangle.", .7, .85, "round", .4),
    "heavy": ("Heavy", "A bolder stroke with narrower gaps (g = 0.5 w) and tight corners. The most solid at 16 px.", .5, .85, "round", .4),
    "cut":   ("Cut", "Flat-cut ends on the stem foot and the inner pass, tight corners, the round fold kept. The most technical.", .7, .85, "butt", .4),
}

def path(w, g, rc, tail, run=1.6, end=0.4):
    return square_v(w, g, run=run, end=end, tail=tail, rc=None if rc is None else rc * w)

def placed(w, g, rc, tail, cap, x, top, color, **kw):
    d, x0, y0, x1, y1 = path(w, g, rc, tail, **kw)
    join = "round" if cap == "round" else "miter"
    ext = w / 2 if cap != "butt" else 0          # butt caps do not extend past the foot
    return (f'<path transform="translate({x - x0 + w/2:g} {top - y0 + w/2:g})" d="{d}" stroke="{color}" stroke-width="{w:g}" '
            f'fill="none" stroke-linecap="{cap}" stroke-linejoin="{join}"/>'), x1 - x0 + w, y1 - y0 + w / 2 + ext

def fitted(v, color, box, size=256):
    _, _, ratio, rc, cap, tail = v
    _, ow, oh = placed(1, ratio, rc, tail, cap, 0, 0, color)
    k = box / max(ow, oh)
    return placed(k, ratio * k, rc, tail, cap, (size - ow * k) / 2, (size - oh * k) / 2, color)[0]

def small(v, color):
    """32 grid: w 4, g 2 (p 6), run 4/3 so vertical edges are whole pixels, tail 0.4 like the large mark."""
    _, _, _, rc, cap, _ = v
    _, ow, oh = placed(4, 2, rc, .4, cap, 0, 0, color, run=4/3, end=.5)
    return placed(4, 2, rc, .4, cap, round((32 - ow) / 2), round((32 - oh) / 2), color, run=4/3, end=.5)[0]

def tile(v, bg, fg, edge):
    e = f'<rect x="8.5" y="8.5" width="239" height="239" rx="55.5" fill="none" stroke="{edge}"/>' if edge else ""
    return svgdoc(f'<rect x="8" y="8" width="240" height="240" rx="56" fill="{bg}"/>{e}{fitted(v, fg, 150)}', 256, 256)

def tile_small(v, bg, fg, edge):
    e = f'<rect x=".5" y=".5" width="31" height="31" rx="6.5" fill="none" stroke="{edge}"/>' if edge else ""
    return svgdoc(f'<rect width="32" height="32" rx="7" fill="{bg}"/>{e}{small(v, fg)}', 32, 32)

S = 100
def wordmark(v, color):
    """Mark as the word's p: bowl outer height = Outfit's x-height, stroke = Outfit 500's stem (0.11 em),
    foot on the descender."""
    _, _, _, rc, cap, _ = v
    pad = 0.3 * S; _, _, m = outline(OUTFIT, "x", S, wght=500)
    xh = m["xh"]; base = pad + xh; w = 0.11 * S; p = (xh - w) / 2; g = p - w; bot = base + 0.21 * S
    tail = (bot - pad - w) / p - 3
    mk, mw, _ = placed(w, g, rc, tail, cap, pad, pad, color, run=.9, end=.5)
    t, adv, _ = outline(OUTFIT, "arkana", S, x=pad + mw + 0.03 * S, y=base, tracking=-0.01, wght=500)
    return svgdoc(mk + f'<path d="{t}" fill="{color}"/>', round(pad + mw + 0.03 * S + adv + pad, 2), round(bot + pad, 2))

def lockup(v, mark_color, text_color):
    _, _, ratio, rc, cap, tail = v
    pad = 0.3 * S; base = pad + 0.72 * S; H = 0.98 * S
    _, ow, oh = placed(1, ratio, rc, tail, cap, 0, 0, "#000"); k = H / oh
    mk, mw, _ = placed(k, ratio * k, rc, tail, cap, pad, pad, mark_color)
    t, adv, _ = outline(OUTFIT, "parkana", S, x=pad + mw + 0.3 * S, y=base, tracking=-0.01, wght=500)
    return svgdoc(mk + f'<path d="{t}" fill="{text_color}"/>', round(pad + mw + 0.3 * S + adv + pad, 2), round(pad + H + pad, 2))

def build():
    files = {}
    for name, v in SQ.items():
        out = OUT / f"square-{name}"; png = out / "png"; png.mkdir(parents=True, exist_ok=True); f = files[name] = {}
        def w_(n, s): p = out / n; p.write_text(s); f[n] = s; return p
        w_("parkana-mark.svg", svgdoc(fitted(v, "currentColor", 212), 256, 256))
        w_("parkana-mark-small.svg", svgdoc(small(v, "currentColor"), 32, 32))
        for t, (bg, fg, edge) in TILES.items():
            L = w_(f"parkana-tile-{t}.svg", tile(v, bg, fg, edge)); Sm = w_(f"parkana-tile-{t}-small.svg", tile_small(v, bg, fg, edge))
            for px in (16, 24, 32): rsvg(Sm, png / f"parkana-tile-{t}-{px}.png", px, px)
            for px in (48, 64, 128, 180, 192, 256, 512): rsvg(L, png / f"parkana-tile-{t}-{px}.png", px, px)
        fav = w_("favicon.svg", tile_small(v, C["lime"], C["ink"], None))
        for px in (16, 32, 48): rsvg(fav, png / f"favicon-{px}.png", px, px)
        for n, s in {"parkana-wordmark-light.svg": wordmark(v, C["ink"]), "parkana-wordmark-dark.svg": wordmark(v, C["paper"]),
                     "parkana-lockup-light.svg": lockup(v, C["ink"], C["ink"]), "parkana-lockup-dark.svg": lockup(v, C["lime"], C["paper"])}.items():
            rsvg(w_(n, s), png / n.replace(".svg", "@2x.png"), h=240)
    ctx = "/home/nathanael/.claude/skills/logo-iteration/tools/context.py"
    icons = [f"current={D.parents[2] / 'docs/public/favicon.svg'}"] + [f"{n}={OUT / f'square-{n}' / 'favicon.svg'}" for n in SQ] \
          + [f"{n}-dark={OUT / f'square-{n}' / 'parkana-tile-dark-small.svg'}" for n in SQ]
    for bgname, fgname in (("ink", "paper"), ("paper", "ink")):
        subprocess.run([sys.executable, ctx, str(OUT / f"_context-square-{bgname}.png"), *icons, "--bg", C[bgname], "--fg", C[fgname]], check=True)
    (OUT / "compare-square.html").write_text(page(files))

def page(files):
    hero = "".join(f'<figure><div class="big">{svgdoc(fitted(v, C["lime"], 212), 256, 256)}</div><figcaption>{v[0]}</figcaption></figure>' for v in SQ.values())
    secs = ""
    for name, v in SQ.items():
        f = files[name]
        cards = "".join(f'<div class="card {c}">{f[n]}</div>' for n, c in (("parkana-wordmark-light.svg", "l"), ("parkana-wordmark-dark.svg", "d"), ("parkana-lockup-light.svg", "l"), ("parkana-lockup-dark.svg", "d")))
        secs += (f'<section class="band"><div class="in"><h2>{v[0]}</h2><p>{v[1]}</p><div class="grid">{cards}</div>'
                 + "".join(sizes(f[f"parkana-tile-{t}-small.svg"], f[f"parkana-tile-{t}.svg"]) for t in TILES)
                 + f'<p class="small">Files: <code>design/logo/variants/square-{name}/</code></p></div></section>')
    return f'''<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Parkana D, square variations</title>
<link rel="preconnect" href="https://fonts.googleapis.com"><link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
<link href="https://fonts.googleapis.com/css2?family=Outfit:wght@400;500;600&family=Red+Hat+Mono:wght@400;500&display=swap" rel="stylesheet">
<style>
/* VOICE: a design review sheet: one letter, four cuts, evidence at every size.
   IDEA: a foundry proof of the same glyph in four weights and finishes.
   PICTURE: the four marks large in lime on ink in a row, then each at 128 to 16 px.
   COLOUR and TYPE: direction D: ink {C["ink"]}, paper {C["paper"]}, lime {C["lime"]}; Outfit, Red Hat Mono.
   LAYOUT: ink hero with the four marks, then one band per variation. */
:root{{color-scheme:light dark;--bg:light-dark({C["paper"]},{C["ink"]});--ink:light-dark({C["ink"]},{C["paper"]});--mut:light-dark({C["slate"]},{C["fog"]});--line:light-dark({C["chalk"]},{C["night"]})}}
:root[data-theme=light]{{color-scheme:light}}:root[data-theme=dark]{{color-scheme:dark}}
*{{box-sizing:border-box;min-width:0}}body{{margin:0;background:var(--bg);color:var(--ink);font:16px/1.6 Outfit,system-ui,sans-serif;overflow-x:clip}}
h1,h2{{font-weight:600;line-height:1.1;text-wrap:balance;margin:0 0 .5em}}h1{{font-size:clamp(32px,5vw,50px)}}h2{{font-size:clamp(24px,3vw,32px)}}
p{{max-width:66ch;color:var(--mut);margin:0 0 1em}}.small{{font-size:14px;margin-top:1em}}code{{font:14px 'Red Hat Mono',monospace}}
.band{{padding:clamp(32px,5vw,64px) max(5vw,16px);border-bottom:1px solid var(--line)}}.in{{max-width:1100px;margin:0 auto}}
.hero{{background:{C["ink"]};color:{C["paper"]}}}.hero p{{color:{C["fog"]}}}
.four{{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:20px;margin-top:28px}}
figure{{margin:0;text-align:center}}figure svg{{width:100%;max-width:220px;height:auto}}figcaption{{color:{C["fog"]};font:500 14px 'Red Hat Mono',monospace}}
.grid{{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:16px;margin-bottom:12px}}
.card{{border-radius:8px;padding:22px;display:grid;place-items:center;min-height:120px;border:1px solid var(--line)}}.card.l{{background:{C["paper"]}}}.card.d{{background:{C["ink"]};border-color:{C["night"]}}}
.card svg{{width:auto;max-width:100%;height:clamp(44px,7vw,80px)}}
.row{{display:flex;flex-wrap:wrap;align-items:flex-end;gap:20px;padding:12px 0;border-bottom:1px solid var(--line)}}
.sz{{display:flex;flex-direction:column;align-items:center;gap:6px}}.sz svg{{width:100%;height:100%;display:block}}.sz span{{font-size:13px;color:var(--mut)}}
@media(max-width:700px){{.four,.grid{{grid-template-columns:repeat(2,minmax(0,1fr))}}}}@media(max-width:420px){{.grid{{grid-template-columns:minmax(0,1fr)}}}}
</style></head><body>
<header class="band hero"><div class="in">
<h1>The square p, four cuts</h1>
<p>Variations of the square version. Every one keeps one line, the bowl closing back to the stem and the short inner pass. They change one thing each: corners, stroke weight or end caps. All four share a short stem (0.4 pitch below the bowl): once the bowl closes it does the work of the p, so a long stem only made the mark a flag on a pole. Tested and dropped: a squared fold (a Greek key), a wider bowl (stops reading as p), a lighter stroke (spidery at 16 px), a longer inner pass (a meander) and a long stem.</p>
<div class="four">{hero}</div></div></header>
{secs}
</body></html>
'''

if __name__ == "__main__":
    build(); print(OUT / "compare-square.html")
