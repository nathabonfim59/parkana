"""Build design/logo/variants/: two variations of the direction D mark that stop it reading as
an F (the original's passes hang off the top of the stem like an F's arms). In both, the bowl
returns to the stem at the bottom and the fold moves inside it as one short pass: the line still
being written.

  round   the bowl's right side is a half circle of radius p (variants.inward)
  square  the right side is two small turns, the original's vocabulary (variants.inward_square)

Run with a Python that has fontTools: python3 src/variants_build.py
"""
import html, pathlib, subprocess, sys
HERE = pathlib.Path(__file__).resolve().parent; sys.path.insert(0, str(HERE))
from variants import inward, inward_square
from palette import PALETTE, contrast
from wordmark import outline


D = HERE.parent; OUT = D / "variants"
C = {k: v[0] for k, v in PALETTE.items()}
OUTFIT = "outfit/Outfit[wght].ttf"
STROKE = 'fill="none" stroke-linecap="round" stroke-linejoin="round"'
RATIO, END = 0.7, 0.4
VARIANTS = {
    "round": dict(fn=inward, run=1.6, title="Round", note="The bowl's right side is a half circle. Softer, closer to the letter, and to Outfit's own p."),
    "square": dict(fn=inward_square, run=1.6, title="Square", note="The right side is two small turns joined by a straight, the turn radius of the original fold. More technical, closer to D as it was."),
}

def placed(fn, w, g, x, top, color, **kw):
    """Stroke the centerline path so its outer box starts at (x, top). Returns (svg, outer w, outer h)."""
    d, x0, y0, x1, y1 = fn(w, g, **kw)
    return (f'<path transform="translate({x - x0 + w/2:g} {top - y0 + w/2:g})" d="{d}" stroke="{color}" '
            f'stroke-width="{w:g}" {STROKE}/>'), x1 - x0 + w, y1 - y0 + w

def fitted(v, color, box, size=256):
    fn, run = v["fn"], v["run"]
    _, x0, y0, x1, y1 = fn(1.0, RATIO, run=run, end=END)
    k = box / max(x1 - x0 + 1, y1 - y0 + 1); w = k; g = RATIO * k
    _, ow, oh = placed(fn, w, g, 0, 0, color, run=run, end=END)
    return placed(fn, w, g, (size - ow) / 2, (size - oh) / 2, color, run=run, end=END)[0]

def small(v, color):
    """32 grid master: w 4, g 2, p 6; run 4/3 so every vertical edge lands on a whole pixel."""
    fn = v["fn"]; w, g = 4, 2
    _, ow, oh = placed(fn, w, g, 0, 0, color, run=4/3, end=0.5, tail=2/3)
    return placed(fn, w, g, round((32 - ow) / 2), round((32 - oh) / 2), color, run=4/3, end=0.5, tail=2/3)[0]

def svgdoc(body, w, h):
    return f'<svg xmlns="http://www.w3.org/2000/svg" width="{w:g}" height="{h:g}" viewBox="0 0 {w:g} {h:g}">{body}</svg>\n'

TILES = {"dark": (C["ink"], C["lime"], C["night"]), "light": (C["paper"], C["ink"], C["chalk"]), "brand": (C["lime"], C["ink"], None)}

def tile(v, bg, fg, edge):
    e = f'<rect x="8.5" y="8.5" width="239" height="239" rx="55.5" fill="none" stroke="{edge}"/>' if edge else ""
    return svgdoc(f'<rect x="8" y="8" width="240" height="240" rx="56" fill="{bg}"/>{e}{fitted(v, fg, 144)}', 256, 256)

def tile_small(v, bg, fg, edge):
    e = f'<rect x=".5" y=".5" width="31" height="31" rx="6.5" fill="none" stroke="{edge}"/>' if edge else ""
    return svgdoc(f'<rect width="32" height="32" rx="7" fill="{bg}"/>{e}{small(v, fg)}', 32, 32)

S = 100
def wordmark(v, color):
    """The mark is the word's p: bowl outer height = Outfit's x-height, stroke = Outfit 500's stem,
    foot on the descender. Bowl rows: top, inner pass, bottom, so p = (xh - w) / 2."""
    pad = 0.3 * S; _, _, m = outline(OUTFIT, "x", S, wght=500)
    xh = m["xh"]; base = pad + xh; w = 0.11 * S
    p = (xh - w) / 2; g = p - w; bot = base + 0.21 * S
    tail = (bot - pad - w) / p - 3
    mk, mw, _ = placed(v["fn"], w, g, pad, pad, color, run=0.9, end=0.5, tail=tail)
    t, adv, _ = outline(OUTFIT, "arkana", S, x=pad + mw + 0.03 * S, y=base, tracking=-0.01, wght=500)
    return svgdoc(mk + f'<path d="{t}" fill="{color}"/>', round(pad + mw + 0.03 * S + adv + pad, 2), round(bot + pad, 2)), g / w

def lockup(v, mark_color, text_color):
    """Mark from Outfit's ascender to its descender, 0.3 em from the name."""
    pad = 0.3 * S; base = pad + 0.72 * S; H = 0.98 * S
    _, x0, y0, x1, y1 = v["fn"](1.0, RATIO, run=v["run"], end=END)
    k = H / (y1 - y0 + 1)
    mk, mw, _ = placed(v["fn"], k, RATIO * k, pad, pad, mark_color, run=v["run"], end=END)
    t, adv, _ = outline(OUTFIT, "parkana", S, x=pad + mw + 0.3 * S, y=base, tracking=-0.01, wght=500)
    return svgdoc(mk + f'<path d="{t}" fill="{text_color}"/>', round(pad + mw + 0.3 * S + adv + pad, 2), round(pad + H + pad, 2))

def rsvg(src, out, w=None, h=None):
    cmd = ["rsvg-convert", "-o", str(out), str(src)]
    if w: cmd[1:1] = ["-w", str(w)]
    if h: cmd[1:1] = ["-h", str(h)]
    subprocess.run(cmd, check=True)

def build():
    files = {}
    for name, v in VARIANTS.items():
        out = OUT / name; png = out / "png"; png.mkdir(parents=True, exist_ok=True)
        f = files[name] = {}
        def w_(n, s): p = out / n; p.write_text(s); f[n] = s; return p
        w_("parkana-mark.svg", svgdoc(fitted(v, "currentColor", 212), 256, 256))
        w_("parkana-mark-small.svg", svgdoc(small(v, "currentColor"), 32, 32))
        for t, (bg, fg, edge) in TILES.items():
            L = w_(f"parkana-tile-{t}.svg", tile(v, bg, fg, edge)); Sm = w_(f"parkana-tile-{t}-small.svg", tile_small(v, bg, fg, edge))
            for px in (16, 24, 32): rsvg(Sm, png / f"parkana-tile-{t}-{px}.png", px, px)
            for px in (48, 64, 128, 180, 192, 256, 512): rsvg(L, png / f"parkana-tile-{t}-{px}.png", px, px)
        fav = w_("favicon.svg", tile_small(v, C["lime"], C["ink"], None))
        for px in (16, 32, 48): rsvg(fav, png / f"favicon-{px}.png", px, px)
        wl, ratio = wordmark(v, C["ink"]); wd, _ = wordmark(v, C["paper"]); v["word_ratio"] = ratio
        for n, s in {"parkana-wordmark-light.svg": wl, "parkana-wordmark-dark.svg": wd,
                     "parkana-lockup-light.svg": lockup(v, C["ink"], C["ink"]),
                     "parkana-lockup-dark.svg": lockup(v, C["lime"], C["paper"])}.items():
            rsvg(w_(n, s), png / n.replace(".svg", "@2x.png"), h=240)
    ctx = "/home/nathanael/.claude/skills/logo-iteration/tools/context.py"
    icons = [f"current={D.parents[1] / 'docs/public/favicon.svg'}", f"D-original={D / 'final/favicon.svg'}"]
    for name in VARIANTS:
        icons += [f"{name}-fav={OUT / name / 'favicon.svg'}", f"{name}-dark={OUT / name / 'parkana-tile-dark-small.svg'}"]
    for bgname, fgname in (("ink", "paper"), ("paper", "ink")):
        subprocess.run([sys.executable, ctx, str(OUT / f"_context-{bgname}.png"), *icons, "--bg", C[bgname], "--fg", C[fgname]], check=True)
    (OUT / "compare.html").write_text(page(files))

def sizes(svg_small, svg_large):
    cells = "".join(f'<div class="sz"><div style="width:{px}px;height:{px}px">{svg_small if px <= 32 else svg_large}</div><span>{px}</span></div>' for px in (128, 64, 32, 16))
    return f'<div class="row">{cells}</div>'

def page(files):
    orig = {n: (D / "final" / n).read_text() for n in ("favicon.svg", "parkana-tile-dark.svg", "parkana-tile-dark-small.svg", "parkana-wordmark-light.svg")}
    hero = "".join(f'<figure><div class="big">{svgdoc(fitted(v, C["lime"], 212), 256, 256)}</div><figcaption>{v["title"]}</figcaption></figure>' for v in VARIANTS.values())
    secs = ""
    for name, v in VARIANTS.items():
        f = files[name]
        secs += f'''<section class="band"><div class="in"><h2>{v["title"]}</h2><p>{v["note"]}</p>
<div class="grid3">{"".join(f'<div class="card {c}">{f[n]}</div>' for n, c in (("parkana-wordmark-light.svg", "l"), ("parkana-wordmark-dark.svg", "d"), ("parkana-lockup-light.svg", "l"), ("parkana-lockup-dark.svg", "d")))}</div>
<h3>Tiles at 128, 64, 32 and 16 px</h3>
{"".join(sizes(f[f"parkana-tile-{t}-small.svg"], f[f"parkana-tile-{t}.svg"]) for t in TILES)}
<p class="small">Files: <code>design/logo/variants/{name}/</code>. At 32 px and below the tiles switch to the small master, drawn on whole pixels.</p></div></section>'''
    return f'''<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Parkana D, two variations</title>
<link rel="preconnect" href="https://fonts.googleapis.com"><link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
<link href="https://fonts.googleapis.com/css2?family=Outfit:wght@400;500;600&family=Red+Hat+Mono:wght@400;500&display=swap" rel="stylesheet">
<style>
/* VOICE: a design review sheet: the problem, two answers, evidence at every size.
   IDEA: a proof sheet from the type foundry: the same letter cut twice.
   PICTURE: both marks large in lime on ink, side by side, then each at 128 to 16 px.
   COLOUR and TYPE: direction D: ink {C["ink"]}, paper {C["paper"]}, lime {C["lime"]}; Outfit, Red Hat Mono.
   LAYOUT: ink hero with the two marks, a band on why it read as F, then one band per variation. */
:root{{color-scheme:light dark;--bg:light-dark({C["paper"]},{C["ink"]});--ink:light-dark({C["ink"]},{C["paper"]});--mut:light-dark({C["slate"]},{C["fog"]});--line:light-dark({C["chalk"]},{C["night"]})}}
:root[data-theme=light]{{color-scheme:light}}:root[data-theme=dark]{{color-scheme:dark}}
*{{box-sizing:border-box;min-width:0}}body{{margin:0;background:var(--bg);color:var(--ink);font:16px/1.6 Outfit,system-ui,sans-serif;overflow-x:clip}}
h1,h2,h3{{font-weight:600;line-height:1.1;text-wrap:balance;margin:0 0 .5em}}h1{{font-size:clamp(32px,5vw,50px)}}h2{{font-size:clamp(24px,3vw,32px)}}h3{{font-size:17px;margin-top:1.6em}}
p{{max-width:66ch;color:var(--mut);margin:0 0 1em}}.small{{font-size:14px}}code{{font:14px 'Red Hat Mono',monospace}}
.band{{padding:clamp(32px,5vw,64px) max(5vw,16px);border-bottom:1px solid var(--line)}}.in{{max-width:1100px;margin:0 auto}}
.hero{{background:{C["ink"]};color:{C["paper"]}}}.hero p{{color:{C["fog"]}}}
.pair{{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:24px;margin-top:28px}}
figure{{margin:0;text-align:center}}figure .big svg{{width:100%;max-width:260px;height:auto}}figcaption{{color:{C["fog"]};font:500 14px 'Red Hat Mono',monospace}}
.why{{display:grid;grid-template-columns:auto minmax(0,1fr);gap:28px;align-items:center}}.why svg{{width:120px;height:auto}}
.grid3{{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:16px}}
.card{{border-radius:8px;padding:22px;display:grid;place-items:center;min-height:120px;border:1px solid var(--line)}}.card.l{{background:{C["paper"]}}}.card.d{{background:{C["ink"]};border-color:{C["night"]}}}
.card svg{{width:auto;max-width:100%;height:clamp(44px,7vw,80px)}}
.row{{display:flex;flex-wrap:wrap;align-items:flex-end;gap:20px;padding:12px 0;border-bottom:1px solid var(--line)}}
.sz{{display:flex;flex-direction:column;align-items:center;gap:6px}}.sz svg{{width:100%;height:100%;display:block}}.sz span{{font-size:13px;color:var(--mut)}}
@media(max-width:640px){{.grid3,.why{{grid-template-columns:minmax(0,1fr)}}}}
</style></head><body>
<header class="band hero"><div class="in">
<h1>One line, folded, read as a p</h1>
<p>Direction D read as an F because every pass of the fold hung off the top of the stem, the way an F's arms do, and the bowl never came back to the stem. Both variations close the bowl at the bottom and move the fold inside it: one short pass that curls in and stops, the line still being written.</p>
<div class="pair">{hero}</div></div></header>
<section class="band"><div class="in why"><div>{orig["parkana-tile-dark.svg"]}</div>
<div><h2>What changed</h2><p>A lowercase p has two cues an F lacks: a round right side and a bowl that meets the stem again at the bottom. The original had neither. The variations keep one stroke, round caps, Outfit and the palette; they keep the original's rule that every gap equals <code>g</code> (here <code>g</code> = 0.7 of the stroke). The inner pass is 0.4 of the run: longer, it turns into a small e inside the bowl.</p>
<p>Tested and dropped: a plain two-pass hook (readable, but a generic monoline P), a four-pass fold closing on the stem (reads FS), and a fold rising from the bottom (reads S on a stick).</p></div></div></section>
{secs}
</body></html>
'''

if __name__ == "__main__":
    build(); print(OUT)
