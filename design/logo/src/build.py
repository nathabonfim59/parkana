"""Build every file in design/logo/final from the mark geometry, the palette and the fonts.

Run: python3 src/build.py   (needs fontTools, Pillow and rsvg-convert)
Nothing in final/ is edited by hand.
"""
import html, pathlib, subprocess, sys

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import square_build as SQB
from variants import square_v
HEAVY = SQB.SQ["heavy"]          # (title, note, ratio g/w, corner radius in w, caps, tail)
from palette import PALETTE, table
from wordmark import outline

D = HERE.parent
FINAL = D / "final"; PNG = FINAL / "png"
PNG.mkdir(parents=True, exist_ok=True)
C = {k: v[0] for k, v in PALETTE.items()}
OUTFIT = "outfit/Outfit[wght].ttf"
CURRENT_FAVICON = D.parents[1] / "docs" / "public" / "favicon.svg"
STROKE = 'fill="none" stroke-linecap="round" stroke-linejoin="round"'


def write(name, text):
    p = FINAL / name; p.write_text(text); return p


def svgdoc(body, w, h, extra=""):
    return f'<svg xmlns="http://www.w3.org/2000/svg" width="{w:g}" height="{h:g}" viewBox="0 0 {w:g} {h:g}"{extra}>{body}</svg>\n'


# ---- the mark: the heavy square p (design/logo/NOTES.md) ------------------
def mark_g(color, box=212, size=256):
    return SQB.fitted(HEAVY, color, box, size)


def small_g(color):
    return SQB.small(HEAVY, color)


TILES = {  # name: (background, mark, edge)
    "dark": (C["ink"], C["lime"], C["night"]),
    "light": (C["paper"], C["ink"], C["chalk"]),
    "brand": (C["lime"], C["ink"], None),
}


def tile_large(bg, fg, edge):
    e = f'<rect x="8.5" y="8.5" width="239" height="239" rx="55.5" fill="none" stroke="{edge}"/>' if edge else ""
    return svgdoc(f'<rect x="8" y="8" width="240" height="240" rx="56" fill="{bg}"/>{e}{mark_g(fg, box=144)}', 256, 256)


def tile_small(bg, fg, edge):
    e = f'<rect x=".5" y=".5" width="31" height="31" rx="6.5" fill="none" stroke="{edge}"/>' if edge else ""
    return svgdoc(f'<rect width="32" height="32" rx="7" fill="{bg}"/>{e}{small_g(fg)}', 32, 32)


# ---- lockup and wordmark ---------------------------------------------------------------------
def lockup(mark_color, text_color):
    """Mark from the ascender to the descender of Outfit 500, 0.3 em gap, then the name."""
    return SQB.lockup(HEAVY, mark_color, text_color)


def wordmark(color):
    """The mark replaces the typed p: bowl = x-height, stroke = Outfit 500 stem, foot on the descender."""
    return SQB.wordmark(HEAVY, color), None


# ---- write the files -------------------------------------------------------------------------
def rsvg(src, out, w=None, h=None):
    cmd = ["rsvg-convert", "-o", str(out), str(src)]
    if w: cmd[1:1] = ["-w", str(w)]
    if h: cmd[1:1] = ["-h", str(h)]
    subprocess.run(cmd, check=True)


def build():
    mark_svg = svgdoc(mark_g("currentColor"), 256, 256)
    write("parkana-mark.svg", mark_svg)
    write("parkana-mark-small.svg", svgdoc(small_g("currentColor"), 32, 32))
    for name, (bg, fg, edge) in TILES.items():
        large = write(f"parkana-tile-{name}.svg", tile_large(bg, fg, edge))
        sm = write(f"parkana-tile-{name}-small.svg", tile_small(bg, fg, edge))
        for px in (16, 24, 32):
            rsvg(sm, PNG / f"parkana-tile-{name}-{px}.png", px, px)
        for px in (48, 64, 128, 180, 192, 256, 512):
            rsvg(large, PNG / f"parkana-tile-{name}-{px}.png", px, px)
    fav = write("favicon.svg", tile_small(C["lime"], C["ink"], None))
    for px in (16, 32, 48):
        rsvg(fav, PNG / f"favicon-{px}.png", px, px)
    lockups = {
        "parkana-lockup-light.svg": lockup(C["ink"], C["ink"]),
        "parkana-lockup-dark.svg": lockup(C["lime"], C["paper"]),
    }
    wl, ratio = wordmark(C["ink"]); wd, _ = wordmark(C["paper"])
    lockups["parkana-wordmark-light.svg"] = wl; lockups["parkana-wordmark-dark.svg"] = wd
    for n, s in lockups.items():
        p = write(n, s); rsvg(p, PNG / n.replace(".svg", "@2x.png"), h=240)
    # context boards: final icons next to the current docs favicon
    ctx = "/home/nathanael/.claude/skills/logo-iteration/tools/context.py"
    icons = [f"current={CURRENT_FAVICON}", f"favicon={fav}"] + [
        f"{n}={FINAL / f'parkana-tile-{n}.svg'}" for n in TILES] + [f"{n}-small={FINAL / f'parkana-tile-{n}-small.svg'}" for n in TILES]
    subprocess.run([sys.executable, ctx, str(FINAL / "_context-dark.png"), *icons, "--bg", C["ink"], "--fg", C["paper"]], check=True)
    subprocess.run([sys.executable, ctx, str(FINAL / "_context-light.png"), *icons, "--bg", C["paper"], "--fg", C["ink"]], check=True)
    write("brand.html", brand_html(lockups, ratio))


# ---- brand guide -----------------------------------------------------------------------------
def inline(svg_text, cls="", label=""):
    s = svg_text.strip().replace("<svg ", f'<svg class="{cls}" role="img" aria-label="{html.escape(label)}" ', 1)
    return s


def construction_svg():
    """The large mark on its pitch grid: the three row centerlines, the fold and the single gap."""
    _, _, ratio, rc, cap, tail = HEAVY
    _, ow, oh = SQB.placed(1, ratio, rc, tail, cap, 0, 0, "#000")
    box = 212; k = box / max(ow, oh); w = k; g = ratio * k; p = w + g; r = p / 2
    x0 = (256 - ow * k) / 2 + w / 2; y0 = (256 - oh * k) / 2 + w / 2      # stem and top row centerlines
    xl = x0 + 1.5 * p; xr = xl + 1.6 * p
    d = square_v(w, g, run=1.6, end=.4, tail=tail, rc=rc * w)[0]
    lines = [f'<line x1="16" x2="240" y1="{y0 + j * p:g}" y2="{y0 + j * p:g}" class="cl"/>' for j in range(3)]
    lines += [f'<line y1="16" y2="240" x1="{x:g}" x2="{x:g}" class="cl"/>' for x in (x0, xl, xr + r)]
    gx = xl + 0.9 * p; yfoot = y0 + oh * k - w
    ann = (f'<line x1="{gx:g}" x2="{gx:g}" y1="{y0 + w / 2:g}" y2="{y0 + p - w / 2:g}" class="dim"/>'
           f'<text x="{gx + 4:g}" y="{y0 + p / 2 + 4:g}" class="lab">g</text>'
           f'<line x1="{x0 + w / 2:g}" x2="{xl - r - w / 2:g}" y1="{y0 + 1.5 * p:g}" y2="{y0 + 1.5 * p:g}" class="dim"/>'
           f'<text x="{x0 + w / 2 + 2:g}" y="{y0 + 1.5 * p + 13:g}" class="lab">g</text>'
           f'<line x1="{x0 - w / 2:g}" x2="{x0 + w / 2:g}" y1="{yfoot + w / 2 + 10:g}" y2="{yfoot + w / 2 + 10:g}" class="dim"/>'
           f'<text x="{x0 + w / 2 + 4:g}" y="{yfoot + w / 2 + 14:g}" class="lab">w</text>')
    body = (f'<g transform="translate({x0:g} {y0:g})"><path d="{d}" style="stroke:var(--mark)" stroke-width="{w:g}" '
            f'fill="none" stroke-linecap="round" stroke-linejoin="round"/>'
            f'<path d="{d}" style="stroke:var(--line)" stroke-width="1" fill="none"/></g>' + "".join(lines) + ann)
    return svgdoc(body, 256, 256), w, g


def brand_html(lockups, word_ratio):
    mark_dark = svgdoc(mark_g(C["lime"]), 256, 256)
    cons, w, g = construction_svg()
    tiles = {n: tile_large(*v) for n, v in TILES.items()}
    tiles_small = {n: tile_small(*v) for n, v in TILES.items()}
    sizes = "".join(
        f'<figure><div class="sizes">'
        + "".join(f'<span style="width:{s}px;height:{s}px">{inline(tiles[n] if s > 32 else tiles_small[n], "fit", f"{n} tile at {s} px")}</span>' for s in (128, 64, 32, 16))
        + f'</div><figcaption>{n} tile at 128, 64, 32 and 16 px</figcaption></figure>' for n in TILES)
    swatches = "".join(
        f'<div class="sw"><div class="chip" style="background:{v[0]}"></div><b>{k}</b><code>{v[0]}</code><p>{html.escape(v[1])}</p></div>'
        for k, v in PALETTE.items())
    rows = "".join(
        f'<tr><td><span class="pair" style="background:{C[b]};color:{C[f]}">Aa</span></td><td>{f} on {b}</td>'
        f'<td>{c:.2f}:1</td><td>{"passes AA" if c >= 4.5 else "fails, not for text"}</td><td>{use}</td></tr>'
        for f, b, use, c in table())
    return f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Parkana brand guide, direction D</title>
<link rel="preconnect" href="https://fonts.googleapis.com">
<link rel="stylesheet" href="https://fonts.googleapis.com/css2?family=Outfit:wght@400;500;600&family=Red+Hat+Mono:wght@400;500&display=swap">
<link rel="icon" href="data:image/svg+xml,{html.escape(tile_small(C['lime'], C['ink'], None).strip().replace('#', '%23'))}">
<style>
:root {{ --ink:{C['ink']}; --night:{C['night']}; --paper:{C['paper']}; --chalk:{C['chalk']}; --lime:{C['lime']};
  --moss:{C['moss']}; --slate:{C['slate']}; --fog:{C['fog']}; --mark:var(--ink); --line:var(--lime); }}
* {{ box-sizing:border-box; }}
body {{ margin:0; background:var(--paper); color:var(--ink); font:400 17px/1.6 Outfit, system-ui, sans-serif; }}
main {{ max-width:1120px; margin:0 auto; padding:0 24px 80px; }}
h1, h2, h3 {{ font-weight:600; line-height:1.2; letter-spacing:-0.01em; }}
h2 {{ font-size:28px; margin:72px 0 8px; }}
h3 {{ font-size:18px; margin:24px 0 4px; }}
p {{ max-width:68ch; }}
a {{ color:var(--moss); }}
code {{ white-space:nowrap; }}
code, .mono {{ font-family:"Red Hat Mono", ui-monospace, monospace; font-size:.9em; }}
.hero {{ background:var(--ink); color:var(--paper); }}
.hero .in {{ max-width:1120px; margin:0 auto; padding:56px 24px; display:grid; grid-template-columns:minmax(0,260px) 1fr; gap:48px; align-items:center; }}
.hero h1 {{ font-size:clamp(34px, 6vw, 56px); margin:0 0 12px; }}
.hero p {{ color:var(--fog); margin:0; }}
.hero .tag {{ color:var(--lime); font-family:"Red Hat Mono", monospace; font-size:14px; letter-spacing:.04em; }}
svg.fit {{ width:100%; height:auto; display:block; }}
.grid {{ display:grid; gap:24px; grid-template-columns:repeat(auto-fit, minmax(240px, 1fr)); }}
.card {{ border:1px solid var(--chalk); border-radius:16px; padding:24px; background:#fff; }}
.card.dark {{ background:var(--ink); color:var(--paper); border-color:var(--night); }}
.cons {{ --mark:var(--chalk); --line:var(--moss); }}
.cons .cl {{ stroke:var(--slate); stroke-width:.6; stroke-dasharray:3 3; }}
.cons .dim {{ stroke:var(--moss); stroke-width:1.5; }}
.cons .lab {{ font:500 11px "Red Hat Mono", monospace; fill:var(--moss); }}
.lock {{ padding:32px; border-radius:16px; }}
.lock.l {{ background:#fff; border:1px solid var(--chalk); }}
.lock.d {{ background:var(--ink); }}
.lock svg {{ width:100%; max-width:420px; height:auto; display:block; }}
.sw .chip {{ height:72px; border-radius:12px; border:1px solid var(--chalk); }}
.sw b {{ display:block; margin-top:8px; }} .sw code {{ color:var(--slate); }} .sw p {{ margin:4px 0 0; font-size:15px; color:var(--slate); }}
.swatches {{ display:grid; gap:20px; grid-template-columns:repeat(auto-fill, minmax(150px, 1fr)); }}
.tablewrap {{ overflow-x:auto; }}
table {{ border-collapse:collapse; width:100%; font-size:15px; min-width:560px; }}
td, th {{ text-align:left; padding:8px 10px; border-bottom:1px solid var(--chalk); }}
.pair {{ display:inline-block; padding:2px 10px; border-radius:6px; font-weight:600; border:1px solid var(--chalk); }}
.spec .big {{ font-size:clamp(40px, 8vw, 72px); font-weight:500; line-height:1.05; letter-spacing:-0.01em; }}
.spec pre {{ background:var(--ink); color:var(--paper); padding:16px; border-radius:12px; overflow-x:auto; font:400 14px/1.6 "Red Hat Mono", monospace; }}
.spec pre .k {{ color:var(--lime); }} .spec pre .c {{ color:var(--fog); }}
.sizes {{ display:flex; align-items:flex-end; gap:20px; flex-wrap:wrap; }}
.sizes span {{ display:block; flex:none; }}
figure {{ margin:0 0 24px; }} figcaption {{ font-size:14px; color:var(--slate); margin-top:8px; }}
.rules li {{ margin:6px 0; max-width:68ch; }}
.meanings .card h3 {{ margin-top:0; }}
@media (max-width:640px) {{
  .hero .in {{ grid-template-columns:1fr; gap:24px; padding:40px 24px; }}
  .hero .in > div:first-child {{ max-width:160px; }}
  h2 {{ margin-top:56px; }}
}}
</style>
</head>
<body>
<header class="hero"><div class="in">
<div>{inline(mark_dark, "fit", "Parkana mark")}</div>
<div><div class="tag">Parkana brand guide</div>
<h1>One line, folded.</h1>
<p>The mark is a single stroke. It rises as the stem of a lowercase p, runs across the top, comes round and back along the bottom, then folds in on itself: one short pass inside the bowl. Log lines laid down in order, and the newest one still being written.</p></div>
</div></header>
<main>

<h2>Construction</h2>
<p>Everything comes from one pitch, <code>p = w + g</code>. The stroke is heavy, <code>w</code>, and every gap is <code>g = 0.5 w</code>: stem to the fold, top pass to inner pass, inner pass to bottom pass. The fold on the left is a half circle of radius <code>p / 2</code>; the shoulder and the two right corners are tight, radius <code>0.85 w</code>, so the bowl reads as a rounded rectangle. The run is <code>1.6 p</code>, the inner pass 0.4 of the run, and the stem drops 1.4 pitches below the bowl. Caps and joins are round.</p>
<div class="grid">
<div class="card cons">{inline(cons, "fit", "Construction grid")}</div>
<div class="card"><h3>Two optical sizes</h3>
<p>The large master is used at 48 px and up. Below that, use the small master: it is drawn on a 32 px grid with a 4 px stroke and a 2 px gap, a run of 1.3 p and a short stem, so that every edge lands on a whole pixel at 32 and at 16 px. Scaling the large master down gives strokes of about 1.4 px at 16 px and the bowl turns grey.</p>
<p>In the wordmark the mark takes the place of the typed p, drawn with the stroke of the Outfit 500 stem and the bowl on its x-height, so it sits in the word as a letter.</p></div>
</div>

<h2>What it carries</h2>
<div class="grid meanings">
<div class="card"><h3>A p</h3><p>The first letter of the name, drawn with one line. The bowl closes back to the stem, so it reads as a p, not an F, at every size.</p></div>
<div class="card"><h3>A stream, folded</h3><p>Collectors send an endless stream of lines. Parkana lays them into compact files. The fold is that step: one line becomes a block.</p></div>
<div class="card"><h3>Lines in order</h3><p>The line runs top, then bottom, then folds in: rows laid down in order. The short inner pass is the newest line: the log only grows at the end.</p></div>
<div class="card"><h3>At rest</h3><p>Park, as in data parked at rest. The line stops at a round end and stays where it was put.</p></div>
</div>

<h2>Lockup</h2>
<p>The lockup sets the mark from the ascender to the descender of the name in Outfit 500, with a gap of 0.3 em. Keep clear space of half the mark's height on every side. The wordmark, where the fold replaces the p, is for places where the name appears without the mark.</p>
<div class="grid">
<div class="lock l">{inline(lockups["parkana-lockup-light.svg"], "", "Parkana lockup on light")}</div>
<div class="lock d">{inline(lockups["parkana-lockup-dark.svg"], "", "Parkana lockup on dark")}</div>
<div class="lock l">{inline(lockups["parkana-wordmark-light.svg"], "", "Parkana wordmark on light")}</div>
<div class="lock d">{inline(lockups["parkana-wordmark-dark.svg"], "", "Parkana wordmark on dark")}</div>
</div>

<h2>Palette</h2>
<p>Ink and paper carry almost everything. Signal lime is the one accent: the mark on dark backgrounds, the brand tile, a highlight. On light backgrounds lime is too pale for text (1.21:1), so links and accents use moss.</p>
<div class="swatches">{swatches}</div>
<h3>Contrast (WCAG 2, computed)</h3>
<div class="tablewrap"><table><thead><tr><th>sample</th><th>pair</th><th>ratio</th><th>AA body text</th><th>use</th></tr></thead><tbody>{rows}</tbody></table></div>

<h2>Type</h2>
<div class="grid spec">
<div class="card"><div class="big">Outfit</div><p>Outfit (SIL Open Font License) for the wordmark, headings and text. A geometric sans with round terminals that match the mark's round caps. Wordmark and headings at 500 or 600, text at 400.</p>
<p style="font-weight:600;font-size:22px;margin:0">Logs land as Parquet files.</p>
<p style="margin:0">Collectors push to the Loki API; the querier reads the files with DuckDB.</p></div>
<div class="card"><div class="big mono" style="font-size:clamp(32px,6vw,56px)">Red Hat Mono</div><p>Red Hat Mono (SIL Open Font License) for code, flags, LogQL and numbers in tables.</p>
<pre><span class="c"># errors in the last hour</span>
<span class="k">sum by</span> (service) (
  count_over_time({{env="prod"}} |= "error" [1h])
)</pre></div>
</div>

<h2>Icons</h2>
<p>App tiles in three colorways. At 32 px and below the tiles use the small master. The favicon is the brand tile on the 32 grid.</p>
{sizes}

<h2>Rules</h2>
<ul class="rules">
<li>Draw the mark with one stroke weight and round caps. Do not outline it, fill its counters or add a second line.</li>
<li>Do not rotate or mirror it. Turned or flipped it reads as a q, a d or a numeral.</li>
<li>Use the small master at 32 px and below, the large master at 48 px and above.</li>
<li>Use the mark in ink on light, and in lime or paper on dark. Do not set lime on paper or white.</li>
<li>Do not place the mark on photographs or gradients. Use a tile.</li>
<li>Set the name in lowercase in the lockup and wordmark. In running text write Parkana.</li>
<li>Do not stretch the lockup or change the gap between mark and name.</li>
</ul>
</main>
</body>
</html>
"""


# ---- assets used by the repository ------------------------------------------------------------
REPO = D.parents[1]


def tight(svg, pad=30, desc=21):
    """The wordmark for a nav bar: the clear space cut off, and as much room above the x-height as the
    p's descender takes below it, so the box's centre is the centre of the lowercase letters and the
    word lines up with text set beside it. pad and desc are SQB.wordmark's 0.3 and 0.21 of its size."""
    import re
    xh = outline(SQB.OUTFIT, "x", SQB.S, wght=500)[2]["xh"]
    w = float(re.search(r'viewBox="0 0 ([\d.]+) ', svg).group(1)) - 2 * pad
    y, h = pad - desc, xh + 2 * desc
    return re.sub(r'width="[\d.]+" height="[\d.]+" viewBox="[^"]+"',
                  f'width="{w:.2f}" height="{h:.2f}" viewBox="{pad} {y:.2f} {w:.2f} {h:.2f}"', svg, count=1)


def publish_site():
    """Write the brand files the docs site, the README and the Grafana plugin use. They are generated
    here, like everything in final/; never edit them by hand."""
    pub = REPO / "docs" / "public"; brand = pub / "brand"; brand.mkdir(parents=True, exist_ok=True)
    (pub / "favicon.svg").write_text(tile_small(C["lime"], C["ink"], None))
    (brand / "parkana-mark-ink.svg").write_text(svgdoc(mark_g(C["ink"]), 256, 256))
    (brand / "parkana-mark-lime.svg").write_text(svgdoc(mark_g(C["lime"]), 256, 256))
    (brand / "parkana-wordmark-light.svg").write_text(wordmark(C["ink"])[0])
    (brand / "parkana-wordmark-dark.svg").write_text(wordmark(C["paper"])[0])
    for name, color in (("light", C["ink"]), ("dark", C["paper"])):   # the docs nav: no clear-space padding
        (brand / f"parkana-wordmark-{name}-tight.svg").write_text(tight(wordmark(color)[0]))
    tile = brand / "parkana-icon.svg"; tile.write_text(tile_large(C["lime"], C["ink"], None))
    rsvg(tile, brand / "apple-touch-icon.png", 180, 180)
    rsvg(tile, brand / "parkana-icon-512.png", 512, 512)
    (REPO / "grafana" / "parkana-datasource" / "src" / "img" / "logo.svg").write_text(tile_large(C["lime"], C["ink"], None))
    banners = REPO / "design" / "system" / "project" / "assets" / "Banners"   # design/system/src/system.py
    for n in ("readme-dark.svg", "readme-light.svg", "hero-dark.svg", "hero-light.svg", "social-ledger.png"):
        (brand / n).write_bytes((banners / n).read_bytes())


if __name__ == "__main__":
    build()
    if "--site" in sys.argv:   # write the repository copies only when asked
        publish_site()
    print("built", FINAL)
