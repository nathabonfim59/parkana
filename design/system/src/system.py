"""Build design/system/project/: the Parkana design system as files (tokens, fonts, README, component
previews, assets). Source of truth for the published design-system artifact.

Run with the venv Python (fontTools + brotli): python3 src/system.py
"""
import json, pathlib, shutil, subprocess, sys, tempfile
HERE = pathlib.Path(__file__).resolve().parent; ROOT = HERE.parent
LOGO = ROOT.parent / "logo"
sys.path.insert(0, str(HERE)); sys.path.insert(0, str(LOGO / "src"))
import icons, banners, colors
import square_build as SQB
from palette import PALETTE
from fontTools.ttLib import TTFont

OUT = ROOT / "project"
P = {k: v[0] for k, v in PALETTE.items()}
HEAVY = SQB.SQ["heavy"]


def write(rel, text):
    f = OUT / rel; f.parent.mkdir(parents=True, exist_ok=True); f.write_text(text); return f


# ---------------------------------------------------------------- tokens
def tokens():
    base = [(k, v[0], v[1]) for k, v in PALETTE.items()]
    color = [{"name": n, "value": {"dark": d, "light": l}, "usage": u} for n, d, l, u in colors.SEM]
    color += [{"name": f"palette-{k}", "value": v, "usage": f"Base palette. {u}"} for k, v, u in base]
    return {
        "name": "Parkana", "version": 1,
        "color": {"themes": [{"id": "dark", "name": "Dark"}, {"id": "light", "name": "Light"}], "tokens": color},
        "type": {
            "fonts": [
                {"family": "Outfit", "file": "fonts/Outfit.woff2", "weight": "100 900"},
                {"family": "Red Hat Mono", "file": "fonts/RedHatMono.woff2", "weight": "300 700"},
            ],
            "families": {"sans": "Outfit, ui-sans-serif, system-ui, sans-serif",
                         "mono": "\"Red Hat Mono\", ui-monospace, SFMono-Regular, Menlo, monospace"},
            "groups": [
                {"name": "Display", "family": "sans", "styles": [
                    {"name": "display", "fontSize": "64px", "lineHeight": "64px", "fontWeight": 600, "letterSpacing": "-0.02em", "sample": "Logs in Parquet", "usage": "Landing hero and banners. One per page."},
                    {"name": "h1", "fontSize": "40px", "lineHeight": "44px", "fontWeight": 600, "letterSpacing": "-0.015em", "sample": "Getting started", "usage": "Page title."},
                    {"name": "h2", "fontSize": "28px", "lineHeight": "34px", "fontWeight": 600, "letterSpacing": "-0.01em", "sample": "Run with S3", "usage": "Section heading."},
                    {"name": "h3", "fontSize": "20px", "lineHeight": "28px", "fontWeight": 600, "sample": "Retention", "usage": "Subsection heading, card title."},
                ]},
                {"name": "Text", "family": "sans", "styles": [
                    {"name": "lead", "fontSize": "19px", "lineHeight": "30px", "fontWeight": 400, "sample": "Grafana reads Parkana through its built-in Loki datasource.", "usage": "The first paragraph of a page or the hero tagline."},
                    {"name": "body", "fontSize": "16px", "lineHeight": "26px", "fontWeight": 400, "sample": "Logs are stored as Parquet files on local disk or any S3-compatible store.", "usage": "Running text."},
                    {"name": "body-sm", "fontSize": "14px", "lineHeight": "22px", "fontWeight": 400, "sample": "Flushed every 30 seconds or at 64 MiB.", "usage": "Captions, table cells, feature card copy."},
                    {"name": "label", "fontSize": "14px", "lineHeight": "20px", "fontWeight": 500, "sample": "Run query", "usage": "Buttons, tabs, nav items, form labels."},
                ]},
                {"name": "Mono", "family": "mono", "styles": [
                    {"name": "code", "fontSize": "14px", "lineHeight": "22px", "fontWeight": 450, "sample": "{app=\"api\"} |= \"timeout\"", "usage": "Code blocks, LogQL, log lines."},
                    {"name": "eyebrow", "fontSize": "12px", "lineHeight": "16px", "fontWeight": 500, "letterSpacing": "0.08em", "sample": "INGESTER", "usage": "Kickers above headings, role names, table headers. Uppercase."},
                    {"name": "meta", "fontSize": "12px", "lineHeight": "18px", "fontWeight": 450, "sample": "2026-12-03T14:02:11.418Z", "usage": "Timestamps, versions, byte counts, badges."},
                ]},
            ],
        },
        "spacing": {"note": "A 4 px base. The mark's gap is half its stroke; UI gaps follow the same 4 px pitch.", "tokens": [
            {"name": "space-1", "value": "4px", "usage": "Icon to label inside a badge."},
            {"name": "space-2", "value": "8px", "usage": "Icon to label in a button; gap between badges."},
            {"name": "space-3", "value": "12px", "usage": "Button side padding (small); log line columns."},
            {"name": "space-4", "value": "16px", "usage": "Button side padding; card gap; code block padding."},
            {"name": "space-6", "value": "24px", "usage": "Card padding; gap between paragraphs and blocks."},
            {"name": "space-8", "value": "32px", "usage": "Gap between sections inside a page."},
            {"name": "space-12", "value": "48px", "usage": "Gap above an h2."},
            {"name": "space-16", "value": "64px", "usage": "Hero padding; banner margins at 1280 px."},
        ]},
        "radius": {"note": "Tight corners, like the mark (its corners are 0.85 of its stroke).", "tokens": [
            {"name": "radius-sm", "value": "4px", "usage": "Badges, inline code, checkboxes."},
            {"name": "radius-md", "value": "8px", "usage": "Buttons, inputs, the query bar, code blocks."},
            {"name": "radius-lg", "value": "12px", "usage": "Cards, menus, dialogs."},
            {"name": "radius-tile", "value": "22%", "usage": "App tile and avatar of the mark (56 on 240)."},
            {"name": "radius-full", "value": "9999px", "usage": "The log-line bars and pills only."},
        ]},
        "shadow": {"note": "Borders, not shadows. One shadow for things that float above the page.", "tokens": [
            {"name": "shadow-pop", "value": {"dark": "0 8px 24px rgba(0, 0, 0, 0.45)", "light": "0 8px 24px rgba(21, 19, 28, 0.12)"}, "usage": "Menus, popovers, the command palette."},
        ]},
        "stroke": {"tokens": [
            {"name": "stroke-icon", "value": "2px", "usage": "Every icon at 24 px (1.5px at 16 px is not allowed; use the 24 px icon scaled to 16 only for decoration)."},
            {"name": "stroke-focus", "value": "2px", "usage": "Focus ring width, offset 2px, colour `focus`."},
            {"name": "stroke-line", "value": "1px", "usage": "Hairlines in `line`, control borders in `line-strong`."},
        ]},
        "motion": None,
    }


# ---------------------------------------------------------------- fonts
def fonts():
    (OUT / "fonts").mkdir(parents=True, exist_ok=True)
    for src, dst, lic in (("outfit/Outfit[wght].ttf", "Outfit.woff2", "outfit/OFL.txt"),
                          ("redhatmono/RedHatMono[wght].ttf", "RedHatMono.woff2", "redhatmono/OFL.txt")):
        out = OUT / "fonts" / dst
        if not out.exists() or out.stat().st_mtime < (LOGO / "fonts" / src).stat().st_mtime:
            f = TTFont(LOGO / "fonts" / src); f.flavor = "woff2"; f.save(out)
        shutil.copy(LOGO / "fonts" / lic, OUT / "fonts" / (dst.split(".")[0] + "-OFL.txt"))


# ---------------------------------------------------------------- assets
def mark_svg(color, box=212, size=256):
    return f'<svg xmlns="http://www.w3.org/2000/svg" width="{size}" height="{size}" viewBox="0 0 {size} {size}">{SQB.fitted(HEAVY, color, box, size)}</svg>\n'

def assets():
    lg = OUT / "assets" / "Logos"; lg.mkdir(parents=True, exist_ok=True)
    for n in ("parkana-lockup-light.svg", "parkana-lockup-dark.svg", "parkana-wordmark-light.svg", "parkana-wordmark-dark.svg",
              "parkana-tile-dark.svg", "parkana-tile-light.svg", "parkana-tile-brand.svg", "favicon.svg"):
        shutil.copy(LOGO / "final" / n, lg / n)
    (lg / "parkana-mark-ink.svg").write_text(mark_svg(P["ink"]))
    (lg / "parkana-mark-lime.svg").write_text(mark_svg(P["lime"]))
    shutil.copy(LOGO / "final" / "png" / "parkana-tile-brand-512.png", lg / "parkana-tile-brand-512.png")
    write("assets/Logos/README.md", LOGOS_README)

    ic = OUT / "assets" / "Icons"; ic.mkdir(parents=True, exist_ok=True)
    for n in icons.ICONS:
        (ic / f"{n}.svg").write_text(icons.svg(n, P["ink"]))
    data = {n: icons.svg(n, "currentColor").strip() for n in icons.ICONS}
    write("assets/Icons/icons.json", json.dumps(data, indent=1) + "\n")
    write("assets/Icons/README.md", ICONS_README)

    bn = OUT / "assets" / "Banners"; bn.mkdir(parents=True, exist_ok=True)
    social = ("ledger", "slab", "light", "paper")   # shipped as PNG only
    for n, fn in banners.BANNERS.items():
        if n not in social:
            (bn / f"{n}.svg").write_text(fn())
    with tempfile.TemporaryDirectory() as td:
        for n in social:
            src = pathlib.Path(td) / f"{n}.svg"; src.write_text(banners.BANNERS[n]())
            subprocess.run(["rsvg-convert", "-o", str(bn / f"social-{n}.png"), str(src)], check=True)
    write("assets/Banners/README.md", BANNERS_README)


# ---------------------------------------------------------------- components
CSS = r"""/* Parkana components. Every value is a token from tokens.json (tokens.css); nothing here repeats one. */
.pk { font-family: var(--font-sans); color: var(--text); background: var(--bg); -webkit-font-smoothing: antialiased; }
.pk *, .pk *::before, .pk *::after { box-sizing: border-box; }
.pk :focus-visible { outline: var(--stroke-focus) solid var(--focus); outline-offset: 2px; }
.pk-ico { width: 20px; height: 20px; flex: none; }
.pk-ico svg { width: 100%; height: 100%; display: block; }

/* Button */
.pk-btn { display: inline-flex; align-items: center; gap: var(--space-2); height: 40px; padding: 0 var(--space-4);
  border-radius: var(--radius-md); border: var(--stroke-line) solid transparent; font: 500 14px/20px var(--font-sans);
  cursor: pointer; text-decoration: none; white-space: nowrap; }
.pk-btn--primary { background: var(--action); color: var(--on-action); }
.pk-btn--primary:hover { filter: brightness(1.08); }
.pk-btn--outline { background: transparent; color: var(--text); border-color: var(--line-strong); }
.pk-btn--outline:hover { background: var(--bg-raised); }
.pk-btn--ghost { background: transparent; color: var(--accent); padding: 0 var(--space-3); }
.pk-btn--ghost:hover { background: var(--bg-raised); }
.pk-btn--sm { height: 32px; padding: 0 var(--space-3); }
.pk-btn[disabled] { opacity: .45; cursor: not-allowed; filter: none; }

/* Badge (log levels and states) */
.pk-badge { display: inline-flex; align-items: center; gap: var(--space-1); height: 22px; padding: 0 6px;
  border-radius: var(--radius-sm); border: var(--stroke-line) solid currentColor;
  font: 500 12px/18px var(--font-mono); letter-spacing: .04em; text-transform: uppercase; background: var(--bg); }
.pk-badge .pk-ico { width: 14px; height: 14px; }
.pk-badge--debug { color: var(--debug); } .pk-badge--info { color: var(--info); }
.pk-badge--warn { color: var(--warning); } .pk-badge--error { color: var(--danger); }
.pk-badge--ok { color: var(--success); } .pk-badge--neutral { color: var(--text-muted); }

/* Log line */
.pk-logs { background: var(--bg-sunken); border: var(--stroke-line) solid var(--line); border-radius: var(--radius-lg);
  overflow: hidden; font: 450 13px/20px var(--font-mono); }
.pk-log { display: grid; grid-template-columns: 4px 190px 60px 1fr; gap: var(--space-3); align-items: start;
  padding: 6px var(--space-4) 6px 0; border-bottom: var(--stroke-line) solid var(--line); }
.pk-log:last-child { border-bottom: 0; }
.pk-log:hover { background: var(--bg-raised); }
.pk-log__bar { align-self: stretch; border-radius: 0 2px 2px 0; background: currentColor; }
.pk-log__ts { color: var(--text-muted); }
.pk-log__lvl { font-weight: 600; text-transform: uppercase; }
.pk-log__msg { color: var(--text); word-break: break-word; }
.pk-log__msg mark { background: var(--brand); color: var(--on-brand); border-radius: 2px; padding: 0 2px; }
.pk-log__labels { display: block; color: var(--text-muted); margin-top: 2px; }
.pk-log--debug { color: var(--debug); } .pk-log--info { color: var(--info); }
.pk-log--warn { color: var(--warning); } .pk-log--error { color: var(--danger); }

/* Code block */
.pk-code { background: var(--bg-raised); border: var(--stroke-line) solid var(--line); border-radius: var(--radius-md); overflow: hidden; }
.pk-code__head { display: flex; align-items: center; justify-content: space-between; padding: 6px 6px 6px var(--space-4);
  border-bottom: var(--stroke-line) solid var(--line); font: 500 12px/16px var(--font-mono); letter-spacing: .08em;
  text-transform: uppercase; color: var(--text-muted); }
.pk-code pre { margin: 0; padding: var(--space-4); font: 450 14px/22px var(--font-mono); color: var(--text); overflow-x: auto; }
.pk-code .k { color: var(--accent); } .pk-code .s { color: var(--info); } .pk-code .c { color: var(--text-muted); }
.pk-code .n { color: var(--warning); }
.pk-icode { font: 450 .9em var(--font-mono); background: var(--bg-sunken); border-radius: var(--radius-sm); padding: 1px 5px; }

/* Callout */
.pk-callout { display: grid; grid-template-columns: 20px 1fr; gap: var(--space-3); padding: var(--space-4);
  border-radius: var(--radius-md); border: var(--stroke-line) solid currentColor; background: var(--bg-raised); }
.pk-callout__title { font: 600 14px/20px var(--font-sans); }
.pk-callout__body { font: 400 14px/22px var(--font-sans); color: var(--text); margin-top: 2px; }
.pk-callout--info { color: var(--info); } .pk-callout--warn { color: var(--warning); }
.pk-callout--danger { color: var(--danger); } .pk-callout--tip { color: var(--accent); }

/* Feature card */
.pk-card { background: var(--bg-raised); border: var(--stroke-line) solid var(--line); border-radius: var(--radius-lg); padding: var(--space-6); }
.pk-card__icon { width: 40px; height: 40px; border-radius: var(--radius-md); display: grid; place-items: center;
  background: var(--bg-sunken); color: var(--mark); margin-bottom: var(--space-4); }
.pk-card__icon .pk-ico { width: 24px; height: 24px; }
.pk-card__title { font: 600 20px/28px var(--font-sans); margin: 0 0 var(--space-2); letter-spacing: -.005em; }
.pk-card__body { font: 400 14px/22px var(--font-sans); color: var(--text-muted); margin: 0; }
a.pk-card:hover { border-color: var(--line-strong); }

/* Query bar */
.pk-query { display: flex; align-items: center; gap: var(--space-2); height: 48px; padding: 0 6px 0 var(--space-3);
  background: var(--bg-raised); border: var(--stroke-line) solid var(--line-strong); border-radius: var(--radius-md); }
.pk-query:focus-within { outline: var(--stroke-focus) solid var(--focus); outline-offset: 2px; }
.pk-query .pk-ico { color: var(--text-muted); }
.pk-query input { flex: 1; min-width: 0; border: 0; background: transparent; color: var(--text); font: 450 14px/22px var(--font-mono); outline: none; }
.pk-query input::placeholder { color: var(--text-muted); }
.pk-query__range { font: 450 12px/18px var(--font-mono); color: var(--text-muted); padding: 0 var(--space-2); white-space: nowrap; }

/* Log-line pattern (the brand's ornament) */
.pk-lines { display: grid; gap: calc(var(--pk-bar, 12px) / 2); }
.pk-lines > i { display: block; height: var(--pk-bar, 12px); border-radius: var(--radius-full); background: var(--line); }
.pk-lines > i.lead { background: var(--mark); }

/* Eyebrow and nav */
.pk-eyebrow { font: 500 12px/16px var(--font-mono); letter-spacing: .08em; text-transform: uppercase; color: var(--text-muted); }
.pk-nav { display: flex; align-items: center; gap: var(--space-6); height: 56px; padding: 0 var(--space-6);
  border-bottom: var(--stroke-line) solid var(--line); background: var(--bg); }
.pk-nav__brand { display: flex; align-items: center; gap: 10px; font: 500 19px/1 var(--font-sans); letter-spacing: -.01em; color: var(--text); text-decoration: none; }
.pk-nav__brand svg { width: 22px; height: 22px; }
.pk-nav__link { font: 500 14px/20px var(--font-sans); color: var(--text-muted); text-decoration: none; }
.pk-nav__link[aria-current] { color: var(--text); box-shadow: inset 0 -2px 0 var(--mark); padding-bottom: 17px; margin-bottom: -18px; }
.pk-nav__link:hover { color: var(--text); }
.pk-nav__spacer { flex: 1; }
"""

def ico(name, size=None):
    s = icons.svg(name, "currentColor").strip()
    return f'<span class="pk-ico" aria-hidden="true"{f" style=\"width:{size}px;height:{size}px\"" if size else ""}>{s}</span>'

def mark_inline(cls="", box=212, var="--mark"):
    body = SQB.fitted(HEAVY, f"var({var})", box, 256).replace('stroke="var(' + var + ')"', f'style="stroke:var({var})"')
    return f'<svg class="{cls}" viewBox="0 0 256 256" aria-hidden="true">{body}</svg>'

def preview(group, height, body, subtitle="", extra_css=""):
    sub = f' subtitle="{subtitle}"' if subtitle else ""
    return (f'<!-- @dsCard group="{group}" height={height}{sub} -->\n<!DOCTYPE html>\n<html><head><meta charset="utf-8">'
            f'<style>html,body{{margin:0;background:var(--bg)}} .wrap{{padding:24px;display:flex;flex-wrap:wrap;gap:16px;align-items:center}}{extra_css}</style>'
            f'</head><body class="pk">{body}</body></html>\n')

def lines_html(n=7, lead=3, bar=12):
    L = [92, 64, 78, 40, 86, 55, 70, 30, 90]
    out = []
    for i in range(n):
        if i == lead: out.append(f'<i class="lead" style="width:{bar*1.5:.0f}px"></i>')
        else: out.append(f'<i style="width:{L[i % len(L)]}%"></i>')
    return f'<div class="pk-lines" style="--pk-bar:{bar}px">{"".join(out)}</div>'

COMPONENTS = {}

def comp(name, group, height, readme, body, subtitle="", css=""):
    COMPONENTS[name] = (readme, preview(group, height, body, subtitle, css))

def components():
    comp("Logo", "Brand", 300, LOGO_README, f'''
<div class="wrap" style="gap:40px">
  <div style="display:flex;align-items:center;gap:14px">{mark_inline(box=256).replace('class=""', 'style="width:56px;height:56px"')}
    <span style="font:500 52px/1 var(--font-sans);letter-spacing:-.01em">parkana</span></div>
  <div style="display:flex;gap:16px;align-items:center">
    <div style="width:96px;height:96px;border-radius:var(--radius-tile);background:var(--brand);display:grid;place-items:center">{mark_inline(box=256, var="--on-brand").replace('class=""', 'style="width:60px;height:60px"')}</div>
    <div style="width:96px;height:96px;border-radius:var(--radius-tile);background:var(--bg-raised);border:1px solid var(--line);display:grid;place-items:center">{mark_inline(box=256).replace('class=""', 'style="width:60px;height:60px"')}</div>
    <div style="display:flex;gap:12px;align-items:end">{"".join(mark_inline(box=256).replace('class=""', f'style="width:{s}px;height:{s}px"') for s in (48, 32, 24, 16))}</div>
  </div>
</div>''', "Mark, wordmark lockup, tiles and small sizes")

    grid = "".join(f'<div class="cell">{ico(n, 24)}<span>{n}</span></div>' for n in icons.ICONS)
    comp("Icons", "Brand", 560, ICONS_COMP_README, f'<div class="grid">{grid}</div>', f"{len(icons.ICONS)} icons, 24 px grid, 2 px stroke",
         ".grid{display:grid;grid-template-columns:repeat(auto-fill,minmax(104px,1fr));gap:4px;padding:20px}"
         ".cell{display:flex;flex-direction:column;align-items:center;gap:8px;padding:14px 4px 10px;border-radius:var(--radius-md);color:var(--text)}"
         ".cell:hover{background:var(--bg-raised)} .cell span{font:450 11px/14px var(--font-mono);color:var(--text-muted)}")

    comp("Pattern", "Brand", 230, PATTERN_README, f'''
<div class="wrap" style="gap:48px;align-items:stretch">
  <div style="width:420px;display:grid;gap:6px;--pk-bar:12px" class="pk-lines">
    <i style="width:90%"></i><i style="width:62%"></i>
    <div style="display:flex;gap:12px;align-items:center;height:60px">{mark_inline(box=256).replace('class=""', 'style="width:62px;height:62px;margin:-2px 0 0 -6px"')}<i style="flex:1;height:12px;border-radius:9999px;background:var(--line)"></i></div>
    <i style="width:80%"></i><i style="width:46%"></i>
  </div>
</div>''', "Log lines: rounded bars, half-stroke gaps, the mark as one of them")

    comp("Button", "Actions", 150, BUTTON_README, f'''
<div class="wrap">
  <button class="pk-btn pk-btn--primary">{ico("terminal")}Get started</button>
  <button class="pk-btn pk-btn--outline">{ico("query")}Run query</button>
  <button class="pk-btn pk-btn--ghost">Read the docs{ico("arrow-right")}</button>
  <button class="pk-btn pk-btn--outline pk-btn--sm">{ico("copy")}Copy</button>
  <button class="pk-btn pk-btn--primary" disabled>Flushing</button>
</div>''', "Primary, outline, ghost; 40 and 32 px")

    comp("Badge", "Status", 110, BADGE_README, f'''
<div class="wrap" style="gap:8px">
  <span class="pk-badge pk-badge--debug">debug</span>
  <span class="pk-badge pk-badge--info">{ico("info")}info</span>
  <span class="pk-badge pk-badge--warn">{ico("warning")}warn</span>
  <span class="pk-badge pk-badge--error">{ico("error")}error</span>
  <span class="pk-badge pk-badge--ok">{ico("check")}ready</span>
  <span class="pk-badge pk-badge--neutral">v1.2.0</span>
</div>''', "Log levels and states, always with a word")

    comp("LogLine", "Data", 260, LOGLINE_README, '''
<div style="padding:20px"><div class="pk-logs">
  <div class="pk-log pk-log--info"><span class="pk-log__bar"></span><span class="pk-log__ts">2026-12-03 14:02:11.418</span><span class="pk-log__lvl">info</span><span class="pk-log__msg">flushed 18,204 entries to 3 files in 412ms<span class="pk-log__labels">app=ingester tenant=default stream=api</span></span></div>
  <div class="pk-log pk-log--warn"><span class="pk-log__bar"></span><span class="pk-log__ts">2026-12-03 14:02:12.006</span><span class="pk-log__lvl">warn</span><span class="pk-log__msg">upstream <mark>timeout</mark> after 5s, retrying (2/5)</span></div>
  <div class="pk-log pk-log--error"><span class="pk-log__bar"></span><span class="pk-log__ts">2026-12-03 14:02:17.551</span><span class="pk-log__lvl">error</span><span class="pk-log__msg">upload a1f3…parquet: 503 Slow Down</span></div>
  <div class="pk-log pk-log--debug"><span class="pk-log__bar"></span><span class="pk-log__ts">2026-12-03 14:02:17.552</span><span class="pk-log__lvl">debug</span><span class="pk-log__msg">wal segment 000184 synced (fsync 3.1ms)</span></div>
</div></div>''', "One row per entry: time, level, line, labels")

    comp("CodeBlock", "Data", 230, CODE_README, f'''
<div style="padding:20px;display:grid;gap:12px">
  <div class="pk-code"><div class="pk-code__head"><span>LogQL</span><button class="pk-btn pk-btn--ghost pk-btn--sm">{ico("copy")}Copy</button></div>
  <pre><span class="k">sum by</span> (app) (<span class="k">count_over_time</span>({{env=<span class="s">"prod"</span>}} |= <span class="s">"timeout"</span> [<span class="n">5m</span>]))  <span class="c"># per app</span></pre></div>
  <p style="margin:0;font:400 14px/22px var(--font-sans)">Set the bucket with <code class="pk-icode">-storage.s3.bucket</code> or <code class="pk-icode">PARKANA_STORAGE_S3_BUCKET</code>.</p>
</div>''', "Block with header and copy; inline code")

    comp("Callout", "Status", 300, CALLOUT_README, f'''
<div style="padding:20px;display:grid;gap:12px">
  <div class="pk-callout pk-callout--info">{ico("info")}<div><div class="pk-callout__title">Unreleased</div><div class="pk-callout__body">OTLP ingest is listed under Unreleased in the changelog.</div></div></div>
  <div class="pk-callout pk-callout--warn">{ico("warning")}<div><div class="pk-callout__title">Fsync off</div><div class="pk-callout__body">With <code class="pk-icode">-wal.sync=none</code> a machine crash loses the last batch.</div></div></div>
  <div class="pk-callout pk-callout--danger">{ico("error")}<div><div class="pk-callout__title">Retention deletes objects</div><div class="pk-callout__body">The compactor removes files older than the retention period from the bucket.</div></div></div>
</div>''', "Info, warning, danger; icon and title always")

    comp("FeatureCard", "Layout", 250, CARD_README, f'''
<div style="padding:20px;display:grid;grid-template-columns:repeat(3,1fr);gap:16px">
  <div class="pk-card"><div class="pk-card__icon">{ico("file")}</div><h3 class="pk-card__title">Parquet on object storage</h3><p class="pk-card__body">Local disk or any S3-compatible store. Files you can read with any Parquet tool.</p></div>
  <div class="pk-card"><div class="pk-card__icon">{ico("query")}</div><h3 class="pk-card__title">LogQL and SQL</h3><p class="pk-card__body">LogQL through the Loki API, plain SQL through the Grafana plugin, one DuckDB executor.</p></div>
  <div class="pk-card"><div class="pk-card__icon">{ico("dashboard")}</div><h3 class="pk-card__title">Grafana unchanged</h3><p class="pk-card__body">Explore, dashboards, live tail and alerts through the built-in Loki datasource.</p></div>
</div>''', "Icon, title, two lines of copy")

    comp("QueryBar", "Inputs", 120, QUERY_README, f'''
<div style="padding:20px;display:grid;gap:12px">
  <label class="pk-query">{ico("search")}<input value='{{app="api"}} |= "timeout"' aria-label="LogQL query"><span class="pk-query__range">last 1h</span><button class="pk-btn pk-btn--primary pk-btn--sm">Run</button></label>
</div>''', "LogQL input with range and run")

    comp("NavBar", "Layout", 110, NAV_README, f'''
<nav class="pk-nav"><a class="pk-nav__brand" href="#">{mark_inline()}parkana</a>
<a class="pk-nav__link" aria-current="page" href="#">Docs</a><a class="pk-nav__link" href="#">HTTP API</a><a class="pk-nav__link" href="#">Changelog</a>
<span class="pk-nav__spacer"></span><span class="pk-badge pk-badge--neutral">v1.2.0</span><a class="pk-btn pk-btn--outline pk-btn--sm" href="#">{ico("code")}GitHub</a></nav>''', "Site header: lockup, links, version")

    for name, (readme, html) in COMPONENTS.items():
        write(f"components/{name}/README.md", readme)
        write(f"components/{name}/preview.html", html)
    write("components/bundle.css", CSS)


# ---------------------------------------------------------------- cover
def cover():
    # Blocks: brand (lime) and night as big fields, moss and paper strips; pattern: log lines in `line`,
    # the lead line replaced by the mark in `mark`; all from x = 480.
    bar = 24; pitch = 36; x0 = 520; rows = 8; y0 = 6
    L = [380, 260, None, None, None, None, None, 300]   # rows 2 to 6: the mark (banners.MROWS)
    bars = []
    for i, l in enumerate(L):
        y = y0 + i * pitch
        if l is None: continue
        bars.append(f'<rect class="ln" x="{x0}" y="{y}" width="{l}" height="{bar}" rx="12"/>')
    _, _, ratio, rc, cap, tail = HEAVY
    m, mw = banners.row_mark(x0, y0 + 2 * pitch, bar, "x")
    m = m.replace('stroke="x"', 'class="mk"')
    svg = f'''<svg viewBox="0 0 960 300" width="960" height="300" aria-hidden="true">
<!-- blocks: brand 220x236 at the right edge, bg-raised 260x300 behind the lines, moss 220x64 under brand; tokens brand, bg-raised, palette-moss, on-brand
     arrangement: one tall slab bleeding off the right edge with a strip under it, the lines field to its left, all right of x = 480
     pattern: log lines (the row "a literal motif"): Parkana's pattern is rows of rounded log bars with the mark as one row, because the product stores lines
     scales: bar 24 = space-6, gap 12 = space-3, bar radius = radius-full (12, half the short side), slab corners square -->
<rect class="raised" x="480" y="0" width="260" height="300"/>
<rect class="brand" x="740" y="0" width="220" height="236"/>
<rect class="moss" x="740" y="236" width="220" height="64"/>
{''.join(bars)}
{m}
</svg>'''
    css = (".ground{position:relative;width:960px;height:300px;background:var(--bg);overflow:hidden}"
           ".ground svg{position:absolute;inset:0}"
           ".raised{fill:var(--bg-raised)} .brand{fill:var(--brand)} .moss{fill:var(--palette-moss)} .ln{fill:var(--line)}"
           ".mk{stroke:var(--mark)}"
           ".name{position:absolute;left:48px;bottom:68px;font:500 112px/.92 var(--font-sans);letter-spacing:-.02em;color:var(--text);margin:0}"
           ".tag{position:absolute;left:52px;bottom:40px;font:450 13px/18px var(--font-mono);color:var(--text-muted);margin:0;max-width:420px}")
    html = (f'<!-- @dsCard height=300 -->\n<!DOCTYPE html>\n<html><head><meta charset="utf-8"><style>html,body{{margin:0}}{css}</style></head>'
            f'<body><div class="ground">{svg}<h1 class="name">Parkana</h1><p class="tag">Logs in Parquet, read through the Loki API.</p></div></body></html>\n')
    write("components/Cover/preview.html", html)


# ---------------------------------------------------------------- text
from system_text import *  # noqa: E402,F401,F403  (README and guideline prose)


def main():
    # Rebuild everything but the index (design-system.json), which holds the asset store's ids and is
    # written by hand after an upload; keep the font files when their source has not changed.
    for f in OUT.rglob("*"):
        if f.is_file() and f.name != "design-system.json" and f.suffix != ".woff2":
            f.unlink()
    t = tokens(); t.pop("motion")
    write("tokens.json", json.dumps(t, indent=1, ensure_ascii=False) + "\n")
    fonts(); assets(); components(); cover()
    write("README.md", README)
    print("built", OUT)

if __name__ == "__main__":
    main()
