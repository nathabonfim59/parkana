"""Local preview harness: compile tokens.css as the page does (format.md, "tokens.css as compiled"), wrap each
preview with it, bundle.css and the fonts, and screenshot it in both themes with headless Chrome."""
import json, pathlib, subprocess, sys, re
ROOT = pathlib.Path(__file__).resolve().parents[1]; PRJ = ROOT / "project"; out = pathlib.Path(sys.argv[1]); out.mkdir(parents=True, exist_ok=True)
t = json.loads((PRJ / "tokens.json").read_text()); themes = [x["id"] for x in t["color"]["themes"]]
def val(tok, th): v = tok["value"]; return v if isinstance(v, str) else v.get(th, v[themes[0]])
css = ":root, [data-theme=\"%s\"] {%s}\n" % (themes[0], "".join(f"--{k['name']}:{val(k, themes[0])};" for k in t["color"]["tokens"] + t["shadow"]["tokens"]))
for th in themes[1:]:
    css += "[data-theme=\"%s\"] {%s}\n" % (th, "".join(f"--{k['name']}:{val(k, th)};" for k in t["color"]["tokens"] + t["shadow"]["tokens"]))
css += ":root {%s}\n" % "".join(f"--{k['name']}:{k['value']};" for fam in ("spacing", "radius", "stroke") for k in t[fam]["tokens"])
css += ":root {%s}\n" % "".join(f"--font-{k}:{v};" for k, v in t["type"]["families"].items())
for f in t["type"]["fonts"]:
    css += f"@font-face{{font-family:'{f['family']}';src:url('{(PRJ / f['file']).as_uri()}');font-weight:{f['weight']}}}\n"
bundle = (PRJ / "components" / "bundle.css").read_text()
for prev in sorted(PRJ.glob("components/*/preview.html")):
    name = prev.parent.name; html = prev.read_text()
    m = re.search(r"height=(\d+)", html.splitlines()[0]); h = int(m.group(1)) if m else 200
    for th in themes:
        doc = html.replace("<html>", f'<html data-theme="{th}">', 1).replace("<head>", f"<head><style>{css}{bundle}</style>", 1)
        f = out / f"{name}-{th}.html"; f.write_text(doc)
        subprocess.run(["google-chrome-stable", "--headless=new", "--disable-gpu", "--hide-scrollbars", "--allow-file-access-from-files",
                        f"--window-size=960,{h}", f"--screenshot={out / f'{name}-{th}.png'}", f.as_uri()], check=True, capture_output=True)
print(out)
