"""Contact sheet for the icon library: every icon at 48, 24 and 16 px, on paper and on ink."""
import sys, subprocess, tempfile, pathlib
from PIL import Image, ImageDraw, ImageFont
sys.path.insert(0, str(pathlib.Path(__file__).parent)); import icons
out = pathlib.Path(sys.argv[1]); names = list(icons.ICONS)
cols = 6; cw, ch = 190, 96; rows = (len(names) + cols - 1) // cols
img = Image.new("RGB", (cols * cw, rows * ch * 2), "#f6f5ef"); dr = ImageDraw.Draw(img)
img.paste((21, 19, 28), (0, rows * ch, cols * cw, rows * ch * 2))
font = ImageFont.load_default(size=12)
with tempfile.TemporaryDirectory() as td:
    for half, (bg, fg) in enumerate((("#f6f5ef", "#15131c"), ("#15131c", "#c5f04a"))):
        for i, n in enumerate(names):
            x0 = (i % cols) * cw; y0 = half * rows * ch + (i // cols) * ch
            f = pathlib.Path(td) / f"{n}.svg"; f.write_text(icons.svg(n, fg))
            x = x0 + 10
            for s in (48, 24, 16):
                p = pathlib.Path(td) / f"{n}{s}.png"
                subprocess.run(["rsvg-convert", "-w", str(s), "-h", str(s), "-o", str(p), str(f)], check=True)
                im = Image.open(p).convert("RGBA"); img.paste(im, (x, y0 + 14 + (48 - s) // 2), im); x += s + 14
            dr.text((x0 + 10, y0 + 72), n, fill="#5c5968" if half == 0 else "#a8a5b4", font=font)
img.save(out); print(out)
