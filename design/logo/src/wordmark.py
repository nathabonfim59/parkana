"""Outline text to SVG path data with fontTools (variable fonts pinned to one instance)."""
import pathlib, functools
from fontTools.ttLib import TTFont
from fontTools.varLib import instancer
from fontTools.pens.svgPathPen import SVGPathPen
from fontTools.pens.transformPen import TransformPen
FONTS = pathlib.Path(__file__).resolve().parent.parent / "fonts"

@functools.cache
def font(path, **axes):
    f = TTFont(FONTS / path)
    return instancer.instantiateVariableFont(f, axes) if "fvar" in f and axes else f

def outline(path, text, size, x=0, y=0, tracking=0, **axes):
    """Return (path data, advance width, cap metrics) for text with baseline at (x, y), size in px.
    tracking is in em units (0.01 = 1 percent of the size)."""
    f = font(path, **axes); gs = f.getGlyphSet(); cmap = f.getBestCmap()
    upm = f["head"].unitsPerEm; s = size / upm
    pen = SVGPathPen(gs); cx = 0
    for ch in text:
        g = cmap[ord(ch)]
        gs[g].draw(TransformPen(pen, (s, 0, 0, -s, x + cx, y)))
        cx += gs[g].width * s + tracking * size
    cx -= tracking * size
    os2 = f["OS/2"]
    return pen.getCommands(), cx, dict(xh=os2.sxHeight * s, cap=os2.sCapHeight * s, desc=-os2.sTypoDescender * s)
