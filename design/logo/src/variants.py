"""Direction D variations that stop the mark reading as an F: give the bowl a round right side and
bring it back to the stem at the bottom, the two cues a p has and an F lacks. One line, round caps,
every gap g by construction (p = w + g; small turns have radius p/2)."""

def _box(d_fn, w, g, size=256, box=212):
    """Fit: compute the path at w, measure its extents, then scale/translate to box."""
    return d_fn(w, g)

def inward(w, g, run=1.6, end=0.55, tail=1.0, big=True):
    """Stem, top pass, a round right side down to the bottom pass, back left toward the stem,
    a small turn up, and a middle pass that stops partway: the bowl closes like a p and the fold
    (the line still being written) sits inside it. Returns (d, xmin, ymin, xmax, ymax) centerline."""
    p = w + g; r = p / 2
    xs, y0 = 0.0, 0.0
    xl = xs + 1.5 * p                 # left turn center: one gap g clear of the stem
    xr = xl + run * p                 # where the round right side starts
    yb = y0 + 2 * p                   # bottom pass
    foot = yb + p + tail * p
    d = (f"M{xs:g} {foot:g} V{y0 + r:g} A{r:g} {r:g} 0 0 1 {xs + r:g} {y0:g} H{xr:g} "
         f"A{p:g} {p:g} 0 0 1 {xr:g} {yb:g} H{xl:g} A{r:g} {r:g} 0 0 1 {xl:g} {y0 + p:g} "
         f"H{xl + end * run * p:g}")
    return d, xs, y0, xr + p, foot

def hook(w, g, run=1.4, tail=1.0, R=None):
    """Two passes only: stem, top pass, a half-circle right side, bottom pass back toward the stem,
    stopping one gap short of it. The open gap is the line still being written."""
    p = w + g; r = p / 2; R = R or p
    xs, y0 = 0.0, 0.0; xr = xs + 1.5 * p + run * p; yb = y0 + 2 * R
    stop = xs + w / 2 + g + w / 2     # cap end one gap from the stem
    foot = yb + tail * p + p
    d = (f"M{xs:g} {foot:g} V{y0 + r:g} A{r:g} {r:g} 0 0 1 {xs + r:g} {y0:g} H{xr:g} "
         f"A{R:g} {R:g} 0 0 1 {xr:g} {yb:g} H{stop:g}")
    return d, xs, y0, xr + R, foot

def fold4(w, g, run=1.6, tail=1.0):
    """Four passes, the last returning to the stem (one gap short): the bowl closes at the bottom."""
    p = w + g; r = p / 2
    xs, y0 = 0.0, 0.0; xl = xs + 1.5 * p; xr = xl + run * p
    stop = xs + w + g
    foot = y0 + 3 * p + p + tail * p
    d = f"M{xs:g} {foot:g} V{y0 + r:g} A{r:g} {r:g} 0 0 1 {xs + r:g} {y0:g} H{xr:g}"
    y = y0
    for k in range(1, 4):
        if k % 2: d += f" A{r:g} {r:g} 0 0 1 {xr:g} {y + p:g} H{(stop if k == 3 else xl):g}"
        else: d += f" A{r:g} {r:g} 0 0 0 {xl:g} {y + p:g} H{xr:g}"
        y += p
    return d, xs, y0, xr + r, foot

def rising(w, g, run=1.6, end=0.5, tail=1.0):
    """The stem joins the bowl at the bottom; the fold climbs, the newest line on top, stopping short."""
    p = w + g; r = p / 2
    xs = 0.0; yb = 2 * p; foot = yb + p + tail * p
    xl = xs + 1.5 * p; xr = xl + run * p
    d = (f"M{xs:g} {foot - 0:g} V{yb - r:g}".replace(f"V{yb - r:g}", f"V{yb - r:g}"))
    # stem rises to the bottom row and turns right into it
    d = (f"M{xs:g} {foot:g} V{yb + r:g} A{r:g} {r:g} 0 0 1 {xs + r:g} {yb:g} H{xr:g} "
         f"A{r:g} {r:g} 0 0 0 {xr:g} {yb - p:g} H{xl:g} A{r:g} {r:g} 0 0 1 {xl:g} {yb - 2 * p:g} "
         f"H{xl + end * run * p:g}")
    # NOTE: stem joins at the bottom row: the stem's top corner is the bowl's bottom-left
    return d, xs, 0.0, xr + r, foot

def fit(fn, ratio=0.7, box=212, size=256, **kw):
    """Scale so the stroked outer box fits box x box, centered. Returns an SVG string."""
    d, x0, y0, x1, y1 = fn(1.0, ratio, **kw)
    W, H = (x1 - x0) + 1.0, (y1 - y0) + 1.0          # + stroke (w = 1)
    k = box / max(W, H)
    tx = size / 2 - (x0 + x1) / 2 * k; ty = size / 2 - (y0 + y1) / 2 * k
    return (f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {size} {size}">'
            f'<g transform="translate({tx:.2f} {ty:.2f}) scale({k:.4f})"><path d="{d}" fill="none" '
            f'stroke="#000" stroke-width="1" stroke-linecap="round" stroke-linejoin="round"/></g></svg>')

def inward_square(w, g, run=1.6, end=0.55, tail=1.0):
    """inward, in the original mark's vocabulary: the right side is two small turns (radius p/2)
    joined by a short straight, so the bowl is a rounded rectangle and every turn matches the stem's."""
    p = w + g; r = p / 2
    xs, y0 = 0.0, 0.0; xl = xs + 1.5 * p; xr = xl + run * p; yb = y0 + 2 * p
    foot = yb + p + tail * p
    d = (f"M{xs:g} {foot:g} V{y0 + r:g} A{r:g} {r:g} 0 0 1 {xs + r:g} {y0:g} H{xr:g} "
         f"A{r:g} {r:g} 0 0 1 {xr + r:g} {y0 + r:g} V{yb - r:g} A{r:g} {r:g} 0 0 1 {xr:g} {yb:g} "
         f"H{xl:g} A{r:g} {r:g} 0 0 1 {xl:g} {y0 + p:g} H{xl + end * run * p:g}")
    return d, xs, y0, xr + r, foot

def square_v(w, g, run=1.6, end=0.4, tail=1.0, rc=None, rfold=None):
    """The square variation, generalized. rc: radius of the shoulder and the two right corners
    (default p/2, the original's turn). rfold: radius of the fold's two corners on the left, where the
    bottom pass turns up into the inner pass; None keeps a half circle (radius p/2). Every gap stays g."""
    p = w + g; r = p / 2; rc = r if rc is None else rc
    xs, y0 = 0.0, 0.0; xl = xs + 1.5 * p; xr = xl + run * p; yb = y0 + 2 * p
    foot = yb + p + tail * p
    d = (f"M{xs:g} {foot:g} V{y0 + rc:g} A{rc:g} {rc:g} 0 0 1 {xs + rc:g} {y0:g} H{xr + r - rc:g} "
         f"A{rc:g} {rc:g} 0 0 1 {xr + r:g} {y0 + rc:g} V{yb - rc:g} A{rc:g} {rc:g} 0 0 1 {xr + r - rc:g} {yb:g} ")
    if rfold is None:
        d += f"H{xl:g} A{r:g} {r:g} 0 0 1 {xl:g} {y0 + p:g} "
    else:   # squared fold: the turn's outer edge sits where the half circle's did
        xo = xl - r
        d += (f"H{xo + rfold:g} A{rfold:g} {rfold:g} 0 0 1 {xo:g} {yb - rfold:g} V{y0 + p + rfold:g} "
              f"A{rfold:g} {rfold:g} 0 0 1 {xo + rfold:g} {y0 + p:g} ")
    d += f"H{xl + end * run * p:g}"
    return d, xs, y0, xr + r, foot
