# Parkana logo

The mark is one line: it drops as the stem of a p, turns, runs right, folds back and stops short inside
its own bowl, like a log line still being written. It is the heavy square variant (`square_build.SQ["heavy"]`):
gap 0.5 of the stroke, corners 0.85 of the stroke, round caps, stem 0.4 of a pitch below the bowl.
Below 32 px a pixel-snapped master on a 32 grid (stroke 4, gap 2) is used.

Type: Outfit 500 (the wordmark, outlined) and Red Hat Mono, both OFL, in `fonts/`.
Colours: `src/palette.py` (ink, night, paper, chalk, lime, moss, slate, fog) with computed contrasts.

```sh
python3 src/build.py          # every file in final/ (needs fontTools, rsvg-convert)
python3 src/build.py --site   # also the copies in docs/public, docs/public/brand and the Grafana plugin
```

How it was chosen: five directions (a pinwheel of planks, a log end with boards, a sawn p, this folded
line, a query window) were drawn and scored on contact sheets at 256, 64, 32 and 16 px. The folded line won.
It read as an F until the bowl returned to the stem, a squared fold read as a Greek key, and a long stem
read as a flag on a pole. A bold P on a rounded square reads as a parking sign, which matters for a name
that starts with "park". The design system built from the mark is in `../system`.
