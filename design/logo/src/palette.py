"""Direction D palette and WCAG 2 contrast ratios (computed, not guessed)."""
PALETTE = {
    "ink": ("#15131c", "Ink. Text and mark on light; dark background."),
    "night": ("#24212e", "Raised surface on dark: cards, code blocks."),
    "paper": ("#f6f5ef", "Light background."),
    "chalk": ("#e6e4da", "Rules and borders on light."),
    "lime": ("#c5f04a", "Signal lime. The mark on dark, the brand tile, highlights. Never text on light."),
    "moss": ("#3f5f0a", "Lime's text tone for links and accents on light."),
    "slate": ("#5c5968", "Secondary text on light."),
    "fog": ("#a8a5b4", "Secondary text on dark."),
}

def _lin(c):
    c /= 255
    return c / 12.92 if c <= 0.04045 else ((c + 0.055) / 1.055) ** 2.4

def luminance(hexc):
    r, g, b = (int(hexc[i:i + 2], 16) for i in (1, 3, 5))
    return 0.2126 * _lin(r) + 0.7152 * _lin(g) + 0.0722 * _lin(b)

def contrast(a, b):
    la, lb = sorted((luminance(a), luminance(b)), reverse=True)
    return (la + 0.05) / (lb + 0.05)

PAIRS = [  # foreground, background, use
    ("ink", "paper", "body text on light"), ("slate", "paper", "secondary text on light"),
    ("moss", "paper", "links on light"), ("ink", "lime", "mark and text on the brand tile"),
    ("paper", "ink", "body text on dark"), ("fog", "ink", "secondary text on dark"),
    ("lime", "ink", "mark, links and highlights on dark"), ("lime", "night", "lime on a raised dark surface"),
    ("fog", "night", "secondary text on a raised dark surface"), ("lime", "paper", "lime on light (not for text)"),
]

def table():
    return [(f, b, use, contrast(PALETTE[f][0], PALETTE[b][0])) for f, b, use in PAIRS]

if __name__ == "__main__":
    for f, b, use, c in table():
        print(f"{f:6} on {b:6} {c:5.2f}  {'AA' if c >= 4.5 else '--'}  {use}")
