#!/usr/bin/env python3
"""Regenerate the LitChat PNG and multiresolution Windows icon (Pillow required)."""
from pathlib import Path
from PIL import Image, ImageDraw

ROOT = Path(__file__).resolve().parents[1] / "assets"
# A compact wordmark that survives small notification-area icon sizes.
GLYPHS = (
    ("10000", "10000", "10000", "10000", "10000", "10000", "11111"),
    ("11111", "00100", "00100", "00100", "00100", "00100", "11111"),
    ("11111", "00100", "00100", "00100", "00100", "00100", "00100"),
)


def icon(size):
    im = Image.new("RGBA", (19, 19), (15, 24, 23, 255))
    draw = ImageDraw.Draw(im)
    for i, glyph in enumerate(GLYPHS):
        color = (244, 248, 245, 255) if i < 2 else (113, 237, 170, 255)
        for y, row in enumerate(glyph):
            for x, pixel in enumerate(row):
                if pixel == "1":
                    draw.point((1 + 6 * i + x, 6 + y), fill=color)
    return im.resize((size, size), Image.Resampling.NEAREST)


def main():
    ROOT.mkdir(exist_ok=True)
    image = icon(256)
    image.save(ROOT / "litchat-256.png")
    image.save(ROOT / "litchat.ico", sizes=[(16, 16), (20, 20), (24, 24), (32, 32), (48, 48), (64, 64), (128, 128), (256, 256)])


if __name__ == "__main__":
    main()
