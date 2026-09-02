"""Assemble docs/assets/demo.gif from the scenes capture.mjs wrote.

    python docs/assets/gif.py

Five 1280x800 scenes, resized to 960x600, three seconds each, looping.
Prints the width, frame count, duration and file size so the README can
quote measured numbers.
"""

from __future__ import annotations

import glob
import os

from PIL import Image

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "demo.gif")
HOLD_MS = 3000

frames = [
    Image.open(p).convert("RGB").resize((960, 600), Image.LANCZOS)
    for p in sorted(glob.glob(os.path.join(HERE, "scenes", "*.png")))
]
if not frames:
    raise SystemExit("no scenes under docs/assets/scenes; run capture.mjs first")
frames[0].save(OUT, save_all=True, append_images=frames[1:], duration=HOLD_MS, loop=0, optimize=True)
size = os.path.getsize(OUT)
print(f"{OUT}: {frames[0].width}px wide, {len(frames)} frames, {len(frames) * HOLD_MS / 1000:.0f} s, {size / 1024:.0f} KB")
