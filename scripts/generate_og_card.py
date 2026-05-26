#!/usr/bin/env python3
"""Generate a 1200x630 Open Graph social card PNG for wgharib.github.io.
Usage: python3 scripts/generate_og_card.py
Requires: pip install Pillow
"""
from __future__ import annotations

from pathlib import Path

try:
    from PIL import Image, ImageDraw, ImageFont, ImageFilter
except ImportError:
    raise SystemExit("Pillow is required: pip install Pillow")

ROOT_DIR = Path(__file__).resolve().parents[1]
OUTPUT = ROOT_DIR / "assets" / "image" / "og-card.png"
PHOTO = ROOT_DIR / "assets" / "image" / "WalidGharib.png"

W, H = 1200, 630

# Colour palette — matches the website
BG_DARK  = (5, 19, 32)
BG_MID   = (12, 38, 52)
BG_PANEL = (18, 55, 75)
ACCENT   = (245, 180, 95)    # gold
ACCENT2  = (54, 192, 167)    # teal
INK      = (230, 241, 244)
MUTED    = (155, 176, 186)
WHITE    = (255, 255, 255)

# ── Font helpers ──────────────────────────────────────────────────────────────
BOLD_PATHS = [
    "/System/Library/Fonts/Supplemental/Arial Bold.ttf",
    "/Library/Fonts/Arial Bold.ttf",
    "/System/Library/Fonts/HelveticaNeue.ttc",
    "/usr/share/fonts/truetype/liberation/LiberationSans-Bold.ttf",
    "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf",
]
REG_PATHS = [
    "/System/Library/Fonts/Supplemental/Arial.ttf",
    "/Library/Fonts/Arial.ttf",
    "/System/Library/Fonts/HelveticaNeue.ttc",
    "/usr/share/fonts/truetype/liberation/LiberationSans-Regular.ttf",
    "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf",
]


def try_font(paths: list[str], size: int) -> ImageFont.FreeTypeFont:
    for p in paths:
        try:
            return ImageFont.truetype(p, size)
        except Exception:
            pass
    return ImageFont.load_default()


# ── Build card ────────────────────────────────────────────────────────────────
def build_card() -> Image.Image:
    img = Image.new("RGB", (W, H), BG_DARK)
    draw = ImageDraw.Draw(img)

    # Gradient background: dark navy → mid blue
    for y in range(H):
        t = y / H
        r = int(BG_DARK[0] + (BG_MID[0] - BG_DARK[0]) * t)
        g = int(BG_DARK[1] + (BG_MID[1] - BG_DARK[1]) * t)
        b = int(BG_DARK[2] + (BG_MID[2] - BG_DARK[2]) * t)
        draw.line([(0, y), (W, y)], fill=(r, g, b))

    # Right panel (lighter background)
    panel_x = 760
    draw.rectangle([panel_x, 0, W, H], fill=BG_PANEL)

    # Diagonal separator between left text and right panel
    draw.polygon(
        [(panel_x - 60, 0), (panel_x, 0), (panel_x, H), (panel_x - 60, H)],
        fill=BG_MID,
    )

    # Top accent bar
    draw.rectangle([0, 0, W, 5], fill=ACCENT)

    # ── Left column ────────────────────────────────────────────────────────────
    left_pad = 60

    # Initials block
    f_init = try_font(BOLD_PATHS, 52)
    init_x, init_y = left_pad, 52
    box_w, box_h = 88, 72
    draw.rounded_rectangle(
        [init_x, init_y, init_x + box_w, init_y + box_h],
        radius=14,
        fill=ACCENT,
    )
    draw.text((init_x + 10, init_y + 8), "WG", font=f_init, fill=BG_DARK)

    # Name
    f_name = try_font(BOLD_PATHS, 58)
    name_y = 150
    draw.text((left_pad, name_y), "Walid Gharib", font=f_name, fill=INK)

    # Title
    f_title = try_font(REG_PATHS, 28)
    draw.text((left_pad, name_y + 72), "Clinical Data Manager & Data Scientist",
              font=f_title, fill=ACCENT)

    # Divider
    draw.rectangle([left_pad, name_y + 112, left_pad + 320, name_y + 115], fill=ACCENT2)

    # Bullet points
    f_body = try_font(REG_PATHS, 21)
    bullets = [
        "10+ years · Clinical Data Management & Bioinformatics",
        "GCP certified · GDPR · ISO-20916 · IVDR",
        "Public healthcare · private genomics · academic research",
        "Python · R · SQL · Power BI · local AI/RAG",
    ]
    by = name_y + 132
    for line in bullets:
        # Bullet dot
        draw.ellipse([left_pad, by + 7, left_pad + 9, by + 16], fill=ACCENT2)
        draw.text((left_pad + 18, by), line, font=f_body, fill=INK)
        by += 40

    # URL watermark
    f_url = try_font(REG_PATHS, 19)
    draw.text((left_pad, H - 52), "wgharib.github.io", font=f_url, fill=MUTED)

    # ── Right column: photo ────────────────────────────────────────────────────
    if PHOTO.exists():
        try:
            photo = Image.open(PHOTO).convert("RGBA")
            # Square crop centred on face (top-biased)
            pw, ph = photo.size
            crop_size = min(pw, ph)
            cx = (pw - crop_size) // 2
            cy = 0   # bias toward top where face is
            photo = photo.crop((cx, cy, cx + crop_size, cy + crop_size))

            target = 260
            photo = photo.resize((target, target), Image.LANCZOS)

            # Circular mask
            mask = Image.new("L", (target, target), 0)
            md = ImageDraw.Draw(mask)
            md.ellipse([0, 0, target - 1, target - 1], fill=255)

            # Apply a soft border
            border = Image.new("RGBA", (target + 8, target + 8), (0, 0, 0, 0))
            bd = ImageDraw.Draw(border)
            bd.ellipse([0, 0, target + 7, target + 7], fill=(*ACCENT, 200))

            # Paste
            cx_pos = panel_x + (W - panel_x - target) // 2
            cy_pos = (H - target) // 2 - 20
            border_rgb = border.convert("RGB")
            img.paste(border_rgb, (cx_pos - 4, cy_pos - 4), border.split()[3])
            photo_rgb = photo.convert("RGB")
            img.paste(photo_rgb, (cx_pos, cy_pos), mask)

            # Label below photo
            f_label = try_font(BOLD_PATHS, 18)
            label_text = "PhD · Bioinformatics · Swiss Citizen"
            label_w = draw.textlength(label_text, font=f_label) if hasattr(draw, "textlength") else target
            lx = cx_pos + (target - int(label_w)) // 2
            draw.text((lx, cy_pos + target + 14), label_text, font=f_label, fill=MUTED)
        except Exception as e:
            print(f"Photo could not be embedded: {e}")

    # ── Decorative teal circle (bottom-right) ─────────────────────────────────
    draw.ellipse([1100, H - 120, 1240, H + 20], outline=(*ACCENT2, 80), width=2)
    draw.ellipse([1060, H - 80, 1180, H + 40], outline=(*ACCENT, 60), width=1)

    return img


def main() -> None:
    OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    card = build_card()
    card.save(str(OUTPUT), "PNG", optimize=True)
    print(f"Wrote {OUTPUT}")


if __name__ == "__main__":
    main()
