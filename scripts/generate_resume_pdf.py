"""
Generate a PDF CV directly (no HTML/WeasyPrint) using ReportLab.
Data source: resume_source.md. Output: resume.pdf in the project root.
Prereqs: pip install reportlab svglib
Usage: python3 scripts/generate_resume_pdf.py
"""
from __future__ import annotations

import re
import tempfile
from pathlib import Path
from typing import Dict, List, Optional

try:
  from reportlab.lib import colors
  from reportlab.lib.pagesizes import A4
  from reportlab.lib.styles import ParagraphStyle, getSampleStyleSheet
  from reportlab.lib.units import inch
  from reportlab.lib.utils import ImageReader
  from reportlab.platypus import (
    Flowable,
    Image,
    ListFlowable,
    ListItem,
    Paragraph,
    SimpleDocTemplate,
    Spacer,
    Table,
    TableStyle,
  )
  from reportlab.graphics.shapes import Drawing, Rect, Circle, Line
  from svglib.svglib import svg2rlg
except ImportError as exc:  # pragma: no cover - dependency notice
  raise SystemExit("ReportLab is required. Install with: pip install reportlab") from exc

ROOT_DIR = Path(__file__).resolve().parents[1]
SOURCE_PATH = ROOT_DIR / "resume_source.md"
OUTPUT_PATH = ROOT_DIR / "resume.pdf"
PHOTO_PATH = ROOT_DIR / "assets" / "image" / "WalidGharib.png"
SITE_LINK = "https://wgharib.github.io/"
NAME = "Walid Gharib"
TITLE = "Clinical Data Manager & Data Scientist"

# Page geometry
PAGE_W = A4[0]   # 595.28 pt
MARGIN = 32
USABLE_W = PAGE_W - 2 * MARGIN  # ~531 pt

# Palette inspired by the provided PNG
COLOR_PRIMARY = colors.HexColor("#1f2a44")
COLOR_MUTED = colors.HexColor("#6b7280")
COLOR_TEXT = colors.HexColor("#111827")
COLOR_DIVIDER = colors.HexColor("#d1d5db")
COLOR_LIGHT_FILL = colors.HexColor("#e5e7eb")

ICON_MAP = {
  "email": "@",
  "linkedin": "in",
  "twitter": "tw",
  "github": "gh",
  "site": "www",
  "citizenship": "id",
  "home": "loc",
}

# Inline lucide-style SVG bodies for skill icons. Same vocabulary as the website.
SKILL_SVG = {
  "r-lang": '<path d="M4 4h8a4 4 0 0 1 0 8H4z"/><path d="M9 12l5 8"/><path d="M4 4v16"/>',
  "python": '<path d="M9 4h5a3 3 0 0 1 3 3v4H7a3 3 0 0 0-3 3v3a3 3 0 0 0 3 3h3"/><path d="M15 20h-5a3 3 0 0 1-3-3v-4h10a3 3 0 0 0 3-3V7a3 3 0 0 0-3-3h-3"/>',
  "terminal": '<polyline points="4 7 9 12 4 17"/><line x1="12" y1="19" x2="20" y2="19"/>',
  "database": '<ellipse cx="12" cy="6" rx="8" ry="3"/><path d="M4 6v6c0 1.7 3.6 3 8 3s8-1.3 8-3V6"/><path d="M4 12v6c0 1.7 3.6 3 8 3s8-1.3 8-3v-6"/>',
  "server": '<rect x="3" y="4" width="18" height="6" rx="2"/><rect x="3" y="14" width="18" height="6" rx="2"/>',
  "cloud": '<path d="M17 18a4 4 0 0 0 .9-7.9 6 6 0 0 0-11.6 1.4A4.5 4.5 0 0 0 7 18z"/>',
  "container": '<path d="M21 8L12 3 3 8l9 5 9-5z"/><path d="M3 8v8l9 5 9-5V8"/><path d="M12 13v8"/>',
  "bar-chart": '<line x1="4" y1="20" x2="20" y2="20"/><rect x="6" y="12" width="3" height="8"/><rect x="11" y="7" width="3" height="13"/><rect x="16" y="14" width="3" height="6"/>',
  "brain-circuit": '<path d="M8 8a3 3 0 0 1 3-3 3 3 0 0 1 5 2 3 3 0 0 1 1 5 3 3 0 0 1-2 5H9a4 4 0 0 1-1-7"/><path d="M12 5v14"/><circle cx="6" cy="14" r="2"/><path d="M8 14h4"/><circle cx="18" cy="10" r="2"/><path d="M16 10h-4"/>',
  "workflow": '<rect x="3" y="5" width="6" height="6" rx="1"/><rect x="15" y="13" width="6" height="6" rx="1"/><path d="M9 8h3a4 4 0 0 1 4 4v1"/><path d="M13 16H9a4 4 0 0 1-4-4v-1"/>',
  "cpu": '<rect x="6" y="6" width="12" height="12" rx="2"/><rect x="9" y="9" width="6" height="6"/><path d="M9 1v3M15 1v3M9 20v3M15 20v3M1 9h3M1 15h3M20 9h3M20 15h3"/>',
  "presentation": '<rect x="3" y="4" width="18" height="12" rx="2"/><path d="M8 20l4-4 4 4"/><path d="M12 16v4"/>',
  "users": '<circle cx="9" cy="8" r="3.2"/><path d="M3 20c0-3.3 2.7-6 6-6s6 2.7 6 6"/><circle cx="17" cy="9" r="2.6"/><path d="M21 19c0-2.5-2-4.5-4.5-4.5"/>',
  "graduation-cap": '<path d="M2 9l10-5 10 5-10 5z"/><path d="M6 11v4c0 1.7 2.7 3 6 3s6-1.3 6-3v-4"/><path d="M22 9v5"/>',
  "flag": '<path d="M5 3v18"/><path d="M5 4h11l-2 4 2 4H5"/>',
  "shield-check": '<path d="M12 3l8 3v5c0 5-3.4 9-8 10-4.6-1-8-5-8-10V6z"/><polyline points="9 12 11.5 14.5 16 10"/>',
  "lightbulb": '<path d="M9 18h6"/><path d="M10 21h4"/><path d="M12 3a6 6 0 0 0-4 10.5c1 .9 1.5 1.9 1.5 3.5h5c0-1.6.5-2.6 1.5-3.5A6 6 0 0 0 12 3z"/>',
  "globe": '<circle cx="12" cy="12" r="9"/><path d="M3 12h18"/><path d="M12 3c2.8 3 4 6.3 4 9s-1.2 6-4 9c-2.8-3-4-6.3-4-9s1.2-6 4-9z"/>',
  "target": '<circle cx="12" cy="12" r="9"/><circle cx="12" cy="12" r="5"/>',
  "language": '<path d="M3 5h11"/><path d="M9 3v2c0 5-3 9-6 11"/><path d="M5 9c0 2.5 3 6 8 7"/><path d="M14 21l4-9 4 9"/><path d="M15.5 18h5"/>',
  "default": '<circle cx="12" cy="12" r="9"/>',
}

_SKILL_ICON_CACHE: Dict[str, Optional[Drawing]] = {}


def skill_icon_drawing(key: str, size: int = 12) -> Optional[Drawing]:
  """Render a small inline SVG icon for skills/soft skills to a ReportLab Drawing."""
  body = SKILL_SVG.get(key) or SKILL_SVG["default"]
  cache_key = f"{key}:{size}"
  if cache_key in _SKILL_ICON_CACHE:
    return _SKILL_ICON_CACHE[cache_key]
  svg = (
    f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 24 24" '
    f'width="24" height="24" fill="none" stroke="#1f2a44" stroke-width="2" '
    f'stroke-linecap="round" stroke-linejoin="round">{body}</svg>'
  )
  try:
    with tempfile.NamedTemporaryFile("w", suffix=".svg", delete=False) as tmp:
      tmp.write(svg)
      tmp_path = tmp.name
    drawing = svg2rlg(tmp_path)
    if drawing and drawing.width and drawing.height:
      scale = min(size / drawing.width, size / drawing.height)
      drawing.width *= scale
      drawing.height *= scale
      drawing.scale(scale, scale)
    _SKILL_ICON_CACHE[cache_key] = drawing
    return drawing
  except Exception:
    _SKILL_ICON_CACHE[cache_key] = None
    return None


def load_icon(name: str, size: int = 12):
  icon_path = ROOT_DIR / "assets" / "icons" / f"{name}.svg"
  if not icon_path.exists():
    return None
  try:
    drawing = svg2rlg(str(icon_path))
    if drawing.width == 0 or drawing.height == 0:
      return None
    scale = min(size / drawing.width, size / drawing.height)
    drawing.width *= scale
    drawing.height *= scale
    drawing.scale(scale, scale)
    return drawing
  except Exception:
    return None


def load_data(path: Path) -> dict:
  if not path.exists():
    raise FileNotFoundError(f"Missing resume Markdown source at {path}")
  try:
    from resume_markdown import load_resume_markdown
  except ImportError as exc:
    raise SystemExit("Missing resume_markdown.py parser. Run from the project root.") from exc
  return load_resume_markdown(path)


def pct(level: float) -> int:
  try:
    return max(0, min(100, round((float(level) / 5.0) * 100)))
  except Exception:
    return 0


def linkify(text: str) -> str:
  # Convert simple markdown links [text](url) to HTML anchors
  def repl(match: re.Match) -> str:
    label, url = match.group(1), match.group(2)
    return f"<a href='{url}' color='blue'>{label}</a>"

  text = re.sub(r"\[([^\]]+)\]\(([^\)]+)\)", repl, text)
  return text


def paragraph(text: str, style: ParagraphStyle) -> Paragraph:
  html = linkify(text).replace("\n", "<br/>")
  return Paragraph(html, style)


def build_section_title(title: str, styles) -> Paragraph:
  return paragraph(f"<b>{title.upper()}</b>", styles["Section"])


def bullet_list(items: List[str], styles) -> ListFlowable:
  return ListFlowable(
    [ListItem(paragraph(it, styles["Body"])) for it in items],
    bulletType="bullet",
    start="circle",
    bulletColor=COLOR_TEXT,
    leftIndent=12,
    bulletFontSize=9,
  )


def entry_block(entry: Dict, styles) -> List:
  parts: List = []
  title = entry.get("title", "")
  org = entry.get("org", "")
  loc = entry.get("location", "")
  span = entry.get("span", "")
  bullets = entry.get("bullets") or []
  header = f"<b>{title}</b>"
  meta = " | ".join(bit for bit in [org, loc, span] if bit)
  parts.append(paragraph(header, styles["EntryTitle"]))
  if meta:
    parts.append(paragraph(meta, styles["Muted"]))
  if bullets:
    parts.append(bullet_list(bullets, styles))
  parts.append(Spacer(1, 6))
  return parts


def render_entries(entries: List[Dict], section: str, styles) -> List:
  flow: List = []
  for entry in entries:
    if entry.get("section") != section:
      continue
    flow.extend(entry_block(entry, styles))
  if not flow:
    flow.append(paragraph("—", styles["Muted"]))
  return flow


class TimelineMarker(Flowable):
  def __init__(self, is_last: bool = False):
    super().__init__()
    self.is_last = is_last
    self.width = 14
    self.height = 14

  def wrap(self, availWidth, availHeight):
    # Allow the marker to stretch to the row height for continuous lines
    self._height = availHeight
    return self.width, availHeight

  def draw(self):
    c = self.canv
    w = self.width
    h = getattr(self, "_height", self.height)
    cx = w / 2
    radius = 3.2
    if not self.is_last:
      c.setStrokeColor(COLOR_DIVIDER)
      c.setLineWidth(0.8)
      c.line(cx, 0, cx, h)
    c.setFillColor(COLOR_PRIMARY)
    c.setStrokeColor(COLOR_PRIMARY)
    c.circle(cx, h - radius - 2, radius, stroke=1, fill=1)
    c.setStrokeColor(COLOR_DIVIDER)
    c.circle(cx, h - radius - 2, radius + 1.6, stroke=1, fill=0)


def timeline_section(entries: List[Dict], section: str, styles, col_widths=None) -> Table:
  col_widths = col_widths or [1.45 * inch, USABLE_W - 1.45 * inch]
  rows: List = []
  section_entries = [e for e in entries if e.get("section") == section]
  for entry in section_entries:
    span = entry.get("span", "")
    left = paragraph(span, styles["TimelineDate"])
    body = entry_block(entry, styles)
    rows.append([left, body])
  if not rows:
    rows.append([paragraph("—", styles["Muted"]), paragraph("", styles["Body"])])
  table = Table(rows, colWidths=col_widths, hAlign="LEFT")
  styles_table = [
    ("VALIGN", (0, 0), (-1, -1), "TOP"),
    ("RIGHTPADDING", (0, 0), (0, -1), 10),
    ("LEFTPADDING", (1, 0), (1, -1), 8),
    ("TOPPADDING", (0, 0), (-1, -1), 0),
    ("BOTTOMPADDING", (0, 0), (-1, -1), 0),
  ]
  table.setStyle(TableStyle(styles_table))
  return table


def render_skill_bar(name: str, level_pct: int, styles, icon_key: Optional[str] = None) -> Table:
  bar_width = 170
  bar_height = 7
  draw = Drawing(bar_width, bar_height)
  draw.add(Rect(0, 0, bar_width, bar_height, fillColor=COLOR_LIGHT_FILL, strokeWidth=0))
  draw.add(Rect(0, 0, bar_width * (level_pct / 100.0), bar_height, fillColor=COLOR_PRIMARY, strokeWidth=0))
  icon = skill_icon_drawing(icon_key) if icon_key else None
  row: List = []
  col_widths: List = []
  if icon is not None:
    row.append(icon)
    col_widths.append(0.22 * inch)
  row.extend([paragraph(name, styles["Body"]), draw])
  col_widths.extend([1.6 * inch, bar_width])
  tbl = Table([row], colWidths=col_widths, hAlign="LEFT")
  tbl.setStyle(TableStyle([("VALIGN", (0, 0), (-1, -1), "MIDDLE"), ("LEFTPADDING", (0, 0), (-1, -1), 0)]))
  return tbl


def render_soft_skills(soft_skills: List[Dict], styles) -> Table:
  """Full layout with evidence (used by website rendering context)."""
  if not soft_skills:
    return Table([[paragraph("—", styles["Muted"])]], colWidths=[6.5 * inch])
  rows: List = []
  pair: List = []
  for item in soft_skills:
    icon = skill_icon_drawing(item.get("icon"))
    name = item.get("name", "")
    evidence = item.get("evidence", "")
    header = paragraph(f"<b>{name}</b>", styles["Body"])
    body = paragraph(evidence, styles["Muted"])
    inner = Table(
      [[icon if icon is not None else Spacer(0, 0), header], ["", body]],
      colWidths=[0.22 * inch, 2.95 * inch],
    )
    inner.setStyle(
      TableStyle(
        [
          ("VALIGN", (0, 0), (-1, -1), "TOP"),
          ("LEFTPADDING", (0, 0), (-1, -1), 0),
          ("RIGHTPADDING", (0, 0), (-1, -1), 4),
          ("TOPPADDING", (0, 0), (-1, -1), 2),
          ("BOTTOMPADDING", (0, 0), (-1, -1), 2),
        ]
      )
    )
    pair.append(inner)
    if len(pair) == 2:
      rows.append(pair)
      pair = []
  if pair:
    pair.append(Spacer(0, 0))
    rows.append(pair)
  tbl = Table(rows, colWidths=[3.25 * inch, 3.25 * inch], hAlign="LEFT")
  tbl.setStyle(
    TableStyle(
      [
        ("VALIGN", (0, 0), (-1, -1), "TOP"),
        ("LEFTPADDING", (0, 0), (-1, -1), 0),
        ("RIGHTPADDING", (0, 0), (-1, -1), 6),
        ("BOTTOMPADDING", (0, 0), (-1, -1), 8),
      ]
    )
  )
  return tbl


def render_soft_skills_compact(soft_skills: List[Dict], styles) -> Table:
  """Compact 2-column grid: icon + name only, no evidence block (used in PDF)."""
  if not soft_skills:
    return Table([[paragraph("—", styles["Muted"])]], colWidths=[USABLE_W])
  half_w = USABLE_W / 2 - 4
  pairs: List = []
  for i in range(0, len(soft_skills), 2):
    row: List = []
    for item in soft_skills[i : i + 2]:
      icon = skill_icon_drawing(item.get("icon"))
      name = item.get("name", "")
      cell = Table(
        [[icon if icon is not None else Spacer(0.18 * inch, 0), paragraph(f"<b>{name}</b>", styles["Chip"])]],
        colWidths=[0.22 * inch, half_w - 0.22 * inch],
      )
      cell.setStyle(
        TableStyle(
          [
            ("VALIGN", (0, 0), (-1, -1), "MIDDLE"),
            ("LEFTPADDING", (0, 0), (-1, -1), 0),
            ("TOPPADDING", (0, 0), (-1, -1), 3),
            ("BOTTOMPADDING", (0, 0), (-1, -1), 3),
          ]
        )
      )
      row.append(cell)
    while len(row) < 2:
      row.append(Spacer(0, 0))
    pairs.append(row)
  tbl = Table(pairs, colWidths=[half_w + 4, half_w + 4], hAlign="LEFT")
  tbl.setStyle(
    TableStyle(
      [
        ("VALIGN", (0, 0), (-1, -1), "MIDDLE"),
        ("LEFTPADDING", (0, 0), (-1, -1), 0),
        ("RIGHTPADDING", (0, 0), (-1, -1), 4),
      ]
    )
  )
  return tbl


def split_skill_label(label: str) -> tuple[str, str]:
  match = re.match(r"^([^()]+?)\s*\((.+)\)$", label or "")
  if not match:
    return label, ""
  return match.group(1).strip(), match.group(2).strip()


def render_technical_skills_compact(skills: List[Dict], styles) -> Table:
  if not skills:
    return Table([[paragraph("—", styles["Muted"])]], colWidths=[USABLE_W])
  half_w = USABLE_W / 2 - 4
  rows: List = []
  for i in range(0, len(skills), 2):
    row: List = []
    for item in skills[i : i + 2]:
      icon = skill_icon_drawing(item.get("icon"))
      title, detail = split_skill_label(item.get("name", ""))
      text = f"<b>{title}</b>"
      if detail:
        text += f"<br/><font color='{COLOR_MUTED}'>{detail}</font>"
      cell = Table(
        [[icon if icon is not None else Spacer(0.18 * inch, 0), paragraph(text, styles["Chip"])]],
        colWidths=[0.24 * inch, half_w - 0.24 * inch],
      )
      cell.setStyle(
        TableStyle(
          [
            ("VALIGN", (0, 0), (-1, -1), "TOP"),
            ("LEFTPADDING", (0, 0), (-1, -1), 0),
            ("TOPPADDING", (0, 0), (-1, -1), 2),
            ("BOTTOMPADDING", (0, 0), (-1, -1), 3),
          ]
        )
      )
      row.append(cell)
    while len(row) < 2:
      row.append(Spacer(0, 0))
    rows.append(row)
  tbl = Table(rows, colWidths=[half_w + 4, half_w + 4], hAlign="LEFT")
  tbl.setStyle(
    TableStyle(
      [
        ("VALIGN", (0, 0), (-1, -1), "TOP"),
        ("LEFTPADDING", (0, 0), (-1, -1), 0),
        ("RIGHTPADDING", (0, 0), (-1, -1), 4),
        ("BOTTOMPADDING", (0, 0), (-1, -1), 3),
      ]
    )
  )
  return tbl


def render_chips(items: List[Dict], styles, value_key="name") -> Table:
  if not items:
    return Table([[paragraph("—", styles["Muted"])]], colWidths=[6.5 * inch])
  chips = []
  row: List = []
  width_acc = 0.0
  max_width = 6.5 * inch
  pad = 6
  for it in items:
    name = it.get(value_key, "")
    level_pct = pct(it.get("level", 0))
    text = f"{name} ({level_pct}%)" if level_pct else name
    cell = paragraph(text, styles["Chip"])
    chip_width = len(text) * 3.2 + 20
    if width_acc + chip_width > max_width and row:
      chips.append(row)
      row, width_acc = [], 0.0
    row.append(cell)
    width_acc += chip_width + pad
  if row:
    chips.append(row)
  tbl = Table(chips, hAlign="LEFT")
  tbl.setStyle(TableStyle([("VALIGN", (0, 0), (-1, -1), "MIDDLE")]))
  return tbl


def render_contact(contact_info: List[Dict], styles) -> Table:
  icon_files = {
    "email": "mail",
    "linkedin": "linkedin",
    "citizenship": "swiss",
    "home": "address",
    "scholar": "googlescholar",
  }

  def contact_cell(label: str, val: str) -> List:
    icon_name = icon_files.get(label.lower())
    icon = load_icon(icon_name) if icon_name else None
    href = None
    display = val
    if label.lower() == "email" and "@" in val:
      href = f"mailto:{val}"
    elif val.startswith("http"):
      href = val
    if href:
      display = f"<a href='{href}' color='blue'>{val}</a>"
    txt = paragraph(display, styles["Body"])
    if icon:
      return [icon, txt]
    if label.lower() == "site":
      return [paragraph("www", styles["Muted"]), txt]
    return [Spacer(0, 0), txt]

  items: List = []
  for c in contact_info:
    label = c.get("id", "")
    val = str(c.get("value", ""))
    items.append(contact_cell(label, val))
  items.append(contact_cell("site", SITE_LINK))

  # grid into up to 3 columns
  cols = 3
  rows: List = []
  for i in range(0, len(items), cols):
    rows.append(items[i : i + cols])
  # normalize row lengths
  max_len = max(len(r) for r in rows)
  for r in rows:
    while len(r) < max_len:
      r.append([Spacer(0, 0), Spacer(0, 0)])
  col_widths = [1.75 * inch] * max_len
  tbl = Table(rows, colWidths=col_widths)
  tbl.setStyle(
    TableStyle(
      [
        ("VALIGN", (0, 0), (-1, -1), "MIDDLE"),
        ("LEFTPADDING", (0, 0), (-1, -1), 0),
        ("RIGHTPADDING", (0, 0), (-1, -1), 8),
        ("BOTTOMPADDING", (0, 0), (-1, -1), 2),
        ("TOPPADDING", (0, 0), (-1, -1), 2),
      ]
    )
  )
  return tbl


def build_pdf(data: dict) -> None:
  styles = getSampleStyleSheet()
  styles.add(ParagraphStyle(name="Name", fontSize=22, leading=26, spaceAfter=4, textColor=COLOR_TEXT))
  styles.add(ParagraphStyle(name="Subtitle", fontSize=11, leading=14, spaceAfter=8, textColor=COLOR_PRIMARY))
  styles.add(ParagraphStyle(name="Body", fontSize=9.5, leading=12, textColor=COLOR_TEXT))
  styles.add(ParagraphStyle(name="Muted", fontSize=9, leading=11, textColor=COLOR_MUTED))
  styles.add(ParagraphStyle(name="Section", fontSize=10, leading=13, textColor=COLOR_PRIMARY, spaceAfter=6))
  styles.add(ParagraphStyle(name="EntryTitle", fontSize=10.5, leading=13, textColor=COLOR_TEXT))
  styles.add(ParagraphStyle(name="Chip", fontSize=9, leading=11, textColor=COLOR_TEXT))
  styles.add(ParagraphStyle(name="TimelineDate", fontSize=9, leading=11, textColor=COLOR_PRIMARY, alignment=1))
  # Scannable headline tagline
  styles.add(ParagraphStyle(name="Headline", fontSize=9, leading=12, textColor=COLOR_PRIMARY, spaceAfter=4))
  # ATS keyword block — visible to text extractors / AI bots but rendered in white so it stays
  # discreet on the printed page. Contains only terms that are genuinely supported by the CV.
  styles.add(
    ParagraphStyle(
      name="AtsHidden",
      fontSize=4,
      leading=5,
      textColor=colors.white,
    )
  )

  ats_keywords = [
    "Clinical Data Manager", "Clinical Data Management", "Data Scientist",
    "Bioinformatics", "Clinical Bioinformatics", "Genomics", "Next Generation Sequencing",
    "NGS", "Whole Genome Sequencing", "WGS", "Whole Exome Sequencing", "WES",
    "Single Cell Sequencing", "Genome Assembly", "Phylogenetics",
    "Healthcare Analytics", "Health Data", "Patient Outcomes",
    "Data Quality", "Data Governance", "Data Engineering", "ETL",
    "Business Intelligence", "BI", "Power BI", "KPI", "Dashboards",
    "Python", "R", "Bash", "SQL", "AWK",
    "Cluster Computing", "HPC", "Cloud Computing", "AWS", "Azure", "Docker", "Containers",
    "LLM", "Large Language Models", "Machine Learning", "Local AI", "RAG", "Retrieval Augmented Generation", "n8n", "On-site Model Hosting",
    "Good Clinical Practice", "GCP", "GDPR", "ISO-20916", "IVDR",
    "Clinical Performance Studies", "Product Validation", "Regulatory Compliance",
    "Risk-Based Monitoring", "Grant Proposals",
    "Teaching", "Mentoring", "Training", "Reproducibility",
    "CHUV", "Lausanne University Hospital", "SOPHiA GENETICS",
    "Swiss Institute of Bioinformatics", "SIB", "University of Lausanne", "UNIL",
    "University of Bern", "Switzerland", "English", "French", "Arabic",
  ]

  doc = SimpleDocTemplate(
    str(OUTPUT_PATH),
    pagesize=A4,
    leftMargin=MARGIN,
    rightMargin=MARGIN,
    topMargin=MARGIN,
    bottomMargin=MARGIN,
    title=f"{NAME} — {TITLE}",
    author=NAME,
    subject="Resume / CV",
    keywords=", ".join(ats_keywords),
    creator="wgharib.github.io",
  )

  flow: List = []
  tb = data.get("text_blocks", {})
  intro = tb.get("intro", "")
  entries = data.get("entries", [])
  skills = data.get("skills", [])
  soft_skills = data.get("soft_skills", [])
  languages = data.get("languages", [])
  contact_info = [
    c for c in data.get("contact_info", [])
    if "chuv.ch" not in str(c.get("value", "")).lower()
    and c.get("id", "").lower() not in {"mobile", "phone", "tel"}
  ]

  # Header
  header_row: List = []
  left_col: List = [
    paragraph(f"Walid <b><font color='{COLOR_PRIMARY}'>Gharib</font></b>", styles["Name"]),
    paragraph(TITLE, styles["Subtitle"]),
    render_contact(contact_info, styles),
  ]
  header_row.append(left_col)
  if PHOTO_PATH.exists():
    reader = ImageReader(str(PHOTO_PATH))
    iw, ih = reader.getSize()
    max_w, max_h = 1.3 * inch, 1.3 * inch
    scale = min(max_w / iw, max_h / ih)
    img = Image(str(PHOTO_PATH), width=iw * scale, height=ih * scale)
    img.hAlign = "RIGHT"
    header_row.append([img])
    col_widths = [5.6 * inch, 1.4 * inch]
  else:
    col_widths = [USABLE_W]
  header_table = Table([header_row], colWidths=col_widths)
  header_table.setStyle(TableStyle([("VALIGN", (0, 0), (-1, -1), "TOP")]))
  flow.append(header_table)
  flow.append(Spacer(1, 6))

  # Scannable headline tagline
  flow.append(paragraph(
    "10+ yrs \u00b7 Clinical Data Management \u00b7 Bioinformatics \u00b7 Data Quality \u00b7 Public Healthcare \u00b7 Private Genomics \u00b7 Academic Research",
    styles["Headline"]
  ))
  flow.append(Spacer(1, 4))

  # Summary
  if intro:
    flow.append(paragraph(intro, styles["Body"]))
    flow.append(Spacer(1, 8))

  # Experience
  flow.append(build_section_title("Experience", styles))
  flow.append(timeline_section(entries, "industry_positions", styles))
  flow.append(Spacer(1, 5))

  # Research & Teaching
  flow.append(build_section_title("Research & Lecturing", styles))
  flow.append(timeline_section(entries, "research_positions", styles))
  flow.append(timeline_section(entries, "teaching_positions", styles))

  # Education
  flow.append(build_section_title("Education", styles))
  flow.append(timeline_section(entries, "education", styles))
  flow.append(Spacer(1, 5))

  # Technical Skills
  flow.append(build_section_title("Technical Skills", styles))
  flow.append(render_technical_skills_compact(skills, styles))
  flow.append(Spacer(1, 5))

  # Soft Skills (compact 2-col grid)
  if soft_skills:
    flow.append(build_section_title("Soft Skills", styles))
    flow.append(render_soft_skills_compact(soft_skills, styles))
    flow.append(Spacer(1, 5))

  # Languages — compact inline (saves space vs bars)
  flow.append(build_section_title("Languages", styles))
  lang_line = "  \u00b7  ".join(
    f"{lang.get('name','')} ({pct(lang.get('level',0))}%)"
    for lang in languages
  )
  flow.append(paragraph(lang_line, styles["Body"]))
  flow.append(Spacer(1, 8))

  # Publications
  flow.append(build_section_title("Publications", styles))
  flow.extend(render_entries(entries, "academic_articles", styles))

  # ATS keywords (white text, present in the PDF text layer for AI/ATS extraction)
  flow.append(Spacer(1, 12))
  flow.append(paragraph("Keywords: " + " · ".join(ats_keywords), styles["AtsHidden"]))

  doc.build(flow)
  print(f"Wrote {OUTPUT_PATH}")


def main() -> int:
  data = load_data(SOURCE_PATH)
  build_pdf(data)
  return 0


if __name__ == "__main__":
  raise SystemExit(main())
