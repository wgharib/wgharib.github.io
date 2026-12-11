from __future__ import annotations

import json
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List

ROOT_DIR = Path(__file__).resolve().parents[1]
SOURCE_PATH = ROOT_DIR / "resume_source.md"
DATA_PATH = ROOT_DIR / "data" / "resume.json"
INDEX_PATH = ROOT_DIR / "index.html"


def _split_pipe(line: str) -> List[str]:
    return [part.strip() for part in line.split("|")]


def _section_lines(lines: List[str], heading: str) -> List[str]:
    start = None
    for idx, line in enumerate(lines):
        if line.strip() == f"# {heading}":
            start = idx + 1
            break
    if start is None:
        return []
    end = len(lines)
    for idx in range(start, len(lines)):
        if lines[idx].startswith("# "):
            end = idx
            break
    return lines[start:end]


def _parse_text_blocks(lines: List[str]) -> Dict[str, str]:
    blocks: Dict[str, str] = {}
    current_key = None
    buffer: List[str] = []
    for line in lines + ["## __end__"]:
        if line.startswith("## "):
            if current_key:
                blocks[current_key] = " ".join(part.strip() for part in buffer if part.strip()).strip()
            current_key = line[3:].strip()
            buffer = []
        else:
            buffer.append(line)
    blocks.pop("__end__", None)
    return blocks


def _parse_entries(lines: List[str]) -> List[Dict[str, Any]]:
    entries: List[Dict[str, Any]] = []
    current: Dict[str, Any] | None = None
    for line in lines + ["## __end__ | | | |"]:
        if line.startswith("## "):
            if current:
                entries.append(current)
            parts = _split_pipe(line[3:])
            if len(parts) < 5 or parts[0] == "__end__":
                current = None
                continue
            current = {
                "section": parts[0],
                "title": parts[1],
                "org": parts[2],
                "location": parts[3],
                "span": parts[4],
                "bullets": [],
            }
        elif current and line.strip().startswith("- "):
            current["bullets"].append(line.strip()[2:].strip())
    return entries


def _parse_skills(lines: List[str]) -> List[Dict[str, Any]]:
    skills: List[Dict[str, Any]] = []
    for line in lines:
        if not line.strip().startswith("- "):
            continue
        parts = _split_pipe(line.strip()[2:])
        if not parts[0]:
            continue
        item: Dict[str, Any] = {"name": parts[0]}
        if len(parts) >= 2 and parts[1]:
            try:
                item["level"] = float(parts[1])
            except ValueError:
                item["icon"] = parts[1]
        if len(parts) >= 3 and parts[2]:
            item["icon"] = parts[2]
        skills.append(item)
    return skills


def _parse_soft_skills(lines: List[str]) -> List[Dict[str, str]]:
    skills: List[Dict[str, str]] = []
    for line in lines:
        if not line.strip().startswith("- "):
            continue
        parts = _split_pipe(line.strip()[2:])
        if len(parts) < 3:
            continue
        skills.append({"name": parts[0], "icon": parts[1], "evidence": parts[2]})
    return skills


def _parse_contact(lines: List[str]) -> List[Dict[str, str]]:
    contacts: List[Dict[str, str]] = []
    for line in lines:
        if not line.strip().startswith("- "):
            continue
        parts = _split_pipe(line.strip()[2:])
        if len(parts) < 3:
            continue
        contacts.append({"id": parts[0], "icon": parts[1], "value": parts[2]})
    return contacts


def load_resume_markdown(path: Path = SOURCE_PATH) -> Dict[str, Any]:
    if not path.exists():
        raise FileNotFoundError(f"Missing resume Markdown source at {path}")
    lines = path.read_text(encoding="utf-8").splitlines()
    payload: Dict[str, Any] = {
        "text_blocks": _parse_text_blocks(_section_lines(lines, "Text Blocks")),
        "entries": _parse_entries(_section_lines(lines, "Entries")),
        "skills": _parse_skills(_section_lines(lines, "Skills")),
        "soft_skills": _parse_soft_skills(_section_lines(lines, "Soft Skills")),
        "languages": _parse_skills(_section_lines(lines, "Languages")),
        "contact_info": _parse_contact(_section_lines(lines, "Contact")),
        "generated_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "source": path.name,
    }
    return payload


def write_resume_json(data: Dict[str, Any], path: Path = DATA_PATH) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")


def update_index_inline_data(data: Dict[str, Any], path: Path = INDEX_PATH) -> None:
    html = path.read_text(encoding="utf-8")
    rendered = json.dumps(data, indent=4, ensure_ascii=False)
    replacement = f'<script id="resume-json" type="application/json">\n{rendered}\n        </script>'
    new_html, count = re.subn(
        r'<script id="resume-json" type="application/json">.*?</script>',
        replacement,
        html,
        count=1,
        flags=re.S,
    )
    if count != 1:
        raise RuntimeError("Could not find unique resume-json script block in index.html")
    path.write_text(new_html, encoding="utf-8")
