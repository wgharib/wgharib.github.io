"""Deprecated Excel importer.

The resume source of truth is now resume_source.md. Use:
    python3 scripts/update_resume_from_markdown.py
    python3 scripts/generate_resume_pdf.py
"""

from __future__ import annotations


def main() -> None:
    raise SystemExit(
        "Excel input has been decommissioned. Edit resume_source.md and run "
        "python3 scripts/update_resume_from_markdown.py instead."
    )


if __name__ == "__main__":
    main()
