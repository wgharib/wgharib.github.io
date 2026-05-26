from __future__ import annotations

from resume_markdown import load_resume_markdown, update_index_inline_data, write_resume_json


def main() -> int:
    data = load_resume_markdown()
    write_resume_json(data)
    update_index_inline_data(data)
    print("Updated data/resume.json and embedded index.html data from resume_source.md")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
