# wgharib.github.io

Static CV website for Walid Gharib.

## Resume Update Workflow

The Excel workbook is no longer the resume input. Edit the local-only `resume_source.md` file, then run:

```sh
python3 scripts/update_resume_from_markdown.py
python3 scripts/generate_resume_pdf.py
```

The Markdown source and generated JSON data are ignored locally. The deployed site uses the generated inline resume data in `index.html` plus the committed `resume.pdf`.