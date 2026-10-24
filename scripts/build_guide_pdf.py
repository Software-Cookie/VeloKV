"""Assembles docs/guide/VeloKV_Build_Guide.md from docs/guide/parts/ and renders it to PDF.

Steps: concatenate the parts, convert Markdown to styled HTML (python-markdown), then print the HTML
to PDF with headless Chrome or Edge. Diagrams must already be rendered (docs/guide/images, see
docs/guide/diagrams/README.md) and charts drawn (python scripts/charts.py).

Usage: python scripts/build_guide_pdf.py
Requires: pip install markdown; Chrome or Edge installed.
"""
import pathlib
import re
import shutil
import subprocess
import sys

import markdown

ROOT = pathlib.Path(__file__).resolve().parent.parent
GUIDE = ROOT / "docs" / "guide"
PARTS = sorted((GUIDE / "parts").glob("*.md"))
MD_OUT = GUIDE / "VeloKV_Build_Guide.md"
PDF_OUT = GUIDE / "VeloKV_Build_Guide.pdf"
HTML_OUT = ROOT / "build" / "guide" / "VeloKV_Build_Guide.html"

BROWSERS = [
    r"C:\Program Files\Google\Chrome\Application\chrome.exe",
    r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe",
    "google-chrome",
    "chromium",
    "chromium-browser",
]

CSS = """
@page { size: A4; margin: 16mm 15mm 16mm 15mm; }
body { font-family: 'Segoe UI', Calibri, Arial, sans-serif; font-size: 10.2pt; line-height: 1.5; color: #1c2230; }
h1 { font-size: 26pt; color: #0b3d91; margin: 0 0 6px; }
h2 { font-size: 17pt; color: #0b3d91; border-bottom: 2px solid #0b3d91; padding-bottom: 4px;
     page-break-before: always; margin-top: 0; }
h3 { font-size: 12.5pt; color: #23395d; margin-top: 18px; page-break-after: avoid; }
p, li { orphans: 3; widows: 3; }
code { font-family: Consolas, 'Cascadia Mono', monospace; font-size: 8.8pt; background: #eef2f8;
       padding: 1px 4px; border-radius: 3px; }
pre { background: #f6f8fb; border: 1px solid #d9e0ea; border-left: 4px solid #0b3d91; border-radius: 4px;
      padding: 8px 12px; white-space: pre-wrap; page-break-inside: avoid; }
pre code { background: none; padding: 0; font-size: 8.6pt; }
table { border-collapse: collapse; width: 100%; margin: 10px 0; font-size: 9pt; page-break-inside: avoid; }
th { background: #0b3d91; color: #fff; text-align: left; padding: 5px 7px; }
td { border: 1px solid #d0d7e2; padding: 5px 7px; vertical-align: top; }
tr:nth-child(even) td { background: #f5f7fb; }
img { max-width: 100%; display: block; margin: 10px auto; page-break-inside: avoid; }
blockquote { border-left: 4px solid #b8c0cc; margin: 10px 0; padding: 2px 14px; color: #344054;
             background: #f9fafb; }
hr { display: none; }
.cover { height: 255mm; display: flex; flex-direction: column; justify-content: center; }
.cover .t { font-size: 46pt; font-weight: 700; color: #0b3d91; }
.cover .s { font-size: 15pt; color: #23395d; margin-top: 10px; max-width: 150mm; }
.cover .m { font-size: 11pt; color: #555; margin-top: 50px; line-height: 1.9; }
.toc h2 { page-break-before: always; }
.toc ul { list-style: none; padding-left: 16px; margin: 2px 0; }
.toc > div > ul > li > ul > li { margin-top: 5px; font-weight: 600; }
.toc ul ul ul li { font-weight: 400; }
.toc a { color: #1c2230; text-decoration: none; }
"""

COVER = """
<div class="cover">
  <div class="t">VeloKV</div>
  <div class="s">A distributed, linearizable key-value store in Java 21:
  LSM-tree storage, Raft consensus and consistent-hash sharding, written from scratch.</div>
  <div class="m">
    Build guide &middot; architecture &middot; concept deep dives &middot; design decisions<br>
    testing and fault injection &middot; benchmarks &middot; free deployment<br>
    interview preparation &middot; resume bullets
  </div>
</div>
"""


def assemble():
    """Concatenates the parts into the single guide Markdown file (image paths made local)."""
    text = "\n\n".join(p.read_text(encoding="utf-8").strip() for p in PARTS) + "\n"
    text = text.replace("](../images/", "](images/")
    MD_OUT.write_text(text, encoding="utf-8", newline="\n")
    return text


def to_html(text):
    """Converts the Markdown to a styled HTML page with a cover and a table of contents."""
    md = markdown.Markdown(
        extensions=["tables", "fenced_code", "toc", "sane_lists"],
        extension_configs={"toc": {"toc_depth": "2-3"}},
    )
    body_md = re.sub(r"^# .*\n", "", text, count=1)
    body_md = re.sub(r"^\*\*A distributed.*\*\*\n", "", body_md, count=1, flags=re.M)
    body = md.convert(body_md)
    images = (GUIDE / "images").as_uri()
    body = body.replace('src="images/', f'src="{images}/')
    html = (
        f'<!doctype html><html><head><meta charset="utf-8"><title>VeloKV Build Guide</title>'
        f"<style>{CSS}</style></head><body>{COVER}"
        f'<div class="toc"><h2>Contents</h2>{md.toc}</div>{body}</body></html>'
    )
    HTML_OUT.parent.mkdir(parents=True, exist_ok=True)
    HTML_OUT.write_text(html, encoding="utf-8")


def find_browser():
    """Returns the first available Chrome/Edge executable."""
    for b in BROWSERS:
        if pathlib.Path(b).exists() or shutil.which(b):
            return b
    sys.exit("Chrome or Edge not found; install one or add it to BROWSERS")


def to_pdf():
    """Prints the HTML to PDF with headless Chrome."""
    profile = ROOT / "build" / "guide" / "chrome-profile"
    subprocess.run(
        [
            find_browser(),
            "--headless=new",
            "--disable-gpu",
            "--no-pdf-header-footer",
            f"--user-data-dir={profile}",
            f"--print-to-pdf={PDF_OUT}",
            HTML_OUT.as_uri(),
        ],
        check=True,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )


if __name__ == "__main__":
    to_html(assemble())
    to_pdf()
    print(f"wrote {MD_OUT.relative_to(ROOT)} and {PDF_OUT.relative_to(ROOT)}")
