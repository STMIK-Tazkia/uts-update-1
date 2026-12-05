#!/usr/bin/env python3
"""Render the two Markdown deliverables to print-ready HTML and PDF.

The layout is intentionally simple and reproducible: Markdown -> HTML with a
print stylesheet -> Chrome headless --print-to-pdf. No LaTeX, Pandoc or
headless-browser service is required.

Usage:
    python reports/render_reports.py
    CHROME_PATH="C:/Program Files/Google/Chrome/Application/chrome.exe" \
        python reports/render_reports.py
"""

from __future__ import annotations

import os
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

import markdown
from pygments.formatters import HtmlFormatter

ROOT = Path(__file__).resolve().parent.parent
REPORTS = ROOT / "reports"
CHROME_CANDIDATES = [
    os.environ.get("CHROME_PATH", ""),
    r"C:\Program Files\Google\Chrome\Application\chrome.exe",
    r"C:\Program Files (x86)\Google\Chrome\Application\chrome.exe",
    "/usr/bin/google-chrome",
    "/usr/bin/chromium",
    "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
]

DOCUMENTS = [
    {
        "source": ROOT / "LAB_REPORT.md",
        "html": ROOT / "LAB_REPORT.html",
        "pdf": ROOT / "LAB_REPORT.pdf",
        "eyebrow": "UTS · POLYGLOT PERSISTENCE LAB",
        "subtitle": "Five stores, four access patterns, and an honest account of what was measured",
        "meta": [
            ("Course", "Distributed Systems / Database Systems"),
            ("Student", "Abdullah"),
            ("Report date", "6 December 2026"),
            ("Dataset", "10,000 accounts · 100,000 transactions"),
            ("Repository", "STMIK-Tazkia/uts-update-1"),
        ],
        "stats": [
            ("4", "access patterns"),
            ("4", "stores actually measured"),
            ("100k", "transactions in the dataset"),
        ],
    },
    {
        "source": ROOT / "POLYGLOT_DESIGN_REPORT.md",
        "html": ROOT / "POLYGLOT_DESIGN_REPORT.html",
        "pdf": ROOT / "POLYGLOT_DESIGN_REPORT.pdf",
        "eyebrow": "ARCHITECTURE DECISION RECORD",
        "subtitle": "Source-of-truth ledger, cryptographic audit, and rebuildable serving stores",
        "meta": [
            ("Document", "Polyglot persistence design"),
            ("Version", "1.1"),
            ("Author", "Abdullah"),
            ("Date", "6 December 2026"),
            ("Classification", "Architecture decision record"),
        ],
        "stats": [
            ("2", "source-of-truth stores"),
            ("4", "rebuildable serving stores"),
            ("4", "access patterns mapped"),
        ],
    },
]

PRINT_CSS = r"""
@page {
  size: A4;
  margin: 17mm 15mm 17mm 15mm;
}
* { box-sizing: border-box; }
html { -webkit-print-color-adjust: exact; print-color-adjust: exact; }
body {
  margin: 0;
  color: #1d2b33;
  font-family: "Segoe UI", "Helvetica Neue", Arial, sans-serif;
  font-size: 10.2pt;
  line-height: 1.52;
}
.cover {
  height: 260mm;
  margin: 0;
  padding: 30mm 24mm 24mm 24mm;
  background: #0e3434;
  color: #f7f4ea;
  page-break-after: always;
  position: relative;
  overflow: hidden;
}
.cover:before {
  content: "";
  position: absolute;
  inset: 0;
  background:
    radial-gradient(circle at 85% 12%, rgba(201,162,39,0.22), transparent 32%),
    radial-gradient(circle at 10% 90%, rgba(43,108,176,0.20), transparent 36%);
}
.cover:after {
  content: "";
  position: absolute;
  left: 24mm;
  right: 24mm;
  bottom: 22mm;
  height: 2px;
  background: linear-gradient(90deg, #c9a227, rgba(201,162,39,0.05));
}
.cover > * { position: relative; z-index: 1; }
.cover .eyebrow {
  font-size: 9pt;
  letter-spacing: 2.2px;
  font-weight: 700;
  color: #d9bb58;
  text-transform: uppercase;
}
.cover h1 {
  margin: 16mm 0 4mm 0;
  font-size: 34pt;
  line-height: 1.08;
  letter-spacing: -0.5px;
  color: #ffffff;
  max-width: 145mm;
}
.cover .subtitle {
  margin: 0 0 18mm 0;
  font-size: 14pt;
  line-height: 1.35;
  color: #d7e2df;
  max-width: 140mm;
}
.cover .meta {
  border-top: 1px solid rgba(255,255,255,0.22);
  padding-top: 7mm;
  display: grid;
  grid-template-columns: 34mm 1fr;
  row-gap: 3.2mm;
  font-size: 9.5pt;
}
.cover .meta dt { color: #9fb7b1; font-weight: 600; }
.cover .meta dd { margin: 0; color: #ffffff; }
.cover .stats {
  margin-top: 16mm;
  display: flex;
  gap: 10mm;
}
.cover .stat {
  flex: 1;
  padding: 5mm 5mm 4mm 5mm;
  border: 1px solid rgba(255,255,255,0.20);
  border-top: 2px solid #c9a227;
  background: rgba(255,255,255,0.04);
}
.cover .stat strong {
  display: block;
  font-size: 20pt;
  line-height: 1.1;
  color: #ffffff;
}
.cover .stat span {
  display: block;
  margin-top: 1.5mm;
  font-size: 8.5pt;
  color: #b9cdc7;
}
.cover .footnote {
  position: absolute;
  left: 24mm;
  right: 24mm;
  bottom: 13mm;
  font-size: 8pt;
  color: #9fb7b1;
  z-index: 1;
}
.report { max-width: 100%; }
.page-break { page-break-before: always; height: 0; margin: 0; padding: 0; }
h1, h2, h3, h4 {
  color: #103b3b;
  line-height: 1.22;
  page-break-after: avoid;
}
h1 {
  font-size: 21pt;
  margin: 0 0 5mm 0;
  padding-bottom: 3mm;
  border-bottom: 2px solid #c9a227;
}
h2 {
  font-size: 15pt;
  margin: 9mm 0 3.5mm 0;
}
h3 {
  font-size: 11.8pt;
  margin: 6mm 0 2.5mm 0;
}
h4 { font-size: 10.6pt; margin: 4mm 0 2mm 0; }
p { margin: 0 0 2.7mm 0; text-align: justify; }
ul, ol { margin: 0 0 3mm 0; padding-left: 6mm; }
li { margin-bottom: 1.1mm; }
a { color: #1f5f8b; text-decoration: none; }
strong { color: #102f2f; }
hr {
  border: 0;
  border-top: 1px solid #d9d3c5;
  margin: 5mm 0;
}
blockquote {
  margin: 4mm 0;
  padding: 3.5mm 5mm;
  border-left: 3px solid #c9a227;
  background: #faf7ee;
  color: #3f4b4b;
}
blockquote p:last-child { margin-bottom: 0; }
table {
  width: 100%;
  border-collapse: collapse;
  margin: 3mm 0 5mm 0;
  font-size: 8.4pt;
  line-height: 1.34;
  page-break-inside: auto;
}
thead { display: table-header-group; }
tr { page-break-inside: avoid; }
th {
  background: #103b3b;
  color: #ffffff;
  text-align: left;
  font-weight: 600;
  padding: 2.2mm 2mm;
  border: 1px solid #103b3b;
  vertical-align: bottom;
}
td {
  padding: 1.9mm 2mm;
  border: 1px solid #d9d3c5;
  vertical-align: top;
}
tbody tr:nth-child(even) td { background: #faf8f1; }
td code, th code { font-size: 7.8pt; }
code {
  font-family: "Cascadia Mono", "Consolas", "Courier New", monospace;
  font-size: 8.6pt;
  background: #f2efe6;
  padding: 0.2mm 1mm;
  border-radius: 1.2mm;
  word-break: break-word;
}
pre {
  margin: 3mm 0 4mm 0;
  padding: 3.2mm 4mm;
  background: #f6f3ea;
  border: 1px solid #e2dccd;
  border-left: 3px solid #0f5c5c;
  border-radius: 1.5mm;
  font-size: 7.9pt;
  line-height: 1.38;
  white-space: pre-wrap;
  word-break: break-word;
  page-break-inside: avoid;
}
pre code {
  background: transparent;
  padding: 0;
  font-size: inherit;
  border-radius: 0;
}
img {
  display: block;
  max-width: 100%;
  height: auto;
  margin: 4mm auto 2mm auto;
}
p > em:only-child {
  display: block;
  text-align: center;
  color: #5d6b6b;
  font-size: 8.8pt;
  margin-bottom: 4mm;
}
.toc, .toc ul { list-style: none; padding-left: 0; }
.toc ul ul { padding-left: 5mm; }
.toc a { color: #1f5f8b; }
.toc > ul > li { margin-top: 1.6mm; font-weight: 600; }
.toc ul ul li { font-weight: 400; margin-top: 0.8mm; }
"""


def chrome_path() -> str:
    for candidate in CHROME_CANDIDATES:
        if candidate and Path(candidate).exists():
            return candidate
    raise SystemExit(
        "Chrome not found. Set CHROME_PATH to chrome.exe / google-chrome."
    )


def split_cover(text: str) -> tuple[str, str]:
    """Return (title, body) and drop the duplicated Markdown title block."""
    lines = text.splitlines()
    title = re.sub(r"^#\s*", "", lines[0]).strip()
    end = None
    for index, line in enumerate(lines[1:], start=1):
        if line.strip() == "---":
            end = index
            break
    body = "\n".join(lines[end + 1 :]) if end is not None else "\n".join(lines[1:])
    return title, body.lstrip("\n")


def build_html(document: dict, title: str, body: str) -> str:
    md = markdown.Markdown(
        extensions=["tables", "fenced_code", "codehilite", "sane_lists"],
        extension_configs={"codehilite": {"guess_lang": False, "css_class": "highlight"}},
    )
    body_html = md.convert(body)
    meta_html = "\n".join(
        f"<dt>{key}</dt><dd>{value}</dd>" for key, value in document["meta"]
    )
    pygments_css = HtmlFormatter(style="friendly").get_style_defs(".highlight")
    return f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<title>{title}</title>
<style>
{PRINT_CSS}
{pygments_css}
</style>
</head>
<body>
<section class="cover">
  <div class="eyebrow">{document["eyebrow"]}</div>
  <h1>{title}</h1>
  <p class="subtitle">{document["subtitle"]}</p>
  <dl class="meta">
    {meta_html}
  </dl>
  <div class="stats">
    {"".join(f'<div class="stat"><strong>{value}</strong><span>{label}</span></div>' for value, label in document["stats"])}
  </div>
  <div class="footnote">Prepared for the UTS polyglot-persistence assignment · diagrams and measured results included.</div>
</section>
<main class="report">
{body_html}
</main>
</body>
</html>
"""


def render(document: dict) -> None:
    text = document["source"].read_text(encoding="utf-8")
    title, body = split_cover(text)
    html = build_html(document, title, body)
    document["html"].write_text(html, encoding="utf-8")

    chrome = chrome_path()
    pdf = document["pdf"]
    # A throw-away profile avoids the lock taken by a normal Chrome window and
    # makes repeated/headless builds deterministic on Windows.
    profile = tempfile.mkdtemp(prefix="islamic-lab-chrome-")
    command = [
        chrome,
        "--headless=new",
        f"--user-data-dir={profile}",
        "--no-first-run",
        "--no-default-browser-check",
        "--disable-extensions",
        "--disable-background-networking",
        "--disable-gpu",
        "--hide-scrollbars",
        "--no-pdf-header-footer",
        "--print-to-pdf-no-header",
        "--virtual-time-budget=3000",
        f"--print-to-pdf={pdf}",
        document["html"].as_uri(),
    ]
    print("Rendering", pdf.name, "...", flush=True)
    try:
        result = subprocess.run(command, capture_output=True, text=True, timeout=150)
    finally:
        shutil.rmtree(profile, ignore_errors=True)
    if result.returncode != 0:
        print(result.stdout)
        print(result.stderr, file=sys.stderr)
        raise SystemExit(f"Chrome failed for {pdf.name} (exit {result.returncode})")
    if not pdf.exists() or pdf.stat().st_size < 10_000:
        raise SystemExit(f"PDF was not created or is suspiciously small: {pdf}")
    print(f"  {pdf} ({pdf.stat().st_size / 1024:.0f} KB)")


def main() -> int:
    for document in DOCUMENTS:
        if not document["source"].exists():
            raise SystemExit(f"Missing source: {document['source']}")
        render(document)
    print("Done.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
