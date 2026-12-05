import pymupdf
from pathlib import Path

root = Path(__file__).resolve().parent.parent
for name in ["LAB_REPORT.pdf", "POLYGLOT_DESIGN_REPORT.pdf"]:
    path = root / name
    doc = pymupdf.open(path)
    print(f"\n=== {name}: {doc.page_count} pages ===")
    for index, page in enumerate(doc):
        lines = [line.strip() for line in page.get_text().splitlines() if line.strip()]
        head = " | ".join(lines[:3])[:180]
        print(f"{index + 1:02d}: {head}")
    doc.close()
