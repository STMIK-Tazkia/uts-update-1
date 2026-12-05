import pymupdf
from pathlib import Path

root = Path(__file__).resolve().parent.parent
out = root / "reports" / "preview"
out.mkdir(exist_ok=True)

jobs = {
    "LAB_REPORT.pdf": [1, 5, 6, 7, 8, 9, 14],
    "POLYGLOT_DESIGN_REPORT.pdf": [1, 5, 6, 9, 10, 14],
}
for name, pages in jobs.items():
    doc = pymupdf.open(root / name)
    for number in pages:
        page = doc[number - 1]
        pix = page.get_pixmap(dpi=110)
        target = out / f"{Path(name).stem}-p{number:02d}.png"
        pix.save(target)
        print(target)
    doc.close()
