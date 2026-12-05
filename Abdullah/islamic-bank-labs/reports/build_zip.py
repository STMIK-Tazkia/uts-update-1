#!/usr/bin/env python3
"""Build the lean deliverable zip for the polyglot-persistence lab.

The zip intentionally excludes downloaded binaries, generated datasets, PDF
previews and superseded result files. Everything needed to regenerate them is
included (generator, loaders, schemas, compose file and result JSON used by the
report).

Usage:
    python reports/build_zip.py
    python reports/build_zip.py --output D:/tmp/islamic-bank-labs.zip
"""

from __future__ import annotations

import argparse
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DEFAULT_OUTPUT = ROOT.parent / "islamic-bank-labs.zip"

ROOT_FILES = [
    "README.md",
    ".gitignore",
    "LAB_REPORT.md",
    "LAB_REPORT.html",
    "LAB_REPORT.pdf",
    "POLYGLOT_DESIGN_REPORT.md",
    "POLYGLOT_DESIGN_REPORT.html",
    "POLYGLOT_DESIGN_REPORT.pdf",
    "requirements.txt",
    "run_all_tasks.py",
    "RUN_DEBIAN.md",
]

INCLUDE_DIRS = [
    "task1-hashchain",
    "task2-5dbs",
    "task3-benchmark",
    "task4-polyglot",
    "task5-notes",
    "task6-midterm",
    "reports",
]

# Paths are relative to ROOT and use forward slashes.
EXCLUDED_PREFIXES = [
    "task1-hashchain/bin/",
    "task2-5dbs/generated_data/accounts.csv",
    "task2-5dbs/generated_data/transactions.csv",
    "task2-5dbs/test_data/",
    "task3-benchmark/results/archive/",
    "reports/preview/",
    "task6-midterm/.venv/",
    "task6-midterm/node_modules/",
]

EXCLUDED_SUFFIXES = {
    ".pyc",
    ".pyo",
    ".zip",
    ".exe",
    ".dll",
    ".so",
}

EXCLUDED_PARTS = {"__pycache__", ".pytest_cache", ".mypy_cache"}


def wanted(relative: str) -> bool:
    if Path(relative).suffix.lower() in EXCLUDED_SUFFIXES:
        return False
    if any(part in EXCLUDED_PARTS for part in Path(relative).parts):
        return False
    if any(relative == prefix.rstrip("/") or relative.startswith(prefix)
           for prefix in EXCLUDED_PREFIXES):
        return False
    return True


def collect() -> list[Path]:
    files: list[Path] = []
    for name in ROOT_FILES:
        path = ROOT / name
        if path.exists():
            files.append(path)
    for directory in INCLUDE_DIRS:
        base = ROOT / directory
        if not base.exists():
            continue
        for path in sorted(base.rglob("*")):
            if not path.is_file():
                continue
            relative = path.relative_to(ROOT).as_posix()
            if wanted(relative):
                files.append(path)
    # The manifest is small and documents the checksums of the excluded CSVs.
    manifest = ROOT / "task2-5dbs/generated_data/manifest.json"
    if manifest.exists():
        files.append(manifest)
    # The manifest may already have been picked up with the directory walk.
    return list(dict.fromkeys(files))


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT)
    args = parser.parse_args()

    files = collect()
    if not files:
        raise SystemExit("No files selected; check the paths.")

    output = args.output.resolve()
    output.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(output, "w", zipfile.ZIP_DEFLATED, compresslevel=9) as archive:
        for path in files:
            relative = path.relative_to(ROOT).as_posix()
            archive.write(path, f"islamic-bank-labs/{relative}")

    with zipfile.ZipFile(output) as archive:
        bad = archive.testzip()
        if bad is not None:
            raise SystemExit(f"Corrupt entry in zip: {bad}")
        names = archive.namelist()

    size_mb = output.stat().st_size / (1024 * 1024)
    print(f"Wrote {output}")
    print(f"  {len(names)} files, {size_mb:.2f} MB")
    for required in [
        "islamic-bank-labs/LAB_REPORT.pdf",
        "islamic-bank-labs/POLYGLOT_DESIGN_REPORT.pdf",
        "islamic-bank-labs/task2-5dbs/docker-compose.dbs.yml",
        "islamic-bank-labs/task3-benchmark/benchmark.py",
        "islamic-bank-labs/task3-benchmark/results/benchmark_final.json",
        "islamic-bank-labs/task1-hashchain/output_immudb.log",
        "islamic-bank-labs/reports/assets/architecture.png",
    ]:
        if required not in names:
            raise SystemExit(f"Required file missing from zip: {required}")
    print("  required deliverables present")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
