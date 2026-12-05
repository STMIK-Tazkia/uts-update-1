#!/usr/bin/env python3
"""
Synthetic data generator for the Islamic digital-bank lab.

The generator is deliberately streaming: it never keeps the transaction set in
memory, so it can produce 10,000,000 rows on a machine with 8 GB of RAM.

Output (CSV by default):
    accounts.csv
        account_id, customer_id, account_type, currency, status,
        opening_date, sharia_compliant, metadata

    transactions.csv
        txn_id, account_id, customer_id, amount, currency, txn_type,
        description, timestamp, merchant, balance_after, reference_txn_id,
        contract_id, entry_type, posting_date, sharia_metadata

The same CSV is consumed by every loader (PostgreSQL COPY, ClickHouse INSERT,
ScyllaDB prepared statements, OpenSearch _bulk and Redis pipelines), which keeps
the comparison fair: every store receives exactly the same logical rows.

Example
-------
    python generate_data.py --accounts 100000 --transactions 10000000 \
        --output generated_data

    python generate_data.py --accounts 1000 --transactions 10000 \
        --output test_data --formats csv jsonl
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import random
import sys
import time
from datetime import datetime, timedelta
from pathlib import Path
from typing import Dict, Iterable, List, Tuple

# ---------------------------------------------------------------------------
# Domain constants (Indonesian Islamic banking)
# ---------------------------------------------------------------------------

ACCOUNT_TYPES: List[Tuple[str, float]] = [
    ("mudharabah", 0.15),
    ("musharakah", 0.10),
    ("wadiah", 0.05),
    ("qard", 0.05),
    ("savings", 0.35),
    ("checking", 0.30),
]

TXN_TYPES: List[Tuple[str, float]] = [
    ("transfer_in", 0.15),
    ("transfer_out", 0.15),
    ("deposit", 0.10),
    ("withdrawal", 0.10),
    ("payment", 0.20),
    ("zakat", 0.05),
    ("profit_share", 0.10),
    ("fee", 0.05),
    ("reversal", 0.02),
    ("adjustment", 0.03),
    ("mudharabah_capital", 0.03),
    ("musharakah_contribution", 0.02),
]

MERCHANTS = [
    "Tokopedia", "Shopee", "Lazada", "Bukalapak", "Blibli",
    "Gojek", "Grab", "Maxim", "Blue Bird",
    "Alfamart", "Indomaret", "Circle K", "Lawson",
    "PLN", "PDAM", "Telkomsel", "Indosat", "XL Axiata",
    "Zakat Foundation Indonesia", "Dompet Dhuafa", "Baznas",
    "Rumah Zakat", "Global Zakat", "Human Initiative",
    "ShopeeFood", "GrabFood", "GoFood",
    "Traveloka", "Tiket.com", "Netflix", "Spotify",
    "BCA", "Mandiri", "BNI", "BRI", "BSI", "Muamalat",
]

ZAKAT_MERCHANTS = [m for m in MERCHANTS if any(
    token in m for token in ("Zakat", "Dompet", "Baznas", "Rumah", "Global", "Human")
)]

ZAKAT_TYPES = [
    "Zakat Fitrah", "Zakat Mal", "Zakat Penghasilan",
    "Zakat Perdagangan", "Zakat Pertanian",
]

CONTRACTS = ["akad:1", "akad:2", "akad:3", "akad:4", "akad:5"]

PAYMENT_PREFIXES = [
    "Pembayaran", "Transfer", "Setoran", "Penarikan", "Pembelian",
    "Tagihan", "Top up", "Donasi", "Bagi hasil",
]

DESCRIPTION_SUFFIXES = [
    "berhasil", "settlement", "bulan ini", "rutin", "otomatis",
    "via mobile banking", "via ATM", "di merchant", "sesuai akad",
]

BASE_DATE = datetime(2024, 1, 1, 0, 0, 0)
DAYS = 365

ACCOUNT_HEADER = [
    "account_id", "customer_id", "account_type", "currency", "status",
    "opening_date", "sharia_compliant", "metadata",
]

TXN_HEADER = [
    "txn_id", "account_id", "customer_id", "amount", "currency", "txn_type",
    "description", "timestamp", "merchant", "balance_after",
    "reference_txn_id", "contract_id", "entry_type", "posting_date",
    "sharia_metadata",
]

CREDIT_TYPES = {
    "transfer_in", "deposit", "profit_share", "reversal",
    "mudharabah_capital", "musharakah_contribution",
}


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def weighted_choice(rng: random.Random, values: List[Tuple[str, float]]) -> str:
    """Return one value using the supplied weights."""
    total = sum(weight for _, weight in values)
    pick = rng.random() * total
    upto = 0.0
    for value, weight in values:
        upto += weight
        if pick <= upto:
            return value
    return values[-1][0]


def amount_for(rng: random.Random, txn_type: str) -> float:
    """Generate a realistic IDR amount by transaction type."""
    if txn_type == "zakat":
        return round(rng.uniform(50_000, 10_000_000), 2)
    if txn_type in {"profit_share", "mudharabah_capital", "musharakah_contribution"}:
        return round(rng.uniform(1_000_000, 100_000_000), 2)
    if txn_type in {"transfer_in", "transfer_out", "deposit", "withdrawal"}:
        return round(rng.uniform(10_000, 50_000_000), 2)
    if txn_type == "fee":
        return round(rng.uniform(2_500, 25_000), 2)
    return round(rng.uniform(5_000, 10_000_000), 2)


def description_for(
    rng: random.Random,
    txn_type: str,
    merchant: str,
    account_id: str,
    other_account_id: str | None = None,
) -> str:
    """Generate an Indonesian description with a realistic distribution."""
    if txn_type == "zakat":
        zakat_type = rng.choice(ZAKAT_TYPES)
        return f"{zakat_type} - {merchant} - {rng.choice(DESCRIPTION_SUFFIXES)}"
    if txn_type == "payment":
        return f"{rng.choice(PAYMENT_PREFIXES)} di {merchant} - {rng.choice(DESCRIPTION_SUFFIXES)}"
    if txn_type in {"transfer_in", "transfer_out"}:
        direction = "dari" if txn_type == "transfer_in" else "ke"
        other = other_account_id or "ACC000000"
        return f"Transfer {direction} {other} - {rng.choice(DESCRIPTION_SUFFIXES)}"
    if txn_type == "profit_share":
        return f"Bagi hasil akad - {rng.choice(DESCRIPTION_SUFFIXES)}"
    if txn_type == "fee":
        return f"Biaya administrasi - {rng.choice(DESCRIPTION_SUFFIXES)}"
    if txn_type == "reversal":
        return f"Pembalikan transaksi - {rng.choice(DESCRIPTION_SUFFIXES)}"
    return f"{rng.choice(PAYMENT_PREFIXES)} {account_id} - {rng.choice(DESCRIPTION_SUFFIXES)}"


def sharia_metadata_for(rng: random.Random, txn_type: str) -> str:
    """Small JSON object stored as text/JSONB in every store."""
    if txn_type == "zakat":
        return json.dumps({
            "zakat_category": rng.choice(ZAKAT_TYPES),
            "fatwa_ref": "FATWA-2024-ZAKAT",
        }, separators=(",", ":"))
    if txn_type in {"profit_share", "mudharabah_capital", "musharakah_contribution"}:
        return json.dumps({
            "contract_id": rng.choice(CONTRACTS),
            "profit_share_pct": rng.randint(30, 70),
            "fatwa_ref": "FATWA-2024-001",
        }, separators=(",", ":"))
    return "{}"


def timestamp_for(rng: random.Random) -> datetime:
    """Random instant in 2024, with a small peak at the start of each month."""
    day = rng.randrange(DAYS)
    # Slightly more transactions in the first five days of a month.
    if rng.random() < 0.18:
        day = (day // 30) * 30 + rng.randrange(0, 5)
        day = min(day, DAYS - 1)
    seconds = rng.randrange(24 * 60 * 60)
    return BASE_DATE + timedelta(days=day, seconds=seconds)


# ---------------------------------------------------------------------------
# Generation
# ---------------------------------------------------------------------------

def generate_accounts(count: int, rng: random.Random) -> List[Dict[str, str]]:
    """Generate account rows and return them (100k rows is ~30 MB)."""
    accounts: List[Dict[str, str]] = []
    cities = ["Jakarta", "Bandung", "Surabaya", "Medan", "Makassar", "Yogyakarta"]
    for i in range(1, count + 1):
        account_id = f"ACC{i:06d}"
        customer_id = f"CUST{rng.randint(1, max(1, count // 2)):06d}"
        account_type = weighted_choice(rng, ACCOUNT_TYPES)
        opening = BASE_DATE - timedelta(days=rng.randint(0, 730))
        metadata = json.dumps({
            "kyc_level": rng.choice(["basic", "enhanced", "premium"]),
            "risk_rating": rng.choice(["low", "medium", "high"]),
            "branch": rng.choice(cities),
        }, separators=(",", ":"))
        accounts.append({
            "account_id": account_id,
            "customer_id": customer_id,
            "account_type": account_type,
            "currency": "IDR",
            "status": "active",
            "opening_date": opening.strftime("%Y-%m-%d"),
            "sharia_compliant": "true",
            "metadata": metadata,
        })
    return accounts


def write_accounts(path: Path, accounts: Iterable[Dict[str, str]]) -> None:
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=ACCOUNT_HEADER)
        writer.writeheader()
        writer.writerows(accounts)


def stream_transactions(
    csv_path: Path,
    jsonl_path: Path | None,
    accounts: List[Dict[str, str]],
    count: int,
    batch_size: int,
    rng: random.Random,
) -> None:
    """Write transactions in one streaming pass."""
    account_ids = [account["account_id"] for account in accounts]
    customer_by_account = {account["account_id"]: account["customer_id"] for account in accounts}
    balances = [0.0] * len(account_ids)

    jsonl_handle = jsonl_path.open("w", encoding="utf-8") if jsonl_path else None
    csv_handle = csv_path.open("w", newline="", encoding="utf-8")
    writer = csv.writer(csv_handle)
    writer.writerow(TXN_HEADER)

    started = time.perf_counter()
    try:
        for index in range(1, count + 1):
            account_pos = rng.randrange(len(account_ids))
            account_id = account_ids[account_pos]
            txn_type = weighted_choice(rng, TXN_TYPES)
            amount = amount_for(rng, txn_type)
            entry_type = "credit" if txn_type in CREDIT_TYPES else "debit"
            signed = amount if entry_type == "credit" else -amount
            balances[account_pos] = max(0.0, balances[account_pos] + signed)

            merchant = ""
            if txn_type == "zakat":
                merchant = rng.choice(ZAKAT_MERCHANTS)
            elif txn_type == "payment":
                merchant = rng.choice(MERCHANTS)

            other_account = None
            if txn_type in {"transfer_in", "transfer_out"}:
                other_pos = rng.randrange(len(account_ids))
                other_account = account_ids[other_pos]

            ts = timestamp_for(rng)
            timestamp_csv = ts.strftime("%Y-%m-%d %H:%M:%S")
            contract_id = ""
            if txn_type in {"profit_share", "mudharabah_capital", "musharakah_contribution"}:
                contract_id = rng.choice(CONTRACTS)

            reference = ""
            if txn_type == "reversal" and index > 1:
                reference = f"TXN{max(1, index - rng.randint(1, min(index - 1, 5000))):010d}"

            row = [
                f"TXN{index:010d}",
                account_id,
                customer_by_account[account_id],
                f"{amount:.2f}",
                "IDR",
                txn_type,
                description_for(rng, txn_type, merchant, account_id, other_account),
                timestamp_csv,
                merchant,
                f"{balances[account_pos]:.2f}",
                reference,
                contract_id,
                entry_type,
                timestamp_csv,
                sharia_metadata_for(rng, txn_type),
            ]
            writer.writerow(row)

            if jsonl_handle is not None:
                document = {
                    "txn_id": row[0],
                    "account_id": row[1],
                    "customer_id": row[2],
                    "amount": float(row[3]),
                    "currency": "IDR",
                    "txn_type": txn_type,
                    "description": row[6],
                    "timestamp": ts.strftime("%Y-%m-%dT%H:%M:%SZ"),
                    "merchant": merchant,
                    "balance_after": float(row[9]),
                    "reference_txn_id": reference,
                    "contract_id": contract_id,
                    "entry_type": entry_type,
                    "posting_date": ts.strftime("%Y-%m-%dT%H:%M:%SZ"),
                    "sharia_metadata": json.loads(row[14]),
                }
                jsonl_handle.write(json.dumps(
                    {"index": {"_index": "transactions", "_id": row[0]}},
                    separators=(",", ":"),
                ))
                jsonl_handle.write("\n")
                jsonl_handle.write(json.dumps(document, separators=(",", ":")))
                jsonl_handle.write("\n")

            if index % batch_size == 0:
                elapsed = time.perf_counter() - started
                rate = index / elapsed if elapsed else 0
                print(f"  generated {index:>12,} / {count:,} rows "
                      f"({rate:,.0f} rows/s)", flush=True)
    finally:
        csv_handle.close()
        if jsonl_handle is not None:
            jsonl_handle.close()


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main() -> int:
    parser = argparse.ArgumentParser(
        description="Generate the Islamic-bank benchmark dataset (streaming)."
    )
    parser.add_argument("--accounts", type=int, default=100_000,
                        help="number of accounts (default: 100000)")
    parser.add_argument("--transactions", type=int, default=10_000_000,
                        help="number of transactions (default: 10000000)")
    parser.add_argument("--batch-size", type=int, default=100_000,
                        help="progress / write batch size (default: 100000)")
    parser.add_argument("--output", type=Path, default=Path("generated_data"),
                        help="output directory (default: generated_data)")
    parser.add_argument("--seed", type=int, default=42,
                        help="deterministic random seed (default: 42)")
    parser.add_argument("--formats", nargs="+", default=["csv"],
                        choices=["csv", "jsonl"],
                        help="csv (all stores) and/or jsonl (OpenSearch debug)")
    parser.add_argument("--dry-run", action="store_true",
                        help="generate only 5 rows for a fast schema check")
    parser.add_argument("--manifest", action="store_true",
                        help="write manifest.json with counts and checksums")
    args = parser.parse_args()

    if args.accounts < 1 or args.transactions < 1:
        parser.error("--accounts and --transactions must be positive")
    if args.batch_size < 1:
        parser.error("--batch-size must be positive")
    if args.dry_run:
        args.accounts = min(args.accounts, 5)
        args.transactions = min(args.transactions, 5)

    output_dir: Path = args.output
    output_dir.mkdir(parents=True, exist_ok=True)

    print("=" * 72)
    print("ISLAMIC BANK SYNTHETIC DATA GENERATOR")
    print(f"Accounts     : {args.accounts:,}")
    print(f"Transactions : {args.transactions:,}")
    print(f"Seed         : {args.seed}")
    print(f"Output       : {output_dir.resolve()}")
    print("=" * 72)

    rng = random.Random(args.seed)
    started = time.perf_counter()

    print("\n[1/3] Generating accounts ...")
    accounts = generate_accounts(args.accounts, rng)
    write_accounts(output_dir / "accounts.csv", accounts)
    print(f"      wrote {len(accounts):,} accounts")

    print("\n[2/3] Streaming transactions ...")
    csv_path = output_dir / "transactions.csv"
    jsonl_path = output_dir / "transactions.jsonl" if "jsonl" in args.formats else None
    stream_transactions(
        csv_path=csv_path,
        jsonl_path=jsonl_path,
        accounts=accounts,
        count=args.transactions,
        batch_size=args.batch_size,
        rng=rng,
    )

    print("\n[3/3] Writing manifest ...")
    manifest = {
        "generated_at": datetime.now().isoformat(timespec="seconds"),
        "seed": args.seed,
        "accounts": args.accounts,
        "transactions": args.transactions,
        "date_range": [BASE_DATE.date().isoformat(), "2024-12-31"],
        "files": {},
    }
    for path in sorted(output_dir.glob("*")):
        if path.is_file() and path.name not in {"manifest.json"}:
            digest = hashlib.sha256()
            with path.open("rb") as handle:
                for chunk in iter(lambda: handle.read(1024 * 1024), b""):
                    digest.update(chunk)
            manifest["files"][path.name] = {
                "bytes": path.stat().st_size,
                "sha256": digest.hexdigest(),
            }
    (output_dir / "manifest.json").write_text(
        json.dumps(manifest, indent=2), encoding="utf-8"
    )

    elapsed = time.perf_counter() - started
    print(f"\nDone in {elapsed:,.1f}s")
    for name, info in manifest["files"].items():
        print(f"  {name:<28} {info['bytes'] / (1024 * 1024):>9.1f} MB")
    return 0


if __name__ == "__main__":
    sys.exit(main())
