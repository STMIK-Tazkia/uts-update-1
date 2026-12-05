#!/usr/bin/env python3
"""
Task 2: Synthetic Data Generator for Islamic Banking
Generates 100k accounts and 10M transactions with Indonesian locale.
Outputs: CSV (PostgreSQL/ClickHouse), JSONL (OpenSearch), CQL (ScyllaDB), Redis commands
"""

import csv
import json
import random
import uuid
from datetime import datetime, timedelta
from pathlib import Path
from typing import List, Dict, Any
from dataclasses import dataclass, asdict
import argparse

try:
    from faker import Faker
except ImportError:
    import subprocess, sys
    subprocess.check_call([sys.executable, "-m", "pip", "install", "faker"])
    from faker import Faker

# ============================================================
# CONFIGURATION
# ============================================================
NUM_ACCOUNTS = 100_000
NUM_TRANSACTIONS = 10_000_000
BATCH_SIZE = 100_000
OUTPUT_DIR = Path("generated_data")
SEED = 42

# Indonesian locale for realistic data
fake = Faker(['id_ID'])
random.seed(SEED)
Faker.seed(SEED)

# ============================================================
# CONSTANTS
# ============================================================
ACCOUNT_TYPES = ['mudharabah', 'musharakah', 'wadih', 'qard', 'savings', 'checking']
TXN_TYPES = [
    ('transfer_in', 0.15),
    ('transfer_out', 0.15),
    ('deposit', 0.10),
    ('withdrawal', 0.10),
    ('payment', 0.20),
    ('zakat', 0.05),
    ('profit_share', 0.10),
    ('fee', 0.05),
    ('reversal', 0.02),
    ('adjustment', 0.03),
    ('mudharabah_capital', 0.03),
    ('musharakah_contribution', 0.02),
]

MERCHANTS = [
    'Tokopedia', 'Shopee', 'Lazada', 'Bukalapak', 'Blibli',
    'Gojek', 'Grab', 'Maxim', 'Blue Bird',
    'Alfamart', 'Indomaret', 'Circle K', 'Lawson',
    'PLN', 'PDAM', 'Telkomsel', 'Indosat', 'XL Axiata',
    'Zakat Foundation Indonesia', 'Dompet Dhuafa', 'Baznas', 'Rumah Zakat',
    'Global Zakat', 'Human Initiative', 'Aksi Cepat Tanggap',
    'ShopeeFood', 'GrabFood', 'GoFood',
    'Traveloka', 'Tiket.com', 'Airbnb',
    'Netflix', 'Spotify', 'Disney+ Hotstar', 'Viu',
    'BCA', 'Mandiri', 'BNI', 'BRI', 'BSI', 'Muamalat'
]

ZAKAT_TYPES = ['Zakat Fitrah', 'Zakat Mal', 'Zakat Penghasilan', 'Zakat Perdagangan', 'Zakat Pertanian']
SHARIA_CONTRACTS = ['akad:1', 'akad:2', 'akad:3', 'akad:4', 'akad:5']

CURRENCY = 'IDR'
BASE_DATE = datetime(2024, 1, 1)
END_DATE = datetime(2024, 12, 31)

# ============================================================
# DATA GENERATION
# ============================================================

def generate_accounts(num: int) -> List[Dict[str, Any]]:
    """Generate account records"""
    accounts = []
    for i in range(num):
        acc_id = f"ACC{str(i+1).zfill(6)}"
        cust_id = f"CUST{str(random.randint(1, num//2)).zfill(6)}"
        acc_type = random.choices(ACCOUNT_TYPES, weights=[15, 10, 5, 5, 35, 30])[0]
        opening_date = BASE_DATE + timedelta(days=random.randint(-365, 0))
        
        accounts.append({
            'account_id': acc_id,
            'customer_id': cust_id,
            'account_type': acc_type,
            'currency': CURRENCY,
            'status': 'active',
            'opening_date': opening_date.strftime('%Y-%m-%d'),
            'sharia_compliant': True,
            'metadata': json.dumps({
                'kyc_level': random.choice(['basic', 'enhanced', 'premium']),
                'risk_rating': random.choice(['low', 'medium', 'high']),
                'branch': fake.city()
            })
        })
    return accounts


def generate_transaction(account_ids: List[str], txn_idx: int) -> Dict[str, Any]:
    """Generate a single transaction"""
    account_id = random.choice(account_ids)
    
    # Weighted transaction type
    txn_type = random.choices(
        [t[0] for t in TXN_TYPES],
        weights=[t[1] for t in TXN_TYPES]
    )[0]
    
    # Amount based on type
    if txn_type in ['zakat']:
        amount = round(random.uniform(50_000, 10_000_000), 2)
    elif txn_type in ['profit_share', 'mudharabah_capital', 'musharakah_contribution']:
        amount = round(random.uniform(1_000_000, 100_000_000), 2)
    elif txn_type in ['transfer_in', 'transfer_out', 'deposit', 'withdrawal']:
        amount = round(random.uniform(10_000, 50_000_000), 2)
    else:
        amount = round(random.uniform(5_000, 10_000_000), 2)
    
    # Description
    if txn_type == 'zakat':
        zakat_type = random.choice(ZAKAT_TYPES)
        merchant = random.choice([m for m in MERCHANTS if 'Zakat' in m or 'Dompet' in m or 'Baznas' in m or 'Rumah' in m or 'Global' in m or 'Human' in m or 'Aksi' in m])
        description = f"{zakat_type} - {merchant} - {fake.sentence(nb_words=3)}"
    elif txn_type == 'payment':
        merchant = random.choice(MERCHANTS)
        description = f"Payment to {merchant} - {fake.sentence(nb_words=3)}"
    elif txn_type in ['transfer_in', 'transfer_out']:
        other_acc = random.choice([a for a in account_ids if a != account_id])
        direction = "from" if txn_type == 'transfer_in' else "to"
        description = f"Transfer {direction} {other_acc} - {fake.sentence(nb_words=2)}"
    else:
        description = fake.sentence(nb_words=4)
    
    # Timestamp - distributed across 2024 with some seasonality
    day_of_year = random.choices(
        range(365),
        weights=[1.2 if d % 30 < 5 else 1.0 for d in range(365)]  # peaks at month start
    )[0]
    timestamp = BASE_DATE + timedelta(
        days=day_of_year,
        hours=random.randint(0, 23),
        minutes=random.randint(0, 59),
        seconds=random.randint(0, 59)
    )
    
    # Balance after (simplified)
    balance_after = round(random.uniform(0, 2_000_000_000), 2)
    
    # Sharia metadata
    sharia_meta = {}
    if txn_type == 'zakat':
        sharia_meta['zakat_category'] = random.choice(ZAKAT_TYPES)
        sharia_meta['fatwa_ref'] = 'FATWA-2024-ZAKAT'
    elif txn_type in ['profit_share', 'mudharabah_capital']:
        sharia_meta['contract_id'] = random.choice(SHARIA_CONTRACTS)
        sharia_meta['profit_share_pct'] = random.randint(30, 70)
    elif txn_type in ['mudharabah_capital', 'musharakah_contribution']:
        sharia_meta['contract_id'] = random.choice(SHARIA_CONTRACTS)
    
    return {
        'txn_id': f"TXN{str(txn_idx).zfill(10)}",
        'account_id': account_id,
        'amount': amount,
        'currency': CURRENCY,
        'txn_type': txn_type,
        'description': description,
        'timestamp': timestamp.isoformat(),
        'merchant': random.choice(MERCHANTS) if txn_type in ['payment', 'zakat'] else '',
        'balance_after': balance_after,
        'reference_txn_id': '',
        'sharia_metadata': json.dumps(sharia_meta) if sharia_meta else '{}'
    }


def write_csv(accounts: List[Dict], transactions: List[Dict], output_dir: Path):
    """Write CSV files for PostgreSQL COPY and ClickHouse"""
    output_dir.mkdir(parents=True, exist_ok=True)
    
    # Accounts CSV
    with open(output_dir / 'accounts.csv', 'w', newline='') as f:
        writer = csv.DictWriter(f, fieldnames=accounts[0].keys())
        writer.writeheader()
        writer.writerows(accounts)
    print(f"✅ Written {len(accounts):,} accounts to {output_dir}/accounts.csv")
    
    # Transactions CSV (in batches to manage memory)
    fieldnames = list(transactions[0].keys()) if transactions else []
    
    for batch_start in range(0, len(transactions), BATCH_SIZE):
        batch = transactions[batch_start:batch_start + BATCH_SIZE]
        batch_num = batch_start // BATCH_SIZE + 1
        total_batches = (len(transactions) + BATCH_SIZE - 1) // BATCH_SIZE
        
        filename = output_dir / f'transactions_part_{batch_num:03d}.csv'
        with open(filename, 'w', newline='') as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames)
            if batch_num == 1:
                writer.writeheader()
            writer.writerows(batch)
        
        print(f"✅ Written batch {batch_num}/{total_batches} ({len(batch):,} rows) to {filename}")


def write_jsonl(transactions: List[Dict], output_dir: Path):
    """Write JSONL for OpenSearch bulk indexing"""
    output_dir.mkdir(parents=True, exist_ok=True)
    
    filename = output_dir / 'transactions.jsonl'
    with open(filename, 'w') as f:
        for txn in transactions:
            # OpenSearch bulk format: index action + document
            action = {"index": {"_index": "transactions", "_id": txn['txn_id']}}
            f.write(json.dumps(action) + '\n')
            f.write(json.dumps(txn) + '\n')
    
    print(f"✅ Written {len(transactions):,} transactions to {filename} (JSONL bulk format)")


def write_cql(accounts: List[Dict], transactions: List[Dict], output_dir: Path):
    """Write CQL for ScyllaDB"""
    output_dir.mkdir(parents=True, exist_ok=True)
    
    with open(output_dir / 'load_scylla.cql', 'w') as f:
        f.write("-- ScyllaDB Load Script\n")
        f.write("USE islamic_bank;\n\n")
        
        # Accounts
        f.write("-- Accounts\n")
        for acc in accounts[:1000]:  # Limit for demo
            f.write(f"INSERT INTO accounts (account_id, customer_id, account_type, currency, status, opening_date, sharia_compliant, metadata) ")
            f.write(f"VALUES ('{acc['account_id']}', '{acc['customer_id']}', '{acc['account_type']}', ")
            f.write(f"'{acc['currency']}', '{acc['status']}', '{acc['opening_date']}', {acc['sharia_compliant']}, '{acc['metadata']}');\n")
        
        f.write("\n-- Transactions (first 10000 for demo)\n")
        for txn in transactions[:10000]:
            f.write(f"INSERT INTO transactions (txn_id, account_id, amount, currency, txn_type, description, timestamp, merchant, balance_after, sharia_metadata) ")
            f.write(f"VALUES ('{txn['txn_id']}', '{txn['account_id']}', {txn['amount']}, '{txn['currency']}', ")
            f.write(f"'{txn['txn_type']}', '{txn['description'].replace(\"'\", \"''\")}', ")
            f.write(f"'{txn['timestamp']}', '{txn['merchant']}', {txn['balance_after']}, '{txn['sharia_metadata']}');\n")
    
    print(f"✅ Written ScyllaDB CQL to {output_dir}/load_scylla.cql")


def write_redis_commands(accounts: List[Dict], transactions: List[Dict], output_dir: Path):
    """Write Redis commands for caching layer"""
    output_dir.mkdir(parents=True, exist_ok=True)
    
    with open(output_dir / 'load_redis.txt', 'w') as f:
        f.write("# Redis Load Commands\n")
        f.write("# Run: cat load_redis.txt | redis-cli --pipe\n\n")
        
        # Account balances (latest)
        f.write("# Current balances (Hash per account)\n")
        for acc in accounts[:1000]:
            f.write(f"HSET balance:{acc['account_id']} current_balance 0 last_updated \"{datetime.now().isoformat()}\"\n")
        
        # Last 50 transactions per account (Sorted Set by timestamp)
        f.write("\n# Last 50 transactions per account (Sorted Set)\n")
        account_txns = {}
        for txn in transactions[:50000]:
            aid = txn['account_id']
            if aid not in account_txns:
                account_txns[aid] = []
            account_txns[aid].append(txn)
        
        for aid, txns in list(account_txns.items())[:1000]:
            # Sort by timestamp desc, take 50
            txns_sorted = sorted(txns, key=lambda x: x['timestamp'], reverse=True)[:50]
            for txn in txns_sorted:
                score = int(datetime.fromisoformat(txn['timestamp']).timestamp() * 1000)
                member = json.dumps({'txn_id': txn['txn_id'], 'amount': txn['amount'], 'type': txn['txn_type']})
                f.write(f"ZADD txns:{aid} {score} '{member.replace(chr(39), chr(39)+chr(39))}'\n")
            # Trim to 50
            f.write(f"ZREMRANGEBYRANK txns:{aid} 0 -51\n")
    
    print(f"✅ Written Redis commands to {output_dir}/load_redis.txt")


def main():
    parser = argparse.ArgumentParser(description='Generate synthetic Islamic banking data')
    parser.add_argument('--accounts', type=int, default=NUM_ACCOUNTS, help='Number of accounts')
    parser.add_argument('--transactions', type=int, default=NUM_TRANSACTIONS, help='Number of transactions')
    parser.add_argument('--batch-size', type=int, default=BATCH_SIZE, help='Batch size for CSV output')
    parser.add_argument('--output', type=str, default=str(OUTPUT_DIR), help='Output directory')
    parser.add_argument('--seed', type=int, default=SEED, help='Random seed')
    parser.add_argument('--formats', nargs='+', default=['csv', 'jsonl'], 
                       choices=['csv', 'jsonl', 'cql', 'redis'],
                       help='Output formats')
    args = parser.parse_args()
    
    global random, fake
    random.seed(args.seed)
    Faker.seed(args.seed)
    fake = Faker(['id_ID'])
    Faker.seed(args.seed)
    
    output_dir = Path(args.output)
    output_dir.mkdir(parents=True, exist_ok=True)
    
    print("=" * 70)
    print(f"GENERATING SYNTHETIC ISLAMIC BANKING DATA")
    print(f"Accounts: {args.accounts:,} | Transactions: {args.transactions:,}")
    print(f"Output: {output_dir}")
    print("=" * 70)
    
    # Generate accounts
    print("\n📋 Generating accounts...")
    accounts = generate_accounts(args.accounts)
    
    # Generate transactions in streaming fashion (memory efficient)
    print(f"\n💰 Generating {args.transactions:,} transactions...")
    all_transactions = []
    
    for batch_start in range(0, args.transactions, args.batch_size):
        batch_end = min(batch_start + args.batch_size, args.transactions)
        batch = []
        for i in range(batch_start, batch_end):
            batch.append(generate_transaction([a['account_id'] for a in accounts], i + 1))
        all_transactions.extend(batch)
        print(f"   Generated {batch_end:,} / {args.transactions:,}")
    
    # Write outputs
    print("\n💾 Writing output files...")
    if 'csv' in args.formats:
        write_csv(accounts, all_transactions, output_dir)
    if 'jsonl' in args.formats:
        write_jsonl(all_transactions, output_dir)
    if 'cql' in args.formats:
        write_cql(accounts, all_transactions, output_dir)
    if 'redis' in args.formats:
        write_redis_commands(accounts, all_transactions, output_dir)
    
    print("\n" + "=" * 70)
    print("✅ DATA GENERATION COMPLETE")
    print("=" * 70)
    print(f"Output directory: {output_dir.absolute()}")
    print(f"Files created:")
    for f in output_dir.glob('*'):
        print(f"  {f.name} ({f.stat().st_size / 1024 / 1024:.1f} MB)")


if __name__ == "__main__":
    main()