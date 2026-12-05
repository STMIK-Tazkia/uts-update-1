#!/usr/bin/env python3
"""
Create the OpenSearch indices used by the benchmark.

Two indices are used:

    transactions : one document per ledger row (100k in the reduced-scale lab)
    accounts     : one document per account (10k)

Keeping accounts out of the transaction index matters: a ``term`` query on
``account_id`` for the point-lookup pattern would otherwise be able to return
an account document without a ``balance_after`` field.

Usage:
    python init_opensearch.py [--recreate]

Environment:
    OPENSEARCH_HOST (localhost), OPENSEARCH_PORT (9200)
    OPENSEARCH_INDEX (transactions), OPENSEARCH_ACCOUNT_INDEX (accounts)
"""

from __future__ import annotations

import argparse
import os
import sys

try:
    from opensearchpy import OpenSearch
except ImportError:  # pragma: no cover
    print("opensearch-py is not installed: python -m pip install opensearch-py")
    raise SystemExit(2)


def env(name: str, default: str) -> str:
    return os.environ.get(name, default)


def env_int(name: str, default: int) -> int:
    try:
        return int(os.environ.get(name, default))
    except (TypeError, ValueError):
        return default


TRANSACTION_MAPPING = {
    "settings": {
        "number_of_shards": 1,
        "number_of_replicas": 0,
        "refresh_interval": "30s",
    },
    "mappings": {
        "properties": {
            "txn_id": {"type": "keyword"},
            "account_id": {"type": "keyword"},
            "customer_id": {"type": "keyword"},
            "amount": {"type": "double"},
            "currency": {"type": "keyword"},
            "txn_type": {"type": "keyword"},
            "description": {
                "type": "text",
                "analyzer": "indonesian",
                "fields": {"keyword": {"type": "keyword", "ignore_above": 512}},
            },
            "timestamp": {"type": "date"},
            "merchant": {"type": "keyword", "ignore_above": 256},
            "balance_after": {"type": "double"},
            "reference_txn_id": {"type": "keyword"},
            "contract_id": {"type": "keyword"},
            "entry_type": {"type": "keyword"},
            "posting_date": {"type": "date"},
            "sharia_metadata": {"type": "object", "enabled": False},
        }
    },
}

ACCOUNT_MAPPING = {
    "settings": {
        "number_of_shards": 1,
        "number_of_replicas": 0,
        "refresh_interval": "30s",
    },
    "mappings": {
        "properties": {
            "account_id": {"type": "keyword"},
            "customer_id": {"type": "keyword"},
            "account_type": {"type": "keyword"},
            "currency": {"type": "keyword"},
            "status": {"type": "keyword"},
            "opening_date": {"type": "date", "format": "yyyy-MM-dd"},
            "sharia_compliant": {"type": "boolean"},
            "metadata": {"type": "object", "enabled": False},
        }
    },
}


def main() -> int:
    parser = argparse.ArgumentParser(description="Create OpenSearch indices.")
    parser.add_argument("--recreate", action="store_true",
                        help="delete the indices first (destructive)")
    args = parser.parse_args()

    transaction_index = env("OPENSEARCH_INDEX", "transactions")
    account_index = env("OPENSEARCH_ACCOUNT_INDEX", "accounts")

    client = OpenSearch(
        hosts=[{
            "host": env("OPENSEARCH_HOST", "localhost"),
            "port": env_int("OPENSEARCH_PORT", 9200),
        }],
        use_ssl=False,
        verify_certs=False,
        ssl_show_warn=False,
        timeout=60,
        max_retries=3,
        retry_on_timeout=True,
    )

    info = client.info()
    print(f"OpenSearch {info['version']['number']} at "
          f"{env('OPENSEARCH_HOST', 'localhost')}:{env_int('OPENSEARCH_PORT', 9200)}")

    for index, mapping in ((transaction_index, TRANSACTION_MAPPING),
                           (account_index, ACCOUNT_MAPPING)):
        exists = client.indices.exists(index=index)
        if args.recreate and exists:
            client.indices.delete(index=index)
            print(f"  deleted {index}")
            exists = False
        if exists:
            print(f"  {index}: already exists")
            continue
        client.indices.create(index=index, body=mapping)
        print(f"  {index}: created")

    client.indices.refresh(index=",".join([transaction_index, account_index]))
    client.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
