#!/usr/bin/env python3
"""
Task 1: immudb Client - verifiedSet, verifiedGet, history
Python client using immudb-py SDK for tamper-proof contract storage.
"""

import os
import sys
import time
from typing import Optional, List, Dict, Any

try:
    from immudb.client import ImmudbClient
    from immudb.constants import PERMISSION_ADMIN
    from immudb.schema import Schema
except ImportError:
    print("Installing immudb-py...")
    import subprocess
    subprocess.check_call([sys.executable, "-m", "pip", "install", "immudb-py"])
    from immudb.client import ImmudbClient
    from immudb.constants import PERMISSION_ADMIN
    from immudb.schema import Schema


class ImmudbContractStore:
    """Wrapper for immudb operations on Islamic banking contracts"""
    
    def __init__(self, host: str = "localhost", port: int = 3322, 
                 username: str = "immudb", password: str = "immudb", 
                 database: str = "contracts"):
        self.client = ImmudbClient(host=host, port=port)
        self.username = username
        self.password = password
        self.database = database
        self._login()
    
    def _login(self):
        """Authenticate and select database"""
        self.client.login(self.username, self.password)
        self.client.useDatabase(self.database)
        print(f"[OK] Connected to immudb database: {self.database}")
    
    def verified_set(self, key: str, value: str) -> Dict[str, Any]:
        """
        Store key-value with cryptographic verification.
        Returns: {'id': tx_id, 'verified': bool, 'index': index}
        """
        # Encode as bytes
        key_bytes = key.encode('utf-8')
        value_bytes = value.encode('utf-8')
        
        # Verified set - includes inclusion proof
        tx = self.client.verifiedSet(key_bytes, value_bytes)
        
        result = {
            'id': tx.id,
            'verified': tx.verified,
            'index': tx.index,
            'key': key,
            'value': value
        }
        print(f"📝 verifiedSet: {key} = {value[:50]}...")
        print(f"   TxID: {tx.id}, Index: {tx.index}, Verified: {tx.verified}")
        return result
    
    def verified_get(self, key: str) -> Dict[str, Any]:
        """
        Retrieve value with cryptographic verification.
        Returns: {'value': str, 'verified': bool, 'index': index, 'proof': ...}
        """
        key_bytes = key.encode('utf-8')
        entry = self.client.verifiedGet(key_bytes)
        
        result = {
            'key': key,
            'value': entry.value.decode('utf-8') if entry.value else None,
            'verified': entry.verified,
            'index': entry.index,
            'tx_id': entry.id
        }
        print(f"📖 verifiedGet: {key}")
        print(f"   Value: {result['value'][:50]}...")
        print(f"   Index: {entry.index}, Verified: {entry.verified}")
        return result
    
    def history(self, key: str) -> List[Dict[str, Any]]:
        """
        Get full history of a key (all versions).
        Returns list of historical entries with timestamps.
        """
        key_bytes = key.encode('utf-8')
        history = self.client.history(key_bytes)
        
        results = []
        for entry in history:
            results.append({
                'key': key,
                'value': entry.value.decode('utf-8') if entry.value else None,
                'index': entry.index,
                'tx_id': entry.id,
                'timestamp': entry.timestamp
            })
        
        print(f"📜 History for {key}: {len(results)} versions")
        for i, r in enumerate(results):
            print(f"   v{i+1}: index={r['index']}, tx={r['tx_id']}, time={r['timestamp']}")
            print(f"        {r['value'][:60]}...")
        return results
    
    def safe_get(self, key: str) -> Dict[str, Any]:
        """
        Get with inclusion proof (safeGet equivalent).
        Verifies the value is included in the current Merkle tree.
        """
        key_bytes = key.encode('utf-8')
        entry = self.client.safeGet(key_bytes)
        
        result = {
            'key': key,
            'value': entry.value.decode('utf-8') if entry.value else None,
            'verified': entry.verified,
            'index': entry.index,
            'inclusion_proof': entry.proof is not None
        }
        print(f"[SAFE] safeGet: {key}")
        print(f"   Value: {result['value'][:50]}...")
        print(f"   Inclusion proof: {result['inclusion_proof']}")
        return result
    
    def set_reference(self, reference: str, key: str) -> Dict[str, Any]:
        """Create a named reference to a key (like a branch/tag)"""
        ref = self.client.setReference(reference.encode(), key.encode())
        print(f"[REF] Reference set: {reference} -> {key}")
        return {'reference': reference, 'key': key, 'index': ref.index}
    
    def get_reference(self, reference: str) -> Dict[str, Any]:
        """Resolve a reference to its key and value"""
        ref = self.client.getReference(reference.encode())
        key = ref.key.decode('utf-8')
        entry = self.client.verifiedGet(ref.key)
        return {
            'reference': reference,
            'key': key,
            'value': entry.value.decode('utf-8') if entry.value else None,
            'index': entry.index
        }
    
    def current_root(self) -> Dict[str, Any]:
        """Get current Merkle tree root"""
        root = self.client.currentRoot()
        return {
            'root': root.root.hex(),
            'index': root.index
        }


def demo():
    """Complete immudb demonstration"""
    print("=" * 70)
    print("TASK 1: immudb Demo - verifiedSet, verifiedGet, history")
    print("=" * 70)
    
    # Wait for immudb to be ready
    print("\n[WAIT] Waiting for immudb to be ready...")
    time.sleep(3)
    
    try:
        store = ImmudbContractStore()
    except Exception as e:
        print(f"[FAIL] Failed to connect to immudb: {e}")
        print("   Make sure docker-compose is running: docker-compose -f docker-compose.immudb.yml up -d")
        return
    
    # Store two versions of akad:1
    print("\n" + "=" * 50)
    print("STORING CONTRACT VERSIONS")
    print("=" * 50)
    
    v1_content = """{
  "contract_id": "akad:1",
  "version": 1,
  "type": "mudharabah",
  "parties": ["Bank Syariah", "Entrepreneur"],
  "capital": 100000000,
  "currency": "IDR",
  "profit_share": {"bank": 60, "entrepreneur": 40},
  "term_months": 12,
  "status": "active",
  "created_at": "2024-01-15T10:00:00Z",
  "sharia_board_approval": "FATWA-2024-001"
}"""
    
    v2_content = """{
  "contract_id": "akad:1",
  "version": 2,
  "type": "mudharabah",
  "parties": ["Bank Syariah", "Entrepreneur"],
  "capital": 150000000,
  "currency": "IDR",
  "profit_share": {"bank": 65, "entrepreneur": 35},
  "term_months": 18,
  "status": "amended",
  "created_at": "2024-01-15T10:00:00Z",
  "amended_at": "2024-06-20T14:30:00Z",
  "sharia_board_approval": "FATWA-2024-045"
}"""
    
    # Version 1
    store.verified_set("akad:1", v1_content)
    time.sleep(0.5)
    
    # Version 2 (overwrites but history preserved)
    store.verified_set("akad:1", v2_content)
    time.sleep(0.5)
    
    # Also store akad:2
    akad2_content = """{
  "contract_id": "akad:2",
  "version": 1,
  "type": "musharakah",
  "parties": ["Bank Syariah", "Partner A", "Partner B"],
  "capital": 200000000,
  "currency": "IDR",
  "shares": {"bank": 40, "partner_a": 35, "partner_b": 25},
  "status": "active",
  "created_at": "2024-02-01T09:00:00Z"
}"""
    store.verified_set("akad:2", akad2_content)
    
    # Verify current value
    print("\n" + "=" * 50)
    print("VERIFYING CURRENT STATE")
    print("=" * 50)
    store.verified_get("akad:1")
    store.verified_get("akad:2")
    
    # Show history (all versions)
    print("\n" + "=" * 50)
    print("FULL HISTORY (Tamper-Proof Audit Trail)")
    print("=" * 50)
    store.history("akad:1")
    store.history("akad:2")
    
    # Safe get with inclusion proof
    print("\n" + "=" * 50)
    print("SAFE GET (Inclusion Proof)")
    print("=" * 50)
    store.safe_get("akad:1")
    
    # Current root
    print("\n" + "=" * 50)
    print("CURRENT MERKLE ROOT")
    print("=" * 50)
    root = store.current_root()
    print(f"   Root: {root['root']}")
    print(f"   Index: {root['index']}")
    
    print("\n" + "=" * 70)
    print("[OK] DEMO COMPLETE - All operations cryptographically verified!")
    print("=" * 70)
    print("\nKey properties demonstrated:")
    print("  • verifiedSet: Append-only with Merkle proof")
    print("  • verifiedGet: Cryptographic verification of current value")
    print("  • history: Complete immutable audit trail (all versions)")
    print("  • safeGet: Inclusion proof in current Merkle tree")
    print("  • Tampering any historical value breaks verification")


if __name__ == "__main__":
    demo()