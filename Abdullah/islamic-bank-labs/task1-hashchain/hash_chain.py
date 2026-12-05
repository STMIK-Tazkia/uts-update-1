#!/usr/bin/env python3
"""
Task 1: Custom SHA-256 Hash Chain for Contract Notes
Demonstrates tamper-evident storage with verification failure on silent edit.
"""

import hashlib
import json
import time
from dataclasses import dataclass, asdict
from typing import List, Optional
from pathlib import Path


@dataclass
class ContractNote:
    """Immutable contract note with cryptographic linking"""
    contract_id: str
    version: int
    content: str
    timestamp: float
    prev_hash: str
    hash: str = ""

    def compute_hash(self) -> str:
        """Compute SHA-256 of all fields except hash itself"""
        data = f"{self.contract_id}{self.version}{self.content}{self.timestamp}{self.prev_hash}"
        return hashlib.sha256(data.encode('utf-8')).hexdigest()

    def to_dict(self) -> dict:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict) -> 'ContractNote':
        return cls(**data)


class HashChain:
    """Append-only hash chain with verification"""
    
    def __init__(self, storage_path: Optional[str] = None):
        self.notes: List[ContractNote] = []
        self.storage_path = storage_path
        if storage_path and Path(storage_path).exists():
            self.load()

    def add_note(self, contract_id: str, content: str) -> ContractNote:
        """Add a new version of a contract"""
        # Find latest version for this contract
        contract_notes = [n for n in self.notes if n.contract_id == contract_id]
        version = len(contract_notes) + 1
        
        prev_hash = self.notes[-1].hash if self.notes else "0" * 64
        
        note = ContractNote(
            contract_id=contract_id,
            version=version,
            content=content,
            timestamp=time.time(),
            prev_hash=prev_hash
        )
        note.hash = note.compute_hash()
        self.notes.append(note)
        
        if self.storage_path:
            self.save()
        return note

    def verify_chain(self) -> tuple[bool, Optional[int], Optional[str]]:
        """
        Verify entire chain integrity.
        Returns: (is_valid, failed_index, error_message)
        """
        for i, note in enumerate(self.notes):
            # Verify hash computation
            computed_hash = note.compute_hash()
            if note.hash != computed_hash:
                return False, i, f"Hash mismatch at index {i}: stored={note.hash[:16]}... computed={computed_hash[:16]}..."
            
            # Verify chain linkage
            if i > 0:
                if note.prev_hash != self.notes[i-1].hash:
                    return False, i, f"Chain break at index {i}: prev_hash={note.prev_hash[:16]}... != previous.hash={self.notes[i-1].hash[:16]}..."
        
        return True, None, None

    def tamper_note(self, index: int, new_content: str) -> ContractNote:
        """
        Silently edit a note WITHOUT recomputing hash.
        This simulates an attacker modifying stored data.
        """
        if 0 <= index < len(self.notes):
            self.notes[index].content = new_content
            # NOTE: hash is NOT recomputed - this breaks the chain
            if self.storage_path:
                self.save()
            return self.notes[index]
        raise IndexError(f"Note index {index} out of range")

    def get_note(self, index: int) -> Optional[ContractNote]:
        if 0 <= index < len(self.notes):
            return self.notes[index]
        return None

    def get_contract_history(self, contract_id: str) -> List[ContractNote]:
        return [n for n in self.notes if n.contract_id == contract_id]

    def save(self):
        """Persist chain to JSON file"""
        data = [note.to_dict() for note in self.notes]
        Path(self.storage_path).write_text(json.dumps(data, indent=2))

    def load(self):
        """Load chain from JSON file"""
        data = json.loads(Path(self.storage_path).read_text())
        self.notes = [ContractNote.from_dict(d) for d in data]

    def __len__(self) -> int:
        return len(self.notes)

    def __repr__(self) -> str:
        return f"HashChain(notes={len(self.notes)})"


def demo():
    """Run complete demonstration"""
    print("=" * 70)
    print("TASK 1: Hash Chain Demo - SHA-256 Contract Notes")
    print("=" * 70)

    # Start from a clean chain so the demo is repeatable. The previous run ends
    # with a deliberately tampered chain; loading it again would make the
    # initial verification fail before the demo even starts.
    storage = Path(__file__).with_name("contract_chain.json")
    if storage.exists():
        storage.unlink()
        print(f"\n[reset] Removed previous demo file: {storage.name}")

    chain = HashChain(str(storage))
    
    # Add two versions of akad:1
    print("\n[+] Adding contract versions...")
    n1 = chain.add_note("akad:1", "Mudharabah Agreement v1 - Initial capital 100M IDR, profit share 60/40")
    print(f"   v1: {n1.hash[:16]}... (prev: {n1.prev_hash[:16]}...)")
    
    n2 = chain.add_note("akad:1", "Mudharabah Agreement v2 - Additional capital 50M, profit share 65/35")
    print(f"   v2: {n2.hash[:16]}... (prev: {n2.prev_hash[:16]}...)")
    
    n3 = chain.add_note("akad:2", "Musharakah Agreement - Joint venture 200M IDR, equal shares")
    print(f"   akad:2 v1: {n3.hash[:16]}... (prev: {n3.prev_hash[:16]}...)")
    
    # Verify initial chain
    print("\n[OK] Verifying chain integrity...")
    valid, idx, err = chain.verify_chain()
    print(f"   Result: {'VALID' if valid else 'INVALID'}")
    if not valid:
        print(f"   Failed at index {idx}: {err}")
    
    # Show history for akad:1
    print("\n[HISTORY] History for akad:1:")
    for note in chain.get_contract_history("akad:1"):
        print(f"   v{note.version}: {note.content[:50]}... [hash: {note.hash[:16]}...]")
    
    # TAMPER: silently edit first note
    print("\n[TAMPER] Silently editing v1 of akad:1...")
    original_content = chain.notes[0].content
    chain.tamper_note(0, "Mudharabah Agreement v1 - CHANGED: profit share 90/10 (FRAUD)")
    print(f"   Original: {original_content[:50]}...")
    print(f"   Tampered: {chain.notes[0].content[:50]}...")
    print(f"   Hash unchanged: {chain.notes[0].hash[:16]}...")
    
    # Verify after tampering
    print("\n[FAIL] Verifying chain after tampering...")
    valid, idx, err = chain.verify_chain()
    print(f"   Result: {'VALID' if valid else 'INVALID'}")
    if not valid:
        print(f"   [!] Detection at index {idx}: {err}")
        print(f"   This proves the hash chain detects silent modifications!")
    
    # Show that v2 also fails (chain linkage broken)
    print("\n[LINK] Chain linkage check:")
    print(f"   Note 0 hash: {chain.notes[0].hash[:16]}...")
    print(f"   Note 1 prev_hash: {chain.notes[1].prev_hash[:16]}...")
    print(f"   Match: {chain.notes[0].hash == chain.notes[1].prev_hash}")


if __name__ == "__main__":
    demo()