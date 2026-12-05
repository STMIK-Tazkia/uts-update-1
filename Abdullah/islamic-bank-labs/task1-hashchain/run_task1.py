#!/usr/bin/env python3
"""
Task 1 Runner - Windows Compatible
Runs hash chain demo + immudb demo
"""

import subprocess
import sys
import time
import os
from pathlib import Path

SCRIPT_DIR = Path(__file__).parent
os.chdir(SCRIPT_DIR)

def run_cmd(cmd, description=""):
    print(f"\n{'='*60}")
    print(f"🚀 {description or cmd}")
    print(f"{'='*60}")
    try:
        result = subprocess.run(cmd, shell=True, check=True)
        print("✅ Success")
        return True
    except subprocess.CalledProcessError as e:
        print(f"❌ Failed: {e}")
        return False

def main():
    print("="*60)
    print("TASK 1: Hash Chain + immudb")
    print("="*60)
    
    # Step 1: Python hash chain demo
    print("\n>>> Step 1: Custom SHA-256 Hash Chain Demo")
    run_cmd(f"{sys.executable} hash_chain.py", "Hash Chain Demo")
    
    # Step 2: Start immudb
    print("\n>>> Step 2: Starting immudb...")
    run_cmd("docker-compose -f docker-compose.immudb.yml up -d", "Start immudb")
    
    print(">>> Waiting for immudb to be healthy...")
    for i in range(30):
        result = subprocess.run(
            "docker-compose -f docker-compose.immudb.yml exec -T immudb immugw health",
            shell=True, capture_output=True
        )
        if result.returncode == 0 and b"ok" in result.stdout:
            print("✅ immudb is healthy")
            break
        print(f"   Waiting... ({i+1}/30)")
        time.sleep(2)
    else:
        print("⚠️  immudb health check timed out, continuing anyway...")
    
    # Step 3: Run immudb client demo
    print("\n>>> Step 3: Running immudb Client Demo")
    run_cmd(f"{sys.executable} immudb_client.py", "immudb Client Demo")
    
    print("\n" + "="*60)
    print("TASK 1 COMPLETE")
    print("="*60)
    print("""
To stop immudb:
  docker-compose -f docker-compose.immudb.yml down

To access immudb admin UI:
  http://localhost:8080 (user: immudb, pass: immudb)
""")

if __name__ == "__main__":
    main()