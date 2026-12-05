#!/usr/bin/env python3
"""
Master runner for all 6 tasks.
Run individual tasks or the full pipeline.
"""

import subprocess
import sys
import os
import time
from pathlib import Path

BASE_DIR = Path(__file__).parent

def run_cmd(cmd, cwd=None, description=""):
    """Run a command and return success status"""
    print(f"\n{'='*60}")
    print(f"🚀 {description or cmd}")
    print(f"{'='*60}")
    try:
        result = subprocess.run(cmd, shell=True, cwd=cwd or BASE_DIR, check=True)
        print(f"✅ Success")
        return True
    except subprocess.CalledProcessError as e:
        print(f"❌ Failed with exit code {e.returncode}")
        return False

def task1_hashchain():
    """Task 1: Hash Chain + immudb"""
    print("\n" + "🔐 TASK 1: Hash Chain + immudb".center(60, "="))
    
    # Python hash chain demo
    run_cmd("python task1-hashchain/hash_chain.py", description="Hash Chain Demo")
    
    # Start immudb
    run_cmd("docker-compose -f task1-hashchain/docker-compose.immudb.yml up -d", description="Start immudb")
    
    # Wait for health
    time.sleep(5)
    for i in range(30):
        result = subprocess.run(
            "docker-compose -f task1-hashchain/docker-compose.immudb.yml exec -T immudb immugw health",
            shell=True, capture_output=True
        )
        if b"ok" in result.stdout:
            print("✅ immudb healthy")
            break
        time.sleep(2)
    
    # Run immudb client
    run_cmd("python task1-hashchain/immudb_client.py", description="immudb Client Demo")
    
    print("\n✅ Task 1 complete!")

def task2_5dbs():
    """Task 2: 5 Databases + Data Generation"""
    print("\n" + "🐘 TASK 2: 5 Databases + Data Gen".center(60, "="))
    
    # Start all databases
    run_cmd("docker-compose -f task2-5dbs/docker-compose.dbs.yml --profile all up -d", 
            description="Start all 5 databases")
    
    # Wait for health
    print("Waiting for databases to be healthy...")
    time.sleep(30)
    
    # Generate data (smaller set for quick test)
    run_cmd("python task2-5dbs/generate_data.py --accounts 1000 --transactions 10000 --output ./test_data",
            description="Generate test data")
    
    print("\n✅ Task 2 infrastructure ready!")

def task3_benchmark():
    """Task 3: Benchmark Framework"""
    print("\n" + "⚡ TASK 3: Benchmark".center(60, "="))
    
    # Run benchmark (requires databases running)
    run_cmd("python task3-benchmark/benchmark.py --warmup 10 --runs 50 --output benchmark_results.json",
            description="Run benchmark (quick mode)")
    
    print("\n✅ Task 3 complete!")

def task4_polyglot():
    """Task 4: Polyglot Design"""
    print("\n" + "🏦 TASK 4: Polyglot Design".center(60, "="))
    
    design_file = BASE_DIR / "task4-polyglot" / "POLYGLOT_DESIGN.md"
    if design_file.exists():
        print(f"📄 Design document: {design_file}")
        print("✅ Task 4 design document exists")
    else:
        print("❌ Design document not found")
    
    # Show rebuild scripts
    scripts = [
        "task4-polyglot/rebuild_redis.sh",
        "task4-polyglot/rebuild_clickhouse.sh",
        "task4-polyglot/rebuild_opensearch.sh",
        "task4-polyglot/rebuild_scylla.sh"
    ]
    for s in scripts:
        f = BASE_DIR / s
        if f.exists():
            print(f"  📜 {s}")
    
    print("\n✅ Task 4 assets ready!")

def task5_notes():
    """Task 5: Reading Notes"""
    print("\n" + "📚 TASK 5: Reading Notes".center(60, "="))
    
    notes = [
        "task5-notes/KLEPPMANN_CH3_STORAGE.md",
        "task5-notes/KLEPPMANN_CH6_REPLICATION.md",
        "task5-notes/DIST_SYSTEMS_P7_REPLICATION.md"
    ]
    for n in notes:
        f = BASE_DIR / n
        if f.exists():
            print(f"  📄 {n} ({f.stat().st_size} bytes)")
        else:
            print(f"  ❌ {n} missing")
    
    print("\n✅ Task 5 notes available!")

def task6_midterm():
    """Task 6: Midterm Project"""
    print("\n" + "🚀 TASK 6: Midterm Project".center(60, "="))
    
    midterm_dir = BASE_DIR / "task6-midterm"
    if midterm_dir.exists():
        print(f"📁 Midterm project: {midterm_dir}")
        # Check key files
        key_files = [
            "docker-compose.yml",
            "api/main.py",
            "dashboard/dashboards/islamic-bank-overview.json",
            "bench/benchmark.js",
            "docs/POLYGLOT_DESIGN.md",
            "docs/P08_CHECKLIST.md",
            "README.md"
        ]
        for f in key_files:
            path = midterm_dir / f
            status = "✅" if path.exists() else "❌"
            print(f"  {status} {f}")
    else:
        print("❌ Midterm directory not found")
    
    print("\n✅ Task 6 scaffold ready!")

def main():
    import argparse
    parser = argparse.ArgumentParser(description="Run Islamic Bank Lab Tasks")
    parser.add_argument("task", nargs="?", choices=["1", "2", "3", "4", "5", "6", "all"], 
                       default="all", help="Task to run")
    parser.add_argument("--quick", action="store_true", help="Run quick versions")
    args = parser.parse_args()
    
    print("="*60)
    print("ISLAMIC DIGITAL BANK - LAB TASKS")
    print("="*60)
    
    tasks = {
        "1": task1_hashchain,
        "2": task2_5dbs,
        "3": task3_benchmark,
        "4": task4_polyglot,
        "5": task5_notes,
        "6": task6_midterm
    }
    
    if args.task == "all":
        for num, func in tasks.items():
            try:
                func()
            except Exception as e:
                print(f"❌ Task {num} failed: {e}")
    else:
        tasks[args.task]()
    
    print("\n" + "="*60)
    print("ALL TASKS COMPLETE")
    print("="*60)

if __name__ == "__main__":
    main()