#!/usr/bin/env python3
"""Scripted terminal walkthrough recorded into demo.cast via asciinema."""

from __future__ import annotations

import os
import subprocess
import sys
import time


def run_step(title: str, cmd: list[str], env: dict[str, str]) -> None:
    print(f"\n\033[1;36m=== {title} ===\033[0m")
    print(f"\033[1;33m$ {' '.join(cmd)}\033[0m", flush=True)
    time.sleep(0.5)
    subprocess.run(cmd, env=env, check=True)
    time.sleep(0.8)


def main() -> int:
    env = os.environ.copy()
    env["PATH"] = f"/opt/homebrew/bin:{env.get('PATH', '')}"

    run_step("1. Repository Overview & Commit History", ["git", "log", "--oneline", "-n", "10"], env)
    run_step(
        "2. Raft Core, Figure 8 & Disk Crash-Point Tests (-race)",
        ["go", "test", "-race", "-v", "-count=1", "./pkg/storage", "./pkg/raft", "./pkg/kv", "./pkg/transport"],
        env,
    )
    run_step(
        "3. Seeded Chaos Matrix + Porcupine Linearizability (25 runs/scenario, -race)",
        ["go", "test", "-race", "-v", "-count=1", "./pkg/chaos", "-runs=25"],
        env,
    )
    run_step(
        "4. Real-Network 3-Node TCP Cluster Failover & Disk Recovery",
        ["python3", "scripts/cluster_demo.py", "--nodes", "3"],
        env,
    )
    run_step(
        "5. Real-Network 5-Node TCP Cluster Failover & Disk Recovery",
        ["python3", "scripts/cluster_demo.py", "--nodes", "5"],
        env,
    )
    run_step(
        "6. Static Analysis & Secret Scan",
        ["golangci-lint", "run", "./..."],
        env,
    )
    run_step(
        "7. Secret Scan (gitleaks)",
        ["gitleaks", "detect", "--no-banner", "--source", "."],
        env,
    )
    print("\n\033[1;32mAll demo checks passed.\033[0m")
    return 0


if __name__ == "__main__":
    sys.exit(main())
