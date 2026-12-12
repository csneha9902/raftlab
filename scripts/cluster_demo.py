#!/usr/bin/env python3
"""One-command 3-to-5 node real-network RaftKV demo cluster with live failover."""

from __future__ import annotations

import argparse
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import time


def build_binaries(root: str) -> tuple[str, str]:
    go_bin = shutil.which("go") or "/opt/homebrew/bin/go"
    bin_dir = os.path.join(root, "bin")
    os.makedirs(bin_dir, exist_ok=True)
    raftd = os.path.join(bin_dir, "raftd")
    raftctl = os.path.join(bin_dir, "raftctl")
    subprocess.run([go_bin, "build", "-o", raftd, "./cmd/raftd"], cwd=root, check=True)
    subprocess.run([go_bin, "build", "-o", raftctl, "./cmd/raftctl"], cwd=root, check=True)
    return raftd, raftctl


def start_node(raftd: str, idx: int, count: int, base_raft: int, base_kv: int, data_root: str) -> subprocess.Popen:
    nid = f"n{idx + 1}"
    raft_addr = f"127.0.0.1:{base_raft + idx}"
    kv_addr = f"127.0.0.1:{base_kv + idx}"
    peers = ",".join(
        f"n{j + 1}=127.0.0.1:{base_raft + j}" for j in range(count) if j != idx
    )
    data_dir = os.path.join(data_root, nid)
    log_path = os.path.join(data_root, f"{nid}.log")
    log_f = open(log_path, "ab")
    return subprocess.Popen(
        [
            raftd,
            "-id", nid,
            "-raft-addr", raft_addr,
            "-kv-addr", kv_addr,
            "-peers", peers,
            "-data-dir", data_dir,
            "-seed", str(100 + idx),
        ],
        stdout=log_f,
        stderr=subprocess.STDOUT,
    )


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--nodes", type=int, default=3, choices=[3, 5])
    parser.add_argument("--base-raft-port", type=int, default=19001)
    parser.add_argument("--base-kv-port", type=int, default=19101)
    args = parser.parse_args()

    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    raftd, raftctl = build_binaries(root)
    data_root = tempfile.mkdtemp(prefix="raftlab-cluster-")
    procs: list[subprocess.Popen] = []

    kv_nodes = ",".join(
        f"n{i + 1}=127.0.0.1:{args.base_kv_port + i}" for i in range(args.nodes)
    )

    try:
        print(f"[cluster] starting {args.nodes}-node cluster in {data_root}")
        for i in range(args.nodes):
            procs.append(start_node(raftd, i, args.nodes, args.base_raft_port, args.base_kv_port, data_root))

        time.sleep(0.8)
        subprocess.run([raftctl, "-nodes", kv_nodes, "-op", "put", "-key", "greeting", "-value", "hello"], check=True)
        subprocess.run([raftctl, "-nodes", kv_nodes, "-op", "append", "-key", "greeting", "-value", "-raft"], check=True)
        out = subprocess.check_output([raftctl, "-nodes", kv_nodes, "-op", "get", "-key", "greeting"], text=True)
        print(f"[cluster] before failover: {out.strip()}")

        print("[cluster] killing n1 (SIGKILL) to demonstrate failover...")
        procs[0].kill()
        procs[0].wait()

        time.sleep(0.6)
        subprocess.run([raftctl, "-nodes", kv_nodes, "-op", "append", "-key", "greeting", "-value", "-survives"], check=True)
        out2 = subprocess.check_output([raftctl, "-nodes", kv_nodes, "-op", "get", "-key", "greeting"], text=True)
        print(f"[cluster] during n1 outage: {out2.strip()}")

        print("[cluster] restarting n1 from durable disk state...")
        procs[0] = start_node(raftd, 0, args.nodes, args.base_raft_port, args.base_kv_port, data_root)
        time.sleep(0.6)
        out3 = subprocess.check_output([raftctl, "-nodes", kv_nodes, "-op", "get", "-key", "greeting"], text=True)
        print(f"[cluster] after n1 recovery: {out3.strip()}")
        return 0
    finally:
        for p in procs:
            if p.poll() is None:
                p.send_signal(signal.SIGTERM)
        for p in procs:
            try:
                p.wait(timeout=3)
            except subprocess.TimeoutExpired:
                p.kill()
        shutil.rmtree(data_root, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())
