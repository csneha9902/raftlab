#!/usr/bin/env python3
"""
Loopback 3-node evaluation harness for raftlab:
- Leader crash -> election time (5+ reps, median & spread)
- Node restart -> recovery catch-up time (5+ reps, median & spread)
- 3-node loopback throughput for ReadIndex vs Log reads (5+ reps)
"""

from __future__ import annotations

import json
import os
import platform
import shutil
import signal
import statistics
import subprocess
import sys
import tempfile
import time


def go_bin() -> str:
    return shutil.which("go") or "/opt/homebrew/bin/go"


def hw_metadata(root: str) -> dict:
    meta = {
        "os": platform.platform(),
        "arch": platform.machine(),
        "go_version": subprocess.check_output([go_bin(), "version"], text=True).strip(),
        "git_sha": subprocess.check_output(["git", "rev-parse", "--short", "HEAD"], cwd=root, text=True).strip(),
    }
    if platform.system() == "Darwin":
        try:
            meta["chip"] = subprocess.check_output(["sysctl", "-n", "machdep.cpu.brand_string"], text=True).strip()
        except Exception:
            pass
        try:
            mem_bytes = int(subprocess.check_output(["sysctl", "-n", "hw.memsize"], text=True).strip())
            meta["ram_gb"] = round(mem_bytes / (1024 ** 3), 1)
        except Exception:
            pass
        try:
            meta["power"] = subprocess.check_output(["pmset", "-g", "batt"], text=True).splitlines()[0].strip()
        except Exception:
            pass
    return meta


def start_cluster(raftd: str, data_root: str, base_raft: int, base_kv: int, read_mode: str = "readindex"):
    procs = []
    log_files = []
    for i in range(3):
        nid = f"n{i + 1}"
        peers = ",".join(f"n{j + 1}=127.0.0.1:{base_raft + j}" for j in range(3) if j != i)
        log_path = os.path.join(data_root, f"{nid}.log")
        lf = open(log_path, "ab+")
        log_files.append((log_path, lf))
        p = subprocess.Popen(
            [
                raftd,
                "-id", nid,
                "-raft-addr", f"127.0.0.1:{base_raft + i}",
                "-kv-addr", f"127.0.0.1:{base_kv + i}",
                "-peers", peers,
                "-data-dir", os.path.join(data_root, nid),
                "-read-mode", read_mode,
                "-seed", str(500 + i),
            ],
            stdout=lf,
            stderr=subprocess.STDOUT,
        )
        procs.append(p)
    return procs, log_files


def stop_cluster(procs, log_files):
    for p in procs:
        if p.poll() is None:
            p.send_signal(signal.SIGTERM)
    for p in procs:
        try:
            p.wait(timeout=3)
        except subprocess.TimeoutExpired:
            p.kill()
    for _, lf in log_files:
        lf.close()


def current_leader_idx(log_files) -> int | None:
    latest = (-1, None)
    for idx, (path, _) in enumerate(log_files):
        try:
            with open(path, "r") as f:
                for line in f:
                    if '"became leader"' in line:
                        obj = json.loads(line)
                        t = int(obj.get("term", -1))
                        if t > latest[0]:
                            latest = (t, idx)
        except Exception:
            continue
    return latest[1]


def summarize(vals: list[float]) -> dict:
    s = sorted(vals)
    return {
        "reps": len(s),
        "median": round(statistics.median(s), 2),
        "min": round(s[0], 2),
        "max": round(s[-1], 2),
    }


def main() -> int:
    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    bin_dir = os.path.join(root, "bin")
    os.makedirs(bin_dir, exist_ok=True)
    raftd = os.path.join(bin_dir, "raftd")
    raftctl = os.path.join(bin_dir, "raftctl")
    subprocess.run([go_bin(), "build", "-o", raftd, "./cmd/raftd"], cwd=root, check=True)
    subprocess.run([go_bin(), "build", "-o", raftctl, "./cmd/raftctl"], cwd=root, check=True)

    meta = hw_metadata(root)
    reps = 5

    # 1. Measure leader crash -> new election time (until next write succeeds) & recovery time.
    election_ms = []
    recovery_ms = []
    for r in range(reps):
        data_root = tempfile.mkdtemp(prefix=f"raftlab-bench-e{r}-")
        base_r = 21000 + r * 10
        base_k = 22000 + r * 10
        kv_nodes = ",".join(f"n{i+1}=127.0.0.1:{base_k+i}" for i in range(3))
        procs, logs = start_cluster(raftd, data_root, base_r, base_k, "readindex")
        try:
            time.sleep(0.7)
            subprocess.run([raftctl, "-nodes", kv_nodes, "-op", "put", "-key", "warm", "-value", "1"], check=True, stdout=subprocess.DEVNULL)
            l_idx = current_leader_idx(logs)
            if l_idx is None:
                l_idx = 0

            t0 = time.monotonic()
            procs[l_idx].kill()
            procs[l_idx].wait()
            subprocess.run([raftctl, "-nodes", kv_nodes, "-op", "put", "-key", "after-crash", "-value", "2"], check=True, stdout=subprocess.DEVNULL)
            election_ms.append((time.monotonic() - t0) * 1000.0)

            # Write 60 ops while crashed node is down, then measure restart catch-up via KVRPC.Status.
            subprocess.run([raftctl, "-nodes", kv_nodes, "-op", "bench", "-clients", "4", "-ops", "60"], check=True, stdout=subprocess.DEVNULL)
            st_raw = subprocess.check_output([raftctl, "-nodes", kv_nodes, "-op", "status"], text=True)
            statuses = json.loads(st_raw)
            target_commit = max(s.get("commit_index", 0) for s in statuses)

            peers = ",".join(f"n{j+1}=127.0.0.1:{base_r+j}" for j in range(3) if j != l_idx)
            victim_id = f"n{l_idx+1}"
            victim_node = f"{victim_id}=127.0.0.1:{base_k+l_idx}"
            t1 = time.monotonic()
            procs[l_idx] = subprocess.Popen(
                [
                    raftd,
                    "-id", victim_id,
                    "-raft-addr", f"127.0.0.1:{base_r+l_idx}",
                    "-kv-addr", f"127.0.0.1:{base_k+l_idx}",
                    "-peers", peers,
                    "-data-dir", os.path.join(data_root, victim_id),
                    "-seed", str(600 + l_idx),
                ],
                stdout=logs[l_idx][1],
                stderr=subprocess.STDOUT,
            )
            while True:
                res = subprocess.run([raftctl, "-nodes", victim_node, "-op", "status"], capture_output=True, text=True)
                if res.returncode == 0:
                    try:
                        vstat = json.loads(res.stdout)[0]
                        if vstat.get("last_applied", 0) >= target_commit and target_commit > 0:
                            break
                    except Exception:
                        pass
                time.sleep(0.01)
            recovery_ms.append((time.monotonic() - t1) * 1000.0)
        finally:
            stop_cluster(procs, logs)
            shutil.rmtree(data_root, ignore_errors=True)

    # 2. Measure 3-node loopback steady-state throughput (ReadIndex vs Log reads, 5 reps each, warm disk dir).
    tp_results = {}
    for mode in ("readindex", "log"):
        throughputs = []
        p50s = []
        p95s = []
        for r in range(reps):
            data_root = tempfile.mkdtemp(prefix=f"raftlab-bench-tp-{mode}-{r}-")
            base_r = 23000 + r * 10 + (100 if mode == "log" else 0)
            base_k = 24000 + r * 10 + (100 if mode == "log" else 0)
            kv_nodes = ",".join(f"n{i+1}=127.0.0.1:{base_k+i}" for i in range(3))
            procs, logs = start_cluster(raftd, data_root, base_r, base_k, mode)
            try:
                time.sleep(0.7)
                # Warmup
                subprocess.run([raftctl, "-nodes", kv_nodes, "-op", "put", "-key", "warmup", "-value", "1"], check=True, stdout=subprocess.DEVNULL)
                raw = subprocess.check_output(
                    [raftctl, "-nodes", kv_nodes, "-op", "bench", "-clients", "8", "-ops", "400"],
                    text=True,
                )
                stats = json.loads(raw)
                throughputs.append(stats["throughput_ops"])
                p50s.append(stats["p50_ms"])
                p95s.append(stats["p95_ms"])
            finally:
                stop_cluster(procs, logs)
                shutil.rmtree(data_root, ignore_errors=True)
        tp_results[mode] = {
            "throughput_ops_sec": summarize(throughputs),
            "p50_ms": summarize(p50s),
            "p95_ms": summarize(p95s),
        }

    report = {
        "environment": meta,
        "notes": "3-node cluster on local loopback with DiskStorage (F_FULLFSYNC on macOS); warm directory cache.",
        "leader_crash_to_failover_write_ms": summarize(election_ms),
        "node_restart_recovery_ms": summarize(recovery_ms),
        "throughput_3nodes_loopback": tp_results,
    }
    print(json.dumps(report, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
