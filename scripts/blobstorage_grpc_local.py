#!/usr/bin/env python3
"""Run paired BlobStorage gRPC measurements and leader loss on loopback."""

import argparse
from pathlib import Path
import subprocess
import tempfile
import time


def run(directory, args, mode):
    root = directory / "cluster"
    subprocess.run([args.binary, "init", root], check=True, timeout=15)
    processes = {}
    driver = None
    report = directory / "load.log"
    try:
        for member in (1, 2, 3):
            command = [args.binary, "serve", root, str(member),
                       "--rpc-workers", str(args.clients), "--no-auto-gc"]
            if mode in ("single", "fault-single"):
                command.append("--no-replica-batch")
            with (directory / f"member-{member}.log").open("wb") as log:
                processes[member] = subprocess.Popen(command, stdout=log, stderr=log)

        command = [args.driver, root, str(args.clients), str(args.warmup), str(args.seconds)]
        marker = directory / "kill-leader"
        if mode.startswith("fault-"):
            command.append(marker)
        with report.open("wb") as log:
            driver = subprocess.Popen(command, stdout=log, stderr=log)

        if mode.startswith("fault-"):
            deadline = time.monotonic() + args.warmup + args.seconds + 45
            while not marker.exists():
                if driver.poll() is not None or time.monotonic() >= deadline:
                    raise RuntimeError("load did not signal leader loss")
                time.sleep(0.002)
            member = int(marker.read_text())
            victim = processes[member]
            if victim.poll() is not None:
                raise RuntimeError(f"member {member} exited before SIGKILL")
            victim.kill()
            victim.wait(timeout=10)
            print(f"killed member={member}", flush=True)

        status = driver.wait(timeout=args.warmup + args.seconds + 300)
        if status != 0:
            raise RuntimeError(f"load failed with status {status}")
        for member, process in processes.items():
            if process.poll() is not None and (not marker.exists() or member != int(marker.read_text())):
                raise RuntimeError(f"member {member} exited during load")
    finally:
        children = list(processes.values()) + ([driver] if driver else [])
        for child in children:
            if child.poll() is None:
                child.kill()
        for child in children:
            child.wait(timeout=10)
        if report.exists():
            print(report.read_text(), end="", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=Path("target/release/fusedb"))
    parser.add_argument("--driver", type=Path, default=Path("target/release/examples/blobstorage_grpc_load"))
    parser.add_argument("--output", type=Path, required=True, help="existing scratch parent for fresh per-run directories")
    parser.add_argument("--clients", type=int, choices=range(1, 17), default=16)
    parser.add_argument("--warmup", type=int, default=2)
    parser.add_argument("--seconds", type=int, default=8)
    parser.add_argument("modes", nargs="*", default=["single", "batch", "batch", "single", "fault-single", "fault-batch"])
    args = parser.parse_args()
    for mode in args.modes:
        if mode not in {"single", "batch", "fault-single", "fault-batch"}:
            parser.error(f"unknown mode {mode!r}")
    for mode in args.modes:
        directory = Path(tempfile.mkdtemp(prefix=f"{mode}-", dir=args.output))
        print(f"mode={mode} directory={directory}", flush=True)
        run(directory, args, mode)


if __name__ == "__main__":
    main()
