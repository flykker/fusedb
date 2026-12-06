#!/usr/bin/env python3
"""Run KV gRPC load and failover against a fresh three-process FuseDB group."""

import argparse
import ast
import math
import os
from pathlib import Path
import re
import socket
import subprocess
import time


def wait_for(probe, message, timeout=15):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = probe()
        if result:
            return result
        time.sleep(0.05)
    raise RuntimeError(message)


class Cluster:
    def __init__(self, binary, directory):
        self.binary = binary
        self.directory = directory
        self.root = directory / "cluster"
        self.members = {}
        self.control = directory / "control"
        self.load = None
        self.run("init")

    def run(self, command, *args, check=True, text=True):
        return subprocess.run(
            [self.binary, command, self.root, *map(str, args)],
            capture_output=True,
            text=text,
            timeout=20,
            check=check,
        )

    def start(self, member, endpoint=None, snapshots=0, automatic_gc=True, journal=False):
        assert member not in self.members
        args = [self.binary, "serve", self.root, str(member)]
        if not automatic_gc:
            args.append("--no-auto-gc")
        if endpoint:
            args += ["--kv", endpoint, "100", "--kv-split", "kvbench/m", "101"]
            args += ["--kv-quorum-journal"] if journal else ["--kv-snapshot-entries", str(snapshots)]
        with (self.directory / f"member-{member}.log").open("ab") as log:
            self.members[member] = subprocess.Popen(args, stdout=log, stderr=log)

    def stop(self, member):
        process = self.members.pop(member)
        if process.poll() is not None:
            raise RuntimeError(f"member {member} exited early with {process.returncode}")
        process.kill()
        process.wait(timeout=5)

    def close(self):
        children = list(self.members.values()) + ([self.load] if self.load else [])
        for child in children:
            if child.poll() is None:
                child.kill()
        for child in children:
            child.wait(timeout=5)

    def leader(self):
        names = ["One", "Two", "Three"]

        def probe():
            for member, process in self.members.items():
                if process.poll() is not None:
                    raise RuntimeError(f"member {member} exited with {process.returncode}")
                status = self.run("status", member, check=False).stdout
                if f"leader: Some({names[member - 1]})" in status:
                    return member
            return None

        return wait_for(probe, "no Raft leader")

    def phase(self, name, endpoint):
        temporary = self.control.with_suffix(".tmp")
        temporary.write_text(f"{name} {endpoint}\n")
        os.replace(temporary, self.control)

    def metrics(self, name):
        for member in self.members:
            result = self.run("metrics", member, check=False)
            if result.returncode:
                raise RuntimeError(f"metrics on member {member}: {result.stderr}")
            (self.directory / f"{name}-metrics-{member}.txt").write_text(result.stdout)

    def measure(self, driver, run_id, clients, name, endpoint):
        assert not self.load or self.load.poll() is not None
        self.phase(name, endpoint)
        path = self.directory / f"{name}.log"
        with path.open("wb") as log:
            self.load = subprocess.Popen(
                [driver, self.control, str(run_id), str(clients), "180"],
                stdout=log,
                stderr=log,
            )
        self.wait_for_log(path, "ready ", 40)
        return path

    def wait_for_log(self, path, marker, timeout=15):
        def probe():
            text = path.read_text()
            if self.load.poll() is not None:
                raise RuntimeError(f"driver exited before {marker!r}\n{text}")
            return marker in text

        wait_for(probe, f"driver did not report {marker!r}", timeout)

    def finish(self, path, endpoint):
        self.phase("stop", endpoint)
        try:
            status = self.load.wait(timeout=300)
        finally:
            text = path.read_text()
            print(text, end="", flush=True)
        if status != 0:
            raise RuntimeError(f"driver exited with {status}")
        return text


def endpoints():
    # Hold both reservations simultaneously so the ports are distinct.
    with socket.socket() as old, socket.socket() as new:
        for sock in (old, new):
            sock.bind(("127.0.0.1", 0))
        return [f"127.0.0.1:{sock.getsockname()[1]}" for sock in (old, new)]


def start_all(cluster):
    for member in (1, 2, 3):
        cluster.start(member)
    return cluster.leader()


def compacted(cluster, leader):
    # BlobStorage read at journal key 1. The workload wrote an anchor there
    # before load, so absence on the leader proves the checkpoint retired it.
    result = cluster.run("get", leader, 100, 1, check=False, text=False)
    if result.returncode == 0:
        return False
    if b"blob not found" in result.stderr:
        return True
    raise RuntimeError(f"journal probe on member {leader}: {result.stderr!r}")


def report_metrics(cluster, acknowledged):
    names = ("vdisk_sync_data", "kv_checkpoint_capture", "kv_checkpoint_pack",
             "kv_checkpoint_stage", "kv_checkpoint_publish", "kv_shard_queue",
             "raft_queue", "raft_checkpoint", "raft_read_index", "peer_store_rpc")
    histograms = {name: [0] * 32 for name in names}
    for member in cluster.members:
        def read(phase):
            text = (cluster.directory / f"{phase}-metrics-{member}.txt").read_text()
            return dict(ast.literal_eval(text.split("latency: ", 1)[1].split(", failures:", 1)[0]))

        before, after = read("before"), read("after")
        for name, buckets in histograms.items():
            for i, (start, end) in enumerate(zip(before.get(name, buckets), after.get(name, buckets))):
                buckets[i] += end - start
    print(f"vdisk_syncs_per_ack_txn={sum(histograms['vdisk_sync_data']) / acknowledged:.3f}", flush=True)
    for name, buckets in histograms.items():
        count = sum(buckets)
        if count:
            rank = math.ceil(count * 0.99)
            for i, entries in enumerate(buckets):
                rank -= entries
                if rank <= 0:
                    upper = (1 << i) if i != 31 else "unbounded"
                    print(f"stage={name} samples={count} p99_bucket_upper_us={upper}", flush=True)
                    break


def maintenance(cluster, driver, clients, seconds, name, snapshots):
    leader = start_all(cluster)
    owner = next(member for member in cluster.members if member != leader)
    old, _ = endpoints()
    cluster.stop(owner)
    cluster.start(owner, old, snapshots)
    cluster.metrics("before")
    path = cluster.measure(driver, 1, clients, name, old)
    time.sleep(seconds)
    after = cluster.leader()
    before_verification = compacted(cluster, after)
    cluster.metrics("after")
    text = cluster.finish(path, old)
    summary = re.search(rf"^summary phase={name} duration_s=([\d.]+) ", text, re.M)
    writes = re.search(rf"^op phase={name} op=txn ok=(\d+) ", text, re.M)
    if summary is None or writes is None or not int(writes[1]):
        raise RuntimeError("no acknowledged transactions in maintenance phase")
    acknowledged = int(writes[1])
    print(f"ack_txn_per_s={acknowledged / float(summary[1]):.3f}", flush=True)
    report_metrics(cluster, acknowledged)
    print(f"maintenance={name} journal_key_1_retired={before_verification}", flush=True)
    if before_verification != (snapshots != 0):
        raise RuntimeError("checkpoint/compaction did not match the benchmark mode")


def check_recovery(text, phase):
    for operation in ("get", "range", "txn"):
        pattern = rf"^op phase={phase} op={operation} .*first_ok_ms=([\d.]+) "
        if not re.search(pattern, text, re.M):
            raise RuntimeError(f"no successful {operation} observed in {phase}")


def faults(cluster, driver, clients, seconds, journal=False):
    initial = start_all(cluster)
    owner = next(member for member in cluster.members if member != initial)
    old, new = endpoints()
    cluster.stop(owner)
    cluster.start(owner, old, 32, journal=journal)
    path = cluster.measure(driver, 1, clients, "baseline", old)
    time.sleep(seconds)
    cluster.metrics("before-leader-loss")
    leader = cluster.leader()
    if leader == owner:
        raise RuntimeError("KV owner became Raft leader before the independent leader-loss test")
    cluster.stop(leader)
    cluster.phase("leader-loss", old)
    cluster.wait_for_log(path, "phase leader-loss ")
    elected = cluster.leader()
    print(f"leader stopped={leader} elected={elected} kv_owner={owner}", flush=True)
    time.sleep(seconds)
    cluster.metrics("after-leader-loss")
    cluster.start(leader)
    cluster.phase("catchup", old)
    cluster.wait_for_log(path, "phase catchup ")
    time.sleep(seconds)
    cluster.metrics("before-owner-loss")

    replacement = next(member for member in cluster.members if member not in (owner, elected))
    cluster.stop(owner)
    cluster.phase("owner-loss", new)
    cluster.wait_for_log(path, "phase owner-loss ")
    # Impose a known interval without an owner, then measure the replay and
    # client reconnection within the same phase.
    time.sleep(0.75)
    cluster.stop(replacement)
    cluster.start(replacement, new, 32, journal=journal)
    cluster.start(owner)
    print(f"owner stopped={owner} replacement={replacement} endpoint={new}", flush=True)
    time.sleep(seconds)
    cluster.metrics("after-owner-loss")
    text = cluster.finish(path, new)
    check_recovery(text, "leader-loss")
    check_recovery(text, "owner-loss")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path, help="new directory for disks, logs and metrics")
    parser.add_argument("--bin-dir", type=Path, default=Path("target/release"))
    parser.add_argument("--clients", type=int, default=16)
    parser.add_argument("--seconds", type=int, default=12, help="duration per healthy phase")
    parser.add_argument("--order", choices=("off-first", "on-first"), default="off-first")
    parser.add_argument("--server", type=Path, help="override the fusedb server binary")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--maintenance-only", action="store_true", help="skip the separate failover run")
    mode.add_argument("--faults-only", action="store_true", help="skip the checkpoint comparison")
    parser.add_argument("--kv-quorum-journal", action="store_true", help="use the direct journal in the failover run")
    args = parser.parse_args()
    if not 1 <= args.clients <= 256 or not 4 <= args.seconds <= 30:
        parser.error("clients must be 1..256 and seconds 4..30")
    if args.kv_quorum_journal and not args.faults_only:
        parser.error("--kv-quorum-journal requires --faults-only (no checkpoint support)")
    binary = args.server.resolve() if args.server else args.bin_dir.resolve() / "fusedb"
    driver = args.bin_dir.resolve() / "examples" / "kv_grpc_load"
    if not binary.is_file() or not driver.is_file():
        parser.error("build fusedb and the kv_grpc_load example first")
    scenarios = [] if args.faults_only else [("maintenance-off", 0), ("maintenance-on", 16)]
    if args.order == "on-first":
        scenarios.reverse()
    args.directory.mkdir()
    if not args.maintenance_only:
        scenarios.append(("faults", None))
    for name, snapshots in scenarios:
        directory = args.directory.resolve() / name
        directory.mkdir()
        cluster = Cluster(binary, directory)
        try:
            if snapshots is None:
                faults(cluster, driver, args.clients, args.seconds, journal=args.kv_quorum_journal)
            else:
                maintenance(cluster, driver, args.clients, args.seconds, name, snapshots)
        finally:
            cluster.close()


if __name__ == "__main__":
    main()
