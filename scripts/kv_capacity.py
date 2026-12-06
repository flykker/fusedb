#!/usr/bin/env python3
"""Check KV compaction and recovery with one or several static ranges."""

import argparse
from pathlib import Path
import re
import stat
import subprocess
import time

from kv_grpc_local import Cluster, endpoints, wait_for


TABLET = 100
THRESHOLD = 16
KEYS_PER_MIB = 16
MIB_PER_SHARD = 80


def allocated_bytes(root):
    total = 0
    for path in root.rglob("*"):
        try:
            info = path.stat()
        except FileNotFoundError:
            # Segment GC may unlink a file during the walk.
            continue
        if stat.S_ISREG(info.st_mode):
            total += info.st_blocks * 512
    return total


def inspect(driver, cluster, shard):
    result = subprocess.run([driver, "inspect", cluster.root, str(shard)],
                            capture_output=True, text=True, timeout=30, check=True)
    return dict(field.split("=") for field in result.stdout.split())


def churn(binary, driver, directory, mib, rounds):
    cluster = Cluster(binary, directory)
    old, new = endpoints()
    keys = mib * KEYS_PER_MIB

    def start_owner(member, endpoint, entries):
        with (directory / f"member-{member}.log").open("ab") as log:
            cluster.members[member] = subprocess.Popen(
                [binary, "serve", cluster.root, str(member), "--no-auto-gc", "--kv", endpoint, str(TABLET),
                 "--kv-snapshot-entries", str(entries)], stdout=log, stderr=log,
            )

    def load(mode, endpoint, round_number):
        subprocess.run([driver, mode, endpoint, str(keys), str(round_number)],
                       check=True, timeout=1800)

    def settled(expected_head):
        state = inspect(driver, cluster, TABLET)
        if (int(state["head"]) == expected_head and state["format"] == "disk"
                and state["retired"] == "true" and expected_head - int(state["snapshot"]) < THRESHOLD):
            return state
        return None

    def collect_retired():
        leader = cluster.leader()
        count = 0
        for member in cluster.members:
            cursor = []
            while True:
                reply = cluster.run("gc", leader, member, *cursor).stdout.strip()
                page = re.fullmatch(r"GarbageCollected \{ processed: (\d+), next: (None|Some\((\d+)\)) \}", reply)
                if page is None:
                    raise RuntimeError(f"unexpected GC response for member {member}: {reply}")
                if member == leader:
                    count += int(page[1])
                if page[3] is None:
                    break
                cursor = [page[3]]
        return count

    try:
        cluster.start(2, automatic_gc=False)
        cluster.start(3, automatic_gc=False)
        start_owner(1, old, THRESHOLD)
        for round_number in range(rounds + 1):
            load("churn", old, round_number)
            head = (round_number + 1) * mib
            state = wait_for(lambda: settled(head), f"checkpoint lag at round {round_number}", 120)
            before_gc = allocated_bytes(cluster.root)
            retired_ids = collect_retired()
            print(f"round={round_number} head={head} checkpoint={state['snapshot']} "
                  f"tail={head - int(state['snapshot'])} retired_ids={retired_ids} before_gc_bytes={before_gc} "
                  f"after_gc_bytes={allocated_bytes(cluster.root)}",
                  flush=True)
        cluster.stop(1)
        cluster.stop(2)
        cluster.start(1, automatic_gc=False)
        # Read the recovered checkpoint and tail before the new owner can compact it.
        start_owner(2, new, 0)
        load("churn-verify", new, rounds)
        state = inspect(driver, cluster, TABLET)
        before_gc = allocated_bytes(cluster.root)
        retired_ids = collect_retired()
        print(f"after_transfer={state} retired_ids={retired_ids} before_gc_bytes={before_gc} "
              f"after_gc_bytes={allocated_bytes(cluster.root)}", flush=True)
    finally:
        cluster.close()


def run(binary, driver, directory, tablets, mib, legacy, checkpoints):
    directory.mkdir()
    cluster = Cluster(binary, directory)
    endpoint, _ = endpoints()
    mib_per_tablet = mib or (160 if tablets == 1 else MIB_PER_SHARD)
    total_mib = tablets * mib_per_tablet
    keys_per_tablet = mib_per_tablet * KEYS_PER_MIB
    first_target = checkpoints[0] if checkpoints else mib_per_tablet
    threshold = THRESHOLD if legacy else min(THRESHOLD, first_target)

    def start_owner():
        options = ["--kv", endpoint, str(TABLET), "--kv-snapshot-entries", str(threshold)]
        for index in range(1, tablets):
            options += ["--kv-split", f"capacity/{index * keys_per_tablet:08}", str(TABLET + index)]
        with (directory / "member-1.log").open("ab") as log:
            cluster.members[1] = subprocess.Popen(
                [binary, "serve", cluster.root, "1", *options], stdout=log, stderr=log
            )

    def load(mode, start, end):
        subprocess.run([driver, mode, endpoint, str(start * KEYS_PER_MIB),
                        str(end * KEYS_PER_MIB), str(keys_per_tablet)], check=True, timeout=3600)

    def sample(target, settled):
        begin = time.monotonic()
        deadline = begin + (30 if legacy else 180)
        while True:
            state = [inspect(driver, cluster, shard) for shard in range(TABLET, TABLET + tablets)]
            expected_format = "legacy" if legacy else "disk"
            current = all(item["format"] == expected_format and item["retired"] == "true" and
                          int(item["head"]) - int(item["snapshot"]) < threshold for item in state)
            if (settled and current) or time.monotonic() >= deadline:
                elapsed = time.monotonic() - begin
                print(f"target_mib={target} maintenance_current={current} "
                      f"maintenance_wait_seconds={elapsed:.3f} tablets={state}", flush=True)
                if current != settled:
                    raise RuntimeError(f"unexpected snapshot/compaction state at {target} MiB")
                return state
            time.sleep(0.25)

    def resources(target, phase):
        status = Path(f"/proc/{cluster.members[1].pid}/status").read_text().splitlines()
        memory = {}
        for line in status:
            key, _, value = line.partition(":")
            if key in ("VmRSS", "VmHWM"):
                memory[key] = int(value.split()[0])
        disk_bytes = allocated_bytes(cluster.root)
        print(f"target_mib={target} phase={phase} owner_rss_kib={memory['VmRSS']} "
              f"owner_peak_rss_kib={memory['VmHWM']} cluster_allocated_bytes={disk_bytes}",
              flush=True)

    try:
        cluster.start(2)
        cluster.start(3)
        start_owner()
        if tablets == 1 and legacy:
            load("write", 0, 112)
            previous, = sample(112, True)
            load("write", 112, total_mib)
            final, = sample(total_mib, False)
            if final["retired"] != "true" or int(final["snapshot"]) < int(previous["snapshot"]):
                raise RuntimeError("last compacted snapshot was lost")
        else:
            start = 0
            for target in [*checkpoints, total_mib]:
                load("write", start, target)
                sample(target, True)
                resources(target, "before_restart")
                start = target
        cluster.stop(1)
        start_owner()
        load("verify", 0, total_mib)
        resources(total_mib, "after_recovery")
    finally:
        cluster.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path, help="new directory for disks and logs")
    parser.add_argument("--bin-dir", type=Path, default=Path("target/release"))
    parser.add_argument("--server", type=Path, help="override the fusedb server binary")
    parser.add_argument("--tablets", type=int, nargs="+", choices=(1, 2, 5, 6), default=(1, 2))
    parser.add_argument("--mib-per-tablet", type=int, help="live values per tablet")
    parser.add_argument("--checkpoints-mib", type=int, nargs="+", default=[],
                        help="intermediate sizes to measure on a single disk-backed tablet")
    parser.add_argument("--legacy", action="store_true", help="expect the old inline snapshot format")
    parser.add_argument("--churn-rounds", type=int, help="overwrite and delete or recreate keys on one shard")
    args = parser.parse_args()
    if len(set(args.tablets)) != len(args.tablets):
        parser.error("tablet counts must be distinct")
    if args.mib_per_tablet is not None and (args.mib_per_tablet < 1 or args.legacy):
        parser.error("--mib-per-tablet requires a positive size and the disk format")
    if args.checkpoints_mib and (args.tablets != [1] or args.legacy or
                                sorted(set(args.checkpoints_mib)) != args.checkpoints_mib or
                                not 0 < args.checkpoints_mib[0] <= args.checkpoints_mib[-1] <
                                (args.mib_per_tablet or 160)):
        parser.error("intermediate sizes must increase from zero to the final size on one disk tablet")
    if args.churn_rounds is not None and (args.tablets != [1] or args.legacy or args.checkpoints_mib
                                         or not 1 <= args.churn_rounds <= 1000
                                         or (args.mib_per_tablet or 160) < THRESHOLD):
        parser.error("churn requires a single disk-backed shard of at least 16 MiB and 1..1000 rounds")
    directory = args.directory.resolve()
    binary = args.server.resolve() if args.server else args.bin_dir.resolve() / "fusedb"
    driver = args.bin_dir.resolve() / "examples" / "kv_capacity"
    if not binary.is_file() or not driver.is_file():
        parser.error("build fusedb and the kv_capacity example first")
    directory.mkdir()
    if args.churn_rounds is not None:
        churn(binary, driver, directory, args.mib_per_tablet or 160, args.churn_rounds)
        return
    for tablets in args.tablets:
        print(f"tablets={tablets}", flush=True)
        run(binary, driver, directory / f"tablets-{tablets}", tablets, args.mib_per_tablet,
            args.legacy, args.checkpoints_mib)


if __name__ == "__main__":
    main()
