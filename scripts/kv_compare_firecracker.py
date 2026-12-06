#!/usr/bin/env python3
"""Run the native-gRPC comparison on an isolated Firecracker network."""

import argparse
import concurrent.futures
import json
import os
from pathlib import Path
import re
import select
import shutil
import subprocess
import tempfile
import time
import urllib.request


REPO = Path(__file__).resolve().parents[1]
GIB = 1 << 30
RAFT_NODES = (1, 2, 3)


def journal_replicas(index, nodes):
    if len(nodes) == 3:
        return nodes
    owner, slot = divmod(index, 3)
    omitted = (owner + slot + 1) % 4
    return tuple(node for i, node in enumerate(nodes) if i != omitted)


def failover_routes(nodes, dead):
    owners = tuple(nodes[index // 3] for index in range(12))
    replicas = [journal_replicas(index, nodes) for index in range(12)]
    after = tuple(next(node for node in group if node != dead) if owner == dead else owner
                  for owner, group in zip(owners, replicas))
    replica_only = tuple(int(owner != dead and dead in group) for owner, group in zip(owners, replicas))
    return owners, after, replica_only


class Cluster:
    def __init__(self, args, directory, disks, engine, tablets, owners):
        self.args, self.directory, self.disks = args, directory, disks
        self.engine, self.tablets, self.owners = engine, tablets, owners
        self.nodes = args.nodes
        self.members = {}
        self.generation = 0
        self.directory.mkdir()

    def to(self, node, port):
        return f"{self.args.network}.{10 + node}:{port}"

    def endpoint(self, node):
        return self.to(node, 2379 if self.engine == "etcd" else 50051)

    def start(self, fresh):
        self.generation += 1
        fuse_fault = fresh and self.args.leader_loss and self.engine != "etcd"
        preferred = self.args.fuse_start_first if fresh and (self.engine == "fuse" or fuse_fault) else None
        order = sorted(self.nodes, key=lambda node: node != preferred)
        if fuse_fault:
            order.remove(1)
            order.append(1)
        checkpoint = self.args.checkpoint
        if self.engine == "journal" and not self.args.capacity:
            checkpoint = self.args.journal_workload_checkpoint
        routes = None
        if self.args.owner_loss is not None:
            before, after, _ = failover_routes(self.nodes, self.args.owner_loss)
            routes = {
                node: ([index for index, owner in enumerate(before)
                        if owner == node or after[index] == node],
                       [index for index, owner in enumerate(before)
                        if owner != node and after[index] == node])
                for node in self.nodes
            }
        for node in order:
            disk = self.disks / f"member-{node}.ext4"
            if fresh:
                with disk.open("wb") as image:
                    image.truncate(3 * GIB)
                subprocess.run(["mkfs.ext4", "-q", "-F", "-m", "0", "-E",
                                "lazy_itable_init=0,lazy_journal_init=0,nodiscard", disk], check=True)
            extra = ""
            if routes is not None:
                local, standby = routes[node]
                extra = f" bench.routes={','.join(map(str, local))}"
                if standby:
                    extra += f" bench.standby={','.join(map(str, standby))}"
            config = {
                "boot-source": {"kernel_image_path": str(self.args.kernel), "boot_args": (
                    "console=ttyS0 reboot=k panic=1 pci=off root=/dev/vda ro init=/init "
                    f"bench.member={node} bench.engine={self.engine} bench.tablets={self.tablets} "
                    f"bench.owners={self.owners} bench.checkpoint={checkpoint} "
                    f"bench.rpc_workers={self.args.rpc_workers} "
                    f"bench.kv_cache_blocks={self.args.kv_cache_blocks} "
                    f"bench.network={self.args.network} bench.nodes={len(self.nodes)}{extra}")},
                "machine-config": {"vcpu_count": self.args.vm_vcpus, "mem_size_mib": self.args.vm_memory_mib,
                                   "smt": False},
                "drives": [
                    {"drive_id": "root", "path_on_host": str(self.directory.parent / "root.ext4"),
                     "is_root_device": True, "is_read_only": True},
                    {"drive_id": "data", "path_on_host": str(disk), "is_root_device": False,
                     "is_read_only": False, "cache_type": "Writeback"}],
                "network-interfaces": [{"iface_id": "eth0", "host_dev_name": f"{self.args.taps}{node}",
                                        "guest_mac": f"02:fc:dc:00:00:{node:02x}"}],
            }
            path = self.directory / f"vm-{node}.json"
            path.write_text(json.dumps(config, indent=2) + "\n")
            command = [self.args.firecracker, "--no-api", "--config-file", path]
            if self.args.vm_cpus:
                command = ["taskset", "-c", self.args.vm_cpus[node-1], *command]
            with self.vm_log(node).open("wb") as log:
                self.members[node] = subprocess.Popen(command, stdin=subprocess.DEVNULL,
                                                      stdout=log, stderr=log)
            if node == preferred or (fuse_fault and node == order[1]):
                # Offset election timers without changing Raft configuration.
                time.sleep(self.args.fuse_start_delay)
        self.wait_ready()

    def stop(self):
        for child in self.members.values():
            if child.poll() is None:
                child.kill()
        for child in self.members.values():
            child.wait(timeout=10)
        self.members.clear()

    def vm_log(self, node):
        return self.directory / f"vm-{self.generation}-{node}.log"

    def host_command(self, command):
        if self.args.client_cpus:
            return ["taskset", "-c", self.args.client_cpus, *command]
        return command

    def kv(self, nodes, *options, timeout=15, check=True):
        return subprocess.run(self.kv_command(nodes, *options), capture_output=True, text=True,
                              timeout=timeout, check=check)

    def kv_command(self, nodes, *options):
        endpoints = ",".join(self.endpoint(node) for node in nodes)
        engine = "etcd" if self.engine == "etcd" else "fuse"
        return self.host_command([self.args.bin_dir / "examples/kv_compare", engine,
                                  endpoints, *map(str, options)])

    def all_endpoints(self):
        return self.nodes if self.engine == "etcd" else self.nodes[:self.owners]

    def wait_ready(self):
        started = time.monotonic()
        deadline = started + self.args.ready_timeout
        with (self.directory / f"ready-{self.generation}.log").open("w", buffering=1) as log:
            while time.monotonic() < deadline:
                exited = {node: process.returncode for node, process in self.members.items()
                          if process.poll() is not None}
                if exited:
                    print(f"VM exits: {exited}", file=log)
                    break
                try:
                    mode = "ready-fuse-buckets" if self.args.owner_loss else "ready"
                    result = self.kv(self.all_endpoints(), mode, check=False)
                    if result.returncode == 0:
                        leader = self.window_leader()
                        print(f"{time.monotonic()-started:.3f}s ready leader={leader}", file=log)
                        return
                    message = result.stderr.strip() or f"probe exited with code {result.returncode}"
                except (subprocess.TimeoutExpired, subprocess.CalledProcessError, RuntimeError) as error:
                    message = str(error)
                print(f"{time.monotonic()-started:.3f}s {message}", file=log)
                if self.engine == "etcd" and self.generation > 1:
                    label = f"ready-{self.generation}-at-{time.monotonic()-started:.3f}s"
                    self.guest_stats(label)
                    self.metrics(label, best_effort=True, http_timeout=0.5)
                time.sleep(0.25)
        raise RuntimeError(f"{self.directory}: VM or KV service did not start; see {log.name}")

    def fuse_cli(self, command, node, *options):
        argv = [self.args.bin_dir / "fusedb", command, self.directory.parent,
                str(node), *map(str, options)]
        deadline = time.monotonic() + self.args.cli_timeout
        while True:
            result = subprocess.run(argv, capture_output=True, text=True,
                                    timeout=max(0.1, deadline - time.monotonic()))
            if result.returncode == 0:
                return result.stdout
            if ("BlobStorage endpoint busy" not in result.stderr or
                    time.monotonic() >= deadline):
                raise RuntimeError(f"{command} member={node}: {result.stderr.strip()}")
            time.sleep(0.1)

    def etcd_cli(self, command, *options, nodes=None, timeout=90):
        nodes = self.nodes if nodes is None else nodes
        return subprocess.check_output([self.args.etcdctl, "--endpoints",
                                        ",".join(f"http://{self.endpoint(n)}" for n in nodes),
                                        command, *map(str, options)], text=True, timeout=timeout)

    def leader(self, nodes=None):
        if self.engine == "etcd":
            nodes = self.nodes if nodes is None else nodes
            status = json.loads(self.etcd_cli("endpoint", "status", "-w", "json", nodes=nodes))
            view = {item["Status"]["leader"] for item in status}
            if len(view) == 1:
                leader = next(iter(view))
                for item in status:
                    if item["Status"]["header"]["member_id"] == leader:
                        return next(node for node in nodes if item["Endpoint"].endswith(self.endpoint(node)))
        else:
            nodes = RAFT_NODES if nodes is None else tuple(node for node in nodes if node in RAFT_NODES)
            with concurrent.futures.ThreadPoolExecutor() as pool:
                status = list(pool.map(lambda node: self.fuse_cli("status", node), nodes))
            leaders = [re.search(r"leader: Some\((One|Two|Three)\), term: (\d+)", text)
                       for text in status]
            if all(leaders) and len({match.groups() for match in leaders}) == 1:
                return {"One": 1, "Two": 2, "Three": 3}[leaders[0][1]]
        raise RuntimeError("no agreed leader")

    def window_leader(self):
        if self.engine != "journal":
            return self.leader()
        # The background Raft group is not a dependency of the KV journal.
        try:
            return self.leader()
        except (OSError, RuntimeError, subprocess.TimeoutExpired):
            return None

    def metrics(self, label, best_effort=False, nodes=None, http_timeout=5):
        def snapshot(node):
            try:
                if self.engine != "etcd":
                    text = self.fuse_cli("metrics", node)
                else:
                    with urllib.request.urlopen(f"http://{self.to(node, 2381)}/metrics", timeout=http_timeout) as reply:
                        text = reply.read().decode()
            except (OSError, RuntimeError, subprocess.TimeoutExpired) as error:
                if not best_effort:
                    raise
                (self.directory / f"{label}-{node}.metrics-error").write_text(f"{error}\n")
                return
            (self.directory / f"{label}-{node}.metrics").write_text(text)

        with concurrent.futures.ThreadPoolExecutor() as pool:
            list(pool.map(snapshot, self.nodes if nodes is None else nodes))

    def guest_stats(self, label):
        rows = []
        network = []
        for node in self.nodes:
            lines = self.vm_log(node).read_text(errors="replace").splitlines()
            for pattern, samples in [(r"benchstat (?:\S+ ){7}\S+", rows), (r"benchnet \S+ \d+ \d+", network)]:
                line = next((line for line in reversed(lines) if re.fullmatch(pattern, line)), None)
                if line is not None:
                    samples.append(f"{node} {line}")
        (self.directory / f"{label}.stats").write_text("\n".join(rows) + "\n")
        (self.directory / f"{label}.net").write_text("\n".join(network) + "\n")
        return rows

    def failure_metrics(self, label):
        self.guest_stats(label)
        self.metrics(label, best_effort=True)

    def mix(self, groups):
        standby = self.all_endpoints()
        seed = self.kv(standby, "seed", 0, groups, 10000, 4, timeout=300, check=False)
        (self.directory / "seed.log").write_text(seed.stdout + seed.stderr)
        seed.check_returncode()
        time.sleep(3)
        leader = self.window_leader()
        expected = self.args.fuse_start_first if self.engine == "fuse" else None
        if expected is not None and leader != expected:
            raise RuntimeError(f"{self.directory}: expected leader {expected}, got {leader}")
        variants = {"leader": (leader,), "spread": self.nodes} if self.engine == "etcd" else {"owner": standby}
        run = 0
        for repeat in range(self.args.repeats):
            steps = self.args.clients if repeat % 2 == 0 else self.args.clients[::-1]
            for clients in steps:
                for variant, nodes in variants.items():
                    run += 1
                    label = f"{variant}-{clients}-r{repeat+1}"
                    if self.args.workload != "mix":
                        label = f"{self.args.workload}-{label}"
                    leader_before = self.window_leader()
                    if self.engine != "journal" and leader_before != leader:
                        raise RuntimeError(f"{self.directory}: leader changed before {label}")
                    self.metrics(f"{label}-before")
                    self.guest_stats(f"{label}-before")
                    result = self.kv(nodes, self.args.workload, groups, clients, self.args.warm, self.args.seconds,
                                     run * 10_000_000, timeout=self.args.warm + self.args.seconds + 15,
                                     check=False)
                    (self.directory / f"{label}.log").write_text(result.stdout + result.stderr)
                    self.metrics(f"{label}-after")
                    self.guest_stats(f"{label}-after")
                    leader_after = self.window_leader()
                    (self.directory / f"{label}.json").write_text(json.dumps({
                        "leader_before": leader_before, "leader_after": leader_after,
                        "endpoints": nodes,
                    }) + "\n")
                    print(f"{self.directory.name} leader={leader_before}->{leader_after} {label} "
                          f"{result.stdout.splitlines()[:1]}", flush=True)
                    result.check_returncode()
                    if self.engine != "journal" and leader_after != leader_before:
                        raise RuntimeError(f"{self.directory}: leader changed during {label}")

    def fault(self):
        nodes = self.all_endpoints()
        seed = self.kv(nodes, "seed", 0, self.args.groups, 10_000, 4, timeout=300, check=False)
        (self.directory / "seed.log").write_text(seed.stdout + seed.stderr)
        seed.check_returncode()
        owner_loss = self.args.owner_loss
        if owner_loss is None:
            dead = self.leader()
            if self.engine != "etcd" and dead == 1:
                raise RuntimeError(f"{self.directory}: Raft leader must be separate from KV owner 1")
            label, mode = "leader-loss", "fault"
            params = (dead if self.engine == "etcd" else 0,)
        else:
            dead = owner_loss
            label, mode = "owner-loss", "owner-fault"
            _, after, replica_only = failover_routes(nodes, dead)
            params = (dead - 1, ",".join(str(node - 1) for node in after), ",".join(map(str, replica_only)))
        survivors = tuple(node for node in self.nodes if node != dead)
        self.metrics(f"{label}-before")
        self.guest_stats(f"{label}-before")
        command = self.kv_command(nodes, mode, self.args.groups, self.args.clients[0],
                                  self.args.warm, self.args.seconds, 10_000_000, *params)
        with subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                              stderr=subprocess.STDOUT, text=True) as driver:
            log = self.directory / f"{label}.log"
            try:
                if not select.select([driver.stdout], [], [], self.args.warm + self.args.seconds + 10)[0]:
                    raise RuntimeError("fault driver did not request the leader stop")
                line = driver.stdout.readline()
                if line.strip() != "stop-leader":
                    log.write_text(line + driver.communicate(timeout=5)[0])
                    raise RuntimeError(f"unexpected fault driver output: {line!r}")
                if owner_loss is None:
                    current = self.leader()
                    if current != dead:
                        raise RuntimeError(f"leader changed before the stop: {dead} -> {current}")
                self.members[dead].kill()
                self.members[dead].wait(timeout=5)
                result, _ = driver.communicate("leader-stopped\n", timeout=self.args.seconds + 15)
                log.write_text(result)
                print(f"{self.directory.name} {label} stopped member={dead}\n{result}", end="", flush=True)
                if driver.returncode != 0:
                    raise subprocess.CalledProcessError(driver.returncode, command)
            finally:
                if driver.poll() is None:
                    driver.kill()
        self.metrics(f"{label}-after", best_effort=True, nodes=survivors)
        self.guest_stats(f"{label}-after")
        data = {
            "endpoints_before": nodes,
            "endpoints_after": survivors if owner_loss or self.engine == "etcd" else nodes,
        }
        if owner_loss is None:
            data.update(stopped_leader=dead, elected_leader=self.leader(survivors))
        else:
            data.update(stopped_owner=dead, bucket_endpoints_after=after, replica_only=replica_only)
        (self.directory / f"{label}.json").write_text(json.dumps(data, indent=2) + "\n")

    def room(self, label):
        rows = self.guest_stats(label)
        if len(rows) != len(self.nodes):
            raise RuntimeError("missing guest filesystem counters")
        free = [int(row.split()[5]) // 1024 for row in rows]
        print(f"{self.directory.name} {label} free_mib={free}", flush=True)
        return min(free)

    def compact_etcd(self):
        status = json.loads(self.etcd_cli("endpoint", "status", "-w", "json"))
        revision = min(item["Status"]["header"]["revision"] for item in status) - 256
        if revision > 1:
            try:
                self.etcd_cli("compact", revision, "--physical", "--command-timeout=60s")
            except subprocess.CalledProcessError:
                # Revision-mode automatic compaction may have moved ahead.
                # Only accept that explanation if a probe returns Compacted.
                check = subprocess.run([self.args.etcdctl, "--endpoints", self.endpoint(1),
                                        "get", "ready", "--rev", str(revision - 1)],
                                       capture_output=True, text=True, timeout=5)
                if "required revision has been compacted" not in check.stderr:
                    raise

    def audit_etcd(self):
        # A linearizable Get through a follower does not establish that every
        # member's local backend holds the same state.
        deadline = time.monotonic() + 60
        timeout = self.args.hash_timeout

        def hash_member(node, revision):
            result = self.etcd_cli("endpoint", "hashkv", f"--rev={revision}",
                                   f"--command-timeout={timeout}s", "-w", "json",
                                   nodes=(node,), timeout=timeout + 10)
            (self.directory / f"after-restart-hashkv-{node}.json").write_text(result)
            records = json.loads(result)
            if len(records) != 1:
                raise RuntimeError(f"expected one local hash from etcd member {node}")
            return records[0]

        while time.monotonic() < deadline:
            status = json.loads(self.etcd_cli("endpoint", "status", "-w", "json"))
            if len(status) == len(self.nodes):
                revisions = {item["Status"]["header"]["revision"] for item in status}
                if len(revisions) == 1:
                    revision = revisions.pop()
                    with concurrent.futures.ThreadPoolExecutor() as pool:
                        hashes = list(pool.map(lambda node: hash_member(node, revision), self.nodes))
                    (self.directory / "after-restart-hashkv.json").write_text(json.dumps(hashes, indent=2) + "\n")
                    records = [item["HashKV"] for item in hashes]
                    if (all(item["hash_revision"] == revision for item in records)
                            and len({item.get("compact_revision", 0) for item in records}) == 1):
                        if len({item.get("hash", 0) for item in records}) != 1:
                            raise RuntimeError(f"etcd local hashes differ at revision {revision}")
                        return revision
            time.sleep(1)
        raise RuntimeError("etcd members did not reach a common hash revision")

    def settle_fuse(self, groups, label):
        threshold = self.args.checkpoint
        if not threshold:
            raise RuntimeError("capacity runs require KV checkpoints")
        deadline = time.monotonic() + 180
        snapshots = []
        while time.monotonic() < deadline:
            snapshots = []
            for tablet in range(100, 100 + self.tablets):
                result = subprocess.run([self.args.bin_dir / "examples/kv_capacity", "inspect",
                                         self.directory.parent, str(tablet)], capture_output=True,
                                        text=True, timeout=self.args.cli_timeout)
                if result.returncode != 0:
                    if "BlobStorage endpoint busy" in result.stderr:
                        break
                    raise RuntimeError(f"{label} tablet {tablet}: {result.stderr.strip()}")
                snapshots.append(dict(item.split("=") for item in result.stdout.split()))
            if len(snapshots) == self.tablets and all(
                int(s["head"]) == groups * 12 // self.tablets and s["format"] == "disk"
                and s["retired"] == "true" and int(s["head"]) - int(s["snapshot"]) < threshold
                for s in snapshots
            ):
                (self.directory / f"{label}-checkpoints.json").write_text(json.dumps(snapshots) + "\n")
                return
            time.sleep(2)
        raise RuntimeError(f"{label}: KV checkpoints did not settle: {snapshots}")

    def repair_fuse(self, leader, audit=False):
        # Repair all published blobs, including the KV checkpoint. This is
        # deliberately outside throughput measurements. Each page is bounded.
        for node in self.nodes:
            cursor = ()
            total = 0
            since_check = 0
            begin = time.monotonic()
            while True:
                if time.monotonic() - begin > 1800:
                    raise RuntimeError(f"repair member={node} exceeded budget")
                if not audit and since_check >= 16:
                    # A repair page copies at most four blobs (about 1 MiB
                    # each for this dataset); leave room for the df sample lag.
                    time.sleep(2)
                    if self.room(f"repair-{node}-progress") < self.args.reserve + 128:
                        print(f"repair member={node} stopped to preserve free space", flush=True)
                        return False
                    since_check = 0
                try:
                    reply = self.fuse_cli("repair", leader, node, *cursor).strip()
                except (RuntimeError, subprocess.TimeoutExpired):
                    self.metrics(f"repair-{node}-failed", best_effort=True)
                    raise
                page = re.fullmatch(r"Repaired \{ copied: (\d+), next: (None|Some\(BlobKey \{ tablet: (\d+), key: (\d+) \}\)) \}", reply)
                if page is None:
                    raise RuntimeError(f"unexpected repair response: {reply}")
                if audit and int(page[1]) != 0:
                    raise RuntimeError(f"member {node} was missing blobs after restart: {reply}")
                total += int(page[1])
                since_check += int(page[1])
                if page[2] == "None":
                    break
                cursor = (page[3], page[4])
            operation = "audit" if audit else "repair"
            print(f"{self.directory.name} {operation} member={node} copied={total} seconds={time.monotonic()-begin:.1f}", flush=True)
        return True

    def repair_journal(self, groups, audit=False):
        operation = "journal-audit" if audit else "journal-repair"
        expected_head = groups * 12 // self.tablets
        views = {}
        for target in self.nodes:
            total = 0
            start = time.monotonic()
            for index in range(self.tablets):
                if target not in journal_replicas(index, self.nodes):
                    continue
                owner = 1 + index * self.owners // self.tablets
                cursor = "-"
                while True:
                    if time.monotonic() - start > 1800:
                        raise RuntimeError(f"{operation} member={target} exceeded budget")
                    for attempt in range(4):
                        result = self.kv((owner,), operation, 100 + index, target, cursor,
                                         timeout=35, check=False)
                        if result.returncode == 0:
                            break
                        error = result.stderr.strip()
                        label = f"{operation}-{target}-tablet-{100 + index}-after-{cursor}-retry-{attempt + 1}"
                        if attempt == 0 or error != "Error: Kv(Unavailable)" or attempt == 3:
                            self.failure_metrics(label)
                        if error != "Error: Kv(Unavailable)" or attempt == 3:
                            raise RuntimeError(f"{operation} member={target} tablet={100 + index} after={cursor}: {error}")
                        print(f"{operation} member={target} tablet={100 + index} after={cursor} retry={attempt + 1}: {error}", flush=True)
                        time.sleep(0.25)
                    page = dict(item.split("=") for item in result.stdout.split())
                    view = (int(page["head"]), int(page["checkpoint"]))
                    if view[0] != expected_head or views.setdefault(index, view) != view:
                        raise RuntimeError(f"{operation} journal changed during scan: {page}")
                    if audit and (int(page["missing"]) or int(page["copied"])):
                        raise RuntimeError(f"{operation} member={target} tablet={100 + index}: {page}")
                    if not audit and int(page["missing"]) != int(page["copied"]):
                        raise RuntimeError(f"{operation} incomplete copy: {page}")
                    total += int(page["copied"])
                    if not audit and int(page["copied"]) and self.room(f"{operation}-{target}-progress") < self.args.reserve:
                        raise RuntimeError(f"{operation} stopped at the free-space reserve")
                    next_step = page["next"]
                    if next_step == "-":
                        break
                    if not (0 if cursor == "-" else int(cursor)) < int(next_step) <= expected_head:
                        raise RuntimeError(f"{operation} invalid cursor: {page}")
                    cursor = next_step
            print(f"{self.directory.name} {operation} member={target} copied={total} seconds={time.monotonic()-start:.1f}", flush=True)
        return views

    def capacity(self, stages):
        nodes = self.all_endpoints()
        previous = 0
        filled = 0
        stop_reason = "last_target"
        # Each group is 1 MiB * 12 buckets. Small batches check actual
        # guest free space between writes instead of attempting to hit ENOSPC.
        for target in stages:
            label = f"cap-{target*12}MiB"
            for first in range(previous, target, self.args.capacity_batch):
                end = min(first + self.args.capacity_batch, target)
                # Writes need two receipts. Budget for the third copy even when
                # the filesystem has not allocated the corresponding bytes yet.
                if self.engine == "journal" and len(self.nodes) == 4:
                    full_copy_mib = max(
                        sum(node in journal_replicas(index, self.nodes) for index in range(self.tablets))
                        * end * 12 // self.tablets for node in self.nodes
                    )
                    if full_copy_mib + self.args.reserve >= self.initial_free_mib:
                        stop_reason = "full_copy_space_guard"
                        break
                # FuseDB may stage the batch a second time for checkpoints.
                # The post-stage check records the space after maintenance.
                if self.room(f"pre-{end*12}MiB") < self.args.reserve + 2 * (end-first) * 12:
                    stop_reason = "batch_space_guard"
                    break
                result = self.kv(nodes, "fill", first, end, 10_000, self.args.capacity_workers,
                                 timeout=600, check=False)
                (self.directory / f"fill-{end*12}MiB.log").write_text(result.stdout + result.stderr)
                if result.returncode != 0:
                    print(f"{label} stopped at {end*12} MiB: {result.stderr.strip()}", flush=True)
                    self.failure_metrics(f"fill-{end*12}MiB-failed")
                    stop_reason = "fill_error"
                    break
                print(f"{self.directory.name} {result.stdout.strip()}", flush=True)
                filled = end
            else:
                time.sleep(3)
                if self.engine == "fuse":
                    self.settle_fuse(target, label)
                elif self.engine == "etcd":
                    self.compact_etcd()
                self.metrics(label)
                available = self.room(label)
                if available >= self.args.reserve:
                    previous = target
                    continue
                stop_reason = "stage_space_guard"
            break
        if previous == 0:
            if self.engine != "journal" or filled == 0 or stop_reason == "fill_error":
                raise RuntimeError("no capacity stage completed")
        repaired = False
        journal_view = None
        if self.engine == "journal":
            if stop_reason == "fill_error":
                raise RuntimeError("journal fill failed; not auditing an ambiguous head")
            # Unlike a staged baseline checkpoint, every completed journal
            # batch is independently durable. Include batches before a guard.
            previous = filled
            journal_view = self.repair_journal(previous)
        if self.engine == "fuse" and self.args.repair:
            free = self.room("before-repair")
            # Retired records can still occupy disk space after checkpoints
            # settle. Give background GC time to reclaim that space.
            deadline = time.monotonic() + self.args.repair_space_wait
            while free < self.args.reserve + 128 and time.monotonic() < deadline:
                time.sleep(2)
                free = self.room("before-repair-wait")
            if free >= self.args.reserve + 128 and self.repair_fuse(self.leader()):
                time.sleep(3)
                repaired = self.room("after-repair") >= self.args.reserve
            if not repaired:
                print("did not reach three payload copies before the space stop mark", flush=True)
        before_restart = self.room("before-restart")
        self.stop()
        restart = time.monotonic()
        self.start(fresh=False)
        startup = time.monotonic() - restart
        self.metrics("restart-ready", best_effort=True)
        targets = [(str(node), (node,)) for node in self.nodes] if self.engine == "etcd" else [("owners", nodes)]
        for name, endpoints in targets:
            result = self.kv(endpoints, "verify", 0, previous, 10_000, self.args.capacity_workers,
                             timeout=1800, check=False)
            (self.directory / f"verify-{name}.log").write_text(result.stdout + result.stderr)
            if result.returncode != 0:
                self.failure_metrics(f"verify-{name}-failed")
            result.check_returncode()
            print(f"{self.directory.name} verify {name}: {result.stdout.strip()}", flush=True)
        if repaired:
            self.repair_fuse(self.leader(), audit=True)
        if journal_view is not None and self.repair_journal(previous, audit=True) != journal_view:
            raise RuntimeError("journal checkpoint or head changed across restart")
        after_restart = self.room("after-restart")
        def free_by_node(label):
            return {
                int(row.split()[0]): int(row.split()[5]) // 1024
                for row in (self.directory / f"{label}.stats").read_text().splitlines()
            }

        result = {"verified_mib": previous * 12, "stop_reason": stop_reason,
                  "fuse_repair_audited": repaired,
                  "journal_repair_audited": journal_view is not None,
                  "etcd_hash_revision": None,
                   "free_mib_before_restart": before_restart, "free_mib_after_restart": after_restart,
                   "free_mib_by_node_before_restart": free_by_node("before-restart"),
                   "free_mib_by_node_after_restart": free_by_node("after-restart"),
                  "restart_to_ready_seconds": startup}
        report = self.directory / "capacity.json"
        report.write_text(json.dumps(result, indent=2) + "\n")
        if self.engine == "etcd":
            result["etcd_hash_revision"] = self.audit_etcd()
            report.write_text(json.dumps(result, indent=2) + "\n")


def prepare(args):
    args.output.mkdir()
    with tempfile.TemporaryDirectory(dir=args.output) as root:
        root = Path(root)
        shutil.copytree(args.rootfs, root, dirs_exist_ok=True, symlinks=True)
        shutil.copyfile(args.bin_dir / "fusedb", root / "bin/fusedb")
        shutil.copy2(args.etcd, root / "bin/etcd")
        shutil.copyfile(REPO / "scripts/kv_compare_guest.sh", root / "init")
        (root / "init").chmod(0o755)
        members = "".join(f"{n} " + " ".join(f"{args.network}.{10+n}:{port}"
                                             for port in range(7441, 7445)) + "\n" for n in args.nodes)
        if any(engine == "journal" and tablets == 12 for engine, tablets, _ in args.layout):
            placement = "".join(
                f"{100 + index} {' '.join(map(str, journal_replicas(index, args.nodes)))}\n"
                for index in range(12)
            )
            (root / "journal-placement.conf").write_text(placement)
            (args.output / "journal-placement.conf").write_text(placement)
        (root / "members.conf").write_text(members)
        (args.output / "members.conf").write_text(members)
        with (args.output / "root.ext4").open("xb") as image:
            image.truncate(96 << 20)
        subprocess.run(["mkfs.ext4", "-q", "-F", "-d", root, args.output / "root.ext4"], check=True)


def layout(text):
    if text == "etcd":
        return ("etcd", 0, 0)
    engine = "journal" if text.startswith("journal-") else "fuse"
    dimensions = text.removeprefix("journal-")
    try:
        tablets, owners = map(int, dimensions.split("x"))
    except ValueError:
        raise argparse.ArgumentTypeError("use etcd, TABLETSxOWNERS, or journal-TABLETSxOWNERS") from None
    if tablets not in (1, 2, 3, 4, 6, 12) or owners not in (1, 3, 4) or tablets % owners:
        raise argparse.ArgumentTypeError("tablet count must divide 12 and be divisible by owner count (1, 3 or 4)")
    return (engine, tablets, owners)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=lambda value: Path(value).resolve())
    for option in ("rootfs", "kernel", "etcd", "etcdctl"):
        parser.add_argument(f"--{option}", type=lambda value: Path(value).resolve(), required=True)
    parser.add_argument("--bin-dir", type=lambda value: Path(value).resolve(), default="target/release")
    parser.add_argument("--firecracker", default="/usr/local/bin/firecracker")
    parser.add_argument("--network", default="192.168.220", help="isolated /24, first three octets")
    parser.add_argument("--taps", default="fdbabtap", help="pre-created tap prefix, followed by member number")
    parser.add_argument("--tmpfs", type=Path, default=Path("/dev/shm"))
    parser.add_argument("--node-count", type=int, choices=(3, 4), default=3)
    parser.add_argument("--vm-cpus", nargs="+", metavar="CPUSET")
    parser.add_argument("--vm-vcpus", type=int, choices=(1, 2), default=2)
    parser.add_argument("--vm-memory-mib", type=int, default=768, help="RAM per guest, excluding the data disk")
    parser.add_argument("--ready-timeout", type=int, default=40, help="readiness retry budget in seconds")
    parser.add_argument("--hash-timeout", type=int, default=300, help="etcd local hash RPC timeout per member in seconds")
    parser.add_argument("--client-cpus")
    parser.add_argument("--layout", type=layout, nargs="+", default=[layout(s) for s in
                        ("1x1", "3x1", "6x1", "12x1", "6x3", "12x3", "etcd")])
    parser.add_argument("--checkpoint", type=int, default=256)
    parser.add_argument("--journal-workload-checkpoint", type=int, default=0,
                        metavar="ENTRIES", help="journal checkpoint interval for throughput windows, 0 disables it")
    parser.add_argument("--rpc-workers", type=int, default=4,
                        help="FuseDB BlobStorage client concurrency per member")
    parser.add_argument("--kv-cache-blocks", type=int, default=0,
                         help="maximum cached FuseDB SST blocks per tablet, 0 disables it")
    parser.add_argument("--fuse-start-first", type=int, choices=RAFT_NODES,
                          help="start this member first and require it to lead the baseline FuseDB windows")
    parser.add_argument("--fuse-start-delay", type=float, default=0.4, metavar="SECONDS",
                        help="delay after starting the preferred baseline leader")
    parser.add_argument("--clients", type=int, nargs="+", default=[1, 4, 8, 16, 32, 64, 128])
    parser.add_argument("--workload", choices=("mix", "hot-mix", "get", "range", "txn"), default="mix")
    fault = parser.add_mutually_exclusive_group()
    fault.add_argument("--leader-loss", action="store_true",
                         help="measure mixed load before and after stopping the Raft leader")
    fault.add_argument("--owner-loss", type=int, choices=(1, 2, 3, 4), metavar="NODE",
                       help="stop a journal-12x4 owner and move its tablets to surviving replicas")
    parser.add_argument("--groups", type=int, default=512, help="16-key groups per each of 12 buckets")
    parser.add_argument("--warm", type=int, default=3)
    parser.add_argument("--seconds", type=int, default=10)
    parser.add_argument("--repeats", type=int, default=1)
    parser.add_argument("--capacity", type=int, nargs="+", metavar="GROUPS", help="instead of mix, fill and verify at these ascending group targets; 12 MiB per group")
    parser.add_argument("--capacity-batch", type=int, default=4)
    parser.add_argument("--capacity-workers", type=int, default=6)
    parser.add_argument("--reserve", type=int, default=384, help="capacity free-space stop mark in MiB per guest")
    parser.add_argument("--repair", action="store_true", help="copy all live FuseDB records to each member before restart")
    parser.add_argument("--repair-space-wait", type=int, default=0,
                        help="seconds to let FuseDB GC reclaim space before repair")
    parser.add_argument("--cli-timeout", type=int, default=10)
    args = parser.parse_args()
    args.nodes = tuple(range(1, args.node_count + 1))
    if args.vm_cpus and len(args.vm_cpus) != args.node_count:
        parser.error("--vm-cpus requires one CPU set per node")
    for engine, tablets, owners in args.layout:
        if args.node_count == 4 and engine != "etcd" and (engine, tablets, owners) != ("journal", 12, 4):
            parser.error("four nodes require journal-12x4 or etcd")
        if args.node_count == 3 and owners == 4:
            parser.error("four owners require --node-count 4")
    if subprocess.check_output(["stat", "-f", "-c", "%T", args.tmpfs], text=True).strip() != "tmpfs":
        parser.error("data disks require tmpfs")
    if (len(set(args.layout)) != len(args.layout) or min(args.clients) < 1
            or min(args.seconds, args.groups, args.repeats, args.vm_memory_mib,
                   args.ready_timeout, args.hash_timeout) < 1):
        parser.error("layouts must be distinct and counts positive")
    if not 1 <= args.rpc_workers <= 16:
        parser.error("FuseDB --rpc-workers must be between 1 and 16")
    if min(args.kv_cache_blocks, args.repair_space_wait, args.journal_workload_checkpoint) < 0:
        parser.error("cache block count, repair space wait and journal checkpoint interval must be nonnegative")
    if args.journal_workload_checkpoint and (args.capacity or not any(
            engine == "journal" for engine, _, _ in args.layout)):
        parser.error("--journal-workload-checkpoint requires a journal throughput layout")
    if args.fuse_start_first and args.capacity:
        parser.error("--fuse-start-first is for mixed-load windows")
    if (args.leader_loss or args.owner_loss) and (args.capacity or args.workload != "mix"
            or len(args.clients) != 1 or args.repeats != 1 or args.seconds < 4):
        parser.error("fault windows require mixed load, one client count and at least four seconds")
    if args.leader_loss and any(engine != "etcd" and (owners != 1 or args.fuse_start_first not in (2, 3))
                                    for engine, _, owners in args.layout):
        parser.error("FuseDB --leader-loss needs one owner and --fuse-start-first 2 or 3")
    if args.owner_loss and (args.node_count != 4 or args.layout != [("journal", 12, 4)]):
        parser.error("--owner-loss requires --node-count 4 --layout journal-12x4")
    if not 0 <= args.fuse_start_delay <= 10:
        parser.error("--fuse-start-delay must be between 0 and 10 seconds")
    if args.capacity and (args.capacity != sorted(set(args.capacity)) or min(args.capacity) < 1
                          or min(args.capacity_batch, args.capacity_workers, args.reserve) < 1):
        parser.error("capacity targets must increase; batch, workers and reserve must be positive")
    if args.capacity and any(engine == "journal" for engine, _, _ in args.layout) and not args.repair:
        parser.error("journal capacity requires --repair and a zero-missing restart audit")
    if args.capacity and any(engine in ("fuse", "journal") and
                             (args.checkpoint < 1 or args.capacity[0] * 12 // tablets < args.checkpoint)
                             for engine, tablets, _ in args.layout):
        parser.error("the first capacity stage must cover a checkpoint interval on each FuseDB tablet")
    prepare(args)
    (args.output / "arguments.json").write_text(json.dumps(vars(args), default=os.fspath, indent=2) + "\n")
    for engine, tablets, owners in args.layout:
        with tempfile.TemporaryDirectory(prefix="kv-compare-", dir=args.tmpfs) as disks:
            name = "etcd" if engine == "etcd" else f"{engine}-{tablets}x{owners}"
            cluster = Cluster(args, args.output / name, Path(disks), engine, tablets, owners)
            try:
                cluster.start(fresh=True)
                if args.capacity:
                    cluster.initial_free_mib = cluster.room("empty")
                    cluster.capacity(args.capacity)
                elif args.leader_loss or args.owner_loss:
                    cluster.fault()
                else:
                    cluster.mix(args.groups)
            finally:
                cluster.stop()


if __name__ == "__main__":
    main()
