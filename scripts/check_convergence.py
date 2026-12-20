#!/usr/bin/env python3
"""Check concurrent filesystem changes and rolling restarts on three local tide nodes."""

import argparse
import os
import random
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from hashlib import sha256
from pathlib import Path

from bench_sync import node


def edit(root, folder, name, step, expected):
    # Distinct authors by path give us an independent, deterministic oracle.
    # Same-path conflicts are exercised in the Rust integration tests.
    rng = random.Random(f"Tide/{name}/{step}")
    subdir = folder / name / "새 폴더"
    subdir.mkdir(parents=True, exist_ok=True)
    for i in range(35):
        file = subdir / f"{name}-{step}-{i}-기록"
        data = rng.randbytes(rng.choice([0, 25, 150, 10000, 1400]))
        file.write_bytes(data)
        expected[file.relative_to(folder)] = sha256(data).digest()
    staging = root / f"staging-{name}"
    for index, relative in enumerate(rng.sample(sorted(expected), 33)):
        file = folder / relative
        if index < 6 and step:
            file.unlink()
            del expected[relative]
        elif index < 18:
            target = file.with_name("new-" + file.name)
            file.replace(target)
            expected[target.relative_to(folder)] = expected.pop(relative)
        else:
            data = rng.randbytes(rng.choice([10, 3000, 2400, 20000]))
            staging.write_bytes(data)
            os.replace(staging, file)
            expected[relative] = sha256(data).digest()


def verify(folders, servers, expected, timeout):
    until = time.monotonic() + timeout
    while True:
        counts = {name: server()["folders"][0]["files"] for name, server in servers.items()}
        if all(count == len(expected) for count in counts.values()):
            try:
                for folder in folders.values():
                    tree = {
                        p.relative_to(folder): sha256(p.read_bytes()).digest()
                        for p in folder.rglob("*")
                        if p.is_file()
                    }
                    if tree != expected:
                        break
                else:
                    return
            except FileNotFoundError:
                # A transfer may be publishing its staged file.
                pass
        if time.monotonic() > until:
            raise TimeoutError(
                f"expected {len(expected)} matching files on each node, got {counts}"
            )
        time.sleep(0.12)


def check(binary, rounds, timeout):
    with tempfile.TemporaryDirectory(prefix="tide-load-") as work, ExitStack() as stack:
        root = Path(work).resolve()
        pool = stack.enter_context(ThreadPoolExecutor(max_workers=3))
        folders = {name: root / f"docs-{name}" for name in "ABC"}
        edits = {name: {} for name in folders}
        sessions = {name: stack.enter_context(ExitStack()) for name in folders}
        servers = {}

        def start(name):
            servers[name] = sessions[name].enter_context(node(binary, root, name))

        for name in folders:
            start(name)
        owner = servers["A"]
        fid = owner("folders", {"path": str(folders["A"])})["id"]
        for name in "BC":
            link = owner(f"folders/{fid}/invite", {})["link"]
            servers[name]("invites/accept", {"link": link, "path": str(folders[name])})

        for step in range(rounds):
            offline = "CB"[(step // 3) % 2] if step % 3 == 2 else None
            if offline:
                sessions[offline].close()
            writes = [
                pool.submit(edit, root, folder, name, step, edits[name])
                for name, folder in folders.items()
            ]
            for job in writes:
                job.result()
            if offline:
                start(offline)
            expected = {k: v for changes in edits.values() for k, v in changes.items()}
            verify(folders, servers, expected, timeout)
            print(
                f"Round {step + 1}, restarted {offline or '-'}, verified {len(expected)} files per node",
                flush=True,
            )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=Path("target/release/tide"))
    parser.add_argument("--rounds", type=int, default=6)
    parser.add_argument("--timeout", type=int, default=30, help="seconds per round")
    options = parser.parse_args()
    if min(options.rounds, options.timeout) < 1:
        parser.error("rounds and timeout must be positive")
    check(options.binary, options.rounds, options.timeout)
