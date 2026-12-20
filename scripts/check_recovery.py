#!/usr/bin/env python3
"""Kill a disposable receiver during transfer and assembly, then verify recovery."""

import argparse
import contextlib
import hashlib
import os
import sqlite3
import tempfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from bench_sync import node, wait_for


def checksum(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.digest()


def interrupt(receiver):
    receiver.process.kill()
    receiver.process.wait(timeout=10)


def check_recovery(binary, root, mib):
    src = root / "src"
    dst = root / "dst"
    src.mkdir()
    source = src / "record.bin"
    target = dst / source.name
    with source.open("wb") as stream:
        for _ in range(mib):
            stream.write(os.urandom(1024 * 1024))
    expected = checksum(source)
    with node(binary, root, "sender") as sender:
        fid = sender("folders", {"path": str(src)})["id"]
        folder = "folders/" + fid
        link = sender(folder + "/invite", {})["link"]
        chunks = root / "receiver" / "folders" / fid / "chunks"
        total = mib * 1024 * 1024 // sender()["folders"][0]["chunk_size"]

        with node(binary, root, "receiver") as receiver, ThreadPoolExecutor(1) as pool:
            # The initial API call may still be waiting for a scan lock.
            join = pool.submit(receiver, "invites/accept", {"link": link, "path": str(dst)})
            wait_for(lambda: receiver()["stats"]["chunks_received"] >= total // 4, 120)
            interrupt(receiver)
            with contextlib.suppress(ConnectionError):
                join.result(timeout=10)
        cached = sum(1 for p in chunks.glob("*/*") if len(p.name) == 64)
        if target.exists() or not 0 < cached < total:
            raise RuntimeError("did not interrupt a partial download")
        print(f"first interruption after {cached}/{total} chunks", flush=True)
        served = sender()["stats"]["chunks_served"]
        with node(binary, root, "receiver") as receiver:
            wait_for(lambda: any(dst.glob(".tide.tmp.*")), 180)
            interrupt(receiver)
        requested = sender()["stats"]["chunks_served"] - served
        if requested != total - cached:
            raise RuntimeError(f"resume requested {requested}, expected {total - cached}")
        if target.exists():
            raise RuntimeError("did not interrupt file assembly")
        print(f"second interruption during assembly, resumed {requested} chunks", flush=True)
        served = sender()["stats"]["chunks_served"]
        with node(binary, root, "receiver") as receiver:
            wait_for(lambda: target.is_file() and receiver()["folders"][0]["files"] == 1, 180)
            if checksum(target) != expected:
                raise RuntimeError("recovered file differs from source")
            if receiver(folder)["partials"]:
                raise RuntimeError("stale partial download record")
            if sender()["stats"]["chunks_served"] != served:
                raise RuntimeError("download repeated despite complete cache")
            if set(dst.iterdir()) != {target}:
                raise RuntimeError("orphaned staging file after restart")
    for name in ["sender", "receiver"]:
        with contextlib.closing(sqlite3.connect(root / name / "tide.db")) as db:
            if db.execute("PRAGMA integrity_check").fetchall() != [("ok",)]:
                raise RuntimeError(f"{name} database did not pass integrity_check")
    print(f"verified {mib} MiB, no leftover downloads, both databases OK")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=Path("target/release/tide"))
    parser.add_argument("--mib", type=int, default=256)
    args = parser.parse_args()
    if args.mib < 128:
        parser.error("use at least 128 MiB to allow time to interrupt assembly")
    with tempfile.TemporaryDirectory(prefix="tide-recovery-") as temp:
        check_recovery(args.binary, Path(temp).resolve(), args.mib)
