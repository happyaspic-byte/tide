#!/usr/bin/env python3
"""Measure real local sync with two disposable tide nodes. Python 3.9+."""

import argparse
import contextlib
import http.client
import json
import os
import select
import signal
import socket
import statistics
import subprocess
import sys
import tempfile
import threading
import time
from collections import deque
from dataclasses import dataclass
from pathlib import Path
from typing import Callable


def wait_for(check, seconds):
    until = time.monotonic() + seconds
    while not check():
        if time.monotonic() > until:
            raise TimeoutError(f"condition not met in {seconds}s")
        time.sleep(0.02)


@dataclass
class RunningNode:
    process: subprocess.Popen
    port: int
    request: Callable

    def __call__(self, *args, **kwargs):
        return self.request(*args, **kwargs)


@contextlib.contextmanager
def delayed_loopback(address, rtt_ms):
    """Add delay only to this test's local TCP stream, leaving the host alone."""
    if not rtt_ms:
        yield address
        return

    stop = threading.Event()
    connected = threading.Event()

    def exchange():
        while not stop.is_set():
            if not select.select([listener], [], [], 0.1)[0]:
                continue
            incoming, _ = listener.accept()
            with incoming, socket.create_connection(("127.0.0.1", peer_port)) as outgoing:
                connected.set()
                for sock in (incoming, outgoing):
                    sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                # Use timestamps, not a sleep per read. Independent in-flight
                # messages must overlap as they would on a real network.
                pending = deque()
                try:
                    while not stop.is_set():
                        while pending and pending[0][0] <= time.monotonic():
                            _, dest, data = pending.popleft()
                            dest.sendall(data)
                        timeout = max(0, pending[0][0] - time.monotonic()) if pending else 0.1
                        for src in select.select([incoming, outgoing], [], [], timeout)[0]:
                            data = src.recv(65536)
                            if not data:
                                return
                            dest = outgoing if src is incoming else incoming
                            pending.append((time.monotonic() + rtt_ms / 2000, dest, data))
                except ConnectionError:
                    return

    peer_port = int(address.split(":")[1])
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen(1)
        thread = threading.Thread(target=exchange, daemon=True)
        thread.start()
        try:
            yield f"127.0.0.1:{listener.getsockname()[1]}"
            if not connected.is_set():
                raise RuntimeError("test did not use the delayed loopback connection")
        finally:
            stop.set()
            thread.join(timeout=2)


@contextlib.contextmanager
def node(binary, root, name, rtt_ms=0):
    # Reserve both ports together. Do not use a running instance's data or API.
    with socket.socket() as peer, socket.socket() as api:
        for sock in [peer, api]:
            sock.bind(("127.0.0.1", 0))
        address = f"127.0.0.1:{peer.getsockname()[1]}"
        port = api.getsockname()[1]
        # Hold the listener port until the delay endpoint is reserved too.
        delay = contextlib.ExitStack()
        advertised = delay.enter_context(delayed_loopback(address, rtt_ms))
    with delay, serve(binary, root, name, address, advertised, port) as server:
        yield server


@contextlib.contextmanager
def serve(binary, root, name, address, advertised, port):
    cmd = [
        # The installed launcher selects tide or tidectl from its symlink name.
        str(binary.absolute()),
        "serve",
        "--data-dir",
        str(root / name),
        "--listen",
        address,
        "--advertise-addr",
        advertised,
        "--api-listen",
        f"127.0.0.1:{port}",
        "--device-name",
        name,
        "--no-tailscale",
        "--sync-tick-ms",
        "100",
    ]
    env = {k: v for k, v in os.environ.items() if not k.startswith("TIDE_")}
    server = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, env=env)

    def request(path="status", body=None):
        if server.poll() is not None:
            raise RuntimeError(f"{name} stopped with {server.returncode}")
        client = http.client.HTTPConnection("127.0.0.1", port, timeout=300)
        try:
            data = json.dumps(body) if body is not None else None
            client.request(
                "POST" if data else "GET",
                "/api/" + path,
                data,
                {"Content-Type": "application/json"},
            )
            response = client.getresponse()
            if response.status != 200:
                raise RuntimeError(f"{name} {path} returned {response.status}")
            return json.load(response)
        finally:
            client.close()

    def ready():
        try:
            return request()["device_name"] == name
        except ConnectionRefusedError:
            return False

    try:
        wait_for(ready, 15)
        yield RunningNode(server, port, request)
    finally:
        if server.poll() is None:
            server.send_signal(signal.SIGINT)
            try:
                server.wait(10)
            except subprocess.TimeoutExpired:
                server.kill()
                server.wait()
                raise


def benchmark(args, root):
    src, dst = root / "src", root / "dst"
    src.mkdir()
    for i in range(args.files):
        (src / f"{i:08}.txt").write_bytes(f"tide record {i:08}\n".encode())
    if args.rtt_ms:
        print(f"added round-trip delay {args.rtt_ms} ms on loopback", flush=True)
    with (
        node(args.binary, root, "sender", args.rtt_ms) as a,
        node(args.peer or args.binary, root, "receiver") as b,
    ):
        start = time.monotonic()
        folder = "folders/" + a("folders", {"path": str(src)})["id"]
        indexed = time.monotonic() - start
        start = time.monotonic()
        link = a(folder + "/invite", {})["link"]
        b("invites/accept", {"link": link, "path": str(dst)})
        wait_for(lambda: b()["folders"][0]["files"] == args.files, args.timeout)
        initial = time.monotonic() - start
        for path in src.iterdir():
            if path.read_bytes() != (dst / path.name).read_bytes():
                raise ValueError("content mismatch on " + path.name)
        print(f"{args.files} files, index {indexed:.3f}s, initial sync {initial:.3f}s", flush=True)
        time.sleep(1.2)
        before = a()["stats"]
        time.sleep(3)
        after = a()["stats"]
        edits = []
        path = src / "00000000.txt"
        for i in range(args.edits):
            data = f"edit {i:08}\n".encode()
            start = time.monotonic()
            path.write_bytes(data)
            wait_for(lambda data=data: (dst / path.name).read_bytes() == data, 15)
            edits.append(time.monotonic() - start)
        time.sleep(1.2)
        final = a()["stats"]
        for base in (src, dst):
            if sum(1 for _ in base.iterdir()) != args.files:
                raise ValueError("unexpected files after edits")
        print(f"{len(edits)} edits, median {statistics.median(edits):.3f}s, max {max(edits):.3f}s")
        for key in ("index_entries_sent", "index_batches_sent", "chunks_served", "files_examined"):
            if key in final:
                print(f"{key}: idle {after[key] - before[key]}, edits {final[key] - after[key]}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=Path("target/release/tide"))
    parser.add_argument("--peer", type=Path, help="optional second binary for compatibility checks")
    parser.add_argument(
        "--rtt-ms", type=int, default=0, help="additional round-trip delay on loopback"
    )
    parser.add_argument("--files", type=int, default=1000)
    parser.add_argument("--edits", type=int, default=5)
    parser.add_argument("--timeout", type=int, default=300)
    options = parser.parse_args()
    if not 0 <= options.rtt_ms <= 1000:
        parser.error("use a delay from 0 to 1000 ms")
    if min(options.files, options.edits, options.timeout) < 1:
        parser.error("counts and timeout must be positive")
    with tempfile.TemporaryDirectory(prefix="tide-bench-") as work:
        benchmark(options, Path(work).resolve())
    if sys.platform == "linux":
        import resource

        # On Linux RUSAGE_CHILDREN returns aggregate CPU time and the
        # largest individual child RSS, not a sum of the nodes' peaks.
        usage = resource.getrusage(resource.RUSAGE_CHILDREN)
        print(
            f"nodes CPU {usage.ru_utime + usage.ru_stime:.3f}s, "
            f"largest node peak RSS {usage.ru_maxrss / 1024:.1f} MiB"
        )
