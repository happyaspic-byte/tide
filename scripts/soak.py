#!/usr/bin/env python3
"""Soak three local Tide replicas for 24 hours; use --short for four rounds."""

import argparse
import random
import tempfile
import time
from contextlib import ExitStack
from hashlib import sha256
from pathlib import Path

from bench_sync import node
from check_convergence import verify


def mutate(root, folder, name, step, expected):
    # Each author owns a disjoint namespace. Reuse slots to bound tree size.
    prefix = Path(name) / '기록'
    (folder / prefix).mkdir(parents=True, exist_ok=True)
    rng = random.Random(f'tide-soak/{name}/{step}')
    staged = root / 'staged'
    # Never overwrite this file: corruption cannot be hidden by the next edit.
    if step == 0:
        sentinel = prefix / 'permanent'
        data = rng.randbytes(1048577)
        staged.write_bytes(data)
        staged.replace(folder / sentinel)
        expected[sentinel] = sha256(data).digest()
    for slot in range(8):
        relative = prefix / f'file-{slot}'
        size = 1048577 if step % 64 == 0 and slot == 0 else rng.choice([1, 255, 4097, 16384])
        data = rng.randbytes(size)
        staged.write_bytes(data)
        staged.replace(folder / relative)
        expected[relative] = sha256(data).digest()

    # Each operation occurs after the last state converged on all three nodes.
    source, dest = prefix / 'empty', prefix / 'moved'
    if step % 3 == 0:
        (folder / source).touch()
        expected[source] = sha256(b'').digest()
    elif step % 3 == 1:
        (folder / source).rename(folder / dest)
        expected[dest] = expected.pop(source)
    else:
        (folder / dest).unlink()
        del expected[dest]


def soak(binary, seconds, timeout, interval):
    with tempfile.TemporaryDirectory(prefix='tide-soak-') as tmp, ExitStack() as stack:
        root = Path(tmp).resolve()
        folders = {name: root / f'docs-{name}' for name in 'ABC'}
        sessions = {name: stack.enter_context(ExitStack()) for name in folders}
        servers = {}

        def start(name):
            servers[name] = sessions[name].enter_context(node(binary, root, name))

        for name in folders:
            start(name)
        owner = servers['A']
        fid = owner('folders', {'path': str(folders['A'])})['id']
        for name in 'BC':
            link = owner(f'folders/{fid}/invite', {})['link']
            servers[name]('invites/accept', {'link': link, 'path': str(folders[name])})

        # Keep both the databases and the oracle alive for the entire soak.
        expected = {}
        began = time.monotonic()
        step = 0
        while True:
            if step:
                verify(folders, servers, expected, timeout)
            offline = {1: 'B', 3: 'C'}.get(step % 20)
            if offline:
                sessions[offline].close()
            for name, folder in folders.items():
                mutate(root, folder, name, step, expected)
            if offline:
                start(offline)
            verify(folders, servers, expected, timeout)
            step += 1
            elapsed = time.monotonic() - began
            print(f'{elapsed:.1f}s round={step} restarted={offline or "-"} '
                  f'verified={len(expected)} files/node', flush=True)
            if step >= 4 and elapsed >= seconds:
                break
            time.sleep(min(interval, max(0, seconds - elapsed)))
        # Detect late stale updates, including those arriving after restart.
        time.sleep(1)
        verify(folders, servers, expected, timeout)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', type=Path, default=Path('target/release/tide'))
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument('--short', action='store_true')
    mode.add_argument('--seconds', type=int, default=86400, help='minimum duration')
    parser.add_argument('--timeout', type=int, default=90, help='convergence budget per round')
    parser.add_argument('--interval', type=int, default=10, help='seconds between rounds')
    args = parser.parse_args()
    if min(args.timeout, args.seconds) < 1 or args.interval < 0:
        parser.error('seconds and timeout must be positive; interval cannot be negative')
    soak(args.binary, 0 if args.short else args.seconds, args.timeout, args.interval)
