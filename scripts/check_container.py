#!/usr/bin/env python3
"""Run two disposable tide containers without publishing any host ports."""

import argparse
import json
import os
import secrets
import subprocess
import time
import uuid


def docker(*args, env=None):
    result = subprocess.run(
        ["docker", *args], check=False, text=True, capture_output=True, timeout=45, env=env
    )
    if result.returncode:
        # Do not echo command arguments: an invite link may be present.
        raise RuntimeError(f"docker {args[0]} failed ({result.returncode})")
    return result.stdout.strip()


def cli(name, *args):
    return json.loads(docker("exec", name, "tidectl", "--json", *args))


def wait_for(check):
    until = time.monotonic() + 25
    while time.monotonic() < until:
        try:
            if check():
                return
        except (RuntimeError, ValueError):
            # The daemon can still be starting or the file not yet installed.
            pass
        time.sleep(0.2)
    raise TimeoutError("container did not reach the expected state")


def verify(image):
    network = "tide-check-" + uuid.uuid4().hex[:12]
    sender, receiver = network + "-a", network + "-b"
    created = []
    docker("network", "create", "--internal", network)
    try:
        for name in (sender, receiver):
            created.append(
                docker(
                    "run",
                    "--pull=never",
                    "--detach",
                    "--network",
                    network,
                    "--name",
                    name,
                    "--env",
                    "TIDE_API_TOKEN",
                    image,
                    "serve",
                    "--no-tailscale",
                    "--api-listen",
                    "0.0.0.0:8787",
                    "--listen",
                    "0.0.0.0:7654",
                    "--advertise-addr",
                    name + ":7654",
                    "--data-dir",
                    "/data",
                    "--device-name",
                    name,
                    env={**os.environ, "TIDE_API_TOKEN": secrets.token_hex(32)},
                )
            )
            wait_for(lambda name=name: cli(name, "status")["device_name"] == name)
            if docker("exec", name, "id", "-un") != "tide":
                raise AssertionError("expected the unprivileged tide user")
        folder = cli(sender, "folder", "add", "/folders/docs", "--name", "Docs")["id"]
        docker("exec", sender, "sh", "-c", "printf 'first' > /folders/docs/note")
        cli(sender, "folder", "rescan", folder[:12])
        link = cli(sender, "invite", "Docs")["link"]
        cli(receiver, "join", link, "/folders/copy")
        wait_for(lambda: docker("exec", receiver, "cat", "/folders/copy/note") == "first")
        print("Containers OK: non-root, isolated network, invitation, first transfer", flush=True)

        docker("stop", "--time", "12", receiver)
        if docker("inspect", "--format", "{{.State.ExitCode}}", receiver) != "0":
            raise AssertionError("unclean SIGTERM exit")
        docker("exec", sender, "sh", "-c", "printf 'while-offline' > /folders/docs/note")
        cli(sender, "folder", "rescan", "Docs")
        docker("start", receiver)
        wait_for(lambda: docker("exec", receiver, "cat", "/folders/copy/note") == "while-offline")
        docker("exec", receiver, "sh", "-c", "printf 'returned' > /folders/copy/from-b")
        wait_for(lambda: docker("exec", sender, "cat", "/folders/docs/from-b") == "returned")
        if not cli(sender, "folder", "gc", "Docs")["dry_run"]:
            raise AssertionError("cleanup should default to preview")
        print("Containers OK: SIGTERM exit, restart, reverse transfer, cleanup preview")
    finally:
        try:
            if created:
                docker("rm", "--force", "--volumes", *created)
        finally:
            docker("network", "rm", network)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--image", default="tide:local-verification", help="locally built image")
    verify(parser.parse_args().image)
