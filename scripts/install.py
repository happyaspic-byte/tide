#!/usr/bin/python3 -I
"""Install Tide for the current Linux user from a trusted local channel.

  python3 scripts/install.py ./dist [--auto-update]
  python3 scripts/install.py --disable-auto-update
  python3 scripts/install.py --rollback

Add PREFIX/bin to PATH. Run the installer again for manual updates. Only
--auto-update opts into checking on each launch; running daemons aren't
restarted. Rollback disables automatic updates. No network requests.

Trust the channel as executable code: SHA256SUMS detects corruption, not a
malicious publisher. Never use a peer-writable sync folder. Supply one
sha256sum entry for tide-X.Y.Z-ARCH-unknown-linux-musl.tar.gz containing
only tide and tidectl. Use private or root-controlled paths throughout.
"""
import argparse
import fcntl
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import shutil
import stat
import subprocess
import sys
import tarfile
import tempfile
import zlib

COMMANDS = ('tide', 'tidectl')
LIMIT = 256 * 1024 * 1024
UPDATE_ERRORS = (OSError, ValueError, tarfile.TarError, EOFError, zlib.error,
                 subprocess.SubprocessError)


def trusted(path, directory=True):
    info = path.lstat()
    expected = stat.S_ISDIR if directory else stat.S_ISREG
    if not expected(info.st_mode) or info.st_uid not in (0, os.geteuid()):
        raise ValueError(f'untrusted owner, symlink or wrong file type: {path}')
    if info.st_mode & 0o022:
        raise ValueError(f'group/world writable: {path}')


def check_tree(path):
    for parent in reversed(path.parents):
        info = parent.lstat()
        # Allow /tmp above a private directory, never as the channel itself.
        if info.st_uid == 0 and stat.S_ISDIR(info.st_mode) and info.st_mode & stat.S_ISVTX:
            continue
        trusted(parent)
    trusted(path)


def candidate(channel):
    check_tree(channel)
    manifest = channel / 'SHA256SUMS'
    trusted(manifest, directory=False)
    arch = platform.machine()
    if arch not in ('x86_64', 'aarch64'):
        raise ValueError(f'unsupported Linux architecture: {arch}')
    pattern = rf'tide-([0-9]+\.[0-9]+\.[0-9]+)-{arch}-unknown-linux-musl\.tar\.gz'
    matches = []
    with manifest.open(encoding='ascii') as stream:
        for line in stream:
            entry = re.fullmatch(r'([0-9A-Fa-f]{64}) [ *]([^/\s]+)', line.rstrip('\n'))
            if not entry:
                raise ValueError('invalid SHA256SUMS entry')
            digest, name = entry.groups()
            match = re.fullmatch(pattern, name)
            if match:
                matches.append((match[1], channel / name, digest.lower()))
    if len(matches) != 1:
        raise ValueError(f'expected one {arch} Linux release in SHA256SUMS')
    return matches[0]


def unpack(asset, expected, stage):
    trusted(asset, directory=False)
    # Hash the private snapshot, not a pathname that could change before use.
    with tempfile.TemporaryFile(dir=stage) as snapshot:
        digest = hashlib.sha256()
        with asset.open('rb') as source:
            while chunk := source.read(1024 * 1024):
                if snapshot.tell() + len(chunk) > LIMIT:
                    raise ValueError('release archive too large')
                digest.update(chunk)
                snapshot.write(chunk)
        if digest.hexdigest() != expected:
            raise ValueError(f'SHA256 mismatch: {asset}')
        snapshot.seek(0)
        remaining = set(COMMANDS)
        hashes = {}
        with tarfile.open(fileobj=snapshot, mode='r:gz') as archive:
            for member in archive:
                if (member.name not in remaining or not member.isfile()
                        or not 0 < member.size <= LIMIT):
                    raise ValueError(f'invalid archive member: {member.name!r}')
                remaining.remove(member.name)
                binary = stage / member.name
                with archive.extractfile(member) as source, binary.open('xb') as dest:
                    binary_hash = hashlib.sha256()
                    while chunk := source.read(1024 * 1024):
                        binary_hash.update(chunk)
                        dest.write(chunk)
                    hashes[member.name] = binary_hash.hexdigest()
                binary.chmod(0o700)
        if remaining:
            raise ValueError('incomplete release')
        return hashes


def probe(directory, version):
    for name in COMMANDS:
        output = subprocess.check_output([directory / name, '--version'], timeout=10,
                                         stdin=subprocess.DEVNULL, text=True)
        if output.split() not in ([cmd, version] for cmd in COMMANDS):
            raise ValueError(f'{name} did not report version {version}')


def number(version):
    return tuple(map(int, version.split('.')))


def verify_installed(directory, release):
    trusted(directory)
    for name in COMMANDS:
        binary = directory / name
        trusted(binary, directory=False)
        if not os.access(binary, os.X_OK):
            raise ValueError(f'not executable: {binary}')
        digest = hashlib.sha256()
        with binary.open('rb') as source:
            while chunk := source.read(1024 * 1024):
                digest.update(chunk)
        if digest.hexdigest() != release['hashes'][name]:
            raise ValueError(f'SHA256 mismatch: {binary}')


def update(home, state, channel, automatic):
    version, asset, digest = candidate(channel)
    current = state.get('current')
    previous = current
    if current:
        incoming = number(version)
        installed = number(current['version'])
        if incoming < installed:
            if automatic:
                return
            raise ValueError('refusing downgrade; use --rollback')
        if incoming == installed:
            if current['sha256'] != digest:
                raise ValueError('release changed without a version bump')
            if automatic:
                return
        try:
            verify_installed(home / current['directory'], current)
        except (OSError, ValueError):
            # Neither repairs nor upgrades should displace rollback with damaged files.
            previous = state.get('previous')
        else:
            if incoming == installed:
                return

    with tempfile.TemporaryDirectory(dir=home) as tmp:
        stage = Path(tmp) / 'release'
        stage.mkdir(mode=0o700)
        hashes = unpack(asset, digest, stage)
        probe(stage, version)
        target = home / f'{version}-{digest}'
        if os.path.lexists(target):
            # Reinstall after rollback or interrupted activation. Never replace
            # a live directory, even if the channel republishes the same bits.
            target = home / f'{version}-{digest}-{Path(tmp).name}'
        stage.rename(target)
    state['previous'] = previous
    state['current'] = dict(version=version, sha256=digest, directory=target.name, hashes=hashes)


def save(home, state):
    # A single rename commits both commands, rollback history and opt-in.
    with tempfile.TemporaryDirectory(dir=home) as tmp:
        pending = Path(tmp) / 'state'
        with pending.open('w') as stream:
            json.dump(state, stream)
            stream.flush()
            os.fsync(stream.fileno())
        pending.replace(home / 'state.json')


def configure(prefix, home, state, args):
    if args.rollback:
        previous = state.get('previous')
        if not previous:
            raise ValueError('no previous release')
        directory = home / previous['directory']
        verify_installed(directory, previous)
        probe(directory, previous['version'])
        state['current'], state['previous'] = previous, state['current']
        state.pop('channel', None)
    elif args.disable_auto_update:
        if not state:
            raise ValueError('not installed')
        state.pop('channel', None)
    else:
        bindir = prefix / 'bin'
        bindir.mkdir(mode=0o755, exist_ok=True)
        trusted(bindir)
        launcher = home / 'launch.py'
        links = [bindir / name for name in COMMANDS]
        for link in links:
            if os.path.lexists(link) and (not link.is_symlink() or os.readlink(link) != str(launcher)):
                raise ValueError(f'refusing to replace {link}')
        channel = Path(os.path.abspath(args.channel.expanduser()))
        update(home, state, channel, False)
        if args.auto_update:
            state['channel'] = str(channel)
        else:
            state.pop('channel', None)
        with tempfile.TemporaryDirectory(dir=home) as tmp:
            script = Path(tmp) / 'launch.py'
            shutil.copyfile(__file__, script)
            script.chmod(0o700)
            script.replace(launcher)
        for link in links:
            if not link.is_symlink():
                link.symlink_to(launcher)
    save(home, state)
    print(f"Tide {state['current']['version']} in {prefix / 'bin'}; "
          f"automatic updates: {state.get('channel', 'off')}")


def main():
    if sys.platform != 'linux':
        raise ValueError('Linux required')
    command = Path(__file__).name
    launching = command in COMMANDS
    if launching:
        home = Path(__file__).resolve().parent
    else:
        parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
        parser.add_argument('--prefix', type=Path, default=Path.home() / '.local')
        parser.add_argument('channel', type=Path, nargs='?')
        mode = parser.add_mutually_exclusive_group()
        mode.add_argument('--auto-update', action='store_true')
        mode.add_argument('--disable-auto-update', action='store_true')
        mode.add_argument('--rollback', action='store_true')
        args = parser.parse_args()
        if bool(args.channel) == (args.rollback or args.disable_auto_update):
            parser.error('specify a channel or one offline action')
        prefix = Path(os.path.abspath(args.prefix.expanduser()))
        # parents=True would create intermediate directories with default permissions.
        for parent in reversed(prefix.parents):
            if not parent.exists():
                parent.mkdir(mode=0o755, exist_ok=True)
        prefix.mkdir(mode=0o755, exist_ok=True)
        check_tree(prefix)
        home = prefix / '.tide-install'
        home.mkdir(mode=0o700, exist_ok=True)
    check_tree(home)
    if home.stat().st_uid != os.geteuid():
        raise ValueError('run as the installation owner')
    with (home / 'lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        record = home / 'state.json'
        state = json.loads(record.read_text()) if record.exists() else {}
        old = state.get('previous')
        current = state.get('current')
        if launching:
            if state.get('channel'):
                try:
                    update(home, state, Path(state['channel']), True)
                    if state['current'] != current:
                        save(home, state)
                except UPDATE_ERRORS as error:
                    print(f'Tide update skipped: {error}', file=sys.stderr)
                    state['current'] = current
                    state['previous'] = old
        else:
            configure(prefix, home, state, args)
        # Only prune displaced releases after committing the new pair and history.
        for release in (old, current):
            if release and release not in (state['current'], state.get('previous')):
                shutil.rmtree(home / release['directory'], ignore_errors=True)
        if launching:
            # The non-inheritable lock closes on exec, not before path lookup.
            os.execv(home / state['current']['directory'] / command, sys.argv)


if __name__ == '__main__':
    try:
        main()
    except UPDATE_ERRORS as exc:
        sys.exit(f'Tide installation failed: {exc}')
