#!/usr/bin/env python3
"""Package a native Cargo release build, or seal the complete channel (Python 3.11+)."""

import argparse
import hashlib
import re
import tarfile
import tomllib
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
WINDOWS = 'x86_64-pc-windows-msvc'
TARGETS = ('x86_64-unknown-linux-musl', 'aarch64-unknown-linux-musl', WINDOWS)


def filename(version, target):
    suffix = 'zip' if target == WINDOWS else 'tar.gz'
    return f'tide-{version}-{target}.{suffix}'


def package(build, output, version, target):
    archive = output / filename(version, target)
    suffix = '.exe' if target == WINDOWS else ''
    binaries = [build / (name + suffix) for name in ('tide', 'tidectl')]
    for path in binaries:
        if path.is_symlink() or not path.is_file() or not path.stat().st_size:
            raise ValueError(f'expected nonempty regular file: {path}')
        if target != WINDOWS and not path.stat().st_mode & 0o111:
            raise ValueError(f'not executable: {path}')
    if target == WINDOWS:
        with zipfile.ZipFile(archive, 'w', zipfile.ZIP_DEFLATED) as bundle:
            for path in [*binaries, ROOT / 'scripts/Start-Tide.cmd', ROOT / 'docs/WINDOWS.md']:
                bundle.write(path, path.name)
    else:
        with tarfile.open(archive, 'w:gz', dereference=True) as bundle:
            for path in binaries:
                bundle.add(path, arcname=path.name, recursive=False)
    return archive


def checksums(output, archives):
    lines = []
    for path in sorted(archives):
        with path.open('rb') as data:
            digest = hashlib.file_digest(data, 'sha256').hexdigest()
        lines.append(f'{digest}  {path.name}\n')
    (output / 'SHA256SUMS').write_bytes(''.join(lines).encode('ascii'))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('target', choices=(*TARGETS, 'checksums'))
    parser.add_argument('--output', type=Path, default=ROOT / 'target/dist')
    parser.add_argument('--tag', help='require vX.Y.Z matching Cargo.toml')
    args = parser.parse_args()
    with (ROOT / 'Cargo.toml').open('rb') as manifest:
        version = tomllib.load(manifest)['workspace']['package']['version']
    if not re.fullmatch(r'[0-9]+\.[0-9]+\.[0-9]+', version):
        parser.error('expected stable workspace version X.Y.Z')
    if args.tag is not None and args.tag != f'v{version}':
        parser.error(f'expected tag v{version}')
    args.output.mkdir(parents=True, exist_ok=True)
    if args.target == 'checksums':
        expected = {args.output / filename(version, target) for target in TARGETS}
        if set(args.output.iterdir()) - {args.output / 'SHA256SUMS'} != expected:
            parser.error('expected exactly one current archive per release target')
        checksums(args.output, expected)
    else:
        build = ROOT / 'target' / args.target / 'release'
        print(package(build, args.output, version, args.target))


if __name__ == '__main__':
    main()
