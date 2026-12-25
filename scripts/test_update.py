"""Run with python3 scripts/test_update.py on Linux."""
import hashlib
import io
import json
import platform
import subprocess
import sys
import tarfile
import tempfile
import unittest
from pathlib import Path


class LocalUpdate(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.prefix = self.root / 'install dir'
        self.channel = self.root / 'channel'
        self.channel.mkdir(mode=0o700)
        self.manifest = self.channel / 'SHA256SUMS'
        self.publish('1.2.0')

    def publish(self, version, bad=False, extra=None):
        asset = self.channel / f'tide-{version}-{platform.machine()}-unknown-linux-musl.tar.gz'
        with tarfile.open(asset, 'w:gz') as archive:
            for name in ('tide', 'tidectl'):
                data = (f'#!/bin/sh\nif [ "$1" = --version ]; then\n'
                        f'  echo "{name} {version}"\nelse\n'
                        f'  echo "{name} {version} $# $*"\nfi\n').encode()
                if bad and name == 'tidectl':
                    data += b'exit 1\n'
                entry = tarfile.TarInfo(name)
                entry.size = len(data)
                archive.addfile(entry, io.BytesIO(data))
            if extra:
                archive.addfile(tarfile.TarInfo(extra))
        digest = hashlib.sha256(asset.read_bytes()).hexdigest()
        self.manifest.write_text(f'{digest}  {asset.name}\n')
        asset.chmod(0o600)
        self.manifest.chmod(0o600)
        return asset

    def install(self, *args, fail=False, umask=-1):
        result = subprocess.run([sys.executable, Path(__file__).with_name('install.py'),
                                 '--prefix', self.prefix, *(args or [self.channel])],
                                capture_output=True, text=True, umask=umask)
        self.assertEqual(result.returncode != 0, fail, result.stderr)
        return result.stderr

    def expect_pair(self, version):
        for name in ('tide', 'tidectl'):
            result = subprocess.run([self.prefix / 'bin' / name, 'two words', 'tail'],
                                    capture_output=True, text=True, check=True)
            self.assertEqual(result.stdout.strip(), f'{name} {version} 2 two words tail')

    def test_nested_prefix_and_release_with_group_writable_umask(self):
        self.prefix = self.root / 'new' / 'nested' / 'install'
        self.install(umask=0o002)
        for directory in (self.prefix.parent.parent, self.prefix.parent, self.prefix):
            self.assertEqual(directory.stat().st_mode & 0o022, 0)
        self.assertEqual(self.active_directory().stat().st_mode & 0o777, 0o700)
        self.publish('1.3.0')
        self.install(umask=0o002)
        self.install('--rollback', umask=0o002)
        self.expect_pair('1.2.0')

    def test_opt_in_monotonic_update_and_offline_rollback(self):
        self.install()
        self.publish('1.10.0')
        self.expect_pair('1.2.0')
        self.install(self.channel, '--auto-update')
        self.publish('1.11.0')
        self.expect_pair('1.11.0')
        self.publish('1.9.0')
        self.expect_pair('1.11.0')
        self.channel.rename(self.root / 'offline')
        self.install('--rollback')
        self.expect_pair('1.10.0')
        self.channel.mkdir(mode=0o700)
        self.publish('2.0.0')
        self.expect_pair('1.10.0')

    def active_directory(self):
        home = self.prefix / '.tide-install'
        return home / json.loads((home / 'state.json').read_text())['current']['directory']

    def test_manual_upgrade_preserves_healthy_offline_rollback(self):
        self.publish('1.0.0')
        self.install()
        self.publish('2.0.0')
        self.install()
        self.expect_pair('2.0.0')
        damaged = self.active_directory()
        # Version output still matches, but the stored hash does not.
        with (damaged / 'tidectl').open('ab') as stream:
            stream.write(b'# modified\n')
        self.publish('3.0.0')
        self.install()
        self.expect_pair('3.0.0')
        self.channel.rename(self.root / 'offline')
        self.install('--rollback')
        self.expect_pair('1.0.0')
        self.assertFalse(damaged.exists())

    def test_auto_upgrade_preserves_healthy_offline_rollback(self):
        self.publish('1.0.0')
        self.install(self.channel, '--auto-update')
        self.publish('2.0.0')
        self.expect_pair('2.0.0')
        damaged = self.active_directory()
        (damaged / 'tide').unlink()
        self.publish('3.0.0')
        self.expect_pair('3.0.0')
        self.channel.rename(self.root / 'offline')
        self.install('--rollback')
        self.expect_pair('1.0.0')
        self.assertFalse(damaged.exists())

    def test_reinstall_repairs_modified_binary_without_losing_rollback(self):
        self.install()
        self.publish('2.0.0')
        self.install(self.channel, '--auto-update')
        damaged = self.active_directory()
        binary = damaged / 'tidectl'
        original = binary.read_bytes()
        # Still executable and reports the correct version. Only the hash differs.
        binary.write_bytes(original + b'# modified\n')
        self.expect_pair('2.0.0')
        self.assertEqual(self.active_directory(), damaged)
        self.install(self.channel, '--auto-update')
        self.assertEqual((self.active_directory() / 'tidectl').read_bytes(), original)
        self.assertFalse(damaged.exists())
        self.expect_pair('2.0.0')
        self.channel.rename(self.root / 'offline')
        self.install('--rollback')
        self.expect_pair('1.2.0')

    def test_reinstall_repairs_missing_and_non_executable_commands(self):
        self.install()
        (self.active_directory() / 'tide').unlink()
        self.install()
        self.expect_pair('1.2.0')
        (self.active_directory() / 'tidectl').chmod(0o600)
        self.install()
        self.expect_pair('1.2.0')
        self.assertIn('no previous release', self.install('--rollback', fail=True))

    def test_repair_requires_original_verified_archive(self):
        self.install()
        active = self.active_directory()
        asset = next(self.channel.glob('*.tar.gz'))
        asset.write_bytes(b'corrupt')
        self.install()  # Healthy binaries need no unpack.
        self.assertEqual(self.active_directory(), active)
        (active / 'tide').unlink()
        self.assertIn('SHA256', self.install(fail=True))
        self.publish('1.2.0', bad=True)
        self.assertIn('without a version bump', self.install(fail=True))
        self.assertEqual(self.active_directory(), active)
        self.assertTrue((active / 'tidectl').is_file())

    def test_bad_channel_keeps_both_commands(self):
        self.install(self.channel, '--auto-update')
        self.publish('2.0.0').write_bytes(b'corrupt')
        self.assertIn('SHA256', self.install(fail=True))
        self.expect_pair('1.2.0')
        self.publish('2.0.0', bad=True)
        self.install(fail=True)
        self.expect_pair('1.2.0')
        self.publish('2.0.0', extra='../escape')
        self.install(fail=True)
        self.expect_pair('1.2.0')
        self.manifest.unlink()
        self.expect_pair('1.2.0')

    def test_ambiguous_or_untrusted_channel(self):
        self.manifest.write_text(self.manifest.read_text() * 2)
        self.install(fail=True)
        asset = self.publish('1.2.0')
        real = asset.rename(self.root / 'outside')
        asset.symlink_to(real)
        self.install(fail=True)
        asset.unlink()
        self.publish('1.2.0')
        self.channel.chmod(0o777)
        self.install(fail=True)
        self.assertFalse((self.prefix / 'bin/tide').exists())

    def test_corrupt_rollback_does_not_switch_either_command(self):
        self.install()
        self.publish('2.0.0')
        self.install()
        old = next((self.prefix / '.tide-install').glob('1.2.0-*/tidectl'))
        with old.open('ab') as stream:
            stream.write(b'# modified\n')
        self.assertIn('SHA256', self.install('--rollback', fail=True))
        self.expect_pair('2.0.0')

    def test_disable_without_channel(self):
        self.install(self.channel, '--auto-update')
        self.manifest.unlink()
        self.install('--disable-auto-update')
        self.publish('2.0.0')
        self.expect_pair('1.2.0')

    def test_foreign_command_preserved(self):
        other = self.prefix / 'bin/tidectl'
        other.parent.mkdir(parents=True)
        other.write_text('existing')
        self.install(fail=True)
        self.assertEqual(other.read_text(), 'existing')
        self.assertFalse((self.prefix / 'bin/tide').exists())


if __name__ == '__main__':
    unittest.main()
