import hashlib
import tarfile
import tempfile
import unittest
import zipfile
from pathlib import Path

from package import package, checksums


class ReleaseTest(unittest.TestCase):
    def test_installer_layout(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for name in ('tide', 'tidectl', 'tide.exe', 'tidectl.exe'):
                (root / name).write_bytes(name.encode())
                (root / name).chmod(0o755)
            linux = package(root, root, '1.2.3', 'aarch64-unknown-linux-musl')
            self.assertEqual(linux.name, 'tide-1.2.3-aarch64-unknown-linux-musl.tar.gz')
            with tarfile.open(linux) as archive:
                self.assertEqual(archive.getnames(), ['tide', 'tidectl'])
                for member in archive:
                    self.assertTrue(member.isfile() and member.mode & 0o111)
                    self.assertEqual(archive.extractfile(member).read(), member.name.encode())
            windows = package(root, root, '1.2.3', 'x86_64-pc-windows-msvc')
            with zipfile.ZipFile(windows) as archive:
                for name in ('tide.exe', 'tidectl.exe', 'Start-Tide.cmd'):
                    self.assertTrue(archive.read(name))
            checksums(root, [windows, linux])
            self.assertEqual((root / 'SHA256SUMS').read_bytes(), b''.join(
                f'{hashlib.sha256(p.read_bytes()).hexdigest()}  {p.name}\n'.encode()
                for p in [linux, windows]
            ))

    def test_refuse_symlink_in_installer_archive(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / 'tide').write_bytes(b'wrong executable')
            (root / 'tide').chmod(0o755)
            (root / 'tidectl').symlink_to('tide')
            with self.assertRaises(ValueError):
                package(root, root, '1.2.3', 'x86_64-unknown-linux-musl')


if __name__ == '__main__':
    unittest.main()
