"""Disposable offline CLI tests; no release binaries are executed."""

import hashlib
import io
from pathlib import Path
import subprocess
import sys
import tarfile
import tempfile
import unittest


SCRIPT = Path(__file__).with_name('install-candidate.py')
BINS = ('zerohome', 'zerohome-media-worker', 'zerohome-retention')


def sha(data):
    return hashlib.sha256(data).hexdigest()


def manifest(files):
    return ''.join(f'{sha(files[name])}  {name}\n' for name in ('BUILDINFO', 'LICENSE', *BINS)).encode()


class CandidateTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.base = Path(temp.name).resolve()
        self.root = self.base / 'versions'
        self.current = self.root / 'current'
        self.archive = self.base / 'bundle.tar.gz'

    def bundle(self, revision='a', arch='amd64', machine=62, change=None, extra=None):
        files = {
            'BUILDINFO': (f'revision={revision * 40}\ntoolchain=go1.26.8\nplatform=linux/{arch}\ncgo=0\n').encode(),
            'LICENSE': b'test',
        }
        for name in BINS:
            files[name] = b'\x7fELF\x02\x01\x01'.ljust(18, b'\0') + bytes([machine]).ljust(46, b'\0')
        files['SHA256SUMS'] = manifest(files)
        if change:
            change(files)
        with tarfile.open(self.archive, 'w:gz', format=tarfile.GNU_FORMAT) as tar:
            directory = tarfile.TarInfo('./')
            directory.type = tarfile.DIRTYPE
            tar.addfile(directory)
            for name, data in files.items():
                member = tarfile.TarInfo('./' + name)
                member.size = len(data)
                member.mode = 0o755 if name in BINS else 0o644
                tar.addfile(member, io.BytesIO(data))
            if extra:
                member = tarfile.TarInfo(extra[0])
                member.type = extra[1]
                if member.islnk() or member.issym():
                    member.linkname = '../outside'
                if member.isreg():
                    member.size = 1
                    tar.addfile(member, io.BytesIO(b'x'))
                else:
                    tar.addfile(member)
        return sha(self.archive.read_bytes())

    def cli(self, digest, command='install', arch='amd64', ok=True):
        args = [sys.executable, '-I', SCRIPT, command, '--root', self.root, '--arch', arch, '--sha256', digest]
        if command == 'install':
            args.append(self.archive)
        result = subprocess.run(args, capture_output=True, text=True, timeout=10)
        self.assertEqual(result.returncode, 0 if ok else 2, result.stderr)
        if ok:
            self.assertEqual(self.current.readlink(), Path(digest))

    def test_round_trip(self):
        first = self.bundle()
        self.cli(first)
        self.assertEqual(self.root.stat().st_mode & 0o777, 0o700)
        self.assertEqual((self.current / 'zerohome').stat().st_mode & 0o777, 0o700)
        self.cli(first, ok=False)
        second = self.bundle('b')
        self.cli(second)
        self.archive.unlink()
        self.cli(first, 'select')
        self.cli(second, 'select')
        self.cli(first, 'select', arch='arm64', ok=False)
        self.cli('../outside', 'select', ok=False)
        self.cli('0' * 64, 'select', ok=False)
        old = self.root / first
        (old / 'LICENSE').write_bytes(b'changed')
        (old / 'SHA256SUMS').write_bytes(manifest({p.name: p.read_bytes() for p in old.iterdir()}))
        self.cli(first, 'select', ok=False)
        (old / 'LICENSE').unlink()
        (old / 'LICENSE').symlink_to(self.current / 'LICENSE')
        self.cli(first, 'select', ok=False)
        self.assertEqual(self.current.readlink(), Path(second))

    def test_invalid_installs_preserve_current(self):
        good = self.bundle(arch='arm64', machine=183)
        self.cli(good, arch='arm64')
        before = set(self.root.iterdir())
        self.bundle()
        self.cli('0' * 64, ok=False)
        self.cli(self.bundle(arch='arm64'), ok=False)
        self.cli(self.bundle(machine=183), ok=False)
        self.cli(self.bundle(change=lambda files: files.update(LICENSE=b'changed')), ok=False)
        self.cli(self.bundle(change=lambda files: files.pop('zerohome-retention')), ok=False)
        self.cli(self.bundle(change=lambda files: files.update(SHA256SUMS=b'')), ok=False)
        for name, kind in [('../outside', tarfile.REGTYPE), (str(self.base / 'outside'), tarfile.REGTYPE),
                           ('./LICENSE', tarfile.REGTYPE), ('extra', tarfile.REGTYPE),
                           ('link', tarfile.SYMTYPE), ('hardlink', tarfile.LNKTYPE), ('fifo', tarfile.FIFOTYPE)]:
            with self.subTest(name=name):
                self.cli(self.bundle(extra=(name, kind)), ok=False)
        self.assertFalse((self.base / 'outside').exists())
        self.assertEqual(set(self.root.iterdir()), before)
        self.assertEqual(self.current.readlink(), Path(good))

    def test_unsafe_destination(self):
        digest = self.bundle()
        self.root.symlink_to(self.base)
        self.cli(digest, ok=False)
        self.root.unlink()
        self.root.mkdir()
        self.root.chmod(0o755)
        self.cli(digest, ok=False)
        self.root.chmod(0o700)
        self.current.write_bytes(b'keep')
        self.cli(digest, ok=False)
        self.assertEqual(self.current.read_bytes(), b'keep')
        self.current.unlink()
        self.current.symlink_to('..')
        self.cli(digest, ok=False)
        self.assertEqual(self.current.readlink(), Path('..'))


if __name__ == '__main__':
    unittest.main()
