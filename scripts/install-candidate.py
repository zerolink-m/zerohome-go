#!/usr/bin/env -S python3 -I
"""Offline Linux candidate installer. Never runs bundle contents.

Use a dedicated, empty 0700 directory under a trusted parent (or a new path).
Obtain each archive SHA-256 independently, not from the bundle or its sidecar.

  python3 -I scripts/install-candidate.py install --root /private/demo --arch amd64 --sha256 HASH ./bundle.tar.gz
  python3 -I scripts/install-candidate.py select --root /private/demo --arch amd64 --sha256 PREVIOUS_HASH

Each install requires a fresh version; select rechecks a previous one against
its local receipt. Keep the root private and trusted between invocations.
"""

import argparse
import fcntl
import hashlib
import os
from pathlib import Path
import re
import stat
import tarfile
import tempfile


BINARIES = ('zerohome', 'zerohome-media-worker', 'zerohome-retention')
PAYLOAD = ('BUILDINFO', 'LICENSE', *BINARIES)
FILES = (*PAYLOAD, 'SHA256SUMS')
MACHINES = {'amd64': 62, 'arm64': 183}
MAX_ARCHIVE = 512 << 20


def require(condition, message):
    if not condition:
        raise ValueError(message)


def private_directory(path):
    info = path.lstat()
    require(stat.S_ISDIR(info.st_mode) and info.st_uid == os.geteuid()
            and stat.S_IMODE(info.st_mode) == 0o700, f'expected owned private directory: {path}')


def limit(name):
    if name in BINARIES:
        return 128 << 20
    return (1 << 20) if name == 'LICENSE' else 4096


def extract(archive, digest, stage):
    # Hash a bounded private snapshot before parsing; never reopen the input.
    require(stat.S_ISREG(archive.lstat().st_mode), 'expected regular local archive')
    with tempfile.TemporaryFile(dir=stage) as snapshot:
        sha = hashlib.sha256()
        with archive.open('rb') as source:
            while chunk := source.read(1 << 20):
                require(snapshot.tell() + len(chunk) <= MAX_ARCHIVE, 'archive too large')
                sha.update(chunk)
                snapshot.write(chunk)
        require(sha.hexdigest() == digest, 'archive SHA-256 mismatch')
        snapshot.seek(0)
        seen = set()
        with tarfile.open(fileobj=snapshot, mode='r|*') as bundle:
            for member in bundle:
                require(member.name not in seen, 'duplicate archive entry')
                seen.add(member.name)
                if member.name == '.' and member.isdir() and member.size == 0:
                    continue
                name = member.name.removeprefix('./')
                require(name in FILES and member.type in (tarfile.REGTYPE, tarfile.AREGTYPE)
                        and not member.linkname and member.sparse is None
                        and 0 < member.size <= limit(name), 'unexpected archive entry')
                # Only open allowlisted basenames. Never apply tar ownership or modes.
                path = stage / name
                with bundle.extractfile(member) as src, path.open('xb') as dst:
                    while chunk := src.read(1 << 20):
                        dst.write(chunk)
                path.chmod(0o700 if name in BINARIES else 0o600)


def verify(version, arch):
    private_directory(version)
    require(set(os.listdir(version)) == set(FILES), 'incorrect bundle file set')
    for name in FILES:
        info = (version / name).lstat()
        mode = 0o700 if name in BINARIES else 0o600
        require(stat.S_ISREG(info.st_mode) and info.st_nlink == 1 and info.st_uid == os.geteuid()
                and stat.S_IMODE(info.st_mode) == mode and 0 < info.st_size <= limit(name),
                f'unsafe installed file: {name}')

    metadata = (version / 'BUILDINFO').read_text(encoding='ascii')
    require(re.fullmatch(r'revision=[0-9a-f]{40}\ntoolchain=go1\.26\.8\n'
                         rf'platform=linux/{arch}\ncgo=0\n?', metadata), 'invalid or incompatible BUILDINFO')
    checksums = bytearray()
    for name in PAYLOAD:
        with (version / name).open('rb') as src:
            if name in BINARIES:
                header = src.read(64)
                require(len(header) == 64 and header[:7] == b'\x7fELF\x02\x01\x01'
                        and int.from_bytes(header[18:20], 'little') == MACHINES[arch],
                        f'incompatible ELF: {name}')
                src.seek(0)
            digest = hashlib.file_digest(src, 'sha256').hexdigest()
            checksums.extend(f'{digest}  {name}\n'.encode('ascii'))
    require((version / 'SHA256SUMS').read_bytes() == checksums, 'invalid SHA256SUMS')
    return hashlib.sha256(checksums).hexdigest()


def run(root, arch, digest, archive=None):
    require(re.fullmatch('[a-f0-9]{64}', digest), 'expected independent lowercase SHA-256')
    require(arch in MACHINES, 'unsupported Linux architecture')
    require(root.is_absolute() and root.resolve() == root, 'use an absolute root without links or traversal')
    if archive is not None:
        root.mkdir(mode=0o700, exist_ok=True)
    private_directory(root)
    fd = os.open(root, os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        current = root / 'current'
        if os.path.lexists(current):
            previous = os.readlink(current)
            require(re.fullmatch('[a-f0-9]{64}', previous), 'unexpected current link')
            private_directory(root / previous)
            previous_record = (root / f'.{previous}.sha256').lstat()
            require(stat.S_ISREG(previous_record.st_mode) and previous_record.st_size == 64,
                    'not an installer-managed root')
        else:
            require(not os.listdir(root), 'initial root must be empty')

        version = root / digest
        receipt = root / f'.{digest}.sha256'
        with tempfile.TemporaryDirectory(dir=root) as tmp:
            work = Path(tmp)
            link = work / 'next'
            link.symlink_to(digest)
            if archive is None:
                expected = verify(version, arch)
                info = receipt.lstat()
                require(stat.S_ISREG(info.st_mode) and info.st_nlink == 1 and info.st_size == 64
                        and receipt.read_bytes() == expected.encode('ascii'), 'invalid install receipt')
                link.replace(current)
            else:
                require(not os.path.lexists(version) and not os.path.lexists(receipt),
                        'version already exists; use select')
                stage = work / 'bundle'
                stage.mkdir(mode=0o700)
                extract(archive, digest, stage)
                manifest = verify(stage, arch)
                record = work / 'receipt'
                record.write_bytes(manifest.encode('ascii'))
                stage.rename(version)
                try:
                    record.rename(receipt)
                    link.replace(current)
                except OSError:
                    version.rename(stage)
                    receipt.unlink(missing_ok=True)
                    raise
    finally:
        os.close(fd)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest='command', required=True)
    for command in ('install', 'select'):
        sub = commands.add_parser(command)
        sub.add_argument('--root', type=Path, required=True)
        sub.add_argument('--arch', choices=MACHINES, required=True)
        sub.add_argument('--sha256', required=True)
        if command == 'install':
            sub.add_argument('archive', type=Path)
    args = parser.parse_args()
    try:
        run(args.root, args.arch, args.sha256, getattr(args, 'archive', None))
    except (OSError, ValueError, tarfile.TarError, EOFError) as error:
        parser.error(str(error))
    print(f'{args.root}/current -> {args.sha256}')


if __name__ == '__main__':
    main()
