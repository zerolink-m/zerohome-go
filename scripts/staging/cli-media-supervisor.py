"""Standalone supervised CLI media gate; see staging-cli-media-design.md."""
import argparse
import ctypes
import hashlib
import json
import os
from pathlib import Path
import platform
import pwd
import re
import secrets
import select
import shutil
import signal
import stat
import subprocess as sp
import sys
import tempfile
import time

HERE = Path(__file__).resolve().parent
REPO = HERE.parent.parent
ENV = {'PATH': '/usr/sbin:/usr/bin:/sbin:/bin', 'LC_ALL': 'C'}
SCHEMA = '49100_device_activity'
REVISION = '2d9667fa5862e34a8cf7240a017bc40a61cc5a61'
DB = 'staging_cli_media'
REACT = Path('/opt/zerocams-react')
REACT_REF = '4dab2be6fb7d091d38ad8d67651540d7582b438c'
BROWSER_SCRIPT = HERE / 'browser/cli-media-playback.mjs'


class Failure(Exception):
    pass


class Blocked(Failure):
    pass


def need(ok, explanation, error=Failure):
    if not ok:
        raise error(explanation)


def sha(path):
    with open(path, 'rb') as src:
        return hashlib.file_digest(src, 'sha256').hexdigest()


def input_path(raw, *, directory=False, executable=False):
    p = Path(raw)
    need(p.is_absolute() and not p.is_symlink() and (p.is_dir() if directory else p.is_file()),
         'inputs must be explicit absolute paths to reviewed local files/directories', Blocked)
    if not directory:
        need(p.stat().st_size > 0 and (not executable or os.access(p, os.X_OK)), 'invalid input file', Blocked)
    return p.resolve()


def args():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--offline-reviewed', action='store_true', required=True)
    p.add_argument('--worker-death', action='store_true',
                   help='run only the isolated worker-death negative scenario (not the positive gate)')
    p.add_argument('--browser-fixture-aac', action='store_true',
                   help='publish synthetic AAC as well as video for Chromium; default remains video-only')
    p.add_argument('--browser-node', help='opt into Chromium fMP4 playback with this reviewed Node 24 binary')
    p.add_argument('--browser-playwright', help='reviewed local playwright-core package directory')
    p.add_argument('--browser-chromium', help='reviewed local Chromium AOT browser package executable (chrome)')
    p.add_argument('--run-as', type=int, required=True)
    p.add_argument('--backend', choices=['nft', 'iptables'], required=True)
    for flag in ('module-cache', 'go', 'mysqld', 'mysql', 'mysql-share', 'ffmpeg', 'ffprobe', 'mediamtx',
                 'disposable-dump', 'provenance', 'producer-log'):
        p.add_argument('--' + flag, required=True)
    return p.parse_args()


def map_fd3(fd):
    """Map in the single-threaded supervisor, not in an unprivileged wrapper."""
    if fd == 3:
        return lambda: None
    try:
        old = os.dup(3)
        inherit = os.get_inheritable(3)
    except OSError:
        old = None
    os.dup2(fd, 3, inheritable=False)

    def restore():
        if old is None:
            os.close(3)
        else:
            os.dup2(old, 3, inheritable=inherit)
            os.close(old)
    return restore


class Gate:
    def __init__(self, a):
        self.a = a
        self.work = None
        self.log = None
        self.children = {}
        self.exit_status = {}
        self.namespaces = {}
        self.phase = 'preflight'
        browser_flags = (a.browser_node, a.browser_playwright, a.browser_chromium)
        self.browser = any(browser_flags)
        self.browser_flags = browser_flags
        self.evidence = {'profile': 'cli-media-worker-death' if a.worker_death else
                         'cli-media-react-fmp4' if self.browser else 'cli-media-positive',
                         'full': 'BLOCKED', 'backend': a.backend,
                         'started_utc': time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime()), 'checks': []}

    def run(self, cmd, *, seconds=10, data=None, stdin=None, ok=(0,), **kw):
        child = self.spawn(cmd, stdin=sp.PIPE if data is not None else stdin, **kw)
        try:
            out, _ = child.communicate(input=data, timeout=seconds)
        except sp.TimeoutExpired:
            raise Failure('bounded command timed out') from None
        self.reap(child)
        need(child.returncode in ok, 'bounded command exited unexpectedly')
        return out

    def spawn(self, cmd, *, env=ENV, stdin=None, stdout=sp.PIPE, fd=None, label=None, cwd='/', stderr_file=None, **kw):
        restore = map_fd3(fd) if fd is not None else lambda: None
        try:
            proc = sp.Popen([str(x) for x in cmd], env=env, stdin=sp.DEVNULL if stdin is None else stdin,
                            stdout=stdout, stderr=stderr_file or self.log, cwd=cwd, pass_fds=(3,) if fd is not None else (),
                            start_new_session=True, **kw)
        finally:
            restore()
        self.children[proc] = label
        return proc

    def reap(self, proc):
        label = self.children.pop(proc)
        if label:
            self.exit_status[label] = proc.returncode
        for f in (proc.stdin, proc.stdout):
            if f:
                f.close()

    def wait(self, proc, seconds, expected, *, empty_tail=False):
        try:
            rc = proc.wait(timeout=seconds)
        except sp.TimeoutExpired:
            raise Failure('supervised shutdown timed out') from None
        try:
            need(rc == expected, 'supervised child exit mismatch')
            if empty_tail:
                os.set_blocking(proc.stdout.fileno(), False)
                need(os.read(proc.stdout.fileno(), 1) == b'', 'extra supervisor readiness output')
        finally:
            self.reap(proc)

    def stop(self, proc, seconds=10, *, empty_tail=False):
        need(proc.poll() is None, 'owned child exited before shutdown')
        proc.terminate()
        self.wait(proc, seconds, 0, empty_tail=empty_tail)

    def running(self, *children):
        need(all(p.poll() is None for p in children), 'owned child exited before completion')

    def record(self, proc, deadline, others=()):
        data = bytearray()
        while time.monotonic() < deadline:
            self.running(proc, *others)
            if not select.select([proc.stdout], [], [], min(.1, max(0, deadline - time.monotonic())))[0]:
                continue
            part = os.read(proc.stdout.fileno(), 128 - len(data))
            data += part
            need(part and len(data) < 128, 'missing or oversized readiness record')
            if b'\n' in data:
                need(data.endswith(b'\n') and data.count(b'\n') == 1, 'unexpected extra readiness content')
                return bytes(data)
        raise Failure('readiness timed out')

    def check(self, name):
        self.evidence['checks'].append(name)

    def preflight(self):
        need(platform.system() == 'Linux' and os.geteuid() == 0 and sys.version_info >= (3, 11),
             'requires Linux, Python 3.11+ and separately authorized root namespace setup', Blocked)
        need(0 < self.a.run_as < (1 << 32)-1 and self.a.run_as != 10001, 'use a dedicated unprivileged UID distinct from the worker', Blocked)
        try:
            ident = pwd.getpwuid(self.a.run_as)
        except KeyError:
            raise Blocked('unknown unprivileged UID') from None
        self.uid, self.gid = ident.pw_uid, ident.pw_gid
        need(self.gid not in (0, 10001), 'use a dedicated unprivileged primary GID', Blocked)
        for status in Path('/proc').glob('[0-9]*/status'):
            try:
                match = re.search(r'^Uid:\s+([0-9\t ]+)$', status.read_text(), re.M)
            except ProcessLookupError:
                continue
            except FileNotFoundError:
                continue
            need(not match or str(self.uid) not in match[1].split(), 'app UID is already in use', Blocked)
        need(not (self.browser or self.a.browser_fixture_aac) or (all(self.browser_flags) and not self.a.worker_death),
             'all three Chromium inputs are required together, only for the positive gate', Blocked)
        self.tools = {}
        firewall = ('nft',) if self.a.backend == 'nft' else ('iptables', 'ip6tables', 'iptables-restore', 'ip6tables-restore')
        browser_tools = ('git', 'tar') if self.browser else ()
        for tool in ('ip', 'ss', 'sysctl', 'unshare', 'nsenter', 'setpriv', 'mount', 'chroot', 'bwrap', 'timeout',
                     *firewall, *browser_tools):
            p = shutil.which(tool, path=ENV['PATH'])
            need(p, 'a required system tool is missing', Blocked)
            self.tools[tool] = Path(p)
        self.inputs = {k: input_path(getattr(self.a, k), executable=k in ('go','mysqld','mysql','ffmpeg','ffprobe','mediamtx'),
                                     directory=k in ('module_cache','mysql_share')) for k in (
            'go', 'mysqld', 'mysql', 'ffmpeg', 'ffprobe', 'mediamtx', 'mysql_share', 'module_cache',
            'disposable_dump', 'provenance', 'producer_log')}
        # Launcher intentionally fixes PATH. Offline decoding must use the same reviewed package as the worker.
        for name in ('ffmpeg', 'ffprobe'):
            resolved = shutil.which(name, path=ENV['PATH'])
            need(resolved and self.inputs[name].samefile(resolved), 'decoder must match the launchers fixed PATH', Blocked)
        need(self.inputs['disposable_dump'].stat().st_size <= 16 << 20 and self.inputs['provenance'].stat().st_size <= 4096
             and self.inputs['producer_log'].stat().st_size <= 16 << 20, 'oversize schema export inputs', Blocked)
        need(re.search(rb'^    cli-media\)', (HERE / 'media-launcher.sh').read_bytes(), re.M),
             'dedicated cli-media launcher seam unavailable', Blocked)
        self.work = Path(tempfile.mkdtemp(prefix='zh-cli.', dir='/tmp'))
        self.log = open(self.work / 'private.log', 'wb', buffering=0)
        self.evidence['inputs'] = {name: sha(self.inputs[name]) for name in ('go', 'mysqld', 'mysql', 'ffmpeg', 'ffprobe', 'mediamtx')}
        self.dump = self.work / 'schema.sql'
        shutil.copyfile(self.inputs['disposable_dump'], self.dump)
        digest = sha(self.dump)
        provenance = self.inputs['provenance'].read_bytes()
        lines = provenance.decode('ascii').splitlines()
        need(len(lines) == 7 and lines[:2] == ['format=zerohome-socket-smoke-v1', 'source=disposable-clean-alembic-upgrade']
             and re.fullmatch(r'image_id=sha256:[0-9a-f]{64}', lines[2]) and lines[3:] == [
                 f'image_revision={REVISION}', 'mysql_version=8.4.8', f'alembic_head={SCHEMA}', f'sha256={digest}'],
             'schema provenance or private copy digest mismatch', Blocked)
        image = lines[2].split('=', 1)[1]
        # No canonical producer log format/signature: check the required recorded
        # identities and bind its digest, but rely on operator review of outcomes.
        producer = self.inputs['producer_log'].read_bytes()
        need(all(value.encode() in producer for value in (image, REVISION, '8.4.8', SCHEMA)),
             'producer log is missing a pinned donor identity or observed revision/version', Blocked)
        self.evidence['inputs'].update(producer_log=hashlib.sha256(producer).hexdigest(), provenance=hashlib.sha256(provenance).hexdigest())
        self.evidence.update(schema_sha256=digest, schema_revision=SCHEMA, donor_image=image,
                             platform=platform.machine(), kernel=platform.release(), build_tags=['staging_media'])
        self.check('reviewed producer log pinned identities and private schema copy checksum verified')
        need(ctypes.CDLL(None, use_errno=True).prctl(36, 1, 0, 0, 0) == 0, 'child subreaper unavailable', Blocked)

    def negative_namespace(self):
        self.phase = 'worker-death outer isolation'
        need(hasattr(os, 'pidfd_open') and hasattr(signal, 'pidfd_send_signal'), 'pidfds required for fault injection', Blocked)
        kinds = ('net', 'mnt', 'ipc')
        before = {k: os.stat(f'/proc/self/ns/{k}').st_ino for k in kinds}
        # Do this in-process so the entire negative gate and every descendant
        # are isolated; no caller-provided namespace can stand in for this one.
        libc = ctypes.CDLL(None, use_errno=True)
        clone_newns, clone_newipc, clone_newnet = 0x00020000, 0x08000000, 0x40000000
        if libc.unshare(clone_newns | clone_newipc | clone_newnet) != 0:
            raise Blocked(f'cannot create fresh net/mount/IPC namespaces (errno {ctypes.get_errno()})')
        try:
            self.run([self.tools['mount'], '--make-rprivate', '/'])
        except Failure:
            raise Blocked('cannot make outer mount propagation private') from None
        after = {k: os.stat(f'/proc/self/ns/{k}').st_ino for k in kinds}
        need(all(before[k] != after[k] for k in kinds), 'outer namespaces are not fresh', Blocked)
        mountinfo = Path('/proc/self/mountinfo').read_bytes().splitlines()
        need(not any(field.startswith((b'shared:', b'master:')) for row in mountinfo
                     for field in row.partition(b' - ')[0].split()[6:]), 'outer mount propagation is not private', Blocked)
        links = json.loads(self.run([self.tools['ip'], '-j', 'link', 'show']))
        need(len(links) == 1 and links[0]['ifname'] == 'lo' and 'UP' not in links[0]['flags'],
             'outer network is not disconnected', Blocked)
        self.evidence['outer_namespaces'] = {'before': before, 'isolated': after}
        self.check('fresh private net/mount/IPC namespaces; outer loopback down and no other interfaces')

    def launcher_cmd(self):
        launcher = [HERE / 'media-launcher.sh', 'cli-media', '--backend', self.a.backend]
        if not self.a.worker_death:
            if self.a.browser_fixture_aac:
                launcher.append('--synthetic-aac')
            return [*launcher, self.inputs['mediamtx'], self.work / 'bin/zerohome-media-fixture']
        # The launcher hardcodes /tmp. Give it a private view backed by our
        # scratch so we can independently verify that it removed its resources.
        self.launcher_tmp = self.work / 'launcher-tmp'
        self.launcher_tmp.mkdir(mode=0o700)
        # Only the launcher mount exposes this directory to its worker UID.
        # Allow traversal to the launcher's own group-restricted bind sources.
        self.launcher_tmp.chmod(0o711)
        for name, src in [('mediamtx', self.inputs['mediamtx']),
                          ('zerohome-media-fixture', self.work / 'bin/zerohome-media-fixture')]:
            target = self.launcher_tmp / name
            shutil.copyfile(src, target)
            target.chmod(0o500)
        return [self.tools['unshare'], '--mount', '--propagation', 'private', '--', '/bin/sh', '-eu', '-c',
                '"$1" --bind "$2" /tmp 3>&-; shift 2; exec "$@"', 'launcher-mount',
                self.tools['mount'], self.launcher_tmp, *launcher, '/tmp/mediamtx', '/tmp/zerohome-media-fixture']

    def build(self):
        self.phase = 'offline build'
        sources = [REPO / n for n in ('go.mod', 'go.sum')]
        for d in ('cmd', 'internal'):
            sources += [p for p in (REPO / d).rglob('*') if p.is_file() and p.suffix in ('.go', '.sql', '.json')]
        sources += [HERE / name for name in ('cli-media.sh', 'cli-media-supervisor.py', 'cli-media-driver.py',
                                              'media-launcher.sh', 'media-egress.sh')]
        self.evidence['source_sha256'] = hashlib.sha256('\n'.join(f'{p.relative_to(REPO)} {sha(p)}' for p in sorted(sources)).encode()).hexdigest()
        for d in ('home', 'build-cache', 'tmp', 'bin'):
            (self.work / d).mkdir(mode=0o700)
        env = dict(ENV, HOME=str(self.work / 'home'), TMPDIR=str(self.work / 'tmp'),
                   GOCACHE=str(self.work / 'build-cache'), GOMODCACHE=str(self.inputs['module_cache']),
                   GOENV='off', GOWORK='off', GOTOOLCHAIN='local', GOPROXY='off', GOSUMDB='off', GOVCS='*:off', CGO_ENABLED='0')
        go = self.inputs['go']
        need(self.run([go, 'env', 'GOVERSION'], env=env, cwd=REPO) == b'go1.26.8\n', 'Go 1.26.8 is required', Blocked)
        for prog in ('zerohome', 'zerohome-media-fixture'):
            dst = self.work / 'bin' / prog
            self.run([go, 'build', '-tags', 'staging_media', '-mod=readonly', '-trimpath', '-buildvcs=false',
                      '-o', dst, './cmd/' + prog], seconds=300, env=env, cwd=REPO)
            self.evidence['inputs'][prog] = sha(dst)
        self.evidence['go_version'] = 'go1.26.8'
        self.check('actual tagged CLI and fixed worker built offline')

    def ns(self, *cmd):
        return [self.tools['nsenter'], *[f'--{key}=/proc/{os.getpid()}/fd/{fd}' for key, fd in self.namespaces.items()], '--', *cmd]

    def sandbox(self, role, *cmd):
        return self.ns(self.tools['chroot'], self.work / (role + '-root'), '/bin/setpriv',
                       f'--reuid={self.uid}', f'--regid={self.gid}', '--clear-groups', '--inh-caps=-all',
                       '--ambient-caps=-all', '--bounding-set=-all', '--no-new-privs', '--', *cmd)

    def namespace(self):
        self.phase = 'app isolation'
        self.holder = self.spawn([self.tools['unshare'], '--net', '--mount', '--propagation', 'private', '--', '/usr/bin/sleep', 'infinity'], label='app-holder')
        deadline = time.monotonic() + 5
        for typ in ('net', 'mount'):
            name = 'mnt' if typ == 'mount' else typ
            while True:
                need(time.monotonic() < deadline and self.holder.poll() is None, 'cannot create app namespace', Blocked)
                fd = os.open(f'/proc/{self.holder.pid}/ns/{name}', os.O_RDONLY | os.O_CLOEXEC)
                if os.fstat(fd).st_ino != os.stat(f'/proc/self/ns/{name}').st_ino:
                    self.namespaces[typ] = fd
                    break
                os.close(fd)
                time.sleep(.025)
        ip, sysctl = self.tools['ip'], self.tools['sysctl']
        self.run(self.ns(sysctl, '-qw', 'net.ipv4.ip_forward=0', 'net.ipv6.conf.all.disable_ipv6=1',
                         'net.ipv6.conf.default.disable_ipv6=1'))
        self.run(self.ns(ip, 'link', 'set', 'lo', 'up'))
        links = json.loads(self.run(self.ns(ip, '-j', 'addr', 'show')))
        need(len(links) == 1 and links[0]['ifname'] == 'lo' and {'UP', 'LOOPBACK'} <= set(links[0]['flags']) and
             [(a['family'], a['local'], a['prefixlen']) for a in links[0]['addr_info']] == [('inet', '127.0.0.1', 8)] and
             json.loads(self.run(self.ns(ip, '-j', '-6', 'route', 'show', 'table', 'all'))) == [] and
             json.loads(self.run(self.ns(ip, '-j', '-4', 'route', 'show', 'table', 'main'))) == [] and
             self.run(self.ns(sysctl, '-n', 'net.ipv4.ip_forward', 'net.ipv6.conf.all.disable_ipv6')).split() == [b'0', b'1'],
             'unexpected app network shape')
        self.app = self.work / 'app'
        self.app.mkdir(mode=0o700)
        for d in (self.app, self.app / 'data', self.app / 'tmp'):
            d.mkdir(mode=0o700, exist_ok=True)
            os.chown(d, self.uid, self.gid)
        for role, bins in [('app', {'zerohome': self.work / 'bin/zerohome', 'mysqld': self.inputs['mysqld'], 'mysql': self.inputs['mysql']}),
                           ('driver', {'python3': Path('/usr/bin/python3'), 'ffmpeg': self.inputs['ffmpeg'], 'ffprobe': self.inputs['ffprobe']})]:
            self.root(role, bins)
        need(self.run(self.driver('boundary', 0), seconds=5) == b'BOUNDARY PASS\n', 'app fixture reachability check failed')
        self.check('distinct private mount/network namespaces; IPv4 loopback only; fixture tuple unroutable; no DB mount in driver root')

    def mount(self, *args):
        self.run(self.ns(self.tools['mount'], *args))

    def bind(self, source, target, *, rw=False):
        if source.is_dir():
            target.mkdir(parents=True, exist_ok=True)
        else:
            target.parent.mkdir(parents=True, exist_ok=True)
            target.touch()
        self.mount('--bind', source, target)
        self.mount('-o', 'remount,bind,nosuid,noexec,nodev' if rw else 'remount,bind,ro,nosuid,nodev', target)

    def root(self, role, bins):
        # Only the app root gets its exact run-owned scratch bind. All other
        # runtime paths are disposable directories or reviewed system inputs.
        root = self.work / (role + '-root')
        for d in ('bin', 'dev', 'etc', 'proc', 'tmp', 'usr', 'share'):
            (root / d).mkdir(parents=True, mode=0o755)
            (root / d).chmod(0o755)
        root.chmod(0o755)
        (root / 'tmp').chmod(0o1777)
        (root / 'etc/passwd').write_text(f'fixture:x:{self.uid}:{self.gid}:Fixture:/tmp:/bin/false\n')
        (root / 'etc/group').write_text(f'fixture:x:{self.gid}:\n')
        for p in ('etc/passwd', 'etc/group'):
            (root / p).chmod(0o444)
        for name, src in {**bins, 'setpriv': self.tools['setpriv']}.items():
            shutil.copyfile(src, root / 'bin' / name)
            (root / 'bin' / name).chmod(0o555)
        for lib in ('/usr/lib', '/usr/lib64', '/lib', '/lib64'):
            src = Path(lib)
            if src.is_dir():
                self.bind(src, root / lib[1:])
        for name in ('null', 'urandom'):
            path = root / 'dev' / name
            path.touch()
            self.mount('--bind', '/dev/' + name, path)
            self.mount('-o', 'remount,bind,nosuid,noexec', path)
        if role == 'app':
            self.mount('-t', 'proc', '-o', 'ro,nosuid,nodev,noexec,hidepid=2', 'proc', root / 'proc')
            self.bind(self.inputs['mysql_share'], root / 'share/mysql')
            target = root / str(self.app).lstrip('/')
            self.bind(self.app, target, rw=True)
            target.parent.chmod(0o711)
        else:
            (root / 'usr/bin').symlink_to('/bin')
            shutil.copyfile(HERE / 'cli-media-driver.py', root / 'bin/driver.py')
            (root / 'bin/driver.py').chmod(0o444)

    def driver(self, mode, port):
        return self.sandbox('driver', '/usr/bin/python3', '-I', '-S', '/bin/driver.py', mode, port)

    def browser_sandbox(self, mounts, *cmd):
        # Same verified loopback namespace, no app/DB scratch or host PID view.
        system = []
        for path in ('/usr', '/bin', '/lib', '/lib64', '/etc/fonts', '/etc/ld.so.cache'):
            if Path(path).exists():
                system.extend(('--ro-bind', path, path))
        return self.ns(self.tools['bwrap'], '--die-with-parent', '--new-session', '--unshare-user',
                       '--disable-userns', '--unshare-pid', '--unshare-ipc', '--unshare-uts',
                       '--uid', self.uid, '--gid', self.gid, '--cap-drop', 'ALL', *system,
                       '--proc', '/proc', '--dev', '/dev', '--tmpfs', '/tmp',
                       '--setenv', 'HOME', '/tmp', *mounts, '--', *cmd)

    def prepare_browser(self):
        self.phase = 'offline pinned React build'
        self.node = input_path(self.a.browser_node, executable=True)
        self.playwright = input_path(self.a.browser_playwright, directory=True)
        self.chromium = input_path(self.a.browser_chromium, executable=True)
        dependencies = input_path(REACT / 'node_modules', directory=True)
        need(self.chromium.name == 'chrome' and (self.playwright / 'package.json').is_file(),
             'supply a local Chromium chrome binary and playwright-core package', Blocked)
        frontend = self.work / 'frontend'
        frontend.mkdir()
        archive = self.work / 'frontend.tar'
        paths = ('index.html', 'package.json', 'package-lock.json', 'vite.config.js', 'src', 'public')
        git = self.ns(self.tools['git'], '-C', REACT)
        listing = self.run([*git, 'ls-tree', '-rz', REACT_REF, '--', *paths], seconds=5)
        for row in listing.rstrip(b'\0').split(b'\0'):
            meta, _, name = row.partition(b'\t')
            need(meta.split()[:2] in ([b'100644', b'blob'], [b'100755', b'blob']) and
                 all(not item.startswith(b'.env') for item in name.split(b'/')),
                 'React archive contains an unexpected entry', Blocked)
        with archive.open('wb') as out:
            self.run([*git, 'archive', REACT_REF, '--', *paths], stdout=out, seconds=10)
        self.run([self.tools['tar'], '--extract', '--file', archive, '--directory', frontend,
                  '--no-same-owner', '--no-same-permissions'], seconds=10)
        # The unprivileged user inside this single-ID user namespace maps to
        # the supervisor's UID outside; writable binds are only run-owned scratch.
        # Vite writes temporary config under node_modules and/or the source tree.
        local_deps = frontend / 'node_modules'
        shutil.copytree(dependencies, local_deps, symlinks=True, ignore=shutil.ignore_patterns('.vite*', '.cache'))
        build_script = HERE / 'browser/build.mjs'
        command = ('--bind', frontend, '/src', '--ro-bind', self.node, '/node',
                   '--ro-bind', build_script, '/build.mjs', '--chdir', '/src')
        try:
            version = self.run(self.browser_sandbox(command, '/node', '-p', 'process.versions.node.split(".")[0]'))
        except Failure as err:
            raise Blocked('browser build sandbox unavailable') from err
        need(version == b'24\n', 'Node 24 is required', Blocked)
        try:
            self.run(self.browser_sandbox(command, '/node', '/build.mjs'), seconds=120, stdout=self.log)
        except Failure as err:
            raise Blocked('offline React build failed; check reviewed installed dependencies against the pin and lock') from err
        self.browser_dist = frontend / 'dist'
        need((self.browser_dist / 'index.html').is_file() and
             not any(p.is_symlink() for p in self.browser_dist.rglob('*')), 'invalid React build output')
        dist_hash = hashlib.sha256('\n'.join(f'{p.relative_to(self.browser_dist)} {sha(p)}' for p in
                                   sorted(self.browser_dist.rglob('*')) if p.is_file()).encode()).hexdigest()
        self.evidence['browser_fixture'] = 'synthetic-h264-aac' if self.a.browser_fixture_aac else 'synthetic-h264-only'
        self.evidence['browser_build'] = {'react_revision': REACT_REF, 'dist_sha256': dist_hash,
                                          'archive_sha256': sha(archive), 'driver_sha256': sha(BROWSER_SCRIPT),
                                          'chromium_sha256': sha(self.chromium), 'node_sha256': sha(self.node)}
        self.check('pinned React source built offline from tracked files and lock-checked local dependencies')

    def browser_playback(self, port, state):
        command = ('--ro-bind', self.node, '/node', '--ro-bind', self.chromium.parent, '/chromium',
                   '--ro-bind', self.playwright, '/playwright', '--ro-bind', self.browser_dist, '/dist',
                   '--ro-bind', BROWSER_SCRIPT, '/driver.mjs')
        # Retain no logs/screenshots/profiles or credentials. Pass only the real owner session.
        try:
            raw = self.run([self.tools['timeout'], '--kill-after=2s', '32s',
                            *self.browser_sandbox(command, '/node', '/driver.mjs', port)], seconds=36,
                           data=json.dumps({key: state[key] for key in ('camera', 'uid', 'owner')}).encode(),
                           label='browser-playback', stderr_file=sp.DEVNULL)
            need(len(raw) < 2048, 'oversize Chromium result')
            result = json.loads(raw)
            need((result.get('result'), result.get('reason')) in (
                ('PASS', 'fmp4-rendered'), ('BLOCKED', 'supported-streams-unported'),
                ('BLOCKED', 'mse-audio-track-missing'),
                ('FAIL', 'camera-page'), ('FAIL', 'format-config'), ('FAIL', 'fmp4-response'),
                ('FAIL', 'fmp4-render'), ('FAIL', 'chromium-launch'), ('FAIL', 'browser-execution'),
                ('FAIL', 'browser-input'), ('FAIL', 'playwright-import')),
                'invalid Chromium completion')
            flags = ('config_unported', 'stream_bearer_only', 'stream_video_mp4', 'selector_error',
                     'changing_pixels', 'mse_audio_track_missing', 'mse_decode_error')
            numbers = {'camera_http': 599, 'config_http': 599, 'stream_http': 599, 'media_error': 4,
                       'frames': 1000, 'stream_requests': 100}
            version = result.get('chromium', '')
            safe = {'result': result['result'], 'reason': result['reason']}
            if isinstance(version, str) and re.fullmatch(r'[0-9.]{3,30}', version):
                safe['chromium'] = version
            safe.update({k: result[k] for k in flags if type(result.get(k)) is bool})
            safe.update({k: result[k] for k, limit in numbers.items()
                         if k in result and (result[k] is None or (type(result[k]) is int and 0 <= result[k] <= limit))})
            result = safe
            if result['reason'] in ('fmp4-rendered', 'mse-audio-track-missing'):
                need(result.get('camera_http') == result.get('config_http') == result.get('stream_http') == 200 and
                     result.get('stream_bearer_only') and result.get('stream_video_mp4'),
                     'incomplete Chromium stream evidence')
            if result['result'] == 'PASS':
                need((result.get('frames') or 0) >= 5 and result.get('changing_pixels'),
                     'incomplete Chromium playback proof')
            if result['reason'] == 'mse-audio-track-missing':
                need(result.get('mse_audio_track_missing') and result.get('frames') == 0,
                     'incomplete Chromium missing audio diagnostic')
            if result['reason'] == 'supported-streams-unported':
                need(result.get('camera_http') == 200 and result.get('config_http') == 404 and
                     result.get('config_unported') and result.get('selector_error') and result.get('stream_requests') == 0,
                     'incomplete Chromium selector diagnostic')
        except (Failure, ValueError, AttributeError, TypeError):
            result = {'result': 'FAIL', 'reason': 'browser-supervision'}
        self.evidence['browser_playback'] = result

    def mysql(self, sql=None, *, user='root', password='', database=False, stdin=None, seconds=10, ok=(0,)):
        return self.run(self.sandbox('app', '/bin/mysql', '--no-defaults', '--no-login-paths', '--protocol=SOCKET',
                                     f'--socket={self.app}/mysql.sock', '--connect-timeout=2', '--local-infile=0',
                                     '--commands=OFF', '--binary-mode', '--batch', '--skip-column-names', f'--user={user}',
                                     *([f'--database={DB}'] if database else [])),
                        seconds=seconds, env={'PATH': '/bin', 'HOME': '/tmp', 'LC_ALL': 'C', 'MYSQL_PWD': password},
                        data=sql.encode() if sql is not None else None, stdin=stdin, ok=ok)

    def database(self):
        self.phase = 'disposable MySQL'
        server = self.sandbox('app', '/bin/mysqld', '--no-defaults')
        env = {'PATH': '/bin', 'HOME': '/tmp', 'LC_ALL': 'C'}
        version = self.run([*server, '--version'], env=env)
        match = re.search(rb'\bVer 8\.4\.([0-9]+)\b', version)
        need(match and int(match[1]) >= 8 and b'MariaDB' not in version, 'MySQL 8.4.8 or newer 8.4 required', Blocked)
        server += [f'--datadir={self.app}/data', f'--socket={self.app}/mysql.sock', f'--pid-file={self.app}/mysql.pid',
                   f'--tmpdir={self.app}/tmp', f'--log-error={self.app}/mysql.log', '--lc-messages-dir=/share/mysql',
                   '--persisted-globals-load=OFF', '--skip-networking', '--mysqlx=OFF', '--skip-log-bin',
                   '--local-infile=OFF', '--secure-file-priv=NULL']
        self.run([*server, '--initialize-insecure'], seconds=120, env=env, stdout=sp.DEVNULL)
        self.db = self.spawn(server, env=env, label='mysql')
        deadline = time.monotonic() + 35
        while time.monotonic() < deadline:
            self.running(self.db, self.holder)
            if (self.app / 'mysql.sock').is_socket() and self.mysql('SELECT 1;', seconds=4, ok=(0, 1)) == b'1\n':
                break
            time.sleep(.12)
        else:
            raise Failure('disposable MySQL readiness timed out')
        self.evidence['mysql_version'] = '8.4.' + match[1].decode()
        settings = self.mysql('SELECT @@global.skip_networking, @@global.socket, @@global.datadir;')
        need(settings == f'1\t{self.app}/mysql.sock\t{self.app}/data/\n'.encode() and
             self.mysql("SELECT COUNT(*) FROM information_schema.plugins WHERE plugin_name = 'mysqlx' AND plugin_status = 'ACTIVE';") == b'0\n',
             'unexpected disposable database settings')
        self.listeners(None)
        self.password = secrets.token_hex(24)
        importer = secrets.token_hex(24)
        self.mysql(f"CREATE DATABASE {DB} CHARACTER SET utf8mb4;\n"
                   f"CREATE USER 'smoke_import'@'localhost' IDENTIFIED BY '{importer}';\n"
                   f"CREATE USER '{DB}'@'localhost' IDENTIFIED BY '{self.password}';\n"
                   f"GRANT CREATE, ALTER, INDEX, REFERENCES ON {DB}.* TO 'smoke_import'@'localhost';\n"
                   f"GRANT SELECT, INSERT, UPDATE, DELETE ON {DB}.* TO '{DB}'@'localhost';\n")
        with open(self.dump, 'rb') as src:
            self.mysql(user='smoke_import', password=importer, database=True, stdin=src, seconds=60)
        self.mysql(f"DROP USER 'smoke_import'@'localhost';\nINSERT INTO {DB}.alembic_version (version_num) VALUES ('{SCHEMA}');\n"
                   f"INSERT INTO {DB}.global_settings (`key`, value) VALUES ('JWT_ALGORITHM',JSON_QUOTE('HS256')),"
                   f"('JWT_SECRET_SESSION',JSON_QUOTE('{secrets.token_hex(24)}'));\n")
        need(self.mysql("SELECT IF(COUNT(*)=1, MIN(version_num), '') FROM alembic_version;", database=True) == SCHEMA.encode() + b'\n',
             'restored revision mismatch')
        self.check('private MySQL socket/datadir, no MySQL TCP/X listener; DDL-only import and exact Alembic revision')

    def listeners(self, port):
        rows = self.run(self.ns(self.tools['ss'], '-H', '-lntu')).splitlines()
        if port is None:
            need(not rows, 'unexpected IP listener in app namespace')
        else:
            need(len(rows) == 1 and rows[0].split()[:2] == [b'tcp', b'LISTEN'] and
                 rows[0].split()[4] == f'127.0.0.1:{port}'.encode(), 'CLI is not sole IPv4 loopback listener')

    def cli(self, fd=None, cid=None):
        env = {'PATH': '/bin', 'HOME': '/tmp', 'LC_ALL': 'C', 'HOST': '127.0.0.1', 'PORT': '0',
               'ZEROHOME_APP_VERSION': 'staging-cli-media',
               'ZEROHOME_MYSQL_DSN': f'{DB}:{self.password}@unix({self.app}/mysql.sock)/{DB}'}
        if fd is not None:
            env.update(ZEROHOME_STAGING_CLI_MEDIA='1', ZEROHOME_STAGING_CLI_SCRATCH=str(self.app), ZEROHOME_STAGING_CLI_CAMERA_ID=str(cid))
            stderr = self.log
        else:
            stderr = open(self.work / 'bootstrap.log', 'wb')
        try:
            return self.spawn(self.sandbox('app','/bin/zerohome'), env=env, fd=fd,
                              label='media-cli' if fd is not None else 'bootstrap-cli',
                              stderr_file=stderr)
        finally:
            if fd is None:
                stderr.close()

    def bootstrap(self):
        self.phase = 'bootstrap CLI'
        cli = self.cli()
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            self.running(cli, self.db, self.holder)
            contents = (self.work / 'bootstrap.log').read_bytes()
            need(len(contents) <= 8192, 'oversize bootstrap readiness')
            m = re.search(rb'zerohome listening on 127\.0\.0\.1:([1-9][0-9]{0,4})\n', contents)
            if m:
                port = int(m[1])
                break
            time.sleep(.05)
        else:
            raise Failure('bootstrap readiness timed out')
        need(port <= 65535, 'invalid bootstrap listener port')
        self.listeners(port)
        raw = self.run(self.driver('bootstrap', port), seconds=25, label='bootstrap-driver')
        need(len(raw) < 4096, 'invalid driver state size')
        state = json.loads(raw)
        ids = [state[k] for k in ('camera', 'uid', 'sid')]
        need(all(type(i) is int and 0 < i < (1<<63)-1 for i in ids) and ids[1] != ids[2], 'invalid fixture identifiers')
        cid, uid, sid = ids
        need(self.mysql(f"SELECT COUNT(*) FROM cams; SELECT COUNT(*) FROM cams WHERE id={cid} AND owner={uid} "
                        "AND enabled=1 AND protocol='rtsp' AND address='10.77.0.2' AND port=8554 AND path='/synthetic' "
                        "AND control_protocol IS NULL AND connection_resource_id IS NULL AND COALESCE(notify,0)=0 AND COALESCE(record,0)=0;\n"
                        f"SELECT COUNT(*) FROM users WHERE id IN ({uid},{sid}) AND role='user';", database=True) == b'1\n1\n2\n',
             'database fixture eligibility mismatch')
        self.stop(cli)
        self.listeners(None)
        self.check('real CLI health/version and create/read; exact singleton DB camera; two ordinary users; clean bootstrap restart')
        return state

    def worker_pidfd(self, bridge):
        """Find the launcher-audited payload, not the bwrap/timeout monitor."""
        candidates = list(self.launcher_tmp.glob('staging-media.*/workload'))
        need(len(candidates) == 1, 'cannot identify the owned launcher workload copy')
        exe = candidates[0].stat()
        pending = [self.launcher.pid]
        matched = []
        try:
            seen = set()
            while pending:
                pid = pending.pop()
                if pid in seen:
                    continue
                seen.add(pid)
                proc = Path(f'/proc/{pid}')
                try:
                    procfd = os.open(proc, os.O_DIRECTORY | os.O_CLOEXEC)
                except FileNotFoundError:
                    continue
                try:
                    # Walk only this launcher's tree. The launcher remains an
                    # unreaped direct child during this audit.
                    for thread in Path(f'/proc/self/fd/{procfd}/task').iterdir():
                        try:
                            pending.extend(map(int, (thread / 'children').read_text().split()))
                        except (FileNotFoundError, ProcessLookupError):
                            continue
                    if not os.path.samestat(exe, os.stat('exe', dir_fd=procfd)):
                        continue
                    if not os.path.samestat(bridge, os.stat('fd/1', dir_fd=procfd)):
                        continue
                    fd = os.pidfd_open(pid)
                    try:
                        # Revalidate via the pinned proc directory AFTER
                        # pidfd_open. If the PID was recycled, the original
                        # proc directory can't resolve these live identities.
                        need(os.path.samestat(exe, os.stat('exe', dir_fd=procfd)) and
                             os.path.samestat(bridge, os.stat('fd/1', dir_fd=procfd)) and
                             not select.select([fd], [], [], 0)[0], 'launcher worker changed during pidfd audit')
                        matched.append(fd)
                    except BaseException:
                        os.close(fd)
                        raise
                except (FileNotFoundError, ProcessLookupError):
                    continue
                finally:
                    os.close(procfd)
            need(len(matched) == 1, 'expected exactly one launcher-owned bridge writer executable')
            return matched.pop()
        finally:
            for fd in matched:
                os.close(fd)

    def worker_death(self, state, cli, port, pidfd):
        self.phase = 'worker-death injection'
        driver = self.spawn(self.driver('worker-death', port), stdin=sp.PIPE, label='worker-death-driver')
        driver.stdin.write(json.dumps(state).encode() + b'\n')
        driver.stdin.flush()
        need(self.record(driver, time.monotonic() + 10, (cli, self.launcher, self.db, self.holder)) == b'STREAM AND CACHE ACTIVE\n',
             'did not establish an active stream and accessible HLS cache')
        self.check('owner received a live fMP4 fragment and a cached HLS segment and byte range')
        self.running(cli, self.launcher, self.db, self.holder)
        need(not select.select([pidfd], [], [], 0)[0], 'worker exited before injection')
        # Never signal a numeric PID or process group for fault injection.
        signal.pidfd_send_signal(pidfd, signal.SIGKILL)
        need(select.select([pidfd], [], [], 2)[0], 'signalled worker did not exit')
        self.check('SIGKILL sent only to the audited launcher worker via pidfd; worker exit observed')
        driver.stdin.write(b'WORKER KILLED\n')
        driver.stdin.close()
        driver.stdin = None
        try:
            out, _ = driver.communicate(timeout=10)
        except sp.TimeoutExpired:
            raise Failure('worker-death driver did not complete') from None
        self.reap(driver)
        m = re.fullmatch(rb'WORKER DEATH PASS ((?:refused|404|503)(?: (?:refused|404|503)){3})\n', out)
        need(driver.returncode == 0 and m, 'stream close or post-death media assertions failed')
        self.evidence['post_death_media'] = dict(zip(('playlist', 'segment', 'range', 'new_stream'), m[1].decode().split()))
        self.check('active fMP4 response ended early without an error body; no playlist, cached segment, range or new stream served')
        self.wait(cli, 12, 1, empty_tail=True)
        self.wait(self.launcher, 12, 1, empty_tail=True)
        diagnostics = (self.work / 'private.log').read_bytes()
        need(b'CLI media staging pipe stopped unexpectedly' in diagnostics and
             re.search(rb'^media-launcher: cli-media worker exited unexpectedly \(status 137\)$', diagnostics, re.M),
             'missing CLI bridge-failure or launcher SIGKILL diagnostic')
        self.listeners(None)
        self.check('CLI and launcher independently exited nonzero with expected bridge and worker-death diagnostics; no listener remains')

    def playback(self, state):
        self.phase = 'supervised media playback'
        read, write = os.pipe2(os.O_CLOEXEC)
        pidfd = None
        try:
            self.launcher = self.spawn(self.launcher_cmd(), fd=write, label='media-launcher')
            os.close(write)
            write = None
            need(self.record(self.launcher, time.monotonic()+60, (self.db, self.holder)) == b'WORKER READY\n', 'invalid launcher readiness')
            self.check('launcher verified worker bridge, fixture H.264 and live isolation denials before READY')
            if self.a.worker_death:
                pidfd = self.worker_pidfd(os.fstat(read))
            deadline = time.monotonic() + 20
            expected_link = os.readlink(f'/proc/self/fd/{read}')
            cli = self.cli(read, state['camera'])
            os.close(read)
            read = None
            data = self.record(cli, deadline, (self.launcher, self.db, self.holder))
            m = re.fullmatch(rb'READY 127\.0\.0\.1:([1-9][0-9]{0,4})\n', data)
            need(m and int(m[1]) <= 65535, 'invalid CLI readiness')
            port = int(m[1])
            # CLI audits all inherited descriptors before Go opens its own poller/DB sockets.
            pidpath = Path(f'/proc/{cli.pid}')
            fd_flags = int(re.search(r'^flags:\s+([0-7]+)$', (pidpath / 'fdinfo/3').read_text(), re.M)[1], 8)
            need(os.readlink(pidpath / 'fd/3') == expected_link and fd_flags & os.O_ACCMODE == os.O_RDONLY and
                 fd_flags & os.O_CLOEXEC and (pidpath / 'ns/net').stat().st_ino == os.fstat(self.namespaces['net']).st_ino,
                 'CLI bridge or namespace audit failed')
            self.listeners(port)
            self.check('CLI fd 3 audited read-only and close-on-exec; sole private listener')
            if self.a.worker_death:
                self.worker_death(state, cli, port, pidfd)
                return
            if self.browser:
                self.phase = 'Chromium fMP4 playback'
                self.browser_playback(port, state)
                self.running(cli, self.launcher, self.db, self.holder)
                self.listeners(port)
                self.phase = 'supervised media playback'
            driver = self.spawn(self.driver('media', port), stdin=sp.PIPE, label='playback-driver')
            driver.stdin.write(json.dumps(state).encode())
            driver.stdin.close()
            driver.stdin = None
            deadline = time.monotonic() + 45
            while driver.poll() is None and time.monotonic() < deadline:
                self.running(cli, self.launcher, self.db, self.holder)
                time.sleep(.05)
            need(driver.poll() == 0, 'playback assertions failed or timed out')
            os.set_blocking(driver.stdout.fileno(), False)
            need(os.read(driver.stdout.fileno(), 64) == b'DRIVER PASS\n' and
                 os.read(driver.stdout.fileno(), 1) == b'', 'invalid playback driver completion record')
            self.reap(driver)
            self.check('offline fMP4 and HLS H.264 decode; advancing playlist; range; owner/stranger/anonymous/query/revocation/disable/asset assertions')
            self.running(cli, self.launcher, self.db, self.holder)
            self.stop(cli, empty_tail=True)
            self.wait(self.launcher, 12, 3, empty_tail=True)
            self.listeners(None)
            self.check('clean media CLI exit, expected consumer-closed worker and launcher teardown')
        finally:
            for fd in (read, write, pidfd):
                if fd is not None:
                    os.close(fd)

    def execute(self):
        self.preflight()
        if self.a.worker_death:
            self.negative_namespace()
        self.build()
        self.namespace()
        if self.browser:
            self.prepare_browser()
        self.database()
        self.playback(self.bootstrap())
        self.phase = 'normal shutdown'
        self.stop(self.db, seconds=20)
        need(not (self.app / 'mysql.sock').exists(), 'MySQL socket persisted after shutdown')
        self.holder.terminate()
        self.wait(self.holder, 5, -signal.SIGTERM)
        self.check('clean MySQL shutdown and app namespace holder reaped')
        if self.browser:
            self.evidence['cli_media_assertions'] = 'PASS'
            self.phase = 'Chromium fMP4 verdict'
            browser = self.evidence['browser_playback']
            if browser['reason'] == 'supported-streams-unported':
                raise Blocked('React requires supported_streams; real CLI returns 404/217, so no fMP4 player mounted')
            if browser['reason'] == 'mse-audio-track-missing' and not self.a.browser_fixture_aac:
                raise Blocked('Chromium MSE rejected the video-only init segment: React unconditionally declares AAC')
            need(browser['result'] == 'PASS', 'Chromium did not prove fMP4 playback: ' + browser['reason'])
            self.check('Chromium presented advancing 160x90 frames with changing pixels from the authenticated React fMP4 player')

    def cleanup(self):
        # Give the launcher its own trap budget before killing anything else.
        clean = True
        launcher = getattr(self, 'launcher', None)
        if launcher in self.children and launcher.poll() is None:
            launcher.terminate()
            try:
                launcher.wait(timeout=8)
            except sp.TimeoutExpired:
                clean = False
        for p in self.children:
            if p.poll() is None:
                p.terminate()
        until = time.monotonic() + 8
        for p in list(self.children):
            try:
                p.wait(timeout=max(0, until-time.monotonic()))
            except sp.TimeoutExpired:
                clean = False
                os.killpg(p.pid, signal.SIGKILL)
                try:
                    p.wait(timeout=2)
                except sp.TimeoutExpired:
                    continue
            self.reap(p)
        for fd in self.namespaces.values():
            os.close(fd)
        self.namespaces.clear()
        # As subreaper, unexpected descendants are ours, not arbitrary host PIDs.
        if self.work:
            descendants = Path(f'/proc/self/task/{os.getpid()}/children')
            for _ in range(20):
                children = descendants.read_text().split()
                if not children:
                    break
                for pid in map(int, children):
                    try:
                        if os.waitpid(pid, os.WNOHANG) == (0, 0):
                            clean = False
                            os.kill(pid, signal.SIGKILL)
                    except (ProcessLookupError, ChildProcessError):
                        pass
                time.sleep(.05)
            if descendants.read_text().split():
                clean = False
        if self.log:
            self.log.close()
        if hasattr(self, 'launcher_tmp'):
            # A missing launcher staging-media.* directory is required before
            # removing our own scratch; do not mask a launcher cleanup failure.
            launcher_clean = set(p.name for p in self.launcher_tmp.iterdir()) <= {'mediamtx', 'zerohome-media-fixture'}
            self.evidence['launcher_scratch_removed'] = launcher_clean
            clean = clean and launcher_clean
        if self.work:
            # A propagated mount must never be followed during cleanup.
            prefix = str(self.work).encode() + b'/'
            if any(row.split()[4].startswith(prefix) for row in Path('/proc/self/mountinfo').read_bytes().splitlines()):
                clean = False
            else:
                shutil.rmtree(self.work)
                clean = clean and not self.work.exists()
        launcher_exits = (None, 1, 143) if self.a.worker_death else (None, 3, 143)
        if launcher in self.children or self.exit_status.get('media-launcher') not in launcher_exits:
            clean = False
        self.evidence['exit_status'] = self.exit_status
        self.evidence['cleanup_verified'] = clean
        return clean


def main():
    os.umask(0o077)
    gate = Gate(args())
    # No caller-owned descriptors cross the gate. Reserve slot 3 so mapping
    # the bridge cannot temporarily replace the log or a namespace handle.
    os.closerange(3, os.sysconf('SC_OPEN_MAX'))
    reserve = os.open('/dev/null', os.O_RDONLY | os.O_CLOEXEC)
    need(reserve == 3, 'could not reserve bridge descriptor slot')

    def interrupted(sig, _):
        raise Failure('whole-gate deadline exceeded' if sig == signal.SIGALRM else 'interrupted')

    for sig in (signal.SIGALRM, signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
        signal.signal(sig, interrupted)
    signal.alarm(720)
    status = 'PASS'
    try:
        gate.execute()
    except Blocked as err:
        status = 'BLOCKED'
        gate.evidence['reason'] = str(err)
    except Failure as err:
        status = 'FAIL'
        gate.evidence['reason'] = str(err)
    except Exception as err:
        status = 'FAIL'
        gate.evidence['reason'] = type(err).__name__
    finally:
        signal.alarm(0)
        for sig in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP):
            signal.signal(sig, signal.SIG_IGN)
        try:
            if not gate.cleanup():
                raise Failure('cleanup not proven')
        except Exception:
            status = 'FAIL'
            gate.evidence.update(cleanup_verified=False, cleanup_warning='Quarantine the disposable host pending review')
    gate.evidence.update(status=status, last_phase=gate.phase)
    evidence = Path(tempfile.mkdtemp(prefix='zh-cli-evidence.', dir='/tmp')) / 'manifest.json'
    evidence.write_text(json.dumps(gate.evidence, indent=2) + '\n')
    print(f'Evidence: {evidence}')
    scenario = ('cli-media-worker-death' if gate.a.worker_death else
                'cli-media-react-fmp4' if gate.browser else 'cli-media')
    print(f'{scenario}={status}; full=BLOCKED')
    return {'PASS': 0, 'FAIL': 1, 'BLOCKED': 2}[status]


if __name__ == '__main__':
    sys.exit(main())
