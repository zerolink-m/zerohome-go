"""Positive, offline staging-cluster gate (Linux; no external DB or network)."""
import argparse
import ctypes
from dataclasses import dataclass
import errno
import hashlib
import http.client
import json
import os
from pathlib import Path
import re
import secrets
import select
import shutil
import signal
import socket
import stat
import subprocess as sp
import sys
import tempfile
import time

REPO = Path(__file__).resolve().parents[2]
DB = 'staging_cli_cluster'
VERSION = 'cli-cluster-fixture'
SLOTS = ('node-a', 'node-b')
ENV = {'LC_ALL': 'C', 'HOME': '/nonexistent'}
TOOLS = dict(ip='/usr/bin/ip', ss='/usr/bin/ss', sysctl='/usr/sbin/sysctl', mount='/usr/bin/mount',
             umount='/usr/bin/umount', chroot='/usr/bin/chroot', setpriv='/usr/bin/setpriv', ldd='/usr/bin/ldd')
# The explicit operator opt-in refers to these reviewed bytes, not any file
# that happens to have a matching (self-reported) checksum in its provenance.
DONOR = {
    'schema.sql': '7d20c4474ecdcc724be31ed839bbddb438af64dddef39157bcf93ab3c159e5a9',
    'schema.provenance': '3d0ec8105b66f43be29cfb6c779645c045bf721d65e01cb8ba9c10185030b0f8',
    'producer.log': '99e6dc18a2c74b945374cc3fd936840bdb73e227daf694c586ea6587eca946cb',
}


class Failure(Exception):
    pass


class Blocked(Failure):
    pass


def need(ok, message, kind=Failure):
    if not ok:
        raise kind(message)


def sha(path):
    with path.open('rb') as f:
        return hashlib.file_digest(f, 'sha256').hexdigest()


def local_path(raw, *, directory=False):
    path = Path(raw)
    need(path.is_absolute() and (path.is_dir() if directory else path.is_file()),
         'missing reviewed absolute input path', Blocked)
    return path.resolve(strict=True)


def file_key(st):
    return st.st_dev, st.st_ino


@dataclass(frozen=True)
class Lease:
    owner: str
    holder: str
    generation: int
    expiry: int
    now: int

    @property
    def token(self):
        return self.owner, self.holder, self.generation


class Gate:
    def __init__(self, args):
        self.a = args
        self.work = None
        self.children = {}
        self.mounts = []
        self.interrupted = None
        self.deadline = time.monotonic() + 780
        self.cleaning = False
        self.phase = 'preflight'
        self.evidence = {'profile': 'cli-cluster-positive', 'full': 'BLOCKED', 'runs': []}

    def interrupt(self, sig, _frame):
        # Do not raise inside process/mount creation before ownership is recorded.
        self.interrupted = sig

    def budget(self, seconds):
        if self.cleaning:
            return seconds
        left = self.deadline - time.monotonic()
        need(self.interrupted is None and left > 0, 'interrupted or outer watchdog expired')
        return min(seconds, left)

    def start(self, cmd, *, role, env=ENV, stdin=sp.DEVNULL, stdout=sp.PIPE, stderr=sp.DEVNULL, cwd='/'):
        self.budget(1)
        # Popen's DEVNULL is O_RDWR; the cluster CLI requires O_RDONLY on fd 0.
        with open('/dev/null', 'rb') as null_in:
            proc = sp.Popen([str(x) for x in cmd], env=env, stdin=null_in if stdin == sp.DEVNULL else stdin,
                            stdout=stdout, stderr=stderr, cwd=cwd, close_fds=True, start_new_session=True)
            self.children[proc] = role
        return proc

    def forget(self, proc):
        need(proc.returncode is not None, 'cannot release ownership of a live child')
        self.children.pop(proc)
        for f in (proc.stdin, proc.stdout, proc.stderr):
            if f:
                f.close()

    def run(self, cmd, *, seconds=5, data=None, role='helper', codes=(0,), **kw):
        proc = self.start(cmd, role=role, stdin=sp.PIPE if data is not None else sp.DEVNULL, **kw)
        try:
            output, errors = proc.communicate(input=data, timeout=self.budget(seconds))
        except sp.TimeoutExpired:
            raise Failure('bounded command timed out') from None
        self.forget(proc)
        diagnostic = re.search(rb'^ERROR ([0-9]{3,5}) \([0-9A-Z]{5}\)', errors or b'', re.M)
        suffix = ' (MySQL error ' + diagnostic[1].decode() + ')' if diagnostic else ''
        need(proc.returncode in codes, 'bounded command exited unexpectedly' + suffix)
        return output

    def wait(self, proc, expected, seconds=10, *, check_tail=False):
        try:
            rc = proc.wait(timeout=self.budget(seconds))
        except sp.TimeoutExpired:
            raise Failure('owned process did not exit within its grace period') from None
        try:
            need(rc == expected, 'owned process exit status mismatch')
            if check_tail:
                os.set_blocking(proc.stdout.fileno(), False)
                need(os.read(proc.stdout.fileno(), 1) == b'', 'extra readiness output or surviving pipe writer')
        finally:
            self.forget(proc)
        return rc

    def poll(self, seconds, children, condition, message):
        end = time.monotonic() + self.budget(seconds)
        while time.monotonic() < end:
            self.budget(1)
            need(all(p.poll() is None for p in children), 'owned child exited before assertion completed')
            value = condition()
            if value and time.monotonic() <= end:
                need(all(p.poll() is None for p in children), 'owned child exited during assertion')
                return value
            time.sleep(.075)
        raise Failure(message)

    def preflight(self):
        need(self.a.offline_reviewed and sys.platform == 'linux' and os.geteuid() == 0 and sys.version_info >= (3, 11),
             'requires --offline-reviewed, Linux, root namespace setup and Python 3.11+', Blocked)
        self.uid = self.a.run_as
        need(self.uid is not None and 1000 <= self.uid < (1 << 31) and self.uid != 65534,
             'provide a dedicated unused fixture UID via --run-as', Blocked)
        for status in Path('/proc').glob('[0-9]*/status'):
            try:
                match = re.search(r'^Uid:\s+(.*)$', status.read_text(), re.M)
            except (FileNotFoundError, ProcessLookupError):
                continue
            need(not match or str(self.uid) not in match[1].split(), 'fixture UID already in use', Blocked)
        need(Path('/tmp').resolve() == Path('/tmp') and Path('/tmp').stat().st_uid == 0 and
             Path('/tmp').stat().st_mode & stat.S_ISVTX, 'requires root-owned sticky /tmp', Blocked)
        self.tools = {k: local_path(v) for k, v in {**TOOLS, 'go': self.a.go, 'mysqld': self.a.mysqld,
                                                    'mysql': self.a.mysql}.items()}
        need(all(os.access(p, os.X_OK) for p in self.tools.values()), 'required executable unavailable', Blocked)
        self.share = local_path(self.a.mysql_share, directory=True)
        self.modules = local_path(self.a.module_cache, directory=True)
        self.cache = local_path(self.a.build_cache, directory=True) if self.a.build_cache else None
        donor = local_path(self.a.donor, directory=True)
        # Never pass the dump to mysql; use only the two exact reviewed CREATE
        # TABLE statements. No account data, settings or migration marker.
        donor_bytes = {}
        for name, digest in DONOR.items():
            try:
                with os.fdopen(os.open(donor / name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), 'rb') as f:
                    st = os.fstat(f.fileno())
                    need(stat.S_ISREG(st.st_mode) and st.st_size <= 1 << 20, 'invalid donor file', Blocked)
                    content = f.read((1 << 20) + 1)
            except OSError:
                raise Blocked('could not open reviewed donor files without following symlinks') from None
            need(hashlib.sha256(content).hexdigest() == digest, 'reviewed donor digest mismatch', Blocked)
            donor_bytes[name] = content
        self.ddl = b''
        for table in (b'nodes', b'assignments'):
            matches = re.findall(rb'^CREATE TABLE `' + table + rb'` \(\n.*?^\) ENGINE=InnoDB[^\n]*;\n',
                                 donor_bytes['schema.sql'], re.M | re.S)
            need(len(matches) == 1, 'donor table definition missing or ambiguous', Blocked)
            self.ddl += matches[0]
        self.evidence['donor_sha256'] = DONOR
        self.evidence['tool_sha256'] = {name: sha(self.tools[name]) for name in ('mysql', 'mysqld', 'go')}

    def namespaces(self):
        self.phase = 'namespace preflight'
        kinds = ('net', 'mnt', 'ipc')
        before = {k: os.stat(f'/proc/self/ns/{k}').st_ino for k in kinds}
        # All subsequent tools—including builds and HTTP probes—are now offline.
        if ctypes.CDLL(None, use_errno=True).unshare(0x40000000 | 0x00020000 | 0x08000000) != 0:
            raise Blocked('could not create fresh network, mount and IPC namespaces')
        try:
            self.run([self.tools['mount'], '--make-rprivate', '/'])
        except Failure:
            raise Blocked('could not make mount propagation private') from None
        self.names = {k: os.stat(f'/proc/self/ns/{k}').st_ino for k in kinds}
        need(all(self.names[k] != before[k] for k in kinds), 'namespace identity not fresh', Blocked)
        need(not any(field.startswith((b'shared:', b'master:')) for row in Path('/proc/self/mountinfo').read_bytes().splitlines()
                     for field in row.partition(b' - ')[0].split()[6:]), 'mount propagation not private', Blocked)
        links = json.loads(self.run([self.tools['ip'], '-j', 'addr', 'show']))
        need(len(links) == 1 and links[0]['ifname'] == 'lo' and 'UP' not in links[0]['flags'],
             'network not disconnected before builds', Blocked)
        self.evidence['namespace_inodes'] = self.names
        self.work = Path(tempfile.mkdtemp(prefix='zh-cc.', dir='/tmp'))

    def loopback(self):
        self.phase = 'loopback verification'
        sysctl, ip = self.tools['sysctl'], self.tools['ip']
        self.run([sysctl, '-qw', 'net.ipv4.ip_forward=0', 'net.ipv6.conf.all.disable_ipv6=1',
                  'net.ipv6.conf.default.disable_ipv6=1', 'net.ipv6.conf.lo.disable_ipv6=1'])
        self.run([ip, 'link', 'set', 'lo', 'up'])
        self.verify_network()
        self.listeners({})

    def verify_network(self):
        sysctl, ip = self.tools['sysctl'], self.tools['ip']
        links = json.loads(self.run([ip, '-j', 'addr', 'show']))
        routes = json.loads(self.run([ip, '-j', '-4', 'route', 'show', 'table', 'all']))
        need(len(links) == 1 and links[0]['ifname'] == 'lo' and {'UP', 'LOOPBACK'} <= set(links[0]['flags']) and
             [(a['family'], a['local'], a['prefixlen']) for a in links[0]['addr_info']] == [('inet', '127.0.0.1', 8)] and
             {(r.get('type'), r.get('dst')) for r in routes} == {('local', '127.0.0.0/8'), ('local', '127.0.0.1'),
                                                                  ('broadcast', '127.255.255.255')} and
             len(routes) == 3 and all(r.get('dev') == 'lo' and r.get('table') == 'local' and 'gateway' not in r for r in routes) and
             json.loads(self.run([ip, '-j', '-6', 'route', 'show', 'table', 'all'])) == [] and
             self.run([sysctl, '-n', 'net.ipv4.ip_forward', 'net.ipv6.conf.all.disable_ipv6',
                       'net.ipv6.conf.default.disable_ipv6', 'net.ipv6.conf.lo.disable_ipv6']).split() == [b'0', b'1', b'1', b'1'],
             'network is not IPv4-loopback-only')

    def listeners(self, expected):
        observed = {}
        for row in self.run([self.tools['ss'], '-H', '-lntup']).splitlines():
            fields = row.split(maxsplit=6)
            match = re.fullmatch(rb'127\.0\.0\.1:([1-9][0-9]{0,4})', fields[4])
            need(fields[:2] == [b'tcp', b'LISTEN'] and match and len(fields) == 7,
                 'unexpected IP listener')
            port = int(match[1])
            pids = {int(p) for p in re.findall(rb'\bpid=([0-9]+)', fields[6])}
            need(port not in observed and len(pids) == 1, 'listener does not have exactly one expected owner')
            observed[port] = pids.pop()
        need(observed == expected, 'unexpected IP listener set or owner PID')

    def build(self):
        self.phase = 'offline builds'
        dirs = {n: self.work / n for n in ('home', 'tmp', 'cache')}
        for path in dirs.values():
            path.mkdir(mode=0o700)
        env = dict(ENV, HOME=str(dirs['home']), TMPDIR=str(dirs['tmp']), GOCACHE=str(self.cache or dirs['cache']),
                   GOMODCACHE=str(self.modules), GOENV='off', GOWORK='off', GOTOOLCHAIN='local', GOPROXY='off',
                   GOSUMDB='off', GOVCS='*:off', CGO_ENABLED='0', GOTELEMETRY='off')
        go = self.tools['go']
        need(self.run([go, 'env', 'GOVERSION'], env=env, cwd=REPO) == b'go1.26.8\n',
             'requires cached Go 1.26.8', Blocked)

        def sources():
            files = [REPO / n for n in ('go.mod', 'go.sum')]
            for d in ('cmd', 'internal'):
                files += [p for p in (REPO / d).rglob('*') if p.is_file()]
            files += list(Path(__file__).parent.glob('cli-cluster*'))
            h = hashlib.sha256()
            for p in sorted(files):
                h.update(f'{p.relative_to(REPO)} {sha(p)}\n'.encode())
            return h.hexdigest()

        source = sources()
        self.bin = {name: self.work / name for name in ('tagged', 'untagged')}
        for name, path in self.bin.items():
            tags = ['-tags', 'staging_cluster'] if name == 'tagged' else []
            self.run([go, 'build', *tags, '-mod=readonly', '-trimpath', '-buildvcs=false', '-o', path, './cmd/zerohome'],
                     seconds=300, env=env, cwd=REPO, role='build')
        need(source == sources(), 'repository inputs changed during offline build')
        self.evidence.update(source_sha256=source, binary_sha256={k: sha(v) for k, v in self.bin.items()}, go='go1.26.8')

    def mount(self, target, args):
        self.run([self.tools['mount'], *args, target])
        self.mounts.append(target)

    def jail(self):
        self.phase = 'private filesystem setup'
        self.root = self.work / 'root'
        for d in ('bin', 'dev', 'proc', 'tmp', 'share/mysql'):
            (self.root / d).mkdir(parents=True, mode=0o755)
            (self.root / d).chmod(0o755)
        self.root.chmod(0o755)
        (self.root / 'share').chmod(0o755)
        # Copy reviewed program dependencies individually. No host /etc, /run,
        # library directories, MySQL option files, provider devices or sockets.
        for name, src in {**self.bin, **{k: self.tools[k] for k in ('mysql', 'mysqld', 'setpriv')}}.items():
            dst = self.root / 'bin' / name
            shutil.copyfile(src, dst)
            dst.chmod(0o555)
            if name in self.bin:
                need(sha(dst) == self.evidence['binary_sha256'][name], 'staged CLI binary differs from build')
                continue
            raw = self.run([self.tools['ldd'], src])
            need(b'not found' not in raw, 'missing local runtime library', Blocked)
            deps = re.findall(rb'^\s*(?:[^\s]+ => )?(/[^\s]+) \(0x[0-9a-f]+\)', raw, re.M)
            need(deps, 'could not resolve local runtime libraries', Blocked)
            for dep in deps:
                path = Path(os.fsdecode(dep))
                need(any(path.is_relative_to(base) for base in ('/lib', '/lib64', '/usr/lib', '/usr/lib64')),
                     'non-system runtime library', Blocked)
                target = self.root / str(path).lstrip('/')
                target.parent.mkdir(parents=True, exist_ok=True)
                if not target.exists():
                    shutil.copyfile(path, target)
                    target.chmod(0o555)
        shutil.copyfile(self.share / 'english/errmsg.sys', self.root / 'share/mysql/errmsg.sys')
        (self.root / 'share/mysql/errmsg.sys').chmod(0o444)
        charset = self.share / 'charsets'
        for path in charset.glob('*.xml'):
            target = self.root / 'share/mysql/charsets' / path.name
            target.parent.mkdir(exist_ok=True)
            target.parent.chmod(0o755)
            shutil.copyfile(path, target)
            target.chmod(0o444)
        # Parent directories created for the copied ELF dependencies must be
        # traversable after dropping UID, regardless of the supervisor's umask.
        for path in self.root.rglob('*'):
            if path.is_dir():
                path.chmod(0o755)
        for dev in ('null', 'urandom'):
            target = self.root / 'dev' / dev
            target.touch()
            self.mount(target, ['--bind', '/dev/' + dev])
            self.run([self.tools['mount'], '-o', 'remount,bind,ro,nosuid,noexec', target])
        self.mount(self.root / 'proc', ['-t', 'proc', '-o', 'ro,nosuid,nodev,noexec,hidepid=2', 'proc'])

    def sandbox(self, *argv):
        return [self.tools['chroot'], self.root, '/bin/setpriv', f'--reuid={self.uid}', f'--regid={self.uid}',
                '--clear-groups', '--inh-caps=-all', '--ambient-caps=-all', '--bounding-set=-all',
                '--no-new-privs', '--pdeathsig=KILL', '--', *argv]

    def pid_checks(self, proc, program):
        p = Path('/proc') / str(proc.pid)
        need(file_key((p / 'exe').stat()) == file_key((self.root / 'bin' / program).stat()) and
             file_key((p / 'root').stat()) == file_key(self.root.stat()) and
             all((p / 'ns' / k).stat().st_ino == v for k, v in self.names.items()),
             'child executable, chroot or namespace differs from supervisor contract')
        status = dict(line.split(':', 1) for line in (p / 'status').read_text().splitlines() if ':' in line)
        need(all(status[key].split() == [str(self.uid)] * 4 for key in ('Uid', 'Gid')) and not status['Groups'].strip() and
             all(int(status[key], 16) == 0 for key in ('CapInh', 'CapPrm', 'CapEff', 'CapBnd', 'CapAmb')) and
             status['NoNewPrivs'].strip() == '1', 'child did not drop credentials and capabilities')
        return p

    def open_log(self, name):
        return (self.work / name).open('xb')

    def mysql(self, sql, *, startup=False, database=True):
        args = ['/bin/mysql', '--no-defaults', '--no-login-paths', '--protocol=SOCKET', f'--socket={self.scratch}/mysql.sock',
                '--connect-timeout=2', '--local-infile=0', '--commands=OFF', '--binary-mode', '--batch',
                '--skip-column-names', '--user=root']
        if database:
            args.append(f'--database={DB}')
        env = dict(ENV, MYSQL_PWD=self.admin_password) if self.admin_password else ENV
        out = self.run(self.sandbox(*args), data=sql.encode() if isinstance(sql, str) else sql,
                       env=env, stderr=sp.PIPE, seconds=3, codes=(0, 1) if startup else (0,))
        need(len(out) <= 8192, 'oversize fixture SQL result')
        return [row.split('\t') for row in out.decode('ascii').splitlines()]

    def database(self, run_no):
        self.phase = 'fresh socket-only MySQL'
        self.admin_password = None
        self.scratch = Path(f'/tmp/fixture-{run_no}')
        self.fixture = self.root / str(self.scratch).lstrip('/')
        for path in (self.fixture, *(self.fixture / d for d in ('data', 'tmp', *SLOTS))):
            path.mkdir(mode=0o700)
            os.chown(path, self.uid, self.uid)
        server = ['/bin/mysqld', '--no-defaults']
        self.phase = 'MySQL version check'
        version = self.run(self.sandbox(*server, '--version'))
        match = re.search(rb'\bVer 8\.4\.([0-9]+)', version)
        need(match and int(match[1]) >= 8 and b'MariaDB' not in version, 'requires offline MySQL 8.4.8 or newer 8.4', Blocked)
        server += [f'--datadir={self.scratch}/data', f'--socket={self.scratch}/mysql.sock',
                   f'--pid-file={self.scratch}/mysql.pid', f'--tmpdir={self.scratch}/tmp', '--lc-messages-dir=/share/mysql',
                   '--persisted-globals-load=OFF', '--skip-networking', '--mysqlx=OFF', '--skip-log-bin', '--skip-name-resolve',
                   '--local-infile=OFF', '--secure-file-priv=NULL']
        self.phase = 'MySQL datadir initialization'
        with self.open_log(f'init-{run_no}.log') as log:
            try:
                self.run(self.sandbox(*server, '--initialize-insecure'), seconds=90, stderr=log, stdout=sp.DEVNULL, role='initializing')
            except Failure:
                codes = sorted(set(re.findall(rb'\[MY-[0-9]+\]', (self.work / f'init-{run_no}.log').read_bytes()[:8192])))
                raise Failure('datadir initialization failed' + (': ' + b' '.join(codes).decode() if codes else '')) from None
        need(not (self.fixture / 'mysql.sock').exists(), 'initialization left an unexpected socket')
        with self.open_log(f'mysql-{run_no}.log') as log:
            self.db = self.start(self.sandbox(*server), role='mysql', stdout=sp.DEVNULL, stderr=log)
        sock = self.fixture / 'mysql.sock'
        self.poll(30, [self.db], lambda: sock.is_socket() and self.mysql('SELECT 1;', startup=True, database=False) == [['1']],
                  'MySQL socket readiness timed out')
        need(stat.S_ISSOCK(sock.lstat().st_mode) and sock.lstat().st_uid == self.uid, 'unexpected fixture socket type or owner')
        self.pid_checks(self.db, 'mysqld')
        settings = self.mysql('SELECT @@global.skip_networking, @@global.socket, @@global.datadir, '
                              '@@global.persisted_globals_load, @@global.local_infile;', database=False)
        need(settings == [['1', f'{self.scratch}/mysql.sock', f'{self.scratch}/data/', '0', '0']] and
             self.mysql("SELECT COUNT(*) FROM information_schema.plugins WHERE plugin_name='mysqlx' AND plugin_status='ACTIVE';",
                        database=False) == [['0']], 'unexpected fixture MySQL globals or X plugin')
        self.listeners({})
        self.phase = 'MySQL fixture schema, audit, and grants'
        # Do not leave an unauthenticated admin socket while running the CLIs.
        admin_password = secrets.token_hex(24)
        self.mysql(f"ALTER USER 'root'@'localhost' IDENTIFIED BY '{admin_password}';", database=False)
        self.admin_password = admin_password
        self.password = secrets.token_hex(24)
        self.mysql(f'CREATE DATABASE {DB} CHARACTER SET utf8mb4;', database=False)
        self.mysql(self.ddl + b"""
CREATE TABLE lease_audit (
 seq BIGINT AUTO_INCREMENT PRIMARY KEY, kind CHAR(1) NOT NULL, owner VARCHAR(64), holder VARCHAR(64),
 generation BIGINT NOT NULL, updated BIGINT NOT NULL, previous_expiry BIGINT NOT NULL,
 expiry BIGINT NOT NULL, db_clock BIGINT NOT NULL
) ENGINE=InnoDB;
CREATE TRIGGER lease_created AFTER INSERT ON assignments FOR EACH ROW
 INSERT INTO lease_audit (kind,owner,holder,generation,updated,previous_expiry,expiry,db_clock)
 VALUES ('I',NEW.owner_node_id,NEW.holder,NEW.generation,NEW.updated_at,0,NEW.expires_at,UNIX_TIMESTAMP());
CREATE TRIGGER lease_changed AFTER UPDATE ON assignments FOR EACH ROW
 INSERT INTO lease_audit (kind,owner,holder,generation,updated,previous_expiry,expiry,db_clock)
 SELECT 'U',NEW.owner_node_id,NEW.holder,NEW.generation,NEW.updated_at,OLD.expires_at,NEW.expires_at,UNIX_TIMESTAMP()
 WHERE NOT ((BINARY OLD.owner_node_id <=> BINARY NEW.owner_node_id) AND (BINARY OLD.holder <=> BINARY NEW.holder)
            AND OLD.generation = NEW.generation);
""")
        user = f"'{DB}'@'localhost'"
        self.mysql(f"CREATE USER {user} IDENTIFIED BY '{self.password}';\n" + ''.join(
            f'GRANT SELECT, INSERT, UPDATE ON {DB}.{table} TO {user};\n' for table in ('assignments', 'nodes')))
        need(self.mysql('SELECT (SELECT COUNT(*) FROM nodes), (SELECT COUNT(*) FROM assignments), '
                        '(SELECT COUNT(*) FROM lease_audit);') == [['0', '0', '0']], 'fixture tables not empty')
        self.current.update(mysql_version='8.4.' + match[1].decode(), mysql_pid=self.db.pid,
                            fixture='fresh socket-only MySQL; two reviewed donor tables and private audit')

    def cluster_env(self, slot):
        return dict(ENV, HOST='127.0.0.1', PORT='0', ZEROHOME_APP_VERSION=VERSION,
                    ZEROHOME_STAGING_CLI_CLUSTER='1', ZEROHOME_STAGING_CLI_CLUSTER_SCRATCH=str(self.scratch),
                    ZEROHOME_STAGING_CLI_CLUSTER_NODE=slot,
                    ZEROHOME_MYSQL_DSN=f'{DB}:{self.password}@unix({self.scratch}/mysql.sock)/{DB}')

    def controls(self):
        self.phase = 'build activation controls (no MySQL)'
        for program, value, reason in (
            ('untagged', '1', b'requires Linux and a staging_cluster build'),
            ('tagged', '', b'requires explicit activation'),
        ):
            path = self.work / (program + '-control.log')
            with path.open('xb') as log:
                p = self.start(self.sandbox('/bin/' + program), role='cli', stderr=log,
                               env=dict(ENV, HOST='127.0.0.1', PORT='0', ZEROHOME_STAGING_CLI_CLUSTER=value))
            self.wait(p, 1, 5, check_tail=True)
            need(reason in path.read_bytes()[:4096], 'activation control diagnostic mismatch')
            self.listeners({})
        # No opt-in: ordinary startup without any DSN or fixture directories.
        path = self.work / 'ordinary-control.log'
        with path.open('xb') as log:
            p = self.start(self.sandbox('/bin/tagged'), role='cli', stderr=log,
                           env=dict(ENV, HOST='127.0.0.1', PORT='0', ZEROHOME_APP_VERSION=VERSION))

        def ready():
            match = re.search(rb'zerohome listening on 127\.0\.0\.1:([1-9][0-9]{0,4})\n', path.read_bytes()[:4096])
            return int(match[1]) if match else None

        port = self.poll(10, [p], ready, 'ordinary CLI startup not observed')
        self.listeners({port: p.pid})
        self.http(port)
        p.terminate()
        self.wait(p, 0, check_tail=True)
        self.closed(port)
        self.listeners({})
        self.evidence['activation_controls'] = 'untagged opt-in and empty tagged opt-in refused; tagged unselected starts ordinary HTTP without DB or READY'

    def launch_cli(self, slot, run_no):
        with self.open_log(f'{run_no}-{slot}.log') as log:
            stderr = file_key(os.fstat(log.fileno()))
            p = self.start(self.sandbox('/bin/tagged'), role='cli', env=self.cluster_env(slot), stderr=log)
        return p, file_key(os.fstat(p.stdout.fileno())), stderr, self.work / f'{run_no}-{slot}.log'

    def readiness(self, launch, siblings):
        p, pipe, stderr, log = launch
        data = bytearray()
        fd = p.stdout.fileno()
        os.set_blocking(fd, False)

        def record():
            if not select.select([fd], [], [], 0)[0]:
                return None
            chunk = os.read(fd, 128 - len(data))
            need(chunk, 'empty/incomplete readiness pipe')
            data.extend(chunk)
            need(len(data) < 128, 'oversized readiness record')
            return bytes(data) if b'\n' in data else None

        try:
            raw = self.poll(14, [p, self.db, *siblings], record, 'CLI readiness not observed')
        except Failure:
            if p.poll() is not None:
                with log.open('rb') as f:
                    raw = f.read(4096)
                diagnoses = (b'could not audit inherited descriptors', b'requires read-only /dev/null',
                             b'separate anonymous write-only readiness pipe', b'private owned scratch',
                             b'canonical scratch directory', b'unexpected ZEROHOME_', b'requires the scratch Unix socket',
                             b'socket-only fixture MySQL', b'fixture tables and columns',
                             b'provision staging cluster identity', b'register staging cluster node',
                             b'invalid node registration', b'could not report readiness')
                matched = next((msg.decode() for msg in diagnoses if msg in raw), 'unclassified diagnostic')
                raise Failure(f'CLI startup exit {p.returncode}: {matched}') from None
            raise
        m = re.fullmatch(rb'READY 127\.0\.0\.1:([1-9][0-9]{0,4})\n', raw)
        need(m and int(m[1]) <= 65535, 'malformed or extra readiness output')
        base = self.pid_checks(p, 'tagged')
        files = [base / 'fd' / str(i) for i in range(3)]
        stats = [f.stat() for f in files]
        def flags(i):
            return int(re.search(r'^flags:\s+(\d+)$', (base / 'fdinfo' / str(i)).read_text(), re.M)[1], 8)
        need(stat.S_ISCHR(stats[0].st_mode) and stats[0].st_rdev == os.stat('/dev/null').st_rdev and
             flags(0) & os.O_ACCMODE == os.O_RDONLY and stat.S_ISFIFO(stats[1].st_mode) and
             re.fullmatch(r'pipe:\[\d+\]', os.readlink(files[1])) and
             file_key(stats[1]) == pipe and flags(1) & os.O_ACCMODE == os.O_WRONLY and flags(1) & os.O_NONBLOCK and
             file_key(stats[2]) == stderr and stat.S_ISREG(stats[2].st_mode) and pipe != stderr,
             'unexpected CLI descriptor identity, access mode or cross-wiring')
        return int(m[1])

    def http(self, port, *, narrow=False):
        for method, path, status in (('GET', '/v1/health', 200), ('GET', '/v1/version', 200),
                                     *((('GET', '/v1/assignments', 404), ('POST', '/v1/health', 405)) if narrow else ())):
            client = http.client.HTTPConnection('127.0.0.1', port, timeout=1)
            try:
                client.request(method, path, headers={'Connection': 'close'})
                response = client.getresponse()
                need(response.status == status, 'unexpected fixture HTTP status')
                raw = response.read(4097)
                need(len(raw) <= 4096, 'oversize fixture HTTP response')
                if status == 200:
                    body = json.loads(raw)
                    need(body['code'] == '000' and (body['data'] == {'status': 'ok'} if path.endswith('/health')
                         else body['data']['version']['app'] == VERSION), 'unexpected health/version envelope')
            finally:
                client.close()

    def closed(self, port):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
            probe.settimeout(1)
            need(probe.connect_ex(('127.0.0.1', port)) == errno.ECONNREFUSED, 'exited CLI listener did not close')

    def nodes(self):
        rows = self.mysql("SELECT node_id, JSON_UNQUOTE(JSON_EXTRACT(configuration,'$.identity_id')),capabilities,"
                          'version,started_at,heartbeat_at,address FROM nodes ORDER BY node_id;')
        need([r[0] for r in rows] == list(SLOTS), 'expected exactly the two fixture node rows')
        result = {}
        for slot, marker, caps, version, started, heartbeat, address in rows:
            need(marker == slot and json.loads(caps) == {} and version == 'staging-cluster' and
                 0 < int(started) <= int(heartbeat) and address == 'NULL', 'invalid node advertisement or identity marker')
            result[slot] = (int(started), int(heartbeat))
        return result

    def identities(self):
        ids = {}
        for slot in SLOTS:
            for name in ('identity', 'started'):
                path = self.fixture / slot / name
                with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), 'rb') as f:
                    st = os.fstat(f.fileno())
                    need(stat.S_ISREG(st.st_mode) and st.st_uid == self.uid and stat.S_IMODE(st.st_mode) == 0o600 and
                         st.st_nlink == 1 and st.st_size <= 1024, 'invalid slot marker or identity file')
                    if name == 'identity':
                        need(json.load(f) == {'node_id': slot, 'state': 'pending'}, 'retained identity is not exact pending slot')
                    ids[slot, name] = file_key(st)
        return ids

    LEASE_SQL = 'SELECT `function`,resource_id,owner_node_id,holder,generation,expires_at,UNIX_TIMESTAMP() FROM assignments'
    AUDIT_SQL = 'SELECT kind,owner,holder,generation,updated,previous_expiry,expiry,db_clock FROM lease_audit ORDER BY seq'

    @staticmethod
    def parse_lease(rows, allow_empty=False):
        if not rows and allow_empty:
            return None
        need(len(rows) == 1 and rows[0][:2] == ['healthcheck', '0'], 'expected exactly one healthcheck/0 assignment')
        owner, holder, generation, expiry, now = rows[0][2:]
        return Lease(owner, holder, int(generation), int(expiry), int(now))

    def lease(self, *, allow_empty=False, locking=False):
        return self.parse_lease(self.mysql(self.LEASE_SQL + (' FOR UPDATE;' if locking else ';')), allow_empty)

    @staticmethod
    def parse_audit(rows):
        return [(kind, owner, holder, *map(int, (gen, updated, prev, expiry, clock)))
                for kind, owner, holder, gen, updated, prev, expiry, clock in rows]

    def audit(self):
        return self.parse_audit(self.mysql(self.AUDIT_SQL + ';'))

    def lease_and_audit(self):
        # A takeover can commit between two independent SQL calls. Assignment
        # and trigger rows must be read from the same transactional snapshot.
        rows = self.mysql('START TRANSACTION WITH CONSISTENT SNAPSHOT; ' + self.LEASE_SQL +
                          "; SELECT 'audit'; " + self.AUDIT_SQL + '; COMMIT;')
        split = rows.index(['audit'])
        return self.parse_lease(rows[:split]), self.parse_audit(rows[split + 1:])

    def positive(self, run_no):
        self.current = {'run': run_no}
        self.evidence['runs'].append(self.current)
        self.database(run_no)
        self.phase = 'dual CLI readiness and registration'
        launched = {slot: self.launch_cli(slot, run_no) for slot in SLOTS}
        procs = {slot: x[0] for slot, x in launched.items()}
        need(launched['node-a'][1] != launched['node-b'][1] and launched['node-a'][2] != launched['node-b'][2],
             'CLI stdio is shared across slots')
        ports = {slot: self.readiness(x, [p for p in procs.values() if p != x[0]]) for slot, x in launched.items()}
        need(len(set(ports.values())) == 2, 'ready addresses are not distinct')
        self.verify_network()
        self.listeners({ports[s]: p.pid for s, p in procs.items()})
        for port in ports.values():
            self.http(port, narrow=True)
        ids = self.identities()
        initial = self.nodes()
        self.current['ready'] = {s: {'pid': procs[s].pid, 'port': ports[s]} for s in SLOTS}
        everyone = [self.db, *procs.values()]
        self.phase = 'first token, renewal and dual heartbeats'
        first = self.poll(6, everyone, lambda: self.lease(allow_empty=True), 'first assignment not created')
        need(first.owner in SLOTS and first.holder not in ('', 'NULL') and first.generation == 1 and first.expiry > first.now,
             'first token is not live generation 1')
        audit = self.audit()
        need(len(audit) == 1 and audit[0][:4] == ('I', *first.token) and audit[0][5] == 0 and
             audit[0][4] <= audit[0][7] < audit[0][6] <= first.expiry, 'first acquisition audit mismatch')
        acquired = audit[0]

        def dual_progress():
            current, nodes = self.lease(), self.nodes()
            need(current.token == first.token and current.expiry > current.now and self.audit() == [acquired],
                 'unexpected token change before owner crash')
            need(all(nodes[s][0] == initial[s][0] and nodes[s][1] >= initial[s][1] for s in SLOTS),
                 'node incarnation or heartbeat regressed')
            return current if current.expiry > first.expiry and all(nodes[s][1] > initial[s][1] for s in SLOTS) else None

        first_renewed = self.poll(7, everyone, dual_progress, 'first token renewal and both heartbeats not observed')
        self.phase = 'owner crash and database-clock takeover'
        dead = first.owner
        alive = next(s for s in SLOTS if s != dead)
        owner, survivor = procs[dead], procs[alive]
        owner.kill()
        self.wait(owner, -signal.SIGKILL, 3, check_tail=True)
        # Serialize with any renewal already in progress when the owner died.
        frozen = self.lease(locking=True)
        self.closed(ports[dead])
        need(frozen.token == first.token and frozen.expiry >= first_renewed.expiry and frozen.expiry > frozen.now,
             'owner crash did not leave its last token live')
        # A query already in flight at SIGKILL can still commit. Capture the
        # heartbeat after the killed child's socket is gone, then verify it is
        # unchanged throughout expiry, survivor renewal and graceful release.
        after_kill = self.nodes()
        self.listeners({ports[alive]: survivor.pid})
        self.http(ports[alive])

        def takeover():
            current, rows = self.lease_and_audit()
            nodes = self.nodes()
            self.http(ports[alive])
            need(nodes[dead] == after_kill[dead] and nodes[alive][0] == initial[alive][0],
                 'dead heartbeat or node incarnation changed after owner crash')
            if current.token == first.token:
                need(current.expiry == frozen.expiry and rows == [acquired],
                     'crashed token was extended or unexpectedly transitioned')
                return None
            need(current.owner == alive and current.generation == 2 and current.holder not in ('', 'NULL', first.holder) and
                 current.expiry > current.now, 'first transition was not a live replacement token')
            need(len(rows) == 2 and rows[0] == acquired and rows[1][:4] == ('U', *current.token),
                 'unexpected audit transition after owner crash')
            _, _, _, _, updated, previous, expiry, clock = rows[1]
            need(previous == frozen.expiry and previous <= updated <= clock < expiry <= current.expiry,
                 'takeover preceded expiry according to DB clock or audit does not match last expiry')
            return current, rows[1]

        second, took = self.poll(16, [survivor, self.db], takeover, 'survivor did not take over after expiry')

        def renew():
            current, row = takeover()
            need(current.token == second.token and row == took, 'unexpected replacement transition during renewal')
            return current if current.expiry > second.expiry else None

        second_renewed = self.poll(7, [survivor, self.db], renew, 'replacement token did not renew')
        self.phase = 'graceful survivor shutdown and retained evidence'
        survivor.terminate()
        self.wait(survivor, 0, 11, check_tail=True)
        self.closed(ports[alive])
        self.listeners({})
        release = self.lease()
        need(release.token == ('NULL', 'NULL', 2) and release.expiry == 0, 'survivor did not clear exact token')
        final = self.audit()
        need(len(final) == 3 and final[:2] == [acquired, took] and final[2][:4] == ('U', *release.token) and
             second_renewed.expiry <= final[2][5] and final[2][6] == 0 and final[2][4] <= final[2][7],
             'audit does not show exactly acquisition, expiry takeover and final release')
        retained = self.nodes()
        need(retained[dead] == after_kill[dead] and retained[alive][0] == initial[alive][0] and
             retained[alive][1] > after_kill[alive][1] and self.identities() == ids, 'retained node or identity state mismatch')
        self.current.update(owner=dead, survivor=alive, owner_exit=-signal.SIGKILL, survivor_exit=0,
                            first_expiry=first.expiry, first_renewed_expiry=first_renewed.expiry,
                            crash_observed_at=frozen.now, crash_expiry=frozen.expiry, takeover_updated_at=took[4],
                            takeover_db_clock=took[7], replacement_expiry=second.expiry,
                            replacement_renewed_expiry=second_renewed.expiry, audit_generations=[1, 2, 2],
                            retained_pending_identities=True, both_heartbeats_advanced=True, dead_heartbeat_frozen=True)
        need(self.db.poll() is None, 'MySQL exited unexpectedly before fixture shutdown')
        self.db.terminate()
        self.wait(self.db, 0, 12)
        need(not (self.fixture / 'mysql.sock').exists(), 'MySQL did not clear its socket on shutdown')
        shutil.rmtree(self.fixture)
        self.current['fixture_reaped_removed'] = True

    def cleanup(self):
        self.cleaning = True
        clean = True
        # Stop any exact owned CLI before touching its DB; only offline builds
        # may have compiler subprocesses, in their own private process group.
        ordered = sorted(self.children, key=lambda p: {'cli': 0, 'mysql': 2}.get(self.children[p], 1))
        for proc in ordered:
            role = self.children[proc]
            # Never progress to DB teardown while CLI reaping is uncertain.
            if role == 'mysql' and any(r == 'cli' for r in self.children.values()):
                return False
            try:
                if role == 'build' and proc.returncode is None:
                    try:
                        os.killpg(proc.pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                elif proc.poll() is None:
                    proc.terminate()
                try:
                    proc.wait(timeout=4)
                except sp.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=3)
                self.forget(proc)
            except (OSError, sp.TimeoutExpired, Failure):
                clean = False
        if self.children:
            return False
        for target in reversed(self.mounts):
            try:
                if sp.run([self.tools['umount'], str(target)], env=ENV, stdin=sp.DEVNULL, stdout=sp.DEVNULL,
                          stderr=sp.DEVNULL, timeout=4, check=False).returncode:
                    clean = False
            except (OSError, sp.TimeoutExpired):
                clean = False
        if self.work and clean:
            try:
                need(not any(row.split()[4].startswith(os.fsencode(self.work) + b'/')
                             for row in Path('/proc/self/mountinfo').read_bytes().splitlines()), 'scratch mount survived cleanup')
                shutil.rmtree(self.work)
                clean = not self.work.exists()
            except (OSError, Failure):
                clean = False
        return clean


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--offline-reviewed', action='store_true', help='explicitly authorize local fixture run on a reviewed host')
    parser.add_argument('--run-as', type=int, help='dedicated unused non-root UID and GID (numeric)')
    parser.add_argument('--go', default='/usr/bin/go')
    parser.add_argument('--module-cache', default='/root/go/pkg/mod')
    parser.add_argument('--build-cache', help='optional reviewed local cache; otherwise creates a private cache')
    parser.add_argument('--mysqld', default='/usr/sbin/mysqld')
    parser.add_argument('--mysql', default='/usr/bin/mysql')
    parser.add_argument('--mysql-share', default='/usr/share/mysql')
    parser.add_argument('--donor', default='/tmp/zerohome-schema.np19YpY2')
    parser.add_argument('--repeat', type=int, choices=range(1, 4), default=2, help='fresh MySQL fixtures (default: 2)')
    gate = Gate(parser.parse_args())
    for sig in (signal.SIGTERM, signal.SIGINT, signal.SIGALRM):
        signal.signal(sig, gate.interrupt)
    signal.alarm(780)
    result, reason = 'FAIL', 'not completed'
    try:
        gate.preflight()
        gate.namespaces()
        gate.build()
        gate.jail()
        gate.loopback()
        gate.controls()
        for run in range(1, gate.a.repeat + 1):
            gate.positive(run)
        gate.budget(1)
        result, reason = 'PASS', None
    except Blocked as e:
        result, reason = 'BLOCKED', str(e)
    except Failure as e:
        reason = str(e)
    except Exception as e:
        # Raw errors, output and paths can contain credentials. Emit only the class.
        reason = type(e).__name__
    finally:
        clean = gate.cleanup()
        signal.alarm(0)
    if not clean:
        result, reason = 'FAIL', 'cleanup uncertain; do not reuse fixture'
        if gate.work:
            gate.evidence['retained_private_scratch'] = str(gate.work)
    elif gate.interrupted is not None:
        result, reason = 'FAIL', 'interrupted or outer watchdog expired'
    gate.evidence.update(result=result, cleanup='complete' if clean else 'uncertain', phase=gate.phase)
    if reason:
        gate.evidence['reason'] = reason
    try:
        with tempfile.NamedTemporaryFile(mode='w', dir='/tmp', prefix='zh-cluster-evidence.', suffix='.json', delete=False) as f:
            json.dump(gate.evidence, f, indent=2, sort_keys=True)
            f.write('\n')
        print(f'evidence={f.name}')
    except OSError:
        result, reason = 'FAIL', 'could not persist private sanitized evidence'
    if reason:
        print(f'{gate.phase}: {reason}', file=sys.stderr)
    print(f'cli-cluster={result}\nfull=BLOCKED', flush=True)
    return {'PASS': 0, 'FAIL': 1, 'BLOCKED': 2}[result]


if __name__ == '__main__':
    sys.exit(main())
