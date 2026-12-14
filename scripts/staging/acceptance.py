"""Private implementation of acceptance.sh; no commands are supplied by callers."""

import argparse
import ctypes
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import pwd
import re
import selectors
import shlex
import shutil
import signal
import stat
import subprocess
import tempfile
import time

HERE = Path(__file__).resolve().parent
REPO = HERE.parent.parent
REACT = Path('/opt/zerocams-react')
DOCKER = 'unix:///var/run/docker.sock'
REVISION = '2d9667fa5862e34a8cf7240a017bc40a61cc5a61'
SCHEMA = '49100_device_activity'
IMAGES = ('mysql:8.4.8', 'alpine:3.23.3', 'ghcr.io/zerolink-m/zerohome:stable')
IMAGE_ID = r'sha256:[a-f0-9]{64}'
DEFAULT_PATH = '/usr/local/bin:/usr/bin:/bin:/usr/local/sbin:/usr/sbin:/sbin'
FULL = 'full=BLOCKED (integrated CLI and worker deployment, end-to-end playback, delivery and failover not verified together)'
GATES = {
    'cli-smoke': 'CLI accounts, sessions and ICE configuration (no ICE traffic)',
    'restore': 'Disposable donor backup and separate restored Go HTTP',
    'react-session': 'React and same-origin Go account/session E2E (no media)',
    'rtsp-media': 'Isolated RTSP/H.264 and injected Go fMP4/HLS fixture',
    'turn-allocation': 'Local UDP TURN allocation and explicit credential rejections',
    'browser-vp8': 'Synthetic VP8 via Go WebSocket in Chromium',
    'browser-opus': 'Synthetic VP8 and Opus via Go WebSocket in Chromium',
    'browser-turn': 'Synthetic Pion/Chromium relay-only UDP (not CLI signaling)',
    'motion-photo': 'Injected frames, detector and photo store on migrated MySQL',
    'notification': 'Fixture schema with in-process notification sink',
    'cluster': 'Socket fixture schemas, coordinator and subprocess failover',
}
TESTS = {
    'rtsp-media': ('TestStagingMediaLauncherFixture',),
    'browser-vp8': ('TestStagingBrowserWebRTCPlayback',),
    'browser-opus': ('TestStagingBrowserWebRTCAudioDecode',),
    'browser-turn': ('TestStagingBrowserTURNMedia',),
    'motion-photo': ('TestMotionPhotoMySQLFlow', 'TestMotionPhotoMySQLFlow/ready',
                     'TestMotionPhotoMySQLFlow/canceled-after-put'),
    'notification': ('TestStagingMySQLNotificationPipeline', *(
        'TestStagingMySQLNotificationPipeline/' + name for name in (
            'persist_and_deliver_once', 'refuse_opt_out_and_revocation_after_load',
            'retry_only_the_failed_recipient'))),
    'cluster': ('TestCoordinatorMySQL', 'TestCoordinatorMySQL/shutdown',
                'TestCoordinatorMySQL/missing_heartbeat_row', 'TestCoordinatorMySQL/lost_lease',
                'TestCoordinatorMySQLSubprocessFailover'),
}
PACKAGES = {'motion-photo': './internal/httpapi', 'notification': './internal/notify',
            'cluster': './internal/cluster/staging'}
TAGS = {'rtsp-media': 'staging_media', 'browser-vp8': 'webrtc_fixture',
        'browser-opus': 'webrtc_fixture', 'browser-turn': 'webrtc_fixture', 'cluster': 'staging_cluster'}
DOCKER_GATES = {'cli-smoke', 'restore', 'react-session', 'turn-allocation', 'browser-turn', 'motion-photo'}
PRIVILEGED = {'react-session', 'rtsp-media', 'browser-vp8', 'browser-opus', 'browser-turn'}
PROBE = (
    'PASS: Go HTTP health and staging version marker',
    'PASS: Go readiness returned empty HTTP 200',
    'PASS: Go registration, login and protected MySQL-backed session read',
    'PASS: authenticated ICE config and fixture HMAC (no STUN/TURN traffic)',
    'PASS: logout revoked only the login session',
)
MARKERS = {
    'cli-smoke': (*PROBE, 'PASS: isolated Go/MySQL/auth/ICE-config smoke only. Full Go staging remains BLOCKED.'),
    'socket-smoke': (*PROBE, 'PASS: disposable socket MySQL and loopback Go/auth/ICE-config smoke only. Full Go staging remains BLOCKED.'),
    'restore': ('Restore: schema and data dump match byte for byte before HTTP writes.',
                'Restore: original bearer and session ID survived; restored password login persisted a second session',
                'PASS: disposable MySQL backup/restore and restored Go HTTP checks'),
    'react-session': (
        'PASS: protected route redirects, Go denies anonymous session read, and browser interception blocks external probe',
        'PASS: React form logs in against Go and displays the protected fixture profile',
        'PASS: reload restores bearer and account UI renders the Go-backed browser session',
        'PASS: UI logout clears local session, protects the route again, and revokes only the browser bearer in Go',
        'PASS: isolated React/Go browser login and session E2E (no media).',
    ),
    'rtsp-media': ('PASS: isolated synthetic RTSP/H.264 only; no staging application coverage implied.',),
}


class Blocked(Exception):
    pass


class Failed(Exception):
    def __init__(self, message, output=''):
        super().__init__(message)
        self.output = output  # Never persisted; extract only allowlisted evidence.


def utc():
    return datetime.now(timezone.utc).isoformat(timespec='seconds')


def digest(path):
    with open(path, 'rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def json_file(path, data):
    temp = path.with_suffix('.partial')
    with temp.open('w') as stream:
        json.dump(data, stream, indent=2)
        stream.write('\n')
        stream.flush()
        os.fsync(stream.fileno())
    temp.replace(path)


def file_arg(value, *, executable=False, directory=False):
    path = Path(value)
    if (not path.is_absolute() or any(ord(c) < 32 for c in value) or
            (not directory and not path.is_file()) or (directory and not path.is_dir()) or
            (executable and not os.access(path, os.X_OK))):
        raise Blocked('missing or invalid absolute local input')
    return path.resolve(strict=True)


def children():
    return [int(pid) for pid in Path(f'/proc/self/task/{os.getpid()}/children').read_text().split()]


def signal_pid(pid, sig):
    try:
        os.kill(pid, sig)
    except ProcessLookupError:
        pass


class Supervisor:
    def __init__(self):
        # Adopt orphaned descendants, including children that started their own
        # sessions (GNU timeout does this). Never enumerate or kill host jobs.
        if ctypes.CDLL(None, use_errno=True).prctl(36, 1, 0, 0, 0):  # PR_SET_CHILD_SUBREAPER
            raise Blocked('cannot supervise local process descendants')
        self.signal = None
        self.service_pid = None
        for sig in (signal.SIGHUP, signal.SIGINT, signal.SIGTERM):
            signal.signal(sig, self.interrupt)

    def interrupt(self, sig, _frame):
        if self.signal is None:
            self.signal = sig

    def orphans(self, pid=None):
        return [child for child in children() if child not in (pid, self.service_pid)]

    def command(self, argv, env, cwd, record, *, limit=30, grace=10, identity=None):
        record['started_utc'] = utc()
        record['exit_code'] = None
        record['signal'] = None
        record['timed_out'] = False
        record['interrupted_by'] = None
        record['process_cleanup'] = 'not started'
        kwargs = {}
        if identity:
            kwargs.update(user=identity.pw_uid, group=identity.pw_gid,
                          extra_groups=os.getgrouplist(identity.pw_name, identity.pw_gid))
        if self.signal:
            record['interrupted_by'] = self.signal
            raise Failed('interrupted before child launch')
        try:
            process = subprocess.Popen(argv, cwd=cwd, env=env, stdin=subprocess.DEVNULL,
                                       stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                       start_new_session=True, umask=0o077, **kwargs)
        except OSError:
            record['ended_utc'] = utc()
            raise Blocked('could not start required local executable') from None
        output = bytearray()
        deadline = time.monotonic() + limit
        stop_at = None
        overflow = False
        pipe = process.stdout
        with pipe, selectors.DefaultSelector() as selector:
            selector.register(pipe, selectors.EVENT_READ)
            while process.poll() is None or selector.get_map():
                now = time.monotonic()
                if stop_at is None and (now >= deadline or self.signal or overflow):
                    record['timed_out'] = now >= deadline
                    record['interrupted_by'] = self.signal
                    # Give the wrapper first chance to run its own cleanup. In
                    # particular don't send the first signal to its Docker CLI.
                    if process.returncode is None:
                        signal_pid(process.pid, self.signal or signal.SIGTERM)
                    stop_at = now + grace
                if process.returncode is not None:
                    # Restore uses process-substitution tee; let it drain and
                    # reap it after its parent exits. Never wait indefinitely.
                    if stop_at is None:
                        stop_at = now + 2
                if stop_at is not None and now >= stop_at:
                    if process.returncode is None:
                        process.kill()
                    break
                if not selector.get_map():
                    time.sleep(.05)
                for key, _ in selector.select(.1):
                    chunk = os.read(key.fd, 65536)
                    if not chunk:
                        selector.unregister(pipe)
                    elif len(output) + len(chunk) <= 8 * 1024 * 1024:
                        output.extend(chunk)
                    else:
                        overflow = True
        try:
            rc = process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            rc = None
        record['ended_utc'] = utc()
        record['exit_code'] = rc if rc is not None and rc >= 0 else None
        record['signal'] = -rc if rc is not None and rc < 0 else None
        # If cleanup left orphans, kill/reap adopted children, but never count
        # this as normal cleanup. Newly adopted grandchildren are handled too.
        until = time.monotonic() + .2
        leftovers = self.orphans(process.pid)
        while leftovers and time.monotonic() < until:
            for pid in leftovers:
                os.waitpid(pid, os.WNOHANG)
            leftovers = self.orphans(process.pid)
            if leftovers:
                time.sleep(.02)
        if rc is None or leftovers:
            record['process_cleanup'] = 'uncertain'
            until = time.monotonic() + 5
            while leftovers and time.monotonic() < until:
                for pid in leftovers:
                    signal_pid(pid, signal.SIGKILL)
                    try:
                        os.waitpid(pid, os.WNOHANG)
                    except ChildProcessError:
                        pass
                time.sleep(.05)
                leftovers = self.orphans(process.pid)
        else:
            record['process_cleanup'] = 'no remaining child processes observed'
        text = output.decode('utf-8', errors='replace')
        if overflow:
            raise Failed('child evidence exceeded capture limit', text)
        if (rc != 0 or record['timed_out'] or record['interrupted_by'] or
                self.signal or record['process_cleanup'] == 'uncertain'):
            raise Failed('child failed, timed out, was interrupted, or left processes behind', text)
        return text


def require(pattern, output):
    match = re.search(pattern, output, re.MULTILINE)
    if not match:
        raise Failed('missing required named evidence')
    return match


def exact(line, output):
    require('^' + re.escape(line) + '$', output)


def terminal_events(output, names, package):
    expected = (*names, None)  # package terminal pass is required as well
    counts = {name: {'run': 0, 'pass': 0} for name in expected}
    for line in output.splitlines():
        try:
            event = json.loads(line)
        except ValueError:
            raise Failed('invalid Go JSON event stream') from None
        if not isinstance(event, dict):
            raise Failed('invalid Go JSON event stream')
        action, name = event.get('Action'), event.get('Test')
        if not isinstance(action, str) or (name is not None and not isinstance(name, str)):
            raise Failed('invalid Go JSON event stream')
        if (action in {'skip', 'fail', 'build-fail'} or
                re.search(r'\(cached\)|no tests to run|\[no test files\]', str(event.get('Output', '')))):
            raise Failed('Go emitted failure, skip, cached or no-test evidence')
        if counts[None]['pass']:
            raise Failed('unexpected event after Go package terminal pass')
        if action in {'run', 'pass'}:
            if event.get('Package') != package or name not in counts or (name is None and action == 'run'):
                raise Failed('unexpected Go test or package')
            if name is not None and action == 'pass' and counts[name]['run'] != 1:
                raise Failed('Go pass without exactly one start')
            counts[name][action] += 1
    if counts[None]['pass'] != 1 or any(counts[name] != {'run': 1, 'pass': 1} for name in names):
        raise Failed('incomplete or duplicate Go test terminal evidence')


def verify_output(gate, text):
    evidence = {'required_markers': list(MARKERS.get(gate, ())), 'named_passes': list(TESTS.get(gate, ()))}
    for marker in evidence['required_markers']:
        exact(marker, text)
    if gate in PACKAGES:
        terminal_events(text, TESTS[gate], 'github.com/zerolink-m/zerohome-go/' + PACKAGES[gate][2:])
    elif gate in TESTS:
        if re.search(r'^\s*--- (?:SKIP|FAIL):', text, re.MULTILINE):
            raise Failed('Go fixture skipped or failed')
        require(r'^--- PASS: ' + TESTS[gate][0] + r' \([0-9.]+s\)$', text)
        exact('PASS', text)
    if gate == 'turn-allocation':
        port = require(r'^PASS: TURN relay allocated at 127\.0\.0\.1:(4916[0-9])$', text)[1]
        evidence['turn_allocation'] = {'loopback_port': int(port), 'binding': 'required by reviewed probe before allocation'}
        for case in ('wrong HMAC', 'expired'):
            code = require(r'^PASS: ' + case + r' credentials denied by coturn \(Allocate (401|441)\)$', text)[1]
            evidence['turn_allocation'][case] = int(code)
    if gate in ('browser-vp8', 'browser-opus', 'browser-turn'):
        if gate == 'browser-vp8':
            pattern = r'Chromium presented (\d+) synthetic VP8 frames \(16x16, ([\d.]+)s media advance\) via Go WebSocket/WebRTC; no React'
        elif gate == 'browser-opus':
            pattern = (r'Chromium decoded synthetic Opus \((\d+) non-concealed samples, ([\d.]+)s, RMS ([\d.]+)\) and '
                       r'presented (\d+) synthetic VP8 frames \(16x16, ([\d.]+)s media advance\) via Go WebSocket/WebRTC; muted output, no React')
        else:
            require(r'^[ \t]*(?:[\w.-]+\.go:\d+: )?PASS: Pion and Chromium selected the same relay/relay UDP pair '
                    r'\(Chromium local 4916[0-9], Pion local 4916[0-9]\)$', text)
            pattern = r'Chromium decoded (\d+) and presented (\d+) synthetic VP8 frames \(16x16, ([\d.]+)s media advance\)'
        metrics = require(r'^[ \t]*(?:[\w.-]+\.go:\d+: )?PASS: ' + pattern + '$', text).groups()
        if int(metrics[-2]) < 5 or float(metrics[-1]) < .25:
            raise Failed('insufficient decoded/presented video evidence')
        if gate == 'browser-opus' and (int(metrics[0]) < 9600 or float(metrics[1]) < .2 or float(metrics[2]) < .01):
            raise Failed('insufficient decoded audio evidence')
        if gate == 'browser-turn' and int(metrics[0]) < 5:
            raise Failed('insufficient decoded relay video evidence')
        evidence['video'] = {'presented_frames': int(metrics[-2]), 'media_advance_seconds': float(metrics[-1])}
        if gate == 'browser-opus':
            evidence['audio'] = dict(non_concealed_samples=int(metrics[0]), seconds=float(metrics[1]), rms=float(metrics[2]))
        elif gate == 'browser-turn':
            evidence['video']['decoded_frames'] = int(metrics[0])
    return evidence


def source_inventory():
    paths = [REPO / 'go.mod', REPO / 'go.sum', Path(__file__)]
    paths.extend(HERE / name for name in (
        'acceptance.sh', 'run.sh', 'probe.py', 'restore-smoke.sh', 'socket-smoke.sh',
        'binary-rollback-smoke.py', 'local-media-regression.py',
        'media-launcher.sh', 'media-egress.sh', 'turn-smoke.sh', 'turn-smoke/main.go',
        'browser/run.sh', 'browser/build.mjs', 'browser/session.mjs', 'browser/media.sh',
        'browser/media.mjs', 'browser/audio-decode.sh', 'browser/audio-decode.mjs',
        'browser/turn-media.sh', 'browser/turn-media.mjs'))
    def walk_error(error):
        raise error

    for base in (REPO / 'cmd', REPO / 'internal', HERE / 'turn-smoke'):
        if not stat.S_ISDIR(base.lstat().st_mode):
            raise Blocked('source root is not a regular directory')
        for directory, dirs, names in os.walk(base, onerror=walk_error):
            dirs[:] = [d for d in dirs if not d.startswith('.') and d not in ('vendor', 'node_modules', 'testdata')]
            for d in dirs:
                if (Path(directory) / d).is_symlink():
                    raise Blocked('symlinked source directory')
            for name in names:
                path = Path(directory) / name
                if not name.startswith(('.', '_')) and path.suffix in ('.go', '.s', '.c', '.h', '.syso'):
                    paths.append(path)
    paths.extend(REPO / path for path in (
        'internal/httpapi/frontend_versions.json', 'internal/httpapi/schema/health.json',
        'internal/httpapi/schema/version.json', 'internal/httpapi/schema/sessions.json',
        'internal/media/webrtcsignal/testdata/messages.json', 'internal/motion/onnx_worker.py',
        'internal/store/testdata/private_mutations.sql'))
    result = {}
    for path in sorted(set(paths)):
        if not stat.S_ISREG(path.lstat().st_mode):
            raise Blocked('source input is not a regular file')
        result[str(path.relative_to(REPO))] = digest(path)
    return result


def arguments():
    parser = argparse.ArgumentParser(description='Run only reviewed isolated staging gates')
    modes = parser.add_subparsers(dest='mode', required=True)
    for mode in ('isolated', 'socket-only'):
        profile = modes.add_parser(mode)
        profile.add_argument('--offline-reviewed', action='store_true', required=True)
        profile.add_argument('--cache-home', required=True)
        profile.add_argument('--mysqld', required=True)
        profile.add_argument('--tool-path', default=DEFAULT_PATH)
        if mode == 'isolated':
            profile.add_argument('--run-as', required=True, type=int, metavar='UID')
            profile.add_argument('--namespace-cache-home', required=True)
            profile.add_argument('--backend', choices=('nft', 'iptables'), default='nft')
            for name in ('playwright', 'chromium', 'mediamtx', 'coturn-id', 'react-commit'):
                profile.add_argument('--' + name, required=True)
        else:
            for name in ('disposable-dump', 'provenance', 'producer-log'):
                profile.add_argument('--' + name, required=True)
    return parser.parse_args()


class Run:
    def __init__(self, args):
        self.args = args
        self.isolated = args.mode == 'isolated'
        self.root = Path(tempfile.mkdtemp(prefix='zh-accept.', dir='/tmp'))
        self.rows = {name: {'scope': scope, 'status': 'NOT RUN', 'tags': TAGS.get(name),
                            'expected_tests': TESTS.get(name, ()), 'assertions': 'not run',
                            'cleanup': 'not run', 'commands': {}}
                     for name, scope in (GATES.items() if self.isolated else
                         [('socket-smoke', 'Reviewed schema export, private socket DB and Go auth/ICE config only')])}
        self.pre = {'status': 'NOT RUN', 'commands': {}}
        self.inputs = {}
        self.manifest = {'run_id': self.root.name, 'started_utc': utc(), 'profile': args.mode,
                         'offline_host_attested_by_operator': args.offline_reviewed,
                         'preflight': self.pre, 'inputs': self.inputs, 'ordered_gates': list(self.rows),
                         'gates': self.rows, 'full': 'BLOCKED', 'full_reason': FULL, 'selected': 'NOT RUN'}
        self.save()
        print(f'Private acceptance evidence: {self.root}', flush=True)
        self.identity = None
        self.user_work = None
        self.userdir = None
        self.supervisor = None

    def save(self):
        json_file(self.root / 'manifest.json', self.manifest)

    def local(self, row, name, argv, *, env=None, cwd=REPO, limit=30, grace=10, user=False):
        record = row['commands'][name] = {'program': Path(argv[0]).name}
        return self.supervisor.command(argv, self.env if env is None else env, cwd, record, limit=limit,
                                       grace=grace, identity=self.identity if user else None)

    def docker(self, row, name, *argv, user=False):
        env = self.user_env if user else self.env
        return self.local(row, name, [self.tools['docker'], '--config', env['DOCKER_CONFIG'],
                                     '--host', DOCKER, *argv], env=env, user=user)

    def image_state(self, row, label):
        state = {}
        for image in (*IMAGES, self.args.coturn_id):
            value = self.docker(row, label + ' ' + image, 'image', 'inspect', '--format', '{{.Id}}', image).strip()
            if not re.fullmatch(IMAGE_ID, value) or (image == self.args.coturn_id and image != value):
                raise Blocked('missing or invalid immutable local image')
            state[image] = value
        revision = self.docker(row, label + ' migration revision', 'image', 'inspect', '--format',
                               '{{index .Config.Labels "org.opencontainers.image.revision"}}', state[IMAGES[2]]).strip()
        if revision != REVISION:
            raise Blocked('local migration image has unexpected revision')
        return state

    def inventory(self, row, label, user):
        state = {}
        for name, command, fmt in (('container', ('container', 'ls', '-a', '--no-trunc'), '{{.ID}}'),
                                   ('network', ('network', 'ls', '--no-trunc'), '{{.ID}}'),
                                   ('volume', ('volume', 'ls'), '{{.Name}}')):
            values = self.docker(row, label + ' ' + name, *command, '--format', fmt, user=user).splitlines()
            if any(not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_.-]*', item) for item in values):
                raise Failed('invalid local Docker inventory')
            state[name] = set(values)
        return state

    def scratch(self, path, identity=None):
        path.mkdir(mode=0o700)
        if identity:
            os.chown(path, identity.pw_uid, identity.pw_gid)
        for name in ('docker', 'cache'):
            child = path / name
            child.mkdir(mode=0o700)
            if identity:
                os.chown(child, identity.pw_uid, identity.pw_gid)

    def preflight(self):
        a, row = self.args, self.pre
        if os.uname().sysname != 'Linux':
            raise Blocked('Linux is required')
        self.inputs['platform'] = {'kernel': os.uname().release, 'machine': os.uname().machine}
        self.supervisor = Supervisor()
        for item in a.tool_path.split(':'):
            file_arg(item, directory=True)
        home = file_arg(a.cache_home, directory=True)
        mysqld = self.mysqld = file_arg(a.mysqld, executable=True)
        if self.isolated:
            if os.geteuid() != 0 or not 0 < a.run_as < (1 << 32) - 1:
                raise Blocked('isolated requires separately authorized root namespace setup and a nonroot --run-as UID')
            try:
                self.identity = pwd.getpwuid(a.run_as)
            except KeyError:
                raise Blocked('unknown unprivileged --run-as UID') from None
            namespace_home = file_arg(a.namespace_cache_home, directory=True)
            self.pw = file_arg(a.playwright, directory=True)
            file_arg(str(self.pw / 'package.json'))
            self.chrome = file_arg(a.chromium, executable=True)
            self.mtx = file_arg(a.mediamtx, executable=True)
            if not re.fullmatch(IMAGE_ID, a.coturn_id) or not re.fullmatch(r'[a-f0-9]{40}', a.react_commit):
                raise Blocked('explicit immutable coturn ID and React commit required')
            if not (REACT / 'node_modules/vite/bin/vite.js').is_file():
                raise Blocked('reviewed React checkout and installed dependencies are required')
            if not Path('/var/run/docker.sock').is_socket():
                raise Blocked('local Docker socket is unavailable')
        else:
            if os.geteuid() == 0:
                raise Blocked('socket-only requires a nonroot user')
            for attr in ('disposable_dump', 'provenance', 'producer_log'):
                given = Path(getattr(a, attr))
                value = file_arg(str(given))
                if given.is_symlink() or value.stat().st_size == 0:
                    raise Blocked('socket inputs must be nonempty regular files, not symlinks')
                setattr(self, attr, value)
            if self.provenance.stat().st_size > 4096:
                raise Blocked('invalid socket provenance size')
            lines = self.provenance.read_text(encoding='ascii').splitlines()
            sha = digest(self.disposable_dump)
            if (len(lines) != 7 or lines[:2] != ['format=zerohome-socket-smoke-v1', 'source=disposable-clean-alembic-upgrade'] or
                    not re.fullmatch('image_id=' + IMAGE_ID, lines[2]) or
                    lines[3:] != [f'image_revision={REVISION}', 'mysql_version=8.4.8', f'alembic_head={SCHEMA}', f'sha256={sha}']):
                raise Blocked('socket export provenance or checksum mismatch')
            self.inputs['socket_export'] = {'sha256': sha, 'sidecar_sha256': digest(self.provenance),
                                            'producer_log_sha256': digest(self.producer_log),
                                            'producer_image_id': lines[2].split('=', 1)[1]}
        homes = [(home, a.run_as if self.isolated else os.geteuid())]
        if self.isolated:
            homes.append((namespace_home, 0))
        for directory, uid in homes:
            if directory.stat().st_uid != uid or not (directory / 'go/pkg/mod').is_dir():
                raise Blocked('each trusted cache home must be owned by its running UID and have go/pkg/mod')
        needed = set('bash go git timeout mysql python3 cp rm mv cat mktemp mkdir chmod dirname stat sha256sum sleep env'.split())
        if self.isolated:
            needed.update('docker cmp tee node tar grep ip ss sysctl unshare nsenter setpriv openssl realpath readlink bwrap ffmpeg ffprobe install chgrp id'.split())
            needed.update(('nft',) if a.backend == 'nft' else ('iptables', 'ip6tables', 'iptables-restore', 'ip6tables-restore'))
        else:
            needed.add('mysqld')
        self.tools = {}
        for tool in sorted(needed):
            path = shutil.which(tool, path=a.tool_path)
            if path is None:
                raise Blocked(f'missing local tool: {tool}')
            self.tools[tool] = path
        if not self.isolated and Path(self.tools['mysqld']).resolve() != mysqld:
            raise Blocked('socket wrapper resolves a different mysqld; make the reviewed binary first on --tool-path')
        self.inputs.update(migration_revision=REVISION, expected_alembic_head=SCHEMA,
                           executables={name: {'path': path, 'sha256': digest(path)} for name, path in self.tools.items()},
                           mysqld={'path': str(mysqld), 'sha256': digest(mysqld)})
        self.user_work = Path(tempfile.mkdtemp(prefix='zh-user.', dir='/tmp')) if self.isolated else self.root
        if self.isolated:
            os.chown(self.user_work, self.identity.pw_uid, self.identity.pw_gid)
            self.inputs['user_scratch'] = str(self.user_work)
        userdir, privileged = self.user_work / 'work', self.root / 'namespace'
        self.userdir = userdir
        self.scratch(userdir, self.identity)
        if self.isolated:
            self.scratch(privileged)
        base = dict(PATH=a.tool_path, LC_ALL='C', GOENV='off', GOWORK='off', GOTOOLCHAIN='local',
                    GOPROXY='off', GOSUMDB='off', GOVCS='*:off', CGO_ENABLED='0', GOFLAGS='', GOEXPERIMENT='',
                    GIT_CONFIG_NOSYSTEM='1', GIT_CONFIG_GLOBAL='/dev/null', GIT_CONFIG_COUNT='2',
                    GIT_CONFIG_KEY_0='safe.directory', GIT_CONFIG_VALUE_0=str(REPO),
                    GIT_CONFIG_KEY_1='safe.directory', GIT_CONFIG_VALUE_1=str(REACT))

        def env(cache_home, work):
            return dict(base, HOME=str(cache_home), TMPDIR=str(work), GOCACHE=str(work / 'cache'),
                        DOCKER_CONFIG=str(work / 'docker'), DOCKER_HOST=DOCKER) if self.isolated else dict(
                            base, HOME=str(cache_home), TMPDIR=str(work), GOCACHE=str(work / 'cache'))

        self.user_env = env(home, userdir)
        self.env = env(namespace_home, privileged) if self.isolated else self.user_env
        self.userdir, self.privdir = userdir, privileged
        self.sources = source_inventory()
        json_file(self.root / 'sources.json', self.sources)
        self.inputs['source_inventory_sha256'] = digest(self.root / 'sources.json')
        commit = self.local(row, 'git HEAD', [self.tools['git'], 'rev-parse', 'HEAD']).strip()
        if not re.fullmatch(r'[0-9a-f]{40,64}', commit):
            raise Blocked('cannot identify Go checkout commit')
        self.inputs['go_source_commit'] = commit
        for label, child_env, user in [('ordinary', self.user_env, True), *(
                [('namespace', self.env, False)] if self.isolated else [])]:
            version = self.local(row, 'Go ' + label, [self.tools['go'], 'env', 'GOVERSION'], env=child_env, user=user).strip()
            if version != 'go1.26.8':
                raise Blocked('Go 1.26.8 is required')
            self.inputs['go_version'] = version
        server = self.local(row, 'MySQL version', [mysqld, '--no-defaults', '--version'], env=self.user_env, user=True)
        version = re.search(r'\bVer (8\.4\.(\d+))\b', server)
        if not version or int(version[2]) < 8 or 'MariaDB' in server:
            raise Blocked('Oracle MySQL 8.4.8 or a newer 8.4 patch is required')
        self.inputs['mysqld_version'] = version[1]
        if not self.isolated:
            return
        self.inputs.update(firewall_backend=a.backend, ordinary_uid=a.run_as,
                           chromium={'path': str(self.chrome), 'sha256': digest(self.chrome)},
                           mediamtx={'path': str(self.mtx), 'sha256': digest(self.mtx)})
        try:
            package = json.loads((self.pw / 'package.json').read_text())
            version = re.fullmatch(r'(\d+)\.(\d+)\.\d+', package['version'])
        except (ValueError, KeyError, TypeError):
            version = None
        if not version or package.get('name') != 'playwright-core' or tuple(map(int, version.groups())) < (1, 48):
            raise Blocked('Playwright Core 1.48+ is required')
        self.inputs['playwright'] = {'path': str(self.pw), 'version': version[0],
                                     'package_json_sha256': digest(self.pw / 'package.json')}
        node = self.local(row, 'Node version', [self.tools['node'], '--version']).strip()
        if not re.fullmatch(r'v24\.\d+\.\d+', node):
            raise Blocked('Node 24 is required')
        self.inputs['node_version'] = node
        namespace = [self.tools['unshare'], '--net', '--']
        self.local(row, 'network namespace capability', [*namespace, self.tools['ip'], 'link', 'set', 'lo', 'up'])
        self.local(row, 'PID namespace capability', [self.tools['unshare'], '--pid', '--fork', '--kill-child',
                                                    '--mount-proc', '--', '/bin/true'])
        versions = {}
        for name, argv, pattern in (
                ('chromium', [self.chrome, '--version'], r'^(?:Chromium|Google Chrome) (\d+(?:\.\d+){2,3})\b'),
                ('mediamtx', [self.mtx, '--version'], r'^(v?\d+(?:\.\d+){2}(?:[-+][\w.-]+)?)$'),
                ('ffmpeg', [self.tools['ffmpeg'], '-version'], r'^ffmpeg version ([A-Za-z0-9._+~:-]+)\b')):
            text = self.local(row, name + ' version', [*namespace, *argv],
                              env=dict(self.env, HOME=str(self.privdir)), cwd=self.privdir)
            versions[name] = require(pattern, text)[1]
        self.inputs['fixture_versions'] = versions
        self.inputs['react'] = self.react_identity(row, 'preflight')
        self.inputs['react']['dependency_check'] = 'browser wrapper also checks versions against exported lock before build'
        engine = self.docker(row, 'Docker ordinary access', 'version', '--format', '{{.Server.Version}}', user=True).strip()
        if not re.fullmatch(r'(?:2[89]|[3-9]\d|\d{3,})\.[0-9.A-Za-z+-]+', engine):
            raise Blocked('local Docker Engine 28+ is required')
        self.inputs['docker_engine'] = engine
        if self.docker(row, 'Docker namespace access', 'version', '--format', '{{.Server.Version}}').strip() != engine:
            raise Blocked('namespace user did not resolve the same local Docker Engine')
        baseline = self.inventory(row, 'preflight Docker inventory', user=True)
        default_networks = self.docker(row, 'default Docker networks', 'network', 'ls', '--filter', 'type=builtin',
                                       '--no-trunc', '--format', '{{.ID}}', user=True).splitlines()
        if baseline['container'] or baseline['volume'] or baseline['network'] != set(default_networks):
            raise Blocked('use a fresh exclusive Docker daemon with only built-in networks and no containers or volumes')
        self.docker_baseline = baseline
        self.inputs['local_images_before'] = self.image_state(row, 'preflight')

    def react_identity(self, row, label):
        git = self.tools['git']
        head = self.local(row, label + ' React HEAD', [git, '-C', REACT, 'rev-parse', 'HEAD']).strip()
        if head != self.args.react_commit:
            raise Blocked('React HEAD differs from the reviewed commit')
        lock = self.local(row, label + ' React lock', [git, '-C', REACT, 'show', head + ':package-lock.json'])
        try:
            packages = json.loads(lock)['packages']
            installed = {}
            for path, spec in packages.items():
                if not path:
                    continue
                if not path.startswith('node_modules/') or '..' in Path(path).parts:
                    raise Blocked('unexpected React dependency path')
                manifest = REACT / path / 'package.json'
                if not manifest.is_file() and spec.get('optional'):
                    installed[path] = 'optional package absent'
                else:
                    installed[path] = digest(manifest)
        except (ValueError, KeyError, TypeError, AttributeError):
            raise Blocked('invalid reviewed React lock') from None
        return {'commit': head, 'lock_sha256': hashlib.sha256(lock.encode()).hexdigest(),
                'installed_package_manifests_sha256': hashlib.sha256(json.dumps(installed, sort_keys=True).encode()).hexdigest()}

    def check_react_identity(self, row, label):
        observed = self.react_identity(row, label)
        if any(self.inputs['react'][key] != value for key, value in observed.items()):
            raise Failed('React lock or installed manifests changed around the browser gate')

    def go_test(self, gate, row, env):
        names = [name for name in TESTS[gate] if '/' not in name]
        selector = '^(' + '|'.join(names) + ')$' if len(names) > 1 else '^' + names[0] + '$'
        tags = ['-tags', TAGS[gate]] if gate in TAGS else []
        return self.local(row, 'test', [self.tools['go'], 'test', '-mod=readonly', '-json', '-count=1',
                          '-timeout=240s', *tags, '-run', selector, PACKAGES[gate]], env=env,
                          user=True, limit=600, grace=20)

    def cluster(self, row, env):
        work = Path(tempfile.mkdtemp(prefix='db.', dir=self.userdir))
        uid = self.identity.pw_uid
        gid = self.identity.pw_gid
        os.chown(work, uid, gid)
        sock = work / 'mysql.sock'
        row['owned_socket_database'] = str(work)
        argv = [self.mysqld, '--no-defaults', '--persisted-globals-load=OFF', f'--datadir={work}/data',
                f'--socket={sock}', f'--tmpdir={work}', f'--pid-file={work}/mysql.pid',
                '--skip-networking', '--mysqlx=OFF', '--skip-log-bin', '--local-infile=OFF', '--secure-file-priv=NULL']
        self.local(row, 'initialize MySQL', [*argv, '--initialize-insecure'], env=env, user=True, limit=120)
        service = row['commands']['socket MySQL service'] = {'started_utc': utc(), 'exit_code': None, 'signal': None}
        if self.supervisor.signal:
            raise Failed('interrupted before MySQL launch')
        try:
            process = subprocess.Popen(argv, cwd=work, env=env, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                                       stderr=subprocess.DEVNULL, start_new_session=True, umask=0o077,
                                       user=uid, group=gid, extra_groups=os.getgrouplist(self.identity.pw_name, gid))
        except OSError:
            raise Blocked('could not start private socket MySQL') from None
        self.supervisor.service_pid = process.pid
        service['pid'] = process.pid
        live_before_stop = False
        try:
            deadline = time.monotonic() + 60
            retry = 0
            while True:
                if process.poll() is not None or time.monotonic() >= deadline or self.supervisor.signal:
                    raise Failed('private MySQL did not become ready')
                if sock.is_socket():
                    retry += 1
                    try:
                        result = self.local(row, f'MySQL readiness {retry}',
                            [self.tools['mysql'], '--no-defaults', '--no-login-paths', '--protocol=SOCKET',
                             f'--socket={sock}', '--user=root', '--connect-timeout=2', '--batch', '--skip-column-names',
                             '--execute=SELECT VERSION(), @@global.skip_networking, @@global.socket, @@global.datadir'],
                            env=env, limit=min(4, max(.1, deadline - time.monotonic())), grace=2, user=True).strip()
                    except Failed:
                        pass
                    else:
                        version, *settings = result.split('\t')
                        if version != self.inputs['mysqld_version'] or settings != ['1', str(sock), str(work / 'data') + '/']:
                            raise Failed('unexpected private MySQL version, networking, socket or datadir')
                        row['observed_mysql_version'] = version
                        break
                time.sleep(.25)
            return self.go_test('cluster', row, dict(env, ZEROHOME_CLUSTER_STAGING_TEST_MYSQL_DSN=f'root@unix({sock})/'))
        finally:
            if process.poll() is None:
                live_before_stop = True
                process.terminate()
            try:
                rc = process.wait(timeout=20)
            except subprocess.TimeoutExpired:
                process.kill()
                try:
                    rc = process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    rc = None
            self.supervisor.service_pid = None
            service.update(ended_utc=utc(), exit_code=rc if rc is not None and rc >= 0 else None,
                           signal=-rc if rc is not None and rc < 0 else None)
            row['mysql_cleanup'] = 'graceful exit' if live_before_stop and rc == 0 else 'uncertain'
            if row['mysql_cleanup'] != 'graceful exit':
                raise Failed('private MySQL shutdown not confirmed')
            shutil.rmtree(work)

    def workload(self, gate, row, env, user):
        a = self.args
        if gate == 'cluster':
            return self.cluster(row, env)
        if gate == 'motion-photo':
            # The legacy test uses plain `docker create`. Prevent implicit pull
            # even if a reviewed cached ID becomes unavailable mid-gate.
            shim_dir = self.userdir / 'motion-tools'
            shim_dir.mkdir(mode=0o700)
            shim = shim_dir / 'docker'
            shim.write_text('#!/bin/bash -p\nif [[ $1 == create ]]; then shift; set -- create --pull=never "$@"; fi\n'
                            f'exec {shlex.quote(self.tools["docker"])} "$@"\n')
            shim.chmod(0o700)
            for path in (shim, shim_dir):
                os.chown(path, self.identity.pw_uid, self.identity.pw_gid)
            return self.go_test(gate, row, dict(env, PATH=f'{shim_dir}:{env["PATH"]}', ZEROHOME_TEST_MOTION_PHOTO_MYSQL='1'))
        if gate == 'notification':
            return self.go_test(gate, row, dict(env, ZEROHOME_NOTIFY_TEST_MYSQLD=str(self.mysqld)))
        if gate == 'rtsp-media':
            binary = self.privdir / 'media.test'
            self.local(row, 'compile', [self.tools['go'], 'test', '-c', '-tags', TAGS[gate],
                       '-mod=readonly', '-o', binary, './internal/httpapi'], env=env, limit=600)
            row['test_binary_sha256'] = digest(binary)
            return self.local(row, 'gate', [self.tools['bash'], HERE / 'media-launcher.sh', 'run',
                       '--backend', a.backend, self.mtx, '--', binary, '-test.count=1', '-test.v',
                       '-test.run=^TestStagingMediaLauncherFixture$', '-test.timeout=90s'], env=env, limit=300, grace=30)
        if gate == 'socket-smoke':
            dump, sidecar = self.userdir / 'schema.sql', self.userdir / 'schema.provenance'
            shutil.copyfile(self.disposable_dump, dump)
            shutil.copyfile(self.provenance, sidecar)
            recorded = self.inputs['socket_export']
            if digest(dump) != recorded['sha256'] or digest(sidecar) != recorded['sidecar_sha256']:
                raise Failed('reviewed socket inputs changed before launch')
            env = dict(env, GOMODCACHE=str(Path(env['HOME']) / 'go/pkg/mod'))
            return self.local(row, 'gate', [self.tools['bash'], HERE / 'socket-smoke.sh',
                       '--disposable-dump', dump, '--provenance', sidecar], env=env, user=user, limit=900, grace=45)
        browser = [self.pw, self.chrome]  # remaining gates are isolated-only
        commands = {
            'cli-smoke': ('run.sh', ['smoke'], 6000, 1300),
            'restore': ('restore-smoke.sh', [], 32400, 5400),
            'turn-allocation': ('turn-smoke.sh', ['--image', a.coturn_id], 600, 60),
            'react-session': ('browser/run.sh', browser, 6000, 1000),
            'browser-vp8': ('browser/media.sh', browser, 240, 20),
            'browser-opus': ('browser/audio-decode.sh', browser, 240, 20),
            'browser-turn': ('browser/turn-media.sh', [a.coturn_id, *browser], 600, 60),
        }
        script, args, limit, grace = commands[gate]
        return self.local(row, 'gate', [self.tools['bash'], HERE / script, *args], env=env, user=user, limit=limit, grace=grace)

    def restore_reference(self, row, output, required):
        final = re.search(r'^Private evidence: (/tmp/zerohome-restore\.[A-Za-z0-9]{8})$', output, re.MULTILINE)
        directory = final or re.search(r'^Restore smoke evidence directory: (/tmp/zerohome-restore\.[A-Za-z0-9]{8})$', output, re.MULTILINE)
        if directory:
            row['retained_private_evidence'] = directory[1]
        if not required:
            return
        if not final:
            raise Failed('missing final private restore evidence reference')
        path = Path(directory[1])
        info = path.lstat()
        if not stat.S_ISDIR(info.st_mode) or info.st_mode & 0o077 or info.st_uid != self.identity.pw_uid:
            raise Failed('restore evidence directory not private or not owned by gate user')
        provenance, sha = path / 'provenance.txt', path / 'backup.sha256'
        for file in (provenance, sha, path / 'backup.sql', path / 'restored.sql'):
            info = file.lstat()
            if not stat.S_ISREG(info.st_mode) or not info.st_size or info.st_mode & 0o077 or info.st_uid != self.identity.pw_uid:
                raise Failed('missing or nonprivate restore evidence file')
        checksum = require(r'^([0-9a-f]{64})  backup\.sql$', sha.read_text())[1]
        if any(digest(path / dump) != checksum for dump in ('backup.sql', 'restored.sql')):
            raise Failed('retained restore dump digests do not match')
        text = provenance.read_text()
        ids = require(r'^Docker=[^\s]+ MySQL image=(' + IMAGE_ID + r') Go runtime image=(' + IMAGE_ID + r')\n'
                      r'Migration image=(' + IMAGE_ID + ') revision=' + REVISION + '$', text).groups()
        if ids != tuple(self.inputs['local_images_before'][tag] for tag in IMAGES):
            raise Failed('restore child-reported images differ from reviewed local IDs')
        for side in ('donor', 'restore'):
            exact(f'{side}: MySQL 8.4.8, Alembic {SCHEMA}', text)
        binary = require(r'^([0-9a-f]{64})  /tmp/zerohome-restore\.[A-Za-z0-9]{8}/zerohome$', text)[1]
        row['restore_provenance'] = {'backup_sha256': checksum, 'binary_sha256': binary, 'child_image_ids': ids,
                                     'observed_mysql_version': '8.4.8', 'observed_alembic_head': SCHEMA}

    def gate(self, gate, row):
        user = gate not in PRIVILEGED
        env = self.user_env if user else self.env
        before = None
        text = ''
        row['started_utc'] = utc()
        row['status'] = 'FAIL'  # Incomplete evidence must not look like a pass.
        self.save()
        try:
            if source_inventory() != self.sources:
                raise Failed('Go/script input identity changed before gate')
            if gate == 'react-session':
                self.check_react_identity(row, 'before')
            if gate in DOCKER_GATES:
                if self.image_state(row, 'before') != self.inputs['local_images_before']:
                    raise Blocked('local image IDs changed before gate')
                before = self.inventory(row, 'before Docker inventory', user)
                if before != self.docker_baseline:
                    raise Blocked('local Docker inventory no longer matches exclusive preflight baseline')
            row['assertions'] = 'not confirmed'
            row['cleanup'] = 'uncertain'
            try:
                text = self.workload(gate, row, env, user)
            except Failed as failure:
                text = failure.output
                raise
            else:
                row['positive_evidence'] = verify_output(gate, text)
                if gate in ('cli-smoke', 'react-session', 'socket-smoke'):
                    row['wrapper_asserted_alembic_head'] = SCHEMA
                    row['mysql_version_identity'] = self.inputs['mysqld_version'] if gate == 'socket-smoke' else '8.4.8 (wrapper assertion)'
                if gate == 'restore':
                    self.restore_reference(row, text, required=True)
                if gate == 'react-session':
                    exact(f'Built clean React commit {self.args.react_commit} with a same-origin HTTP-only API pool.', text)
                    self.check_react_identity(row, 'after')
                if gate == 'notification':
                    row['observed_mysql_version'] = require(r'disposable MySQL (8\.4\.\d+) \(Unix socket only\)', text)[1]
                if source_inventory() != self.sources:
                    raise Failed('Go/script input identity changed during gate')
                row['assertions'] = 'confirmed'
            finally:
                if gate == 'restore':
                    self.restore_reference(row, text, required=False)
                if before is not None and not self.supervisor.signal:
                    try:
                        after = self.inventory(row, 'after Docker inventory', user)
                        row['docker_inventory_delta'] = {kind: {'added': sorted(after[kind] - before[kind]),
                                                                 'removed': sorted(before[kind] - after[kind])}
                                                         for kind in before}
                        if before != after:
                            raise Failed('Docker inventory changed; inspect exact IDs in the private manifest')
                        if self.image_state(row, 'after') != self.inputs['local_images_before']:
                            raise Failed('local image IDs changed across gate')
                    except Blocked:
                        raise Failed('could not verify post-gate Docker inventory or image IDs') from None
                for prefix in ('zerohome-staging', 'zerohome-browser', 'zerohome-socket', 'zerohome-turn-smoke', 'zerohome-turn-media', 'staging-media'):
                    ref = re.search(r'(?<=[: /])(' + prefix + r'\.[A-Za-z0-9]{8})(?=[ ).\n]|$)', text)
                    if ref:
                        row['child_run_reference'] = ref[1]
                        break
            if self.supervisor.signal:
                raise Failed('run interrupted')
            row['cleanup'] = 'child exit contract and process supervision' + ('; Docker inventory unchanged' if before else '')
            row['status'] = 'PASS'
        except (Blocked, Failed, OSError, UnicodeError) as error:
            row['status'] = 'BLOCKED' if isinstance(error, Blocked) else 'FAIL'
            row['reason'] = str(error) if isinstance(error, (Blocked, Failed)) else 'local input, process or evidence I/O failed'
        finally:
            row['ended_utc'] = utc()
            json_file(self.root / f'{gate}.log', row)
            self.save()
        print(f'{gate}: {row["status"]}', flush=True)

    def execute(self):
        try:
            self.preflight()
        except (Blocked, Failed, OSError, UnicodeError, ValueError) as error:
            # Required capabilities unavailable are BLOCKED; interrupted preflight
            # is a failure, never an implicitly selected alternate profile.
            self.pre['status'] = 'FAIL' if self.supervisor and self.supervisor.signal else 'BLOCKED'
            self.pre['reason'] = str(error) if isinstance(error, (Blocked, Failed)) else 'local preflight input or I/O failed'
            print('Preflight: ' + self.pre['status'] + ' — ' + self.pre['reason'], flush=True)
        else:
            self.pre['status'] = 'PASS'
        finally:
            self.save()
        active = self.pre['status'] == 'PASS'
        for gate, row in self.rows.items():
            if active:
                self.gate(gate, row)
                active = row['status'] == 'PASS'
            else:
                json_file(self.root / f'{gate}.log', row)
                print(f'{gate}: NOT RUN', flush=True)
        return 'PASS' if active else (self.pre['status'] if self.pre['status'] != 'PASS' else
                                     next(row['status'] for row in self.rows.values() if row['status'] != 'PASS'))

    def finish(self, status):
        if self.supervisor and self.supervisor.signal:
            status = 'FAIL'
            self.manifest['interrupted_by'] = self.supervisor.signal
        if self.user_work:
            try:
                uncertain = any(row['cleanup'] == 'uncertain' for row in self.rows.values())
                if uncertain:
                    self.manifest['scratch_cleanup'] = 'retained after unconfirmed gate cleanup; do not reuse'
                else:
                    if self.isolated:
                        shutil.rmtree(self.user_work)
                    elif self.userdir and self.userdir.exists():
                        shutil.rmtree(self.userdir)
                    self.manifest['scratch_cleanup'] = 'ordinary scratch removed'
                    if (self.root / 'namespace').exists():
                        shutil.rmtree(self.root / 'namespace')
            except OSError:
                status = 'FAIL'
                self.manifest['scratch_cleanup'] = 'uncertain; do not reuse'
        self.manifest.update(selected=status, ended_utc=utc())
        self.save()
        print(f'{self.args.mode}={status}; {FULL}', flush=True)
        if self.supervisor and self.supervisor.signal:
            return 128 + self.supervisor.signal
        return 0 if status == 'PASS' else 1


def main():
    os.umask(0o077)
    try:
        run = Run(arguments())
        try:
            result = run.execute()
        except OSError:
            result = 'FAIL'
            print('Local process or evidence I/O failed.', flush=True)
        return run.finish(result)
    except OSError:
        print('FAIL: could not create or finalize private acceptance evidence; ' + FULL, flush=True)
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
