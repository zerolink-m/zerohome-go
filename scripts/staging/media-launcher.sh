#!/usr/bin/env bash
set -euo pipefail
export PATH=/usr/sbin:/usr/bin:/sbin:/bin LC_ALL=C
umask 077

fixture=10.77.0.2 worker=10.77.0.1 port=8554
url="rtsp://$fixture:$port/synthetic"
uid=10001
fail() { printf 'media-launcher: %s\n' "$*" >&2; exit 1; }
usage() {
    printf '%s\n' \
        "Usage: ${0##*/} [plan | run [--backend nft|iptables] /ABS/MEDIAMTX [-- /ABS/WORKLOAD [ARG...]]]" \
        "       ${0##*/} cli-media --backend nft|iptables [--synthetic-aac] /ABS/MEDIAMTX /ABS/zerohome-media-fixture" \
        '  plan       Print the offline plan (default); create no resources.' \
        '  run        Require a packet from the isolated synthetic stream, then optionally run a local workload.' \
        '  cli-media  Run the trusted fixture worker with an inherited anonymous write-only pipe on fd 3.'
}
cli_media=0
case ${1:-plan} in
    plan)
        (( $# <= 1 )) || fail 'plan takes no arguments'
        printf '%s\n' "Disposable fixture: $url (RTSP interleaved TCP only)" \
            'Requires a trusted non-production Linux host, root namespace setup, local MediaMTX,' \
            'FFmpeg with libx264, FFprobe, iproute2, netfilter, util-linux, bubblewrap, Python 3 and libseccomp.' \
            'Verify private firewall, veth topology, single TCP listener and synthetic H.264 packet.' \
            'Workload: optional, UID/GID 10001, zero capabilities, no host runtime sockets.' \
            'No Docker, host-side network link, pulls, external traffic or app wiring.'
        exit 0 ;;
    -h|--help) (( $# == 1 )) || fail 'help takes no arguments'; usage; exit 0 ;;
    run) shift ;;
    cli-media) cli_media=1; shift ;;
    *) usage >&2; exit 2 ;;
esac
backend_args=()
if [[ ${1:-} == --backend ]]; then
    [[ ${2:-} == nft || ${2:-} == iptables ]] || fail 'choose nft or iptables'
    backend_args=(--backend "$2")
    shift 2
fi
synthetic_aac=0
if [[ ${1:-} == --synthetic-aac ]]; then
    (( cli_media )) || fail '--synthetic-aac is only for the supervised cli-media browser fixture'
    synthetic_aac=1
    shift
fi
local_executable() { [[ $1 == /* && -f $1 && -x $1 ]]; }
local_executable "${1:-}" || fail 'provide an absolute path to a trusted local MediaMTX binary'
mediamtx=$1
shift
workload=
if (( cli_media )); then
    [[ ${#backend_args[@]} == 2 && $# == 1 && ${1##*/} == zerohome-media-fixture ]] && local_executable "$1" &&
        [[ ! -L $1 ]] || fail 'cli-media requires an explicit backend and trusted /ABS/zerohome-media-fixture (no arguments)'
    workload=$1
    shift
elif (( $# )); then
    [[ $1 == -- ]] && local_executable "${2:-}" || fail 'expected -- /ABS/WORKLOAD [ARG...]'
    workload=$2
    shift 2
fi
# Retain only the one reserved FD in cli-media. Even its validator reads the
# launcher's procfs metadata, not the descriptor itself or a supplied path.
for path in /proc/$$/fd/*; do
    fd=${path##*/}
    if (( fd > 2 && (!cli_media || fd != 3) )); then exec {fd}>&-; fi
done
if (( cli_media )); then
    bridge=$(python3 -I - "$$" 3>&- <<'PY'
import os
import stat
import sys

proc = '/proc/' + sys.argv[1]
try:
    out = proc + '/fd/3'
    info = os.stat(out)
    with open(proc + '/fdinfo/3', encoding='ascii') as file:
        flags = next(int(line.split()[1], 8) for line in file if line.startswith('flags:'))
    if (not stat.S_ISFIFO(info.st_mode) or os.readlink(out) != f'pipe:[{info.st_ino}]'
            or flags & os.O_ACCMODE != os.O_WRONLY or flags & os.O_PATH):
        raise ValueError
    for fd in (0, 1, 2):
        try:
            std = os.stat(proc + f'/fd/{fd}')
        except FileNotFoundError:
            continue
        if (info.st_dev, info.st_ino) == (std.st_dev, std.st_ino):
            raise ValueError
except (OSError, ValueError, StopIteration):
    sys.exit(1)
print(info.st_dev, info.st_ino)
PY
    ) || fail 'cli-media fd 3 must be an anonymous write-only pipe separate from stdio'
fi
(( EUID == 0 )) || fail 'namespace setup requires root on a trusted non-production host'
for tool in bash unshare nsenter setpriv bwrap ip ss sysctl python3 ffmpeg ffprobe timeout env install mktemp chgrp chmod rm sleep; do
    command -v "$tool" >/dev/null || fail "required local tool unavailable: $tool"
done
here=.
if [[ ${BASH_SOURCE[0]} == */* ]]; then here=${BASH_SOURCE[0]%/*}; fi
here=$(exec 3>&-; cd -- "$here" && pwd -P)
[[ -f $here/media-egress.sh ]] || fail 'missing sibling media-egress.sh'
[[ -r /proc/$$/task/$$/children ]] || fail 'Linux procfs child tracking unavailable'
cd /
work=$(mktemp -d /tmp/staging-media.XXXXXXXX 3>&-)
egress_pid= fixture_pid= server_pid= publisher_pid= probe_pid= peer_probe_pid= task_pid= worker_fd= fixture_fd= passed=0
bridge_processes=
is_child() { [[ $(</proc/$$/task/$$/children) =~ (^|[[:space:]])$1([[:space:]]|$) ]]; }
alive() { is_child "$1" && kill -0 "$1" 2>/dev/null; }
audited_process_alive() {
    local identity=$1 proc_stat
    local -a fields
    { IFS= read -r proc_stat < "/proc/${identity%%:*}/stat"; } 2>/dev/null || return 1
    read -r -a fields <<< "${proc_stat##*) }"
    [[ ${fields[0]:-Z} != Z && ${fields[19]:-} == "${identity#*:}" ]]
}
stop_children() {
    local pid identity pending deadline=$((SECONDS + 5))
    # bwrap uses a private PID namespace and parent-death handling. Killing its
    # monitor tears down the sandbox even if the command forked or ignores TERM.
    for pid; do
        [[ -n $pid ]] || continue
        # Check that proc still lists this PID as our child before signalling.
        if is_child "$pid"; then kill -KILL "$pid" || :; fi
    done
    while :; do
        pending=0
        for pid; do
            if [[ -n $pid ]] && is_child "$pid"; then pending=1; fi
        done
        for identity in $bridge_processes; do
            if audited_process_alive "$identity"; then pending=1; fi
        done
        (( pending )) || break
        (( SECONDS < deadline )) || return 1
        sleep .05
    done
    for pid; do
        [[ -z $pid ]] || wait "$pid" || :
    done
}
cleanup() {
    local rc=$?
    trap - EXIT
    trap '' INT TERM HUP
    exec 3>&-
    stop_children "$task_pid" "$probe_pid" "$peer_probe_pid" "$publisher_pid" "$server_pid" "$fixture_pid" "$egress_pid" 2>/dev/null ||
        fail 'owned processes did not exit within cleanup deadline; left scratch for inspection'
    if [[ -n $worker_fd ]]; then exec {worker_fd}<&-; fi
    if [[ -n $fixture_fd ]]; then exec {fixture_fd}<&-; fi
    timeout -k 1s 3s rm -rf -- "$work" || rc=1
    if (( cli_media )); then
        # Reserve status 3 for the audited consumer-close path after cleanup.
        if (( rc == 0 && passed )); then exit 3; fi
        if (( rc == 0 || rc == 3 )); then exit 1; fi
    elif (( rc == 0 && passed )); then
        printf '%s\n' 'PASS: isolated synthetic RTSP/H.264 only; no staging application coverage implied.'
    fi
    exit "$rc"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
trap 'exit 129' HUP

# Called with fd 3 closed; Bash's saved copy for the function redirection is
# close-on-exec. No setup helper, namespace holder or probe receives the pipe.
prepare_fixture() {
# IP netfilter does not cover every socket family (e.g. AF_VSOCK), and
# io_uring socket operations can bypass syscall filters. Only IPv4 sockets
# may be created; the egress helper further restricts their IP traffic.
python3 -I - > "$work/seccomp.bpf" <<'PY'
import ctypes as c
import errno
import platform
import socket

if platform.machine() not in ('x86_64', 'aarch64') or c.sizeof(c.c_void_p) != 8:
    raise SystemExit('media-launcher: seccomp requires native x86-64 or AArch64')

class Arg(c.Structure):
    _fields_ = [('arg', c.c_uint), ('op', c.c_int), ('a', c.c_uint64), ('b', c.c_uint64)]

sc = c.CDLL('libseccomp.so.2')
sc.seccomp_init.argtypes = [c.c_uint32]
sc.seccomp_init.restype = c.c_void_p
sc.seccomp_syscall_resolve_name.argtypes = [c.c_char_p]
sc.seccomp_rule_add_array.argtypes = [c.c_void_p, c.c_uint32, c.c_int, c.c_uint, c.POINTER(Arg)]
sc.seccomp_export_bpf.argtypes = [c.c_void_p, c.c_int]
ctx = sc.seccomp_init(0x7fff0000)  # SCMP_ACT_ALLOW; foreign audit architectures are rejected.
if not ctx:
    raise SystemExit('media-launcher: cannot initialize seccomp')

def deny(name, cmp=None):
    nr = sc.seccomp_syscall_resolve_name(name)
    if nr == -1 or sc.seccomp_rule_add_array(ctx, 0x50000 | errno.EAFNOSUPPORT, nr,
                                            int(cmp is not None), None if cmp is None else c.byref(cmp)):
        raise SystemExit('media-launcher: cannot filter syscall ' + name.decode())

deny(b'socket', Arg(0, 1, socket.AF_INET, 0))  # SCMP_CMP_NE
for name in (b'io_uring_setup', b'io_uring_enter', b'io_uring_register'):
    deny(name)
if sc.seccomp_export_bpf(ctx, 1):
    raise SystemExit('media-launcher: cannot export seccomp filter')
PY

# A workload may be a binary or a script with an interpreter already in
# /bin inside the sandbox. Never bind its source directory into the sandbox.
install -m 0555 -- "$mediamtx" "$work/mediamtx"
if [[ -n $workload ]]; then install -m 0555 -- "$workload" "$work/workload"; fi
# Use only our config and an empty environment; never read an installed config.
printf '%s\n' "logLevel: warn
logDestinations: [stdout]
api: no
metrics: no
pprof: no
playback: no
rtmp: no
hls: no
webrtc: no
srt: no
rtsp: yes
rtspEncryption: 'no'
rtspTransports: [tcp]
rtspAddress: $fixture:$port
authMethod: internal
authInternalUsers:
- user: any
  ips: [$fixture]
  permissions:
  - action: publish
    path: synthetic
- user: any
  ips: [$worker]
  permissions:
  - action: read
    path: synthetic
paths:
  synthetic:
    source: publisher
    record: no" > "$work/mediamtx.yml"
chmod 0444 -- "$work/mediamtx.yml"
chgrp "$uid" -- "$work"
chmod 0710 -- "$work" # the unprivileged sandbox setup must traverse to the bind sources

# Both commands exec their holder, so READY's PID must equal our direct child.
env -i PATH="$PATH" LC_ALL=C setpriv --pdeathsig KILL -- bash "$here/media-egress.sh" \
    "${backend_args[@]}" "$fixture" "$port" </dev/null >"$work/egress.ready" &
egress_pid=$!
env -i PATH="$PATH" LC_ALL=C setpriv --pdeathsig KILL -- unshare --net -- \
    bash -c 'printf "READY %s\n" "$$"; exec sleep infinity' \
    </dev/null >"$work/fixture.ready" &
fixture_pid=$!
await_ready() {
    local pid=$1 file=$2 deadline=$((SECONDS + 10))
    ready=
    until [[ -f $file ]] && IFS= read -r ready < "$file"; do
        alive "$pid" || fail 'namespace holder exited before READY'
        (( SECONDS < deadline )) || fail 'namespace holder readiness timed out'
        sleep .05
    done
    alive "$pid" || fail 'namespace holder died at READY'
}
await_ready "$egress_pid" "$work/egress.ready"
case $ready in
    "READY $egress_pid nft") backend=nft ;;
    "READY $egress_pid iptables") backend=iptables ;;
    *) fail 'invalid egress READY record' ;;
esac
[[ ${backend_args[1]:-$backend} == "$backend" ]] || fail 'unexpected firewall backend'
await_ready "$fixture_pid" "$work/fixture.ready"
[[ $ready == "READY $fixture_pid" ]] || fail 'invalid fixture READY record'
exec {worker_fd}<"/proc/$egress_pid/ns/net"
exec {fixture_fd}<"/proc/$fixture_pid/ns/net"
worker_ns=/proc/$$/fd/$worker_fd fixture_ns=/proc/$$/fd/$fixture_fd
[[ ! $worker_ns -ef /proc/$$/ns/net && ! $fixture_ns -ef /proc/$$/ns/net && ! $worker_ns -ef $fixture_ns &&
   $worker_ns -ef /proc/$egress_pid/ns/net && $fixture_ns -ef /proc/$fixture_pid/ns/net ]] || fail 'namespace identity mismatch'
within() {
    local ns=$1
    shift
    nsenter --net="$ns" "$@"
}
worker_ip() { within "$worker_ns" -- ip "$@"; }
fixture_ip() { within "$fixture_ns" -- ip "$@"; }
rules() {
    case $backend in
        nft) within "$worker_ns" -- nft -y list ruleset ;;
        iptables) within "$worker_ns" -- iptables -S && within "$worker_ns" -- ip6tables -S ;;
    esac
}
initial_rules=$(rules) || fail 'firewall readback failed'
[[ -n $initial_rules ]] || fail 'firewall readback empty'
for ns in "$worker_ns" "$fixture_ns"; do
    within "$ns" -- sysctl -qw net.ipv4.ip_forward=0 net.ipv6.conf.all.disable_ipv6=1 net.ipv6.conf.default.disable_ipv6=1
done
# Create BOTH ends inside the fresh fixture namespace. Neither end is ever in
# the host namespace. Pin the destination by handle, not a reusable PID/name.
fixture_ip link add media-fixture type veth peer name media-worker
fixture_ip link set media-worker netns "$worker_ns"
fixture_ip link set lo up
fixture_ip -4 addr del 127.0.0.1/8 dev lo
fixture_ip -4 addr add "$fixture/32" dev media-fixture
worker_ip -4 addr add "$worker/32" dev media-worker
fixture_ip link set media-fixture up
worker_ip link set media-worker up
fixture_ip -4 route add "$worker/32" dev media-fixture src "$fixture"
worker_ip -4 route add "$fixture/32" dev media-worker src "$worker"

verify_network() {
    local actual
    actual=$(rules) || fail 'firewall readback failed'
    [[ $actual == "$initial_rules" ]] || fail 'firewall changed after READY'
    python3 -I - "$worker_ns" "$fixture_ns" "$worker" "$fixture" <<'PY'
import json
import subprocess
import sys

worker_ns, fixture_ns, worker, fixture = sys.argv[1:]

def check(ok):
    if not ok:
        sys.exit('media-launcher: unexpected disposable namespace topology')

def verify(ns, name, local, peer, loopback_up):
    def run(*cmd):
        return subprocess.check_output(['nsenter', '--net=' + ns, '--', *cmd], text=True)

    def ip(*args):
        return json.loads(run('ip', '-j', *args))

    links = {link['ifname']: link for link in ip('-d', 'addr', 'show')}
    check(set(links) == {'lo', name})
    lo, link = links['lo'], links[name]
    check('LOOPBACK' in lo['flags'] and ('UP' in lo['flags']) == loopback_up and not lo['addr_info'])
    check(link['linkinfo']['info_kind'] == 'veth' and link['link_netnsid'] >= 0
          and {'UP', 'LOWER_UP'} <= set(link['flags']) and 'master' not in link)
    check([(a['family'], a['local'], a['prefixlen']) for a in link['addr_info']] == [('inet', local, 32)])
    check(not ip('-6', 'route', 'show', 'table', 'all'))
    routes = ip('-4', 'route', 'show', 'table', 'all')
    check(len(routes) == 2)
    check(any(r.get('dst') == peer and r.get('table', 'main') == 'main' and r.get('scope') == 'link' for r in routes))
    check(any(r.get('dst') == local and r.get('table') == 'local' and r.get('type') == 'local' for r in routes))
    check(all(r['dev'] == name and r['prefsrc'] == local and not {'gateway', 'nexthops', 'via'} & r.keys() for r in routes))
    route, = ip('-4', 'route', 'get', peer)
    check(route['dev'] == name and route['prefsrc'] == local and not {'gateway', 'nexthops', 'via'} & route.keys())
    check(run('sysctl', '-n', 'net.ipv4.ip_forward', 'net.ipv6.conf.all.disable_ipv6').split() == ['0', '1'])
    return link['ifindex'], link['link_index']

worker_id, worker_peer = verify(worker_ns, 'media-worker', worker, fixture, False)
fixture_id, fixture_peer = verify(fixture_ns, 'media-fixture', fixture, worker, True)
check(worker_peer == fixture_id and fixture_peer == worker_id)
PY
}
verify_network || fail 'network verification failed'

# The host UID drop happens before bwrap. The only host files visible in its
# mount namespace are runtime libraries and explicitly chosen local binaries.
mounts=()
for dir in /usr/lib /usr/lib64 /lib /lib64; do
    if [[ -d $dir ]]; then mounts+=(--ro-bind "$dir" "$dir"); fi
done
for tool in ffmpeg ffprobe timeout; do
    mounts+=(--ro-bind "$(command -v "$tool")" "/bin/$tool")
done
# Only invoke asynchronously: exec replaces the background child we track.
sandbox() {
    local ns=$1
    shift
    exec {worker_fd}<&- {fixture_fd}<&-
    exec 3<"$work/seccomp.bpf"
    ulimit -c 0 -f 16384
    exec env -i PATH="$PATH" LC_ALL=C nsenter --net="$ns" -- \
        setpriv --reuid="$uid" --regid="$uid" --clear-groups --inh-caps=-all \
        --ambient-caps=-all --bounding-set=-all --no-new-privs -- \
        bwrap --unshare-all --unshare-user --disable-userns --share-net --uid "$uid" --gid "$uid" \
        --cap-drop ALL --die-with-parent --new-session --seccomp 3 --proc /proc --dev /dev --tmpfs /tmp \
        --clearenv --setenv PATH /bin --setenv HOME /tmp --setenv LC_ALL C --chdir /tmp \
        "${mounts[@]}" "$@"
}
sandbox "$fixture_ns" --ro-bind "$work/mediamtx" /bin/mediamtx --ro-bind "$work/mediamtx.yml" /mediamtx.yml \
    -- /bin/mediamtx /mediamtx.yml </dev/null >"$work/server.log" 2>&1 &
server_pid=$!
read_listeners() {
    listeners=$(within "$fixture_ns" -- ss -H -lntu) || fail 'cannot inspect fixture listeners'
}
verify_listener() {
    [[ $listeners =~ ^tcp[[:blank:]]+LISTEN[[:blank:]]+[0-9]+[[:blank:]]+[0-9]+[[:blank:]]+${fixture//./\.}:$port[[:blank:]]+[^[:space:]]+[[:blank:]]*$ ]] ||
        fail 'fixture must have exactly one TCP listener on the pinned tuple'
}
deadline=$((SECONDS + 10))
while :; do
    alive "$server_pid" || fail 'scratch MediaMTX exited during startup'
    read_listeners
    if [[ -n $listeners ]]; then
        verify_listener
        break
    fi
    (( SECONDS < deadline )) || fail 'scratch MediaMTX listener timed out'
    sleep .1
done
# Browser-only variant for clients that declare an AVC+AAC SourceBuffer.
# The ordinary fixture intentionally still has no audio track.
fixture_audio_input=() fixture_audio_output=()
if (( synthetic_aac )); then
    fixture_audio_input=(-re -f lavfi -i sine=frequency=880:sample_rate=48000)
    fixture_audio_output=(-map 0:v:0 -map 1:a:0 -c:a aac -ac 1 -b:a 64k)
fi
sandbox "$fixture_ns" -- /bin/ffmpeg -nostdin -hide_banner -loglevel error -re -f lavfi \
    -i testsrc2=size=160x90:rate=8 "${fixture_audio_input[@]}" \
    -c:v libx264 -threads 1 -preset ultrafast -tune zerolatency -g 8 -pix_fmt yuv420p \
    "${fixture_audio_output[@]}" -f rtsp -rtsp_transport tcp "$url" </dev/null >"$work/publisher.log" 2>&1 &
publisher_pid=$!

# The diagnostic runs under the same worker restrictions but never receives
# the bridge. Its targets are solely the two disposable namespace addresses.
verify_denials() {
    local python probe_port=18554 deadline result ready
    python=$(command -v python3)
    sandbox "$worker_ns" --ro-bind "$python" /bin/python3 -- /bin/timeout -k 1s 9s \
        /bin/python3 -I - "$fixture" "$worker" "$probe_port" >"$work/denials.out" 2>"$work/denials.log" <<'PY' &
import errno
import select
import socket
import sys

fixture, worker, port = sys.argv[1:]

def expect_error(operation, expected):
    try:
        operation()
    except OSError as exc:
        if exc.errno == expected:
            return
        raise
    raise SystemExit('unexpected socket operation success')

for family in (socket.AF_INET6, socket.AF_UNIX):
    expect_error(lambda: socket.socket(family), errno.EAFNOSUPPORT)
with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
    for dest in ((fixture, 8554), (fixture, 53)):
        expect_error(lambda: sock.sendto(b'denial probe', dest), errno.EPERM)
    expect_error(lambda: sock.sendto(b'denial probe', ('127.0.0.1', 53)), errno.ENETUNREACH)
with socket.socket() as sock:
    sock.setblocking(False)
    if sock.connect_ex((fixture, 8555)) not in (errno.EINPROGRESS, errno.EPERM):
        raise SystemExit('unexpected off-port TCP result')
    if select.select([], [sock], [], .35)[1]:
        raise SystemExit('off-port TCP was not silently dropped')
for dest in (('10.77.0.3', 8554), ('127.0.0.1', 8554)):
    with socket.socket() as sock:
        expect_error(lambda: sock.connect(dest), errno.ENETUNREACH)
with socket.socket() as sock:
    sock.bind((worker, int(port)))
    sock.listen(1)
    print('READY', flush=True)
    if select.select([sock], [], [], 1.5)[0]:
        raise SystemExit('unsolicited inbound TCP arrived at worker listener')
    print('PASS', flush=True)
PY
    probe_pid=$!
    deadline=$((SECONDS + 5))
    until [[ -f $work/denials.out ]] && IFS= read -r ready < "$work/denials.out"; do
        alive "$probe_pid" && (( SECONDS < deadline )) || fail 'worker denial probe not ready'
        sleep .025
    done
    [[ $ready == READY ]] || fail 'invalid worker denial probe readiness'
    # Trigger an actual SYN from the disposable peer while the listener is
    # up. A fresh TCP connection must time out, not get a reply or RST.
    sandbox "$fixture_ns" --ro-bind "$python" /bin/python3 -- /bin/timeout -k 1s 2s \
        /bin/python3 -I - "$worker" "$probe_port" >"$work/peer.log" 2>&1 <<'PY' &
import socket
import sys

with socket.socket() as sock:
    sock.settimeout(.35)
    try:
        sock.connect((sys.argv[1], int(sys.argv[2])))
    except TimeoutError:
        sys.exit(0)
raise SystemExit(1)
PY
    peer_probe_pid=$!
    wait "$peer_probe_pid" || fail 'unsolicited inbound probe was not dropped'
    peer_probe_pid=
    result=0
    wait "$probe_pid" || result=$?
    probe_pid=
    (( result == 0 )) && [[ $(<"$work/denials.out") == $'READY\nPASS' ]] || fail 'worker socket denial checks failed'
}

require_fixture() {
    local pid
    for pid in "$egress_pid" "$fixture_pid" "$server_pid" "$publisher_pid"; do
        alive "$pid" || fail 'fixture or namespace holder exited'
    done
}
deadline=$((SECONDS + 25))
while :; do
    require_fixture
    sandbox "$worker_ns" -- /bin/timeout -k 1s 6s /bin/ffprobe -v error -rtsp_transport tcp \
        -analyzeduration 500000 -probesize 32768 -select_streams v:0 -read_intervals '%+#1' -show_entries stream=codec_name:packet=size \
        -of default=noprint_wrappers=1 "$url" </dev/null >"$work/probe.out" 2>"$work/probe.log" &
    probe_pid=$!
    result=0
    wait "$probe_pid" || result=$?
    probe_pid=
    probe=$(<"$work/probe.out")
    if (( result == 0 )) && [[ $probe =~ ^size=[1-9][0-9]*$'\n'codec_name=h264$ ]]; then break; fi
    (( SECONDS < deadline )) || fail 'could not read a synthetic H.264 packet through the restricted namespace'
    sleep .25
done
if (( cli_media )); then verify_denials; fi
verify_network || fail 'final network verification failed'
read_listeners
verify_listener
require_fixture
}
prepare_fixture 3>&-

if (( cli_media )); then
    entry=/bin/zerohome-media-fixture
    # Redirections apply in order. sandbox then uses its own fd 3 for seccomp;
    # only fd 1 carries the bridge through to the worker.
    sandbox "$worker_ns" --ro-bind "$work/workload" "$entry" --setenv ZEROHOME_STAGING_MEDIA_URL "$url" \
        -- /bin/timeout -k 2s 120s "$entry" </dev/null >&3 3>&- 2>"$work/workload.log" &
    task_pid=$!
    exec 3>&-

    # Check actual exec and descriptor identities, not just a live monitor.
    # bwrap and timeout retain stdout while supervising; the fixed worker is
    # the only payload allowed to possess it (its FFmpeg uses separate stdio).
    bridge_processes=$(python3 -I - "$$" "$task_pid" "$work" "$bridge" "$(command -v bwrap)" "$(command -v timeout)" <<'PY'
import os
import pathlib
import sys
import time

launcher, task, work, bridge, bwrap, timeout = sys.argv[1:]
bridge = tuple(map(int, bridge.split()))

def identity(path):
    st = os.stat(path)
    return (st.st_dev, st.st_ino)

worker = identity(work + '/workload')
null = identity('/dev/null')
diagnostics = identity(work + '/workload.log')
monitors = {identity(bwrap), identity(timeout)}

def descendants(pid):
    proc = pathlib.Path('/proc') / pid
    yield proc
    for thread in (proc / 'task').iterdir():
        try:
            children = (thread / 'children').read_text().split()
        except FileNotFoundError:
            continue
        for child in children:
            yield from descendants(child)

def audit():
    # Inspect the launcher tree (except this audit subprocess itself). The
    # walk may race with processes leaving; repeat until a complete snapshot.
    found = []
    processes = {}
    owners_by_pid = set()
    for proc in descendants(launcher):
        if proc.name == str(os.getpid()):
            continue
        status = (proc / 'stat').read_text().rsplit(') ', 1)[1].split()
        if status[0] == 'Z':
            continue
        if proc.name != launcher:
            processes[proc.name] = (status[1], status[19])
        executable = identity(proc / 'exe')
        is_worker = executable == worker
        if is_worker:
            found.append(proc.name)
            if identity(proc / 'fd/0') != null or identity(proc / 'fd/2') != diagnostics:
                sys.exit('media-launcher: worker diagnostics or stdin not isolated')
        owners = []
        for fd in (proc / 'fd').iterdir():
            try:
                match = identity(fd) == bridge
            except FileNotFoundError:
                continue
            if match:
                owners.append(fd.name)
        if is_worker and owners != ['1']:
            sys.exit('media-launcher: unexpected worker media descriptor map')
        if not owners:
            continue
        # Setup can be between fork and the final trusted monitor exec. Keep
        # retrying within the deadline rather than treating it as READY.
        if not is_worker and executable not in monitors and proc.name == task:
            return None
        if not is_worker and executable not in monitors:
            sys.exit('media-launcher: unexpected media descriptor owner')
        flags = next(int(line.split()[1], 8) for line in (proc / 'fdinfo/1').read_text().splitlines()
                     if line.startswith('flags:')) if owners == ['1'] else -1
        if flags & os.O_ACCMODE != os.O_WRONLY:
            sys.exit('media-launcher: unexpected media descriptor owner')
        owners_by_pid.add(proc.name)
    if len(found) != 1:
        return None
    chain = set()
    pid = found[0]
    while pid in processes and pid not in chain:
        chain.add(pid)
        if pid == task:
            break
        pid = processes[pid][0]
    if pid != task or not owners_by_pid <= chain:
        sys.exit('media-launcher: media descriptor leaked outside worker supervision')
    return ' '.join(f'{pid}:{start}' for pid, (_, start) in processes.items())

deadline = time.monotonic() + 8
while time.monotonic() < deadline:
    try:
        result = audit()
        if result:
            print(result)
            break
    except (FileNotFoundError, ProcessLookupError):
        pass
    if not os.path.exists(f'/proc/{task}'):
        sys.exit('media-launcher: worker exited before descriptor audit')
    time.sleep(.025)
else:
    sys.exit('media-launcher: worker descriptor audit timed out')
PY
    ) || fail 'cli-media worker did not pass descriptor audit'
    require_fixture
    alive "$task_pid" || fail 'cli-media worker exited before READY'
    printf '%s\n' 'WORKER READY'
    while alive "$task_pid"; do
        require_fixture
        sleep .1
    done
    result=0
    wait "$task_pid" || result=$?
    task_pid=
    require_fixture
    [[ $result == 3 ]] || fail "cli-media worker exited unexpectedly (status $result)"
    passed=1
    exit 0
fi

if [[ -n $workload ]]; then
    entry=/workload/${workload##*/}
    sandbox "$worker_ns" --ro-bind "$work/workload" "$entry" --setenv ZEROHOME_STAGING_MEDIA_URL "$url" \
        -- /bin/timeout -k 2s 120s "$entry" "$@" </dev/null >"$work/workload.log" 2>&1 &
    task_pid=$!
    while alive "$task_pid"; do
        require_fixture
        sleep .1
    done
    result=0
    wait "$task_pid" || result=$?
    task_pid=
    # Relay output without giving the workload a caller-owned descriptor.
    while IFS= read -r line || [[ -n $line ]]; do printf '%s\n' "$line"; done < "$work/workload.log"
    (( result == 0 )) || exit "$result"
    require_fixture
fi
passed=1
