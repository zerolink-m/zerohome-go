#!/usr/bin/env bash
set -euo pipefail
launcher=${BASH_SOURCE[0]%/*}/media-launcher.sh
plan=$("$launcher" plan)
[[ $plan == *'RTSP interleaved TCP only'* ]]
if "$launcher" run /dev/null; then
    printf '%s\n' 'launcher accepted an invalid fixture binary' >&2
    exit 1
fi
(( $# <= 1 )) || { printf 'Usage: %s [/ABS/MEDIAMTX]\n' "${0##*/}" >&2; exit 1; }
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
cp -- /usr/bin/true "$work/zerohome-media-fixture"
python3 -I - "$launcher" "$work" <<'PY'
import os
import socket
import subprocess
import sys

launcher, scratch = sys.argv[1:]
worker = scratch + '/zerohome-media-fixture'
cmd = [launcher, 'cli-media', '--backend', 'nft', '/usr/bin/true', worker]

def reject(args, fd=None, alias=False, expected=b'anonymous write-only pipe'):
    # Put the candidate on the only reserved slot, leaving stdout private.
    copied = fd is not None and fd != 3
    if copied:
        os.dup2(fd, 3)
    result = subprocess.run(args, stdin=subprocess.DEVNULL,
                            stdout=3 if alias else subprocess.PIPE, stderr=subprocess.PIPE,
                            pass_fds=(3,) if fd is not None else (), timeout=3)
    if copied:
        os.close(3)
    assert result.returncode != 0 and expected in result.stderr, result
    assert alias or result.stdout == b'', result

reject(cmd)
r, w = os.pipe()
keep = os.dup(r), os.dup(w)
os.close(r)
os.close(w)
r, w = keep
reject(cmd, r)
reject(cmd, w, alias=True)
fd = os.open(f'/proc/self/fd/{w}', os.O_PATH)
reject(cmd, fd)
os.close(fd)
fd = os.open(f'/proc/self/fd/{w}', os.O_RDWR)
reject(cmd, fd)
os.close(fd)
with socket.socket() as sock:
    fd = os.dup(sock.fileno())
    sock.close()
    reject(cmd, fd)
    os.close(fd)
fifo = scratch + '/named-fifo'
os.mkfifo(fifo)
fd = os.open(fifo, os.O_RDONLY | os.O_NONBLOCK)
keep = os.dup(fd)
os.close(fd)
fd = os.open(fifo, os.O_WRONLY | os.O_NONBLOCK)
write = os.dup(fd)
os.close(fd)
reject(cmd, write)
os.close(keep)
os.close(write)
regular = os.open(worker, os.O_WRONLY)
fd = os.dup(regular)
os.close(regular)
reject(cmd, fd)
os.close(fd)
for args in (cmd + ['argument'], cmd[:-1] + ['/usr/bin/true'], cmd[:2] + cmd[4:]):
    reject(args, w, expected=b'no arguments')
os.close(r)
os.close(w)
PY
(( $# )) || exit 0

# Explicit opt-in; all connections are to the launcher-created veth pair.
cc -Wall -Wextra -Werror -x c -o "$work/check" - <<'C'
#include <arpa/inet.h>
#include <assert.h>
#include <errno.h>
#include <fcntl.h>
#include <poll.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/prctl.h>
#include <sys/socket.h>
#include <unistd.h>

int main(int argc, char **argv) {
    if (argc == 2 && !strcmp(argv[1], "fail")) return 42;
    puts("integration workload started");
    assert(getuid() == 10001 && geteuid() == 10001 && getgid() == 10001);
    assert(getgroups(0, NULL) == 0 && prctl(PR_GET_NO_NEW_PRIVS, 0, 0, 0, 0) == 1);
    assert(prctl(PR_CAPBSET_READ, 12, 0, 0, 0) == 0); /* CAP_NET_ADMIN */
    assert(fcntl(9, F_GETFD) == -1 && errno == EBADF);
    assert(access("/run", F_OK) == -1 && access("/etc/resolv.conf", F_OK) == -1);
    assert(socket(AF_INET6, SOCK_STREAM, 0) == -1 && errno == EAFNOSUPPORT);
    assert(socket(AF_UNIX, SOCK_STREAM, 0) == -1 && errno == EAFNOSUPPORT);
    assert(socket(AF_INET, SOCK_RAW, IPPROTO_TCP) == -1 && errno == EPERM);
    const char *endpoint = getenv("ZEROHOME_STAGING_MEDIA_URL");
    assert(endpoint && !strcmp(endpoint, "rtsp://10.77.0.2:8554/synthetic"));
    assert(getenv("TEST_AMBIENT_ENV") == NULL);

    struct sockaddr_in addr = { .sin_family = AF_INET, .sin_port = htons(8554) };
    assert(inet_pton(AF_INET, "10.77.0.2", &addr.sin_addr) == 1);
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    assert(fd >= 0 && connect(fd, (void *)&addr, sizeof(addr)) == 0);
    close(fd);
    addr.sin_port = htons(8555);
    fd = socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK, 0);
    assert(fd >= 0 && connect(fd, (void *)&addr, sizeof(addr)) == -1);
    assert(errno == EINPROGRESS || errno == EPERM);
    struct pollfd wait = { .fd = fd, .events = POLLOUT };
    assert(poll(&wait, 1, 350) == 0); /* Without filtering, closed port replies with RST. */
    close(fd);
    addr.sin_port = htons(8554);
    fd = socket(AF_INET, SOCK_DGRAM, 0);
    assert(fd >= 0 && sendto(fd, "x", 1, 0, (void *)&addr, sizeof(addr)) == -1 && errno == EPERM);
    close(fd);
    assert(inet_pton(AF_INET, "10.77.0.3", &addr.sin_addr) == 1);
    fd = socket(AF_INET, SOCK_STREAM, 0);
    assert(fd >= 0 && connect(fd, (void *)&addr, sizeof(addr)) == -1 && errno == ENETUNREACH);
    close(fd);
    return 0;
}
C
TEST_AMBIENT_ENV=ignore "$launcher" run "$1" -- "$work/check" 9</dev/null
result=0
"$launcher" run "$1" -- "$work/check" fail || result=$?
[[ $result == 42 ]]
result=0
output=$("$launcher" run /usr/bin/true -- "$work/check" 2>&1) || result=$?
[[ $result != 0 && $output != *'integration workload started'* && $output != *PASS:* ]]

# Trusted test workload for the dedicated seam. The runtime FD audit checks
# the actual worker and fixture processes before the readiness record.
cc -Wall -Wextra -Werror -x c -o "$work/zerohome-media-fixture" - <<'C'
#include <assert.h>
#include <errno.h>
#include <fcntl.h>
#include <signal.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

int main(int argc, char **argv) {
    (void)argv;
    struct stat st;
    assert(argc == 1 && getuid() == 10001);
    assert(fstat(1, &st) == 0 && S_ISFIFO(st.st_mode));
    assert((fcntl(1, F_GETFL) & O_ACCMODE) == O_WRONLY);
    assert(fstat(2, &st) == 0 && S_ISREG(st.st_mode));
    assert(fcntl(3, F_GETFD) == -1 && errno == EBADF);
    assert(fcntl(9, F_GETFD) == -1 && errno == EBADF);
    assert(!strcmp(getenv("ZEROHOME_STAGING_MEDIA_URL"), "rtsp://10.77.0.2:8554/synthetic"));
    assert(signal(SIGPIPE, SIG_IGN) != SIG_ERR);
    assert(write(2, "private worker diagnostic\n", 26) == 26);
    const char sample[] = {0, 1, (char)0xff, 2};
    assert(write(1, sample, sizeof(sample)) == sizeof(sample));
    while (write(1, sample, sizeof(sample)) == sizeof(sample)) usleep(1000);
    return errno == EPIPE ? 3 : 1;
}
C
python3 -I - "$launcher" "$1" "$work/zerohome-media-fixture" <<'PY'
import os
import select
import subprocess
import sys

launcher, fixture, worker = sys.argv[1:]
read, write = os.pipe()
reader = os.dup(read)
os.close(read)
os.dup2(write, 3)
os.close(write)
with open('/dev/null', 'rb') as extra:
    os.dup2(extra.fileno(), 9)
    proc = subprocess.Popen([launcher, 'cli-media', '--backend', 'nft', fixture, worker],
                            stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                            pass_fds=(3, 9))
    os.close(9)
os.close(3)
try:
    assert select.select([proc.stdout], [], [], 40)[0], 'launcher readiness timed out'
    assert proc.stdout.readline() == b'WORKER READY\n', 'launcher not ready'
    assert select.select([reader], [], [], 5)[0], 'no worker output'
    assert os.read(reader, 4) == b'\x00\x01\xff\x02', 'binary stream contaminated by logs'
    os.close(reader)
    stdout, stderr = proc.communicate(timeout=10)
    assert proc.returncode == 3 and not stdout and b'private worker diagnostic' not in stderr, (stdout, stderr)
finally:
    if proc.poll() is None:
        proc.terminate()
        _, stderr = proc.communicate(timeout=10)
        sys.stderr.buffer.write(stderr)
PY
