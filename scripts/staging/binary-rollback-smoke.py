#!/usr/bin/env python3
"""Public-only CLI rehearsal and shared offline release helpers."""

import hashlib
import http.client
import json
import os
from pathlib import Path
import re
import runpy
import shutil
import signal
import subprocess
import sys
import tarfile
import tempfile
import time


ROOT = Path(__file__).resolve().parents[2]
BASE = "24b5aaf0dfd3ccef8503a04f094ee6b8eaf777c6"
HOST = "127.0.0.1"
interrupted = None


def interrupt(signum, frame):
    # Don't raise between spawning a child and acquiring its cleanup handle.
    global interrupted
    interrupted = signum


def check_interrupt():
    if interrupted:
        raise SystemExit(128 + interrupted)


def build(revision, scratch, env):
    source = scratch / ("src-" + revision)
    source.mkdir()
    archive = scratch / "source.tar"
    subprocess.run(["git", "archive", "--output", archive, revision, "cmd/zerohome",
                    "internal", "go.mod", "go.sum"], cwd=ROOT, env=env, check=True, timeout=30)
    with tarfile.open(archive) as files:
        files.extractall(source, filter="data")
    release = scratch / revision
    release.mkdir()
    check_interrupt()
    with subprocess.Popen(["go", "build", "-mod=readonly", "-buildvcs=false", "-trimpath",
                           "-o", release / "zerohome", "./cmd/zerohome"], cwd=source,
                          env=env, start_new_session=True) as builder:
        deadline = time.monotonic() + 300
        try:
            while builder.poll() is None:
                check_interrupt()
                if time.monotonic() >= deadline:
                    raise RuntimeError("build timeout")
                time.sleep(0.1)
        finally:
            if builder.poll() is None:
                os.killpg(builder.pid, signal.SIGKILL)
        if builder.returncode:
            raise RuntimeError(f"build failed: {revision}")
    digest = sha256(release / "zerohome")
    print(f"Built {revision} sha256={digest}", flush=True)
    return release, digest


def sha256(path):
    with path.open("rb") as binary:
        return hashlib.file_digest(binary, "sha256").hexdigest()


def get(port, path):
    conn = http.client.HTTPConnection(HOST, port, timeout=2)
    try:
        conn.request("GET", path)
        response = conn.getresponse()
        body = response.read(65537)
        if response.status != 200 or len(body) > 65536:
            raise RuntimeError(f"{path}: unexpected HTTP response")
        if path == "/readyz":
            if body:
                raise RuntimeError("unexpected readiness body")
            return
        envelope = json.loads(body)
        if envelope["code"] != "000":
            raise RuntimeError(f"{path}: unexpected API code")
        return envelope["data"]
    finally:
        conn.close()


def probe(child, log, executable):
    # PORT=0: only contact the address announced by this exact child.
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        check_interrupt()
        if child.poll() is not None:
            raise RuntimeError("CLI exited before readiness")
        match = re.search(rb"zerohome listening on 127\.0\.0\.1:(\d+)\n", log.read_bytes())
        if match:
            break
        time.sleep(0.05)
    else:
        raise RuntimeError("no loopback listener announced")
    if not Path(f"/proc/{child.pid}/exe").samefile(executable):
        raise RuntimeError("running executable differs from selected release")
    port = int(match[1])
    get(port, "/readyz")
    if get(port, "/v1/health")["status"] != "ok":
        raise RuntimeError("health mismatch")
    version = get(port, "/v1/version")["version"]["app"]
    return version, sha256(Path(f"/proc/{child.pid}/exe")), port


class WrongExecutable(RuntimeError):
    pass


class WrongVersion(RuntimeError):
    pass


def activate(release, env, expected_digest, check_auth=None):
    check_interrupt()
    scratch = release.parent
    current = scratch / "current"
    pending = scratch / "pending"
    pending.symlink_to(release.name)
    pending.replace(current)
    if current.resolve(strict=True) != release:
        raise RuntimeError("release switch failed")
    marker = (current / "version").read_text()
    log = scratch / "cli.log"
    with log.open("wb") as output, subprocess.Popen(
        [current / "zerohome"], cwd=scratch, stdin=subprocess.DEVNULL,
        stdout=output, stderr=subprocess.STDOUT, start_new_session=True,
        env=dict(env, HOST=HOST, PORT="0", ZEROHOME_APP_VERSION=marker),
    ) as child:
        try:
            observed, digest, port = probe(child, log, release / "zerohome")
            if observed != release.name:
                if digest != expected_digest:
                    raise RuntimeError("both version and executable mismatched")
                raise WrongVersion(observed)
            if digest != expected_digest:
                raise WrongExecutable(digest)
            if check_auth is not None:
                check_auth(port)
        finally:
            if child.poll() is not None:
                raise RuntimeError("CLI exited before SIGTERM")
            child.terminate()
            try:
                status = child.wait(timeout=15)
            except subprocess.TimeoutExpired:
                child.kill()
                raise RuntimeError("CLI shutdown timeout")
            if status != 0:
                raise RuntimeError(f"SIGTERM exit status: {status}")
    check_interrupt()
    print(f"{release.name}: ready, healthy, version and SHA-256 matched, SIGTERM exit 0", flush=True)


def build_pair(scratch, runtime, module_cache, path):
    env = dict(runtime, PATH=path, GOENV="off", GOWORK="off",
               GOTOOLCHAIN="local", GOSUMDB="off", GOVCS="*:off", CGO_ENABLED="0",
               GOCACHE=str(scratch / "build-cache"), GOMODCACHE=str(module_cache), GIT_NO_REPLACE_OBJECTS="1",
               GIT_CONFIG_NOSYSTEM="1", GIT_NO_LAZY_FETCH="1", GIT_ALLOW_PROTOCOL="")
    head = subprocess.check_output(["git", "rev-parse", "--verify", "HEAD^{commit}"],
                                   cwd=ROOT, env=env, text=True, timeout=10).strip()
    if head == BASE:
        raise RuntimeError("need two distinct revisions")
    old, old_digest = build(BASE, scratch, env)
    new, new_digest = build(head, scratch, env)
    if old_digest == new_digest:
        raise RuntimeError("wrong-binary rehearsal requires distinct build hashes")
    for release in (old, new):
        (release / "version").write_text(release.name)
    return (old, old_digest), (new, new_digest)


def rehearse(scratch):
    runtime = dict(HOME=str(scratch), TMPDIR=str(scratch), GOMAXPROCS="2", GOPROXY="off")
    (old, old_digest), (new, new_digest) = build_pair(
        scratch, runtime, Path.home() / "go/pkg/mod", "/usr/local/go/bin:/usr/bin:/bin")
    bad = scratch / "candidate"
    bad.mkdir()
    shutil.copy2(new / "zerohome", bad / "zerohome")
    (bad / "version").write_text("intentional-mismatch")

    activate(old, runtime, old_digest)
    activate(new, runtime, new_digest)
    previous = (scratch / "current").resolve(strict=True)
    try:
        activate(bad, runtime, new_digest)
    except WrongVersion as error:
        if error.args != ("intentional-mismatch",):
            raise
        print("Rejected intentional version mismatch; restoring previous release", flush=True)
        activate(previous, runtime, new_digest)
    else:
        raise RuntimeError("bad candidate unexpectedly passed")

    # Same release path and correct marker, but the wrong binary was packaged.
    shutil.copy2(old / "zerohome", bad / "zerohome")
    (bad / "version").write_text(bad.name)
    try:
        activate(bad, runtime, new_digest)
    except WrongExecutable as error:
        if error.args != (old_digest,):
            raise
        print("Rejected old executable despite matching version; restoring HEAD", flush=True)
        activate(previous, runtime, new_digest)
    else:
        raise RuntimeError("wrong executable unexpectedly passed")
    activate(old, runtime, old_digest)


def install_handlers():
    for sig in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
        signal.signal(sig, interrupt)


# Called only by socket-smoke.sh inside its private scratch and clean environment.
def socket_build(scratch, module_cache):
    install_handlers()
    runtime = dict(HOME=os.environ["HOME"], TMPDIR=os.environ["TMPDIR"], GOMAXPROCS="2", GOPROXY="off")
    pair = build_pair(scratch, runtime, module_cache, os.environ["PATH"])
    check_interrupt()
    (scratch / "releases").write_text("".join(f"{path.name} {digest}\n" for path, digest in pair))


def socket_rehearse(scratch):
    install_handlers()
    helpers = runpy.run_path(str(ROOT / "scripts/staging/probe.py"))
    old, new = [line.split() for line in (scratch / "releases").read_text().splitlines()]
    require = helpers["require"]
    sessions = None
    survivor_id = None
    revoked = []

    def connections():
        query = ("SELECT COUNT(*) FROM performance_schema.threads "
                 "WHERE PROCESSLIST_USER='staging_go' AND PROCESSLIST_DB='staging_go'")
        return int(subprocess.check_output([
            "mysql", "--no-defaults", "--no-login-paths", "--protocol=SOCKET",
            f"--socket={scratch / 'mysql.sock'}", "--user=root", "--batch", "--skip-column-names",
            "--execute", query], stdin=subprocess.DEVNULL, timeout=5))

    def check(port):
        nonlocal sessions, survivor_id
        require(connections() > 0, "Missing CLI SQL connection")

        def send(*args, **kwargs):
            check_interrupt()
            return helpers["request"](*args, loopback_port=port, **kwargs)

        if sessions is None:
            sessions = helpers["create_sessions"](send)
        uid, survivor, second = sessions
        path = f"/v1/users/{uid}/sessions"
        send("GET", path, 401, "177")
        if survivor_id is not None:
            existing = send("GET", path, 200, "000", token=survivor)["sessions"]
            require([row["id"] for row in existing] == [survivor_id], "Original session changed")
        for token in revoked:
            send("GET", path, 401, "167", token=token)
        if len(revoked) < 2:
            # Revoke one session on each release. Never refresh the survivor.
            token = second if not revoked else helpers["login"](send)
            require(isinstance(token, str) and token and token != survivor and token not in revoked, "Session reuse")
            send("GET", path, 200, "000", token=token)
            send("POST", "/v1/auth/logout", 200, "034", token=token)
            send("GET", path, 401, "167", token=token)
            revoked.append(token)
        remaining = send("GET", path, 200, "000", token=survivor)["sessions"]
        require(isinstance(remaining, list) and len(remaining) == 1, "Expected one session")
        sid = remaining[0]["id"]
        require(type(sid) is int and sid > 0 and survivor_id in (None, sid), "Wrong surviving session")
        survivor_id = sid

    for revision, digest in (old, new, old):
        activate(scratch / revision, os.environ, digest, check)
        require(connections() == 0, "CLI SQL connection remained after shutdown")
        check_interrupt()
        print(f"{revision}: original bearer valid, revoked bearers denied: {len(revoked)}", flush=True)


if __name__ == "__main__":
    if len(sys.argv) != 1:
        raise SystemExit("This smoke accepts no arguments")
    install_handlers()
    os.umask(0o077)
    with tempfile.TemporaryDirectory(prefix="zh-binary-", dir="/tmp") as directory:
        rehearse(Path(directory))
    check_interrupt()
    print("PASS: public-only binary upgrade and rollback; scratch removed")
