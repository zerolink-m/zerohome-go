#!/usr/bin/env python3
"""Disposable public-only CLI release rehearsal. No deployment inputs."""

import http.client
import json
import os
from pathlib import Path
import re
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
    print(f"Built {revision}", flush=True)
    return release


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
    return get(port, "/v1/version")["version"]["app"]


class WrongVersion(RuntimeError):
    pass


def activate(release, env):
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
            observed = probe(child, log, release / "zerohome")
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
    if observed != release.name:
        raise WrongVersion(observed)
    print(f"{release.name}: ready, healthy, version matched, SIGTERM exit 0", flush=True)


def rehearse(scratch):
    runtime = dict(HOME=str(scratch), TMPDIR=str(scratch), GOMAXPROCS="2", GOPROXY="off")
    env = dict(runtime, PATH="/usr/local/go/bin:/usr/bin:/bin", GOENV="off", GOWORK="off",
               GOTOOLCHAIN="local", GOSUMDB="off", GOVCS="*:off", CGO_ENABLED="0",
               GOCACHE=str(scratch / "build-cache"), GOMODCACHE=str(Path.home() / "go/pkg/mod"),
               GIT_CONFIG_NOSYSTEM="1", GIT_NO_LAZY_FETCH="1", GIT_ALLOW_PROTOCOL="")
    head = subprocess.check_output(["git", "rev-parse", "--verify", "HEAD^{commit}"],
                                   cwd=ROOT, env=env, text=True, timeout=10).strip()
    if head == BASE:
        raise RuntimeError("need two distinct revisions")
    old = build(BASE, scratch, env)
    new = build(head, scratch, env)
    for release in (old, new):
        (release / "version").write_text(release.name)
    bad = scratch / "candidate"
    bad.mkdir()
    shutil.copy2(new / "zerohome", bad / "zerohome")
    (bad / "version").write_text("intentional-mismatch")

    activate(old, runtime)
    activate(new, runtime)
    previous = (scratch / "current").resolve(strict=True)
    try:
        activate(bad, runtime)
    except WrongVersion as error:
        if error.args != ("intentional-mismatch",):
            raise
        print("Rejected intentional version mismatch; restoring previous release", flush=True)
        activate(previous, runtime)
    else:
        raise RuntimeError("bad candidate unexpectedly passed")
    activate(old, runtime)


if __name__ == "__main__":
    if len(sys.argv) != 1:
        raise SystemExit("This smoke accepts no arguments")
    for sig in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
        signal.signal(sig, interrupt)
    os.umask(0o077)
    with tempfile.TemporaryDirectory(prefix="zh-binary-", dir="/tmp") as directory:
        rehearse(Path(directory))
    check_interrupt()
    print("PASS: public-only binary upgrade and rollback; scratch removed")
