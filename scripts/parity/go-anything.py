#!/usr/bin/env python3
"""Container-side driver and strict HTTP adapter for go-anything v0.3.0."""

import http.client
import json
import math
import os
from pathlib import Path
import re
import socket
import subprocess
import sys
import tempfile
import time
import uuid
from http.server import BaseHTTPRequestHandler, HTTPServer


ROUTES = ("/v1/health", "/v1/version")
SCHEMA = "/v1/_cursed/schema"
PREFLIGHT = {"Origin": "https://parity.invalid", "Access-Control-Request-Method": "GET",
             "Access-Control-Request-Headers": "authorization,content-type"}
BACKEND_PORT = 8000  # Both ports are private to the container.
ADAPTER_PORT = 18080
STARTUP = int(os.environ.get("PARITY_STARTUP_SECONDS", "600"))
ADAPTER = [sys.executable, "-I", __file__]
TOOL = "/parity-tool"


class ValidationError(ValueError):
    pass


def require(condition, message):
    if not condition:
        raise ValidationError(message)


def unique_object(items):
    result = dict(items)
    require(len(result) == len(items), "duplicate JSON object key")
    return result


def normalize(status, headers, raw, method, path, authority, seen):
    """Validate wire metadata before replacing it. Keep all other JSON and headers."""
    def single(name):
        values = headers.get(name, [])
        require(len(values) == 1 and values[0], f"expected one {name} header")
        return values[0]

    require(status == 200, "expected HTTP 200")
    require(single("content-type") == "application/json", "expected application/json")
    require(single("cursed-version") == "1.2", "unexpected Cursed-Version")
    require("cursed-code" not in headers, "Cursed-Code leaked onto a JSON envelope")
    body = json.loads(raw, object_pairs_hook=unique_object)
    require(isinstance(body, dict) and body.get("code") == "000", "expected success envelope")
    meta = body.get("metadata")
    require(isinstance(meta, dict) and meta.get("cursed_version") == "1.2", "invalid metadata version")
    rid = single("cursed-request-id")
    parsed = uuid.UUID(rid)
    require(parsed.version == 4 and str(parsed) == rid and meta.get("request_id") == rid and rid not in seen,
            "expected a unique UUIDv4 matching metadata.request_id")
    seen.add(rid)
    generated_at, duration = meta.get("generated_at"), meta.get("duration")
    require(type(generated_at) is int and generated_at > 0, "invalid generated_at")
    require(type(duration) in (float, int) and math.isfinite(duration) and duration >= 0, "invalid duration")
    require(re.fullmatch(r"[0-9]+\.[0-9]{3}", single("cursed-duration")), "invalid Cursed-Duration")
    remaining, reset = single("cursed-rate-limit-remaining"), single("cursed-rate-limit-reset")
    require(single("cursed-rate-limit-limit") == "300" and single("cursed-rate-limit-policy") == "300;w=60",
            "unexpected rate policy")
    require(re.fullmatch(r"[0-9]+", remaining) and 0 <= int(remaining) < 300, "invalid rate-limit remaining")
    require(re.fullmatch(r"[0-9]+", reset) and int(reset) > 0, "invalid rate-limit reset")

    for name in ("request_id", "generated_at", "duration"):
        meta[name] = "{dynamic}" if name == "request_id" else 0
    for name in ("request-id", "duration", "rate-limit-remaining", "rate-limit-reset"):
        headers["cursed-" + name] = ["{dynamic}"]
    if method == "OPTIONS":
        require(single("cursed-schema-url") == f"http://{authority}{SCHEMA}{path}", "invalid schema URL")
        headers["cursed-schema-url"] = [f"{{origin}}{SCHEMA}{path}"]

    # Only reframe the message. Preserve all stable headers, including unexpected ones.
    for name in ("connection", "keep-alive", "transfer-encoding", "content-length"):
        headers.pop(name, None)
    return json.dumps(body, sort_keys=True, ensure_ascii=False, allow_nan=False).encode()


class Adapter(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def do_GET(self):
        self.forward()

    def do_OPTIONS(self):
        self.forward()

    def forward(self):
        allowed = (*ROUTES, *(SCHEMA + route for route in ROUTES)) if self.command == "GET" else ROUTES
        if self.path not in allowed:
            self.send_error(404)
            return
        authority = f"127.0.0.1:{self.server.server_port}"
        incoming = {name: self.headers[name] for name in PREFLIGHT if name in self.headers}
        # The first request may trigger more cold imports after the socket starts listening.
        upstream = http.client.HTTPConnection("127.0.0.1", BACKEND_PORT, timeout=50)
        try:
            upstream.request(self.command, self.path, headers={"Host": authority, **incoming})
            response = upstream.getresponse()
            raw = response.read(1024 * 1024 + 1)
            require(len(raw) <= 1024 * 1024, "body exceeds 1 MiB")
            headers = {}
            for name, value in response.getheaders():
                headers.setdefault(name.lower(), []).append(value)
            if incoming:
                require(not any(k.startswith("access-control-") for k in headers), "expected discovery, not CORS")
            data = normalize(response.status, headers, raw, self.command, self.path, authority, self.server.seen)
        except (OSError, ValueError, OverflowError, http.client.HTTPException) as error:
            # Only our fixed validation messages may enter tool artifacts.
            reason = str(error) if isinstance(error, ValidationError) else "invalid backend response"
            self.send_error(502, reason)
            return
        finally:
            upstream.close()
        self.send_response_only(200)
        for name, values in headers.items():
            for value in values:
                self.send_header(name, value)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


def serve(kind):
    port = int(os.environ["PORT"])
    if kind == "python":
        command = [sys.executable, "-m", "uvicorn", "app.main:app", "--lifespan", "off",
                   "--host", "127.0.0.1", "--port", str(BACKEND_PORT)]
        cwd = "/parity-source"
    else:
        command, cwd = ["/parity-go"], "/tmp"
    env = dict(os.environ, HOST="127.0.0.1", PORT=str(BACKEND_PORT), PYTHONDONTWRITEBYTECODE="1")
    for name in ("ZEROHOME_APP_VERSION", "ZEROHOME_MYSQL_DSN"):
        env.pop(name, None)
    with subprocess.Popen(command, cwd=cwd, env=env) as backend:
        try:
            deadline = time.monotonic() + STARTUP
            while True:
                require(backend.poll() is None, "backend exited before listening")
                try:
                    with socket.create_connection(("127.0.0.1", BACKEND_PORT), timeout=0.2):
                        break
                except OSError:
                    require(time.monotonic() < deadline, "backend startup timed out")
                    time.sleep(0.1)
            with HTTPServer(("127.0.0.1", port), Adapter) as httpd:
                httpd.seen = set()
                httpd.serve_forever()
        finally:
            if backend.poll() is None:
                backend.terminate()


def experiment():
    cases = []
    for path in ROUTES:
        name = path.split("/")[-1]
        cases.extend([
            {"name": name, "method": "GET", "path": path},
            {"name": name + "-options", "method": "OPTIONS", "path": path},
            {"name": name + "-preflight", "method": "OPTIONS", "path": path, "headers": PREFLIGHT},
            {"name": name + "-schema", "method": "GET", "path": SCHEMA + path},
        ])
    with tempfile.TemporaryDirectory(prefix="zerohome-cases-") as temp:
        inputs = Path(temp, "inputs.jsonl")
        inputs.write_text("".join(json.dumps(case) + "\n" for case in cases), encoding="utf-8")
        print("Recording two runs of the pinned Python server; cold imports can take minutes", flush=True)
        rec = subprocess.run([TOOL, "app", "record", "--http", "--no-traps", "--inputs", str(inputs),
                              "--port", str(ADAPTER_PORT), "--ready", "GET /v1/health",
                              "--ready-timeout", str(STARTUP + 60), "--timeout", "60", "--json", temp,
                              "--", *ADAPTER, "python"], check=True, stdout=subprocess.PIPE)
        outcome = json.loads(rec.stdout)
        names = {case["name"] for case in cases}
        problems = {k: outcome[k] for k in ("noise", "unstable", "timed_out", "examples", "traps") if outcome[k]}
        require(outcome["cases"] == len(names) and set(outcome["recorded"]) == names and not problems,
                f"expected {len(names)} stable cases; recorded {outcome['cases']}: {problems}")
        root = Path(temp, "go/app-cases/http")
        for name in sorted(names):
            spec = (root / f"{name}.toml").read_text(encoding="utf-8")
            body = (root / f"{name}.body").read_text(encoding="utf-8")
            require("\nstatus = 200\n" in spec and "\noptional_headers = []\n" in spec,
                    f"{name}: expected a validated HTTP 200 recording with no optional headers")
            require("[..]" not in spec + body and "..." not in body.splitlines(),
                    f"{name}: recording contains tool wildcards")
        print(f"Recorded {len(names)} stable Python cases (no wildcards)", flush=True)
        subprocess.run([TOOL, "app", "replay", "--http", "--redact", temp, "--", *ADAPTER, "go"], check=True)


if __name__ == "__main__":
    try:
        if len(sys.argv) > 1:
            serve(sys.argv[1])
        else:
            experiment()
    except (ValueError, subprocess.CalledProcessError) as error:
        sys.exit(str(error))
