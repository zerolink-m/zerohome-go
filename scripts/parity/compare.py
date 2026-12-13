#!/usr/bin/env python3
"""Compare the original and Go service routes over HTTP (stdlib only)."""

import argparse
import difflib
import http.client
import json
import math
import re
import sys
import uuid
from urllib.parse import urlsplit


ROUTES = ("/v1/health", "/v1/version")
SCHEMA_PREFIX = "/v1/_cursed/schema"
PREFLIGHT = {
    "Origin": "https://parity.invalid",
    "Access-Control-Request-Method": "GET",
    "Access-Control-Request-Headers": "authorization,content-type",
}
DYNAMIC_HEADERS = {
    "cursed-request-id", "cursed-duration", "cursed-rate-limit-remaining",
    "cursed-rate-limit-reset",
}


def origin(value):
    url = urlsplit(value)
    if (url.scheme not in ("http", "https") or not url.hostname or url.username is not None
            or url.path not in ("", "/") or url.query or url.fragment):
        raise argparse.ArgumentTypeError("expected an HTTP(S) origin with no credentials, path or query")
    try:
        url.port
    except ValueError as error:
        raise argparse.ArgumentTypeError(str(error)) from error
    return f"{url.scheme}://{url.netloc}"


def require(condition, message):
    if not condition:
        raise ValueError(message)


def capture(base, method, path, request_headers, seen_ids):
    url = urlsplit(base)
    connection_type = http.client.HTTPConnection if url.scheme == "http" else http.client.HTTPSConnection
    connection = connection_type(url.hostname, url.port, timeout=5)
    try:
        connection.request(method, path, headers={"Host": url.netloc, **request_headers})
        response = connection.getresponse()
        status = response.status
        headers = {}
        for name, value in response.getheaders():
            headers.setdefault(name.lower(), []).append(value)
        raw = response.read(1024 * 1024 + 1)
    finally:
        connection.close()

    require(status == 200, f"expected HTTP 200, received {status}: {raw[:400]!r}")
    require(len(raw) <= 1024 * 1024, "body exceeds 1 MiB")
    body = json.loads(raw)
    require(isinstance(body, dict) and body.get("code") == "000", "expected success envelope code 000")
    require("cursed-code" not in headers, "Cursed-Code leaked onto a JSON envelope")
    require(headers.get("content-type") == ["application/json"], "expected application/json")
    require(headers.get("cursed-version") == ["1.2"], "expected Cursed-Version 1.2")

    def single_header(name):
        values = headers.get(name, [])
        require(len(values) == 1 and values[0], f"expected one nonempty {name} header")
        return values[0]

    meta = body.get("metadata")
    require(isinstance(meta, dict), "missing metadata object")
    rid = single_header("cursed-request-id")
    parsed_id = uuid.UUID(rid)
    require(str(parsed_id) == rid and parsed_id.version == 4, "expected a canonical UUIDv4 request ID")
    require(meta.get("request_id") == rid, "metadata.request_id and Cursed-Request-Id differ")
    require(rid not in seen_ids, "request ID was reused")
    seen_ids.add(rid)
    require(meta.get("cursed_version") == "1.2", "expected metadata.cursed_version 1.2")
    generated_at = meta.get("generated_at")
    require(type(generated_at) is int and generated_at > 0, "invalid metadata.generated_at")
    duration = meta.get("duration")
    require(type(duration) in (float, int) and math.isfinite(duration) and duration >= 0,
            "invalid metadata.duration")
    require(re.fullmatch(r"[0-9]+\.[0-9]{3}", single_header("cursed-duration")),
            "expected Cursed-Duration in seconds with three decimal places")
    limit = single_header("cursed-rate-limit-limit")
    remaining = single_header("cursed-rate-limit-remaining")
    reset = single_header("cursed-rate-limit-reset")
    require(limit == "300" and single_header("cursed-rate-limit-policy") == "300;w=60", "unexpected rate policy")
    require(re.fullmatch(r"[0-9]+", remaining) and 0 <= int(remaining) < int(limit),
            "invalid rate-limit remaining")
    require(re.fullmatch(r"[0-9]+", reset) and int(reset) > 0, "invalid rate-limit reset")

    for name in ("request_id", "generated_at", "duration"):
        del meta[name]
    stable_headers = {
        k: v for k, v in headers.items() if k not in DYNAMIC_HEADERS and (
            k.startswith(("cursed-", "access-control-")) or
            k in ("allow", "cache-control", "content-type", "expires", "pragma", "vary")
        )
    }
    if method == "OPTIONS":
        require(stable_headers.get("cursed-schema-url") == [base + SCHEMA_PREFIX + path],
                f"invalid Cursed-Schema-Url: {stable_headers.get('cursed-schema-url')!r}")
        stable_headers["cursed-schema-url"] = ["{origin}" + SCHEMA_PREFIX + path]
        if request_headers:
            require(not any(k.startswith("access-control-") for k in stable_headers),
                    "expected CursedAPI discovery, not CORS middleware")
    return json.dumps({"status": status, "headers": stable_headers, "body": body},
                      ensure_ascii=False, sort_keys=True, indent=2, allow_nan=False).splitlines(keepends=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("python_origin", type=origin, help="pinned original test server origin")
    parser.add_argument("go_origin", type=origin, help="Go test server origin")
    parser.add_argument("--discovery", action="store_true", help="also compare OPTIONS, browser preflight, and schemas")
    args = parser.parse_args()
    if args.python_origin == args.go_origin:
        parser.error("original and Go origins must differ")

    cases = [("GET", route, {}) for route in ROUTES]
    if args.discovery:
        cases += [("OPTIONS", route, {}) for route in ROUTES]
        cases += [("OPTIONS", route, PREFLIGHT) for route in ROUTES]
        cases += [("GET", SCHEMA_PREFIX + route, {}) for route in ROUTES]

    servers = [("Python", args.python_origin, set()), ("Go", args.go_origin, set())]
    failed = 0
    for method, route, headers in cases:
        label = f"{method} {route}" + (" (browser preflight)" if headers else "")
        snapshots = []
        for name, base, seen in servers:
            try:
                snapshots.append(capture(base, method, route, headers, seen))
            except (OSError, ValueError, UnicodeError, http.client.HTTPException) as error:
                print(f"FAIL {label} [{name} at {base}]: {error}", file=sys.stderr)
        if len(snapshots) < 2:
            failed += 1
        elif snapshots[0] != snapshots[1]:
            failed += 1
            print(f"FAIL {label}", file=sys.stderr)
            diff = difflib.unified_diff(*snapshots, fromfile="Python", tofile="Go")
            print("".join(diff), file=sys.stderr)
        else:
            print(f"PASS {label}", flush=True)
    print(f"{len(cases) - failed}/{len(cases)} cases passed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
