"""Fixed staging alias or private loopback port; no external URLs or redirects."""

import base64
import hmac
import http.client
import json
import sys
import time


class ProbeFailure(Exception):
    """An assertion with a safe diagnostic (never includes response data)."""


def require(condition, message):
    if not condition:
        raise ProbeFailure(message)


def request(method, path, status, code, *, payload=None, token=None, loopback_port=None):
    target = ("go-api", 8000) if loopback_port is None else ("127.0.0.1", loopback_port)
    connection = http.client.HTTPConnection(*target, timeout=5)
    headers = {"User-Agent": "zerohome-staging-smoke/1", "Accept": "application/json"}
    if payload is not None:
        headers["Content-Type"] = "application/json"
    if token is not None:
        headers["Authorization"] = f"Bearer {token}"
    try:
        connection.request(method, path, json.dumps(payload) if payload is not None else None, headers)
        response = connection.getresponse()
        require(response.status == status, f"{method} {path}: HTTP {response.status}, expected {status}")
        envelope = json.loads(response.read(256 * 1024))
        require(envelope.get("code") == code, f"{method} {path}: expected API code {code}")
        return envelope["data"]
    finally:
        connection.close()


def check_health():
    deadline = time.monotonic() + 40
    while True:
        try:
            health = request("GET", "/v1/health", 200, "000")
            break
        except (OSError, http.client.RemoteDisconnected):
            require(time.monotonic() < deadline, "Go health readiness timed out")
            time.sleep(1)
    require(health["status"] == "ok", "Go health payload mismatch")
    version = request("GET", "/v1/version", 200, "000")
    require(version["version"]["app"] == "staging-smoke", "Wrong Go instance/version marker")
    # The ordinary CLI's liveness endpoint remains green during a DB outage.
    # Readiness is a separate, empty HTTP response, not a Cursed envelope.
    connection = http.client.HTTPConnection("go-api", 8000, timeout=5)
    try:
        connection.request("GET", "/readyz")
        response = connection.getresponse()
        require(response.status == 200 and not response.read(1), "Go readiness check failed")
    finally:
        connection.close()
    print("PASS: Go HTTP health and staging version marker", flush=True)
    print("PASS: Go readiness returned empty HTTP 200", flush=True)


CREDENTIALS = {"email": "staging-smoke@example.test", "password": "staging-only-user-password"}


def login(send):
    return send("POST", "/v1/auth/login", 200, "014", payload={"data": {"credentials": CREDENTIALS}})["token"]


def create_sessions(send):
    user = {**CREDENTIALS, "name": "Stage", "surname": "Smoke"}
    registered = send("POST", "/v1/auth/register", 201, "039", payload={"data": {"user": user}})
    user_id = registered["user"]["id"]
    require(type(user_id) is int and user_id > 0, "Registration did not return a user ID")
    token = login(send)
    require(isinstance(token, str) and token and token != registered["token"], "Login did not issue a distinct session")
    path = f"/v1/users/{user_id}/sessions"
    send("GET", path, 401, "177")
    sessions = send("GET", path, 200, "000", token=token)["sessions"]
    require(isinstance(sessions, list) and len(sessions) == 2, "Expected two persisted sessions")
    return user_id, registered["token"], token


def main():
    check_health()
    user_id, registered_token, token = create_sessions(request)
    print("PASS: Go registration, login and protected MySQL-backed session read", flush=True)

    path = "/v1/webrtc/ice"
    request("GET", path, 401, "177")
    now = int(time.time())
    ice = request("GET", path, 200, "000", token=token)["ice"]
    require(ice["ttl"] == 60 and len(ice["ice_servers"]) == 2, "Unexpected ICE configuration")
    stun, turn = ice["ice_servers"]
    require(stun == {"urls": ["stun:turn:3478"]}, "Unexpected STUN fixture URI")
    require(turn["urls"] == ["turn:turn:3478?transport=udp"], "Unexpected TURN fixture URI")
    require(now + 60 <= int(turn["username"]) <= int(time.time()) + 60, "Wrong TURN expiry")
    expected = base64.b64encode(hmac.digest(b"staging-only-turn-key", turn["username"].encode(), "sha1"))
    require(hmac.compare_digest(turn["credential"].encode(), expected), "Wrong ICE credential signature")
    print("PASS: authenticated ICE config and fixture HMAC (no STUN/TURN traffic)", flush=True)

    request("POST", "/v1/auth/logout", 200, "034", token=token)
    request("GET", path, 401, "167", token=token)
    remaining = request("GET", f"/v1/users/{user_id}/sessions", 200, "000", token=registered_token)["sessions"]
    require(isinstance(remaining, list) and len(remaining) == 1, "Logout did not remove exactly one session")
    print("PASS: logout revoked only the login session", flush=True)


if __name__ == "__main__":
    try:
        main()
    except ProbeFailure as exc:
        sys.exit(f"FAIL: {exc}")
    except Exception as exc:
        sys.exit(f"FAIL: {type(exc).__name__} (response and credentials withheld)")
