"""Exercise the two real HTTP servers from inside the private Docker network."""

import argparse
import base64
from dataclasses import dataclass, field
import difflib
from email.message import Message
from email.utils import formatdate
import hashlib
import hmac
import http.client
import json
import math
from pathlib import Path
import re
import sys
import time
from urllib.parse import urlencode
import uuid


@dataclass(frozen=True)
class Case:
    name: str
    token: str | None = "owner"
    user: str = "10"
    status: int = 200
    code: str = "000"
    ids: tuple[int, ...] | None = None
    total: int | None = None
    query: dict = field(default_factory=dict)
    ua: str = "ParityBrowser/1"
    method: str = "GET"
    schema: bool = False
    discovers: bool | None = None


def cases():
    expr = base64.urlsafe_b64encode(b"id IN [102, 103] OR uid == 20").decode().rstrip("=")
    return [
        Case("missing Authorization", None, status=401, code="177"),
        Case("non-Bearer scheme", "Basic parity", status=401, code="167"),
        Case("malformed bearer", "Bearer short", status=401, code="167"),
        Case("unknown bearer digest", "unknown", status=401, code="167"),
        # Authenticate the expired bearer before a valid owner list can delete it.
        Case("expired bearer", "expired", status=401, code="170"),
        Case("expired bearer is now unknown", "expired", status=401, code="167"),
        Case("incompatible User-Agent revokes bearer", "mismatch", ua="DifferentBrowser/1", status=401, code="167"),
        Case("revoked bearer remains unknown with original User-Agent", "mismatch", status=401, code="167"),
        Case("owner list excludes expired and foreign sessions", ids=(101, 102, 103), total=3),
        Case("sorted page", ids=(102,), total=3, query={"sort_by": "id", "order": "desc", "limit": 1, "offset": 1}),
        Case("scoped filter, search and page", ids=(103,), total=2, query={
            "filter": expr, "search": "ParityMobile", "search_column": "ua",
            "search_method": "starts", "sort_by": "id", "order": "desc", "limit": 1,
        }),
        Case("owner cannot list another user", user="20", status=403, code="189", query={"filter": expr}),
        Case("other user sees only their own rows", "other", user="20", ids=(201,), total=1, ua="ParityMobile/4"),
        Case("admin can list the requested user", "admin", user="20", ids=(201,), total=1),
        Case("admin sees empty existing user", "admin", user="40", code="019", ids=(), total=0),
        Case("admin gets not found for nonexistent user", "admin", user="9999", status=404, code="215"),
        Case("invalid user id", user="not-an-int", status=422, code="269"),
        Case("private digest is not sortable", status=400, code="125", query={"sort_by": "token_hash"}),
        Case("oversized page", status=400, code="158", query={"limit": 256}),
    ]


def discovery_cases():
    return [
        Case("OPTIONS anonymous", None, method="OPTIONS", discovers=False),
        Case("OPTIONS invalid bearer", "unknown", status=401, code="167", method="OPTIONS", discovers=False),
        Case("OPTIONS owner", method="OPTIONS", discovers=True),
        Case("OPTIONS foreign user", user="20", method="OPTIONS", discovers=False),
        Case("OPTIONS admin", "admin", user="20", method="OPTIONS", discovers=True),
        Case("schema anonymous", None, status=401, code="177", schema=True),
        Case("schema invalid bearer", "unknown", status=401, code="167", schema=True),
        Case("schema owner", schema=True),
        Case("schema foreign user", user="20", status=404, code="215", schema=True),
        Case("schema admin", "admin", user="20", schema=True),
    ]


SCHEMA_PREFIX = "/v1/_cursed/schema"
FILTER_FIELDS = {"added_at", "id", "last_login", "last_seen", "uid", "updated_at"}
DISCOVERY_FUNCTIONS = (
    "GET.limit", "GET.offset", "GET.sort_by", "GET.order", "GET.search", "GET.search_method",
    "GET.search_column", "GET.filter", "GET.multi_search", "GET.pagination",
)
DYNAMIC_HEADERS = {"cursed-request-id", "cursed-duration", "cursed-rate-limit-reset", "cursed-rate-limit-remaining"}


class AssertionFailure(ValueError):
    pass


def require(condition, message):
    if not condition:
        raise AssertionFailure(message)


def request_json(host, method, path, authorization, ua, status, code, payload=None, ip=None):
    headers = {"User-Agent": ua, "Accept": "application/json", "Cursed-Version": "1.2"}
    if authorization is not None:
        headers["Authorization"] = authorization
    if ip is not None:
        headers["X-Real-IP"] = ip
    if payload is not None:
        payload = json.dumps(payload).encode()
        headers["Content-Type"] = "application/json"
    conn = http.client.HTTPConnection(host, 8000, timeout=5)
    try:
        conn.request(method, path, body=payload, headers=headers)
        resp = conn.getresponse()
        response_headers = {name.lower(): value for name, value in resp.getheaders()}
        raw = resp.read(1024 * 1024 + 1)
    finally:
        conn.close()

    require(len(raw) <= 1024 * 1024, "body exceeds 1 MiB")
    require(resp.status == status, f"expected HTTP {status}, got {resp.status}")
    require(response_headers.get("content-type") == "application/json", "expected application/json")
    require(response_headers.get("cursed-version") == "1.2", "expected Cursed-Version 1.2")
    require("cursed-code" not in response_headers, "unexpected Cursed-Code header on JSON envelope")
    if status == 401:
        require(response_headers.get("www-authenticate") == "Bearer", "expected WWW-Authenticate: Bearer")
    body = json.loads(raw)
    require(isinstance(body, dict), "expected a JSON object")
    actual_code = body.get("code")
    require(actual_code == code, f"expected code {code}, got "
            + (actual_code if isinstance(actual_code, str) and re.fullmatch(r"[0-9]{3}", actual_code)
               else "invalid code"))
    metadata = body["metadata"]
    require(isinstance(metadata, dict), "expected a metadata object")
    request_id = metadata.pop("request_id")
    require(isinstance(request_id, str) and str(uuid.UUID(request_id, version=4)) == request_id,
            "expected canonical UUIDv4 request ID")
    require(response_headers.get("cursed-request-id") == request_id, "request ID header/body differ")
    generated_at = metadata.pop("generated_at")
    require(type(generated_at) is int and generated_at > 0, "invalid generated_at")
    duration = metadata.pop("duration")
    require(type(duration) in (float, int) and math.isfinite(duration) and duration >= 0, "invalid duration")
    require(metadata.get("cursed_version") == "1.2", "expected metadata.cursed_version 1.2")
    return body, response_headers


def capture(host, case, fixture, schema_output=None):
    resource = f"/v1/users/{case.user}/sessions"
    path = SCHEMA_PREFIX + resource if case.schema else resource
    if case.query:
        path += "?" + urlencode(case.query)
    authorization = None
    if case.token is not None:
        token = fixture["tokens"].get(case.token)
        authorization = f"Bearer {token}" if token else case.token
    status = case.status
    body, response_headers = request_json(host, case.method, path, authorization, case.ua, status, case.code)
    if case.ids is not None:
        data = body["data"]
        expected = [fixture["sessions"][str(sid)] for sid in case.ids]
        require(data.get("sessions") == expected, f"unexpected public session rows: {data.get('sessions')!r}")
        settings = data["settings"]
        require(settings.get("total") == case.total, f"unexpected scoped total: {settings!r}")
        for key, value in case.query.items():
            require(settings.get(key) == value, f"unexpected {key} echo: {settings!r}")
    snapshot = body
    if case.schema or case.method == "OPTIONS":
        stable = {name: value for name, value in response_headers.items()
                  if name not in DYNAMIC_HEADERS and (name.startswith("cursed-") or name in {
                      "allow", "cache-control", "content-type", "expires", "pragma", "vary", "www-authenticate",
                  })}
        schema_url = stable.get("cursed-schema-url")
        if case.method == "OPTIONS":
            target = SCHEMA_PREFIX + resource
            if case.discovers:
                require(schema_url == f"http://{host}:8000{target}", f"wrong discovery URL: {schema_url!r}")
                stable["cursed-schema-url"] = "{origin}" + target
            else:
                require(schema_url is None, "unauthorized response advertised a protected schema")
            if status == 200:
                methods = ["GET", "OPTIONS"] if case.discovers else ["OPTIONS"]
                functions = list(DISCOVERY_FUNCTIONS) if case.discovers else []
                expected = {"path": resource, "methods": methods, "supported_functions": functions}
                require(body["data"] == {"endpoint": expected}, f"unexpected discovery data: {body['data']!r}")
                require(stable.get("allow") == ", ".join(methods), "wrong Allow header")
                require(stable.get("cursed-supported-functions") == (",".join(functions) or "none"),
                        "wrong discovery capabilities")
        elif status == 200:
            schema = body["data"]["schema"]
            require(schema["path_template"] == "/v1/users/{user_id}/sessions", "wrong schema path template")
            require(set(schema["methods"]) == {"GET"}, "unexpected methods in protected schema")
            fields = schema["methods"]["GET"]["query"]["filter"]["fields"]
            require(set(fields) == FILTER_FIELDS, "wrong schema filter fields")
            if schema_output is not None and case.name == "schema owner":
                schema_output.write_text(json.dumps(body["data"], ensure_ascii=False, indent=2) + "\n")
        snapshot = {"status": status, "headers": stable, "body": body}
    return dump_snapshot(snapshot)


def dump_snapshot(snapshot):
    return json.dumps(snapshot, ensure_ascii=False, sort_keys=True, indent=2, allow_nan=False).splitlines(keepends=True)


class ParityClient:
    """One server and its own schema; track validated HTTP snapshots in request order."""

    def __init__(self, host, db, ip, ua):
        self.host = host
        self.db = db
        self.ip = ip
        self.ua = ua
        self.snapshots = {}
        self.issued = set()
        self.times = ()
        self.step = "setup"

    def rows(self, sql, *params):
        with self.db.cursor() as cursor:
            cursor.execute(sql, params)
            return cursor.fetchall()

    def sessions(self, uid):
        return self.rows("SELECT id,uid,ua,ip,last_login,last_seen,updated_at,added_at,token_hash "
                         "FROM sessions WHERE uid=%s ORDER BY id", uid)

    def call(self, step, path, status, code, *, token=None, payload=None, method="POST", ua=None):
        self.step = step
        start = int(time.time())
        body, headers = request_json(self.host, method, path, None if token is None else f"Bearer {token}",
                                     self.ua if ua is None else ua, status, code, payload, self.ip)
        self.times = (start, int(time.time()))
        stable = {key: headers[key] for key in ("cache-control", "pragma", "expires", "www-authenticate")
                  if key in headers}
        require("no-store" in stable.get("cache-control", ""), "response must not be cached")
        self.snapshots[step] = {"status": status, "headers": stable, "body": body}
        return body["data"]


class Lifecycle(ParityClient):
    def auth(self, step, route, status, code, **kwargs):
        return self.call(step, f"/v1/auth/{route}", status, code, **kwargs)

    def bearer(self, data, *other_keys):
        require(set(data) == {"token", *other_keys}, "wrong token response fields")
        token = data["token"]
        require(isinstance(token, str) and re.fullmatch(r"[A-Za-z0-9_-]{43}", token) is not None,
                "expected an opaque 43-character base64url bearer")
        decoded = base64.urlsafe_b64decode(token + "=")
        require(len(decoded) == 32 and base64.urlsafe_b64encode(decoded).decode() == token + "=",
                "noncanonical bearer encoding")
        require(token not in self.issued, "bearer was reused")
        self.issued.add(token)
        data["token"] = "{bearer}"
        return token

    def stored_bearer(self, uid, token, *, original=None):
        digest = hashlib.sha256(token.encode()).hexdigest()
        rows = [row for row in self.sessions(uid) if row[-1] == digest]
        require(len(rows) == 1, "exactly one row must contain the SHA-256 digest (not the raw bearer)")
        sid, actual_uid, ua, ip, last_login, last_seen, updated_at, added_at, _ = rows[0]
        require(type(sid) is int and sid > 0 and actual_uid == uid, "wrong stored session identity")
        require(ua == self.ua and ip == self.ip, "wrong stored User-Agent or IP")
        lo, hi = self.times
        require(lo <= last_login <= hi and last_login == last_seen == updated_at, "wrong session timestamps")
        if original is None:
            require(added_at == last_login, "session creation timestamps must agree")
        else:
            require((sid, added_at) == (original[0], original[7]), "refresh changed the session ID or creation time")
        return sid

    def protected(self, step, uid, token, status=200, code="000"):
        data = self.call(step, f"/v1/users/{uid}/sessions", status, code, token=token, method="GET")
        if status != 200:
            return
        names = ("id", "uid", "ua", "ip", "last_login", "last_seen", "updated_at", "added_at")
        rows = self.sessions(uid)
        require(data.get("sessions") == [dict(zip(names, row[:-1])) for row in rows],
                "public session list does not match stored public fields")
        require(data["settings"]["total"] == len(rows), "wrong lifecycle list total")
        for row in data["sessions"]:
            row["id"], row["uid"] = "{session_id}", "{user_id}"
            for key in names[4:]:
                row[key] = "{stored_timestamp}"

    def revoke(self, label, uid, sid, token):
        data = self.auth(f"{label}: logout", "logout", 200, "034", token=token)
        require(data == {"session": {"id": sid}}, "logout did not return the revoked session ID")
        data["session"]["id"] = "{session_id}"
        require(all(row[0] != sid for row in self.sessions(uid)), "revoked session remains in MySQL")
        self.protected(f"{label}: revoked bearer cannot authenticate", uid, token, 401, "167")


def login_flow(client, fixture):
    uid = 50
    credentials = fixture["credentials"]
    for label, bad in (
        ("wrong password", {**credentials, "password": "wrong"}),
        ("unknown email", {**credentials, "email": "missing@example.com"}),
    ):
        client.auth(f"login: {label}", "login", 400, "113", payload={"data": {"credentials": bad}})
        require(not client.sessions(uid), "bad login created a session")
    client.auth("login: credentials envelope is required", "login", 422, "269", payload={"data": {}})
    require(not client.sessions(uid), "invalid login created a session")
    data = client.auth("login: accepts credentials and normalizes email", "login", 200, "014",
                       payload={"data": {"credentials": {**credentials, "email": credentials["email"].upper()}}})
    token = client.bearer(data)
    sid = client.stored_bearer(uid, token)
    require(len(client.sessions(uid)) == 1, "successful login must create exactly one session")
    client.protected("login: issued bearer authenticates", uid, token)
    client.auth("logout: missing bearer", "logout", 401, "177")
    require(len(client.sessions(uid)) == 1, "unauthenticated logout removed a session")
    client.revoke("login", uid, sid, token)
    client.auth("logout: revoked bearer", "logout", 401, "167", token=token)


def refresh_flow(client, fixture):
    uid = 60
    tokens = fixture["tokens"]
    token = tokens["legacy"]
    client.protected("refresh: legacy token is not an opaque bearer", uid, token, 401, "167")
    original = client.sessions(uid)
    require(tuple((row[0], row[-1]) for row in original) == ((401, None), (402, None), (403, None), (404, None)),
            "legacy fixture sessions must start with NULL bearer digests")
    for key, status, code in (
        (None, 401, "177"), ("unknown", 400, "139"),
        ("legacy-wrong-signature", 401, "172"), ("legacy-wrong-algorithm", 401, "174"),
        ("legacy-expired-jwt", 401, "170"), ("legacy-wrong-user", 401, "167"),
    ):
        client.auth(f"refresh: {key or 'missing bearer'}", "new-refresh", status, code, token=tokens.get(key))
        require(client.sessions(uid) == original, "rejected token modified a stored session")
    client.auth("refresh: idle legacy row expires", "new-refresh", 401, "170", token=tokens["legacy-idle"])
    require(client.sessions(uid) == (original[0], *original[2:]), "legacy idle expiry should delete only session 402")
    client.auth("refresh: incompatible User-Agent revokes legacy row", "new-refresh", 401, "167",
                token=tokens["legacy-mismatch"], ua="DifferentBrowser/1")
    require(client.sessions(uid) == (original[0], original[3]), "legacy UA mismatch should delete only session 403")
    data = client.auth("refresh: converts a legacy JWT with a compatible User-Agent", "new-refresh", 200, "036",
                       token=token)
    opaque = client.bearer(data)
    sid = client.stored_bearer(uid, opaque, original=original[0])
    converted = client.sessions(uid)
    require(len(converted) == 2 and converted[-1] == original[3], "conversion modified an unrelated session")
    client.auth("refresh: cannot exchange the same JWT twice", "new-refresh", 401, "167", token=token)
    require(client.sessions(uid) == converted, "replayed refresh modified a stored session")
    client.protected("refresh: issued bearer authenticates", uid, opaque)
    client.revoke("refresh", uid, sid, opaque)
    require(client.sessions(uid) == (original[3],), "logout removed an unrelated legacy session")


def register_flow(client, fixture):
    email = "registration@example.com"
    password = fixture["credentials"]["password"]
    user = {"email": email.upper(), "password": password, "name": "Registered", "surname": "Fixture"}
    data = client.auth("register: creates account and issues bearer", "register", 201, "039", payload={"data": {"user": user}})
    token = client.bearer(data, "user")
    uid = data["user"]["id"]
    require(type(uid) is int and uid > 0 and data["user"] == {"id": uid}, "wrong registration user data")
    data["user"]["id"] = "{user_id}"
    accounts = client.rows("SELECT id,email,name,surname,role,password,added_at,updated_at FROM users WHERE email=%s", email)
    require(len(accounts) == 1 and accounts[0][:5] == (uid, email, user["name"], user["surname"], "user"),
            "wrong registered user fields")
    hashed, added, updated = accounts[0][5:]
    lo, hi = client.times
    require(isinstance(hashed, str) and hashed.startswith("$argon2id$") and hashed != password,
            "registered password was not stored as Argon2id")
    require(lo <= added <= hi and added == updated, "wrong registered account timestamps")
    sid = client.stored_bearer(uid, token)
    sessions = client.sessions(uid)
    require(len(sessions) == 1, "registration must create exactly one session")
    client.protected("register: issued bearer authenticates", uid, token)
    client.auth("register: duplicate email", "register", 400, "115", payload={"data": {"user": {**user, "email": email}}})
    require(client.rows("SELECT id,password FROM users WHERE email=%s", email) == ((uid, hashed),)
            and client.sessions(uid) == sessions, "duplicate registration modified the account or its sessions")
    client.revoke("register", uid, sid, token)
    data = client.auth("register: registered credentials can log in", "login", 200, "014",
                       payload={"data": {"credentials": {"email": email, "password": password}}})
    login_token = client.bearer(data)
    second_sid = client.stored_bearer(uid, login_token)
    require(second_sid != sid and len(client.sessions(uid)) == 1, "login must create a distinct session")
    client.revoke("registered user's login", uid, second_sid, login_token)


class AdminParityClient(ParityClient):
    def user_rows(self, where, *params):
        rows = self.rows("SELECT id,name,surname,email,role,COALESCE(allow_record,0),"
                         "COALESCE(allow_tuya_local,0),local_connections_allowed,motion_detection_allowed,"
                         "push,push_metadata,added_at,updated_at,password FROM users " + where + " ORDER BY id", *params)
        fields = ("id", "name", "surname", "email", "role", "allow_record", "allow_tuya_local",
                  "local_connections_allowed", "motion_detection_allowed", "push", "push_metadata",
                  "added_at", "updated_at", "password")
        result = []
        for row in rows:
            record = dict(zip(fields, row))
            record["local_connections_allowed"] = bool(record["local_connections_allowed"])
            if record["push_metadata"] is not None:
                record["push_metadata"] = json.loads(record["push_metadata"])
            result.append(record)
        return result

    def user(self, email):
        rows = self.user_rows("WHERE email=%s", email)
        require(len(rows) == 1, "expected one persisted user")
        return rows[0]

    def api(self, step, method, path, status=200, code="000", *, who="admin", payload=None, data=None,
            partial=None, query=None):
        if data is not None:
            payload = {"data": data}
            if partial is not None:
                payload["options"] = {"partial_allowed": partial}
        if query:
            path += "?" + urlencode(query)
        return self.call(step, "/v1" + path, status, code, token=self.tokens.get(who),
                         payload=payload, method=method)

    def profile(self, actual, stored, *, generated=False, edited=False):
        expected = {key: value for key, value in stored.items() if key != "password"}
        require(actual == expected, "public profile does not match stored public fields")
        lo, hi = self.times
        if generated or edited:
            require(lo <= stored["updated_at"] <= hi, "wrong user update timestamp")
            actual["updated_at"] = "{stored_timestamp}"
        if generated:
            require(type(stored["id"]) is int and stored["id"] > 60, "invalid generated user ID")
            require(stored["added_at"] == stored["updated_at"], "new account timestamps differ")
            require(not self.sessions(stored["id"]), "admin create unexpectedly started a session")
            actual["id"] = "{user_id}"
            actual["added_at"] = "{stored_timestamp}"

    def password(self, stored, cleartext):
        from argon2 import PasswordHasher
        from argon2.exceptions import InvalidHashError, VerificationError

        hashed = stored["password"]
        require(isinstance(hashed, str) and hashed.startswith("$argon2id$"), "stored password is not Argon2id")
        try:
            require(PasswordHasher().verify(hashed, cleartext), "stored password did not verify")
        except (InvalidHashError, VerificationError):
            raise ValueError("stored password did not verify") from None

    def listed(self, step, path, key, expected, total, *, query, who="admin"):
        data = self.api(step, "GET", path, code="000" if expected else "019", who=who, query=query)
        require(data[key] == expected, "listed rows do not match expected public fields")
        require(data["settings"]["total"] == total, "unexpected list total")
        for key, value in query.items():
            require(data["settings"][key] == value, f"unexpected {key} setting echo")


def user_list_flow(client, fixture):
    client.tokens = fixture["tokens"]
    path = "/users"
    client.api("users list: missing bearer", "GET", path, 401, "177", who=None)
    client.api("users list: unknown bearer", "GET", path, 401, "167", who="unknown")
    initial = client.user_rows("WHERE id BETWEEN 10 AND 60")
    require([row["id"] for row in initial] == [10, 20, 30, 40, 50, 60], "unexpected fixture users")
    public = {row["id"]: {key: value for key, value in row.items() if key != "password"} for row in initial}
    client.listed("users list: admin can page all users", path, "users", [public[50], public[40]], 6,
                  query={"sort_by": "id", "order": "desc", "limit": 2, "offset": 1})
    client.listed("users list: user is scoped to self", path, "users", [public[10]], 1,
                  query={"sort_by": "id"}, who="owner")
    expr = base64.urlsafe_b64encode(b"id IN [10, 20, 40]").decode().rstrip("=")
    client.api("users list: advanced filter unsupported", "GET", path, 400, "153", query={"filter": expr})
    client.listed("users list: admin can search by name", path, "users", [public[20]], 1,
                  query={"search": "Other", "search_column": "name", "search_method": "starts", "sort_by": "id"})
    client.listed("users list: search cannot escape self scope", path, "users", [], 0,
                  query={"search": "Other", "search_column": "name", "search_method": "starts"}, who="owner")
    client.api("users list: password is not sortable", "GET", path, 400, "125", query={"sort_by": "password"})


def user_write_flow(client, fixture):
    client.tokens = fixture["tokens"]
    password = fixture["credentials"]["password"]
    email = "admin-created@example.com"
    new_user = {"name": "Created", "surname": "Fixture", "email": email.upper(), "password": password}
    initial = client.user_rows("")
    sessions = client.rows("SELECT id,uid,token_hash FROM sessions ORDER BY id")
    client.api("user create: non-admin denied", "POST", "/users", 403, "186", who="owner", data={"user": new_user})
    client.api("user create: missing user envelope", "POST", "/users", 422, "269", data={})
    require(client.user_rows("") == initial, "rejected create modified stored users")
    data = client.api("user create: normalized email and default permissions", "POST", "/users", 201, "039",
                      data={"user": new_user})
    stored = client.user(email)
    require((stored["email"], stored["name"], stored["surname"], stored["role"], stored["allow_record"],
             stored["allow_tuya_local"], stored["local_connections_allowed"], stored["motion_detection_allowed"],
             stored["push"], stored["push_metadata"]) == (email, "Created", "Fixture", "user", 0, 0, False, 0, None, None),
            "incorrect persisted new user defaults or identity")
    client.profile(data["user"], stored, generated=True)
    client.password(stored, password)
    client.api("user create: duplicate email", "POST", "/users", 400, "115", data={"user": new_user})
    require(client.user(email) == stored, "duplicate create changed stored user")

    owner_path = "/users/10"
    owner_email = "owner@parity.invalid"
    owner = client.user(owner_email)
    client.api("user patch: foreign user denied", "PATCH", "/users/20", 403, "189", who="owner",
               data={"user": {"name": "Denied"}})
    client.api("user patch: missing target", "PATCH", "/users/9999", 404, "215", data={"user": {"name": "Missing"}})
    client.api("user patch: duplicate email rolls back other fields", "PATCH", owner_path, 400, "115",
               data={"user": {"email": email.upper(), "name": "Must not persist"}})
    require(client.user(owner_email) == owner, "rejected patch modified the owner")
    data = client.api("user patch: owner cannot elevate permissions", "PATCH", owner_path, 200, "007", who="owner",
                      data={"user": {"role": "admin", "allow_record": 1, "local_connections_allowed": True}})
    client.profile(data["user"], owner)
    require(client.user(owner_email) == owner, "ignored fields modified the owner")
    warning = "Fields ignored (admin only): role, allow_record, local_connections_allowed"
    require(client.snapshots[client.step]["body"]["metadata"].get("warnings") == [warning], "missing ignored-fields warning")
    data = client.api("user patch: owner changes name and password", "PATCH", owner_path, 200, "002", who="owner",
                      data={"user": {"name": "Updated owner", "password": password}})
    updated = client.user(owner_email)
    require(updated == {**owner, "name": "Updated owner", "password": updated["password"],
                        "updated_at": updated["updated_at"]}, "wrong persisted owner changes")
    client.profile(data["user"], updated, edited=True)
    client.password(updated, password)
    data = client.api("user patch: admin can change permissions", "PATCH", f"/users/{stored['id']}", 200, "002",
                      data={"user": {"role": "admin", "allow_record": 1, "allow_tuya_local": 1,
                                      "local_connections_allowed": True}})
    new = client.user(email)
    require(new == {**stored, "role": "admin", "allow_record": 1, "allow_tuya_local": 1,
                    "local_connections_allowed": True, "updated_at": new["updated_at"]}, "wrong persisted permission changes")
    client.profile(data["user"], new, edited=True)
    # The creation time and ID were validated on create; normalize them again on patch.
    data["user"]["id"], data["user"]["added_at"] = "{user_id}", "{stored_timestamp}"
    require(client.user_rows("") == [updated, *initial[1:], new], "single user writes affected other users")
    require(client.rows("SELECT id,uid,token_hash FROM sessions ORDER BY id") == sessions,
            "user writes modified stored session identities or digests")


def bulk_user_flow(client, fixture):
    client.tokens = fixture["tokens"]
    password = fixture["credentials"]["password"]
    new_email = "bulk-created@example.com"
    new_user = {"name": "Bulk", "surname": "Fixture", "email": new_email, "password": password}
    duplicate = {**new_user, "email": "lifecycle@example.com"}
    initial = client.user_rows("")
    sessions = client.rows("SELECT id,uid,token_hash FROM sessions ORDER BY id")
    client.api("bulk create: duplicate rolls back entire batch", "POST", "/users/bulk", 400, "115",
               data={"users": [new_user, duplicate]})
    require(client.user_rows("") == initial, "atomic create left stored changes")
    data = client.api("bulk create: partial success and duplicate index", "POST", "/users/bulk", 201, "041",
                      data={"users": [new_user, duplicate]}, partial=True, query={"partial_allowed": "false"})
    result = data["users"]
    require(len(result["succeeded"]) == 1 and [item["id"] for item in result["failed"]] == [1],
            "wrong bulk create success count or failure index")
    stored = client.user(new_email)
    require(stored["name"] == new_user["name"] and stored["surname"] == new_user["surname"] and stored["role"] == "user",
            "wrong persisted bulk account")
    client.profile(result["succeeded"][0], stored, generated=True)
    client.password(stored, password)
    require(client.user_rows("") == [*initial, stored], "partial create affected other users")

    before = client.user_rows("")
    edits = {"users": [{"surname": "Bulk patched"}, {"surname": "Must not apply"}]}
    client.api("bulk patch: missing target rolls back entire batch", "PATCH", "/users/bulk/20,9999", 404, "215", data=edits)
    require(client.user_rows("") == before, "atomic patch left stored changes")
    data = client.api("bulk patch: partial success and missing target ID", "PATCH", "/users/bulk/20,9999", 200, "004",
                      data=edits, query={"partial_allowed": "true"})
    result = data["users"]
    require(len(result["succeeded"]) == 1 and [item["id"] for item in result["failed"]] == [9999],
            "wrong bulk patch success count or failure ID")
    updated = client.user("other@example.com")
    for i, record in enumerate(before):
        if record["id"] == 20:
            require(updated == {**record, "surname": "Bulk patched", "updated_at": updated["updated_at"]},
                    "wrong stored bulk patch fields")
            before[i] = updated
    client.profile(result["succeeded"][0], updated, edited=True)
    require(client.user_rows("") == before, "partial patch affected other users")
    require(client.rows("SELECT id,uid,token_hash FROM sessions ORDER BY id") == sessions,
            "bulk writes modified stored session identities or digests")


def runtime_read_flow(client, fixture):
    client.tokens = fixture["tokens"]
    node_id = "parity-node-a"
    node_path = f"/nodes/{node_id}"
    settings = {"NODE_ADDRESS": "192.0.2.80", "WEBRTC_UDP_PORT_MIN": 50000}
    capabilities = {"hls": {"supported": True, "enabled": False, "capacity": None}}
    node = {"node_id": node_id, "address": "192.0.2.80", "started_at": 1700000000, "heartbeat_at": 1700000001,
            "version": "parity-1", "settings": settings, "capabilities": capabilities}
    global_path = "/global_settings"

    def metadata():
        snapshot = client.snapshots[client.step]
        require(snapshot["body"]["metadata"].get("revision") == 7, "runtime settings revision is not persisted revision")
        require(snapshot["headers"].get("cache-control") == "private, no-store", "wrong settings cache policy")

    for path in (global_path, global_path + "/JWT_ALGORITHM", "/nodes", node_path,
                 node_path + "/node_settings", node_path + "/node_capabilities"):
        client.api(f"GET {path}: anonymous denied", "GET", path, 401, "177", who=None)
        client.api(f"GET {path}: non-admin denied", "GET", path, 403, "186", who="owner")
    for path in (global_path + "/PARITY_UNRECOGNIZED_SETTING", "/nodes/missing-node",
                 "/nodes/missing-node/node_settings", "/nodes/missing-node/node_capabilities"):
        client.api(f"GET {path}: not found", "GET", path, 404, "215")

    names = {"JWT_ALGORITHM": "HS256", "SESSION_CLEANUP_ENABLED": False}
    for key, value in names.items():
        data = client.api(f"runtime settings: get {key}", "GET", f"{global_path}/{key}")
        require(data == {"global_setting": {"key": key, "value": value}}, "wrong persisted global setting")
        metadata()
    client.listed("runtime settings: search and page global values", global_path, "global_settings",
                  [{"key": "JWT_ALGORITHM", "value": "HS256"}], 1,
                  query={"search": "JWT_ALGORITHM", "search_column": "key", "search_method": "exactly",
                         "sort_by": "key", "limit": 1})
    metadata()

    python_baseline = client.host == "127.0.0.1"
    unknown_key = "PARITY_UNRECOGNIZED_SETTING"
    expected = [{"key": unknown_key, "value": "parity-unknown-setting"}] if python_baseline else []
    client.listed("runtime settings: list unknown key (known allowlist difference)", global_path, "global_settings",
                  expected, len(expected), query={"search": unknown_key, "search_column": "key", "search_method": "exactly"})
    metadata()
    body = client.snapshots[client.step]["body"]
    # The per-server Cursed code, row and count were already checked above.
    del body["code"], body["code_detail"], body["data"]["global_settings"], body["data"]["settings"]["total"]

    secret_key = "JWT_SECRET_SESSION"
    secret_query = {"search": secret_key, "search_column": "key", "search_method": "exactly"}
    for path, query in ((f"{global_path}/{secret_key}", None), (global_path, secret_query)):
        case = "list" if query else "get"
        data = client.api(f"runtime settings: {case} synthetic secret (known redaction difference)", "GET", path, query=query)
        if query:
            require(data["settings"]["total"] == 1 and len(data["global_settings"]) == 1, "wrong secret list count")
            setting = data["global_settings"][0]
        else:
            setting = data["global_setting"]
        expected = fixture["settings_secret"] if python_baseline else {"configured": True}
        require(setting == {"key": secret_key, "value": expected}, "synthetic secret did not follow expected redaction policy")
        setting["value"] = "{checked_sensitive_setting}"
        metadata()

    client.listed("runtime settings: search and page nodes", "/nodes", "nodes", [node], 1,
                  query={"search": "parity-node-", "search_column": "node_id", "search_method": "starts",
                         "sort_by": "node_id", "limit": 1})
    for resource, path, value in (("node", node_path, node),
                                  ("node_settings", node_path + "/node_settings", settings),
                                  ("node_capabilities", node_path + "/node_capabilities", capabilities)):
        data = client.api(f"runtime settings: read {resource}", "GET", path)
        require(data == {resource: value}, "wrong persisted node data")
        if resource != "node":
            metadata()
    require(client.rows("SELECT revision,updated_at FROM system_settings WHERE id=1") == ((7, 1700000000),),
            "runtime reads changed the revision")


def runtime_write_flow(client, fixture):
    client.tokens = fixture["tokens"]
    global_path = "/global_settings"
    node_path = "/nodes/parity-node-a/node_capabilities"
    global_changes = {
        "MOTION_DETECTION_ENABLED": (False, True),
        "MOTION_DEBUG_LOG": (False, True),
        "MOTION_COOLDOWN_SECONDS": (0, 9),
        "NOTIFY_JOB_RETENTION_DAYS": (7, 11),
    }

    def read_revision():
        rows = client.rows("SELECT revision,updated_at FROM system_settings WHERE id=1")
        require(len(rows) == 1, "expected one persisted runtime revision")
        return rows[0]

    def stored_global(key):
        rows = client.rows("SELECT value FROM global_settings WHERE `key`=%s", key)
        require(len(rows) == 1, "expected one persisted global setting")
        return json.loads(rows[0][0])

    def same_json(actual, expected, message):
        require(dump_snapshot(actual) == dump_snapshot(expected), message)

    def patch_global(step, key, value, status=200, code="002", who="admin"):
        return client.api(step, "PATCH", f"{global_path}/{key}", status, code, who=who,
                          data={"global_setting": {"value": value}})

    def patch_capability(step, policy, status=200, code="002", *, who="admin", path=node_path):
        return client.api(step, "PATCH", path, status, code, who=who, data={"node_capabilities": policy})

    def check_meta(revision, *, updated=False, private=True):
        snapshot = client.snapshots[client.step]
        meta = snapshot["body"]["metadata"]
        require(type(meta.get("revision")) is int and meta["revision"] == revision, "wrong response revision")
        if updated:
            require(meta.get("restart_required") is True, "missing restart-required marker")
            stored_revision, changed_at = read_revision()
            lo, hi = client.times
            require(stored_revision == revision and lo <= changed_at <= hi, "wrong persisted revision or timestamp")
        else:
            require("restart_required" not in meta, "unexpected restart-required marker on read")
        if private:
            require(snapshot["headers"].get("cache-control") == "private, no-store", "wrong settings cache policy")

    def capability_row():
        return client.rows("SELECT supported,enabled,capacity FROM node_capabilities WHERE node_id=%s AND capability=%s",
                           "parity-node-a", "hls")

    baseline_revision = (7, 1700000000)
    require(read_revision() == baseline_revision, "wrong initial revision")
    for key, (before, _) in global_changes.items():
        same_json(stored_global(key), before, "wrong initial global setting")
    require(capability_row() == ((1, 0, None),), "wrong initial capability")
    policy = {"hls": {"enabled": True, "capacity": 3}}
    key = "MOTION_DETECTION_ENABLED"
    patch_global("global patch: missing bearer", key, True, 401, "177", who=None)
    patch_global("global patch: non-admin denied", key, True, 403, "186", who="owner")
    patch_global("global patch: negative cooldown rejected", "MOTION_COOLDOWN_SECONDS", -1, 422, "269")
    patch_global("global patch: unknown key rejected", "PARITY_UNRECOGNIZED_SETTING", False, 404, "215")
    require(read_revision() == baseline_revision, "rejected global write changed the revision")
    for key, (before, _) in global_changes.items():
        same_json(stored_global(key), before, "rejected global write changed a value")

    revision = baseline_revision[0]
    for key, (_, value) in global_changes.items():
        expected = {"global_setting": {"key": key, "value": value}}
        data = patch_global(f"global patch: change {key}", key, value)
        revision += 1
        same_json(data, expected, "wrong global PATCH response")
        check_meta(revision, updated=True)
        same_json(stored_global(key), value, "wrong persisted patched global value")
        data = client.api(f"global patch: read back {key}", "GET", f"{global_path}/{key}")
        same_json(data, expected, "global read-after-write did not return persisted value")
        check_meta(revision)

    before_node = read_revision()
    patch_capability("capability patch: non-admin denied", policy, 403, "186", who="owner")
    patch_capability("capability patch: missing node", policy, 404, "215", path="/nodes/missing-node/node_capabilities")
    patch_capability("capability patch: unknown capability", {"parity-missing": {"enabled": True}}, 422, "295")
    patch_capability("capability patch: invalid capacity rolls back enabled", {"hls": {"enabled": True, "capacity": -1}},
                     422, "269")
    require(read_revision() == before_node and capability_row() == ((1, 0, None),), "rejected node write changed state")
    expected = {"node_capabilities": {"hls": {"supported": True, "enabled": True, "capacity": 3}}}
    data = patch_capability("capability patch: change enabled and capacity", policy)
    revision += 1
    same_json(data, expected, "node capability PATCH did not return persisted policy")
    check_meta(revision, updated=True, private=False)
    require(capability_row() == ((1, 1, 3),), "node capability change did not persist")
    data = client.api("capability patch: read back stored policy", "GET", node_path)
    same_json(data, expected, "node capability read-after-write did not return persisted policy")
    check_meta(revision)

    # The Go implementation intentionally limits which global settings can be changed.
    # Use a harmless synthetic value and verify the actual unsupported-key response/state independently.
    before_unsupported = read_revision()
    step = "global patch: known setting outside Go write allowlist (intentional difference)"
    if client.host == "127.0.0.1":
        data = patch_global(step, "HLS_ENABLED", True)
        same_json(data, {"global_setting": {"key": "HLS_ENABLED", "value": True}}, "wrong Python PATCH response")
        check_meta(revision + 1, updated=True)
        same_json(stored_global("HLS_ENABLED"), True, "Python failed to persist unrestricted write")
    else:
        patch_global(step, "HLS_ENABLED", True, 422, "269")
        error = client.snapshots[step]["body"]["error"]
        require(error["fields"]["value"]["error"] == "this setting is read-only on this backend",
                "Go did not reject HLS_ENABLED as read-only")
        require(read_revision() == before_unsupported, "rejected write changed revision")
        same_json(stored_global("HLS_ENABLED"), False, "rejected write changed HLS_ENABLED")
    client.snapshots[step] = {"checked": "intentional write allowlist difference"}


class FixtureAccountClient(ParityClient):
    def resource(self, step, method, path, *, account="owner", status=200, code="000", key=None, value=None):
        payload = {"data": {key: value}} if key is not None else None
        return self.call(step, "/v1" + path, status, code, method=method,
                         token=self.tokens[account] if account is not None else None, payload=payload,
                         ua="ParityMobile/4" if account == "other" else None)


def favorites_flow(client, fixture):
    client.tokens = fixture["tokens"]
    call = client.resource
    path = "/favorites"
    call("favorites: anonymous denied", "GET", path, account=None, status=401, code="177")
    require(call("favorites: initially empty", "GET", path) == {"favorites": []}, "owner list not empty")

    def add(step, device_id, **kwargs):
        return call(f"favorites: {step}", "POST", path, key="favorite",
                    value={"device_type": "cams", "device_id": device_id}, **kwargs)

    def favorite(item, uid, device_id, position, *, new=False):
        fid, added = item["id"], item["added_at"]
        require(type(fid) is int and fid > 0 and type(added) is int, "invalid favorite ID or timestamp")
        if new:
            lo, hi = client.times
            require(lo <= added <= hi, "favorite timestamp is outside request time")
        require(item == dict(id=fid, added_at=added, device_type="cams", device_id=device_id, position=position),
                "unexpected favorite fields")
        require(client.rows("SELECT user_id,device_type,device_id,position,added_at FROM favorites WHERE id=%s", fid)
                == ((uid, "cams", device_id, position, added),), "favorite response differs from MySQL")
        item["id"], item["added_at"] = f"{{favorite:{uid}:{device_id}}}", "{stored_timestamp}"
        return fid, added

    shared, shared_at = favorite(add("add owned camera", 701, status=201, code="039")["favorite"], 10, 701, 1, new=True)
    require(favorite(add("duplicate is idempotent", 701)["favorite"], 10, 701, 1) == (shared, shared_at),
            "duplicate changed favorite identity")
    private, private_at = favorite(add("add disabled owned camera", 702, status=201, code="039")["favorite"],
                                   10, 702, 2, new=True)
    require(call("favorites: guest cannot see owner's entries", "GET", path, account="other") == {"favorites": []},
            "owner's favorites leaked to guest")
    add("guest cannot add private camera", 702, account="other", status=404, code="215")
    guest, guest_at = favorite(add("guest adds shared camera", 701, account="other", status=201, code="039")["favorite"],
                               20, 701, 1, new=True)
    ordered = call("favorites: reorder owned entries", "PUT", path + "/order", code="002",
                   key="favorite_order", value={"ids": [private, shared]})["favorites"]
    require(len(ordered) == 2 and favorite(ordered[0], 10, 702, 1) == (private, private_at)
            and favorite(ordered[1], 10, 701, 2) == (shared, shared_at), "wrong favorite order")
    call("favorites: guest cannot delete owner's entry", "DELETE", f"{path}/{shared}",
         account="other", status=404, code="215")
    deleted = call("favorites: delete owned entry", "DELETE", f"{path}/{shared}", code="009")
    require(deleted == {"favorite": {"id": shared}}, "deleted favorite ID is incorrect")
    deleted["favorite"]["id"] = "{favorite:10:701}"
    kept = call("favorites: guest entry survives owner's deletion", "GET", path, account="other")["favorites"]
    require(len(kept) == 1 and favorite(kept[0], 20, 701, 1) == (guest, guest_at), "guest favorite changed")
    require({row[0] for row in client.rows("SELECT id FROM favorites")} == {private, guest}, "unexpected stored favorites")


def tile_layout_flow(client, fixture):
    client.tokens = fixture["tokens"]
    call = client.resource
    path = "/tile-layout"
    empty = dict(home=[], cams=[], switches=[], connections=[])

    def put(step, area, tiles, **kwargs):
        data = call(f"tile layout: {step}", "PUT", f"{path}/{area}", key="tile_layout", value={"tiles": tiles}, **kwargs)
        if kwargs.get("status", 200) == 200:
            require(data == {"tile_layout": {"area": area, "tiles": tiles}}, "unexpected tile area response")

    require(call("tile layout: initially empty", "GET", path) == {"tile_layout": empty}, "unexpected initial layout")
    put("save home order", "home", ["switches", "cams"], code="002")
    put("save owned cameras", "cams", ["cam:702", "cam:701"], code="002")
    put("guest cannot save private camera", "cams", ["cam:702"], account="other", status=422, code="269")
    put("guest saves shared camera", "cams", ["cam:701"], account="other", code="002")
    require(call("tile layout: owner reads saved order", "GET", path)
            == {"tile_layout": dict(empty, home=["switches", "cams"], cams=["cam:702", "cam:701"])},
            "owner's layout not persisted")
    put("reset owner's camera area", "cams", [], code="002")
    require(call("tile layout: guest reads independent layout", "GET", path, account="other")
            == {"tile_layout": dict(empty, cams=["cam:701"])}, "guest's layout not persisted")
    require(client.rows("SELECT user_id,area,tile_key,position FROM user_tile_layout ORDER BY user_id,area,position")
            == ((10, "home", "switches", 1), (10, "home", "cams", 2), (20, "cams", "cam:701", 1)),
            "unexpected stored tile layouts")


def push_preferences_flow(client, fixture):
    client.tokens = fixture["tokens"]
    call = client.resource
    path = "/cams/701/push_settings"
    fields = ("id", "user_id", "device_type", "device_id", "enabled", "motion_detection_enabled",
              "motion_min_confidence", "motion_min_object_size", "motion_detect_person", "motion_detect_dog",
              "motion_detect_cat", "motion_detect_car", "motion_license_plate_ocr", "notify_offline",
              "notify_online", "notify_state_change", "created_at", "updated_at")
    select = "SELECT " + ",".join(fields) + " FROM push_settings"

    def settings(data, uid, *, prior=None, changed=False, notify_offline=1):
        row = data["push_settings"]
        stored = client.rows(select + " WHERE user_id=%s", uid)
        require(len(stored) == 1 and row == dict(zip(fields, stored[0])), "push settings response differs from MySQL")
        lo, hi = client.times
        fid, created, updated = row["id"], row["created_at"], row["updated_at"]
        require(type(fid) is int and fid > 0 and type(created) is int and type(updated) is int, "invalid push ID or timestamps")
        if prior is None:
            require(lo <= created == updated <= hi, "invalid push creation timestamps")
        else:
            require((fid, created) == prior[:2] and (lo <= updated <= hi if changed else updated == prior[2]),
                    "push settings changed identity or have an invalid update time")
        expected = dict(user_id=uid, device_type="cams", device_id=701, enabled=1, notify_offline=notify_offline,
                        motion_detection_enabled=0, motion_min_confidence=0.6, motion_min_object_size=0.02)
        for field, value in expected.items():
            require(row[field] == value, f"unexpected push {field}: expected {value!r}, got {row[field]!r}")
        row["id"] = f"{{push_settings:{uid}:701}}"
        row["created_at"] = row["updated_at"] = "{stored_timestamp}"
        return fid, created, updated

    call("push settings: anonymous denied", "GET", path, account=None, status=401, code="177")
    call("push settings: guest denied on private camera", "GET", "/cams/702/push_settings", account="other", status=403, code="189")
    call("push settings: missing camera", "GET", "/cams/799/push_settings", status=404, code="215")
    require(not client.rows(select), "denied reads created push settings")
    owner = settings(call("push settings: owner gets lazy defaults", "GET", path), 10)
    # Python keeps accepted guests' push settings editable on disabled cameras, unlike tile visibility.
    with client.db.cursor() as cursor:
        cursor.execute("UPDATE cams SET enabled = 0 WHERE id = 701")
    settings(call("push settings: guest gets independent defaults on disabled camera", "GET", path, account="other"), 20)
    patch = dict(key="push_settings", value={"notify_offline": 0})
    owner = settings(call("push settings: owner patches one flag", "PATCH", path, code="002", **patch),
                     10, prior=owner, changed=True, notify_offline=0)
    settings(call("push settings: same patch is a no-op", "PATCH", path, code="007", **patch),
             10, prior=owner, notify_offline=0)
    settings(call("push settings: owner reads persisted patch", "GET", path), 10, prior=owner, notify_offline=0)
    require(client.rows("SELECT user_id,notify_offline FROM push_settings ORDER BY user_id") == ((10, 0), (20, 1)),
            "unexpected push rows or guest settings changed")
    require(not client.rows("SELECT id FROM notification_jobs"), "preferences must not enqueue notifications")


class SharingClient(FixtureAccountClient):
    def resource(self, step, method, path, **kwargs):
        data = super().resource(step, method, path, **kwargs)
        headers = self.snapshots[step]["headers"]
        default_policy = {"cache-control": "no-store, no-cache, must-revalidate, max-age=0",
                          "pragma": "no-cache", "expires": "0"}
        require(all(headers.get(name) == value for name, value in default_policy.items()),
                "unexpected sharing cache policy")
        return data


def invitation_flow(client, fixture):
    client.tokens = fixture["tokens"]
    call = client.resource
    path = "/invitations"
    scope = dict(device_type="cams", device_id=711, email="other@example.com")
    marker = "{invitation:711}"
    unrelated_sql = ("SELECT id,device_type,device_id,email,recipient_id,invited_by,status,invited_at,responded_at "
                     "FROM invitations WHERE NOT (device_type=%s AND device_id=%s) ORDER BY id")
    unrelated = client.rows(unrelated_sql, "cams", 711)

    def stored():
        return client.rows("SELECT id, invited_by, email, recipient_id, status, invited_at, responded_at "
                           "FROM invitations WHERE device_type=%s AND device_id=%s", "cams", 711)

    def check(row, iid, added, status, updated):
        require(row == dict(scope, id=iid, invited_by=10, status=status, added_at=added, updated_at=updated),
                "unexpected invitation fields")
        require(stored() == ((iid, 10, scope["email"], None, status, added, updated),),
                "invitation response differs from MySQL")
        row.update(id=marker, added_at="{invited_at}", updated_at=None if updated is None else "{responded_at}")

    call("invitations: anonymous create denied", "POST", path, key="invitation", value=scope,
         account=None, status=401, code="177")
    require(not stored(), "denied create wrote an invitation")
    created = call("invitations: owner invites guest", "POST", path, key="invitation", value=scope,
                   status=201, code="039")["invitation"]
    iid, added = created["id"], created["added_at"]
    lo, hi = client.times
    require(type(iid) is int and iid > 0 and type(added) is int and lo <= added <= hi,
            "invalid invitation ID or creation time")
    check(created, iid, added, "pending", None)
    item = f"{path}/{iid}"

    pending = call("invitations: guest sees pending invitation", "GET", path + "/pending", account="other")
    require(len(pending["invitations"]) == pending["settings"]["total"] == 1, "unexpected pending count")
    check(pending["invitations"][0], iid, added, "pending", None)
    call("invitations: owner cannot accept for guest", "POST", item + "/accept", status=403, code="189")
    require(stored() == ((iid, 10, scope["email"], None, "pending", added, None),),
            "denied accept changed invitation")
    accepted = call("invitations: guest accepts", "POST", item + "/accept", account="other", code="002")["invitation"]
    updated = accepted["updated_at"]
    lo, hi = client.times
    require(type(updated) is int and max(lo, added) <= updated <= hi, "invalid invitation response time")
    check(accepted, iid, added, "accepted", updated)
    pending = call("invitations: accepted invitation leaves pending list", "GET", path + "/pending",
                   account="other", code="019")
    require(pending["invitations"] == [] and pending["settings"]["total"] == 0, "accepted invitation is still pending")
    read = call("invitations: owner reads accepted invitation", "GET", item)["invitation"]
    check(read, iid, added, "accepted", updated)
    deleted = call("invitations: owner revokes invitation", "DELETE", item, code="009")
    require(deleted == {"invitation": {"id": iid}} and not stored(), "invitation was not deleted")
    deleted["invitation"]["id"] = marker
    call("invitations: guest cannot read revoked invitation", "GET", item, account="other", status=404, code="215")
    require(client.rows(unrelated_sql, "cams", 711) == unrelated, "unrelated invitations changed")
    require(not client.rows("SELECT id FROM notification_jobs"), "sharing suite queued notifications")


def share_jwt_claims(token, secret):
    require(isinstance(token, str) and re.fullmatch(r"[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+", token),
            "invalid share JWT format")
    header, payload, signature = token.split(".")
    digest = hmac.digest(secret.encode(), f"{header}.{payload}".encode("ascii"), "sha256")
    expected = base64.urlsafe_b64encode(digest).rstrip(b"=")
    require(hmac.compare_digest(signature.encode("ascii"), expected), "invalid share JWT signature")

    def unique_object(pairs):
        obj = dict(pairs)
        require(len(obj) == len(pairs), "duplicate field in share JWT")
        return obj

    def decode(part):
        try:
            return json.loads(base64.urlsafe_b64decode(part + "=" * (-len(part) % 4)),
                              object_pairs_hook=unique_object)
        except AssertionFailure:
            raise
        except ValueError:
            raise AssertionFailure("invalid share JWT JSON") from None

    require(decode(header) == {"alg": "HS256", "typ": "JWT"}, "unexpected share JWT header")
    return decode(payload)


def checked_share_issue(client, step, scope, ttl, secret, marker):
    payload = {key: value for key, value in scope.items() if value is not None}
    issued = client.resource(step, "POST", "/sharings", status=201, code="039",
                             key="sharing", value=dict(payload, ttl_seconds=ttl))["sharing"]
    token = issued.pop("token")  # Strip before validating or serializing any response snapshot.
    sid, expires = issued["id"], issued["expires_at"]
    lo, hi = client.times
    require(type(sid) is int and sid > 0 and type(expires) is int and lo <= expires - ttl <= hi,
            "invalid share ID or expiration")
    require(issued == dict(scope, id=sid, expires_at=expires), "unexpected share issue fields")
    claims = share_jwt_claims(token, secret)
    require(isinstance(claims, dict), "expected JWT claim object")
    iat, exp = claims.get("iat"), claims.get("exp")
    require(type(iat) is int and type(exp) is int and lo <= iat <= hi and exp == iat + ttl,
            "invalid share JWT lifetime")
    require(all(type(claims.get(k)) is int for k in ("sha_id", "user_id", "device_id")) and
            claims == dict(scope, sha_id=sid, user_id=10, iat=iat, exp=exp),
            "share JWT claims do not match the issued resource scope")
    issued.update(id=marker, expires_at="{now+ttl}", token="{verified JWT}")
    client.snapshots[step]["claims"] = dict(claims, sha_id=marker, iat="{now}", exp="{iat+ttl}")
    return token, sid, expires, iat


def share_flow(client, fixture):
    client.tokens = fixture["tokens"]
    call = client.resource
    path = "/sharings"
    ttl = 3600
    keys = client.rows("SELECT JSON_UNQUOTE(value) FROM global_settings WHERE `key`='JWT_SECRET_SHARE'")
    require(len(keys) == 1 and isinstance(keys[0][0], str) and keys[0][0], "missing fixture share signing key")
    secret = keys[0][0]

    def stored():
        return client.rows("SELECT id,uid,type,device_type,device_id,filename,added_at,updated_at FROM sharings")

    call("sharings: anonymous list denied", "GET", path, account=None, status=401, code="177")
    require(not stored(), "sharings fixture is not empty")
    for kind, device_type, device_id in (("stream", "cams", 712), ("device_use", "switches", 713)):
        prefix = f"sharings ({kind}): "
        marker = f"{{sharing:{kind}}}"
        scope = dict(type=kind, device_type=device_type, device_id=device_id, filename=None)
        call(prefix + "guest cannot issue for owner's device", "POST", path, account="other", status=403,
             code="189", key="sharing", value=dict(type=kind, device_type=device_type, device_id=device_id,
                                                     ttl_seconds=ttl))
        require(not stored(), "denied create wrote a share")
        _, sid, expires, iat = checked_share_issue(client, prefix + "owner issues JWT", scope, ttl, secret, marker)
        lo, hi = client.times

        read = call(prefix + "owner reads persisted share", "GET", f"{path}/{sid}")["sharing"]
        added, updated = read["added_at"], read["updated_at"]
        require(type(added) is int and type(updated) is int and lo <= added == updated <= iat <= hi
                and expires == added + ttl, "share timestamps do not match issue time and TTL")
        require(read == dict(scope, id=sid, uid=10, filename=None, added_at=added, updated_at=updated),
                "unexpected share read fields")
        expected = ((sid, 10, kind, device_type, device_id, None, added, updated),)
        require(stored() == expected, "share response differs from MySQL")
        read.update(id=marker, added_at="{stored_timestamp}", updated_at="{stored_timestamp}")
        call(prefix + "guest cannot read share", "GET", f"{path}/{sid}", account="other", status=404, code="215")
        call(prefix + "guest cannot revoke share", "DELETE", f"{path}/{sid}", account="other", status=404, code="215")
        require(stored() == expected, "denied revoke changed the share")
        deleted = call(prefix + "owner revokes share", "DELETE", f"{path}/{sid}", code="009")
        require(deleted == {"sharing": {"id": sid}} and not stored(), "share was not deleted")
        deleted["sharing"]["id"] = marker
        call(prefix + "owner cannot read revoked share", "GET", f"{path}/{sid}", status=404, code="215")


class RecordingClient(SharingClient):
    @property
    def is_python(self):
        return self.host == "127.0.0.1"

    def resource(self, step, method, path, **kwargs):
        if path.startswith("/sharings"):
            return super().resource(step, method, path, **kwargs)
        data = FixtureAccountClient.resource(self, step, method, path, **kwargs)
        headers = self.snapshots[step]["headers"]
        if not self.is_python:
            require(headers.get("cache-control") == "private, no-store", "Go recording metadata must be private")
        # The base client already requires no-store. Compare authentication headers
        # after validating the route-specific Go policy separately.
        self.snapshots[step]["headers"] = {key: headers[key] for key in ("www-authenticate",) if key in headers}
        return data

    def file(self, step, path, *, token=None, clip=None, span=None, status=200, code=None):
        self.step = step
        headers = {"User-Agent": self.ua, "X-Real-IP": self.ip, "Cursed-Version": "1.2"}
        if token is not None:
            # Keep both session and share credentials out of access-log URLs.
            headers["Authorization"] = f"Bearer {token}"
        if span is not None:
            lo, hi = span
            headers["Range"] = f"bytes={lo}-{hi}"
        conn = http.client.HTTPConnection(self.host, 8000, timeout=5)
        try:
            conn.request("GET", "/v1" + path, headers=headers)
            response = conn.getresponse()
            raw = response.read(64 * 1024 + 1)
        finally:
            conn.close()
        require(len(raw) <= 64 * 1024, "raw response exceeds fixture size limit")
        require(response.status == status, f"expected HTTP {status}, got {response.status}")
        cache = response.getheader("Cache-Control")
        if not self.is_python:
            require(cache == "private, no-store", "Go file response must be private and non-cacheable")
        if code is not None:
            require(response.getheader("Content-Type") == "application/json", "expected JSON rejection, not media")
            if status == 401:
                require(response.getheader("WWW-Authenticate") == "Bearer", "expected WWW-Authenticate: Bearer")
            require(json.loads(raw)["code"] == code, f"expected raw rejection code {code}")
            self.snapshots[step] = {"status": status, "body": {"code": code}}
            return

        path_on_disk, expected = clip
        total = len(expected)
        content_range = None
        if span is not None:
            expected = expected[lo:hi + 1]
            content_range = f"bytes {lo}-{hi}/{total}"
        require(raw == expected, "served bytes differ from the generated MP4")
        if self.is_python:
            require(cache == "public, max-age=2073600", "unexpected Python cache policy for playable MP4")
        expected_headers = {"Content-Type": "video/mp4", "Accept-Ranges": "bytes",
                            "Content-Length": str(len(expected)), "Content-Range": content_range,
                            "Last-Modified": formatdate(path_on_disk.stat().st_mtime, usegmt=True)}
        require(all(response.getheader(name) == value for name, value in expected_headers.items()),
                "unexpected MP4 response headers")
        disposition = Message()
        disposition["Content-Disposition"] = response.getheader("Content-Disposition", "")
        require(disposition.get_content_disposition() == "attachment"
                and disposition.get_filename() == path_on_disk.name, "unexpected attachment filename")
        require(bool(response.getheader("ETag")), "MP4 response is missing an ETag")
        self.snapshots[step] = {"status": status, "headers": expected_headers,
                                "body": {"sha256": hashlib.sha256(raw).hexdigest()}}


def recordings_flow(client, fixture):
    client.tokens = fixture["tokens"]
    call, raw = client.resource, client.file
    owner = client.tokens["owner"]
    root = Path("/parity-recordings")
    path, other_path = "/cams/721/recordings", "/cams/722/recordings"
    filename = "clip.mp4"
    detail, other_detail = f"{path}/{filename}", f"{other_path}/{filename}"
    file = detail + "/file"

    def local_clip(directory, name):
        clip = root / str(directory) / name
        return clip, clip.read_bytes()

    def metadata(clip, timestamp):
        name = clip[0].name
        return dict(id=name, filename=name, format="mp4", started_at=timestamp, size_bytes=len(clip[1]))

    client.step = "recordings: scratch fixtures"
    primary, second, foreign = local_clip(721, filename), local_clip(721, "second.mp4"), local_clip(722, filename)
    require(all(64 < len(data) <= 64 * 1024 and data[4:8] == b"ftyp" for _, data in (primary, second, foreign))
            and primary[1] != foreign[1], "expected distinct generated MP4 fixtures")
    span = (len(primary[1]) - 64, len(primary[1]) - 1)
    first_meta, second_meta, foreign_meta = (metadata(clip, timestamp) for clip, timestamp in (
        (primary, 1700000000), (second, 1700000001), (foreign, 1700000002),
    ))

    def check_list(data, expected):
        require(data["recordings"] == expected and data["settings"]["total"] == len(expected),
                "unexpected recording list or total")

    call("recordings: anonymous list denied", "GET", path, account=None, status=401, code="177")
    check_list(call("recordings: list", "GET", path), [second_meta, first_meta])
    check_list(call("recordings: time filter", "GET", path + "?from=1700000001&to=1700000001"), [second_meta])
    require(call("recordings: details", "GET", detail) == {"recording": first_meta}, "unexpected details")
    call("recordings: owner's session cannot list other camera", "GET", other_path, status=404, code="215")
    require(call("recordings: other owner has a real clip", "GET", other_detail, account="other")
            == {"recording": foreign_meta}, "other camera's clip is missing")
    raw("recordings: anonymous file denied", file, status=401, code="177")
    raw("recordings: owner reads full MP4", file, token=owner, clip=primary)
    raw("recordings: owner reads MP4 byte range", file, token=owner, clip=primary, span=span, status=206)
    raw("recordings: owner's session cannot read other camera", other_detail + "/file", token=owner,
        status=404, code="215")

    def stored():
        return client.rows("SELECT id,uid,type,device_type,device_id,filename,added_at,updated_at FROM sharings")

    client.step = "recordings: share setup"
    require(not stored(), "recording share fixture is not empty")
    ((secret,),) = client.rows("SELECT JSON_UNQUOTE(value) FROM global_settings WHERE `key`='JWT_SECRET_SHARE'")
    scope = dict(type="record", device_type="cams", device_id=721, filename=filename)
    ttl, marker = 3600, "{sharing:record}"
    token, sid, expires, iat = checked_share_issue(client, "recordings: owner issues exact JWT", scope, ttl, secret, marker)
    lo, hi = client.times
    added = expires - ttl
    require(lo <= added <= iat <= hi and stored() == ((sid, 10, "record", "cams", 721, filename, added, added),),
            "issued recording share differs from MySQL")
    raw("recordings: exact share reads range without session", file, token=token, clip=primary, span=span, status=206)
    claims_part, signature = token.rsplit(".", 1)
    invalid = claims_part + "." + ("A" if signature[0] != "A" else "B") + signature[1:]
    raw("recordings: invalid signature denied", file, token=invalid, status=401, code="167")
    raw("recordings: share cannot read other filename", path + "/second.mp4/file", token=token, status=401, code="167")
    raw("recordings: share cannot read same filename on other camera", other_detail + "/file", token=token,
        status=401, code="167")

    # Keep the HTTP route and signed scope unchanged. Only the scratch DB setting moves.
    def configure(directory):
        with client.db.cursor() as cursor:
            cursor.execute("UPDATE cams SET record_metadata=JSON_SET(record_metadata,'$.local.path',%s) WHERE id=721",
                           (directory,))
            require(cursor.rowcount == 1, "did not update the synthetic recording path")

    client.step = "recordings: configure fixture path for hardening checks"
    configure(str(root / "721") + "/")
    try:
        step = "recordings: Go requires a literal camera directory"
        if client.is_python:
            check_list(call(step, "GET", path), [second_meta, first_meta])
        else:
            call(step, "GET", path, status=404, code="215")
        client.snapshots[step] = {"checked": "intentional literal path difference"}

        configure(str(root / "722"))
        step = "recordings: Go rejects a different camera directory from list"
        if client.is_python:
            check_list(call(step, "GET", path), [foreign_meta])
        else:
            call(step, "GET", path, status=404, code="215")
        client.snapshots[step] = {"checked": "intentional per-camera path difference"}

        step = "recordings: Go rejects a different camera directory from details"
        if client.is_python:
            require(call(step, "GET", detail) == {"recording": foreign_meta}, "unexpected redirected fixture details")
        else:
            call(step, "GET", detail, status=404, code="215")
        client.snapshots[step] = {"checked": "intentional per-camera path difference"}

        step = "recordings: Go rejects a different camera directory even with exact share"
        if client.is_python:
            raw(step, file, token=token, clip=foreign)
        else:
            raw(step, file, token=token, status=404, code="215")
        client.snapshots[step] = {"checked": "intentional per-camera path difference"}
    finally:
        configure(str(root / "721"))

    deleted = call("recordings: owner revokes share", "DELETE", f"/sharings/{sid}", code="009")
    require(deleted == {"sharing": {"id": sid}} and not stored(), "recording share was not deleted from MySQL")
    deleted["sharing"]["id"] = marker
    raw("recordings: revoked share cannot read its exact file", file, token=token, span=span, status=401, code="167")
    raw("recordings: session still reads after revocation", file, token=owner, clip=primary, span=span, status=206)


def sensitive_diff_fields(left, right):
    # Only emit fixed field names; unknown response keys may themselves be sensitive.
    fields = ("status", "headers", "body", "claims", "checked")
    body_fields = ("code", "code_detail", "metadata", "data", "error", "sha256")
    header_fields = ("cache-control", "pragma", "expires", "www-authenticate", "Content-Type",
                     "Accept-Ranges", "Content-Length", "Content-Range", "Last-Modified")
    missing = object()
    differences = [key for key in fields if left.get(key, missing) != right.get(key, missing)]
    for key, names in (("headers", header_fields), ("body", body_fields)):
        if key in differences:
            differences.extend(f"{key}.{name}" for name in names
                               if left[key].get(name, missing) != right[key].get(name, missing))
    return ", ".join(differences) or "unknown fields"


def compare_flows(fixture, label, client_class, flows, *, sensitive=False):
    # PyMySQL is provided by the pinned Python server image. Use only the disposable
    # schemas and credentials created by run.sh, with no external address override.
    import pymysql

    snapshots = {}
    assertion_failures = set()
    private_values = (fixture["settings_secret"], fixture["credentials"]["password"], "$argon2")
    if sensitive:
        private_values += tuple(fixture["tokens"].values())
    for name, host in SERVERS:
        target = name.lower()
        with pymysql.connect(host="mysql", user=f"parity_{target}", password=f"parity-{target}",
                             database=f"parity_{target}", autocommit=True, connect_timeout=5,
                             read_timeout=5, write_timeout=5) as db:
            snapshots[name] = {}
            for flow, ip, ua in flows:
                client = client_class(host, db, ip, ua)
                try:
                    flow(client, fixture)
                except CASE_ERRORS + (pymysql.MySQLError,) as error:
                    assertion_failures.add(client.step)
                    client.snapshots.pop(client.step, None)
                    detail = (f"{type(error).__name__}; raw details withheld" if sensitive
                              and not isinstance(error, AssertionFailure) else str(error))
                    if any(value in detail for value in private_values):
                        detail = "failure details withheld because they contain credential material"
                    print(f"FAIL [{name}] {client.step}: {detail}", file=sys.stderr, flush=True)
                for step, snapshot in client.snapshots.items():
                    # Never diff a misplaced copy of credential material, even in an unexpected field.
                    body = json.dumps(snapshot)
                    if (any(value in body for value in private_values)
                            or sensitive and re.search(r"eyJ[A-Za-z0-9_-]*\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+", body)):
                        assertion_failures.add(step)
                        print(f"FAIL [{name}] {step}: unexpected disclosure of credential material",
                              file=sys.stderr, flush=True)
                    else:
                        snapshots[name][step] = snapshot
    count = 0
    failed = bool(assertion_failures)
    steps = snapshots["Python"] | snapshots["Go"] | dict.fromkeys(sorted(assertion_failures))
    for step in steps:
        if step in assertion_failures:
            continue  # per-server assertion already reported above
        left = snapshots["Python"].get(step)
        right = snapshots["Go"].get(step)
        if left is None or right is None:
            failed = True
            print(f"FAIL {step}: missing response from one server", file=sys.stderr, flush=True)
        else:
            left_json, right_json = dump_snapshot(left), dump_snapshot(right)
            if left_json != right_json:
                failed = True
                if sensitive:
                    print(f"FAIL {step}: normalized responses differ in {sensitive_diff_fields(left, right)}",
                          file=sys.stderr, flush=True)
                else:
                    print(f"FAIL {step}", file=sys.stderr)
                    print("".join(difflib.unified_diff(left_json, right_json, fromfile="Python", tofile="Go")),
                          file=sys.stderr, flush=True)
            else:
                count += 1
                print(f"PASS {step}", flush=True)
    print(f"{count}/{len(steps)} {label} comparisons passed; flow assertions {'failed or incomplete' if assertion_failures else 'passed'}",
          flush=True)
    return int(failed)


SERVERS = (("Python", "127.0.0.1"), ("Go", "go-api"))
CASE_ERRORS = (OSError, ValueError, TypeError, KeyError, http.client.HTTPException)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--discovery", action="store_true", help="compare protected OPTIONS and schema requests")
    parser.add_argument("--users", action="store_true", help="compare user lists, writes and runtime settings reads")
    parser.add_argument("--config-write", action="store_true", help="compare selected runtime configuration writes")
    parser.add_argument("--preferences", action="store_true", help="compare favorites, tile layout and camera push preferences")
    parser.add_argument("--sharing", action="store_true", help="compare single invitation and share JWT lifecycles")
    parser.add_argument("--recordings", action="store_true", help="compare synthetic recording reads and share redemption")
    parser.add_argument("--python-schema-output", type=Path, help="write Python's authorized schema data")
    args = parser.parse_args()
    fixture = json.load(sys.stdin)
    suite = cases() + (discovery_cases() if args.discovery else [])
    failed = 0
    for case in suite:
        snapshots = []
        for name, host in SERVERS:
            try:
                snapshots.append(capture(host, case, fixture, args.python_schema_output if name == "Python" else None))
            except CASE_ERRORS as error:
                print(f"FAIL [{name}] {case.name}: {error}", file=sys.stderr, flush=True)
        if len(snapshots) < 2:
            failed += 1
        elif snapshots[0] != snapshots[1]:
            failed += 1
            print(f"FAIL {case.name}", file=sys.stderr)
            print("".join(difflib.unified_diff(*snapshots, fromfile="Python", tofile="Go")), file=sys.stderr, flush=True)
        else:
            print(f"PASS {case.name}", flush=True)
    print(f"{len(suite) - failed}/{len(suite)} HTTP cases passed", flush=True)
    if args.python_schema_output is not None and not args.discovery:
        case = next(case for case in discovery_cases() if case.name == "schema owner")
        try:
            capture("127.0.0.1", case, fixture, args.python_schema_output)
        except CASE_ERRORS as error:
            print(f"FAIL Python schema export: {error}", file=sys.stderr, flush=True)
            failed += 1
    if args.users:
        failed += compare_flows(fixture, "user and runtime settings", AdminParityClient, (
            (user_list_flow, "192.0.2.81", "ParityBrowser/1"),
            (user_write_flow, "192.0.2.82", "ParityBrowser/1"),
            (bulk_user_flow, "192.0.2.83", "ParityBrowser/1"),
            (runtime_read_flow, "192.0.2.84", "ParityBrowser/1"),
        ))
    if args.config_write:
        failed += compare_flows(fixture, "runtime writes", AdminParityClient, (
            (runtime_write_flow, "192.0.2.85", "ParityBrowser/1"),
        ))
    if args.preferences:
        failed += compare_flows(fixture, "preferences", FixtureAccountClient, (
            (favorites_flow, "192.0.2.86", "ParityBrowser/1"),
            (tile_layout_flow, "192.0.2.87", "ParityBrowser/1"),
            (push_preferences_flow, "192.0.2.88", "ParityBrowser/1"),
        ))
    if args.sharing:
        failed += compare_flows(fixture, "sharing", SharingClient, (
            (invitation_flow, "192.0.2.89", "ParityBrowser/1"),
            (share_flow, "192.0.2.90", "ParityBrowser/1"),
        ), sensitive=True)
    if args.recordings:
        failed += compare_flows(fixture, "recordings", RecordingClient, (
            (recordings_flow, "192.0.2.97", "ParityBrowser/1"),
        ), sensitive=True)
    failed += compare_flows(fixture, "lifecycle", Lifecycle, (
        (login_flow, "192.0.2.50", "LoginBrowser/1"),
        (refresh_flow, "192.0.2.60", "LegacyBrowser/2"),
        (register_flow, "192.0.2.70", "RegisterBrowser/1"),
    ))
    return int(failed != 0)


if __name__ == "__main__":
    sys.exit(main())
