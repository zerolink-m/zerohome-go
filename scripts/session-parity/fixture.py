"""Generate synthetic users, session digests and client-only tokens for both schemas."""

import base64
import hashlib
import hmac
import json
from pathlib import Path
import secrets
import sys
import time


# This precomputed argon2-cffi PasswordHasher hash is for this synthetic password only.
PASSWORD = "ParityOnlyPassword-123"
PASSWORD_HASH = "$argon2id$v=19$m=65536,t=3,p=4$JV/9ZRn1f0hvZxyXEqFVtQ$WGw4NH7QaFvJuV0d/AzoZFSVGEZigDAm38r6iph9NLE"


def legacy_jwt(secret, uid, sid, now, *, alg="HS256", expires=None):
    def b64(raw):
        return base64.urlsafe_b64encode(raw).decode().rstrip("=")

    header = {"alg": alg, "typ": "JWT"}
    claims = {"uid": uid, "sid": sid, "role": "user", "iat": now - 60,
              "exp": now + 3600 if expires is None else expires}
    data = ".".join(b64(json.dumps(part, separators=(",", ":")).encode()) for part in (header, claims))
    digest = hmac.digest(secret.encode(), data.encode(), alg.replace("HS", "sha"))
    return f"{data}.{b64(digest)}"


def main(work, secret):
    now = int(time.time())
    tokens = {name: secrets.token_urlsafe(32) for name in (
        "owner", "other", "admin", "expired", "mismatch", "unknown",
    )}
    sessions = [
        (101, 10, "ParityBrowser/1", "owner", now),
        (102, 10, "ParityMobile/1", None, now - 100),
        (103, 10, "ParityMobile/2", None, now - 200),
        (104, 10, "ParityMobile/3", None, now - 45 * 86400),
        (105, 10, "ParityBrowser/1", "expired", now - 45 * 86400),
        (106, 10, "ParityBrowser/1", "mismatch", now),
        (201, 20, "ParityMobile/4", "other", now),
        (301, 30, "ParityBrowser/1", "admin", now),
        (401, 60, "LegacyBrowser/1", None, now),
        (402, 60, "LegacyBrowser/1", None, now - 45 * 86400),
        (403, 60, "LegacyBrowser/1", None, now),
        (404, 60, "LegacyBrowser/1", None, now),
    ]
    tokens.update({
        "legacy": legacy_jwt(secret, 60, 401, now),
        "legacy-idle": legacy_jwt(secret, 60, 402, now),
        "legacy-mismatch": legacy_jwt(secret, 60, 403, now),
        "legacy-expired-jwt": legacy_jwt(secret, 60, 404, now, expires=now - 1),
        "legacy-wrong-signature": legacy_jwt(secret + "-wrong", 60, 404, now),
        "legacy-wrong-algorithm": legacy_jwt(secret, 60, 404, now, alg="HS384"),
        "legacy-wrong-user": legacy_jwt(secret, 40, 404, now),
    })
    sql = [f"""START TRANSACTION;
INSERT INTO users (id,name,surname,email,password,role,updated_at,added_at) VALUES
    (10,'Owner','Fixture','owner@parity.invalid','not-a-login-hash','user',1700000000,1700000000),
    (20,'Other','Fixture','other@example.com','not-a-login-hash','user',1700000000,1700000000),
    (30,'Admin','Fixture','admin@parity.invalid','not-a-login-hash','admin',1700000000,1700000000),
    (40,'Empty','Fixture','empty@parity.invalid','not-a-login-hash','user',1700000000,1700000000),
    (50,'Lifecycle','Fixture','lifecycle@example.com','{PASSWORD_HASH}','user',1700000000,1700000000),
    (60,'Legacy','Fixture','legacy@example.com','not-a-login-hash','user',1700000000,1700000000);
INSERT INTO sessions (id,uid,ua,ip,last_login,last_seen,token_hash,updated_at,added_at) VALUES
"""]
    rows = []
    public = {}
    for sid, uid, ua, token, seen in sessions:
        ip = f"192.0.2.{sid % 100 + 1}"
        digest = f"'{hashlib.sha256(tokens[token].encode()).hexdigest()}'" if token else "NULL"
        rows.append(f"    ({sid},{uid},'{ua}','{ip}',1700000001,{seen},{digest},1700000002,1700000000)")
        public[sid] = dict(id=sid, uid=uid, ua=ua, ip=ip, last_login=1700000001,
                           last_seen=seen, updated_at=1700000002, added_at=1700000000)
    sql.extend([",\n".join(rows), ";\nCOMMIT;\n"])
    (work / "fixture.sql").write_text("".join(sql))
    (work / "tokens.json").write_text(json.dumps({
        "tokens": tokens, "sessions": public,
        "credentials": {"email": "lifecycle@example.com", "password": PASSWORD},
        "settings_secret": secret,
    }))


if __name__ == "__main__":
    main(Path(sys.argv[1]), sys.argv[2])
