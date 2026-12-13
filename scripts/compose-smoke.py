#!/usr/bin/python3 -I
"""Offline local Compose gate. See docs/local-compose.md for trusted inputs."""
import argparse
import hashlib
import http.client
import json
import os
from pathlib import Path
import re
import secrets
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
COMPOSE = ROOT / 'deploy/compose.local.yaml'
MYSQL = 'mysql:8.4.8'
API = 'zerohome-local-test:smoke'
HEAD = '49100_device_activity'
REV = '2d9667fa5862e34a8cf7240a017bc40a61cc5a61'
NETWORK = 'smoke-private'
PASSWORD = secrets.token_hex(24)
DSN = f'smoke:{PASSWORD}@tcp(mysql:3306)/staging_go'


class Blocked(Exception):
    pass


def require(ok, message):
    if not ok:
        raise RuntimeError(message)


def schema(directory, digest):
    for name in ('schema.provenance', 'schema.sql', 'images.tar'):
        path = directory / name
        if path.is_symlink() or not path.is_file() or not path.stat().st_size:
            raise Blocked(f'missing or invalid trusted input: {name}')
    sql = directory / 'schema.sql'
    manifest = directory / 'schema.provenance'
    require(sql.stat().st_size <= 16 << 20 and manifest.stat().st_size <= 4096, 'oversize schema inputs')
    ddl = sql.read_bytes()
    require(hashlib.sha256(ddl).hexdigest() == digest, 'reviewed SHA-256 mismatch')
    expected = (f'format=zerohome-socket-smoke-v1\nsource=disposable-clean-alembic-upgrade\n'
                f'image_id=sha256:[0-9a-f]{{64}}\nimage_revision={REV}\nmysql_version=8\\.4\\.8\n'
                f'alembic_head={HEAD}\nsha256={digest}\n')
    require(re.fullmatch(expected.encode(), manifest.read_bytes()), 'unverified migration provenance')
    return ddl


def run(*args, data=b'', timeout=60, optional=False, env=None):
    # Never echo Docker arguments, stderr, or rendered config: they can contain credentials.
    result = subprocess.run(args, input=data, capture_output=True, timeout=timeout, env=env)
    if optional:
        return result
    action = args[1] if args[1] != 'compose' else args[8]
    require(not result.returncode, f'{args[0]} {action} exited {result.returncode}')
    return result.stdout.decode().strip()


def docker(*args, **kwargs):
    return run('docker', *args, **kwargs)


def compose(*args, **kwargs):
    return docker('compose', '--env-file', '/dev/null', '-p', 'smoke', '-f', 'compose.yaml', *args, **kwargs)


def config():
    for key in ('ZEROHOME_LOCAL_MYSQL_DSN', 'ZEROHOME_LOCAL_MYSQL_NETWORK'):
        missing = dict(os.environ)
        del missing[key]
        result = compose('config', '--quiet', optional=True, env=missing)
        require(result.returncode and key.encode() in result.stderr, f'missing {key} not rejected')
    model = json.loads(compose('config', '--format', 'json'))
    require(set(model['services']) == {'api'} and not model.get('volumes'), 'unexpected services or volumes')
    api = model['services']['api']
    net = model['networks']['test-db']
    require(net['external'] and net['name'] == NETWORK and list(api['networks']) == ['test-db'], 'wrong network')
    require(api['environment'] == {'HOST': '0.0.0.0', 'PORT': '8000', 'ZEROHOME_MYSQL_DSN': DSN}, 'wrong API env')
    require(api['build']['target'] == 'local-test' and api['read_only'] and api['init'] and
            api['stop_signal'] == 'SIGTERM' and api['stop_grace_period'] == '20s' and
            api['restart'] == 'no' and api['cap_drop'] == ['ALL'] and
            not any(api.get(k) for k in ('volumes', 'privileged', 'command', 'entrypoint', 'image')),
            'unexpected API launch configuration')
    port, = api['ports']
    require((port['host_ip'], str(port['published']), port['target']) == ('127.0.0.1', '18000', 8000), 'wrong port')
    require(api['healthcheck']['test'][-1] == 'http://127.0.0.1:8000/v1/health', 'wrong probe')


def inspect(name):
    return json.loads(docker('inspect', name))[0]


def database(ddl):
    root, importer = secrets.token_hex(24), secrets.token_hex(24)
    # The enclosing netns has no uplink. Use a normal bridge inside it so the
    # actual Compose loopback publication works (internal bridges can skip NAT).
    docker('network', 'create', '--driver', 'bridge', '--ipv6=false', NETWORK)
    mysql = inspect(MYSQL)
    require(mysql['Config']['Volumes'] == {'/var/lib/mysql': {}}, 'unexpected MySQL volumes')
    docker('run', '-d', '--pull=never', '--name', 'mysql', '--network', NETWORK,
           '--tmpfs', '/var/lib/mysql:rw,size=768m', '-e', f'MYSQL_ROOT_PASSWORD={root}',
           '-e', 'MYSQL_ROOT_HOST=localhost', '-e', 'MYSQL_DATABASE=staging_go', '-e', 'MYSQL_INITDB_SKIP_TZINFO=1',
           mysql['Id'], 'mysqld', '--mysqlx=OFF', '--local-infile=OFF', '--event-scheduler=OFF',
           '--skip-name-resolve', '--partial-revokes=ON')
    db = inspect('mysql')
    require(not db['HostConfig']['PortBindings'] and list(db['NetworkSettings']['Networks']) == [NETWORK] and
            docker('exec', 'mysql', 'stat', '-f', '-c', '%T', '/var/lib/mysql') == 'tmpfs', 'MySQL isolation failed')

    def sql(statement, user='root', password=root, **kwargs):
        return docker('exec', '-i', '-e', f'MYSQL_PWD={password}', 'mysql', 'mysql', '--no-defaults',
                      '--no-login-paths', '--protocol=SOCKET', '--user=' + user, '--commands=OFF',
                      '--local-infile=0', '-BN', 'staging_go', data=statement, **kwargs)

    deadline = time.monotonic() + 120
    while True:
        ready = sql(b'SELECT @@skip_networking;', optional=True, timeout=5)
        if ready.returncode == 0 and ready.stdout.strip() == b'0':
            break
        require(time.monotonic() < deadline and inspect('mysql')['State']['Running'], 'MySQL startup failed')
        time.sleep(1)
    require(sql(b'SELECT VERSION(); SHOW TABLES;') == '8.4.8', 'wrong server or nonempty database')
    sql(f"""CREATE USER 'loader'@'localhost' IDENTIFIED BY '{importer}';
            GRANT CREATE, ALTER, INDEX, REFERENCES ON staging_go.* TO 'loader'@'localhost';""".encode())
    sql(ddl, 'loader', importer)
    require(sql(b'SELECT COUNT(*) FROM alembic_version; SELECT COUNT(*) FROM global_settings;') == '0\n0',
            'expected schema-only export')
    sql(f"""DROP USER 'loader'@'localhost';
            INSERT INTO alembic_version (version_num) VALUES ('{HEAD}');
            INSERT INTO global_settings (`key`, value) VALUES ('JWT_ALGORITHM',JSON_QUOTE('HS256')),
              ('JWT_SECRET_SESSION',JSON_QUOTE('{secrets.token_hex(32)}'));
            CREATE USER 'smoke'@'%' IDENTIFIED BY '{PASSWORD}';
            GRANT SELECT ON staging_go.* TO 'smoke'@'%';""".encode())
    require(sql(b'SELECT version_num FROM alembic_version;') == HEAD, 'revision mismatch')
    return sql


def lifecycle(sql):
    image = inspect(API)
    cfg = image['Config']
    require(cfg['User'] == '10001:10001' and cfg['Entrypoint'] == ['/usr/local/bin/zerohome'] and
            not cfg.get('Cmd') and not cfg.get('Volumes') and
            not any(x.startswith('ZEROHOME_') for x in cfg['Env']), 'not ordinary local-test image')
    docker('tag', image['Id'], 'smoke-api')
    compose('up', '--no-build', '--pull', 'never', '--wait', '--wait-timeout', '60', timeout=90)
    cid = compose('ps', '-q', 'api')
    api = inspect(cid)
    require(api['Image'] == image['Id'] and api['State']['Health']['Status'] == 'healthy' and
            f'ZEROHOME_MYSQL_DSN={DSN}' in api['Config']['Env'] and
            list(api['NetworkSettings']['Networks']) == [NETWORK], 'API health, image or DSN mismatch')
    conn = http.client.HTTPConnection('127.0.0.1', 18000, timeout=4)
    conn.request('GET', '/v1/health')
    response = conn.getresponse()
    body = json.loads(response.read())
    conn.close()
    require(response.status == 200 and body['code'] == '000' and body['data']['status'] == 'ok', 'bad health response')
    sessions = b"SELECT COUNT(*) FROM performance_schema.threads WHERE PROCESSLIST_USER='smoke' AND PROCESSLIST_DB='staging_go';"
    require(int(sql(sessions)) > 0, 'no live API database connection')
    compose('stop', 'api')
    state = inspect(cid)['State']
    require(state['Status'] == 'exited' and state['ExitCode'] == 0 and not state['OOMKilled'], 'unclean SIGTERM')
    compose('down')
    require(docker('ps', '-aq', '--no-trunc') == inspect('mysql')['Id'] and sql(sessions) == '0',
            'down did not preserve only MySQL')
    docker('rm', '-fv', 'mysql')
    docker('network', 'rm', NETWORK)
    require(not docker('ps', '-aq') and not docker('volume', 'ls', '-q'), 'unexpected leftovers')


def namespaces():
    return [os.readlink('/proc/self/ns/' + name) for name in ('mnt', 'pid', 'net')]


def isolated(directory, digest):
    parent = os.environ.pop('SMOKE_PARENT_NS', '').split(',')
    require(len(parent) == 3 and all(a != b for a, b in zip(parent, namespaces())) and
            os.getpid() == 1 and socket.if_nameindex() == [(1, 'lo')],
            'expected private PID and loopback-only netns')
    # This interpreter generated fresh credentials; use them for both services.
    os.environ['ZEROHOME_LOCAL_MYSQL_DSN'] = DSN
    ddl = schema(directory, digest)
    run('mount', '-t', 'tmpfs', 'tmpfs', '/run')
    run('ip', 'link', 'set', 'lo', 'up')
    os.environ['DOCKER_HOST'] = 'unix:///run/smoke.sock'
    Path('daemon.json').write_text('{}')
    daemon = subprocess.Popen(['dockerd', '--config-file=daemon.json', '--host=unix:///run/smoke.sock',
                               '--data-root=' + str(Path.cwd() / 'engine'), '--exec-root=/run/d',
                               '--pidfile=/run/smoke.pid', '--storage-driver=vfs',
                               '--feature=containerd-snapshotter=false', '--exec-opt=native.cgroupdriver=cgroupfs'],
                              stdout=subprocess.DEVNULL, stderr=subprocess.STDOUT)
    try:
        for _ in range(30):
            if daemon.poll() is not None:
                raise Blocked('private dockerd exited during initialization')
            if Path('/run/smoke.sock').is_socket() and not docker('version', optional=True, timeout=5).returncode:
                break
            time.sleep(1)
        else:
            raise Blocked('private dockerd unavailable')
        docker('load', '-i', str(directory / 'images.tar'), timeout=300)
        sql = database(ddl)
        lifecycle(sql)
    finally:
        if daemon.poll() is None:
            daemon.terminate()
            require(daemon.wait(timeout=45) == 0, 'private daemon shutdown failed')
        elif sys.exc_info()[0] is None:
            raise RuntimeError('private daemon exited unexpectedly')


def main():
    if sys.argv[1:2] == ['--inner']:
        isolated(Path(sys.argv[2]), sys.argv[3])
        return
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--check', action='store_true', help='render only; no daemon, no smoke success')
    parser.add_argument('--inputs', type=Path, help='trusted directory: schema.sql, schema.provenance, images.tar')
    parser.add_argument('--reviewed-sha256')
    args = parser.parse_args()
    if not args.check and not (args.inputs and args.reviewed_sha256):
        raise Blocked('need --inputs and --reviewed-sha256 (approved migrated DDL and offline images); see docs/local-compose.md')
    directory = args.inputs.resolve() if args.inputs else None
    if not args.check:
        schema(directory, args.reviewed_sha256)
    os.umask(0o077)
    with tempfile.TemporaryDirectory(dir=ROOT / 'deploy') as tmp:
        os.chdir(tmp)
        shutil.copyfile(COMPOSE, 'compose.yaml')
        os.environ.clear()
        os.environ.update(PATH='/usr/sbin:/usr/bin:/sbin:/bin', HOME=tmp, DOCKER_CONFIG=tmp + '/client',
                          DOCKER_HOST='unix://' + tmp + '/absent.sock', COMPOSE_DISABLE_ENV_FILE='1',
                          ZEROHOME_LOCAL_MYSQL_DSN=DSN, ZEROHOME_LOCAL_MYSQL_NETWORK=NETWORK)
        config()
        if args.check:
            print('Offline Compose config checked; startup and shutdown NOT RUN')
            return
        command = ['unshare', '--mount', '--net', '--pid', '--mount-proc', '--kill-child', '--fork']
        if subprocess.run(command + ['true']).returncode:
            raise Blocked('private mount/network/PID namespaces unavailable')
        os.environ['SMOKE_PARENT_NS'] = ','.join(namespaces())
        result = subprocess.run(command + [sys.executable, '-I', __file__, '--inner', str(directory), args.reviewed_sha256])
        if result.returncode:
            raise SystemExit(result.returncode)
    print('PASS: isolated MySQL, Compose CLI health, clean SIGTERM and teardown')


if __name__ == '__main__':
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))
    try:
        main()
    except (Blocked, FileNotFoundError) as exc:
        sys.exit(f'BLOCKED: {exc}')
    except subprocess.TimeoutExpired:
        sys.exit('FAIL: operation timed out')
    except (RuntimeError, OSError, ValueError, KeyError) as exc:
        sys.exit(f'FAIL: {exc}')
