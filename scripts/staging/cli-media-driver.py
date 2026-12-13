"""Bounded HTTP/decoder assertions, run unprivileged in the app namespace."""
import errno
import http.client
import json
import re
import secrets
import socket
import subprocess
import sys
import time
import urllib.parse

UA = 'zerohome-cli-media/1'
VERSION = 'staging-cli-media'
NAME = re.compile(r'seg_(0|[1-9][0-9]*)_([A-Z2-7]{26,}-(?:0|[1-9][0-9]*))\.ts')


def need(ok, what):
    if not ok:
        raise ValueError(what)


class HTTP:
    def __init__(self, port):
        self.port = port

    def open(self, method, path, token=None, data=None, byte_range=None):
        conn = http.client.HTTPConnection('127.0.0.1', self.port, timeout=5)
        headers = {'User-Agent': UA}
        if token:
            headers['Authorization'] = 'Bearer ' + token
        if data is not None:
            headers['Content-Type'] = 'application/json'
        if byte_range:
            headers['Range'] = byte_range
        try:
            conn.request(method, path, json.dumps(data) if data is not None else None, headers)
            return conn, conn.getresponse()
        except BaseException:
            conn.close()
            raise

    def raw(self, method, path, status, *, cap=65536, **kw):
        conn, resp = self.open(method, path, **kw)
        try:
            need(resp.status == status, 'unexpected HTTP status')
            body = resp.read(cap + 1)
            need(len(body) <= cap, 'oversize HTTP response')
            return resp.headers, body
        finally:
            conn.close()

    def api(self, method, path, status, code=None, **kw):
        _, body = self.raw(method, path, status, **kw)
        response = json.loads(body)
        need(code is None or response['code'] == code, 'unexpected API code')
        return response['data']

    def identity(self):
        need(self.api('GET', '/v1/health', 200, '000')['status'] == 'ok', 'health mismatch')
        need(self.api('GET', '/v1/version', 200, '000')['version']['app'] == VERSION, 'version mismatch')


def bootstrap(http):
    http.identity()
    identities = []
    for role in ('owner', 'stranger'):
        creds = {'email': role + '@cli-media.example.test', 'password': secrets.token_hex(18)}
        reg = http.api('POST', '/v1/auth/register', 201, '039', data={'data': {'user': {
            **creds, 'name': 'Fixture', 'surname': role}}})
        login = http.api('POST', '/v1/auth/login', 200, '014', data={'data': {'credentials': creds}})
        uid = reg['user']['id']
        need(type(uid) is int and uid > 0 and login['token'] != reg['token'], 'user/session mismatch')
        identities.append((uid, login['token'], reg['token']))
    (uid, owner, backup), (sid, stranger, _) = identities
    need(uid != sid and len({owner, backup, stranger}) == 3, 'identities not distinct')
    fixture = {'name': 'Synthetic', 'protocol': 'rtsp', 'address': '10.77.0.2', 'port': 8554,
               'path': '/synthetic', 'username': 'fixture', 'password': 'fixture', 'enabled': 1, 'notify': 0}
    created = http.api('POST', '/v1/cams', 201, '039', token=owner, data={'data': {'cam': fixture}})['cam']
    cid = created['id']
    need(type(cid) is int and 0 < cid < (1 << 63)-1, 'invalid camera ID')
    cam = http.api('GET', f'/v1/cams/{cid}', 200, '000', token=owner)['cam']
    need(cam['id'] == cid and cam['owner'] == uid and cam['control_protocol'] is None and
         all(cam[k] == fixture[k] for k in ('protocol', 'address', 'port', 'path', 'enabled', 'notify')),
         'camera readback mismatch')
    print(json.dumps({'camera': cid, 'uid': uid, 'sid': sid, 'owner': owner, 'backup': backup, 'stranger': stranger}))


def content(headers, mime):
    need(headers.get_content_type() == mime and headers.get('Cache-Control') == 'private, no-store',
         'unexpected media metadata')


def capture_mp4(http, path, token):
    conn, response = http.open('GET', path, token=token)
    out = bytearray()
    kinds = []
    try:
        need(response.status == 200, 'fMP4 did not start')
        content(response.headers, 'video/mp4')
        for _ in range(24):
            head = response.read(8)
            need(len(head) == 8, 'truncated MP4 header')
            n = int.from_bytes(head[:4], 'big')
            if n == 1:
                ext = response.read(8)
                need(len(ext) == 8, 'truncated MP4 extended size')
                head += ext
                n = int.from_bytes(ext, 'big')
            need(len(head) <= n <= (8 << 20) and len(out) + n <= (24 << 20), 'invalid MP4 size')
            box = response.read(n - len(head))
            need(len(box) == n - len(head), 'truncated MP4 body')
            kinds.append(head[4:8])
            out.extend(head + box)
            if kinds.count(b'mdat') == 2:
                break
        need(kinds[0] == b'ftyp' and b'moov' in kinds and kinds.index(b'moov') < kinds.index(b'moof') and
             [k for k in kinds if k in (b'moof', b'mdat')] == [b'moof', b'mdat'] * 2,
             'missing successive fMP4 fragments')
        return bytes(out)
    finally:
        conn.close()


def playlist(http, path, token):
    headers, body = http.raw('GET', path, 200, token=token, cap=16 << 10)
    content(headers, 'application/vnd.apple.mpegurl')
    lines = body.decode('ascii').splitlines()
    need(lines and lines[0] == '#EXTM3U', 'invalid HLS preamble')
    names = [line for line in lines if line and not line.startswith('#')]
    tags = ('#EXT-X-VERSION:', '#EXT-X-TARGETDURATION:', '#EXT-X-MEDIA-SEQUENCE:', '#EXTINF:',
            '#EXT-X-DISCONTINUITY-SEQUENCE:')
    need(all(not line or line in ('#EXTM3U', '#EXT-X-INDEPENDENT-SEGMENTS', '#EXT-X-DISCONTINUITY') or
             (line.startswith(tags) and re.fullmatch(r'#[A-Z0-9-]+:[0-9]+(?:\.[0-9]+)?,?', line)) or
             re.fullmatch(r'#EXT-X-PROGRAM-DATE-TIME:[0-9-]+T[0-9:.]+(?:Z|[+-][0-9:]+)', line) or
             NAME.fullmatch(line) for line in lines), 'nonlocal HLS playlist entry')
    seq = [int(line.split(':')[1]) for line in lines if line.startswith('#EXT-X-MEDIA-SEQUENCE:')]
    need(len(seq) == 1 and 1 <= len(names) <= 3 and all(NAME.fullmatch(name) for name in names), 'invalid HLS window')
    need(all(int(NAME.fullmatch(name)[1]) == seq[0] + i for i, name in enumerate(names)), 'invalid HLS sequence')
    return seq[0], names


def decode(blob, fmt):
    args = ['-v', 'error', '-protocol_whitelist', 'pipe', '-f', fmt]
    meta = subprocess.run(['/bin/ffprobe', *args, '-i', 'pipe:0', '-select_streams', 'v:0',
                           '-show_entries', 'stream=codec_name,width,height', '-of', 'json'],
                          input=blob, capture_output=True, timeout=6, check=True)
    need(json.loads(meta.stdout)['streams'] == [{'codec_name': 'h264', 'width': 160, 'height': 90}],
         'wrong fixture codec/dimensions')
    frames = subprocess.run(['/bin/ffmpeg', '-nostdin', '-hide_banner', '-loglevel', 'info', '-xerror',
                             '-protocol_whitelist', 'pipe', '-threads', '1', '-f', fmt, '-i', 'pipe:0',
                             '-map', '0:v:0', '-vf', 'showinfo', '-frames:v', '8', '-an', '-f', 'null', '-'],
                            input=blob, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, timeout=6, check=True)
    pts = [int(p) for p in re.findall(rb'\bn:\s*\d+\s+pts:\s*(-?\d+)\s+pts_time:[^\s]+[^\n]*\bs:160x90\b', frames.stderr)]
    need(len(pts) >= 5 and all(a < b for a, b in zip(pts, pts[1:])), 'decode did not yield five advancing fixture frames')


def playback(http, state):
    http.identity()
    owner, backup, stranger = (state[k] for k in ('owner', 'backup', 'stranger'))
    base = f"/v1/cams/{state['camera']}"
    wrong = f"/v1/cams/{state['camera']+1}"
    pl = '/hls/playlist.m3u8'
    data = capture_mp4(http, base + '/stream', owner)
    first, names = playlist(http, base + pl, owner)
    deadline = time.monotonic() + 8
    while True:
        later, newer = playlist(http, base + pl, owner)
        need(later >= first, 'HLS sequence regressed')
        if later + len(newer) > first + len(names):
            break
        need(time.monotonic() < deadline, 'HLS did not advance')
        time.sleep(0.2)
    seg = '/hls/' + newer[-1]
    headers, ts = http.raw('GET', base + seg, 200, token=owner, cap=2 << 20)
    content(headers, 'video/mp2t')
    headers, partial = http.raw('GET', base + seg, 206, token=owner, byte_range='bytes=0-187')
    content(headers, 'video/mp2t')
    need(len(partial) == 188 and partial == ts[:188] and headers.get('Content-Range') == f'bytes 0-187/{len(ts)}',
         'invalid authenticated HLS range')

    def denied(path, expected, token=None, byte_range=None, query=False, *, plain=False):
        if query:
            path += '?' + urllib.parse.urlencode({'token': owner})
        hdr, body = http.raw('GET', path, expected, token=token, byte_range=byte_range)
        need(not hdr.get('Location') and not hdr.get('Content-Range') and b'10.77.0.2' not in body and
             b'://' not in body and not any(t.encode() in body for t in (owner, backup, stranger)),
             'media or diagnostics in denied response')
        if plain and hdr.get_content_type() == 'text/plain':
            need(body == b'404 page not found\n', 'unexpected plain denial')
        else:
            need(hdr.get_content_type() == 'application/json' and isinstance(json.loads(body), dict), 'non-JSON denial')

    endpoints = [('/stream', None), (pl, None), (seg, None), (seg, 'bytes=0-187')]
    for suffix, br in endpoints:
        denied(base + suffix, 401, byte_range=br)
        denied(base + suffix, 401, byte_range=br, query=True)
        denied(base + suffix, 404, token=stranger, byte_range=br)
        denied(wrong + suffix, 404, token=owner, byte_range=br)
    denied(base + '/hls/seg_999999_unannounced.ts', 404, token=owner)
    denied(base + '/hls/%2e%2e%2f' + newer[-1], 404, token=owner, plain=True)
    http.api('POST', '/v1/auth/logout', 200, '034', token=owner)
    for suffix, br in endpoints:
        denied(base + suffix, 401, token=owner, byte_range=br)
    sessions = http.api('GET', f"/v1/users/{state['uid']}/sessions", 200, '000', token=backup)['sessions']
    need(len(sessions) == 1, 'logout did not revoke exactly one session')
    _, current = playlist(http, base + pl, backup)
    seg = '/hls/' + current[-1]
    content(http.raw('GET', base + seg, 206, token=backup, byte_range='bytes=0-187')[0], 'video/mp2t')
    changed = http.api('PATCH', base, 200, token=backup, data={'data': {'cam': {'enabled': 0}}})
    need(changed['cam']['enabled'] == 0, 'camera disable not persisted')
    for suffix, br in [('/stream', None), (pl, None), (seg, None), (seg, 'bytes=0-187')]:
        denied(base + suffix, 404, token=backup, byte_range=br)
    decode(data, 'mov')
    decode(ts, 'mpegts')
    print('DRIVER PASS')


def worker_death(http, state):
    http.identity()
    owner = state['owner']
    base = f"/v1/cams/{state['camera']}"
    pl, stream = base + '/hls/playlist.m3u8', base + '/stream'
    _, names = playlist(http, pl, owner)
    segment = base + '/hls/' + names[-1]
    headers, ts = http.raw('GET', segment, 200, token=owner, cap=2 << 20)
    content(headers, 'video/mp2t')
    headers, partial = http.raw('GET', segment, 206, token=owner, byte_range='bytes=0-187')
    content(headers, 'video/mp2t')
    need(len(partial) == 188 and partial[0] == 0x47 and partial == ts[:188], 'cached TS range was not live')
    started = time.monotonic()
    conn, response = http.open('GET', stream, token=owner)
    try:
        need(response.status == 200 and response.chunked, 'live chunked fMP4 did not start')
        content(response.headers, 'video/mp4')

        def box():
            header = response.read(8)
            if not header:
                return None
            need(len(header) == 8, 'truncated MP4 header or appended response')
            size = int.from_bytes(header[:4], 'big')
            need(8 <= size <= (8 << 20) and header[4:] in (b'ftyp', b'moov', b'moof', b'mdat'),
                 'invalid MP4 box or appended error body')
            need(len(response.read(size - 8)) == size - 8, 'truncated MP4 box')
            return header[4:]

        need([box() for _ in range(4)] == [b'ftyp', b'moov', b'moof', b'mdat'] and not response.isclosed(),
             'did not receive live fMP4 initialization and first fragment')
        print('STREAM AND CACHE ACTIVE', flush=True)
        need(sys.stdin.buffer.readline(64) == b'WORKER KILLED\n', 'missing synchronized fault injection')
        # Allow whole fragments already buffered before the fault, but require
        # orderly EOF on this same response, well before its 15s lifetime cap.
        for _ in range(16):
            kind = box()
            if kind is None:
                break
            need(kind == b'moof' and box() == b'mdat', 'invalid trailing fMP4 fragment')
        else:
            raise ValueError('active stream continued after worker death')
        need(response.isclosed() and time.monotonic() - started < 10, 'active stream did not close early')
    finally:
        conn.close()

    def no_media(path, byte_range=None):
        try:
            retry, reply = http.open('GET', path, token=owner, byte_range=byte_range)
        except ConnectionRefusedError:
            return 'refused'
        try:
            need(reply.status in (404, 503) and not reply.headers.get('Content-Range') and
                 reply.headers.get_content_type() in ('text/plain', 'application/json'), 'media served after worker death')
            body = reply.read(4097)
            need(len(body) <= 4096 and b'#EXTM3U' not in body and b'ftyp' not in body, 'cached media in error body')
            return str(reply.status)
        finally:
            retry.close()

    results = [no_media(pl), no_media(segment), no_media(segment, 'bytes=0-187'), no_media(stream)]
    print('WORKER DEATH PASS ' + ' '.join(results))


def main():
    mode, raw_port = sys.argv[1:]
    if mode == 'boundary':
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as conn:
            result = conn.connect_ex(('10.77.0.2', 8554))
        need(result == errno.ENETUNREACH, 'fixture tuple was routable from app')
        print('BOUNDARY PASS')
        return
    http = HTTP(int(raw_port))
    if mode == 'bootstrap':
        bootstrap(http)
    elif mode == 'media':
        playback(http, json.loads(sys.stdin.buffer.read(4096)))
    elif mode == 'worker-death':
        worker_death(http, json.loads(sys.stdin.buffer.readline(4096)))
    else:
        raise ValueError('invalid driver mode')


if __name__ == '__main__':
    try:
        main()
    except Exception as error:
        # Never stringify HTTP, SQL, subprocess or decoder exceptions: they may carry secrets.
        if type(error) is ValueError and error.args and isinstance(error.args[0], str):
            print('driver assertion failed', file=sys.stderr)
        else:
            print('driver exception: ' + type(error).__name__, file=sys.stderr)
        sys.exit(1)
