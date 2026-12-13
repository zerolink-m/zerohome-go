"""Scratch peer and wire oracle for internal/media/relay's TestRelayPythonParity.

Only pinned, explicitly extracted modules are loaded. The application bootstrap,
configuration, database, and lease runner are not used; ownership is synthetic.
"""

import asyncio
import importlib.util
import sys
from pathlib import Path
from types import ModuleType, SimpleNamespace

CAMERA = 0x01020304
OWNER = "owner-α"
PULLER = "puller-β"
SECRET = " \tparity-κey\n"


def stub(name, **attrs):
    module = ModuleType(name)
    vars(module).update(attrs)
    sys.modules[name] = module


def load_reference(root):
    def load(name):
        spec = importlib.util.spec_from_file_location(name, root / (name.rsplit(".", 1)[-1] + ".py"))
        module = importlib.util.module_from_spec(spec)
        sys.modules[name] = module
        spec.loader.exec_module(module)
        return module

    # Satisfy imports only. DB calls are intentionally unavailable.
    stub("app.core.config", settings=SimpleNamespace())
    stub("app.db", session=SimpleNamespace())
    stub("app.models.node", Assignment=None)
    stub("sqlalchemy", select=None)
    load("app.core.context")
    load("app.core.logging")
    fmp4 = load("app.services.fmp4")
    protocol = load("app.services.cluster.media_protocol")
    load("app.services.cluster.media_transport")
    hub = load("app.services.ingest.hub")
    client = load("app.services.cluster.media_client")
    server = load("app.services.cluster.media_server")
    return fmp4, protocol, hub.IngestHub, client.MediaClient, server.MediaServer


async def command(expected):
    line = await asyncio.to_thread(sys.stdin.buffer.readline)
    assert line == expected + b"\n", (expected, line)


async def serve(Server, Hub, init, replay, live):
    class ScratchServer(Server):
        async def owns(self, camera_id):
            return camera_id == CAMERA

    hub = Hub(max_buffer_bytes=1024 * 1024)
    camera = hub.get(CAMERA)
    camera.feed_remote(init=init, fragment=replay)
    server = ScratchServer(hub=hub, node_id=OWNER, secret=SECRET,
                           host="127.0.0.1", port=0, idle_timeout=120)
    await server.start()
    try:
        print(server._server.sockets[0].getsockname()[1], flush=True)
        await camera.has_viewers.wait()
        await command(b"live")
        camera.feed_remote(fragment=live)
        await camera.no_viewers.wait()
    finally:
        await server.stop()


async def pull(Client, port, init, replay, live):
    events = asyncio.Queue()

    def record(kind):
        return lambda camera_id, payload: events.put_nowait((kind, camera_id, payload))

    client = Client(node_id=PULLER, secret=SECRET, idle_timeout=120,
                    reconnect_min=120, reconnect_max=120,
                    on_state=record("state"), on_init=record("init"),
                    on_fragment=record("frag"), on_reset=record("reset"), on_error=record("error"))
    try:
        await client.subscribe(CAMERA, OWNER, f"127.0.0.1:{port}")
        for kind, payload in [("state", "online"), ("init", init), ("frag", replay), ("frag", live)]:
            got = await events.get()
            assert got == (kind, CAMERA, payload), (kind, CAMERA, got)
        await client.unsubscribe(CAMERA)
        # Stay connected until Go observes the unsubscribe, not just an EOF.
        await command(b"finish")
    finally:
        await client.close()


async def check_wire(p, owner_wire, puller_wire, init, replay, live):
    reader = asyncio.StreamReader()
    reader.feed_data(owner_wire)
    reader.feed_eof()
    kind, channel, payload = await p.read_frame(reader)
    version, owner, nonce = p.decode_hello(payload)
    assert (kind, channel, version, owner, len(nonce)) == (p.TYPE_HELLO, 0, p.PROTO_VERSION, OWNER, p.NONCE_LEN)
    auth = p.sign_nonce(SECRET.strip(), nonce)
    want_owner = [
        (p.TYPE_HELLO, 0, p.encode_hello(OWNER, nonce)),
        (p.TYPE_STATE, 1, b"online"),
        (p.TYPE_INIT, 1, init),
        (p.TYPE_FRAGMENT, 1, replay),
        (p.TYPE_FRAGMENT, 1, live),
    ]
    want_puller = [
        (p.TYPE_HELLO, 0, p.encode_hello(PULLER, auth)),
        (p.TYPE_SUBSCRIBE, 1, p.encode_subscribe(CAMERA)),
        (p.TYPE_UNSUBSCRIBE, 1, b""),
    ]
    for side, wire, frames in [("owner", owner_wire, want_owner), ("puller", puller_wire, want_puller)]:
        offset = 0
        for kind, channel, payload in frames:
            expected = p.encode_frame(kind, channel, payload)
            observed = wire[offset:offset + len(expected)]
            assert observed == expected, f"{side} frame type {kind} differs at stream offset {offset}"
            offset += len(expected)
        assert offset == len(wire), f"{side} has {len(wire) - offset} extra bytes"


def main(root, movie, mode, *args):
    fmp4, protocol, Hub, Client, Server = load_reference(Path(root))
    splitter = fmp4.Fmp4Splitter()
    replay, live, *_ = splitter.feed(Path(movie).read_bytes())
    init = splitter.init_segment
    if mode == "serve":
        task = serve(Server, Hub, init, replay, live)
    elif mode == "pull":
        task = pull(Client, int(args[0]), init, replay, live)
    elif mode == "wire":
        task = check_wire(protocol, *(Path(path).read_bytes() for path in args), init, replay, live)
    else:
        raise ValueError(f"unknown relay parity mode: {mode}")
    asyncio.run(asyncio.wait_for(task, timeout=12))


if __name__ == "__main__":
    main(*sys.argv[1:])
