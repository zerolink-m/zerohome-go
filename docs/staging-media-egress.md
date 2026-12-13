# Staging media egress preparation

`scripts/staging/media-egress.sh` creates a **new, empty** Linux network namespace, installs and reads back its firewall, and holds it open. It does not configure networking or start a workload. `scripts/staging/media-launcher.sh` uses that gate for a standalone synthetic RTSP smoke. Neither script enables any Go runtime or changes the existing staging runner.

## Host prerequisites and fixture contract

- Use a trusted non-production Linux host, with Bash, util-linux `unshare`, `sleep`, and permission to create a network namespace and administer its netfilter rules. Run from a trusted environment and `PATH`. Use `nft` with inet/conntrack support, or IPv4 **and** IPv6 `iptables`, their corresponding `*-restore` tools, and conntrack support. A backend can be selected explicitly; the default prefers `nft` when installed. An installed backend that fails does not trigger a retry with another backend.
- The **host operator** chooses one literal RFC 1918 IPv4 address and one TCP port for a trusted synthetic fixture (for example, MediaMTX serving a generated pattern over RTSP interleaved TCP). The helper rejects hostnames, public addresses, CIDRs, and standard DNS/name-resolution ports. Private addressing is not proof of isolation: provision and verify the peer on a dedicated, disposable fixture-only link, with no gateway, default route, forwarding, NAT, resolver, or proxy. Do not copy the destination from a camera URL, API request, workload environment, or real device configuration. The fixture must not relay, resolve, fetch, or redirect to external services. The firewall pins an IP and port, not a peer identity or an application protocol.

## Prepare before admitting anything to the namespace

Run in the foreground under a trusted host supervisor. The address and port below are examples; substitute only the host-provisioned fixture tuple.

```sh
scripts/staging/media-egress.sh 10.77.0.2 8554
# To select the legacy-style command interface explicitly:
# scripts/staging/media-egress.sh --backend iptables 10.77.0.2 8554
```

The supervisor must wait for `READY <holder-pid> <backend>` on the child's stdout and check that its child is still alive. Use a readiness deadline. An exit, timeout, malformed readiness line, or missing tool means **do not attach or start the workload**. `READY` means the kernel returned the expected firewall policy; it does not mean a fixture link or workload has been tested. There is no request to modify an existing namespace, and no teardown command that flushes rules or takes a namespace name or PID.

After readiness, the trusted launcher pins `/proc/<holder-pid>/ns/net` from the same PID view as the helper. It checks that the holder is its child and the namespace is fresh and distinct from the host and fixture namespaces. It creates a veth pair inside the fixture namespace and moves one end to the worker by its pinned handle. It verifies the link pair, static addresses and peer-only routes, disabled IPv6/forwarding, and unchanged worker firewall before admitting the workload.

The rules default-drop input, output and forwarding for IPv4 and IPv6, including IP loopback. The only output exception is original-direction, tracked IPv4 TCP to the fixture tuple; the only input exception is established reply-direction traffic from that tuple. There is no DNS, UDP, blanket `ESTABLISHED,RELATED` exception, or IPv6 allowance. Link-level traffic such as ARP on the dedicated link is outside IP filtering. Do not use this as a general sandbox for privileged workloads or as a substitute for isolating the fixture itself.

## Run the standalone launcher

```sh
scripts/staging/media-launcher.sh plan
sudo scripts/staging/media-launcher.sh run /absolute/path/to/mediamtx
sudo scripts/staging/media-launcher.sh run --backend iptables /absolute/path/to/mediamtx -- /absolute/path/to/workload arg
```

Run only on a trusted non-production Linux host from a trusted checkout and shell environment. Use an operator-verified local MediaMTX binary (tested with v1.18.1); the launcher does not use any existing config or server. It requires Bash, native x86-64 or AArch64, Python 3 and libseccomp, iproute2, util-linux, bubblewrap with user namespace support, FFmpeg with lavfi/libx264, and FFprobe. Reserve host UID/GID 10001 for staging. `plan` is offline and creates nothing. `run` has no Docker dependency, does not put either veth end in the host namespace, and will not fall back to another firewall backend, host networking, or a less restrictive sandbox.

The fixture serves one generated test pattern at `rtsp://10.77.0.2:8554/synthetic`. It binds only the fixture-side address, with TCP only and no RTMP, HLS, WebRTC, SRT, API, or recording. Only the fixture-side publisher IP may publish, and only the worker IP may read. The launcher checks for exactly one TCP listener and requires FFprobe in the worker to receive an H.264 packet before proceeding. Missing tools, namespace or policy failures, a bad listener, or a failed packet probe are fatal.

**Contract for future opt-in app work:** the optional trusted local workload runs as UID/GID 10001 with no supplementary groups, capabilities, inherited supervisor descriptors, or privilege gain. The sandbox exposes runtime libraries, FFmpeg/FFprobe, the copied workload, and private `/tmp`; it does not expose host config, resolver, or runtime sockets. Seccomp restricts socket creation to IPv4 and blocks io_uring. Use a self-contained executable that needs no host services; arguments are passed literally. The launcher sets `ZEROHOME_STAGING_MEDIA_URL` from its own fixed tuple, after the packet gate. Future integration must explicitly opt in, use only that URL and RTSP interleaved TCP, and not allow request data, a camera URL, or environment input to override the source or transport. The workload has up to 120 seconds and its nonzero status fails the run. `PASS` is fixture transport evidence only, not Go ingest, HLS, playback, or full staging coverage.

## Run the Go media fixture

This launches real FFmpeg ingest and Go fMP4/HLS handlers from a tagged test executable. The HTTP calls and access fixtures are in-process, not the complete Go/MySQL/React stack.

```sh
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
CGO_ENABLED=0 go test -c -mod=readonly -tags staging_media -o "$work/media-test" ./internal/httpapi
sudo scripts/staging/media-launcher.sh run --backend nft /absolute/path/to/mediamtx \
  -- "$work/media-test" -test.v -test.run='^TestStagingMediaLauncherFixture$' -test.timeout=90s
```

Verified with the local synthetic fixture: the Go handlers returned an fMP4 initialization segment and media fragment, an HLS playlist and MPEG-TS bytes, and then cleaned up. This is not a browser- or real-camera playback test.

## Verify and tear down

Run `scripts/staging/media-launcher-test.sh` for offline CLI checks. On a suitable trusted host, append a trusted local MediaMTX binary path to run the disposable integration test (also needs a local C compiler). It checks workload privilege and descriptor isolation, the permitted tuple, denied traffic to a different address or port and UDP, and fail-closed startup. The launcher tears down its workloads and namespace holders and removes only its own scratch directory on normal exit and handled signals. If killed abruptly and a scratch directory remains, remove only that run's exact `/tmp/staging-media.*` directory after confirming the run has stopped.

For isolated packet tests, use synthetic listeners only: a connection to the pinned TCP tuple should complete, and connections to a different address or port, unsolicited inbound TCP, UDP (including DNS), and IPv6 should fail. Run these checks only on disposable namespaces and links, never against a real source or resolver. For rule inspection from the trusted supervisor, use `nsenter --net=/proc/<holder-pid>/ns/net -- nft -y list ruleset`, or inspect both `iptables -S` and `ip6tables -S` through the same namespace handle. Expect only the two tuple-scoped rules and default drops. If any verification fails, discard the run rather than reusing the namespace.

Stop the workload first, stop the holder, and release all namespace handles. Linux discards the namespace and its rules after the last reference is gone. Clean up only the fixture-side resources created for the run. Stopping the holder alone does not destroy a namespace still held by another process or handle.
