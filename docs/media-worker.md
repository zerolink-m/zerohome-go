# Standalone Linux media worker

`zerohome-media-worker` takes **no arguments** and serves one live generation. It does not open a camera, resolve the source, read the database, authenticate a caller, or restart ingest. A trusted supervisor must bind the media and descriptor to the same camera and generation. The descriptor alone cannot prove where the bytes came from.

## Inherited descriptors

Use three distinct anonymous byte-stream pipes in this order (`exec.Cmd.ExtraFiles` on Linux). Directions are from the worker's perspective. Do not use files, named FIFOs, sockets, packet pipes, duplicate ends or loopbacks. The worker sets nonblocking mode on the adopted ends for deadlines and cancellation.

| fd | Mode | Contract |
| --- | --- | --- |
| 3 | read | Continuous fragmented MP4: initialization followed by complete fragments. Keep open while live. EOF or invalid input ends the generation; no final flush is promised. |
| 4 | read | One sensitive source descriptor, at most 16 KiB including separators. Write it and close the writer; EOF must arrive within five seconds of the worker starting the read. |
| 5 | write | Sensitive binary `workerpipe` output. Drain concurrently; blocked writes have a two-second deadline. Not stdout, a raw MP4 file or a standalone playlist. |

FD 4 contains seven fields separated by six NUL bytes, with no newline or added terminator:

```text
ZHSRC1 NUL camera-id NUL address NUL port NUL path NUL username NUL password
```

Use a positive canonical decimal int64 ID and canonical decimal port 1–65535. Supply separate RTSP source fields, not a URL; `ingest.RTSPSource` validates them and the path must not contain `://`. Empty credentials still need their field separators. Preserve the exact source bytes, including path spelling.

The first validated output write prefixes a 48-byte header: `ZHMEDIA1`, the big-endian uint64 camera ID, then a SHA-256 digest of those first 16 bytes and the address, decimal port, path, username and password in order, each prefixed by its big-endian uint64 byte length. Compare against `workerpipe.EncodeHeader` for the expected source before accepting `stagingpipe` records (init, fragments and HLS snapshots). The digest is credential-derived, **not** a MAC. Do not log, publish or persist either pipe's secrets, the header or media. Failure can leave empty or truncated output; discard incomplete records.

## Launch and shutdown

- Give the worker inert standard streams and no other descriptors. Close the supervisor's copies of transferred ends promptly, including all redundant writers. Linux `close_range(CLOSE_RANGE_CLOEXEC)` support and permission are required; the worker fails closed without it. Marking descriptors close-on-exec prevents leaks into FFmpeg but does not close stray copies in the worker itself.
- Start with a minimal, trusted environment. The worker clears its environment and selects `/usr/bin/ffmpeg` via `PATH=/usr/bin`. The child receives that PATH, a fresh private `TMPDIR` under `/tmp` and its HLS working directory as `PWD`. No source fields are supplied to FFmpeg. It reads a separate media pipe on stdin; stdout and stderr go to `/dev/null`. The worker does not print application errors. Clearing the environment after startup does not protect against loader/runtime settings or erase initial process memory.
- Provide trusted binaries and libraries, a dedicated unprivileged identity, restricted process visibility, no network access, and an isolated, quota-limited `/tmp` without permissive default ACLs. The worker sets umask `0077` and creates a mode-0700 scratch root with a private HLS subdirectory. Ordinary shutdown waits for the direct child and removes scratch. Output EOF can precede cleanup; wait for worker exit. Cleanup failure is not a clean stop.
- `SIGTERM`, `SIGINT` and `SIGHUP` request cancellation, not reload. Normal cancellation exits 0; configuration, input, child and output failures normally exit 1. Treat every exit as terminal. Bound startup, resource use and shutdown externally. Contain and reap the whole process tree, stop the upstream producer, and discard private scratch after crashes or forced kills. The worker is not a sandbox. Use fresh pipes and a newly verified source binding for each restart.
