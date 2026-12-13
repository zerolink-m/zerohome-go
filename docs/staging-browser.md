# Optional React browser session test

Run this separately from [the Go staging smoke](staging-e2e.md). It exercises the existing React account UI against the current Go executable and a fresh migrated MySQL database. It neither enables full staging nor tests cameras, media, providers, onboarding, or legacy-token exchange.

## Run offline

Use a disposable, non-production Linux machine. Review `/opt/zerocams-react` **HEAD**, its tracked build inputs, and the local tool/dependency copies before running. The runner exports the React source and build inputs from that commit, copies the installed React `node_modules` to scratch, checks installed package versions against the exported lock, and builds there with a single same-origin `/v1` HTTP server and no failover. Package version checks do not replace trusting the local install. It does not read the React working tree's `.env*`, copy its existing `dist`, modify either frontend source or installed dependencies, run npm, or fetch missing packages.

Prerequisites:

- Node 24, trusted React dependencies already installed at `/opt/zerocams-react/node_modules`, and absolute paths to a trusted local `playwright-core` package directory (1.48+ for WebSocket interception) and compatible executable Chromium with its host runtime libraries. No browser downloads are attempted.
- Bash, Git, GNU `timeout`, `ip`, `unshare`, `nsenter`, and permission to create and enter network namespaces on the local Docker host (typically root). Build commands run in empty network namespaces.
- Docker Engine 28+ at `/var/run/docker.sock` with isolated internal bridge support and the preloaded images specified in [the Go staging smoke](staging-e2e.md): `mysql:8.4.8`, `alpine:3.23.3`, and the migration image at OCI revision `2d9667fa5862e34a8cf7240a017bc40a61cc5a61`. No pulls, external Docker context, or existing database. Go 1.26.8 and cached Go modules are required.

```sh
/opt/zerohome-go/scripts/staging/browser/run.sh \
  /absolute/path/to/playwright-core \
  /absolute/path/to/cached/chrome-linux64/chrome
```

The Go API and frontend gateway bind to loopback in the disposable Go container's network namespace. The driver and fresh Chromium profile run in that namespace on the host filesystem, not in the host network namespace. The Docker network has no published ports or default routes and contains only fixture containers; no production services or credentials are used. The pinned Python image applies the schema only; the Python app is never started. Chromium blocks service workers, WebSockets, and requests outside the exact frontend origin. Within that origin, only the account/session API calls and the frontend's startup metadata reads are allowed through `/v1`. The loopback gateway forwards allowed API responses from Go without substituting content or following redirects. An intercepted `.invalid` request verifies that the browser route guard ran; any other disallowed attempt fails the run. There is no media or external traffic.

## What pass means

1. Verify the fresh Go version marker and register a random `example.test` account in the disposable schema through Go. Only a non-authentication onboarding flag is set in browser storage, so login returns to `/account` without exercising initial setup.
2. Opening `/account` anonymously redirects to `/login`; Go separately rejects the anonymous sessions request.
3. Submit the real React login form. Observe the actual login response, verify that React sends its distinct bearer to `/v1/users/me`, and verify that the fixture profile renders. Reload `/account` to verify the bearer survives reload, then expand the sessions section and check that the browser session renders from Go's session list.
4. Confirm logout in the UI and require a successful Go logout response. Verify browser storage is cleared, the protected route redirects again, Go rejects the old bearer with the original user agent, and the independent registration session still works.

Missing prerequisites, isolation or assertion failures, and cleanup failures return nonzero. No credentials, tokens, response bodies, screenshots, or browser traces are retained by the test. Normal completion and signals clean up resources. After a hard kill or Docker failure, remove only the exact `zerohome-browser.*` names reported or identified for that run (`-go`, `-migrate`, `-mysql`, their matching network, and scratch directory); do not prune or use wildcards. The existing `scripts/staging/run.sh` and `probe.py` are unchanged.
