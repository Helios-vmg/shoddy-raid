# Web server setup and configuration

The `web` crate is an axum HTTP server that serves the browser SPA frontend
from a static directory. The browser talks **directly** to the daemon via
gRPC-Web (no proxy hop); the web server's own `/api/...` routes remain as a
backend HTTP→gRPC bridge for non-browser clients. It also listens for UDP
beacon datagrams on the daemon's beacon port so it can discover running
daemons.

The web server connects to an already-running daemon; see
`crates/daemon/doc/setup.md` for how to build and configure that.

## Building

```sh
cargo build -p web
```

### Frontend bundle (required for the browser UI)

The frontend lives in `crates/web/static/` (`index.html`, `app.js`,
`style.css`). The generated gRPC-Web client stubs (`js/*_pb.js`,
`js/*_grpc_web_pb.js`) are CommonJS modules and cannot be loaded by the
browser directly, so they must be bundled into a single browser-ready script:

```sh
cd crates/web/static
npm install        # only if node_modules/ is missing (it is committed; skip otherwise)
node build.js      # generates bundle.js from node_modules + js/
```

`build.js` needs Node.js at **build time only** — the deployed web server host
does not need Node. It bundles `google-protobuf`, `grpc-web`, and the four
generated stub files into `bundle.js`, which exposes the `proto` global that
`app.js` depends on (`index.html` loads `bundle.js` before `app.js`).

Two notes about what `build.js` handles for you:

- **Generator/runtime version skew**: the stubs were generated with a newer
  protobuf generator than the vendored `google-protobuf@3.21.x` runtime and
  call two reader methods it lacks (`readStringRequireUtf8`,
  `readPackableUint64Into`). The bundle applies the shim in `js/pb_compat.js`
  to patch both onto the shared `BinaryReader` prototype.
- **Rebuild after regenerating stubs**: if you re-run protoc against
  `crates/daemon/proto/*.proto`, run `node build.js` again before deploying.

Commit the generated `bundle.js` (`.gitignore` only excludes `/target`) so a
deploy host without Node can serve it directly.

## Configuration file

The web server is configured with a single JSON file, passed on the command
line (see [Running](#running)).

| Field                    | Type   | Required | Description                                                                 |
|--------------------------|--------|----------|-----------------------------------------------------------------------------|
| `beacon_port`            | number | yes      | UDP port to listen on for daemon beacon datagrams. Must match the daemon's `beacon_port`, e.g. `9001`. |
| `manual_endpoint_override` | string | no     | If set, connect directly to this endpoint (e.g. `"http://127.0.0.1:9000"`) instead of relying on beacon discovery. Leave unset for automatic discovery. |
| `static_dir`             | string | yes      | Path to the static directory containing the frontend files (`index.html`, `app.js`, `style.css`). |

Example (automatic discovery — no override needed):

```json
{
  "beacon_port": 9001,
  "static_dir": "crates/web/static"
}
```

## Running

```sh
cargo run -p web -- --config /path/to/web.json
```

The web server listens on `0.0.0.0:8080` (currently a fixed default; the
listen address is not yet configurable) and prints its bound address on
startup.

## Connecting to the daemon

There are two independent connections, and **both** now resolve their endpoint
from the UDP beacon (no hardcoded port required):

### How discovery works

The daemon broadcasts a JSON beacon over UDP to `255.255.255.255:<beacon_port>`:

```json
{ "daemon_id": "...", "endpoint": "<listen host>:<port>", "tls": true|false, "tls_cert_pem": null }
```

(`tls` is populated from the daemon's TLS config; `tls_cert_pem` is currently a
placeholder — always `null` — so TLS daemons are discovered by URL/scheme but
the browser still needs to trust the certificate separately.)

The web server's beacon listener (`crates/web/src/beacon.rs`) receives each
datagram and records the **UDP source IP** as `daemon_host`. This matters: the
`endpoint` field is the daemon's *listen* address (e.g. `0.0.0.0:9443`), whose
host part is not routable from other machines — but the UDP source IP is the
daemon's real outbound interface, so it is the address a browser can actually
reach. `DiscoveredDaemon::browser_url()` combines them into a usable URL
(`http(s)://<source_ip>:<port>`, scheme chosen by the `tls` flag).

### Web server → daemon (backend `/api/...` routes)

- If `manual_endpoint_override` is set, the web server connects to that
  endpoint directly.
- Otherwise it waits briefly for beacon discovery and uses the first discovered
  daemon with a usable URL (including its TLS cert if present). Only if no
  beacon arrives does it fall back to `http://127.0.0.1:9000`.

tonic's channel connect is lazy (no TCP until the first RPC), so this never
blocks startup even when the daemon is not yet reachable.

### Browser → daemon (gRPC-Web, direct)

The browser connects **directly** to the daemon's gRPC-Web endpoint — it does
not go through the web server. The endpoint is resolved in `app.js`
(`resolveDaemonEndpoint()`) with this precedence:

1. `window.SHODDY_DAEMON_ENDPOINT` (set via a `<script>` tag before `app.js`,
   e.g. `https://raid-test:9443`), or
2. the `?daemon=<url>` query parameter, or
3. **beacon discovery**: `GET /api/daemon-endpoint` returns the discovered
   daemons (each with a browser-reachable URL built from the UDP source IP +
   port + TLS scheme); the first usable one is used, or
4. last-resort fallback: same host as the page, port `9000`, scheme matching
   the page (`http`/`https`).

The gRPC clients are created lazily (after discovery resolves), so the browser
always targets the discovered endpoint rather than a fixed port.

Because this is a cross-origin request (different port = different origin), the
daemon answers the browser's CORS preflight: it applies a permissive
`tower-http` CORS layer as its outermost service layer, so no extra client-side
work is needed. Authentication still happens at the RPC level (`Authenticate`
verifies credentials).

Consequences to keep in mind:

- The daemon must be reachable from the *browser's* machine (not just the web
  server host), on its configured endpoint.
- If the daemon runs with TLS, point the browser at an `https://` URL and make
  sure the browser trusts the certificate (self-signed certs require a manual
  trust exception or a trusted CA). The beacon's `tls` flag drives the scheme;
  the cert is still needed by the browser to validate it.
- Discovery requires the daemon and web server to share the same UDP broadcast
  domain (same subnet/VLAN) so the beacon datagram reaches the listener.
