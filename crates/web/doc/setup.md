# Web server setup and configuration

The `web` crate is an axum HTTP server that serves the browser SPA frontend
from a static directory and proxies browser API calls to the daemon's gRPC
services (auth management, pool browsing). It also listens for UDP beacon
datagrams on the daemon's beacon port so it can discover running daemons.

The web server connects to an already-running daemon; see
`crates/daemon/doc/setup.md` for how to build and configure that.

## Building

```sh
cargo build -p web
```

The frontend lives in `crates/web/static/` (`index.html`, `app.js`,
`style.css`) and declares npm dependencies (`grpc-web`, `google-protobuf`) in
its own `package.json`. Install them there if you want to use the gRPC-Web
client:

```sh
cd crates/web/static && npm install
```

## Configuration file

The web server is configured with a single JSON file, passed on the command
line (see [Running](#running)).

| Field                    | Type   | Required | Description                                                                 |
|--------------------------|--------|----------|-----------------------------------------------------------------------------|
| `beacon_port`            | number | yes      | UDP port to listen on for daemon beacon datagrams. Must match the daemon's `beacon_port`, e.g. `9001`. |
| `manual_endpoint_override` | string | no     | If set, connect directly to this endpoint (e.g. `"http://127.0.0.1:9000"`) instead of relying on beacon discovery. |
| `static_dir`             | string | yes      | Path to the static directory containing the frontend files (`index.html`, `app.js`, `style.css`). |

Example:

```json
{
  "beacon_port": 9001,
  "manual_endpoint_override": "http://127.0.0.1:9000",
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

- If `manual_endpoint_override` is set, the web server connects to that
  endpoint directly at startup.
- Otherwise it waits briefly for beacon discovery. **Not implemented yet** —
  auto-discovery currently falls back to connecting to `http://127.0.0.1:9000`,
  so use `manual_endpoint_override` until discovery is complete.

The daemon's beacon payload carries `{daemon_id, endpoint}`; the optional
TLS certificate field in the payload is a placeholder and not yet populated,
so discovered daemons are assumed to be reachable as configured (plaintext or
with a separately trusted cert).
