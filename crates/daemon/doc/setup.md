# Daemon setup and configuration

The daemon is a constantly running gRPC server that manages and uses an
*existing* pool. It exposes the pool's operations over a configurable TCP
endpoint with TLS, so that different kinds of clients (web, native, etc.) can
interact with the pool using standard gRPC tooling.

The daemon works on an existing pool only. Creating pools and vdisks is out of
scope: use the `shoddy-raid` CLI (`create`, `create-vdisk`) for that.

## Prerequisites

- A built `shoddy-raid` workspace (see `README.txt` for the libudev requirement
  on Linux).
- An existing pool: a SQLite database created by `shoddy-raid create` plus its
  disk files/devices.
- A writable location for the auth database (created automatically on first
  run).

## Building

```sh
cargo build --workspace
```

This builds the `daemon` crate (the gRPC server), the `web` crate (the web
interface; see `crates/web/doc/setup.md` for its setup and configuration), and
the `certgen` crate (used to generate self-signed TLS certificates).

## Configuration file

The daemon is configured with a single JSON file. The path to this file is
passed on the command line (see [Running](#running)).

### Top-level fields

| Field            | Type     | Required | Description                                                                 |
|------------------|----------|----------|-----------------------------------------------------------------------------|
| `endpoint`       | string   | yes      | TCP address to listen on, e.g. `"0.0.0.0:9000"` or `"127.0.0.1:9000"`.      |
| `pool_db_path`   | string   | yes      | Path to the SQLite database of the *existing* pool to serve.                |
| `auth_db_path`   | string   | yes      | Path to the SQLite auth database (users/groups/permissions). Created if it does not exist. |
| `tls_config`     | object   | no       | TLS settings. If omitted, the daemon listens in plaintext (no TLS).         |
| `beacon_port`    | number   | yes      | UDP port the daemon broadcasts its beacon on, e.g. `9001`. Web servers listen on this port to discover daemons. |
| `beacon_interval_seconds` | number | yes  | Interval in seconds between UDP beacon broadcasts (e.g. `5`).               |

### `tls_config` fields

| Field             | Type   | Description                                                                 |
|-------------------|--------|-----------------------------------------------------------------------------|
| `cert_path`       | string | Path to a PEM certificate. Must be paired with `key_path`.                  |
| `key_path`        | string | Path to a PEM private key. Must be paired with `cert_path`.                 |
| `cert_gen_params` | object | If `cert_path`/`key_path` are not given, generate a self-signed certificate with these parameters. |

Exactly one of the two modes must be configured: either provide
`cert_path` + `key_path`, or provide `cert_gen_params`. If `tls_config` is
present but neither mode is configured, the daemon falls back to plaintext.

### `cert_gen_params` fields

| Field           | Type   | Description                                                                 |
|-----------------|--------|-----------------------------------------------------------------------------|
| `subject_name`  | string | Common name (CN) for the generated certificate, e.g. `"localhost"`.         |
| `validity_days` | number | Validity duration in days.                                                  |
| `cert_out_path` | string | Optional path to write the generated certificate (PEM) to, so clients can trust it (use it as a CA root). If omitted, the certificate is only held in memory. |

### Example: auto-generated self-signed certificate

```json
{
  "endpoint": "0.0.0.0:9000",
  "pool_db_path": "/srv/pool/pool.db",
  "auth_db_path": "/srv/pool/auth.db",
  "beacon_port": 9001,
  "beacon_interval_seconds": 5,
  "tls_config": {
    "cert_gen_params": {
      "subject_name": "localhost",
      "validity_days": 365,
      "cert_out_path": "/srv/pool/server.pem"
    }
  }
}
```

### Example: externally provided certificate

```json
{
  "endpoint": "127.0.0.1:9000",
  "pool_db_path": "/srv/pool/pool.db",
  "auth_db_path": "/srv/pool/auth.db",
  "beacon_port": 9001,
  "beacon_interval_seconds": 5,
  "tls_config": {
    "cert_path": "/etc/shoddy-raid/server.pem",
    "key_path": "/etc/shoddy-raid/server.key"
  }
}
```

### Example: plaintext (no TLS)

```json
{
  "endpoint": "127.0.0.1:9000",
  "pool_db_path": "/srv/pool/pool.db",
  "auth_db_path": "/srv/pool/auth.db",
  "beacon_port": 9001,
  "beacon_interval_seconds": 5
}
```

Plaintext is only recommended for local development or trusted networks.

## Running

The daemon can be started either through the `shoddy-raid` CLI or directly via
the `daemon` binary.

### Via the `shoddy-raid` CLI

```sh
shoddy-raid daemon --config /path/to/daemon.json
```

### Via the `daemon` binary directly

```sh
cargo run -p daemon -- --config /path/to/daemon.json
```

On startup the daemon:

1. Opens the existing pool database (`pool_db_path`).
2. Opens (or creates) the auth database (`auth_db_path`) and initializes its
   schema.
3. Loads or generates the TLS identity.
4. Spawns a UDP beacon broadcaster: it sends a JSON payload
   (`{daemon_id, endpoint}`) to `255.255.255.255:<beacon_port>` every
   `beacon_interval_seconds`, so web servers on the subnet can discover it.
5. Listens on `endpoint`, serving both `PoolService` and `AuthService`.

## RPC surface

The protocol is defined in `crates/daemon/proto/pool.proto` and
`crates/daemon/proto/auth.proto` (package `shoddyraid`).

### `PoolService`

| RPC               | Type              | Description                                                                 |
|-------------------|-------------------|-----------------------------------------------------------------------------|
| `Info`            | unary             | Pool geometry, capacity, efficiency, and disk information.                  |
| `ReadFile`        | server-streaming  | Reads a file back from the pool. Streams 1 MiB max contiguous data chunks, followed by a final chunk carrying status (unrecoverable superblocks, whole-file hash match, aborted-and-deleted). |
| `AddFile`         | unary             | Adds a local file to the pool. Returns whether it replaced an existing file. |
| `AddDirectory`    | unary             | Recursively adds a local directory to the pool.                             |
| `DeleteFile`      | unary             | Deletes a file from the pool (DB record removal, superblock reset).         |
| `Scrub`           | unary             | Whole-pool integrity check and repair. Supports `dry_run`.                  |
| `SelectiveScrub`  | unary             | Integrity check on a selection of files. **Not implemented yet** — returns `UNIMPLEMENTED` ("not implemented"). |
| `FileMetadata`    | unary             | Stored whole-file hash, superblock IDs, and file size for a path.           |
| `ReadFileStatus`  | unary             | Lightweight metadata-only read: status fields (hash match, unrecoverable superblocks, aborted) without delivering data. |

### `AuthService`

| RPC                    | Description                                                                 |
|------------------------|-----------------------------------------------------------------------------|
| `CreateUser`           | Creates a user with a password (hashed with argon2id).                      |
| `ChangePassword`       | Changes a user's password (verifies the old password first).                |
| `CreateGroup`          | Creates a group.                                                            |
| `SetGroupsForUser`     | Sets the groups a user belongs to (replaces existing memberships).          |
| `GetGroupsForUser`     | Returns the groups a user belongs to.                                       |
| `SetUserPermissions`   | Sets a user's own permissions bitmask.                                      |
| `GetUserPermissions`   | Returns a user's *effective* permissions bitmask (see below).               |
| `SetGroupPermissions`  | Sets a group's permissions bitmask.                                         |
| `GetGroupPermissions`  | Returns a group's permissions bitmask.                                      |

## Authentication and permissions

The auth database is an independent SQLite file with three tables:

- `users` — username, argon2id password hash, own permissions bitmask.
- `groups` — name, permissions bitmask.
- `user_groups` — membership join table.

Permissions are **OR-masked**: a user's effective permissions are his own
bitmask bitwise-ORed with the bitmasks of all the groups he belongs to. For
example, if a user has own permissions `0b0001` and belongs to a group with
permissions `0b0010`, his effective permissions are `0b0011`.

Permissions only control the *callability* of RPC methods; they do not control
access to the file system or to specific files within the pool.

## Setting up the root account and group

The workspace root provides a script that sets up the root account and root
group in the daemon's auth database via `sqlite3`, both with unrestricted
permissions:

```sh
./setup-root.sh
```

Options:

- `--auth-db /path/to/auth.db` — use a different auth database path.

Defaults:

- Auth DB `/srv/pool/auth.db`.
- Username `root`, default password `root`.
- Group name `root`, unrestricted permissions (all 64 bits set).
- root user own permissions unrestricted; membership in group root.
- Effective permissions verified as unrestricted (OR-mask of own + group).

Note: SQLite stores integers as signed 64-bit, so the "unrestricted" mask is
stored as `-1` (i64); the daemon reads it back as `i64 -> u64` =
`18446744073709551615` (all 64 bits set). The script inserts `-1` and verifies
the effective permissions against `-1`.

Requires the `sqlite3` CLI (Debian: `sudo apt-get install sqlite3`). The
script inserts the user, group, and membership rows directly via sqlite3. The
root password hash is hard-coded in the script (computed via the tiny example
binary `crates/daemon/examples/hash_password.rs`; the salt is fixed so the
hash is deterministic). The hash_password example is kept for computing hashes
of other passwords. If the auth DB file does not exist, the script creates it
and applies the schema (`crates/daemon/doc/auth_schema.txt`).

The root account's default password is `root` — the user is expected to change
it once they log in (via the `ChangePassword` RPC).

## Clients

Any gRPC client can talk to the daemon. The proto files in
`crates/daemon/proto/` are the canonical protocol definition; generate client
stubs from them in the language of your choice.

For TLS with an auto-generated self-signed certificate, point the client at the
certificate written to `cert_gen_params.cert_out_path` and use it as the trust
root (CA). For example, with `grpcurl`:

```sh
grpcurl -cacert /srv/pool/server.pem -d '{}' \
  localhost:9000 shoddyraid.PoolService/Info
```

A Rust smoke-test client is provided at
`crates/daemon/examples/smoke_client.rs`; it exercises every RPC and can be run
against a live daemon:

```sh
cargo run -p daemon --example smoke_client -- https://127.0.0.1:9000
```

## Installing as a system service (Debian)

The workspace root provides an install script that installs the daemon binary
and creates a systemd service that runs the daemon at system startup:

```sh
sudo ./install.sh
```

Options:

- `--config /path/to/daemon.json` — use an existing config file instead of the
  default one created at `/etc/shoddy-raid/daemon.json`.
- `--service-name NAME` — use a different systemd unit name.

Defaults:

- Binary installed to `/usr/local/bin/shoddy-raid-daemon`.
- Service name `shoddy-raid-daemon`, unit at
  `/etc/systemd/system/shoddy-raid-daemon.service`.
- Default config at `/etc/shoddy-raid/daemon.json` (plaintext, no TLS) is
  created if missing — edit it to set your pool DB path and TLS settings before
  the service starts serving real data.
- The service is enabled at boot (`systemctl enable`) and started immediately.

Check status with:

```sh
systemctl status shoddy-raid-daemon
```

## Notes

- The daemon never creates pools or vdisks; it only opens an existing pool.
- `ReadFile` streams data in chunks of at most 1 MiB, so files larger than the
  default gRPC message limit are handled without special client configuration.
- The auth database is created and its schema initialized automatically on
  first startup; no manual setup is required.
