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
| `CreateDirectory` | unary             | Creates an empty directory in the pool filesystem. Idempotent for existing directories — returns `created=false`; errors with `ALREADY_EXISTS` if the path exists as a file. |
| `DeleteFile`      | unary             | Deletes a file from the pool (DB record removal, superblock reset).         |
| `DeleteDirectory` | unary             | Recursively deletes a directory and everything it contains (files free their physical records and superblocks when no longer referenced; subdirectories are removed depth-first), all in one atomic transaction. Idempotent for absent paths — returns success; errors if the path exists as a file rather than a directory. |
| `Scrub`           | unary             | Starts a whole-pool integrity check and repair in the background. Supports `dry_run`. |
| `ScrubStatus`     | unary             | Progress of the current scrub, or the outcome of the last one.              |
| `CancelScrub`     | unary             | Tells the scrub to stop. Its state is `JOB_STATE_CANCELLING` until it has.  |
| `BurnIn`          | unary             | Starts writing random data to every unused superblock in the background. The pool is read-only meanwhile: write requests fail with `FAILED_PRECONDITION`. |
| `BurnInStatus`    | unary             | Progress of the current burn-in, or the outcome of the last one.            |
| `CancelBurnIn`    | unary             | Tells the burn-in to stop, like `CancelScrub`.                              |
| `BurnInCheck`     | unary             | Starts reading the entire pool in the background, counting an error against every degraded or unreadable superblock. |
| `BurnInCheckStatus` | unary           | Progress of the current burn-in check, or the outcome of the last one.      |
| `CancelBurnInCheck` | unary           | Tells the burn-in check to stop, like `CancelScrub`.                        |
| `SelectiveScrub`  | unary             | Integrity check on a selection of files. **Not implemented yet** — returns `UNIMPLEMENTED` ("not implemented"). |
| `FileMetadata`    | unary             | Stored whole-file hash, superblock IDs, and file size for a path.           |
| `ReadFileStatus`  | unary             | Lightweight metadata-only read: status fields (hash match, unrecoverable superblocks, aborted) without delivering data. |

Scrub, burn-in and burn-in check are background jobs. Only one can be active at a
time; starting another fails with `FAILED_PRECONDITION`. A job interrupted by the
daemon ending resumes when the daemon is next started.

Each job has two permissions. The one named after the job (`PoolService/Scrub`,
`PoolService/BurnIn`, `PoolService/BurnInCheck`) grants starting, querying and
cancelling it. The one named after its status RPC (`PoolService/ScrubStatus`,
`PoolService/BurnInStatus`, `PoolService/BurnInCheckStatus`) grants only
querying it. `*Status` RPCs thus accept either of the two.

### `AuthService`

| RPC                    | Description                                                                 |
|------------------------|-----------------------------------------------------------------------------|
| `CreateUser`           | Creates a user with a password (hashed with argon2id).                      |
| `ChangePassword`       | Changes a user's password, verifying the old one first. Gated by the `AuthService/ChangePassword` permission — an admin operation that may target any user. |
| `ChangeOwnPassword`    | Changes the caller's OWN password (verifies the old one first). Always permissible for any authenticated session — never gated by permissions, and strictly self-only (the daemon rejects a username that does not match the session owner). |
| `CreateGroup`          | Creates a group.                                                            |
| `SetGroupsForUser`     | Sets the groups a user belongs to (replaces existing memberships).          |
| `GetGroupsForUser`     | Returns the groups a user belongs to.                                       |
| `Authenticate`         | Verifies username/password; issues the session token used on all other calls. Always callable (no permission check). |
| `Logout`               | Invalidates a session token. Always callable for an existing session.       |
| `ListUsers`            | Lists users with their own permissions and group memberships.               |
| `ListGroups`           | Lists groups with their permission strings.                                 |
| `ResetUserPassword`    | Resets a user's password without knowing the old one (admin action).        |
| `SetUserPermissions`   | Sets a user's own permissions string (comma-separated qualified RPC names). |
| `GetUserPermissions`   | Returns a user's *effective* permissions string (see below).                |
| `SetGroupPermissions`  | Sets a group's permissions string.                                          |
| `GetGroupPermissions`  | Returns a group's permissions string.                                       |

## Authentication and permissions

The auth database is an independent SQLite file with three tables:

- `users` — username, argon2id password hash, own permissions string.
- `groups` — name, permissions string.
- `user_groups` — membership join table.

Permissions are **comma-separated qualified RPC names**, e.g.
`PoolService/ReadFile,AuthService/ListUsers`. The special entry `*` grants
every RPC; it is **stored verbatim** in the DB column (a stored value may be a
bare `*`). A user's *effective* permissions are the union of his own permissions and
the permissions of all the groups he belongs to. For example, a user with own
permissions `PoolService/ReadFile` in a group holding `PoolService/Info`
effectively has both.

**Enforcement**: every RPC except `Authenticate` and `Logout` requires a valid
session token (issued by `Authenticate`, sent as the `shoddyraid-session`
metadata key) whose permission set contains `*` or that RPC's qualified name;
otherwise the daemon returns `PERMISSION_DENIED`. The effective set is computed
**at login time** and fixed for the session — a user must log in again for
permission changes to take effect. Effective permissions are not stored; they
are deducible from the own/group permission strings.

## Setting up the root account and group

The workspace root provides a script that sets up the root account and root
group in the daemon's auth database via `sqlite3`, both with unrestricted
permissions:

```sh
./setup-root.sh /path/to/auth.db
```

The auth DB path is a single mandatory positional argument. Fixed values:

- Username `root`, default password `root`.
- Group name `root`, unrestricted permissions (the bare `*` wildcard, stored verbatim).
- root user own permissions unrestricted (`*`); membership in group root.
- Both permission strings verified to hold the `*` wildcard after insertion.

Requires the `sqlite3` CLI (Debian: `sudo apt-get install sqlite3`). The
script inserts the user, group, and membership rows directly via sqlite3. The
root password hash is hard-coded in the script (computed via the tiny example
binary `crates/daemon/examples/hash_password.rs`; the salt is fixed so the
hash is deterministic). The hash_password example is kept for computing hashes
of other passwords. If the auth DB file does not exist, the script creates it
and applies the schema (`crates/daemon/doc/auth_schema.txt`).

The root account's default password is `root` — the user is expected to change
it once they log in (via the ungated, self-only `ChangeOwnPassword` RPC).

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
