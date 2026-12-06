#!/usr/bin/env bash
#
# shoddy-raid root account setup script.
#
# Sets up the root account and root group in the daemon's auth database via
# sqlite3, both with unrestricted permissions. The default password for the
# root account is "root"; the user is expected to change it once they log in.
#
# Usage:
#   ./setup-root.sh [--auth-db /path/to/auth.db]
#
# Defaults:
#   - Auth DB: /srv/pool/auth.db (the daemon's auth database)
#   - Username: root, default password: "root"
#   - Group name: root, unrestricted permissions
#   - root user own permissions: unrestricted (all bits set)
#   - root user membership: group root

set -euo pipefail

AUTH_DB="/srv/pool/auth.db"
USERNAME="root"
DEFAULT_PASSWORD="root"
GROUP_NAME="root"
# Unrestricted permissions: all 64 bits set (u64 mask 18446744073709551615).
# SQLite stores integers as signed 64-bit, so the stored value is -1 (i64),
# which the daemon reads back as i64 -> u64 = 18446744073709551615 (full mask).
UNRESTRICTED_MASK=-1
# The argon2id hash of the root password "root" (hard-coded, computed via the
# hash_password example binary; the salt is fixed so the hash is deterministic).
ROOT_PASSWORD_HASH='$argon2id$v=19$m=19456,t=2,p=4$arAvbB8xedWziHn/iblSSA$p6l0KOI7sdNYvhTAzQDPtWWvZm4MXkATx4dwTJ1bibU'

# Parse arguments.
while [[ $# -gt 0 ]]; do
    case "$1" in
        --auth-db)
            AUTH_DB="$2"
            shift 2
            ;;
        *)
            echo "Unknown argument: $1" >&2
            exit 1
            ;;
    esac
done

# Ensure the sqlite3 CLI is available.
if ! command -v sqlite3 >/dev/null 2>&1; then
    echo "The sqlite3 CLI is required. Install it: sudo apt-get install sqlite3" >&2
    exit 1
fi

# Ensure the auth DB exists and has the schema. The daemon creates the auth DB
# and initializes its schema on first startup; if the DB file does not exist,
# create it and apply the schema via sqlite3.
if [[ ! -f "$AUTH_DB" ]]; then
    mkdir -p "$(dirname "$AUTH_DB")"
    sqlite3 "$AUTH_DB" < crates/daemon/doc/auth_schema.txt
    echo "Created auth DB at $AUTH_DB with schema."
fi


# Insert the root user row (unrestricted own permissions, hard-coded hash).
sqlite3 "$AUTH_DB" \
    "INSERT INTO users (username, password_hash, permissions_bitmask) VALUES ('$USERNAME', '$ROOT_PASSWORD_HASH', $UNRESTRICTED_MASK);"
echo "Inserted user '$USERNAME' with unrestricted own permissions."

# Insert the root group row (unrestricted permissions).
sqlite3 "$AUTH_DB" \
    "INSERT INTO groups (name, permissions_bitmask) VALUES ('$GROUP_NAME', $UNRESTRICTED_MASK);"
echo "Inserted group '$GROUP_NAME' with unrestricted permissions."

# Insert the membership join row: root user belongs to group root.
sqlite3 "$AUTH_DB" \
    "INSERT INTO user_groups (user_id, group_id) SELECT u.id, g.id FROM users u, groups g WHERE u.username = '$USERNAME' AND g.name = '$GROUP_NAME';"
echo "Inserted membership: user '$USERNAME' in group '$GROUP_NAME'."

# Verify the root user's effective permissions are unrestricted (OR-mask of
# own permissions with all group permissions).
EFF="$(sqlite3 "$AUTH_DB" \
    "SELECT (u.permissions_bitmask | COALESCE((SELECT SUM(g.permissions_bitmask) FROM user_groups ug JOIN groups g ON g.id = ug.group_id WHERE ug.user_id = u.id), 0)) FROM users u WHERE u.username = '$USERNAME';")"
if [[ "$EFF" != "$UNRESTRICTED_MASK" ]]; then
    echo "Verification failed: effective permissions = $EFF (expect $UNRESTRICTED_MASK)" >&2
    exit 1
fi
echo "Verified: root user effective permissions = $UNRESTRICTED_MASK (unrestricted)."

echo "Root account and group set up in auth DB at $AUTH_DB."
echo "The root account's default password is 'root' — change it once logged in."
