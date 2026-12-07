#!/usr/bin/env bash
#
# shoddy-raid root account setup script.
#
# Sets up the root account and root group in the daemon's auth database via
# sqlite3, both with unrestricted permissions. The default password for the
# root account is "root"; the user is expected to change it once they log in.
#
# Usage:
#   ./setup-root.sh /path/to/auth.db
#
# Fixed values:
#   - Username: root, default password: "root"
#   - Group name: root, unrestricted permissions
#   - root user own permissions: unrestricted ("*" wildcard grants every RPC,
#     stored verbatim in the DB column)
#   - root user membership: group root

set -euo pipefail

if [[ $# -ne 1 ]]; then
    echo "Usage: $0 /path/to/auth.db" >&2
    exit 1
fi

AUTH_DB="$1"
USERNAME="root"
DEFAULT_PASSWORD="root"
GROUP_NAME="root"
# Unrestricted permissions: the bare "*" wildcard grants every RPC. The daemon
# stores it verbatim in the DB column and treats it as all-permissions when
# computing effective permissions, so no expansion is needed here.
UNRESTRICTED_PERMS="*"
# The argon2id hash of the root password "root" (hard-coded, computed via the
# hash_password example binary; the salt is fixed so the hash is deterministic).
ROOT_PASSWORD_HASH='$argon2id$v=19$m=19456,t=2,p=4$arAvbB8xedWziHn/iblSSA$p6l0KOI7sdNYvhTAzQDPtWWvZm4MXkATx4dwTJ1bibU'

# Ensure the sqlite3 CLI is available.
if ! command -v sqlite3 >/dev/null 2>&1; then
    echo "The sqlite3 CLI is required. Install it: sudo apt-get install sqlite3" >&2
    exit 1
fi

# Insert the root user row (unrestricted own permissions, hard-coded hash).
sqlite3 "$AUTH_DB" \
    "INSERT INTO users (username, password_hash, permissions) VALUES ('$USERNAME', '$ROOT_PASSWORD_HASH', '$UNRESTRICTED_PERMS');"
echo "Inserted user '$USERNAME' with unrestricted own permissions."

# Insert the root group row (unrestricted permissions).
sqlite3 "$AUTH_DB" \
    "INSERT INTO groups (name, permissions) VALUES ('$GROUP_NAME', '$UNRESTRICTED_PERMS');"
echo "Inserted group '$GROUP_NAME' with unrestricted permissions."

# Insert the membership join row: root user belongs to group root.
sqlite3 "$AUTH_DB" \
    "INSERT INTO user_groups (user_id, group_id) SELECT u.id, g.id FROM users u, groups g WHERE u.username = '$USERNAME' AND g.name = '$GROUP_NAME';"
echo "Inserted membership: user '$USERNAME' in group '$GROUP_NAME'."

# Verify the root user's own and group permissions are unrestricted.
OWN="$(sqlite3 "$AUTH_DB" \
    "SELECT permissions FROM users WHERE username = '$USERNAME';")"
GRP="$(sqlite3 "$AUTH_DB" \
    "SELECT permissions FROM groups WHERE name = '$GROUP_NAME';")"
if [[ "$OWN" != "$UNRESTRICTED_PERMS" || "$GRP" != "$UNRESTRICTED_PERMS" ]]; then
    echo "Verification failed: user perms = $OWN, group perms = $GRP (expect $UNRESTRICTED_PERMS)" >&2
    exit 1
fi
echo "Verified: root user and group hold the '*' wildcard (unrestricted)."

echo "Root account and group set up in auth DB at $AUTH_DB."
echo "The root account's default password is 'root' — change it once logged in."
