use anyhow::{Context, Result};
use argon2::{
    password_hash::{phc::PasswordHash, PasswordHasher, PasswordVerifier},
    Argon2, Algorithm, Version, Params,
};
use rusqlite::Connection;

/// Hashes a password using argon2id with recommended params.
/// Returns the encoded hash string (PHC format) for storage in the DB.
/// The salt is generated randomly by the argon2 hasher (requires getrandom).
fn hash_password(password: &str) -> Result<String> {
    let params = Params::new(
        19 * 1024, // memory cost: 19 MiB
        2,          // time cost: 2 iterations
        4,          // parallelism: 4 lanes
        Some(32),   // hash length: 32 bytes
    )
    .map_err(|e| anyhow::anyhow!("Failed to configure argon2 params: {}", e))?;

    let argon2 = Argon2::new(Algorithm::Argon2id, Version::V0x13, params);

    let hash = argon2
        .hash_password(password.as_bytes())
        .map_err(|e| anyhow::anyhow!("Failed to hash password: {}", e))?;

    Ok(hash.to_string())
}

/// Verifies a password against a stored argon2 PHC hash string.
/// The hash params from the parsed PHC string are used instead of what is
/// configured in the Argon2 instance.
fn verify_password(password: &str, stored_hash: &str) -> Result<bool> {
    let parsed_hash = PasswordHash::new(stored_hash)
        .map_err(|e| anyhow::anyhow!("Failed to parse stored password hash: {}", e))?;

    let argon2 = Argon2::default();

    let verified = argon2
        .verify_password(password.as_bytes(), &parsed_hash)
        .is_ok();

    Ok(verified)
}

/// Authenticates a user: verifies the password against the stored hash.
/// Returns true if the password matches, false otherwise.
/// Always callable (self-authentication, no permission check).
pub fn authenticate(conn: &Connection, username: &str, password: &str) -> Result<bool> {
    let stored_hash: String = conn.query_row(
        "SELECT password_hash FROM users WHERE username = ?1",
        (username,),
        |row| row.get(0),
    )
    .with_context(|| format!("Failed to look up user '{}' password hash", username))?;

    let verified = verify_password(password, &stored_hash)?;

    Ok(verified)
}

/// Creates a new user with the given username and password.
/// The password is hashed with argon2id and stored in the DB.
/// Both permission strings start empty (no permissions).
pub fn create_user(conn: &Connection, username: &str, password: &str) -> Result<()> {
    let password_hash = hash_password(password)?;

    conn.execute(
        "INSERT INTO users (username, password_hash, permissions) VALUES (?1, ?2, '')",
        (username, password_hash),
    )
    .with_context(|| format!("Failed to create user '{}'", username))?;

    Ok(())
}

/// Changes a user's password. Verifies the old password first, then sets the new one.
pub fn change_password(conn: &Connection, username: &str, old_password: &str, new_password: &str) -> Result<()> {
    // Verify the old password against the stored hash.
    let stored_hash: String = conn.query_row(
        "SELECT password_hash FROM users WHERE username = ?1",
        (username,),
        |row| row.get(0),
    )
    .with_context(|| format!("Failed to look up user '{}' password hash", username))?;

    let verified = verify_password(old_password, &stored_hash)?;
    if !verified {
        return Err(anyhow::anyhow!("Old password does not match for user '{}'", username));
    }

    // Hash the new password and update the DB.
    let new_hash = hash_password(new_password)?;
    conn.execute(
        "UPDATE users SET password_hash = ?1 WHERE username = ?2",
        (new_hash, username),
    )
    .with_context(|| format!("Failed to update password for user '{}'", username))?;

    Ok(())
}

/// Creates a new group with the given name.
/// The group starts with no permissions (empty string).
pub fn create_group(conn: &Connection, name: &str) -> Result<()> {
    conn.execute(
        "INSERT INTO groups (name, permissions) VALUES (?1, '')",
        (name,),
    )
    .with_context(|| format!("Failed to create group '{}'", name))?;

    Ok(())
}

/// Sets the groups a user belongs to. Replaces the existing group memberships.
pub fn set_groups_for_user(conn: &Connection, username: &str, group_names: &[String]) -> Result<()> {
    // Look up the user ID.
    let user_id: i64 = conn.query_row(
        "SELECT id FROM users WHERE username = ?1",
        (username,),
        |row| row.get(0),
    )
    .with_context(|| format!("Failed to look up user '{}'", username))?;

    // Delete existing group memberships for this user.
    conn.execute(
        "DELETE FROM user_groups WHERE user_id = ?1",
        (user_id,),
    )
    .with_context(|| format!("Failed to delete existing group memberships for user '{}'", username))?;

    // Insert new group memberships.
    for group_name in group_names {
        let group_id: i64 = conn.query_row(
            "SELECT id FROM groups WHERE name = ?1",
            (group_name,),
            |row| row.get(0),
        )
        .with_context(|| format!("Failed to look up group '{}'", group_name))?;

        conn.execute(
            "INSERT INTO user_groups (user_id, group_id) VALUES (?1, ?2)",
            (user_id, group_id),
        )
        .with_context(|| format!("Failed to insert group membership for user '{}' group '{}'", username, group_name))?;
    }

    Ok(())
}

/// Gets the groups a user belongs to. Returns the group names.
pub fn get_groups_for_user(conn: &Connection, username: &str) -> Result<Vec<String>> {
    // Look up the user ID.
    let user_id: i64 = conn.query_row(
        "SELECT id FROM users WHERE username = ?1",
        (username,),
        |row| row.get(0),
    )
    .with_context(|| format!("Failed to look up user '{}'", username))?;

    // Query group names via user_groups join.
    let mut stmt = conn.prepare(
        "SELECT g.name FROM user_groups ug JOIN groups g ON g.id = ug.group_id WHERE ug.user_id = ?1",
    )
    .with_context(|| format!("Failed to prepare query for user '{}'", username))?;

    let group_names: Vec<String> = stmt
        .query_map((user_id,), |row| row.get(0))
        .with_context(|| format!("Failed to query groups for user '{}'", username))?
        .collect::<Result<Vec<_>, rusqlite::Error>>()?;

    Ok(group_names)
}

/// The canonical list of all permission names: the qualified RPC names
/// (`<Service>/<Method>`) that a user or group may be granted.
/// NOTE: `AuthService/ChangeOwnPassword` is deliberately ABSENT from this list.
/// It is always permissible for any authenticated session (self-only, enforced
/// by the daemon) and therefore can never be granted or revoked as a permission.
pub const ALL_PERMISSIONS: &[&str] = &[
    "AuthService/Authenticate",
    "AuthService/ChangePassword",
    "AuthService/CreateGroup",
    "AuthService/CreateUser",
    "AuthService/GetGroupPermissions",
    "AuthService/GetGroupsForUser",
    "AuthService/GetUserPermissions",
    "AuthService/ListGroups",
    "AuthService/ListUsers",
    "AuthService/Logout",
    "AuthService/ResetUserPassword",
    "AuthService/SetGroupPermissions",
    "AuthService/SetGroupsForUser",
    "AuthService/SetUserPermissions",
    "PoolService/AddFile",
    // Each background job has a permission that grants starting it, querying its
    // status, and cancelling it, and another that grants only the status.
    "PoolService/BurnIn",
    "PoolService/BurnInCheck",
    "PoolService/BurnInCheckStatus",
    "PoolService/BurnInStatus",
    "PoolService/CreateDirectory",
    "PoolService/DeleteDirectory",
    "PoolService/DeleteFile",
    "PoolService/FileMetadata",
    "PoolService/Info",
    "PoolService/ListDirectory",
    "PoolService/ReadFile",
    "PoolService/ReadFileStatus",
    "PoolService/Scrub", // Also a background job.
    "PoolService/ScrubStatus",
    "PoolService/SelectiveScrub",
    // Single permission gating the whole atomic upload session protocol
    // (BeginUpload + WriteUploadFile + AbortUpload). There is no point in
    // granting some of those RPCs without the others.
    "PoolService/Upload",
];

/// The special permission entry that grants every RPC.
pub const WILDCARD: &str = "*";

/// Normalizes a comma-separated permissions string: trims whitespace, drops
/// empty entries, deduplicates (preserving first-seen order), and validates
/// that every name is either the wildcard or one of `ALL_PERMISSIONS`. The
/// wildcard grants every RPC and is stored verbatim as "*". Returns the
/// canonical form for storage; fails naming the first bad token.
pub fn normalize_permissions(permissions: &str) -> Result<String> {
    let mut seen = std::collections::HashSet::new();
    let mut out = Vec::new();

    for raw in permissions.split(',') {
        let name = raw.trim();
        if name.is_empty() {
            continue;
        }
        if name == WILDCARD {
            // The wildcard grants every RPC: it is stored verbatim as "*".
            return Ok(WILDCARD.to_string());
        } else if ALL_PERMISSIONS.contains(&name) {
            if seen.insert(name.to_string()) {
                out.push(name.to_string());
            }
        } else {
            return Err(anyhow::anyhow!("Unknown permission '{}'", name));
        }
    }

    Ok(out.join(","))
}

/// Sets a user's own permissions string (comma-separated qualified RPC names).
/// The input is normalized and validated before storage. This does NOT touch
/// the effective_permissions column — that is recomputed at login time.
pub fn set_user_permissions(conn: &Connection, username: &str, permissions: &str) -> Result<()> {
    let normalized = normalize_permissions(permissions)?;

    conn.execute(
        "UPDATE users SET permissions = ?1 WHERE username = ?2",
        (normalized, username),
    )
    .with_context(|| format!("Failed to set permissions for user '{}'", username))?;

    Ok(())
}

/// Computes a user's effective permissions string: the union of his own
/// permissions and the permissions of all groups he belongs to. If any part
/// carries the wildcard, the result is just the wildcard. The union is sorted
/// for deterministic output.
pub fn compute_effective_permissions(conn: &Connection, username: &str) -> Result<String> {
    // Look up the user ID and his own permissions string.
    let (user_id, own_permissions): (i64, String) = conn.query_row(
        "SELECT id, permissions FROM users WHERE username = ?1",
        (username,),
        |row| Ok((row.get(0)?, row.get(1)?)),
    )
    .with_context(|| format!("Failed to look up user '{}'", username))?;

    // Query all group permissions strings for this user.
    let mut stmt = conn.prepare(
        "SELECT g.permissions FROM user_groups ug JOIN groups g ON g.id = ug.group_id WHERE ug.user_id = ?1",
    )
    .with_context(|| format!("Failed to prepare query for user '{}'", username))?;

    let group_permissions: Vec<String> = stmt
        .query_map((user_id,), |row| row.get(0))
        .with_context(|| format!("Failed to query group permissions for user '{}'", username))?
        .collect::<Result<Vec<_>, rusqlite::Error>>()?;

    // Union of own + all group permission names.
    let mut set: std::collections::HashSet<String> = own_permissions
        .split(',')
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect();
    for group_perms in &group_permissions {
        for name in group_perms.split(',').map(|s| s.trim()).filter(|s| !s.is_empty()) {
            set.insert(name.to_string());
        }
    }

    // Wildcard anywhere means everything: report it as the bare "*".
    if set.contains(WILDCARD) {
        return Ok(WILDCARD.to_string());
    }

    let mut sorted: Vec<String> = set.into_iter().collect();
    sorted.sort();
    Ok(sorted.join(","))
}

/// Sets a group's permissions string (comma-separated qualified RPC names).
/// The input is normalized and validated before storage.
pub fn set_group_permissions(conn: &Connection, name: &str, permissions: &str) -> Result<()> {
    let normalized = normalize_permissions(permissions)?;

    conn.execute(
        "UPDATE groups SET permissions = ?1 WHERE name = ?2",
        (normalized, name),
    )
    .with_context(|| format!("Failed to set permissions for group '{}'", name))?;

    Ok(())
}

/// Gets a group's permissions string.
pub fn get_group_permissions(conn: &Connection, name: &str) -> Result<String> {
    let permissions: String = conn.query_row(
        "SELECT permissions FROM groups WHERE name = ?1",
        (name,),
        |row| row.get(0),
    )
    .with_context(|| format!("Failed to look up group '{}'", name))?;

    Ok(permissions)
}

/// Resets a user's password without verifying the old one (admin action).
/// The new password is hashed with argon2id and stored in the DB.
pub fn reset_password(conn: &Connection, username: &str, new_password: &str) -> Result<()> {
    // Verify the user exists so we fail loudly instead of silently no-op'ing.
    conn.query_row(
        "SELECT id FROM users WHERE username = ?1",
        (username,),
        |row| row.get::<_, i64>(0),
    )
    .with_context(|| format!("Failed to look up user '{}'", username))?;

    let new_hash = hash_password(new_password)?;
    conn.execute(
        "UPDATE users SET password_hash = ?1 WHERE username = ?2",
        (new_hash, username),
    )
    .with_context(|| format!("Failed to reset password for user '{}'", username))?;

    Ok(())
}

/// A single user entry: username, own permissions string, and group memberships.
pub struct UserEntry {
    pub username: String,
    pub permissions: String,
    pub group_names: Vec<String>,
}

/// Lists all users with their own permissions and the names of the groups each
/// belongs to. Effective permissions (own + groups union) are not stored — they
/// are computed on demand via `compute_effective_permissions`.
pub fn list_users(conn: &Connection) -> Result<Vec<UserEntry>> {
    let mut stmt = conn.prepare(
        "SELECT username, permissions FROM users ORDER BY username",
    )?;

    let rows: Vec<(String, String)> = stmt
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?
        .collect::<Result<Vec<_>, rusqlite::Error>>()?;

    // Group memberships per user (one query per user is fine at this scale).
    let mut out = Vec::with_capacity(rows.len());
    for (username, permissions) in rows {
        let group_names = get_groups_for_user(conn, &username)?;
        out.push(UserEntry {
            username,
            permissions,
            group_names,
        });
    }

    Ok(out)
}

/// A single group entry: name and permissions string.
pub struct GroupEntry {
    pub name: String,
    pub permissions: String,
}

/// Lists all groups with their permission strings.
pub fn list_groups(conn: &Connection) -> Result<Vec<GroupEntry>> {
    let mut stmt = conn.prepare(
        "SELECT name, permissions FROM groups ORDER BY name",
    )?;

    let out: Vec<GroupEntry> = stmt
        .query_map([], |row| {
            Ok(GroupEntry {
                name: row.get(0)?,
                permissions: row.get(1)?,
            })
        })?
        .collect::<Result<Vec<_>, rusqlite::Error>>()?;

    Ok(out)
}