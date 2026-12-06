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
/// Default permissions bitmask is 0 (no permissions).
pub fn create_user(conn: &Connection, username: &str, password: &str) -> Result<()> {
    let password_hash = hash_password(password)?;

    conn.execute(
        "INSERT INTO users (username, password_hash, permissions_bitmask) VALUES (?1, ?2, 0)",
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
/// Default permissions bitmask is 0 (no permissions).
pub fn create_group(conn: &Connection, name: &str) -> Result<()> {
    conn.execute(
        "INSERT INTO groups (name, permissions_bitmask) VALUES (?1, 0)",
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

/// Sets a user's own permissions bitmask.
pub fn set_user_permissions(conn: &Connection, username: &str, permissions_bitmask: u64) -> Result<()> {
    conn.execute(
        "UPDATE users SET permissions_bitmask = ?1 WHERE username = ?2",
        (permissions_bitmask as i64, username),
    )
    .with_context(|| format!("Failed to set permissions for user '{}'", username))?;

    Ok(())
}

/// Gets a user's effective permissions bitmask.
/// Permissions are OR-masked: a user's effective permissions are his own
/// bitwise-ORed the permissions of all the groups he belongs to.
pub fn get_user_permissions(conn: &Connection, username: &str) -> Result<u64> {
    // Look up the user ID and his own permissions bitmask.
    let (user_id, own_permissions): (i64, i64) = conn.query_row(
        "SELECT id, permissions_bitmask FROM users WHERE username = ?1",
        (username,),
        |row| Ok((row.get(0)?, row.get(1)?)),
    )
    .with_context(|| format!("Failed to look up user '{}'", username))?;

    // Query all group permissions bitmask values for this user.
    let mut stmt = conn.prepare(
        "SELECT g.permissions_bitmask FROM user_groups ug JOIN groups g ON g.id = ug.group_id WHERE ug.user_id = ?1",
    )
    .with_context(|| format!("Failed to prepare query for user '{}'", username))?;

    let group_permissions: Vec<i64> = stmt
        .query_map((user_id,), |row| row.get(0))
        .with_context(|| format!("Failed to query group permissions for user '{}'", username))?
        .collect::<Result<Vec<_>, rusqlite::Error>>()?;

    // OR-mask: user's own permissions bitwise-ORed with all group permissions.
    let effective = own_permissions as u64;
    let effective = group_permissions
        .iter()
        .fold(effective, |acc, &gp| acc | (gp as u64));

    Ok(effective)
}

/// Sets a group's permissions bitmask.
pub fn set_group_permissions(conn: &Connection, name: &str, permissions_bitmask: u64) -> Result<()> {
    conn.execute(
        "UPDATE groups SET permissions_bitmask = ?1 WHERE name = ?2",
        (permissions_bitmask as i64, name),
    )
    .with_context(|| format!("Failed to set permissions for group '{}'", name))?;

    Ok(())
}

/// Gets a group's permissions bitmask.
pub fn get_group_permissions(conn: &Connection, name: &str) -> Result<u64> {
    let permissions_bitmask: i64 = conn.query_row(
        "SELECT permissions_bitmask FROM groups WHERE name = ?1",
        (name,),
        |row| row.get(0),
    )
    .with_context(|| format!("Failed to look up group '{}'", name))?;

    Ok(permissions_bitmask as u64)
}