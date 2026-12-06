//! A tiny client used to compute an argon2id password hash for direct DB writes.
//! Prints the PHC-format hash string of the password given on the command line.
//! Used by the workspace-root `setup-root.sh` script to insert the root account
//! row into the auth database via sqlite3.

use anyhow::Result;
use argon2::{
    password_hash::PasswordHasher,
    Argon2, Algorithm, Version, Params,
};

fn main() -> Result<()> {
    let password = std::env::args().nth(1).unwrap_or_else(|| "root".to_string());

    // Same params as the daemon's auth::hash_password: argon2id, V0x13,
    // 19 MiB memory cost, 2 iterations, 4 parallelism, 32-byte hash length.
    let params = Params::new(
        19 * 1024,
        2,
        4,
        Some(32),
    )
    .map_err(|e| anyhow::anyhow!("Failed to configure argon2 params: {}", e))?;

    let argon2 = Argon2::new(Algorithm::Argon2id, Version::V0x13, params);

    let hash = argon2
        .hash_password(password.as_bytes())
        .map_err(|e| anyhow::anyhow!("Failed to hash password: {}", e))?;

    println!("{}", hash.to_string());

    Ok(())
}