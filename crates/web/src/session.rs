use anyhow::Result;
use std::collections::HashMap;
use tokio::sync::RwLock;

/// The session manager holds a map of session token -> authenticated username.
/// When a browser client authenticates successfully, a session token is generated
/// and mapped to the username. Subsequent API calls attach the username as tonic
/// gRPC metadata key "shoddyraid-username" so the daemon can enforce permissions.
pub struct SessionManager {
    /// Map of session token -> username.
    sessions: RwLock<HashMap<String, String>>,
}

impl SessionManager {
    /// Creates a session manager.
    pub fn new() -> Self {
        Self {
            sessions: RwLock::new(HashMap::new()),
        }
    }

    /// Registers a session: maps a session token to an authenticated username.
    /// Returns the session token (generated randomly).
    pub async fn register(&self, username: &str) -> Result<String> {
        // Generate a random session token. Use a simple hex-encoded random bytes.
        let token = {
            use rand::RngCore;
            let mut rng = rand::thread_rng();
            let mut bytes = [0u8; 16];
            rng.fill_bytes(&mut bytes);
            hex::encode(bytes)
        };

        let mut sessions = self.sessions.write().await;
        sessions.insert(token.clone(), username.to_string());

        Ok(token)
    }

    /// Looks up a session token; returns the authenticated username if valid.
    pub async fn lookup(&self, token: &str) -> Result<Option<String>> {
        let sessions = self.sessions.read().await;
        Ok(sessions.get(token).cloned())
    }

    /// Removes a session token (logout).
    pub async fn remove(&self, token: &str) -> Result<()> {
        let mut sessions = self.sessions.write().await;
        sessions.remove(token);
        Ok(())
    }
}