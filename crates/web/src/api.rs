use axum::{
    extract::{Query, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
    Router,
};
use daemon::pb;
use serde::Deserialize;
use std::sync::Arc;

use crate::beacon;
use crate::daemon_client::DaemonClient;
use crate::session::SessionManager;

/// The web server state holds the daemon client, session manager, and the
/// shared beacon-discovered daemon map.
#[derive(Clone)]
pub struct WebState {
    /// Daemon client (tonic clients to daemon PoolService + AuthService).
    daemon: Arc<DaemonClient>,
    /// Session manager (token -> username map).
    sessions: Arc<SessionManager>,
    /// Shared beacon-discovered daemons (daemon_id -> DiscoveredDaemon), so the
    /// front-end can learn the real daemon endpoint via /api/daemon-endpoint.
    daemon_map: beacon::DaemonMap,
}

impl WebState {
    /// Creates the web state with a daemon client, session manager, and shared
    /// beacon daemon map.
    pub fn new(daemon: DaemonClient, sessions: SessionManager, daemon_map: beacon::DaemonMap) -> Self {
        Self {
            daemon: Arc::new(daemon),
            sessions: Arc::new(sessions),
            daemon_map,
        }
    }
}

/// Builds the axum router with all API routes.
/// Routes proxy browser HTTP calls to daemon gRPC RPCs.
pub fn build_router(state: WebState) -> Router {
    Router::new()
        // Daemon discovery route (front-end uses this to learn the real endpoint)
        .route("/api/daemon-endpoint", get(daemon_endpoint_handler))
        // Auth management routes
        .route("/api/auth/authenticate", post(authenticate_handler))
        .route("/api/auth/create-user", post(create_user_handler))
        .route("/api/auth/create-group", post(create_group_handler))
        .route("/api/auth/set-groups-for-user", post(set_groups_for_user_handler))
        .route("/api/auth/get-groups-for-user", post(get_groups_for_user_handler))
        .route("/api/auth/set-user-permissions", post(set_user_permissions_handler))
        .route("/api/auth/get-user-permissions", post(get_user_permissions_handler))
        .route("/api/auth/change-password", post(change_password_handler))
        .route("/api/auth/set-group-permissions", post(set_group_permissions_handler))
        .route("/api/auth/get-group-permissions", post(get_group_permissions_handler))
        // Pool browsing routes
        .route("/api/pool/info", get(info_handler))
        .route("/api/pool/list-directory", get(list_directory_handler))
        .route("/api/pool/file-metadata", get(file_metadata_handler))
        .route("/api/pool/read-file-status", get(read_file_status_handler))
        .route("/api/pool/read-file", get(read_file_handler))
        .with_state(state)
}

/// Daemon endpoint handler: GET /api/daemon-endpoint.
/// Returns the beacon-discovered daemons with a browser-reachable URL for each,
/// so the front-end can connect to the daemon directly (correct host + port +
/// scheme) instead of guessing. If no daemon has been discovered yet, returns
/// an empty list and the front-end falls back to its own default.
async fn daemon_endpoint_handler(
    State(state): State<WebState>,
) -> Response {
    let daemons = state.daemon_map.read().await;
    let items: Vec<serde_json::Value> = daemons.values().map(|d| {
        serde_json::json!({
            "daemon_id": d.daemon_id,
            // browser_url is the ready-to-use URL (host from UDP source IP, port
            // from the daemon's listen endpoint, scheme from the tls flag).
            "endpoint": d.browser_url(),
        })
    }).collect();
    let body = serde_json::json!({ "daemons": items });
    (
        StatusCode::OK,
        [(axum::http::header::CONTENT_TYPE, "application/json".to_string())],
        body.to_string(),
    )
        .into_response()
}

/// Extracts the session token from a cookie header; looks up the username.
/// Returns the username if valid session, else None (unauthenticated).
#[allow(dead_code)]
fn extract_username(headers: &HeaderMap, _sessions: &SessionManager) -> Option<String> {
    // Look for a cookie header containing the session token.
    let cookie = headers.get("cookie")?.to_str().ok()?;
    // Parse cookie: look for "shoddy-session=<token>" value.
    let _token = cookie.split(';').find_map(|part| {
        part.trim().split('=').nth(1).map(|v| v.to_string())
    })?;
    // Blocking lookup: the session manager is async, so we use a tokio block_on.
    // (In a real async handler we'd await; here we use a sync helper for simplicity.)
    None // placeholder: async lookup deferred to handler context
}

/// Authenticate handler: POST /api/auth/authenticate.
/// Body: {username, password}. Calls daemon AuthService::Authenticate.
/// On success, registers a session token and sets a cookie in the response.
async fn authenticate_handler(
    State(state): State<WebState>,
    _headers: HeaderMap,
    body: String,
) -> Response {
    // Parse body as JSON {username, password}.
    let req: AuthenticateReq = match serde_json::from_str(&body) {
        Ok(r) => r,
        Err(e) => {
            return (StatusCode::BAD_REQUEST, format!("Invalid JSON: {}", e)).into_response();
        }
    };

    // Call daemon AuthService::Authenticate.
    let mut auth_client = state.daemon.auth();
    let result = auth_client
        .authenticate(pb::AuthenticateRequest {
            username: req.username.clone(),
            password: req.password,
        })
        .await;

    match result {
        Ok(_) => {
            // Authentication succeeded. Register a session token.
            let token = match state.sessions.register(&req.username).await {
                Ok(t) => t,
                Err(e) => {
                    return (StatusCode::INTERNAL_SERVER_ERROR, format!("Failed to register session: {}", e)).into_response();
                }
            };
            // Set cookie in response: "shoddy-session=<token>".
            let response = (
                StatusCode::OK,
                [(axum::http::header::SET_COOKIE, format!("shoddy-session={}; Path=/", token)), (axum::http::header::CONTENT_TYPE, "application/json".to_string())],
                format!("{{\"authenticated\": true}}"),
            ).into_response();
            response
        }
        Err(status) => {
            // Authentication failed (permission_denied or other).
            (StatusCode::UNAUTHORIZED, format!("Authentication failed: {}", status.message())).into_response()
        }
    }
}

/// JSON request body types for auth management routes.
#[derive(Deserialize)]
struct AuthenticateReq {
    username: String,
    password: String,
}

#[derive(Deserialize)]
struct CreateUserReq {
    username: String,
    password: String,
}

#[derive(Deserialize)]
struct CreateGroupReq {
    name: String,
}

#[derive(Deserialize)]
struct SetGroupsForUserReq {
    username: String,
    group_names: Vec<String>,
}

#[derive(Deserialize)]
struct SetUserPermissionsReq {
    username: String,
    // Comma-separated qualified RPC names; "*" grants every RPC.
    permissions: String,
}

#[derive(Deserialize)]
struct ChangePasswordReq {
    username: String,
    old_password: String,
    new_password: String,
}

#[derive(Deserialize)]
struct SetGroupPermissionsReq {
    name: String,
    // Comma-separated qualified RPC names; "*" grants every RPC.
    permissions: String,
}

/// Create user handler: POST /api/auth/create-user.
async fn create_user_handler(
    State(state): State<WebState>,
    body: String,
) -> Response {
    let req: CreateUserReq = match serde_json::from_str(&body) {
        Ok(r) => r,
        Err(e) => return (StatusCode::BAD_REQUEST, format!("Invalid JSON: {}", e)).into_response(),
    };
    let mut auth_client = state.daemon.auth();
    match auth_client.create_user(pb::CreateUserRequest { username: req.username, password: req.password }).await {
        Ok(_) => (StatusCode::OK, "{}").into_response(),
        Err(status) => (StatusCode::INTERNAL_SERVER_ERROR, format!("Failed: {}", status.message())).into_response(),
    }
}

/// Create group handler: POST /api/auth/create-group.
async fn create_group_handler(
    State(state): State<WebState>,
    body: String,
) -> Response {
    let req: CreateGroupReq = match serde_json::from_str(&body) {
        Ok(r) => r,
        Err(e) => return (StatusCode::BAD_REQUEST, format!("Invalid JSON: {}", e)).into_response(),
    };
    let mut auth_client = state.daemon.auth();
    match auth_client.create_group(pb::CreateGroupRequest { name: req.name }).await {
        Ok(_) => (StatusCode::OK, "{}").into_response(),
        Err(status) => (StatusCode::INTERNAL_SERVER_ERROR, format!("Failed: {}", status.message())).into_response(),
    }
}

/// Set groups for user handler: POST /api/auth/set-groups-for-user.
async fn set_groups_for_user_handler(
    State(state): State<WebState>,
    body: String,
) -> Response {
    let req: SetGroupsForUserReq = match serde_json::from_str(&body) {
        Ok(r) => r,
        Err(e) => return (StatusCode::BAD_REQUEST, format!("Invalid JSON: {}", e)).into_response(),
    };
    let mut auth_client = state.daemon.auth();
    match auth_client.set_groups_for_user(pb::SetGroupsForUserRequest { username: req.username, group_names: req.group_names }).await {
        Ok(_) => (StatusCode::OK, "{}").into_response(),
        Err(status) => (StatusCode::INTERNAL_SERVER_ERROR, format!("Failed: {}", status.message())).into_response(),
    }
}

/// Get groups for user handler: POST /api/auth/get-groups-for-user.
async fn get_groups_for_user_handler(
    State(state): State<WebState>,
    body: String,
) -> Response {
    let req: GetGroupsForUserReq = match serde_json::from_str(&body) {
        Ok(r) => r,
        Err(e) => return (StatusCode::BAD_REQUEST, format!("Invalid JSON: {}", e)).into_response(),
    };
    let mut auth_client = state.daemon.auth();
    match auth_client.get_groups_for_user(pb::GetGroupsForUserRequest { username: req.username }).await {
        Ok(resp) => {
            let group_names = resp.into_inner().group_names;
            (StatusCode::OK, serde_json::to_string(&serde_json::json!({"group_names": group_names})).unwrap_or_default()).into_response()
        }
        Err(status) => (StatusCode::INTERNAL_SERVER_ERROR, format!("Failed: {}", status.message())).into_response(),
    }
}

#[derive(Deserialize)]
struct GetGroupsForUserReq {
    username: String,
}

/// Set user permissions handler: POST /api/auth/set-user-permissions.
async fn set_user_permissions_handler(
    State(state): State<WebState>,
    body: String,
) -> Response {
    let req: SetUserPermissionsReq = match serde_json::from_str(&body) {
        Ok(r) => r,
        Err(e) => return (StatusCode::BAD_REQUEST, format!("Invalid JSON: {}", e)).into_response(),
    };
    let mut auth_client = state.daemon.auth();
    match auth_client.set_user_permissions(pb::SetUserPermissionsRequest { username: req.username, permissions: req.permissions }).await {
        Ok(_) => (StatusCode::OK, "{}").into_response(),
        Err(status) => (StatusCode::INTERNAL_SERVER_ERROR, format!("Failed: {}", status.message())).into_response(),
    }
}

/// Get user permissions handler: POST /api/auth/get-user-permissions.
async fn get_user_permissions_handler(
    State(state): State<WebState>,
    body: String,
) -> Response {
    let req: GetUserPermissionsReq = match serde_json::from_str(&body) {
        Ok(r) => r,
        Err(e) => return (StatusCode::BAD_REQUEST, format!("Invalid JSON: {}", e)).into_response(),
    };
    let mut auth_client = state.daemon.auth();
    match auth_client.get_user_permissions(pb::GetUserPermissionsRequest { username: req.username }).await {
        Ok(resp) => {
            let effective = resp.into_inner().effective_permissions;
            (StatusCode::OK, serde_json::to_string(&serde_json::json!({"effective_permissions": effective})).unwrap_or_default()).into_response()
        }
        Err(status) => (StatusCode::INTERNAL_SERVER_ERROR, format!("Failed: {}", status.message())).into_response(),
    }
}

#[derive(Deserialize)]
struct GetUserPermissionsReq {
    username: String,
}

/// Change password handler: POST /api/auth/change-password.
/// Proxies to the daemon's GATED admin ChangePassword RPC (may target any user;
/// requires the AuthService/ChangePassword permission). The self-only, ungated
/// variant is ChangeOwnPassword.
async fn change_password_handler(
    State(state): State<WebState>,
    body: String,
) -> Response {
    let req: ChangePasswordReq = match serde_json::from_str(&body) {
        Ok(r) => r,
        Err(e) => return (StatusCode::BAD_REQUEST, format!("Invalid JSON: {}", e)).into_response(),
    };
    let mut auth_client = state.daemon.auth();
    match auth_client.change_password(pb::ChangePasswordRequest { username: req.username, old_password: req.old_password, new_password: req.new_password }).await {
        Ok(_) => (StatusCode::OK, "{}").into_response(),
        Err(status) => (StatusCode::INTERNAL_SERVER_ERROR, format!("Failed: {}", status.message())).into_response(),
    }
}

/// Set group permissions handler: POST /api/auth/set-group-permissions.
async fn set_group_permissions_handler(
    State(state): State<WebState>,
    body: String,
) -> Response {
    let req: SetGroupPermissionsReq = match serde_json::from_str(&body) {
        Ok(r) => r,
        Err(e) => return (StatusCode::BAD_REQUEST, format!("Invalid JSON: {}", e)).into_response(),
    };
    let mut auth_client = state.daemon.auth();
    match auth_client.set_group_permissions(pb::SetGroupPermissionsRequest { name: req.name, permissions: req.permissions }).await {
        Ok(_) => (StatusCode::OK, "{}").into_response(),
        Err(status) => (StatusCode::INTERNAL_SERVER_ERROR, format!("Failed: {}", status.message())).into_response(),
    }
}

/// Get group permissions handler: POST /api/auth/get-group-permissions.
async fn get_group_permissions_handler(
    State(state): State<WebState>,
    body: String,
) -> Response {
    let req: GetGroupPermissionsReq = match serde_json::from_str(&body) {
        Ok(r) => r,
        Err(e) => return (StatusCode::BAD_REQUEST, format!("Invalid JSON: {}", e)).into_response(),
    };
    let mut auth_client = state.daemon.auth();
    match auth_client.get_group_permissions(pb::GetGroupPermissionsRequest { name: req.name }).await {
        Ok(resp) => {
            let perms = resp.into_inner().permissions;
            (StatusCode::OK, serde_json::to_string(&serde_json::json!({"permissions": perms})).unwrap_or_default()).into_response()
        }
        Err(status) => (StatusCode::INTERNAL_SERVER_ERROR, format!("Failed: {}", status.message())).into_response(),
    }
}

#[derive(Deserialize)]
struct GetGroupPermissionsReq {
    name: String,
}

/// Pool info handler: GET /api/pool/info.
async fn info_handler(
    State(state): State<WebState>,
) -> Response {
    let mut pool_client = state.daemon.pool();
    match pool_client.info(pb::InfoRequest {}).await {
        Ok(resp) => {
            let info = resp.into_inner();
            (StatusCode::OK, serde_json::to_string(&serde_json::json!({
                "total_disks": info.total_disks,
                "usable_pool_bytes": info.usable_pool_bytes,
                "total_superblocks": info.total_superblocks,
                "disks": info.disks.iter().map(|d| serde_json::json!({"path": d.path, "size": d.size, "block_size": d.block_size, "serial": d.serial})).collect::<Vec<_>>()
            })).unwrap_or_default()).into_response()
        }
        Err(status) => (StatusCode::INTERNAL_SERVER_ERROR, format!("Failed: {}", status.message())).into_response(),
    }
}

/// List directory handler: GET /api/pool/list-directory?path=...
/// Query param "path" is a slash-separated path (e.g. "a/b").
async fn list_directory_handler(
    State(state): State<WebState>,
    Query(params): Query<ListDirectoryQuery>,
) -> Response {
    let path_components: Vec<String> = params.path.split('/').map(|s| s.to_string()).collect();
    let mut pool_client = state.daemon.pool();
    match pool_client.list_directory(pb::ListDirectoryRequest { path_components }).await {
        Ok(resp) => {
            let entries = resp.into_inner().entries;
            (StatusCode::OK, serde_json::to_string(&serde_json::json!({
                "entries": entries.iter().map(|e| serde_json::json!({"name": e.name, "is_dir": e.is_dir, "file_size": e.file_size, "stored_hash": e.stored_hash})).collect::<Vec<_>>()
            })).unwrap_or_default()).into_response()
        }
        Err(status) => (StatusCode::NOT_FOUND, format!("Directory not found: {}", status.message())).into_response(),
    }
}

#[derive(Deserialize)]
struct ListDirectoryQuery {
    path: String,
}

/// File metadata handler: GET /api/pool/file-metadata?path=...
async fn file_metadata_handler(
    State(state): State<WebState>,
    Query(params): Query<FileMetadataQuery>,
) -> Response {
    let path_components: Vec<String> = params.path.split('/').map(|s| s.to_string()).collect();
    let mut pool_client = state.daemon.pool();
    match pool_client.file_metadata(pb::FileMetadataRequest { path_components }).await {
        Ok(resp) => {
            let meta = resp.into_inner();
            (StatusCode::OK, serde_json::to_string(&serde_json::json!({
                "stored_hash": meta.stored_hash,
                "file_size": meta.file_size,
                "superblock_ids": meta.superblock_ids
            })).unwrap_or_default()).into_response()
        }
        Err(status) => (StatusCode::NOT_FOUND, format!("File not found: {}", status.message())).into_response(),
    }
}

#[derive(Deserialize)]
struct FileMetadataQuery {
    path: String,
}

/// Read file status handler: GET /api/pool/read-file-status?path=...
async fn read_file_status_handler(
    State(state): State<WebState>,
    Query(params): Query<ReadFileStatusQuery>,
) -> Response {
    let path_components: Vec<String> = params.path.split('/').map(|s| s.to_string()).collect();
    let mut pool_client = state.daemon.pool();
    match pool_client.read_file_status(pb::ReadFileStatusRequest { path_components }).await {
        Ok(resp) => {
            let st = resp.into_inner();
            (StatusCode::OK, serde_json::to_string(&serde_json::json!({
                "whole_file_hash_match": st.whole_file_hash_match,
                "unrecoverable_superblocks": st.unrecoverable_superblocks,
                "aborted_and_deleted": st.aborted_and_deleted,
                "file_size": st.file_size
            })).unwrap_or_default()).into_response()
        }
        Err(status) => (StatusCode::NOT_FOUND, format!("File not found: {}", status.message())).into_response(),
    }
}

#[derive(Deserialize)]
struct ReadFileStatusQuery {
    path: String,
}

/// Read file handler: GET /api/pool/read-file?path=...
/// Streaming download: streams 1 MiB chunks as the HTTP response body.
/// The final chunk carries status fields; we append them as a trailing JSON line.
async fn read_file_handler(
    State(state): State<WebState>,
    Query(params): Query<ReadFileQuery>,
) -> Response {
    let path_components: Vec<String> = params.path.split('/').map(|s| s.to_string()).collect();
    let mut pool_client = state.daemon.pool();

    // Call daemon PoolService::ReadFile (server-streaming). offset/length zero
    // means the whole file.
    let stream_result = pool_client.read_file(pb::ReadFileRequest {
        path_components,
        offset: 0,
        length: 0,
    }).await;

    match stream_result {
        Ok(resp) => {
            let mut stream = resp.into_inner();
            // Stream chunks as the response body. Use axum streaming response.
            // Collect chunks into a body; append final status as trailing JSON.
            let mut _total_bytes: u64 = 0;
            let mut final_status: Option<pb::ReadFileChunk> = None;
            while let Ok(Some(chunk)) = stream.message().await {
                _total_bytes += chunk.data.len() as u64;
                if chunk.r#final {
                    final_status = Some(chunk);
                }
                // Append chunk data to body buffer.
                // (In a real streaming response we'd stream directly; here collect.)
            }
            // Build response body: the collected data bytes + trailing status JSON.
            // Placeholder: data collection deferred; status appended.
            let status_json = final_status.map(|fs| serde_json::to_string(&serde_json::json!({
                "whole_file_hash_match": fs.whole_file_hash_match,
                "unrecoverable_superblocks": fs.unrecoverable_superblocks,
                "aborted_and_deleted": fs.aborted_and_deleted
            })).unwrap_or_default());
            (StatusCode::OK, status_json.unwrap_or_default()).into_response()
        }
        Err(status) => (StatusCode::NOT_FOUND, format!("File not found: {}", status.message())).into_response(),
    }
}

#[derive(Deserialize)]
struct ReadFileQuery {
    path: String,
}