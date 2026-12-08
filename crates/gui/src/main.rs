//! Cross-platform native GUI for shoddy-raid.
//!
//! egui/eframe immediate-mode UI. A dedicated tokio runtime runs on a
//! background thread; the UI sends `Command`s to it and receives `Event`s back
//! over mpsc channels, polled each frame in the egui update loop. No async
//! code runs inside egui callbacks.
//!
//! Features (full web-UI parity plus upload):
//!   - Login / logout (session token kept in memory, attached to every call)
//!   - Pool details (Info)
//!   - Browser with breadcrumb + file download (ReadFile stream)
//!   - Upload a file or directory (BeginUpload -> per-file WriteUploadFile ->
//!     auto-commit; Cancel -> AbortUpload)
//!   - Delete a file (DeleteFile)
//!   - Scrub (dry-run toggle)
//!   - Admin tools: users/groups/permissions, reset password, change own password
//!   - Daemon discovery via the daemon's UDP beacon (same mechanism the web UI
//!     uses): a listener thread collects beacon offers and the login screen
//!     lists them for selection. CLI args still override: [endpoint] [ca_cert].

use anyhow::Result;
use daemon::pb;
use eframe::egui;
use std::io::Write;
use std::path::PathBuf;
use std::sync::mpsc as std_mpsc;

mod client;
use client::{stream_upload_file, with_session};

// ---------------------------------------------------------------------------
// Commands sent from the UI to the background worker.
// ---------------------------------------------------------------------------
enum Command {
    /// (Re)connect the worker to a daemon endpoint. Sent before every Login so
    /// the user can switch daemons from the beacon-discovered list.
    /// `tls_cert_pem` is the cert PEM advertised in the daemon's beacon offer
    /// (web-UI parity): for TLS daemons discovered via beacon it is used as
    /// the trust anchor directly, no CA file needed. `ca_cert_path` remains
    /// as a fallback for CLI-specified endpoints.
    Connect { endpoint: String, tls_cert_pem: Option<String>, ca_cert_path: Option<String> },
    Login { username: String, password: String },
    Logout,
    Info,
    ListDir { path: Vec<String> },
    Download { path: Vec<String>, save_to: PathBuf },
    BeginUpload {
        dst_root: Vec<String>,
        entries: Vec<UploadEntry>,
        all_or_nothing: i64,
    },
    /// Uploads the given local files to the given session (reads them and
    /// streams chunks via WriteUploadFile).
    UploadFiles {
        session_id: String,
        entries: Vec<UploadEntry>,
    },
    AbortUpload { session_id: String },
    DeleteFile { path: Vec<String> },
    Scrub { dry_run: bool },
    ListUsers,
    ListGroups,
    ListPermissions,
    CreateUser { username: String, password: String },
    CreateGroup { name: String },
    SetGroupsForUser { username: String, group_names: Vec<String> },
    SetUserPermissions { username: String, permissions: String },
    SetGroupPermissions { name: String, permissions: String },
    ResetUserPassword { username: String, new_password: String },
    ChangeOwnPassword { username: String, old_password: String, new_password: String },
}

/// A file to upload: its local source path, its destination path (relative to
/// dst_root), and its size.
#[derive(Clone)]
struct UploadEntry {
    source_path: PathBuf,
    path_components: Vec<String>,
    file_size: u64,
}

// ---------------------------------------------------------------------------
// Events sent from the background worker back to the UI.
// ---------------------------------------------------------------------------
enum Event {
    ConnectOk { endpoint: String },
    ConnectErr { message: String },
    LoginOk { token: String, username: String },
    LoginErr { message: String },
    LogoutOk,
    InfoOk { info: pb::InfoResult },
    InfoErr { message: String },
    ListDirOk { path: Vec<String>, entries: Vec<pb::ListDirectoryEntry> },
    ListDirErr { message: String },
    DownloadOk { path: Vec<String>, message: String },
    DownloadErr { message: String },
    BeginUploadOk {
        session_id: String,
        committed: bool,
        files_committed: u64,
        stored_bytes: u64,
    },
    BeginUploadErr { message: String },
    WriteFileOk {
        received_bytes: u64,
        complete: bool,
        committed: bool,
        files_committed: u64,
        stored_bytes: u64,
    },
    WriteFileErr { message: String },
    AbortUploadOk,
    AbortUploadErr { message: String },
    DeleteFileOk { path: Vec<String> },
    DeleteFileErr { message: String },
    ScrubOk { result: pb::ScrubResult },
    ScrubErr { message: String },
    ListUsersOk { users: Vec<pb::UserEntry> },
    ListUsersErr { message: String },
    ListGroupsOk { groups: Vec<pb::GroupEntry> },
    ListGroupsErr { message: String },
    ListPermissionsOk { permissions: Vec<String> },
    ListPermissionsErr { message: String },
    CreateUserOk,
    CreateUserErr { message: String },
    CreateGroupOk,
    CreateGroupErr { message: String },
    SetGroupsForUserOk,
    SetGroupsForUserErr { message: String },
    SetUserPermissionsOk,
    SetUserPermissionsErr { message: String },
    SetGroupPermissionsOk,
    SetGroupPermissionsErr { message: String },
    ResetUserPasswordOk,
    ResetUserPasswordErr { message: String },
    ChangeOwnPasswordOk,
    ChangeOwnPasswordErr { message: String },
}

// ---------------------------------------------------------------------------
// Background worker: owns the tokio runtime, the daemon client, and the token.
// The client is established lazily on the first Connect command (sent by the
// login screen), so a failed initial connection never kills the worker — the
// user can pick another beacon-discovered daemon and retry.
// ---------------------------------------------------------------------------
fn spawn_worker(
    endpoint: String,
    ca_cert: Option<String>,
    cmd_rx: std_mpsc::Receiver<Command>,
    evt_tx: std_mpsc::Sender<Event>,
) {
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Runtime::new().expect("failed to start tokio runtime");
        runtime.block_on(async move {
            // Default endpoint/cert (CLI args). Used only if a command arrives
            // before any Connect; the login screen always sends Connect first.
            let default_endpoint = endpoint;
            let default_cert = ca_cert;
            let mut client: Option<client::DaemonClient> = None;
            let mut token: Option<String> = None;

            while let Ok(cmd) = cmd_rx.recv() {
                match cmd {
                    Command::Connect { endpoint, tls_cert_pem, ca_cert_path } => {
                        // Drop any previous session: the token belongs to the
                        // old daemon and is meaningless on a new one.
                        token = None;
                        // Prefer the beacon-advertised cert (inline PEM); fall
                        // back to reading a CA file from disk if only a path
                        // was provided (CLI endpoint).
                        let mut cert_pem: Option<String> = tls_cert_pem.clone();
                        if cert_pem.is_none() {
                            if let Some(p) = &ca_cert_path {
                                match std::fs::read_to_string(p) {
                                    Ok(c) => cert_pem = Some(c),
                                    Err(e) => {
                                        evt_tx.send(Event::ConnectErr { message: format!("Failed to read CA cert {}: {}", p, e) }).ok();
                                    }
                                }
                            }
                        }
                        match client::DaemonClient::connect(&endpoint, cert_pem.as_deref()).await {
                            Ok(c) => {
                                client = Some(c);
                                evt_tx.send(Event::ConnectOk { endpoint }).ok();
                            }
                            Err(e) => {
                                evt_tx.send(Event::ConnectErr { message: format!("Failed to connect to {}: {}", endpoint, e) }).ok();
                            }
                        }
                    }
                    Command::Logout => {
                        if let (Some(c), Some(t)) = (&client, token.clone()) {
                            let _ = c.auth().logout(with_session(pb::LogoutRequest { token: t.clone() }, &t)).await;
                        }
                        token = None;
                        evt_tx.send(Event::LogoutOk).ok();
                    }
                    Command::Login { username, password } => {
                        // Resolve the client: use the connected one if present,
                        // otherwise connect to the CLI default endpoint.
                        let c = match &client {
                            Some(c) => c.clone(),
                            None => match client::DaemonClient::connect(&default_endpoint, default_cert.as_deref()).await {
                                Ok(c) => { client = Some(c.clone()); c }
                                Err(e) => {
                                    evt_tx.send(Event::LoginErr { message: format!("Failed to connect to {}: {}", default_endpoint, e) }).ok();
                                    continue;
                                }
                            },
                        };
                        let resp = c.auth().authenticate(pb::AuthenticateRequest {
                            username: username.clone(),
                            password,
                        }).await;
                        match resp {
                            Ok(r) => {
                                let t = r.into_inner().token;
                                token = Some(t.clone());
                                evt_tx.send(Event::LoginOk { token: t, username }).ok();
                            }
                            Err(e) => {
                                evt_tx.send(Event::LoginErr { message: e.message().to_string() }).ok();
                            }
                        }
                    }
                    Command::Info => {
                        let Some(c) = client.as_ref() else { continue };
                        let tok = token.clone().unwrap_or_default();
                        let resp = c.pool().info(with_session(pb::InfoRequest {}, &tok)).await;
                        match resp {
                            Ok(r) => {
                                evt_tx.send(Event::InfoOk { info: r.into_inner() }).ok();
                            }
                            Err(e) => {
                                evt_tx.send(Event::InfoErr { message: e.message().to_string() }).ok();
                            }
                        }
                    }
                    Command::ListDir { path } => {
                        let Some(c) = client.as_ref() else { continue };
                        let tok = token.clone().unwrap_or_default();
                        let resp = c.pool().list_directory(with_session(pb::ListDirectoryRequest {
                            path_components: path.clone(),
                        }, &tok)).await;
                        match resp {
                            Ok(r) => {
                                evt_tx.send(Event::ListDirOk { path, entries: r.into_inner().entries }).ok();
                            }
                            Err(e) => {
                                evt_tx.send(Event::ListDirErr { message: e.message().to_string() }).ok();
                            }
                        }
                    }
                    Command::Download { path, save_to } => {
                        let Some(c) = client.as_ref() else { continue };
                        let tok = token.clone().unwrap_or_default();
                        let resp = c.pool().read_file(with_session(pb::ReadFileRequest {
                            path_components: path.clone(),
                        }, &tok)).await;
                        match resp {
                            Ok(r) => {
                                let mut stream = r.into_inner();
                                let mut out = std::fs::File::create(&save_to).ok();
                                let mut final_status: Option<pb::ReadFileChunk> = None;
                                let mut ok = true;
                                loop {
                                    let msg = stream.message().await;
                                    match msg {
                                        Ok(Some(c)) => {
                                            if c.r#final {
                                                final_status = Some(c);
                                            } else if let Some(f) = out.as_mut() {
                                                f.write_all(&c.data).ok();
                                            }
                                        }
                                        Ok(None) => break,
                                        Err(e) => {
                                            ok = false;
                                            evt_tx.send(Event::DownloadErr { message: e.message().to_string() }).ok();
                                            break;
                                        }
                                    }
                                }
                                if ok {
                                    let fs = final_status.unwrap_or(pb::ReadFileChunk {
                                        data: vec![], r#final: true, unrecoverable_superblocks: vec![],
                                        whole_file_hash_match: false, aborted_and_deleted: false,
                                    });
                                    let msg = format!(
                                        "hash_match={} unrecoverable={} aborted={}",
                                        fs.whole_file_hash_match, fs.unrecoverable_superblocks.len(), fs.aborted_and_deleted
                                    );
                                    evt_tx.send(Event::DownloadOk { path, message: msg }).ok();
                                }
                            }
                            Err(e) => {
                                evt_tx.send(Event::DownloadErr { message: e.message().to_string() }).ok();
                            }
                        }
                    }
                    Command::BeginUpload { dst_root, entries, all_or_nothing } => {
                        let tok = token.clone().unwrap_or_default();
                        let Some(c) = client.as_ref() else { continue };
                        let req_entries = entries.iter().map(|e| pb::UploadEntry {
                            path_components: e.path_components.clone(),
                            file_size: e.file_size,
                        }).collect();
                        let resp = c.pool().begin_upload(with_session(pb::BeginUploadRequest {
                            dst_root,
                            entries: req_entries,
                            all_or_nothing,
                        }, &tok)).await;
                        match resp {
                            Ok(r) => {
                                let b = r.into_inner();
                                evt_tx.send(Event::BeginUploadOk {
                                    session_id: b.session_id,
                                    committed: b.committed,
                                    files_committed: b.files_committed,
                                    stored_bytes: b.stored_bytes,
                                }).ok();
                            }
                            Err(e) => {
                                evt_tx.send(Event::BeginUploadErr { message: e.message().to_string() }).ok();
                            }
                        }
                    }
                    Command::UploadFiles { session_id, entries } => {
                        let Some(c) = client.as_ref() else { continue };
                        let tok = token.clone().unwrap_or_default();
                        for (idx, entry) in entries.iter().enumerate() {
                            // Stream the file to the daemon in ONE WriteUploadFile RPC, reading
                            // ≤1 MiB chunks from disk on demand. The server only considers an entry
                            // complete when a single stream delivers its full declared size, so one
                            // call per entry is required (not one call per chunk). Memory stays ~3 MiB
                            // regardless of file size — files larger than RAM can be uploaded.
                            let resp = stream_upload_file(&mut c.pool(), &entry.source_path, session_id.clone(), idx as u32, &tok).await;
                            match resp {
                                Ok(w) => {
                                    evt_tx.send(Event::WriteFileOk {
                                        received_bytes: w.received_bytes,
                                        complete: w.complete,
                                        committed: w.committed,
                                        files_committed: w.files_committed,
                                        stored_bytes: w.stored_bytes,
                                    }).ok();
                                    if w.committed {
                                        // Whole upload committed; skip remaining entries.
                                        break;
                                    }
                                }
                                Err(e) => {
                                    evt_tx.send(Event::WriteFileErr { message: e.to_string() }).ok();
                                    break;
                                }
                            }
                        }
                    }
                    Command::AbortUpload { session_id } => {
                        let Some(c) = client.as_ref() else { continue };
                        let tok = token.clone().unwrap_or_default();
                        let resp = c.pool().abort_upload(with_session(pb::AbortUploadRequest {
                            session_id,
                        }, &tok)).await;
                        match resp {
                            Ok(_) => {
                                evt_tx.send(Event::AbortUploadOk).ok();
                            }
                            Err(e) => {
                                evt_tx.send(Event::AbortUploadErr { message: e.message().to_string() }).ok();
                            }
                        }
                    }
                    Command::DeleteFile { path } => {
                        let Some(c) = client.as_ref() else { continue };
                        let tok = token.clone().unwrap_or_default();
                        let resp = c.pool().delete_file(with_session(pb::DeleteFileRequest {
                            path_components: path.clone(),
                        }, &tok)).await;
                        match resp {
                            Ok(_) => {
                                evt_tx.send(Event::DeleteFileOk { path }).ok();
                            }
                            Err(e) => {
                                evt_tx.send(Event::DeleteFileErr { message: e.message().to_string() }).ok();
                            }
                        }
                    }
                    Command::Scrub { dry_run } => {
                        let Some(c) = client.as_ref() else { continue };
                        let tok = token.clone().unwrap_or_default();
                        let resp = c.pool().scrub(with_session(pb::ScrubRequest { dry_run }, &tok)).await;
                        match resp {
                            Ok(r) => {
                                evt_tx.send(Event::ScrubOk { result: r.into_inner() }).ok();
                            }
                            Err(e) => {
                                evt_tx.send(Event::ScrubErr { message: e.message().to_string() }).ok();
                            }
                        }
                    }
                    Command::ListUsers => {
                        let Some(c) = client.as_ref() else { continue };
                        let tok = token.clone().unwrap_or_default();
                        let resp = c.auth().list_users(with_session(pb::ListUsersRequest {}, &tok)).await;
                        match resp {
                            Ok(r) => {
                                evt_tx.send(Event::ListUsersOk { users: r.into_inner().users }).ok();
                            }
                            Err(e) => {
                                evt_tx.send(Event::ListUsersErr { message: e.message().to_string() }).ok();
                            }
                        }
                    }
                    Command::ListGroups => {
                        let Some(c) = client.as_ref() else { continue };
                        let tok = token.clone().unwrap_or_default();
                        let resp = c.auth().list_groups(with_session(pb::ListGroupsRequest {}, &tok)).await;
                        match resp {
                            Ok(r) => {
                                evt_tx.send(Event::ListGroupsOk { groups: r.into_inner().groups }).ok();
                            }
                            Err(e) => {
                                evt_tx.send(Event::ListGroupsErr { message: e.message().to_string() }).ok();
                            }
                        }
                    }
                    Command::ListPermissions => {
                        let Some(c) = client.as_ref() else { continue };
                        let tok = token.clone().unwrap_or_default();
                        let resp = c.auth().list_permissions(with_session(pb::ListPermissionsRequest {}, &tok)).await;
                        match resp {
                            Ok(r) => {
                                evt_tx.send(Event::ListPermissionsOk { permissions: r.into_inner().permissions }).ok();
                            }
                            Err(e) => {
                                evt_tx.send(Event::ListPermissionsErr { message: e.message().to_string() }).ok();
                            }
                        }
                    }
                    Command::CreateUser { username, password } => {
                        let Some(c) = client.as_ref() else { continue };
                        let tok = token.clone().unwrap_or_default();
                        let resp = c.auth().create_user(with_session(pb::CreateUserRequest { username, password }, &tok)).await;
                        match resp {
                            Ok(_) => {
                                evt_tx.send(Event::CreateUserOk).ok();
                            }
                            Err(e) => {
                                evt_tx.send(Event::CreateUserErr { message: e.message().to_string() }).ok();
                            }
                        }
                    }
                    Command::CreateGroup { name } => {
                        let Some(c) = client.as_ref() else { continue };
                        let tok = token.clone().unwrap_or_default();
                        let resp = c.auth().create_group(with_session(pb::CreateGroupRequest { name }, &tok)).await;
                        match resp {
                            Ok(_) => {
                                evt_tx.send(Event::CreateGroupOk).ok();
                            }
                            Err(e) => {
                                evt_tx.send(Event::CreateGroupErr { message: e.message().to_string() }).ok();
                            }
                        }
                    }
                    Command::SetGroupsForUser { username, group_names } => {
                        let Some(c) = client.as_ref() else { continue };
                        let tok = token.clone().unwrap_or_default();
                        let resp = c.auth().set_groups_for_user(with_session(pb::SetGroupsForUserRequest { username, group_names }, &tok)).await;
                        match resp {
                            Ok(_) => {
                                evt_tx.send(Event::SetGroupsForUserOk).ok();
                            }
                            Err(e) => {
                                evt_tx.send(Event::SetGroupsForUserErr { message: e.message().to_string() }).ok();
                            }
                        }
                    }
                    Command::SetUserPermissions { username, permissions } => {
                        let Some(c) = client.as_ref() else { continue };
                        let tok = token.clone().unwrap_or_default();
                        let resp = c.auth().set_user_permissions(with_session(pb::SetUserPermissionsRequest { username, permissions }, &tok)).await;
                        match resp {
                            Ok(_) => {
                                evt_tx.send(Event::SetUserPermissionsOk).ok();
                            }
                            Err(e) => {
                                evt_tx.send(Event::SetUserPermissionsErr { message: e.message().to_string() }).ok();
                            }
                        }
                    }
                    Command::SetGroupPermissions { name, permissions } => {
                        let Some(c) = client.as_ref() else { continue };
                        let tok = token.clone().unwrap_or_default();
                        let resp = c.auth().set_group_permissions(with_session(pb::SetGroupPermissionsRequest { name, permissions }, &tok)).await;
                        match resp {
                            Ok(_) => {
                                evt_tx.send(Event::SetGroupPermissionsOk).ok();
                            }
                            Err(e) => {
                                evt_tx.send(Event::SetGroupPermissionsErr { message: e.message().to_string() }).ok();
                            }
                        }
                    }
                    Command::ResetUserPassword { username, new_password } => {
                        let Some(c) = client.as_ref() else { continue };
                        let tok = token.clone().unwrap_or_default();
                        let resp = c.auth().reset_user_password(with_session(pb::ResetUserPasswordRequest { username, new_password }, &tok)).await;
                        match resp {
                            Ok(_) => {
                                evt_tx.send(Event::ResetUserPasswordOk).ok();
                            }
                            Err(e) => {
                                evt_tx.send(Event::ResetUserPasswordErr { message: e.message().to_string() }).ok();
                            }
                        }
                    }
                    Command::ChangeOwnPassword { username, old_password, new_password } => {
                        let Some(c) = client.as_ref() else { continue };
                        let tok = token.clone().unwrap_or_default();
                        let resp = c.auth().change_own_password(with_session(pb::ChangeOwnPasswordRequest { username, old_password, new_password }, &tok)).await;
                        match resp {
                            Ok(_) => {
                                evt_tx.send(Event::ChangeOwnPasswordOk).ok();
                            }
                            Err(e) => {
                                evt_tx.send(Event::ChangeOwnPasswordErr { message: e.message().to_string() }).ok();
                            }
                        }
                    }
                }
            }
        });
    });
}

// ---------------------------------------------------------------------------
// App state + egui UI.
// ---------------------------------------------------------------------------
struct App {
    cmd_tx: std_mpsc::Sender<Command>,
    evt_rx: std_mpsc::Receiver<Event>,
    // Session
    logged_in: bool,
    username: String,
    token: String,
    // Daemon discovery (UDP beacon, same mechanism as the web UI)
    daemon_url: Option<String>,
    ca_cert_path: Option<String>,
    /// The beacon UDP port currently being listened on. Editable in the login
    /// screen; persisted to the user config dir when changed.
    beacon_port: u16,
    /// Text buffer for the beacon port field (kept as text so the user can
    /// type freely; parsed on Apply).
    beacon_port_text: String,
    discovered_daemons: Vec<beacon::DiscoveredDaemon>,
    selected_daemon: usize,
    daemon_evt_rx: std_mpsc::Receiver<beacon::DiscoveredDaemon>,
    /// Sender half of the discovery channel; cloned into each listener thread
    /// so a respawned listener still delivers to this same receiver.
    daemon_tx: std_mpsc::Sender<beacon::DiscoveredDaemon>,
    /// Stop flag for the current listener thread (set on respawn so the old
    /// thread exits instead of leaking).
    beacon_stop: Option<std::sync::Arc<std::sync::atomic::AtomicBool>>,
    // Views
    view: View,
    // Pool details (fetched on demand; shown while `show_pool_details` is set)
    info: Option<pb::InfoResult>,
    show_pool_details: bool,
    /// One-shot flag: focus the username field once when the login screen is
    /// first drawn.
    focus_username_once: bool,
    // Browser
    current_path: Vec<String>,
    entries: Vec<pb::ListDirectoryEntry>,
    // Upload
    upload: UploadState,
    // Scrub
    scrub_result: Option<String>,
    // Admin
    users: Vec<pb::UserEntry>,
    groups: Vec<pb::GroupEntry>,
    permissions: Vec<String>,
    // Admin editing state
    edit_user: Option<String>,
    edit_user_perms: String,
    edit_user_groups: String,
    edit_group: Option<String>,
    edit_group_perms: String,
    reset_user: Option<String>,
    reset_pass: String,
    // Status / messages
    status: String,
    // Input buffers
    login_user: String,
    login_pass: String,
    dst_root: String,
    all_or_nothing: bool,
    new_user: String,
    new_user_pass: String,
    new_group: String,
    change_old: String,
    change_new: String,
    scrub_dry_run: bool,
}

enum View {
    Login,
    Browser,
    Admin,
}

struct UploadState {
    active: bool,
    session_id: String,
    entries: Vec<UploadEntry>,
    current_entry: usize,
    total_bytes: u64,
    sent_bytes: u64,
    message: String,
}

impl UploadState {
    fn idle() -> Self {
        UploadState {
            active: false,
            session_id: String::new(),
            entries: Vec::new(),
            current_entry: 0,
            total_bytes: 0,
            sent_bytes: 0,
            message: String::new(),
        }
    }
}

impl App {
    fn new(
        cmd_tx: std_mpsc::Sender<Command>,
        evt_rx: std_mpsc::Receiver<Event>,
        daemon_evt_rx: std_mpsc::Receiver<beacon::DiscoveredDaemon>,
        daemon_tx: std_mpsc::Sender<beacon::DiscoveredDaemon>,
        ca_cert_path: Option<String>,
        beacon_port: u16,
    ) -> Self {
        App {
            cmd_tx,
            evt_rx,
            logged_in: false,
            username: String::new(),
            token: String::new(),
            daemon_url: None,
            ca_cert_path,
            beacon_port,
            beacon_port_text: beacon_port.to_string(),
            discovered_daemons: Vec::new(),
            selected_daemon: 0,
            daemon_evt_rx,
            daemon_tx,
            beacon_stop: None,
            view: View::Login,
            info: None,
            show_pool_details: false,
            focus_username_once: true,
            current_path: Vec::new(),
            entries: Vec::new(),
            upload: UploadState::idle(),
            scrub_result: None,
            users: Vec::new(),
            groups: Vec::new(),
            permissions: Vec::new(),
            edit_user: None,
            edit_user_perms: String::new(),
            edit_user_groups: String::new(),
            edit_group: None,
            edit_group_perms: String::new(),
            reset_user: None,
            reset_pass: String::new(),
            status: String::new(),
            login_user: String::new(),
            login_pass: String::new(),
            dst_root: String::new(),
            all_or_nothing: false,
            new_user: String::new(),
            new_user_pass: String::new(),
            new_group: String::new(),
            change_old: String::new(),
            change_new: String::new(),
            scrub_dry_run: true,
        }
    }

    fn send(&self, cmd: Command) {
        self.cmd_tx.send(cmd).ok();
    }

    /// Restarts the beacon listener on `port` (stopping the previous thread)
    /// and persists the port to the user config dir so it survives restarts.
    fn apply_beacon_port(&mut self, port: u16) {
        // Stop the old listener thread; its receiver stays valid because the
        // sender was cloned into App at construction.
        if let Some(stop) = self.beacon_stop.take() {
            stop.store(true, std::sync::atomic::Ordering::SeqCst);
        }
        self.beacon_port = port;
        self.beacon_port_text = port.to_string();
        // Persist for next launch (best effort: a config write failure should
        // not break discovery in this session).
        if let Err(e) = config::save_beacon_port(port) {
            eprintln!("Failed to save beacon port to user config: {}", e);
        }
        let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        self.beacon_stop = Some(std::sync::Arc::clone(&stop));
        let tx = self.daemon_tx.clone();
        beacon::spawn_listener(port, tx, stop);
    }

    /// Polls the event channels and applies events to state. Also folds in
    /// any daemons discovered by the beacon listener thread since last frame.
    fn poll_events(&mut self) {
        while let Ok(d) = self.daemon_evt_rx.try_recv() {
            if !self.discovered_daemons.iter().any(|x| x.url == d.url) {
                self.discovered_daemons.push(d);
            }
        }
        while let Ok(evt) = self.evt_rx.try_recv() {
            match evt {
                Event::ConnectOk { endpoint } => {
                    self.daemon_url = Some(endpoint);
                }
                Event::ConnectErr { message } => {
                    self.status = format!("{}", message);
                }
                Event::LoginOk { token, username } => {
                    self.logged_in = true;
                    self.token = token;
                    self.username = username.clone();
                    self.view = View::Browser;
                    self.status = format!("Logged in as {}", username);
                    self.send(Command::ListDir { path: vec![] });
                }
                Event::LoginErr { message } => {
                    self.status = format!("Login failed: {}", message);
                }
                Event::LogoutOk => {
                    self.logged_in = false;
                    self.token.clear();
                    self.view = View::Login;
                    self.status = "Logged out".to_string();
                }
                Event::InfoOk { info } => {
                    self.info = Some(info);
                    self.show_pool_details = true;
                    self.status = "Pool info refreshed".to_string();
                }
                Event::InfoErr { message } => self.status = format!("Info error: {}", message),
                Event::ListDirOk { path, entries } => {
                    self.current_path = path;
                    self.entries = entries;
                }
                Event::ListDirErr { message } => self.status = format!("List error: {}", message),
                Event::DownloadOk { path, message } => {
                    self.status = format!("Downloaded {}: {}", path.join("/"), message);
                }
                Event::DownloadErr { message } => self.status = format!("Download error: {}", message),
                Event::BeginUploadOk { session_id, committed, files_committed, stored_bytes, .. } => {
                    if committed {
                        self.upload.active = false;
                        self.status = format!("Upload committed immediately: {} files, {} bytes", files_committed, stored_bytes);
                        self.send(Command::ListDir { path: self.current_path.clone() });
                    } else {
                        self.upload.session_id = session_id.clone();
                        self.upload.active = true;
                        self.upload.current_entry = 0;
                        self.upload.sent_bytes = 0;
                        self.status = "Upload started".to_string();
                        // Kick off the streaming upload in the worker.
                        let entries = self.upload.entries.clone();
                        self.send(Command::UploadFiles { session_id, entries });
                    }
                }
                Event::BeginUploadErr { message } => {
                    self.upload.active = false;
                    self.status = format!("Upload rejected: {}", message);
                }
                Event::WriteFileOk { received_bytes, complete, committed, files_committed, stored_bytes } => {
                    self.upload.sent_bytes += received_bytes;
                    if committed {
                        self.upload.active = false;
                        self.status = format!("Upload committed: {} files, {} bytes", files_committed, stored_bytes);
                        self.send(Command::ListDir { path: self.current_path.clone() });
                    } else if complete {
                        self.upload.current_entry += 1;
                    }
                }
                Event::WriteFileErr { message } => {
                    self.upload.active = false;
                    self.status = format!("Upload error: {}", message);
                }
                Event::AbortUploadOk => {
                    self.upload.active = false;
                    self.status = "Upload aborted".to_string();
                }
                Event::AbortUploadErr { message } => self.status = format!("Abort error: {}", message),
                Event::DeleteFileOk { path } => {
                    self.status = format!("Deleted {}", path.join("/"));
                    self.send(Command::ListDir { path: self.current_path.clone() });
                }
                Event::DeleteFileErr { message } => self.status = format!("Delete error: {}", message),
                Event::ScrubOk { result } => {
                    self.scrub_result = Some(format!(
                        "Repaired files: {}\nRepaired blocks: {}\nDamaged: {}\nBytes read: {}\nElapsed: {:.3}s",
                        result.repairable_or_repaired_files,
                        result.repairable_or_repaired_blocks,
                        result.damaged_files.join(", "),
                        result.raw_bytes_read,
                        result.elapsed_seconds,
                    ));
                    self.status = "Scrub complete".to_string();
                }
                Event::ScrubErr { message } => self.status = format!("Scrub error: {}", message),
                Event::ListUsersOk { users } => self.users = users,
                Event::ListUsersErr { message } => self.status = format!("List users error: {}", message),
                Event::ListGroupsOk { groups } => self.groups = groups,
                Event::ListGroupsErr { message } => self.status = format!("List groups error: {}", message),
                Event::ListPermissionsOk { permissions } => self.permissions = permissions,
                Event::ListPermissionsErr { message } => self.status = format!("List permissions error: {}", message),
                Event::CreateUserOk => {
                    self.status = "User created".to_string();
                    self.send(Command::ListUsers);
                }
                Event::CreateUserErr { message } => self.status = format!("Create user error: {}", message),
                Event::CreateGroupOk => {
                    self.status = "Group created".to_string();
                    self.send(Command::ListGroups);
                }
                Event::CreateGroupErr { message } => self.status = format!("Create group error: {}", message),
                Event::SetGroupsForUserOk => {
                    self.status = "Groups updated".to_string();
                    self.send(Command::ListUsers);
                }
                Event::SetGroupsForUserErr { message } => self.status = format!("Set groups error: {}", message),
                Event::SetUserPermissionsOk => {
                    self.status = "Permissions updated".to_string();
                    self.send(Command::ListUsers);
                }
                Event::SetUserPermissionsErr { message } => self.status = format!("Set permissions error: {}", message),
                Event::SetGroupPermissionsOk => {
                    self.status = "Group permissions updated".to_string();
                    self.send(Command::ListGroups);
                }
                Event::SetGroupPermissionsErr { message } => self.status = format!("Set group perms error: {}", message),
                Event::ResetUserPasswordOk => self.status = "Password reset".to_string(),
                Event::ResetUserPasswordErr { message } => self.status = format!("Reset password error: {}", message),
                Event::ChangeOwnPasswordOk => self.status = "Password changed".to_string(),
                Event::ChangeOwnPasswordErr { message } => self.status = format!("Change password error: {}", message),
            }
        }
    }

    }

// ---------------------------------------------------------------------------
// eframe app.
// ---------------------------------------------------------------------------
struct GuiApp {
    app: App,
}

impl GuiApp {
    fn new(app: App) -> Self {
        GuiApp { app }
    }
}

impl eframe::App for GuiApp {
    fn ui(&mut self, ui: &mut egui::Ui, _frame: &mut eframe::Frame) {
        self.app.poll_events();
        let app = &mut self.app;

        egui::Frame::central_panel(ui.style()).show(ui, |ui| {
            // Top bar
            ui.horizontal(|ui| {
                ui.heading("shoddy-raid");
                if app.logged_in {
                    ui.label(format!("user: {}", app.username));
                    let daemon = app.daemon_url.clone().unwrap_or_else(|| "not connected".to_string());
                    ui.label(format!("daemon: {}", daemon));
                    // Toggle: fetch on first show, hide afterwards.
                    let pd_label = if app.show_pool_details { "Hide pool details" } else { "Pool details" };
                    if ui.button(pd_label).clicked() {
                        if app.show_pool_details {
                            app.show_pool_details = false;
                        } else {
                            app.send(Command::Info);
                        }
                    }
                    if ui.button("Admin tools").clicked() {
                        app.view = View::Admin;
                        app.send(Command::ListUsers);
                        app.send(Command::ListGroups);
                        app.send(Command::ListPermissions);
                    }
                    if ui.button("Browser").clicked() {
                        app.view = View::Browser;
                        app.send(Command::ListDir { path: app.current_path.clone() });
                    }
                    if ui.button("Change password").clicked() {
                        app.change_old.clear();
                        app.change_new.clear();
                        app.status = "Enter old and new password".to_string();
                    }
                    if ui.button("Log out").clicked() {
                        app.send(Command::Logout);
                    }
                }
            });

            ui.separator();

            // Status line
            if !app.status.is_empty() {
                ui.label(app.status.clone());
                ui.separator();
            }

            match app.view {
                View::Login => draw_login(ui, app),
                View::Browser => draw_browser(ui, app),
                View::Admin => draw_admin(ui, app),
            }
        });
    }
}

fn draw_login(ui: &mut egui::Ui, app: &mut App) {
    ui.add_space(20.0);
    ui.heading("Login");

    // Daemon discovery (UDP beacon offers, same mechanism as the web UI).
    ui.group(|ui| {
        ui.horizontal(|ui| {
            ui.label(format!("Daemon (beacon port {}):", app.beacon_port));
            if ui.button("Rescan").clicked() {
                app.discovered_daemons.clear();
                app.selected_daemon = 0;
            }
        });
        // Custom beacon port: a UDP socket only receives datagrams sent to its
        // own bound port, so this must match the daemon's beacon_port. The
        // value is saved in the user config dir and reused on next launch.
        ui.horizontal(|ui| {
            ui.label("Beacon port:");
            let resp = ui.text_edit_singleline(&mut app.beacon_port_text);
            // Enter in the field applies the port (same as clicking Apply).
            // egui drops focus on the frame Enter is pressed, so detect it via
            // lost_focus() + key_pressed(Enter) — the documented idiom.
            let enter_applied = resp.lost_focus()
                && ui.ctx().input(|i| i.key_pressed(egui::Key::Enter));
            if enter_applied || ui.button("Apply").clicked() {
                match app.beacon_port_text.trim().parse::<u16>() {
                    Ok(port) => {
                        app.apply_beacon_port(port);
                        app.discovered_daemons.clear();
                        app.selected_daemon = 0;
                        app.status = format!("Listening on beacon port {} (saved to user config)", port);
                    }
                    Err(_) => {
                        app.status = "Beacon port: not a valid port number".to_string();
                    }
                }
            }
            if let Some(dir) = config::dir_display() {
                ui.label(format!("(saved in {})", dir));
            }
        });
        let n = app.discovered_daemons.len();
        if n == 0 {
            ui.label("No daemons discovered yet — waiting for beacon offers…");
        } else {
            let labels: Vec<String> = app
                .discovered_daemons
                .iter()
                .map(|d| format!("[{}] {} (tls={})", d.daemon_id, d.url, d.tls))
                .collect();
            let mut sel = app.selected_daemon.min(n - 1);
            if egui::ComboBox::from_label("Daemon:")
                .selected_text(labels.get(sel).cloned().unwrap_or_default())
                .show_ui(ui, |ui| {
                    for (i, l) in labels.iter().enumerate() {
                        ui.selectable_value(&mut sel, i, l.clone());
                    }
                })
                .response
                .changed()
            {
                app.selected_daemon = sel;
            }
            // Show the raw endpoint (as advertised by the daemon) for the
            // selected offer, in case the user wants to connect manually.
            if let Some(d) = app.discovered_daemons.get(app.selected_daemon.min(n - 1)) {
                ui.label(format!("endpoint: {}", d.endpoint));
            }
        }
    });

    ui.add_space(10.0);
    // Focus the username field on startup (once), so typing goes straight in.
    let user_id = egui::Id::unique("login-username");
    if app.focus_username_once {
        app.focus_username_once = false;
        ui.ctx().memory_mut(|mem| mem.request_focus(user_id));
    }
    ui.horizontal(|ui| {
        ui.label("Username:");
        ui.add(egui::TextEdit::singleline(&mut app.login_user).id(user_id));
    });
    let mut login_requested = false;
    ui.horizontal(|ui| {
        ui.label("Password:");
        // Passwords are masked (dots) instead of echoed in plaintext.
        let resp = ui.add(egui::TextEdit::singleline(&mut app.login_pass).password(true));
        // Enter in the password field attempts login (same as clicking Login).
        // egui drops focus on the frame Enter is pressed, so detect it via
        // lost_focus() + key_pressed(Enter) — the documented idiom.
        if resp.lost_focus() && ui.ctx().input(|i| i.key_pressed(egui::Key::Enter)) {
            login_requested = true;
        }
    });
    if ui.button("Login").clicked() {
        login_requested = true;
    }
    if login_requested {
        // Connect (or reconnect) to the selected daemon first; commands are
        // processed in order, so Login runs against the new client.
        let selected = app.discovered_daemons.get(app.selected_daemon).cloned();
        let endpoint = selected.as_ref().map(|d| d.url.clone()).unwrap_or_else(|| "http://127.0.0.1:9443".to_string());
        // Trust the cert the daemon advertised in its beacon offer (web-UI
        // parity); fall back to a CLI-provided CA file for manual endpoints.
        let tls_cert_pem = selected.and_then(|d| d.tls_cert_pem);
        let ca_cert_path = app.ca_cert_path.clone();
        app.send(Command::Connect { endpoint, tls_cert_pem, ca_cert_path });
        let u = app.login_user.clone();
        let p = app.login_pass.clone();
        app.send(Command::Login { username: u, password: p });
    }

    ui.add_space(10.0);
    ui.label("Tip: pass the endpoint, CA cert and beacon port as CLI args (overrides saved config):");
    ui.label("  gui [endpoint] [ca_cert.pem] [beacon_port]");
}

/// Formats a byte count the way the web UI does (KiB/MiB/GiB/TiB, 1 decimal).
fn fmt_bytes(n: u64) -> String {
    const UNITS: [&str; 5] = ["B", "KiB", "MiB", "GiB", "TiB"];
    let mut v = n as f64;
    let mut i = 0;
    while v >= 1024.0 && i < UNITS.len() - 1 {
        v /= 1024.0;
        i += 1;
    }
    if i == 0 {
        format!("{} {}", n, UNITS[0])
    } else {
        format!("{:.1} {}", v, UNITS[i])
    }
}

/// One label/value row of the pool details panel.
fn info_row(ui: &mut egui::Ui, label: String, value: String) {
    ui.horizontal(|ui| {
        ui.label(label);
        ui.strong(value);
    });
}

fn draw_browser(ui: &mut egui::Ui, app: &mut App) {
    // Pool details (shown while the toggle is on and Info has been fetched).
    if app.show_pool_details {
        match app.info.clone() {
            Some(info) => {
                ui.group(|ui| {
                    info_row(ui, "Total disks".into(), info.total_disks.to_string());
                    info_row(ui, "Raw pool size".into(), fmt_bytes(info.raw_pool_bytes));
                    info_row(
                        ui,
                        format!("Usable pool size (RAID efficiency {:.1}%)", info.efficiency),
                        fmt_bytes(info.usable_pool_bytes),
                    );
                    info_row(ui, "Used space".into(), fmt_bytes(info.used_bytes));
                    info_row(ui, "Free space".into(), fmt_bytes(info.free_bytes));

                    // Used vs free bar of the usable pool (web-UI parity).
                    let total = info.used_bytes + info.free_bytes;
                    if total > 0 {
                        let pct = ((info.used_bytes as f64 / total as f64) * 100.0).clamp(0.0, 100.0) as f32;
                        let bar_w = ui.available_width().max(50.0);
                        let rect = egui::Rect::from_min_size(ui.cursor().min, egui::vec2(bar_w, 14.0));
                        let fill_rect = egui::Rect::from_min_max(rect.min, egui::pos2(rect.min.x + bar_w * pct / 100.0, rect.max.y));
                        ui.painter().rect_filled(rect, 2.0, ui.visuals().widgets.noninteractive.bg_fill);
                        ui.painter().rect_filled(fill_rect, 2.0, ui.visuals().selection.bg_fill);
                        ui.advance_cursor_after_rect(rect);
                        ui.label(format!(
                            "Used {} ({:.1}%)   Free {}",
                            fmt_bytes(info.used_bytes), pct, fmt_bytes(info.free_bytes)
                        ));
                    }

                    info_row(ui, "Total files".into(), info.total_files.to_string());
                    info_row(ui, "Stored file bytes".into(), fmt_bytes(info.stored_file_bytes));
                    info_row(
                        ui,
                        "Superblocks (allocated / total)".into(),
                        format!("{}/{}", info.allocated_superblocks, info.total_superblocks),
                    );
                    info_row(ui, "Logical superblock size".into(), fmt_bytes(info.logical_superblock_size));

                    if !info.unusable_superblock_ids.is_empty() {
                        let ids = info.unusable_superblock_ids.iter().map(|id| id.to_string()).collect::<Vec<_>>().join(", ");
                        info_row(ui, format!("Unusable superblocks ({})", info.unusable_superblocks), ids);
                    } else {
                        info_row(ui, "Unusable superblocks".into(), "none detected".into());
                    }

                    // Per-disk table (web-UI parity).
                    if !info.disks.is_empty() {
                        ui.strong(format!("Disks ({})", info.disks.len()));
                        for d in &info.disks {
                            let serial = d.serial.clone().unwrap_or_else(|| "—".to_string());
                            ui.horizontal(|ui| {
                                ui.label(d.path.clone());
                                ui.separator();
                                ui.label(fmt_bytes(d.size));
                                ui.label(fmt_bytes(d.block_size));
                                ui.label(serial);
                            });
                        }
                    }
                });
                ui.separator();
            }
            None => {
                // Toggle is on but the fetch hasn't landed yet.
                ui.label("Loading pool details…");
                ui.separator();
            }
        }
    }

    // Breadcrumb
    ui.horizontal(|ui| {
        if ui.button("root").clicked() {
            app.send(Command::ListDir { path: vec![] });
        }
        for (i, comp) in app.current_path.iter().enumerate() {
            ui.label("/");
            let label = comp.clone();
            if ui.button(label).clicked() {
                let path = app.current_path[..i + 1].to_vec();
                app.send(Command::ListDir { path });
            }
        }
    });

    ui.separator();

    // Upload controls
    ui.horizontal(|ui| {
        ui.label("Upload to:");
        ui.text_edit_singleline(&mut app.dst_root);
        ui.checkbox(&mut app.all_or_nothing, "all-or-nothing");
        if ui.button("Upload file...").clicked() {
            start_upload(app, false);
        }
        if ui.button("Upload directory...").clicked() {
            start_upload(app, true);
        }
        if app.upload.active {
            if ui.button("Cancel upload").clicked() {
                let sid = app.upload.session_id.clone();
                app.send(Command::AbortUpload { session_id: sid });
            }
        }
    });

    // Upload progress
    if app.upload.active {
        let total = app.upload.total_bytes.max(1);
        let pct = (app.upload.sent_bytes as f32 / total as f32) * 100.0;
        let pct_str = format!("{:.1}", pct);
        ui.label(format!(
            "Uploading entry {}/{}: {}%",
            app.upload.current_entry + 1,
            app.upload.entries.len(),
            pct_str
        ));
    }

    ui.separator();

    // Entries table
    for entry in &app.entries {
        ui.horizontal(|ui| {
            if entry.is_dir {
                ui.label("📁");
                let name = entry.name.clone();
                if ui.button(name).clicked() {
                    let mut path = app.current_path.clone();
                    path.push(entry.name.clone());
                    app.send(Command::ListDir { path });
                }
            } else {
                ui.label("📄");
                ui.label(format!(
                    "{}  ({} bytes, hash={}, aon={}, sbs={})",
                    entry.name,
                    entry.file_size,
                    short_hash(&entry.stored_hash),
                    entry.all_or_nothing,
                    entry.superblock_count,
                ));
                if ui.button("Download").clicked() {
                    let mut path = app.current_path.clone();
                    path.push(entry.name.clone());
                    let save_to = rfd::FileDialog::new()
                        .set_file_name(&entry.name)
                        .save_file();
                    if let Some(save_to) = save_to {
                        app.send(Command::Download { path, save_to });
                    }
                }
                if ui.button("Delete").clicked() {
                    let mut path = app.current_path.clone();
                    path.push(entry.name.clone());
                    app.send(Command::DeleteFile { path });
                }
            }
        });
    }
}

fn short_hash(h: &str) -> String {
    if h.len() > 12 {
        format!("{}…", &h[..12])
    } else {
        h.to_string()
    }
}

/// Starts an upload: opens a file/directory picker, walks the tree into
/// entries, and sends BeginUpload.
fn start_upload(app: &mut App, is_dir: bool) {
    let picked = if is_dir {
        rfd::FileDialog::new().pick_folder()
    } else {
        rfd::FileDialog::new().pick_file()
    };
    if let Some(picked) = picked {
        let entries = collect_entries(&picked, is_dir);
        if entries.is_empty() {
            app.status = "No files to upload".to_string();
            return;
        }
        let total = entries.iter().map(|e| e.file_size).sum::<u64>();
        let dst_root = parse_dst_root(&app.dst_root);
        app.upload.entries = entries.clone();
        app.upload.total_bytes = total;
        app.upload.sent_bytes = 0;
        app.upload.current_entry = 0;
        app.upload.message = String::new();
        app.send(Command::BeginUpload {
            dst_root,
            entries,
            all_or_nothing: if app.all_or_nothing { 1 } else { 0 },
        });
    }
}

/// Parses the destination root text field into path components.
fn parse_dst_root(s: &str) -> Vec<String> {
    s.split('/')
        .filter(|c| !c.is_empty())
        .map(|c| c.to_string())
        .collect()
}

/// Recursively collects files under a local path into upload entries.
/// For a single file, returns one entry with the file's name.
fn collect_entries(path: &PathBuf, is_dir: bool) -> Vec<UploadEntry> {
    let mut out: Vec<UploadEntry> = Vec::new();
    if !is_dir {
        let size = std::fs::metadata(path).map(|m| m.len()).unwrap_or(0);
        let name = path.file_name().map(|n| n.to_string_lossy().to_string()).unwrap_or_else(|| "file".to_string());
        out.push(UploadEntry {
            source_path: path.clone(),
            path_components: vec![name],
            file_size: size,
        });
        return out;
    }
    walk_dir(path, path, &mut out);
    out
}

fn walk_dir(base: &PathBuf, dir: &PathBuf, out: &mut Vec<UploadEntry>) {
    if let Ok(entries) = std::fs::read_dir(dir) {
        for e in entries.flatten() {
            let p = e.path();
            if p.is_dir() {
                walk_dir(base, &p, out);
            } else if p.is_file() {
                let rel = p.strip_prefix(base).unwrap_or(&p);
                let comps = rel.components()
                    .map(|c| c.as_os_str().to_string_lossy().to_string())
                    .collect::<Vec<_>>();
                let size = std::fs::metadata(&p).map(|m| m.len()).unwrap_or(0);
                out.push(UploadEntry {
                    source_path: p.clone(),
                    path_components: comps,
                    file_size: size,
                });
            }
        }
    }
}

fn draw_admin(ui: &mut egui::Ui, app: &mut App) {
    ui.heading("Admin tools");

    // Change own password
    ui.group(|ui| {
        ui.label("Change my password");
        ui.horizontal(|ui| {
            ui.label("Old:");
            ui.text_edit_singleline(&mut app.change_old);
        });
        ui.horizontal(|ui| {
            ui.label("New:");
            ui.text_edit_singleline(&mut app.change_new);
        });
        if ui.button("Change").clicked() {
            let u = app.username.clone();
            let o = app.change_old.clone();
            let n = app.change_new.clone();
            app.send(Command::ChangeOwnPassword { username: u, old_password: o, new_password: n });
        }
    });

    ui.separator();

    // Scrub
    ui.group(|ui| {
        ui.label("Scrub");
        ui.checkbox(&mut app.scrub_dry_run, "dry run");
        if ui.button("Run scrub").clicked() {
            app.send(Command::Scrub { dry_run: app.scrub_dry_run });
        }
        if let Some(r) = app.scrub_result.clone() {
            ui.label(r);
        }
    });

    ui.separator();

    // Create user / group
    ui.group(|ui| {
        ui.label("Create user");
        ui.horizontal(|ui| {
            ui.label("Username:");
            ui.text_edit_singleline(&mut app.new_user);
        });
        ui.horizontal(|ui| {
            ui.label("Password:");
            ui.text_edit_singleline(&mut app.new_user_pass);
        });
        if ui.button("Create user").clicked() {
            let u = app.new_user.clone();
            let p = app.new_user_pass.clone();
            app.send(Command::CreateUser { username: u, password: p });
        }
        ui.horizontal(|ui| {
            ui.label("Group name:");
            ui.text_edit_singleline(&mut app.new_group);
        });
        if ui.button("Create group").clicked() {
            let n = app.new_group.clone();
            app.send(Command::CreateGroup { name: n });
        }
    });

    ui.separator();

    // Users list
    ui.heading("Users");
    for user in &app.users {
        ui.horizontal(|ui| {
            ui.label(format!("{}  [groups: {}]", user.username, user.group_names.join(",")));
            ui.label(format!("perms: {}", user.permissions));
            let uname = user.username.clone();
            if ui.button("Edit").clicked() {
                app.edit_user = Some(uname.clone());
                app.edit_user_perms = user.permissions.clone();
                app.edit_user_groups = user.group_names.join(",");
            }
            if ui.button("Reset password").clicked() {
                app.reset_user = Some(uname);
                app.reset_pass.clear();
            }
        });
    }

    // User edit panel
    if let Some(uname) = app.edit_user.clone() {
        ui.group(|ui| {
            ui.label(format!("Edit user: {}", uname));
            ui.horizontal(|ui| {
                ui.label("Permissions (comma-separated, '*' = all):");
                ui.text_edit_singleline(&mut app.edit_user_perms);
            });
            ui.horizontal(|ui| {
                ui.label("Groups (comma-separated):");
                ui.text_edit_singleline(&mut app.edit_user_groups);
            });
            if ui.button("Save user").clicked() {
                let perms = app.edit_user_perms.clone();
                let groups = app.edit_user_groups.split(',')
                    .map(|s| s.trim())
                    .filter(|s| !s.is_empty())
                    .map(|s| s.to_string())
                    .collect::<Vec<_>>();
                app.send(Command::SetUserPermissions { username: uname.clone(), permissions: perms });
                app.send(Command::SetGroupsForUser { username: uname.clone(), group_names: groups });
                app.edit_user = None;
            }
            if ui.button("Cancel").clicked() {
                app.edit_user = None;
            }
        });
    }

    // Reset password panel
    if let Some(uname) = app.reset_user.clone() {
        ui.group(|ui| {
            ui.label(format!("Reset password for: {}", uname));
            ui.horizontal(|ui| {
                ui.label("New password:");
                ui.text_edit_singleline(&mut app.reset_pass);
            });
            if ui.button("Confirm reset").clicked() {
                let np = app.reset_pass.clone();
                app.send(Command::ResetUserPassword { username: uname.clone(), new_password: np });
                app.reset_user = None;
            }
            if ui.button("Cancel").clicked() {
                app.reset_user = None;
            }
        });
    }

    // Groups list
    ui.heading("Groups");
    for group in &app.groups {
        ui.horizontal(|ui| {
            ui.label(format!("{}  [perms: {}]", group.name, group.permissions));
            let gname = group.name.clone();
            if ui.button("Edit").clicked() {
                app.edit_group = Some(gname);
                app.edit_group_perms = group.permissions.clone();
            }
        });
    }

    // Group edit panel
    if let Some(gname) = app.edit_group.clone() {
        ui.group(|ui| {
            ui.label(format!("Edit group: {}", gname));
            ui.horizontal(|ui| {
                ui.label("Permissions (comma-separated, '*' = all):");
                ui.text_edit_singleline(&mut app.edit_group_perms);
            });
            if ui.button("Save group").clicked() {
                let perms = app.edit_group_perms.clone();
                app.send(Command::SetGroupPermissions { name: gname.clone(), permissions: perms });
                app.edit_group = None;
            }
            if ui.button("Cancel").clicked() {
                app.edit_group = None;
            }
        });
    }
}

// ---------------------------------------------------------------------------
// User configuration: persists small settings (currently just the beacon UDP
// port) in the user's config directory so they survive GUI restarts.
// ---------------------------------------------------------------------------
mod config {
    use anyhow::{Context, Result};
    use serde::{Deserialize, Serialize};

    /// The GUI's persisted configuration. Kept as a struct (not loose keys)
    /// so future settings can be added without breaking old files.
    #[derive(Debug, Clone, Serialize, Deserialize)]
    pub struct GuiConfig {
        /// UDP port the daemon broadcasts its beacon on; the GUI listens here.
        #[serde(default = "default_beacon_port")]
        pub beacon_port: u16,
    }

    pub fn default_beacon_port() -> u16 {
        9501
    }

    // Manual Default (not derived) so the fallback port is 9501, not 0.
    impl Default for GuiConfig {
        fn default() -> Self {
            GuiConfig {
                beacon_port: default_beacon_port(),
            }
        }
    }

    /// The config file path in the user's platform config directory, e.g.
    /// `~/.config/shoddy-raid/gui.json` on Linux. Returns None if no home dir.
    fn config_path() -> Option<std::path::PathBuf> {
        let base = dirs::config_dir()?;
        Some(base.join("shoddy-raid").join("gui.json"))
    }

    /// Loads the persisted config from the user's config directory. Returns
    /// `None` when no config file exists (or no config dir is available), so
    /// callers can distinguish "user never set a port" from an explicit value.
    pub fn load() -> Option<GuiConfig> {
        let path = config_path()?;
        match std::fs::read_to_string(&path) {
            Ok(s) => Some(serde_json::from_str(&s).unwrap_or_default()),
            Err(_) => None,
        }
    }

    /// Saves the beacon port (preserving any other persisted fields) to the
    /// user config dir, creating parent directories as needed.
    pub fn save_beacon_port(port: u16) -> Result<()> {
        let path = config_path()
            .context("No user config directory available")?;
        save_to(&path, port)
    }

    /// Saves the beacon port at `path`, merging with any existing config so we
    /// don't clobber other fields (including ones this version of the GUI
    /// doesn't know about).
    fn save_to(path: &std::path::Path, port: u16) -> Result<()> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("Failed to create {:?}", parent))?;
        }

        // Merge at the JSON level so unknown fields survive a round-trip.
        let mut obj: serde_json::Value = match std::fs::read_to_string(path) {
            Ok(s) => serde_json::from_str(&s).unwrap_or(serde_json::json!({})),
            Err(_) => serde_json::json!({}),
        };
        if !obj.is_object() {
            obj = serde_json::json!({});
        }
        obj["beacon_port"] = serde_json::json!(port);

        let json = serde_json::to_string_pretty(&obj)
            .context("Failed to serialize GUI config")?;
        std::fs::write(&path, json)
            .with_context(|| format!("Failed to write {:?}", path))?;
        Ok(())
    }

    /// The directory the config file lives in (for UI display), if any.
    pub fn dir_display() -> Option<String> {
        dirs::config_dir().map(|p| p.join("shoddy-raid").display().to_string())
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        /// A unique temp path per test so parallel tests don't collide.
        fn temp_path(name: &str) -> std::path::PathBuf {
            let mut p = std::env::temp_dir();
            p.push(format!("gui-config-test-{}-{}", name, std::process::id()));
            p
        }

        #[test]
        fn default_struct_uses_fallback_port_not_zero() {
            // Regression: a derived Default would give port 0.
            let cfg = GuiConfig::default();
            assert_eq!(cfg.beacon_port, 9501);
        }

        #[test]
        fn corrupt_file_falls_back_to_defaults_on_save() {
            // A corrupt existing file must not break a save; the port is
            // written and the garbage discarded.
            let p = temp_path("corrupt-save");
            std::fs::write(&p, "not json at all").unwrap();
            save_to(&p, 4321).unwrap();
            let raw: serde_json::Value =
                serde_json::from_str(&std::fs::read_to_string(&p).unwrap()).unwrap();
            assert_eq!(raw["beacon_port"], 4321);
            std::fs::remove_file(p).ok();
        }

        #[test]
        fn save_then_load_roundtrip() {
            let p = temp_path("roundtrip");
            save_to(&p, 7777).unwrap();
            // Deserialize the written file and check the port round-trips.
            let cfg: GuiConfig = serde_json::from_str(&std::fs::read_to_string(&p).unwrap()).unwrap();
            assert_eq!(cfg.beacon_port, 7777);
            std::fs::remove_file(p).ok();
        }

        #[test]
        fn save_merges_with_existing_fields() {
            let p = temp_path("merge");
            // Simulate a config written by another tool with an extra field.
            std::fs::write(&p, r#"{"beacon_port": 1234, "other_field": true}"#).unwrap();
            save_to(&p, 5678).unwrap();

            let raw: serde_json::Value =
                serde_json::from_str(&std::fs::read_to_string(&p).unwrap()).unwrap();
            assert_eq!(raw["beacon_port"], 5678);
            assert_eq!(raw["other_field"], true, "unknown fields must survive a save");
            std::fs::remove_file(p).ok();
        }

        #[test]
        fn missing_field_deserializes_to_default() {
            // A config file without the beacon_port key must deserialize to
            // the fallback port (not 0), via the serde default.
            let cfg: GuiConfig = serde_json::from_str(r#"{}"#).unwrap();
            assert_eq!(cfg.beacon_port, 9501);
        }
    }
}

// ---------------------------------------------------------------------------
// UDP beacon discovery: listens for the daemon's broadcast offers (same JSON
// payload and mechanism as the web UI's beacon listener) and reports each
// discovered daemon back to the UI thread.
// ---------------------------------------------------------------------------
mod beacon {
    use std::net::UdpSocket;
    use std::sync::{Arc, atomic::{AtomicBool, Ordering}};
    use std::time::Duration;

    /// A daemon offer parsed from a beacon datagram plus the UDP source
    /// address (the host the daemon is actually reachable at).
    #[derive(Debug, Clone)]
    pub struct DiscoveredDaemon {
        pub daemon_id: String,
        /// The daemon's listen endpoint (e.g. "0.0.0.0:9443") — only its port
        /// is usable; the host part must come from the UDP source address.
        pub endpoint: String,
        pub tls: bool,
        pub tls_cert_pem: Option<String>,
        /// Ready-to-use URL: scheme from `tls`, host = UDP source IP, port from
        /// `endpoint` (mirrors the web UI's browser_url()).
        pub url: String,
    }

    /// Spawns a thread that listens on the beacon UDP port and sends each
    /// discovered daemon over `tx`. The thread exits when `stop` is set (so a
    /// respawned listener can retire the old one) or when the receiver is
    /// dropped.
    pub fn spawn_listener(
        port: u16,
        tx: std::sync::mpsc::Sender<DiscoveredDaemon>,
        stop: Arc<AtomicBool>,
    ) -> std::thread::JoinHandle<()> {
        std::thread::spawn(move || {
            let socket = match UdpSocket::bind(format!("0.0.0.0:{}", port)) {
                Ok(s) => s,
                Err(e) => {
                    eprintln!("Failed to bind beacon UDP port {}: {}", port, e);
                    return;
                }
            };
            let _ = socket.set_read_timeout(Some(Duration::from_millis(250)));
            let mut buf = [0u8; 4096];
            loop {
                if stop.load(Ordering::SeqCst) {
                    return;
                }
                match socket.recv_from(&mut buf) {
                    Ok((n, src)) => {
                        let raw: serde_json::Value = match serde_json::from_slice(&buf[..n]) {
                            Ok(v) => v,
                            Err(_) => continue,
                        };
                        let endpoint = match raw.get("endpoint").and_then(|v| v.as_str()) {
                            Some(e) => e.to_string(),
                            None => continue,
                        };
                        let daemon_id = raw
                            .get("daemon_id")
                            .and_then(|v| v.as_str())
                            .unwrap_or("unknown")
                            .to_string();
                        let tls = raw.get("tls").and_then(|v| v.as_bool()).unwrap_or(false);
                        let cert_pem = raw
                            .get("tls_cert_pem")
                            .and_then(|v| v.as_str())
                            .map(|s| s.to_string());
                        // Build the reachable URL: host from the UDP source IP,
                        // port from the daemon's listen endpoint, scheme from tls.
                        let url = match endpoint.rsplit_once(':') {
                            Some((_h, port)) if !port.is_empty() && port.chars().all(|c| c.is_ascii_digit()) => {
                                let scheme = if tls { "https" } else { "http" };
                                format!("{}://{}:{}", scheme, src.ip(), port)
                            }
                            _ => continue,
                        };
                        let d = DiscoveredDaemon {
                            daemon_id,
                            endpoint,
                            tls,
                            tls_cert_pem: cert_pem,
                            url,
                        };
                        if tx.send(d).is_err() {
                            return;
                        }
                    }
                    Err(_) => continue, // timeout or transient error; keep listening
                }
            }
        })
    }

    #[cfg(test)]
    mod tests {
        use super::*;
        use std::time::Instant;

        /// Grabs a free UDP port by binding to 0.0.0.0:0 and reading back the
        /// assigned port, then releasing it.
        fn free_udp_port() -> u16 {
            let s = UdpSocket::bind("0.0.0.0:0").expect("bind ephemeral");
            s.local_addr().unwrap().port()
        }

        #[test]
        fn listener_discovers_daemon_on_custom_port() {
            let port = free_udp_port();
            let (tx, rx) = std::sync::mpsc::channel::<DiscoveredDaemon>();
            let stop = Arc::new(AtomicBool::new(false));
            spawn_listener(port, tx, std::sync::Arc::clone(&stop));

            // Give the listener thread a moment to finish binding; otherwise
            // the first datagram can be sent before the socket is ready and
            // dropped (ECONNREFUSED), which would flake this test.
            std::thread::sleep(Duration::from_millis(150));

            // Send a beacon offer the way the daemon would (from 127.0.0.1).
            let client = UdpSocket::bind("0.0.0.0:0").expect("bind sender");
            let payload = serde_json::json!({
                "daemon_id": "test-daemon",
                "endpoint": "0.0.0.0:9603",
                "tls": false,
                "tls_cert_pem": null
            })
            .to_string();
            client.send_to(payload.as_bytes(), ("127.0.0.1", port)).expect("send offer");

            // Poll for the listener's report (std mpsc has no recv_timeout).
            let deadline = std::time::Instant::now() + Duration::from_secs(3);
            let d = loop {
                if let Ok(d) = rx.try_recv() {
                    break d;
                }
                assert!(
                    Instant::now() < deadline,
                    "timed out waiting for discovered daemon"
                );
                std::thread::sleep(Duration::from_millis(20));
            };
            assert_eq!(d.daemon_id, "test-daemon");
            assert!(!d.tls);
            assert_eq!(d.url, "http://127.0.0.1:9603", "URL must use source IP + endpoint port");

            stop.store(true, Ordering::SeqCst);
        }
    }
}

fn main() -> Result<()> {
    let endpoint = std::env::args().nth(1);
    let ca_cert = std::env::args().nth(2);

    // Beacon port precedence: CLI arg > saved user config > default (9501).
    let beacon_port: u16 = std::env::args()
        .nth(3)
        .and_then(|s| s.parse().ok())
        .or_else(|| config::load().map(|c| c.beacon_port))
        .unwrap_or(config::default_beacon_port());

    // Beacon discovery runs in the background from startup; the login screen
    // lists whatever offers arrive. A CLI endpoint still works as an override:
    // it is preselected by being sent first on Connect (see draw_login).
    let (daemon_tx, daemon_rx) = std_mpsc::channel::<beacon::DiscoveredDaemon>();
    let initial_stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    beacon::spawn_listener(beacon_port, daemon_tx.clone(), std::sync::Arc::clone(&initial_stop));

    let (cmd_tx, cmd_rx) = std_mpsc::channel::<Command>();
    let (evt_tx, evt_rx) = std_mpsc::channel::<Event>();
    spawn_worker(endpoint.unwrap_or_else(|| "http://127.0.0.1:9443".to_string()), ca_cert.clone(), cmd_rx, evt_tx);

    let mut app = App::new(cmd_tx, evt_rx, daemon_rx, daemon_tx, ca_cert, beacon_port);
    app.beacon_stop = Some(initial_stop);
    let options = eframe::NativeOptions {
        viewport: egui::ViewportBuilder::default().with_inner_size([900.0, 600.0]),
        ..Default::default()
    };
    eframe::run_native(
        "shoddy-raid",
        options,
        Box::new(|_cc| Ok(Box::new(GuiApp::new(app)) as Box<dyn eframe::App>)),
    )?;
    Ok(())
}