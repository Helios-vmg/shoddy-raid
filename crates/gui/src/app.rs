//! App state: the UI's model of the world plus the event-handling logic that
//! applies worker `Event`s to it. The egui drawing code lives in `ui`.

use crate::beacon;
use crate::config;
use crate::messages::{Command, Event, UploadEntry};
use daemon::pb;
use std::path::PathBuf;
use std::sync::mpsc as std_mpsc;
use std::time::{Duration, Instant};

/// The full UI state. Owns the command/event channel ends, the session, the
/// daemon discovery state, and the per-view data.
pub struct App {
    pub cmd_tx: std_mpsc::Sender<Command>,
    pub evt_rx: std_mpsc::Receiver<Event>,
    // Session
    pub logged_in: bool,
    pub username: String,
    pub token: String,
    // Daemon discovery (UDP beacon, same mechanism as the web UI)
    pub daemon_url: Option<String>,
    pub ca_cert_path: Option<String>,
    /// The beacon UDP port currently being listened on. Editable in the login
    /// screen; persisted to the user config dir when changed.
    pub beacon_port: u16,
    /// Text buffer for the beacon port field (kept as text so the user can
    /// type freely; parsed on Apply).
    pub beacon_port_text: String,
    pub discovered_daemons: Vec<beacon::DiscoveredDaemon>,
    pub selected_daemon: usize,
    pub daemon_evt_rx: std_mpsc::Receiver<beacon::DiscoveredDaemon>,
    /// Sender half of the discovery channel; cloned into each listener thread
    /// so a respawned listener still delivers to this same receiver.
    pub daemon_tx: std_mpsc::Sender<beacon::DiscoveredDaemon>,
    /// Stop flag for the current listener thread (set on respawn so the old
    /// thread exits instead of leaking).
    pub beacon_stop: Option<std::sync::Arc<std::sync::atomic::AtomicBool>>,
    // Views
    pub view: View,
    // Pool details (fetched on demand; shown while `show_pool_details` is set)
    pub info: Option<pb::InfoResult>,
    pub show_pool_details: bool,
    /// One-shot flag: focus the username field once when the login screen is
    /// first drawn.
    pub focus_username_once: bool,
    // Browser
    pub current_path: Vec<String>,
    pub entries: Vec<pb::ListDirectoryEntry>,
    /// "New folder" prompt state (browser view): when `show_new_folder` is
    /// set, the browser shows an inline name field; on Create it sends
    /// Command::CreateDirectory for current_path ++ [new_folder_name].
    pub show_new_folder: bool,
    pub new_folder_name: String,
    // Upload
    pub upload: UploadState,
    // Download (live progress while a ReadFile stream is in flight)
    pub download: DownloadState,
    /// Dropped files/directories awaiting confirmation (browser view only).
    pub pending_drop: Option<PendingDrop>,
    /// Directory path staged for recursive deletion, awaiting user
    /// confirmation in the browser view. Nothing is sent to the daemon until
    /// the user clicks Delete.
    pub pending_delete_dir: Option<Vec<String>>,
    /// File path staged for deletion, awaiting user confirmation in the
    /// browser view (same dialog as directory deletes). Nothing is sent to
    /// the daemon until the user clicks Delete.
    pub pending_delete_file: Option<Vec<String>>,
    // Scrub
    pub scrub_status: Option<pb::ScrubStatusResponse>,
    /// When to next request the scrub's status. `None` while there's no reason
    /// to expect it to change, or while a request is in flight.
    pub scrub_poll_at: Option<Instant>,
    // Admin
    pub users: Vec<pb::UserEntry>,
    pub groups: Vec<pb::GroupEntry>,
    pub permissions: Vec<String>,
    // Admin editing state
    pub edit_user: Option<String>,
    pub edit_user_perms: String,
    pub edit_user_groups: String,
    pub edit_group: Option<String>,
    pub edit_group_perms: String,
    pub reset_user: Option<String>,
    pub reset_pass: String,
    // Status / messages
    pub status: String,
    // Input buffers
    pub login_user: String,
    pub login_pass: String,
    pub new_user: String,
    pub new_user_pass: String,
    pub new_group: String,
    pub change_old: String,
    pub change_new: String,
    pub scrub_dry_run: bool,
    /// Number of commands sent to the worker that have not yet received their
    /// terminal event. While > 0, `ui` keeps requesting repaints so results
    /// (pool details, delete, list, ...) appear without needing mouse input.
    pub pending_ops: usize,
}

/// How often to request the status of a running scrub.
const SCRUB_POLL_INTERVAL: Duration = Duration::from_secs(1);

#[derive(PartialEq)]
pub enum View {
    Login,
    Browser,
    Admin,
}

pub struct UploadState {
    pub active: bool,
    pub session_id: String,
    pub entries: Vec<UploadEntry>,
    pub current_entry: usize,
    pub total_bytes: u64,
    pub sent_bytes: u64,
    pub message: String,
}

impl UploadState {
    pub fn idle() -> Self {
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

/// Live state of the in-flight download (browser view). `total_bytes` is the
/// file size from the directory listing; `bytes_read` tracks the ReadFile
/// stream as chunks arrive. Cleared on completion or error.
pub struct DownloadState {
    pub active: bool,
    pub path: Vec<String>,
    pub total_bytes: u64,
    pub bytes_read: u64,
}

impl DownloadState {
    pub fn idle() -> Self {
        DownloadState {
            active: false,
            path: Vec::new(),
            total_bytes: 0,
            bytes_read: 0,
        }
    }
}

/// A batch of files/directories dropped from the OS file manager, staged for
/// user confirmation before a single atomic upload is started (see the
/// confirmation dialog in `ui`). Nothing is sent to the daemon until the user
/// clicks Upload.
pub struct PendingDrop {
    /// The top-level paths that were dropped (shown in the confirm dialog).
    pub roots: Vec<PathBuf>,
    /// All files to upload, with destination components relative to dst_root
    /// (the current browser directory).
    pub entries: Vec<UploadEntry>,
    pub total_bytes: u64,
    /// all-or-nothing for this batch; applied per-file on every fs row the
    /// daemon creates for it.
    pub all_or_nothing: bool,
}

impl App {
    pub fn new(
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
            show_new_folder: false,
            new_folder_name: String::new(),
            upload: UploadState::idle(),
            download: DownloadState::idle(),
            pending_drop: None,
            pending_delete_dir: None,
            pending_delete_file: None,
            scrub_status: None,
            scrub_poll_at: None,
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
            new_user: String::new(),
            new_user_pass: String::new(),
            new_group: String::new(),
            change_old: String::new(),
            change_new: String::new(),
            scrub_dry_run: true,
            pending_ops: 0,
        }
    }

    /// Sends a command to the worker and marks it in-flight. The matching
    /// terminal event (see `is_terminal`) decrements `pending_ops`.
    pub fn send(&mut self, cmd: Command) {
        if self.cmd_tx.send(cmd).is_ok() {
            self.pending_ops += 1;
        }
    }

    /// Requests the scrub's status if it's time to. Returns how long to wait
    /// until calling this again, if it's needed at all.
    pub fn poll_scrub(&mut self) -> Option<Duration> {
        let remaining = self.scrub_poll_at?.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            self.scrub_poll_at = None;
            self.send(Command::ScrubStatus);
            return None;
        }
        Some(remaining)
    }

    /// Restarts the beacon listener on `port` (stopping the previous thread)
    /// and persists the port to the user config dir so it survives restarts.
    pub fn apply_beacon_port(&mut self, port: u16) {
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

    /// True if `evt` is the final answer to a command sent via `send()`.
    /// Progress events (UploadProgress, and per-entry WriteFileOk completions
    /// that are not the commit) arrive mid-command and must NOT decrement the
    /// in-flight counter — only the terminal event does.
    fn is_terminal(evt: &Event) -> bool {
        match evt {
            Event::WriteFileOk { committed, .. } => *committed,
            Event::UploadProgress { .. } => false,
            Event::DownloadProgress { .. } => false,
            _ => true,
        }
    }

    /// Polls the event channels and applies events to state. Also folds in
    /// any daemons discovered by the beacon listener thread since last frame.
    pub fn poll_events(&mut self) {
        while let Ok(d) = self.daemon_evt_rx.try_recv() {
            if !self.discovered_daemons.iter().any(|x| x.url == d.url) {
                self.discovered_daemons.push(d);
            }
        }
        while let Ok(evt) = self.evt_rx.try_recv() {
            // A terminal event is the final answer to one sent command; it
            // clears that command's in-flight slot. Progress events (and
            // per-entry WriteFileOk completions) are not terminal.
            if Self::is_terminal(&evt) {
                self.pending_ops = self.pending_ops.saturating_sub(1);
            }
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
                    self.scrub_status = None;
                    self.scrub_poll_at = None;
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
                // Live progress from the worker's ReadFile stream loop. The
                // value is absolute for this file, so assign (not accumulate).
                Event::DownloadProgress { bytes_read } => {
                    if self.download.active {
                        self.download.bytes_read = bytes_read;
                    }
                }
                Event::DownloadOk { path, message } => {
                    self.download = DownloadState::idle();
                    self.status = format!("Downloaded {}: {}", path.join("/"), message);
                }
                Event::DownloadErr { message } => {
                    self.download = DownloadState::idle();
                    self.status = format!("Download error: {}", message);
                }
                Event::BeginUploadOk { session_id, committed, files_committed, stored_bytes, write_order, .. } => {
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
                        // Kick off the streaming upload in the worker, honoring
                        // the daemon's write_order (virtual files first).
                        let entries = self.upload.entries.clone();
                        self.send(Command::UploadFiles { session_id, entries, write_order });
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
                // Live progress from the reader thread (per chunk). Absolute for
                // the session (earlier entries already offset in), so assign.
                Event::UploadProgress { bytes_sent } => {
                    if self.upload.active {
                        self.upload.sent_bytes = bytes_sent;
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
                Event::CreateDirectoryOk { path, created } => {
                    self.show_new_folder = false;
                    self.new_folder_name.clear();
                    if created {
                        self.status = format!("Created directory {}", path.join("/"));
                    } else {
                        self.status = format!("Directory {} already exists", path.join("/"));
                    }
                    self.send(Command::ListDir { path: self.current_path.clone() });
                }
                Event::CreateDirectoryErr { message } => {
                    // Keep the prompt open so the user can fix the name.
                    self.status = format!("New folder error: {}", message);
                }
                Event::DeleteFileOk { path } => {
                    self.status = format!("Deleted {}", path.join("/"));
                    self.send(Command::ListDir { path: self.current_path.clone() });
                }
                Event::DeleteFileErr { message } => self.status = format!("Delete error: {}", message),
                Event::DeleteDirectoryOk { path } => {
                    self.status = format!("Deleted directory {} and its contents", path.join("/"));
                    self.send(Command::ListDir { path: self.current_path.clone() });
                }
                Event::DeleteDirectoryErr { message } => self.status = format!("Delete directory error: {}", message),
                Event::ScrubOk => {
                    self.status = "Scrub started".to_string();
                    self.scrub_poll_at = Some(Instant::now());
                }
                Event::ScrubErr { message } => {
                    self.status = format!("Scrub error: {}", message);
                    // It may be because one is already running.
                    self.scrub_poll_at = Some(Instant::now());
                }
                Event::ScrubStatusOk { status } => {
                    let active = matches!(status.state(), pb::JobState::Running | pb::JobState::Cancelling);
                    self.scrub_poll_at = (active && self.logged_in).then(|| Instant::now() + SCRUB_POLL_INTERVAL);
                    self.scrub_status = Some(status);
                }
                Event::ScrubStatusErr { message } => self.status = format!("Scrub status error: {}", message),
                Event::CancelScrubOk => {
                    self.status = "Scrub cancelled".to_string();
                    self.scrub_poll_at = Some(Instant::now());
                }
                Event::CancelScrubErr { message } => self.status = format!("Cancel scrub error: {}", message),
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
