//! Message protocol between the UI thread and the background worker.
//!
//! The UI sends `Command`s to the worker and receives `Event`s back over
//! std mpsc channels, polled each frame in the egui update loop. No async
//! code runs inside egui callbacks.

use crate::jobs::{Job, JobStatus};
use daemon::pb;
use std::path::PathBuf;

/// A file to upload: its local source path, its destination path (relative to
/// dst_root), and its size.
#[derive(Clone)]
pub struct UploadEntry {
    pub source_path: PathBuf,
    pub path_components: Vec<String>,
    pub file_size: u64,
}

// ---------------------------------------------------------------------------
// Commands sent from the UI to the background worker.
// ---------------------------------------------------------------------------
pub enum Command {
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
    /// streams chunks via WriteUploadFile). `write_order` is the daemon's
    /// recommended send order (indices into `entries`, smallest virtual file
    /// first); virtual files MUST be sent in this relative order because they
    /// pack into a shared container stream. Physical entries (not listed) may
    /// be interleaved freely.
    UploadFiles {
        session_id: String,
        entries: Vec<UploadEntry>,
        write_order: Vec<u32>,
    },
    AbortUpload { session_id: String },
    /// Creates an empty directory at `path` in the pool filesystem (the
    /// daemon creates any missing intermediate directories too).
    CreateDirectory { path: Vec<String> },
    DeleteFile { path: Vec<String> },
    /// Recursively deletes a directory and everything it contains from the pool.
    DeleteDirectory { path: Vec<String> },
    /// `dry_run` applies to scrubs only.
    StartJob { job: Job, dry_run: bool },
    JobStatus { job: Job },
    CancelJob { job: Job },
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

// ---------------------------------------------------------------------------
// Events sent from the background worker back to the UI.
// ---------------------------------------------------------------------------
pub enum Event {
    ConnectOk { endpoint: String },
    ConnectErr { message: String },
    LoginOk { token: String, username: String },
    LoginErr { message: String },
    LogoutOk,
    InfoOk { info: pb::InfoResult },
    InfoErr { message: String },
    ListDirOk { path: Vec<String>, entries: Vec<pb::ListDirectoryEntry> },
    ListDirErr { message: String },
    /// Live download progress: cumulative bytes received so far for this
    /// file. Emitted per chunk by the worker's ReadFile stream loop, so a
    /// large file updates the bar continuously instead of only at completion.
    DownloadProgress { bytes_read: u64 },
    DownloadOk { path: Vec<String>, message: String },
    DownloadErr { message: String },
    BeginUploadOk {
        session_id: String,
        committed: bool,
        files_committed: u64,
        stored_bytes: u64,
        /// Recommended send order (indices into the entries, smallest virtual
        /// file first). Virtual files must be sent in this order; physical
        /// entries are not listed and may be interleaved freely.
        write_order: Vec<u32>,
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
    /// Live upload progress: cumulative bytes sent so far in this session
    /// (including earlier entries). Emitted per chunk by the reader thread
    /// (see client::stream_upload_session), so a single large file updates the
    /// bar continuously instead of only at the end of its stream.
    UploadProgress { bytes_sent: u64 },
    AbortUploadOk,
    AbortUploadErr { message: String },
    CreateDirectoryOk { path: Vec<String>, created: bool },
    CreateDirectoryErr { message: String },
    DeleteFileOk { path: Vec<String> },
    DeleteFileErr { message: String },
    DeleteDirectoryOk { path: Vec<String> },
    DeleteDirectoryErr { message: String },
    StartJobOk { job: Job },
    StartJobErr { job: Job, message: String },
    JobStatusOk { job: Job, status: JobStatus },
    JobStatusErr { job: Job, message: String },
    CancelJobOk { job: Job },
    CancelJobErr { job: Job, message: String },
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
