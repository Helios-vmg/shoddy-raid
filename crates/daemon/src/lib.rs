mod auth;
pub mod config;

use anyhow::{Context, Result};
use libsraid::device::BoxDevice;
use libsraid::{JobState, LibSRaid, PoolGeometry};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use rusqlite::Transaction;
use tonic::{Request, Response, Status, transport::Server};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;

/// Metadata for a single file of an upload session: its destination path
/// (relative to the pool root, i.e. dst_root ++ entry.path_components), its
/// declared size, and the superblocks reserved for it (in file order).
///
/// Virtual entries (`is_virtual == true`) do NOT own their superblocks — they
/// are slices of a shared container stream: `virtual_offset` is this file's
/// byte offset within that concatenated stream, and its data is written into
/// the session's shared buffer (see `UploadSession::container_buffer`). The
/// entry's own `superblock_ids` stay empty for virtuals; the container's
/// superblocks live in `UploadSession::container_superblock_ids`.
#[derive(Clone)]
struct UploadEntryMeta {
    path_components: Vec<String>,
    file_size: u64,
    superblock_ids: Vec<u64>,
    is_virtual: bool,
    virtual_offset: u64,
}

/// The in-memory state of one active upload session. All pre-allocation
/// (superblocks + directory structure) lives here and nowhere else — nothing
/// is written to the database until the session commits. When the session ends
/// (commit or abort) the coordinator releases its reservations so others can
/// allocate them.
struct UploadSession {
    session_id: String,
    entries: Vec<UploadEntryMeta>,
    /// Indices of entries that have reached their declared size.
    complete_entries: HashSet<usize>,
    /// Entries with an active WriteUploadFile stream (at most one stream per
    /// entry). A second concurrent stream claiming the same entry is rejected,
    /// so no entry's bytes can be appended twice — and virtual entries cannot
    /// race past the write_order cursor.
    active_streams: HashSet<usize>,
    /// Finalized whole-file BLAKE3 hashes, keyed by entry index, filled in as
    /// each entry's write stream completes. Consumed at commit.
    finalized_hashes: HashMap<usize, String>,
    /// The directory/file paths this session will create (prefixes absent from
    /// the DB at Begin time). Existing directories are shared and not reserved.
    reserved_paths: HashSet<Vec<String>>,
    /// The order in which virtual entries must be written (indices into
    /// `entries`, smallest virtual first). Virtual files pack into a shared
    /// container stream, so their writes MUST arrive in this relative order —
    /// the daemon enforces it (Option A). Physical entries are not listed here
    /// and may be interleaved freely.
    write_order: Vec<usize>,
    /// Cursor into `write_order`: the index of the next virtual entry that may
    /// begin its write stream. A virtual entry is only allowed to start when
    /// it is `write_order[next_virtual_write]`; after it completes, the cursor
    /// advances. This guarantees the container stream is appended in order.
    next_virtual_write: usize,
    all_or_nothing: i64,
    logical_superblock_size: u64,
    /// Pool geometry, read once at BeginUpload so per-superblock writes never
    /// re-query the database.
    geom: PoolGeometry,
    /// The pool's disks, opened ONCE at BeginUpload as UPLOAD_BLOCK_WINDOW
    /// independent handle sets (instead of re-opening each disk — with its
    /// header validation — per superblock). Each set is used by at most one
    /// in-flight block at a time (the pipeline window), so parallel blocks
    /// never contend on a shared write lock; the inner mutex remains as a
    /// safety net. Dropped when the session is released and no stream holds a
    /// clone anymore.
    disks: Vec<std::sync::Arc<tokio::sync::Mutex<Vec<BoxDevice>>>>,
    /// Shared container state for this session's virtual entries (all-or-
    /// nothing: either every field is set or none are). The virtual files of
    /// one upload are packed tightly into ONE physical file — a continuous
    /// stream spanning `container_superblock_ids` superblocks. Virtual entry
    /// streams append their bytes to this shared buffer; whenever it holds a
    /// full logical superblock, that superblock is flushed to disk and the
    /// next container superblock ID (tracked by `next_sb`) is consumed. The
    /// BLAKE3 hasher accumulates the whole concatenated stream — its finalized
    /// digest becomes the container's stored hash at commit time. In-order
    /// writes are enforced per entry (a virtual entry may only start once all
    /// earlier virtual entries in write_order have completed), so appends to
    /// this buffer always arrive in stream order.
    container_stream: std::sync::Arc<tokio::sync::Mutex<VirtualContainerStream>>,
    container_hasher: std::sync::Arc<tokio::sync::Mutex<blake3::Hasher>>,
    container_superblock_ids: Vec<u64>,
}

/// The unflushed tail of a session's shared virtual-file container stream,
/// plus the index of the next container superblock to flush. Guarded by the
/// session's `container_stream` mutex; virtual entry streams are serialized
/// (in write_order) so appends always extend the tail in order.
struct VirtualContainerStream {
    /// Bytes appended so far but not yet flushed to a full superblock.
    buf: Vec<u8>,
    /// Index into the container's superblock IDs of the next flush target.
    next_sb: usize,
}

/// Per-entry write state for one WriteUploadFile stream: the entry's BLAKE3
/// hasher (whole-file hash), bytes received so far, and — for physical
/// entries only — the unflushed superblock tail plus the index of the next
/// superblock to fill. Virtual entries leave sb_buffer/sb_index unused (their
/// bytes flow into the shared container stream instead).
struct EntryWriteState {
    hasher: blake3::Hasher,
    received: u64,
    sb_buffer: Vec<u8>,
    sb_index: usize,
}

impl EntryWriteState {
    fn new() -> Self {
        EntryWriteState {
            hasher: blake3::Hasher::new(),
            received: 0,
            sb_buffer: Vec::new(),
            sb_index: 0,
        }
    }
}

/// A cheap snapshot of one session entry's immutable metadata for the duration
/// of a WriteUploadFile stream (file_size, superblock IDs, virtual flag) —
/// taken under the coordinator read lock so chunk processing never holds it.
struct EntryMetaSnapshot {
    file_size: u64,
    superblock_ids: Vec<u64>,
    is_virtual: bool,
}

impl UploadSession {
    fn reserved_sb_ids(&self) -> impl Iterator<Item = u64> {
        self.entries.iter().flat_map(|e| e.superblock_ids.iter().copied())
            .chain(self.container_superblock_ids.iter().copied())
    }
}

/// The centralized, in-memory source of truth for all active upload
/// reservations. `reserved_sb_ids` is the union of every active session's
/// superblocks; `reserved_paths` is the union of every active session's
/// to-be-created paths. BeginUpload consults both (under the raid lock) so two
/// concurrent uploads can never claim the same superblock or path.
struct UploadCoordinator {
    sessions: HashMap<String, UploadSession>,
    reserved_sb_ids: HashSet<u64>,
    reserved_paths: HashSet<Vec<String>>,
}

impl UploadCoordinator {
    fn new() -> Self {
        UploadCoordinator {
            sessions: HashMap::new(),
            reserved_sb_ids: HashSet::new(),
            reserved_paths: HashSet::new(),
        }
    }

    fn register(&mut self, session: UploadSession) {
        for entry in &session.entries {
            for sb in &entry.superblock_ids {
                self.reserved_sb_ids.insert(*sb);
            }
        }
        for p in &session.reserved_paths {
            self.reserved_paths.insert(p.clone());
        }
        self.sessions.insert(session.session_id.clone(), session);
    }

    /// Removes a session and releases its reservations. Idempotent for
    /// unknown/expired session IDs.
    fn release(&mut self, session_id: &str) {
        if let Some(s) = self.sessions.remove(session_id) {
            for sb in s.reserved_sb_ids() {
                self.reserved_sb_ids.remove(&sb);
            }
            for p in s.reserved_paths {
                self.reserved_paths.remove(&p);
            }
        }
    }
}

/// The number of logical superblocks that may be in flight (buffered or being
/// written) per upload stream at once, and the number of independent disk
/// handle sets each session pre-opens. Each set is used by at most one
/// in-flight block at a time, so parallel blocks never contend on a shared
/// write lock — and each writes its disjoint superblock region as a single
/// contiguous block per disk (see `disk::write_superblock_to_disks`).
const UPLOAD_BLOCK_WINDOW: usize = 4;

/// Submits one logical superblock's data to be written by a blocking worker,
/// using the session's pre-opened disk sets. The lock is acquired INSIDE the
/// worker thread (`blocking_lock` panics in an async context; `spawn_blocking`
/// runs outside one — exactly what it is for). Returns the worker handle;
/// callers await it directly or through a [`BlockPipeline`] window.
async fn submit_superblock_write(
    disks: &[std::sync::Arc<tokio::sync::Mutex<Vec<BoxDevice>>>],
    slot: usize,
    superblock_id: u64,
    data: Vec<u8>,
    geom: &PoolGeometry,
) -> tokio::task::JoinHandle<Result<(), anyhow::Error>> {
    let set = disks[slot % disks.len()].clone();
    // PoolGeometry is Copy — copy it so the closure owns its data ('static).
    let geom = *geom;
    tokio::task::spawn_blocking(move || {
        let mut disk_files = set.blocking_lock();
        libsraid::disk::write_superblock_to_disks(superblock_id, data, &geom, &mut *disk_files)
            .map_err(|e| anyhow::anyhow!("Failed to write superblock {}: {}", superblock_id, e))
    })
}

/// Bounded window of in-flight superblock writes for one upload stream.
/// `submit` awaits the oldest worker once [`UPLOAD_BLOCK_WINDOW`] blocks are
/// already pending, so memory stays bounded (~window × logical superblock)
/// even for huge files; `drain` waits for every remaining write — commit must
/// never run while a block of the entry is still in flight.
struct BlockPipeline {
    disks: Vec<std::sync::Arc<tokio::sync::Mutex<Vec<BoxDevice>>>>,
    geom: PoolGeometry,
    pending: std::collections::VecDeque<tokio::task::JoinHandle<Result<(), anyhow::Error>>>,
}

impl BlockPipeline {
    fn new(
        disks: &[std::sync::Arc<tokio::sync::Mutex<Vec<BoxDevice>>>],
        geom: &PoolGeometry,
    ) -> Self {
        BlockPipeline {
            disks: disks.to_vec(),
            geom: *geom,
            pending: std::collections::VecDeque::new(),
        }
    }

    /// Submits one block (slot = its global index within the file/container)
    /// and enforces the in-flight window.
    async fn submit(&mut self, slot: usize, superblock_id: u64, data: Vec<u8>) -> Result<()> {
        if self.pending.len() >= UPLOAD_BLOCK_WINDOW {
            let oldest = self.pending.pop_front().unwrap();
            match oldest.await {
                Ok(Ok(())) => {}
                Ok(Err(e)) => return Err(e),
                Err(join_err) => {
                    return Err(anyhow::anyhow!("Superblock write worker failed: {}", join_err))
                }
            }
        }
        let handle = submit_superblock_write(&self.disks, slot, superblock_id, data, &self.geom).await;
        self.pending.push_back(handle);
        Ok(())
    }

    /// Awaits every in-flight write (in submission order), propagating the
    /// first error.
    async fn drain(&mut self) -> Result<()> {
        while let Some(handle) = self.pending.pop_front() {
            match handle.await {
                Ok(Ok(())) => {}
                Ok(Err(e)) => return Err(e),
                Err(join_err) => {
                    return Err(anyhow::anyhow!("Superblock write worker failed: {}", join_err))
                }
            }
        }
        Ok(())
    }
}

/// Validates one declared entry against the pool and other active sessions:
/// the file path must not exist (as file or directory), no intermediate
/// prefix may be a file, and nothing may already be reserved by another
/// session. Newly needed directory prefixes are added to `reserved_paths`.
fn validate_upload_entry(
    tx: &Transaction,
    uploads: &UploadCoordinator,
    dst_root: &[String],
    entry: &pb::UploadEntry,
    reserved_paths: &mut HashSet<Vec<String>>,
) -> Result<(), Status> {
    let full_path: Vec<String> = dst_root.iter().cloned().chain(entry.path_components.iter().cloned()).collect();
    let full_path_strs: Vec<&str> = full_path.iter().map(|s| s.as_str()).collect();

    // The file itself must not exist in the pool — neither as a file nor as a
    // directory (a directory at that path cannot hold a file).
    if libsraid::db::file_exists_with_tx(tx, &full_path_strs)
        .map_err(|e| Status::internal(format!("Failed to check path: {}", e)))?
        || libsraid::db::is_dir_with_tx(tx, &full_path_strs)
            .map_err(|e| Status::internal(format!("Failed to check path: {}", e)))?
    {
        return Err(Status::already_exists(format!(
            "Path '{}' already exists in the pool",
            path_from_components(&full_path_strs).display()
        )));
    }

    // Every intermediate directory prefix must not be a file, and must not be
    // claimed by another active session.
    for i in 1..full_path.len() {
        let prefix = full_path[..i].to_vec();
        let prefix_strs: Vec<&str> = prefix.iter().map(|s| s.as_str()).collect();
        if libsraid::db::file_exists_with_tx(tx, &prefix_strs)
            .map_err(|e| Status::internal(format!("Failed to check path: {}", e)))?
        {
            return Err(Status::already_exists(format!(
                "Path '{}' already exists in the pool",
                path_from_components(&prefix_strs).display()
            )));
        }
        // Reserve the prefix only if it does not already exist as a directory
        // in the pool (existing dirs are shared, not reserved).
        let is_existing_dir = libsraid::db::is_dir_with_tx(tx, &prefix_strs)
            .map_err(|e| Status::internal(format!("Failed to check path: {}", e)))?;
        if !is_existing_dir {
            reserved_paths.insert(prefix);
        }
    }

    // The full file path is always reserved (it must not exist).
    reserved_paths.insert(full_path.clone());

    // Check against other active sessions' reservations.
    if uploads.reserved_paths.contains(&full_path) {
        return Err(Status::already_exists(format!(
            "Path '{}' is already reserved by another active upload",
            path_from_components(&full_path_strs).display()
        )));
    }

    Ok(())
}

/// Result of committing an upload session.
struct CommitStats {
    files: u64,
    stored_bytes: u64,
}

pub mod pb {
    tonic::include_proto!("shoddyraid");
}

use pb::pool_service_server::{PoolService, PoolServiceServer};
use pb::auth_service_server::{AuthService, AuthServiceServer};

/// The daemon holds an existing pool handle and an auth DB connection.
/// It works on an *existing* pool only (open, not create).
///
/// `LibSRaid` methods that mutate the pool (add_file, read_file, scrub, etc.)
/// take `&mut self`, but the tonic generated service trait methods are `&self`.
/// So `LibSRaid` is wrapped in a `tokio::sync::Mutex` to provide interior
/// mutability across async handler calls.
///
/// `rusqlite::Connection` is not `Sync`, so the auth DB connection is also
/// wrapped in a `tokio::sync::Mutex` to satisfy the `Send + Sync + 'static`
/// bound required by the tonic generated service traits.
///
/// The inner Mutexes are wrapped in `Arc` so that `DaemonState` itself is
/// `Clone` (each clone shares the same underlying pool and auth DB), which is
/// required because the tonic generated `*ServiceServer::new` takes ownership
/// of a service instance and both services must share the same state.
#[derive(Clone)]
pub struct DaemonState {
    raid: Arc<tokio::sync::Mutex<LibSRaid>>,
    auth_conn: Arc<tokio::sync::Mutex<rusqlite::Connection>>,
    /// Active sessions: token -> the user's effective permission set (the union
    /// of his own permissions and all his groups' permissions), computed once
    /// at login time. Presence of a token marks an active session; every RPC
    /// except Authenticate, Logout, and ChangeOwnPassword requires the
    /// session's set to contain "*" or the qualified name of that RPC.
    perms: Arc<tokio::sync::RwLock<std::collections::HashMap<String, std::collections::HashSet<String>>>>,
    /// Active sessions: token -> username owning the session. Used by the
    /// ungated ChangeOwnPassword RPC to enforce self-only access (the caller
    /// may only change their own password).
    owners: Arc<tokio::sync::RwLock<std::collections::HashMap<String, String>>>,
    /// Centralized in-memory reservations for all active upload sessions.
    /// All pre-allocation (superblocks + directory structure) lives here; the
    /// database is untouched until a session commits.
    uploads: Arc<tokio::sync::RwLock<UploadCoordinator>>,
}

impl DaemonState {
    /// Opens the existing pool and the auth DB, initializes auth schema.
    pub fn new(pool_db_path: &std::path::Path, auth_db_path: &std::path::Path) -> Result<Self> {
        let raid = LibSRaid::open(pool_db_path)
            .with_context(|| format!("Failed to open pool at {:?}", pool_db_path))?;

        // Skip schema initialization if the auth DB already exists.
        let auth_db_exists = auth_db_path.exists();

        let auth_conn = rusqlite::Connection::open(auth_db_path)
            .with_context(|| format!("Failed to open auth DB at {:?}", auth_db_path))?;

        if !auth_db_exists {
            // Initialize auth schema
            let schema = include_str!("../doc/auth_schema.txt");
            auth_conn.execute_batch(schema)
                .context("Failed to initialize auth DB schema")?;
        }

        Ok(Self {
            raid: Arc::new(tokio::sync::Mutex::new(raid)),
            auth_conn: Arc::new(tokio::sync::Mutex::new(auth_conn)),
            perms: Arc::new(tokio::sync::RwLock::new(std::collections::HashMap::new())),
            owners: Arc::new(tokio::sync::RwLock::new(std::collections::HashMap::new())),
            uploads: Arc::new(tokio::sync::RwLock::new(UploadCoordinator::new())),
        })
    }

    /// Validates the session token carried in the request metadata AND checks
    /// that the session's effective permission set (computed at login) grants
    /// the named RPC. Returns an `unauthenticated` status if the token is
    /// missing or unknown, and a `permission_denied` status if the session does
    /// not grant the RPC. Call at the top of every handler except authenticate
    /// and logout:
    /// `self.require_permission(request.metadata(), "PoolService/Info").await?;`
    async fn require_permission(&self, metadata: &tonic::metadata::MetadataMap, rpc_name: &str) -> Result<(), Status> {
        self.require_any_permission(metadata, &[rpc_name]).await
    }

    /// Like `require_permission`, but for RPCs that more than one permission
    /// grants: having any of those named is enough.
    async fn require_any_permission(&self, metadata: &tonic::metadata::MetadataMap, names: &[&str]) -> Result<(), Status> {
        let value = metadata
            .get("shoddyraid-session")
            .and_then(|v| v.to_str().ok())
            .map(|s| s.to_string())
            .ok_or_else(|| Status::unauthenticated("Missing shoddyraid-session metadata"))?;

        let perms = self.perms.read().await;
        let set = perms.get(&value).ok_or_else(|| {
            Status::unauthenticated("Unknown or expired session token")
        })?;

        if set.contains(auth::WILDCARD) || names.iter().any(|name| set.contains(*name)) {
            Ok(())
        } else {
            Err(Status::permission_denied(format!("Missing permission {}", names.join(" or "))))
        }
    }

    /// Releases a session's reservations (superblocks + paths). Called on
    /// every failure path of WriteUploadFile so no reservation leaks.
    async fn release_session(&self, session_id: &str) {
        let mut uploads = self.uploads.write().await;
        uploads.release(session_id);
    }
}

/// Rejects a write request while the pool is being burnt in. The library
/// enforces this too; checking up front gives clients a status they can tell
/// apart from actual failures, before any work is done.
fn require_writable(raid: &LibSRaid) -> Result<(), Status> {
    raid.ensure_writable()
        .map_err(|e| Status::failed_precondition(e.to_string()))
}

fn job_state_to_pb(state: JobState) -> pb::JobState {
    match state {
        JobState::NotStarted => pb::JobState::NotStarted,
        JobState::Running => pb::JobState::Running,
        JobState::Interrupted => pb::JobState::Interrupted,
        JobState::Cancelling => pb::JobState::Cancelling,
        JobState::Cancelled => pb::JobState::Cancelled,
        JobState::Completed => pb::JobState::Completed,
        JobState::Failed => pb::JobState::Failed,
    }
}

/// Joins path components into a single PathBuf (e.g. ["a", "b", "c"] -> "a/b/c").
fn path_from_components(components: &[&str]) -> std::path::PathBuf {
    components.join("/").into()
}

/// Generates a random 16-byte hex session token for issue on successful login.
fn generate_token() -> String {
    use rand::RngCore;
    let mut bytes = [0u8; 16];
    rand::thread_rng().fill_bytes(&mut bytes);
    hex::encode(bytes)
}

/// Implements the PoolService gRPC trait.
/// Each RPC handler calls the corresponding LibSRaid method.
/// SelectiveScrub returns "not implemented" error.
#[tonic::async_trait]
impl PoolService for DaemonState {
    async fn info(
        &self,
        request: Request<pb::InfoRequest>,
    ) -> Result<Response<pb::InfoResult>, Status> {
        self.require_permission(request.metadata(), "PoolService/Info").await?;
        let mut raid = self.raid.lock().await;
        let info = raid
            .info()
            .map_err(|e| Status::internal(format!("Failed to retrieve pool info: {}", e)))?;

        let disks_info: Vec<pb::DiskInfo> = info
            .disks
            .iter()
            .map(|d| pb::DiskInfo {
                path: d.path.to_string_lossy().to_string(),
                size: d.size,
                block_size: d.block_size,
                serial: d.serial.clone(),
            })
            .collect();

        // Filesystem usage statistics from the pool DB.
        let tx = raid.conn().transaction()
            .map_err(|e| Status::internal(format!("Failed to start DB transaction: {}", e)))?;

        let total_files = libsraid::db::count_files_with_tx(&tx)
            .map_err(|e| Status::internal(format!("Failed to count files: {}", e)))?;

        let stored_file_bytes = libsraid::db::sum_stored_bytes_with_tx(&tx)
            .map_err(|e| Status::internal(format!("Failed to sum file sizes: {}", e)))?;

        let allocated_superblocks = libsraid::db::count_allocated_superblocks_with_tx(&tx)
            .map_err(|e| Status::internal(format!("Failed to count allocated superblocks: {}", e)))?;

        let retired_superblocks = libsraid::db::count_retired_superblocks_with_tx(&tx)
            .map_err(|e| Status::internal(format!("Failed to count retired superblocks: {}", e)))?;

        drop(tx);

        let used_bytes = (allocated_superblocks as u64).saturating_mul(info.logical_superblock_size);
        let free_bytes = info.usable_pool_bytes.saturating_sub(used_bytes);

        Ok(Response::new(pb::InfoResult {
            total_disks: info.total_disks,
            smallest_disk_raw_bytes: info.smallest_disk_raw_bytes,
            raw_pool_bytes: info.raw_pool_bytes,
            usable_pool_bytes: info.usable_pool_bytes,
            efficiency: info.efficiency,
            total_superblocks: info.total_superblocks,
            raw_block_size: info.raw_block_size,
            raw_superblock_size: info.raw_superblock_size,
            logical_superblock_size: info.logical_superblock_size,
            disks: disks_info,
            total_files: total_files as u64,
            stored_file_bytes: stored_file_bytes as u64,
            allocated_superblocks: allocated_superblocks as u64,
            used_bytes,
            free_bytes,
            unusable_superblocks: retired_superblocks as u64,
        }))
    }

    async fn list_directory(
        &self,
        request: Request<pb::ListDirectoryRequest>,
    ) -> Result<Response<pb::ListDirectoryResponse>, Status> {
        self.require_permission(request.metadata(), "PoolService/ListDirectory").await?;
        let req = request.into_inner();
        let path_components: Vec<&str> = req.path_components.iter().map(|s| s.as_str()).collect();

        // Look up the directory's parent ID in the fs table, then enumerate entries.
        let mut raid = self.raid.lock().await;
        let tx = raid
            .conn()
            .transaction()
            .map_err(|e| Status::internal(format!("Failed to start DB transaction: {}", e)))?;

        // Traverse the directory tree to find the parent directory ID.
        let root_id: i64 = tx.query_row(
            "SELECT root FROM fs_root",
            [],
            |row| row.get(0),
        )
        .map_err(|e| Status::internal(format!("Failed to look up fs root: {}", e)))?;

        let mut current_id = root_id;
        for component in path_components.iter() {
            let parent_id: i64 = match tx.query_row(
                "SELECT id, is_dir FROM fs WHERE parent = ?1 AND name = ?2",
                (current_id, *component),
                |row| Ok((row.get(0)?, row.get(1)?)),
            ) {
                Ok((id, 1)) => id, // is_dir == 1 means directory
                Ok((_, 0)) => {
                    return Err(Status::not_found("Path component refers to a file, not a directory"));
                }
                Ok((_, _)) => {
                    // is_dir is some other value; treat as directory (defensive).
                    return Err(Status::not_found("Path component is_dir value unexpected"));
                }
                Err(_) => {
                    return Err(Status::not_found("Directory not found in pool"));
                }
            };
            current_id = parent_id;
        }

        // Enumerate entries of this directory.
        let entries: Vec<pb::ListDirectoryEntry> = {
            let mut out = Vec::new();
            let mut stmt = tx.prepare(
                "SELECT name, is_dir, file_id, all_or_nothing, COALESCE(is_virtual, 0) FROM fs WHERE parent = ?1",
            )
            .map_err(|e| Status::internal(format!("Failed to prepare list query: {}", e)))?;

            let iter = stmt.query_map((current_id,), |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, Option<i64>>(2)?,
                    row.get::<_, i64>(3)?,
                    row.get::<_, i64>(4)?,
                ))
            })
            .map_err(|e| Status::internal(format!("Failed to query directory entries: {}", e)))?;

            for entry in iter {
                let (name, is_dir, file_id, all_or_nothing, is_virtual) = entry
                    .map_err(|e| Status::internal(format!("Failed to read entry: {}", e)))?;

                // File metadata (size, hash, superblocks) only exists for files.
                // A virtual file's size/hash live in the virtual_files table and
                // it shares its container's superblocks with other virtuals — an
                // implementation detail not exposed here (empty list).
                let mut file_size = 0u64;
                let mut stored_hash = String::new();
                let mut superblock_ids: Vec<u64> = Vec::new();
                if let Some(fid) = file_id {
                    if is_virtual != 0 {
                        let (size, hash): (i64, String) = tx.query_row(
                            "SELECT size, hash FROM virtual_files WHERE id = ?1",
                            (fid,),
                            |row| Ok((row.get(0)?, row.get(1)?)),
                        )
                        .map_err(|e| Status::internal(format!("Failed to look up file metadata: {}", e)))?;
                        file_size = size as u64;
                        stored_hash = hash;
                    } else {
                        let (size, hash): (i64, String) = tx.query_row(
                            "SELECT pf.size, pf.hash FROM physical_files pf WHERE pf.id = ?1",
                            (fid,),
                            |row| Ok((row.get(0)?, row.get(1)?)),
                        )
                        .map_err(|e| Status::internal(format!("Failed to look up file metadata: {}", e)))?;
                        file_size = size as u64;
                        stored_hash = hash;

                        let mut sb_stmt = tx.prepare(
                            "SELECT s.id FROM superblocks s WHERE s.physical_file_id = ?1 ORDER BY s.file_order",
                        )
                        .map_err(|e| Status::internal(format!("Failed to prepare superblock query: {}", e)))?;
                        superblock_ids = sb_stmt
                            .query_map((fid,), |row| row.get::<_, i64>(0))
                            .map_err(|e| Status::internal(format!("Failed to query file superblocks: {}", e)))?
                            .collect::<Result<Vec<_>, rusqlite::Error>>()
                            .map_err(|e| Status::internal(format!("Failed to collect file superblocks: {}", e)))?
                            .into_iter()
                            .map(|id| id as u64)
                            .collect();
                    }
                }

                out.push(pb::ListDirectoryEntry {
                    name,
                    is_dir: is_dir != 0,
                    file_size,
                    stored_hash,
                    all_or_nothing: all_or_nothing != 0,
                    superblock_count: superblock_ids.len() as u64,
                    superblock_ids,
                });
            }
            out
        };

        drop(tx);

        Ok(Response::new(pb::ListDirectoryResponse { entries }))
    }

    type ReadFileStream = ReceiverStream<Result<pb::ReadFileChunk, Status>>;

    async fn read_file(
        &self,
        request: Request<pb::ReadFileRequest>,
    ) -> Result<Response<Self::ReadFileStream>, Status> {
        self.require_permission(request.metadata(), "PoolService/ReadFile").await?;
        let req = request.into_inner();
        let path_components: Vec<&str> = req.path_components.iter().map(|s| s.as_str()).collect();
        let dst_path = path_from_components(&path_components);

        // Stream the file out superblock by superblock: the pool read runs on a
        // blocking worker and hands each reconstructed chunk straight into the
        // channel, so the whole file never sits in RAM at once. Backpressure is
        // natural — `blocking_send` waits for channel capacity as the client
        // drains the stream.
        let (tx, rx) = mpsc::channel(32);
        let status_tx = tx.clone();
        let raid = Arc::clone(&self.raid);
        tokio::spawn(async move {
            let outcome = tokio::task::spawn_blocking(move || {
                let mut raid = raid.blocking_lock();
                // Shared emit closure: hand each reconstructed chunk to the client.
                let emit = |chunk: &[u8]| -> anyhow::Result<()> {
                    status_tx.blocking_send(Ok(pb::ReadFileChunk {
                        data: chunk.to_vec(),
                        r#final: false,
                        unrecoverable_superblocks: vec![],
                        whole_file_hash_match: false,
                        aborted_and_deleted: false,
                    }))
                    .map_err(|e| anyhow::anyhow!("client disconnected: {}", e))?;
                    Ok(())
                };

                // Whole-file read (legacy behavior) when no range is requested;
                // otherwise only the superblocks overlapping [offset, offset+length)
                // are touched — an offset-based reader (FUSE mount) does not pay
                // for every byte before its position.
                if req.offset == 0 && req.length == 0 {
                    raid.read_file_stream(&dst_path, emit)
                } else {
                    raid.read_range_stream(&dst_path, req.offset, req.length, emit)
                }
            })
            .await;

            match outcome {
                Ok(Ok(result)) => {
                    // Final chunk carries the status fields.
                    let final_msg = pb::ReadFileChunk {
                        data: vec![],
                        r#final: true,
                        unrecoverable_superblocks: result.unrecoverable_superblocks,
                        whole_file_hash_match: result.whole_file_hash_match,
                        aborted_and_deleted: result.aborted_and_deleted,
                    };
                    let _ = tx.send(Ok(final_msg)).await;
                }
                Ok(Err(e)) => {
                    // The read failed (or the client went away mid-stream).
                    let _ = tx
                        .send(Err(Status::internal(format!("Failed to read file from pool: {}", e))))
                        .await;
                }
                Err(e) => {
                    let _ = tx
                        .send(Err(Status::internal(format!("Read task failed: {}", e))))
                        .await;
                }
            }
        });

        Ok(Response::new(ReceiverStream::new(rx)))
    }

    async fn add_file(
        &self,
        request: Request<pb::AddFileRequest>,
    ) -> Result<Response<pb::AddFileResponse>, Status> {
        self.require_permission(request.metadata(), "PoolService/AddFile").await?;
        let req = request.into_inner();
        let source_path = std::path::PathBuf::from(&req.source_path);
        let path_components: Vec<&str> = req.path_components.iter().map(|s| s.as_str()).collect();
        let dst_path = path_from_components(&path_components);

        let mut raid = self.raid.lock().await;
        require_writable(&raid)?;
        let replaced = raid
            .add_file(&source_path, &dst_path, req.force, req.all_or_nothing)
            .map_err(|e| Status::internal(format!("Failed to add file to pool: {}", e)))?;

        Ok(Response::new(pb::AddFileResponse { replaced }))
    }

    async fn create_directory(
        &self,
        request: Request<pb::CreateDirectoryRequest>,
    ) -> Result<Response<pb::CreateDirectoryResponse>, Status> {
        self.require_permission(request.metadata(), "PoolService/CreateDirectory").await?;
        let req = request.into_inner();
        if req.path_components.is_empty() {
            return Err(Status::invalid_argument(
                "path_components must not be empty",
            ));
        }
        let path_components: Vec<&str> = req.path_components.iter().map(|s| s.as_str()).collect();
        let dst_path = path_from_components(&path_components);

        let mut raid = self.raid.lock().await;
        require_writable(&raid)?;
        match raid.create_directory(&dst_path) {
            Ok(created) => Ok(Response::new(pb::CreateDirectoryResponse { created })),
            Err(e) => {
                // Distinguish the client error "a file with the same name
                // already exists" (reported as AlreadyExists, matching the
                // BeginUpload conflict convention) from genuine failures. The
                // conflicting component may be any prefix of the requested
                // path; if one is a file, that is exactly why creation failed.
                let mut is_file_conflict = false;
                {
                    let tx = raid.conn().transaction()
                        .map_err(|e| Status::internal(format!("Failed to start DB transaction: {}", e)))?;
                    for i in 1..=path_components.len() {
                        if libsraid::db::file_exists_with_tx(&tx, &path_components[..i]).unwrap_or(false) {
                            is_file_conflict = true;
                            break;
                        }
                    }
                }
                if is_file_conflict {
                    Err(Status::already_exists(format!(
                        "Path '{}' already exists in the pool as a file",
                        dst_path.display()
                    )))
                } else {
                    Err(Status::internal(format!("Failed to create directory in pool: {}", e)))
                }
            }
        }
    }

    async fn delete_file(
        &self,
        request: Request<pb::DeleteFileRequest>,
    ) -> Result<Response<pb::DeleteFileResponse>, Status> {
        self.require_permission(request.metadata(), "PoolService/DeleteFile").await?;
        let req = request.into_inner();
        let path_components: Vec<&str> = req.path_components.iter().map(|s| s.as_str()).collect();

        // Look up the file ID in the DB, then delete it.
        let mut raid = self.raid.lock().await;
        require_writable(&raid)?;
        let tx = raid
            .conn()
            .transaction()
            .map_err(|e| Status::internal(format!("Failed to start DB transaction: {}", e)))?;

        let file_id = libsraid::db::get_file_id_with_tx(&tx, &path_components)
            .map_err(|e| Status::internal(format!("Failed to find file at path: {}", e)))?;

        match file_id {
            Some(id) => {
                libsraid::db::delete_file_with_tx(&tx, id)
                    .map_err(|e| Status::internal(format!("Failed to delete file: {}", e)))?;
                tx.commit()
                    .map_err(|e| Status::internal(format!("Failed to commit DB transaction: {}", e)))?;
            }
            None => {
                // File doesn't exist, nothing to delete.
                drop(tx);
            }
        }

        Ok(Response::new(pb::DeleteFileResponse {}))
    }

    async fn delete_directory(
        &self,
        request: Request<pb::DeleteDirectoryRequest>,
    ) -> Result<Response<pb::DeleteDirectoryResponse>, Status> {
        self.require_permission(request.metadata(), "PoolService/DeleteDirectory").await?;
        let req = request.into_inner();
        if req.path_components.is_empty() {
            return Err(Status::invalid_argument(
                "path_components must not be empty",
            ));
        }

        let path_components: Vec<&str> = req.path_components.iter().map(|s| s.as_str()).collect();

        // The whole recursive delete runs in a single transaction inside the
        // LibSRaid method, so it is atomic: either every entry under the
        // directory is removed or none of them are.
        let mut raid = self.raid.lock().await;
        require_writable(&raid)?;
        match raid.delete_directory(&path_from_components(&path_components)) {
            Ok(()) => Ok(Response::new(pb::DeleteDirectoryResponse {})),
            Err(e) => Err(Status::internal(format!("Failed to delete directory in pool: {}", e))),
        }
    }

    async fn scrub(
        &self,
        request: Request<pb::ScrubRequest>,
    ) -> Result<Response<pb::ScrubResponse>, Status> {
        self.require_permission(request.metadata(), "PoolService/Scrub").await?;
        let req = request.into_inner();
        let mut raid = self.raid.lock().await;
        if !req.dry_run {
            require_writable(&raid)?;
        }
        raid.scrub(req.dry_run)
            .map_err(|e| Status::failed_precondition(format!("Failed to start scrub: {}", e)))?;
        Ok(Response::new(pb::ScrubResponse {}))
    }

    async fn scrub_status(
        &self,
        request: Request<pb::ScrubStatusRequest>,
    ) -> Result<Response<pb::ScrubStatusResponse>, Status> {
        self.require_any_permission(request.metadata(), &["PoolService/Scrub", "PoolService/ScrubStatus"]).await?;
        let status = self.raid.lock().await
            .scrub_status()
            .map_err(|e| Status::internal(format!("Failed to get scrub status: {}", e)))?;
        Ok(Response::new(pb::ScrubStatusResponse {
            state: job_state_to_pb(status.state).into(),
            dry_run: status.dry_run,
            total_superblocks: status.total_superblocks,
            completed_superblocks: status.completed_superblocks,
            repairable_or_repaired_files: status.repairable_or_repaired_files,
            repairable_or_repaired_blocks: status.repairable_or_repaired_blocks,
            damaged_files: status.damaged_files.iter().map(|p| p.to_string_lossy().to_string()).collect(),
            write_errors: status.write_errors,
            raw_bytes_read: status.raw_bytes_read,
            elapsed_seconds: status.elapsed_seconds,
            error: status.error.unwrap_or_default(),
        }))
    }

    async fn cancel_scrub(
        &self,
        request: Request<pb::CancelScrubRequest>,
    ) -> Result<Response<pb::CancelJobResponse>, Status> {
        self.require_permission(request.metadata(), "PoolService/Scrub").await?;
        let cancelled = self.raid.lock().await
            .cancel_scrub()
            .map_err(|e| Status::internal(format!("Failed to cancel scrub: {}", e)))?;
        Ok(Response::new(pb::CancelJobResponse { cancelled }))
    }

    async fn burn_in(
        &self,
        request: Request<pb::BurnInRequest>,
    ) -> Result<Response<pb::BurnInResponse>, Status> {
        self.require_permission(request.metadata(), "PoolService/BurnIn").await?;
        let mut raid = self.raid.lock().await;
        raid.burn_in()
            .map_err(|e| Status::failed_precondition(format!("Failed to start burn-in: {}", e)))?;
        Ok(Response::new(pb::BurnInResponse {}))
    }

    async fn burn_in_status(
        &self,
        request: Request<pb::BurnInStatusRequest>,
    ) -> Result<Response<pb::BurnInStatusResponse>, Status> {
        self.require_any_permission(request.metadata(), &["PoolService/BurnIn", "PoolService/BurnInStatus"]).await?;
        let status = self.raid.lock().await
            .burn_in_status()
            .map_err(|e| Status::internal(format!("Failed to get burn-in status: {}", e)))?;
        Ok(Response::new(pb::BurnInStatusResponse {
            state: job_state_to_pb(status.state).into(),
            total_superblocks: status.total_superblocks,
            completed_superblocks: status.completed_superblocks,
            write_errors: status.write_errors,
            error: status.error.unwrap_or_default(),
        }))
    }

    async fn cancel_burn_in(
        &self,
        request: Request<pb::CancelBurnInRequest>,
    ) -> Result<Response<pb::CancelJobResponse>, Status> {
        self.require_permission(request.metadata(), "PoolService/BurnIn").await?;
        let cancelled = self.raid.lock().await
            .cancel_burn_in()
            .map_err(|e| Status::internal(format!("Failed to cancel burn-in: {}", e)))?;
        Ok(Response::new(pb::CancelJobResponse { cancelled }))
    }

    async fn burn_in_check(
        &self,
        request: Request<pb::BurnInCheckRequest>,
    ) -> Result<Response<pb::BurnInCheckResponse>, Status> {
        self.require_permission(request.metadata(), "PoolService/BurnInCheck").await?;
        let mut raid = self.raid.lock().await;
        raid.burn_in_check()
            .map_err(|e| Status::failed_precondition(format!("Failed to start burn-in check: {}", e)))?;
        Ok(Response::new(pb::BurnInCheckResponse {}))
    }

    async fn burn_in_check_status(
        &self,
        request: Request<pb::BurnInCheckStatusRequest>,
    ) -> Result<Response<pb::BurnInCheckStatusResponse>, Status> {
        self.require_any_permission(request.metadata(), &["PoolService/BurnInCheck", "PoolService/BurnInCheckStatus"]).await?;
        let status = self.raid.lock().await
            .burn_in_check_status()
            .map_err(|e| Status::internal(format!("Failed to get burn-in check status: {}", e)))?;
        Ok(Response::new(pb::BurnInCheckStatusResponse {
            state: job_state_to_pb(status.state).into(),
            total_superblocks: status.total_superblocks,
            scanned_superblocks: status.scanned_superblocks,
            unverified_superblocks: status.unverified_superblocks,
            degraded_superblocks: status.degraded_superblocks,
            unreadable_superblocks: status.unreadable_superblocks,
            raw_bytes_read: status.raw_bytes_read,
            elapsed_seconds: status.elapsed_seconds,
            error: status.error.unwrap_or_default(),
        }))
    }

    async fn cancel_burn_in_check(
        &self,
        request: Request<pb::CancelBurnInCheckRequest>,
    ) -> Result<Response<pb::CancelJobResponse>, Status> {
        self.require_permission(request.metadata(), "PoolService/BurnInCheck").await?;
        let cancelled = self.raid.lock().await
            .cancel_burn_in_check()
            .map_err(|e| Status::internal(format!("Failed to cancel burn-in check: {}", e)))?;
        Ok(Response::new(pb::CancelJobResponse { cancelled }))
    }

    async fn selective_scrub(
        &self,
        request: Request<pb::SelectiveScrubRequest>,
    ) -> Result<Response<pb::ScrubResult>, Status> {
        self.require_permission(request.metadata(), "PoolService/SelectiveScrub").await?;
        Err(Status::unimplemented("not implemented"))
    }

    async fn file_metadata(
        &self,
        request: Request<pb::FileMetadataRequest>,
    ) -> Result<Response<pb::FileMetadataResponse>, Status> {
        self.require_permission(request.metadata(), "PoolService/FileMetadata").await?;
        let req = request.into_inner();
        let path_components: Vec<&str> = req.path_components.iter().map(|s| s.as_str()).collect();
        let dst_path = path_from_components(&path_components);

        let mut raid = self.raid.lock().await;
        let stored_hash = raid
            .stored_file_hash(&dst_path)
            .map_err(|e| Status::internal(format!("Failed to look up stored hash: {}", e)))?;

        let superblock_ids = raid
            .file_superblocks(&dst_path)
            .map_err(|e| Status::internal(format!("Failed to look up superblock IDs: {}", e)))?;

        // File size from DB record (physical or virtual).
        let file_size = {
            let tx = raid
                .conn()
                .transaction()
                .map_err(|e| Status::internal(format!("Failed to start DB transaction: {}", e)))?;
            let fs_id = libsraid::db::get_file_id_with_tx(&tx, &path_components)
                .map_err(|e| Status::internal(format!("Failed to find file: {}", e)))?
                .ok_or_else(|| Status::not_found("File not found in pool"))?;
            let size = libsraid::db::get_file_size_with_tx(&tx, fs_id)
                .map_err(|e| Status::internal(format!("Failed to query file size: {}", e)))?;
            drop(tx);
            size
        };

        Ok(Response::new(pb::FileMetadataResponse {
            stored_hash,
            superblock_ids,
            file_size,
        }))
    }

    async fn read_file_status(
        &self,
        request: Request<pb::ReadFileStatusRequest>,
    ) -> Result<Response<pb::ReadFileStatusResponse>, Status> {
        self.require_permission(request.metadata(), "PoolService/ReadFileStatus").await?;
        let req = request.into_inner();
        let path_components: Vec<&str> = req.path_components.iter().map(|s| s.as_str()).collect();
        let dst_path = path_from_components(&path_components);

        // Lightweight metadata-only read query: status fields, no data delivery.
        let mut raid = self.raid.lock().await;
        let file_size: u64 = {
            let tx = raid
                .conn()
                .transaction()
                .map_err(|e| Status::internal(format!("Failed to start DB transaction: {}", e)))?;
            let fs_id = libsraid::db::get_file_id_with_tx(&tx, &path_components)
                .map_err(|e| Status::internal(format!("Failed to find file: {}", e)))?
                .ok_or_else(|| Status::not_found("File not found in pool"))?;
            let size = libsraid::db::get_file_size_with_tx(&tx, fs_id)
                .map_err(|e| Status::internal(format!("Failed to query file size: {}", e)))?;
            drop(tx);
            size
        };

        // Perform the read to get status fields (whole_file_hash_match,
        // unrecoverable_superblocks, aborted_and_deleted). The data is NOT
        // delivered — this is a metadata-only query — so chunks are discarded
        // as they are produced instead of being accumulated in memory.
        let result = raid
            .read_file_stream(&dst_path, |_chunk| Ok(()))
            .map_err(|e| Status::internal(format!("Failed to read file for status: {}", e)))?;

        Ok(Response::new(pb::ReadFileStatusResponse {
            whole_file_hash_match: result.whole_file_hash_match,
            unrecoverable_superblocks: result.unrecoverable_superblocks,
            aborted_and_deleted: result.aborted_and_deleted,
            file_size,
        }))
    }

    async fn begin_upload(
        &self,
        request: Request<tonic::Streaming<pb::BeginUploadRequest>>,
    ) -> Result<Response<pb::BeginUploadResponse>, Status> {
        self.require_permission(request.metadata(), "PoolService/Upload").await?;
        let mut stream = request.into_inner();

        // First message: dst_root + all_or_nothing (the session header).
        let first = stream.message().await.map_err(|e| Status::cancelled(format!("BeginUpload stream error: {}", e)))?;
        let Some(first) = first else {
            return Err(Status::invalid_argument("BeginUpload stream was empty"));
        };

        // Drain the rest of the declaration, validating every entry as it
        // arrives. Entries are streamed in bounded batches by the client, so
        // no single gRPC message grows with the number of files — a directory
        // with thousands of entries never hits the 4 MiB default message
        // limit (a unary request carrying all entries would).
        let mut req_entries: Vec<pb::UploadEntry> = first.entries.clone();
        while let Some(msg) = stream.message().await.map_err(|e| Status::cancelled(format!("BeginUpload stream error: {}", e)))? {
            req_entries.extend(msg.entries);
        }

        let session_id = generate_token();

        // Critical section: hold the raid lock (for DB reads) and the
        // coordinator write lock (for reservation bookkeeping) together so that
        // path/superblock checks and registration are atomic with respect to
        // other BeginUpload calls and legacy add operations.
        let mut raid = self.raid.lock().await;
        require_writable(&raid)?;
        let mut uploads = self.uploads.write().await;

        // Read the pool geometry (logical superblock size) for sizing.
        let logical_superblock_size = {
            let tx = raid.conn().transaction().map_err(|e| Status::internal(e.to_string()))?;
            let geom = libsraid::db::get_geometry_with_tx(&tx)
                .map_err(|e| Status::internal(format!("Failed to read pool geometry: {}", e)))?;
            let sz = geom.superblock_size();
            if sz == 0 {
                return Err(Status::internal("Invalid pool geometry: logical superblock size is zero"));
            }
            sz
        };

        let tx = raid.conn().transaction().map_err(|e| Status::internal(e.to_string()))?;
        let mut reserved_paths: HashSet<Vec<String>> = HashSet::new();
        let mut entries: Vec<UploadEntryMeta> = Vec::with_capacity(req_entries.len());

        // Partition the declared entries: a file is stored VIRTUAL when it is
        // non-empty and smaller than one logical superblock — such files share
        // a single container physical file (packed tightly) instead of each
        // owning whole superblocks. Zero-byte files and larger files stay
        // physical.
        let mut virtual_indices: Vec<usize> = Vec::new();
        for (i, entry) in req_entries.iter().enumerate() {
            validate_upload_entry(&tx, &uploads, &first.dst_root, entry, &mut reserved_paths)?;

            let full_path: Vec<String> = first.dst_root.iter().cloned().chain(entry.path_components.iter().cloned()).collect();
            let is_virtual = (0 < entry.file_size) && (entry.file_size < logical_superblock_size);
            if is_virtual {
                virtual_indices.push(i);
            }
            entries.push(UploadEntryMeta {
                path_components: full_path,
                file_size: entry.file_size,
                superblock_ids: Vec::new(),
                is_virtual,
                virtual_offset: 0,
            });
        }

        // Virtual files are packed smallest-first so the shared container
        // stream stays dense. This order is returned to the client as
        // write_order and enforced at WriteUploadFile time (a virtual entry
        // may only be written once all earlier virtual entries have been).
        // Offsets within the container follow tight concatenation: no gaps,
        // offset_i = sum of the sizes before it.
        virtual_indices.sort_by_key(|&i| req_entries[i].file_size);
        let mut cursor: u64 = 0;
        for &i in &virtual_indices {
            entries[i].virtual_offset = cursor;
            cursor += req_entries[i].file_size;
        }
        let virtual_total = cursor;

        // Reserve superblocks: one per logical superblock of each physical
        // file, plus ceil(virtual_total / logical_sb) for the shared container.
        let total_superblocks: u64 = entries.iter()
            .filter(|e| !e.is_virtual)
            .map(|e| e.file_size.div_ceil(logical_superblock_size))
            .sum::<u64>()
            + if virtual_total > 0 { virtual_total.div_ceil(logical_superblock_size) } else { 0 };

        // Pick free IDs from the DB, excluding those already reserved by other
        // active sessions. The exclusion is applied DURING selection (not as a
        // post-filter over a LIMITed window), so a reserved superblock only
        // removes itself from contention — it cannot poison the whole selection
        // by occupying the lowest IDs.
        let free_ids = libsraid::db::get_free_superblocks_except_with_tx(&tx, total_superblocks as i64, &uploads.reserved_sb_ids)
            .map_err(|e| Status::resource_exhausted(format!("Not enough free superblocks: {}", e)))?;

        // Assign the reserved superblocks: physical entries in declaration
        // order, then the container's share. Virtual entries keep empty
        // superblock_ids — they address their slice via virtual_offset within
        // the shared container stream.
        let mut sb_iter = free_ids.iter();
        for entry in &mut entries {
            if entry.is_virtual {
                continue;
            }
            let needed = entry.file_size.div_ceil(logical_superblock_size);
            for _ in 0..needed {
                entry.superblock_ids.push(*sb_iter.next().unwrap());
            }
        }
        let mut container_superblock_ids: Vec<u64> = Vec::new();
        if virtual_total > 0 {
            for _ in 0..virtual_total.div_ceil(logical_superblock_size) {
                container_superblock_ids.push(*sb_iter.next().unwrap());
            }
        }

        // If every entry is zero-byte, the upload is already complete: commit
        // immediately (nothing to write) and release the reservation.
        if entries.iter().all(|e| e.file_size == 0) {
            drop(tx);
            let empty_hashes: HashMap<usize, String> = HashMap::new();
            // All entries are zero-byte (physical), so no container is needed.
            let stats = commit_upload(&mut raid, &entries, &empty_hashes, first.all_or_nothing, "", &[])
                .map_err(|e| Status::internal(format!("Failed to commit upload: {}", e)))?;
            return Ok(Response::new(pb::BeginUploadResponse {
                session_id,
                logical_superblock_size,
                committed: true,
                files_committed: stats.files,
                stored_bytes: stats.stored_bytes,
                write_order: Vec::new(),
            }));
        }

        drop(tx);

        // Open the pool's disks ONCE for this session (geometry already read
        // above), as UPLOAD_BLOCK_WINDOW independent handle sets. Every
        // superblock write of every entry stream reuses these handles instead
        // of re-opening each disk per superblock; one set per in-flight block
        // keeps parallel writes from contending on a shared lock.
        let geom = libsraid::db::get_geometry(raid.db_path())
            .map_err(|e| Status::internal(format!("Failed to read pool geometry: {}", e)))?;
        let mut disks: Vec<std::sync::Arc<tokio::sync::Mutex<Vec<BoxDevice>>>> = Vec::with_capacity(UPLOAD_BLOCK_WINDOW);
        for _ in 0..UPLOAD_BLOCK_WINDOW {
            let set = raid.open_pool_disks()
                .map_err(|e| Status::internal(format!("Failed to open pool disks: {}", e)))?;
            disks.push(std::sync::Arc::new(tokio::sync::Mutex::new(set)));
        }

        let write_order: Vec<usize> = virtual_indices.clone();
        let session = UploadSession {
            session_id,
            entries,
            complete_entries: HashSet::new(),
            active_streams: HashSet::new(),
            finalized_hashes: HashMap::new(),
            reserved_paths,
            write_order,
            next_virtual_write: 0,
            all_or_nothing: first.all_or_nothing,
            logical_superblock_size,
            geom,
            disks,
            container_stream: std::sync::Arc::new(tokio::sync::Mutex::new(VirtualContainerStream {
                buf: Vec::new(),
                next_sb: 0,
            })),
            container_hasher: std::sync::Arc::new(tokio::sync::Mutex::new(blake3::Hasher::new())),
            container_superblock_ids,
        };
        let session_id = session.session_id.clone();
        uploads.register(session);

        Ok(Response::new(pb::BeginUploadResponse {
            session_id,
            logical_superblock_size,
            committed: false,
            files_committed: 0,
            stored_bytes: 0,
            write_order: virtual_indices.iter().map(|&i| i as u32).collect(),
        }))
    }

    async fn write_upload_file(
        &self,
        request: Request<tonic::Streaming<pb::WriteUploadFileRequest>>,
    ) -> Result<Response<pb::WriteUploadFileResult>, Status> {
        self.require_permission(request.metadata(), "PoolService/Upload").await?;
        let mut stream = request.into_inner();

        // Read the first message to learn the session_id (every chunk carries
        // it, so any one works).
        let first = stream.message().await;
        let first = match first {
            Ok(Some(m)) => m,
            Ok(None) => return Err(Status::invalid_argument("WriteUploadFile stream was empty")),
            Err(e) => return Err(Status::cancelled(format!("Stream error: {}", e))),
        };
        if first.chunks.is_empty() {
            return Err(Status::invalid_argument("WriteUploadFile message carried no chunks"));
        }
        let session_id = first.chunks[0].session_id.clone();

        // The session's open disks keep this process from starting a burn-in,
        // but not another one.
        let writable = require_writable(&*self.raid.lock().await);
        if let Err(status) = writable {
            self.release_session(&session_id).await;
            return Err(status);
        }

        // Snapshot the session's entry metadata (file_size, superblock_ids),
        // geometry, pre-opened disks and shared container state. The disks are
        // opened ONCE at BeginUpload; no raid lock is needed for the writes
        // (the session's reservations guarantee exclusive use of its
        // superblocks).
        let (entries_meta, logical_superblock_size, geom, disks, container_stream, container_hasher, container_sb_ids) = {
            let uploads = self.uploads.read().await;
            let session = match uploads.sessions.get(&session_id) {
                Some(s) => s,
                None => return Err(Status::not_found("Unknown upload session")),
            };
            (
                session.entries.iter().map(|e| EntryMetaSnapshot {
                    file_size: e.file_size,
                    superblock_ids: e.superblock_ids.clone(),
                    is_virtual: e.is_virtual,
                }).collect::<Vec<_>>(),
                session.logical_superblock_size,
                session.geom.clone(),
                // Clone the pre-opened disk handle sets (cheap Arc clones) so
                // this stream never re-opens a disk or re-queries the DB per
                // superblock. Each set serves at most one in-flight block.
                session.disks.iter().map(|d| d.clone()).collect::<Vec<_>>(),
                session.container_stream.clone(),
                session.container_hasher.clone(),
                session.container_superblock_ids.clone(),
            )
        };

        // Per-entry state for the duration of this stream: one hasher, byte
        // counter and superbook buffer per entry (physical entries only —
        // virtuals write into the shared container). Entries are created on
        // first chunk arrival; a single parallel pipeline serves all of them.
        let mut states: HashMap<usize, EntryWriteState> = HashMap::new();
        let mut pipeline = BlockPipeline::new(&disks, &geom);

        // Process one message's chunks in order. Each chunk is routed to its
        // entry's state (created on first sight), bounds-checked, hashed in
        // arrival order, and buffered; full logical superblocks are submitted
        // to the parallel pipeline as they fill. Virtual entries append into
        // the shared container stream instead of their own superblocks — the
        // write_order cursor is enforced at first-chunk time (see below).
        async fn process_request(
            req: pb::WriteUploadFileRequest,
            daemon: &DaemonState,
            session_id: &str,
            entries_meta: &[EntryMetaSnapshot],
            logical_superblock_size: u64,
            container_stream: &std::sync::Arc<tokio::sync::Mutex<VirtualContainerStream>>,
            container_hasher: &std::sync::Arc<tokio::sync::Mutex<blake3::Hasher>>,
            container_sb_ids: &[u64],
            states: &mut HashMap<usize, EntryWriteState>,
            pipeline: &mut BlockPipeline,
        ) -> Result<()> {
            for chunk in req.chunks {
                let entry_index = chunk.entry_index as usize;
                if entry_index >= entries_meta.len() {
                    return Err(anyhow::anyhow!("entry_index {} out of range", entry_index));
                }
                let meta = &entries_meta[entry_index];

                // First chunk for this entry: register the stream (rejects a
                // second concurrent claim) and, for virtual entries, enforce
                // write_order — a virtual file may only begin once all earlier
                // virtual files are complete. This guarantees the shared
                // container stream is appended in the exact order its offsets
                // were precomputed.
                if !states.contains_key(&entry_index) {
                    let mut uploads = daemon.uploads.write().await;
                    let session = match uploads.sessions.get_mut(session_id) {
                        Some(s) => s,
                        None => return Err(anyhow::anyhow!("Unknown upload session")),
                    };
                    if session.active_streams.contains(&entry_index) {
                        return Err(anyhow::anyhow!("Entry {} already has an active write stream", entry_index));
                    }
                    if session.complete_entries.contains(&entry_index) {
                        return Err(anyhow::anyhow!("Entry {} is already complete", entry_index));
                    }
                    if meta.is_virtual {
                        let expected = session.write_order.get(session.next_virtual_write).copied();
                        if expected != Some(entry_index) {
                            return Err(anyhow::anyhow!(
                                "Virtual entries must be written in order: expected entry {}, got {}",
                                expected.map(|e| e.to_string()).unwrap_or_else(|| "none".to_string()),
                                entry_index
                            ));
                        }
                    }
                    session.active_streams.insert(entry_index);
                }

                if meta.is_virtual {
                    // Append to the shared container stream, feed this entry's
                    // own hasher, and submit full logical superblocks cut from
                    // the shared buffer. The container mutex guards only the
                    // buffer bookkeeping — no disk IO happens while holding it.
                    let st = states.entry(entry_index).or_insert_with(EntryWriteState::new);
                    if st.received + chunk.data.len() as u64 > meta.file_size {
                        return Err(anyhow::anyhow!("Received more bytes than declared size for entry {}", entry_index));
                    }
                    st.received += chunk.data.len() as u64;
                    st.hasher.update(&chunk.data);

                    let mut cs = container_stream.lock().await;
                    cs.buf.extend_from_slice(&chunk.data);
                    let mut flushed: Vec<(usize, u64, Vec<u8>)> = Vec::new();
                    while cs.buf.len() >= logical_superblock_size as usize {
                        if cs.next_sb >= container_sb_ids.len() {
                            return Err(anyhow::anyhow!("Container stream exhausted its reserved superblocks"));
                        }
                        let sb_id = container_sb_ids[cs.next_sb];
                        let buf = cs.buf[..logical_superblock_size as usize].to_vec();
                        cs.buf.drain(..logical_superblock_size as usize);
                        flushed.push((cs.next_sb, sb_id, buf));
                        cs.next_sb += 1;
                    }
                    drop(cs);

                    for (slot, sb_id, buf) in flushed {
                        // The shared hasher accumulates the whole concatenated
                        // stream — its digest becomes the container's stored
                        // hash at commit.
                        let mut ch = container_hasher.lock().await;
                        ch.update(&buf);
                        drop(ch);
                        pipeline.submit(slot, sb_id, buf).await?;
                    }

                    // This virtual entry just reached its declared size:
                    // advance the write_order cursor so the NEXT virtual entry
                    // may begin (the container stream is now fully appended in
                    // order up to this point).
                    if st.received == meta.file_size {
                        let mut uploads = daemon.uploads.write().await;
                        if let Some(session) = uploads.sessions.get_mut(session_id) {
                            session.next_virtual_write += 1;
                        }
                    }
                } else {
                    // Physical entry: buffer into its own superblock stream and
                    // submit full logical superblocks to the pipeline.
                    let st = states.entry(entry_index).or_insert_with(EntryWriteState::new);
                    if st.received + chunk.data.len() as u64 > meta.file_size {
                        return Err(anyhow::anyhow!("Received more bytes than declared size for entry {}", entry_index));
                    }
                    st.received += chunk.data.len() as u64;
                    st.hasher.update(&chunk.data);
                    st.sb_buffer.extend_from_slice(&chunk.data);
                    while st.sb_buffer.len() >= logical_superblock_size as usize {
                        let buf = st.sb_buffer[..logical_superblock_size as usize].to_vec();
                        let sb_id = meta.superblock_ids[st.sb_index];
                        pipeline.submit(st.sb_index, sb_id, buf).await?;
                        st.sb_index += 1;
                        st.sb_buffer.drain(..logical_superblock_size as usize);
                    }
                }
            }
            Ok(())
        }

        // First message (already read above to learn the session_id).
        if let Err(e) = process_request(first, self, &session_id, &entries_meta, logical_superblock_size, &container_stream, &container_hasher, &container_sb_ids, &mut states, &mut pipeline).await {
            self.release_session(&session_id).await;
            return Err(Status::invalid_argument(e.to_string()));
        }

        // Remaining messages.
        loop {
            let msg = stream.message().await;
            match msg {
                Ok(Some(req)) => {
                    if req.chunks.is_empty() {
                        self.release_session(&session_id).await;
                        return Err(Status::invalid_argument("WriteUploadFile message carried no chunks"));
                    }
                    if let Err(e) = process_request(req, self, &session_id, &entries_meta, logical_superblock_size, &container_stream, &container_hasher, &container_sb_ids, &mut states, &mut pipeline).await {
                        self.release_session(&session_id).await;
                        return Err(Status::invalid_argument(e.to_string()));
                    }
                }
                Ok(None) => break,
                Err(e) => {
                    // Disconnect/cancel/transport failure: release the reservation.
                    self.release_session(&session_id).await;
                    return Err(Status::cancelled(format!("Stream error: {}", e)));
                }
            }
        }

        let total_received: u64 = states.values().map(|st| st.received).sum();

        // Stream ended cleanly. Every entry this stream carried must have
        // reached its declared size — otherwise this is an early end:
        // release and fail.
        for (idx, st) in &states {
            if st.received != entries_meta[*idx].file_size {
                self.release_session(&session_id).await;
                return Err(Status::failed_precondition(format!(
                    "Upload stream ended early: received {} of {} bytes for entry {}",
                    st.received, entries_meta[*idx].file_size, idx
                )));
            }
        }

        // Flush each physical entry's remaining partial superblock (padded by
        // write_superblock_to_disks) through the pipeline, then wait for every
        // in-flight block — commit must never run while a block is still being
        // written ("committed ⇒ data on disk").
        for (idx, st) in states.iter_mut() {
            if !st.sb_buffer.is_empty() {
                let sb_id = entries_meta[*idx].superblock_ids[st.sb_index];
                if let Err(e) = pipeline.submit(st.sb_index, sb_id, std::mem::take(&mut st.sb_buffer)).await {
                    self.release_session(&session_id).await;
                    return Err(Status::internal(format!("Failed to write superblock: {}", e)));
                }
            }
        }
        if let Err(e) = pipeline.drain().await {
            self.release_session(&session_id).await;
            return Err(Status::internal(format!("Failed to write superblock: {}", e)));
        }

        // Record this stream's finalized hashes and mark its entries complete.
        // Zero-byte entries (never sent any chunk) get the empty-input BLAKE3
        // hash, matching what a zero-length read would produce. The stream is
        // the unit of completion: it must have delivered every entry of the
        // session, otherwise release and fail.
        let empty_hash = hex::encode(blake3::Hasher::new().finalize().as_bytes());
        let (entries, all_or_nothing) = {
            let mut uploads = self.uploads.write().await;
            let session = match uploads.sessions.get_mut(&session_id) {
                Some(s) => s,
                None => return Err(Status::not_found("Unknown upload session")),
            };
            for (idx, st) in &states {
                session.finalized_hashes.insert(*idx, hex::encode(st.hasher.finalize().as_bytes()));
                session.complete_entries.insert(*idx);
            }
            for (idx, e) in session.entries.iter().enumerate() {
                if e.file_size == 0 && !session.finalized_hashes.contains_key(&idx) {
                    session.finalized_hashes.insert(idx, empty_hash.clone());
                    session.complete_entries.insert(idx);
                }
            }
            if session.complete_entries.len() != session.entries.len() {
                drop(uploads);
                self.release_session(&session_id).await;
                return Err(Status::failed_precondition(
                    "Upload stream ended with one or more entries incomplete",
                ));
            }
            (session.entries.clone(), session.all_or_nothing)
        };

        // Commit the whole upload in a single DB transaction.
        let mut raid = self.raid.lock().await;
        if let Err(status) = require_writable(&raid) {
            self.release_session(&session_id).await;
            return Err(status);
        }
        let (finalized_hashes, has_virtual, container_hash, container_sb_ids) = {
            let uploads = self.uploads.read().await;
            let s = uploads.sessions.get(&session_id).unwrap();
            let fh = s.finalized_hashes.clone();
            let hv = s.entries.iter().any(|e| e.is_virtual);
            // Flush the container's tail to disk and finalize its hash — safe
            // to await: every entry of this session is complete, so nothing
            // else can be appending to the container right now.
            let ch = if hv {
                finalize_container(
                    &s.container_stream, &s.container_hasher, &s.container_superblock_ids,
                    &s.geom, &s.disks,
                ).await.map_err(|e| Status::internal(format!("Failed to finalize container: {}", e)))?
            } else {
                String::new()
            };
            (fh, hv, ch, s.container_superblock_ids.clone())
        };
        let stats = commit_upload(&mut raid, &entries, &finalized_hashes, all_or_nothing, &container_hash, if has_virtual { &container_sb_ids } else { &[] })
            .map_err(|e| Status::internal(format!("Failed to commit upload: {}", e)))?;
        let mut uploads = self.uploads.write().await;
        uploads.release(&session_id);
        Ok(Response::new(pb::WriteUploadFileResult {
            received_bytes: total_received,
            complete: true,
            committed: true,
            files_committed: stats.files,
            stored_bytes: stats.stored_bytes,
        }))
    }

    async fn abort_upload(
        &self,
        request: Request<pb::AbortUploadRequest>,
    ) -> Result<Response<pb::AbortUploadResponse>, Status> {
        self.require_permission(request.metadata(), "PoolService/Upload").await?;
        let req = request.into_inner();
        let mut uploads = self.uploads.write().await;
        uploads.release(&req.session_id);
        Ok(Response::new(pb::AbortUploadResponse {}))
    }
}

/// Flushes any unflushed tail of the session's shared container stream to disk
/// (padded to a full logical superblock by write_superblock_to_disks), then
/// feeds it into the container hasher. Called at commit time, after every
/// virtual entry has completed, so the container's last partial superblock is
/// persisted and its stored hash covers the whole stream. Returns the finalized
/// container hash (hex-encoded).
async fn finalize_container(
    container_stream: &std::sync::Arc<tokio::sync::Mutex<VirtualContainerStream>>,
    container_hasher: &std::sync::Arc<tokio::sync::Mutex<blake3::Hasher>>,
    container_sb_ids: &[u64],
    geom: &PoolGeometry,
    disks: &[std::sync::Arc<tokio::sync::Mutex<Vec<BoxDevice>>>],
) -> Result<String> {
    let (tail, next_sb) = {
        let cs = container_stream.lock().await;
        (cs.buf.clone(), cs.next_sb)
    };
    if !tail.is_empty() {
        if next_sb >= container_sb_ids.len() {
            return Err(anyhow::anyhow!("Container stream exhausted its reserved superblocks"));
        }
        let sb_id = container_sb_ids[next_sb];
        // Hash the tail first (write_superblock_to_disks takes ownership).
        container_hasher.lock().await.update(&tail);
        // Write the tail through a blocking worker like every other block.
        let handle = submit_superblock_write(disks, next_sb, sb_id, tail, geom).await;
        match handle.await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => return Err(anyhow::anyhow!("Failed to write container tail superblock: {}", e)),
            Err(join_err) => return Err(anyhow::anyhow!("Container tail worker failed: {}", join_err)),
        }
    }
    Ok(hex::encode(container_hasher.lock().await.finalize().as_bytes()))
}

/// Commits an upload session: in a single DB transaction, creates the file
/// records (physical per entry, or one shared container + virtual slices for
/// the small files), assigns the pre-reserved superblocks, creates the
/// directory structure, and inserts the fs entries. Atomic — either all
/// entries are visible or none. `container_hash` is the finalized BLAKE3 of
/// the whole concatenated virtual stream (empty string when there are no
/// virtual entries).
fn commit_upload(
    raid: &mut LibSRaid,
    entries: &[UploadEntryMeta],
    finalized_hashes: &HashMap<usize, String>,
    all_or_nothing: i64,
    container_hash: &str,
    container_sb_ids: &[u64],
) -> Result<CommitStats> {
    let tx = raid.conn().transaction()?;
    let mut stored_bytes: u64 = 0;

    // Create the shared container physical file for this session's virtual
    // entries (if any), and assign its reserved superblocks. The container is
    // one continuous stream spanning ceil(virtual_total / logical_sb)
    // superblocks; each virtual entry addresses a slice of it via offset/size.
    let has_virtual = entries.iter().any(|e| e.is_virtual);
    let mut container_pf_id: Option<i64> = None;
    if has_virtual {
        tx.execute(
            "INSERT INTO physical_files (size, hash) VALUES (?1, ?2)",
            (entries.iter().filter(|e| e.is_virtual).map(|e| e.file_size as i64).sum::<i64>(), container_hash),
        )?;
        let pf_id = tx.last_insert_rowid();
        // Assign the container's reserved superblocks (in file order).
        for (order, &sb_id) in container_sb_ids.iter().enumerate() {
            tx.execute(
                "UPDATE superblocks SET physical_file_id = ?1, file_order = ?2 WHERE id = ?3",
                (pf_id, order as i64, sb_id as i64),
            )?;
        }
        container_pf_id = Some(pf_id);
    }

    for (idx, entry) in entries.iter().enumerate() {
        let path_strs: Vec<&str> = entry.path_components.iter().map(|s| s.as_str()).collect();
        let hash = finalized_hashes.get(&idx).map(|h| h.as_str()).unwrap_or("");

        if entry.is_virtual {
            // Virtual file: record its slice of the shared container and point
            // the fs entry at the virtual_files row (not a physical file).
            let pf_id = container_pf_id.unwrap();
            tx.execute(
                "INSERT INTO virtual_files (physical_file_id, offset, size, hash) VALUES (?1, ?2, ?3, ?4)",
                (pf_id, entry.virtual_offset as i64, entry.file_size as i64, hash),
            )?;
            let vf_id = tx.last_insert_rowid();

            let parent_id = libsraid::db::ensure_path(&tx, &path_strs)?;
            tx.execute(
                "INSERT INTO fs (name, parent, is_dir, is_virtual, file_id, all_or_nothing) VALUES (?1, ?2, 0, 1, ?3, ?4)",
                (&path_strs[path_strs.len() - 1], parent_id, vf_id, all_or_nothing),
            )?;

            stored_bytes += entry.file_size;
            continue;
        }

        // Physical file: its own physical_files row + reserved superblocks.
        tx.execute(
            "INSERT INTO physical_files (size, hash) VALUES (?1, ?2)",
            (entry.file_size as i64, hash),
        )?;
        let physical_file_id = tx.last_insert_rowid();

        for (order, &sb_id) in entry.superblock_ids.iter().enumerate() {
            tx.execute(
                "UPDATE superblocks SET physical_file_id = ?1, file_order = ?2 WHERE id = ?3",
                (physical_file_id, order as i64, sb_id as i64),
            )?;
        }

        let parent_id = libsraid::db::ensure_path(&tx, &path_strs)?;
        tx.execute(
            "INSERT INTO fs (name, parent, is_dir, is_virtual, file_id, all_or_nothing) VALUES (?1, ?2, 0, 0, ?3, ?4)",
            (&path_strs[path_strs.len() - 1], parent_id, physical_file_id, all_or_nothing),
        )?;

        stored_bytes += entry.file_size;
    }

    tx.commit()?;
    Ok(CommitStats {
        files: entries.len() as u64,
        stored_bytes,
    })
}

/// Implements the AuthService gRPC trait.
/// Each RPC handler calls the corresponding auth function from auth.rs.
#[tonic::async_trait]
impl AuthService for DaemonState {
    async fn create_user(
        &self,
        request: Request<pb::CreateUserRequest>,
    ) -> Result<Response<pb::CreateUserResponse>, Status> {
        self.require_permission(request.metadata(), "AuthService/CreateUser").await?;
        let req = request.into_inner();
        let conn = self.auth_conn.lock().await;
        auth::create_user(&conn, &req.username, &req.password)
            .map_err(|e| Status::internal(format!("Failed to create user: {}", e)))?;
        Ok(Response::new(pb::CreateUserResponse {}))
    }

    async fn change_password(
        &self,
        request: Request<pb::ChangePasswordRequest>,
    ) -> Result<Response<pb::ChangePasswordResponse>, Status> {
        // Gated admin operation: may target ANY user (not just the caller), so
        // it requires the AuthService/ChangePassword permission grant.
        self.require_permission(request.metadata(), "AuthService/ChangePassword").await?;
        let req = request.into_inner();
        let conn = self.auth_conn.lock().await;
        auth::change_password(&conn, &req.username, &req.old_password, &req.new_password)
            .map_err(|e| Status::internal(format!("Failed to change password: {}", e)))?;
        Ok(Response::new(pb::ChangePasswordResponse {}))
    }

    async fn change_own_password(
        &self,
        request: Request<pb::ChangeOwnPasswordRequest>,
    ) -> Result<Response<pb::ChangeOwnPasswordResponse>, Status> {
        // Always permissible for any authenticated session — no permission
        // grant is needed (or possible). But it is strictly self-only: the
        // username must match the owner of the presenting session token.
        let value = request.metadata()
            .get("shoddyraid-session")
            .and_then(|v| v.to_str().ok())
            .map(|s| s.to_string())
            .ok_or_else(|| Status::unauthenticated("Missing shoddyraid-session metadata"))?;

        let owners = self.owners.read().await;
        let owner = owners.get(&value)
            .ok_or_else(|| Status::unauthenticated("Unknown or expired session token"))?;

        let req = request.into_inner();

        if req.username != *owner {
            return Err(Status::permission_denied(
                "ChangeOwnPassword may only change the caller's own password",
            ));
        }

        let conn = self.auth_conn.lock().await;
        auth::change_password(&conn, &req.username, &req.old_password, &req.new_password)
            .map_err(|e| Status::internal(format!("Failed to change password: {}", e)))?;
        Ok(Response::new(pb::ChangeOwnPasswordResponse {}))
    }

    async fn create_group(
        &self,
        request: Request<pb::CreateGroupRequest>,
    ) -> Result<Response<pb::CreateGroupResponse>, Status> {
        self.require_permission(request.metadata(), "AuthService/CreateGroup").await?;
        let req = request.into_inner();
        let conn = self.auth_conn.lock().await;
        auth::create_group(&conn, &req.name)
            .map_err(|e| Status::internal(format!("Failed to create group: {}", e)))?;
        Ok(Response::new(pb::CreateGroupResponse {}))
    }

    async fn set_groups_for_user(
        &self,
        request: Request<pb::SetGroupsForUserRequest>,
    ) -> Result<Response<pb::SetGroupsForUserResponse>, Status> {
        self.require_permission(request.metadata(), "AuthService/SetGroupsForUser").await?;
        let req = request.into_inner();
        let conn = self.auth_conn.lock().await;
        auth::set_groups_for_user(&conn, &req.username, &req.group_names)
            .map_err(|e| Status::internal(format!("Failed to set groups for user: {}", e)))?;
        Ok(Response::new(pb::SetGroupsForUserResponse {}))
    }

    async fn get_groups_for_user(
        &self,
        request: Request<pb::GetGroupsForUserRequest>,
    ) -> Result<Response<pb::GetGroupsForUserResponse>, Status> {
        self.require_permission(request.metadata(), "AuthService/GetGroupsForUser").await?;
        let req = request.into_inner();
        let conn = self.auth_conn.lock().await;
        let group_names = auth::get_groups_for_user(&conn, &req.username)
            .map_err(|e| Status::internal(format!("Failed to get groups for user: {}", e)))?;
        Ok(Response::new(pb::GetGroupsForUserResponse { group_names }))
    }

    async fn set_user_permissions(
        &self,
        request: Request<pb::SetUserPermissionsRequest>,
    ) -> Result<Response<pb::SetUserPermissionsResponse>, Status> {
        self.require_permission(request.metadata(), "AuthService/SetUserPermissions").await?;
        let req = request.into_inner();
        let conn = self.auth_conn.lock().await;
        auth::set_user_permissions(&conn, &req.username, &req.permissions)
            .map_err(|e| Status::internal(format!("Failed to set user permissions: {}", e)))?;
        Ok(Response::new(pb::SetUserPermissionsResponse {}))
    }

    async fn get_user_permissions(
        &self,
        request: Request<pb::GetUserPermissionsRequest>,
    ) -> Result<Response<pb::GetUserPermissionsResponse>, Status> {
        self.require_permission(request.metadata(), "AuthService/GetUserPermissions").await?;
        let req = request.into_inner();
        let conn = self.auth_conn.lock().await;
        // Effective permissions are the union of the user's own permissions and
        // all his groups' permissions, computed on demand (not stored).
        let effective_permissions = auth::compute_effective_permissions(&conn, &req.username)
            .map_err(|e| Status::internal(format!("Failed to get user permissions: {}", e)))?;
        Ok(Response::new(pb::GetUserPermissionsResponse {
            effective_permissions,
        }))
    }

    async fn set_group_permissions(
        &self,
        request: Request<pb::SetGroupPermissionsRequest>,
    ) -> Result<Response<pb::SetGroupPermissionsResponse>, Status> {
        self.require_permission(request.metadata(), "AuthService/SetGroupPermissions").await?;
        let req = request.into_inner();
        let conn = self.auth_conn.lock().await;
        auth::set_group_permissions(&conn, &req.name, &req.permissions)
            .map_err(|e| Status::internal(format!("Failed to set group permissions: {}", e)))?;
        Ok(Response::new(pb::SetGroupPermissionsResponse {}))
    }

    async fn get_group_permissions(
        &self,
        request: Request<pb::GetGroupPermissionsRequest>,
    ) -> Result<Response<pb::GetGroupPermissionsResponse>, Status> {
        self.require_permission(request.metadata(), "AuthService/GetGroupPermissions").await?;
        let req = request.into_inner();
        let conn = self.auth_conn.lock().await;
        let permissions = auth::get_group_permissions(&conn, &req.name)
            .map_err(|e| Status::internal(format!("Failed to get group permissions: {}", e)))?;
        Ok(Response::new(pb::GetGroupPermissionsResponse { permissions }))
    }

    async fn authenticate(
        &self,
        request: Request<pb::AuthenticateRequest>,
    ) -> Result<Response<pb::AuthenticateResponse>, Status> {
        let req = request.into_inner();
        let conn = self.auth_conn.lock().await;
        let verified = auth::authenticate(&conn, &req.username, &req.password)
            .map_err(|e| Status::internal(format!("Failed to authenticate user: {}", e)))?;
        if !verified {
            return Err(Status::permission_denied("Password does not match"));
        }

        // Compute the user's effective permissions (union of his own and all
        // his groups' permissions) at login time. This is the set enforced on
        // every subsequent RPC for this session; it is NOT stored in the DB.
        let effective = auth::compute_effective_permissions(&conn, &req.username)
            .map_err(|e| Status::internal(format!("Failed to compute effective permissions: {}", e)))?;
        let perm_set: std::collections::HashSet<String> = if effective.is_empty() {
            std::collections::HashSet::new()
        } else {
            effective.split(',').map(|s| s.to_string()).collect()
        };

        // Issue a session token and remember its permission set for later
        // validation.
        let token = generate_token();
        let mut perms = self.perms.write().await;
        perms.insert(token.clone(), perm_set);
        // Remember who owns the session: ChangeOwnPassword is ungated but
        // self-only, and resolves the owner from this map.
        self.owners.write().await.insert(token.clone(), req.username.clone());

        Ok(Response::new(pb::AuthenticateResponse { token }))
    }

    async fn logout(
        &self,
        request: Request<pb::LogoutRequest>,
    ) -> Result<Response<pb::LogoutResponse>, Status> {
        let req = request.into_inner();
        if !req.token.is_empty() {
            // Drop the session (its permission set and owner go with it).
            self.perms.write().await.remove(&req.token);
            self.owners.write().await.remove(&req.token);
        }
        Ok(Response::new(pb::LogoutResponse {}))
    }

    async fn list_users(
        &self,
        request: Request<pb::ListUsersRequest>,
    ) -> Result<Response<pb::ListUsersResponse>, Status> {
        self.require_permission(request.metadata(), "AuthService/ListUsers").await?;
        let conn = self.auth_conn.lock().await;
        let users = auth::list_users(&conn)
            .map_err(|e| Status::internal(format!("Failed to list users: {}", e)))?;

        let entries: Vec<pb::UserEntry> = users
            .into_iter()
            .map(|u| pb::UserEntry {
                username: u.username,
                permissions: u.permissions,
                group_names: u.group_names,
            })
            .collect();

        Ok(Response::new(pb::ListUsersResponse { users: entries }))
    }

    async fn list_groups(
        &self,
        request: Request<pb::ListGroupsRequest>,
    ) -> Result<Response<pb::ListGroupsResponse>, Status> {
        self.require_permission(request.metadata(), "AuthService/ListGroups").await?;
        let conn = self.auth_conn.lock().await;
        let groups = auth::list_groups(&conn)
            .map_err(|e| Status::internal(format!("Failed to list groups: {}", e)))?;

        let entries: Vec<pb::GroupEntry> = groups
            .into_iter()
            .map(|g| pb::GroupEntry {
                name: g.name,
                permissions: g.permissions,
            })
            .collect();

        Ok(Response::new(pb::ListGroupsResponse { groups: entries }))
    }

    async fn reset_user_password(
        &self,
        request: Request<pb::ResetUserPasswordRequest>,
    ) -> Result<Response<pb::ResetUserPasswordResponse>, Status> {
        self.require_permission(request.metadata(), "AuthService/ResetUserPassword").await?;
        let req = request.into_inner();
        let conn = self.auth_conn.lock().await;
        auth::reset_password(&conn, &req.username, &req.new_password)
            .map_err(|e| Status::internal(format!("Failed to reset password: {}", e)))?;
        Ok(Response::new(pb::ResetUserPasswordResponse {}))
    }

    async fn list_permissions(
        &self,
        _request: Request<pb::ListPermissionsRequest>,
    ) -> Result<Response<pb::ListPermissionsResponse>, Status> {
        // No permission check required: this only exposes the canonical name
        // list (no user data), and it must be callable by any authenticated
        // session so clients can render their permission pickers.
        let mut permissions = vec![auth::WILDCARD.to_string()];
        for name in auth::ALL_PERMISSIONS {
            permissions.push(name.to_string());
        }
        Ok(Response::new(pb::ListPermissionsResponse { permissions }))
    }
}

/// Runs the daemon: starts a tonic gRPC server on a configurable TCP endpoint
/// with TLS, exposing PoolService and AuthService, and broadcasts a UDP beacon
/// periodically so web servers can auto-discover this daemon.
pub async fn run(config: config::DaemonConfig) -> Result<()> {
    let state = DaemonState::new(
        &config.pool_db_path,
        &config.auth_db_path,
    )
    .map_err(|e| anyhow::anyhow!("Failed to initialize daemon state: {:#}", e))?;

    let addr: std::net::SocketAddr = config.endpoint.parse()
        .with_context(|| format!("Failed to parse endpoint address {:?}", config.endpoint))?;

    println!("Daemon listening on {}", addr);

    // Max decoded message size must exceed a full upload chunk (1 MiB of data)
    // PLUS the per-message overhead (session_id, entry_index, field tags), which
    // pushes each message to ~1.05 MiB — so a 1 MiB cap rejects every real chunk.
    // Allow generous headroom while still bounding memory per message.
    let pool_svc = PoolServiceServer::new(state.clone())
        .max_decoding_message_size(8 * 1024 * 1024);
    let auth_svc = AuthServiceServer::new(state.clone());

    // Build the tonic TLS config (and the cert PEM for beacon advertising)
    // from the daemon config's TLS settings.
    let (tls_config, tls_cert_pem) = config.build_tls_config()
        .with_context(|| "Failed to build TLS config")?;

    // Spawn the UDP beacon broadcast task. The beacon carries a JSON payload:
    // {daemon_id, endpoint, tls, tls_cert_pem} so clients (web server, GUI)
    // can discover this daemon and connect — with TLS if `tls` is set, using
    // the advertised cert PEM as their CA trust anchor. Clients combine
    // `endpoint`'s port with the UDP source IP to build a reachable URL.
    let beacon_payload = serde_json::json!({
        "daemon_id": format!("daemon-{}", addr.port()),
        "endpoint": config.endpoint,
        "tls": tls_config.is_some(),
        "tls_cert_pem": tls_cert_pem
    });
    let beacon_bytes = serde_json::to_vec(&beacon_payload)
        .context("Failed to serialize beacon payload")?;

    let beacon_addr: std::net::SocketAddr = format!("255.255.255.255:{}", config.beacon_port)
        .parse()
        .context("Failed to parse beacon broadcast address")?;

    tokio::spawn(async move {
        let socket = match tokio::net::UdpSocket::bind("0.0.0.0:0").await {
            Ok(s) => s,
            Err(e) => {
                eprintln!("Failed to bind UDP socket for beacon: {}", e);
                return;
            }
        };
        // Linux requires SO_BROADCAST on the sending socket or send_to() to a
        // broadcast address (255.255.255.255) fails with EPERM — without this,
        // every beacon is silently dropped and no web server ever discovers us.
        if let Err(e) = socket.set_broadcast(true) {
            eprintln!("Failed to enable SO_BROADCAST on beacon socket: {}", e);
            return;
        }
        let interval = std::time::Duration::from_secs(config.beacon_interval_seconds);
        loop {
            if let Err(e) = socket.send_to(&beacon_bytes, beacon_addr).await {
                // Log (don't crash): a transient network hiccup shouldn't kill the daemon.
                eprintln!("Beacon broadcast to {} failed: {}", beacon_addr, e);
            }
            tokio::time::sleep(interval).await;
        }
    });

    println!("Daemon broadcasting UDP beacon on {}", beacon_addr);

    // Apply the gRPC-Web translation layer so browser grpc-web clients can call
    // the daemon directly, without an external proxy. For plaintext servers we
    // also enable HTTP/1 acceptance (the browser handles ALPN for TLS servers).
    //
    // CORS: browsers enforce the Same-Origin Policy on cross-origin requests.
    // The web UI is served from one origin (e.g. http://raid-test:8080) while
    // the daemon listens on another (e.g. http://raid-test:9000), so the browser
    // sends an OPTIONS preflight that must be answered with Access-Control-*
    // headers before the real call proceeds. We add a permissive CORS layer as
    // the OUTERMOST layer: in tower's ServiceBuilder (which tonic delegates to),
    // the FIRST .layer() added becomes outermost and runs first on each request,
    // so cors must be added BEFORE GrpcWebLayer. If GrpcWeb were outer, it would
    // reject the OPTIONS preflight with a bare 400 (HTTP/1 non-gRPC requests are
    // rejected immediately) before CORS could answer it. This is an
    // internal tool; authentication still happens at the RPC level (Authenticate
    // verifies credentials), so allowing any origin here does not weaken auth.
    let cors = tower_http::cors::CorsLayer::new()
        .allow_origin(tower_http::cors::Any)
        .allow_methods(tower_http::cors::Any)
        .allow_headers(tower_http::cors::Any);

    if let Some(tls_config) = tls_config {
        // TLS: no need to enable HTTP/1 (browser handles ALPN).
        Server::builder()
            .tls_config(tls_config)?
            .layer(cors)
            .layer(tonic_web::GrpcWebLayer::new())
            .add_service(pool_svc)
            .add_service(auth_svc)
            .serve(addr)
            .await
            .context("Failed to serve daemon")?;
    } else {
        // Plaintext: enable HTTP/1 acceptance for grpc-web browser clients.
        Server::builder()
            .accept_http1(true)
            .layer(cors)
            .layer(tonic_web::GrpcWebLayer::new())
            .add_service(pool_svc)
            .add_service(auth_svc)
            .serve(addr)
            .await
            .context("Failed to serve daemon")?;
    }

    Ok(())
}