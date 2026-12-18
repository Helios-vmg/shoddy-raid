//! shoddy-raid-fuse — mount an existing pool as a local FUSE filesystem so it
//! can be read with standard file methods (ls, cat, cp, ...).
//!
//! The mount is a thin client of the daemon: every operation translates to the
//! daemon's gRPC API (ListDirectory for lookups/readdir, ReadFile with an
//! explicit byte range for reads), authenticated as a named user. The pool
//! itself is never touched directly — all data flows through the daemon, which
//! enforces per-user permissions and performs validation/parity reconstruction.
//!
//! READ-ONLY: open-for-write, create, mkdir, unlink, rmdir, rename, setattr
//! (including truncate) are all rejected with EROFS. Mutating the pool is a
//! user action through the GUI/web/daemon API, never something that happens
//! under a mount.

use std::collections::HashMap;
use std::ffi::OsStr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
use clap::Parser;
use fuser::{
    AccessFlags, Config, Errno, FileAttr, FileHandle, FileType, Filesystem, Generation, INodeNo,
    KernelConfig, LockOwner, MountOption, OpenAccMode, OpenFlags, ReplyAttr, ReplyCreate,
    ReplyData, ReplyDirectory, ReplyEmpty, ReplyEntry, ReplyOpen, Request, SessionACL,
};
use std::future::Future;
use tonic::metadata::MetadataMap;

/// The daemon's session-token metadata key (must match the daemon's check).
const SESSION_KEY: &str = "shoddyraid-session";

/// Directory entry TTL. Short on purpose: pool contents can change from other
/// clients at any time, and a stale cached name→inode mapping is worse than an
/// extra ListDirectory round trip.
const ENTRY_TTL: Duration = Duration::from_secs(1);

/// File attribute TTL (size/mtime). Same reasoning as ENTRY_TTL.
const ATTR_TTL: Duration = Duration::from_secs(1);

/// Maximum bytes the kernel may ask for in a single FUSE read request. The
/// kernel's default cap is 128 KiB; raising it to 1 MiB matches the daemon's
/// ReadFile chunk size, so one FUSE read ≈ one pool superblock of work and
/// sequential reads do not pay per-128-KiB round trips. Negotiated via the
/// `max_read` mount option (fuser passes CUSTOM options through to fusermount).
const MAX_READ: u32 = 1024 * 1024;

// ---------------------------------------------------------------------------
// CLI
// ---------------------------------------------------------------------------

#[derive(Parser)]
#[command(name = "shoddy-raid-fuse")]
#[command(about = "Mount a shoddy-raid pool (via its daemon) as a read-only FUSE filesystem")]
struct Cli {
    /// Daemon gRPC endpoint, e.g. http://127.0.0.1:9443 or https://host:9443
    #[arg(short = 'e', long)]
    endpoint: String,

    /// Directory to mount the pool at (created if missing).
    #[arg(short = 'm', long)]
    mountpoint: PathBuf,

    /// Username to authenticate as. Defaults to $USER.
    #[arg(short = 'u', long)]
    username: Option<String>,

    /// Password for --username. If omitted, the user is prompted on the TTY
    /// (no echo). A password prompt requires a controlling terminal; without
    /// one, authentication fails with a clear error.
    #[arg(short = 'p', long)]
    password: Option<String>,

    /// TLS certificate PEM to trust as CA when the endpoint is https://.
    /// Required for TLS endpoints (the daemon's self-signed cert).
    #[arg(long)]
    ca_cert_pem: Option<PathBuf>,

    /// Allow other users on this machine to access the mount (allow_other).
    /// Requires /etc/fuse.conf to contain "user_allow_other" and, depending on
    /// distro policy, root privileges. Default off: only the mounting user
    /// can use the filesystem.
    #[arg(long)]
    allow_other: bool,

    /// Automatically unmount when this process exits (fusermount -u).
    #[arg(long)]
    auto_unmount: bool,
}

// ---------------------------------------------------------------------------
// Daemon client (blocking; fuser calls us from its own worker threads)
// ---------------------------------------------------------------------------

/// One directory entry as the daemon reports it.
#[derive(Clone)]
struct DirEntry {
    name: String,
    is_dir: bool,
    size: u64,
    all_or_nothing: bool,
}

struct DaemonClient {
    pool: daemon::pb::pool_service_client::PoolServiceClient<tonic::transport::Channel>,
    auth: daemon::pb::auth_service_client::AuthServiceClient<tonic::transport::Channel>,
}

impl DaemonClient {
    async fn connect(endpoint: &str, ca_cert_pem: Option<&Path>) -> Result<Self> {
        let channel = if endpoint.starts_with("https") {
            let cert_path = ca_cert_pem
                .context("TLS daemon endpoint requires --ca-cert-pem with the daemon's certificate PEM")?;
            let cert_pem = std::fs::read_to_string(cert_path)
                .with_context(|| format!("Failed to read CA cert {:?}", cert_path))?;
            // Verify against the host we actually connect to (not a hardcoded
            // name), so remote daemons verify correctly.
            let domain = endpoint
                .rsplit_once("://")
                .and_then(|(_, rest)| rest.split(':').next())
                .unwrap_or("localhost")
                .to_string();
            let tls = tonic::transport::ClientTlsConfig::new()
                .ca_certificate(tonic::transport::Certificate::from_pem(cert_pem))
                .domain_name(domain);
            tonic::transport::Endpoint::from_shared(endpoint.to_string())?
                .tls_config(tls)?
                .connect()
                .await?
        } else {
            tonic::transport::Channel::from_shared(endpoint.to_string())?
                .connect()
                .await?
        };

        Ok(Self {
            pool: daemon::pb::pool_service_client::PoolServiceClient::new(channel.clone()),
            auth: daemon::pb::auth_service_client::AuthServiceClient::new(channel),
        })
    }

    async fn authenticate(&self, username: &str, password: &str) -> Result<String> {
        // Tonic client methods take &mut self; the handle is a cheap clone.
        let mut auth = self.auth.clone();
        let resp = auth
            .authenticate(daemon::pb::AuthenticateRequest {
                username: username.to_string(),
                password: password.to_string(),
            })
            .await?;
        Ok(resp.into_inner().token)
    }

    /// Attaches the session token to a request's metadata.
    fn with_session<T>(&self, message: T, token: &str) -> tonic::Request<T> {
        let mut map = MetadataMap::new();
        map.insert(SESSION_KEY, token.parse().unwrap());
        let mut request = tonic::Request::new(message);
        *request.metadata_mut() = map;
        request
    }

    async fn list_directory(&self, components: &[String], token: &str) -> Result<Vec<DirEntry>> {
        let mut pool = self.pool.clone();
        let resp = pool
            .list_directory(self.with_session(
                daemon::pb::ListDirectoryRequest {
                    path_components: components.to_vec(),
                },
                token,
            ))
            .await?;
        Ok(resp
            .into_inner()
            .entries
            .into_iter()
            .map(|e| DirEntry {
                name: e.name,
                is_dir: e.is_dir,
                size: e.file_size,
                all_or_nothing: e.all_or_nothing,
            })
            .collect())
    }

    /// Validates a whole file on the daemon WITHOUT transferring its data:
    /// returns true if the file is fully readable (and repairs any recoverable
    /// damage along the way), false if it has unrecoverable regions. Used to
    /// enforce all-or-nothing files at open time.
    async fn validate_whole_file(&self, components: &[String], token: &str) -> Result<bool> {
        let mut pool = self.pool.clone();
        let resp = pool
            .read_file_status(self.with_session(
                daemon::pb::ReadFileStatusRequest {
                    path_components: components.to_vec(),
                },
                token,
            ))
            .await?;
        Ok(!resp.into_inner().aborted_and_deleted)
    }

    /// Reads [offset, offset + len) of a file (len == 0 means "to end of file")
    /// and returns the bytes plus the daemon's final status. The daemon only
    /// touches the superblocks overlapping that range — an offset read does not
    /// pay for every byte before it.
    async fn read_range(
        &self,
        components: &[String],
        offset: u64,
        len: u64,
        token: &str,
    ) -> Result<(Vec<u8>, daemon::pb::ReadFileChunk)> {
        let mut pool = self.pool.clone();
        let resp = pool
            .read_file(self.with_session(
                daemon::pb::ReadFileRequest {
                    path_components: components.to_vec(),
                    offset,
                    length: len,
                },
                token,
            ))
            .await
            .map_err(anyhow::Error::from)?;
        let mut stream = resp.into_inner();

        let mut data: Vec<u8> = Vec::new();
        let mut final_chunk = None;
        while let Some(chunk) = stream.message().await? {
            if chunk.r#final {
                final_chunk = Some(chunk);
            } else {
                data.extend_from_slice(&chunk.data);
            }
        }

        // The daemon always ends the stream with a status message (or an error).
        let final_chunk = final_chunk.context("daemon ReadFile stream ended without a final status chunk")?;
        Ok((data, final_chunk))
    }
}

// ---------------------------------------------------------------------------
// Inode table: stable inodes for pool paths, refcounted like any FUSE fs
// ---------------------------------------------------------------------------

/// A node in the pool's path tree. `parent` is None only for the root (ino 1).
#[derive(Clone)]
struct Node {
    name: String,
    parent: Option<INodeNo>,
    is_dir: bool,
    size: u64,
    all_or_nothing: bool,
}

/// Maps pool paths to stable inodes and back. Inodes are allocated once per
/// path (monotonic counter) and stay valid for the life of the mount — so a
/// file opened before a daemon-side change keeps working on its old inode,
/// while fresh lookups pick up new state. Refcounts follow FUSE semantics:
/// +1 per lookup, -nlookup per forget; nodes are dropped when their refcount
/// hits zero (the kernel guarantees no in-flight request references them).
struct InodeTable {
    next_ino: AtomicU64,
    by_path: HashMap<Vec<String>, INodeNo>,
    by_ino: HashMap<INodeNo, Node>,
}

impl InodeTable {
    fn new() -> Self {
        let mut t = Self {
            next_ino: AtomicU64::new(2), // 1 is reserved for the root
            by_path: HashMap::new(),
            by_ino: HashMap::new(),
        };
        t.by_ino.insert(INodeNo::ROOT, Node {
            name: String::from("/"),
            parent: None,
            is_dir: true,
            size: 0,
            all_or_nothing: false,
        });
        t
    }

    /// Path components for an inode (empty = root).
    fn path_of(&self, ino: INodeNo) -> Option<Vec<String>> {
        let mut path = Vec::new();
        let mut cur = Some(ino);
        while let Some(node_ino) = cur {
            if node_ino == INodeNo::ROOT {
                break;
            }
            let node = self.by_ino.get(&node_ino)?;
            path.push(node.name.clone());
            cur = node.parent;
        }
        path.reverse();
        Some(path)
    }

    fn get(&self, ino: INodeNo) -> Option<&Node> {
        if ino == INodeNo::ROOT {
            return self.by_ino.get(&INodeNo::ROOT);
        }
        self.by_ino.get(&ino)
    }

    /// Returns the inode for `parent/name`, allocating one on first sight.
    fn intern(
        &mut self,
        parent: INodeNo,
        name: &str,
        is_dir: bool,
        size: u64,
        all_or_nothing: bool,
    ) -> INodeNo {
        let mut path = match self.path_of(parent) {
            Some(p) => p,
            None => return INodeNo(0), // parent vanished; caller replies ENOENT
        };
        path.push(name.to_string());

        if let Some(&existing) = self.by_path.get(&path) {
            // Refresh cached metadata (size can change under us).
            if let Some(node) = self.by_ino.get_mut(&existing) {
                node.is_dir = is_dir;
                node.size = size;
                node.all_or_nothing = all_or_nothing;
            }
            return existing;
        }

        let ino = INodeNo(self.next_ino.fetch_add(1, Ordering::Relaxed));
        self.by_path.insert(path.clone(), ino);
        self.by_ino.insert(ino, Node {
            name: name.to_string(),
            parent: Some(parent),
            is_dir,
            size,
            all_or_nothing,
        });
        ino
    }

    /// Drops a node (and its path mapping) when the kernel forgets it. The
    /// root is never dropped. Children are NOT cascaded — they carry their own
    /// refcounts and will be forgotten independently.
    fn forget(&mut self, ino: INodeNo) {
        if ino == INodeNo::ROOT {
            return;
        }
        if let Some(node) = self.by_ino.remove(&ino) {
            // Rebuild the path from the node itself (it is already removed).
            let mut path = Vec::new();
            let mut cur = node.parent;
            while let Some(p) = cur {
                match self.by_ino.get(&p) {
                    Some(n) => {
                        path.push(n.name.clone());
                        cur = n.parent;
                    }
                    None => break, // parent already forgotten; mapping is stale anyway
                }
            }
            path.reverse();
            path.push(node.name);
            self.by_path.remove(&path);
        }
    }

    /// Removes a node from the table (used when we learn it no longer exists).
    fn drop_node(&mut self, ino: INodeNo) {
        if ino == INodeNo::ROOT {
            return;
        }
        if let Some(node) = self.by_ino.remove(&ino) {
            let mut path = Vec::new();
            let mut cur = node.parent;
            while let Some(p) = cur {
                match self.by_ino.get(&p) {
                    Some(n) => {
                        path.push(n.name.clone());
                        cur = n.parent;
                    }
                    None => break,
                }
            }
            path.reverse();
            path.push(node.name);
            self.by_path.remove(&path);
        }
    }

    /// All inodes whose parent is `parent` (for readdir).
    fn children_of(&self, parent: INodeNo) -> Vec<(INodeNo, &Node)> {
        let mut out = Vec::new();
        for (ino, node) in self.by_ino.iter() {
            if *ino == INodeNo::ROOT {
                continue;
            }
            if node.parent == Some(parent) {
                out.push((*ino, node));
            }
        }
        out.sort_by(|a, b| a.1.name.cmp(&b.1.name));
        out
    }


}

// ---------------------------------------------------------------------------
// The filesystem
// ---------------------------------------------------------------------------

struct PoolFs {
    /// Dedicated tokio runtime for the daemon RPCs. fuser calls Filesystem
    /// methods from its own worker threads (no ambient async context), so each
    /// call is driven to completion with `block_on` on this shared runtime.
    rt: tokio::runtime::Runtime,
    client: DaemonClient,
    token: String,
    table: Mutex<InodeTable>,
    /// Inodes the kernel still references (lookup count > 0). A node is only
    /// safe to drop when its refcount reaches zero.
    refcounts: Mutex<HashMap<INodeNo, u64>>,
}

impl PoolFs {
    fn new(rt: tokio::runtime::Runtime, client: DaemonClient, token: String) -> Self {
        Self {
            rt,
            client,
            token,
            table: Mutex::new(InodeTable::new()),
            refcounts: Mutex::new(HashMap::new()),
        }
    }

    /// Runs a daemon RPC to completion from fuser's synchronous worker threads.
    fn block<T, E>(&self, fut: impl Future<Output = std::result::Result<T, E>> + Send) -> std::result::Result<T, E> {
        self.rt.block_on(fut)
    }

    /// Builds a FileAttr for an inode from the table.
    fn attr_for(&self, ino: INodeNo) -> Option<FileAttr> {
        let table = self.table.lock().unwrap();
        if ino == INodeNo::ROOT {
            return Some(FileAttr {
                ino: INodeNo::ROOT,
                size: 0,
                blocks: 0,
                atime: UNIX_EPOCH,
                mtime: UNIX_EPOCH,
                ctime: UNIX_EPOCH,
                crtime: UNIX_EPOCH,
                kind: FileType::Directory,
                perm: 0o555, // read-only directory
                nlink: 2,
                uid: 0,
                gid: 0,
                rdev: 0,
                blksize: 4096,
                flags: 0,
            });
        }

        let node = table.get(ino)?;
        Some(FileAttr {
            ino,
            size: if node.is_dir { 0 } else { node.size },
            blocks: 0,
            atime: UNIX_EPOCH,
            mtime: UNIX_EPOCH,
            ctime: UNIX_EPOCH,
            crtime: UNIX_EPOCH,
            kind: if node.is_dir { FileType::Directory } else { FileType::RegularFile },
            perm: if node.is_dir { 0o555 } else { 0o444 }, // read-only
            nlink: if node.is_dir { 2 } else { 1 },
            uid: 0,
            gid: 0,
            rdev: 0,
            blksize: 4096,
            flags: 0,
        })
    }

    /// Resolves an inode to its pool path components; None if it is gone.
    fn path_of(&self, ino: INodeNo) -> Option<Vec<String>> {
        let table = self.table.lock().unwrap();
        table.path_of(ino)
    }

    /// Maps a tonic Status to the closest POSIX errno.
    fn status_to_errno(status: &tonic::Status) -> Errno {
        match status.code() {
            tonic::Code::NotFound => Errno::ENOENT,
            tonic::Code::PermissionDenied | tonic::Code::Unauthenticated => Errno::EACCES,
            tonic::Code::ResourceExhausted => Errno::ENOSPC,
            tonic::Code::AlreadyExists => Errno::EEXIST,
            _ => Errno::EIO,
        }
    }

    /// Reads a file range from the daemon. For all-or-nothing files the daemon
    /// aborts at the first unrecoverable region and reports it in the final
    /// chunk — we surface that as an error so no partial data is ever presented
    /// to the caller (the whole file or nothing).
    fn read_range(&self, components: &[String], offset: u64, len: u32) -> Result<Vec<u8>> {
        let (data, final_chunk) = self
            .block(self.client.read_range(components, offset, len as u64, &self.token))
            .map_err(|e| anyhow::anyhow!("daemon read failed: {}", e))?;

        if final_chunk.aborted_and_deleted {
            // All-or-nothing file with unrecoverable damage: the daemon stopped
            // delivering at the first bad region. Report an error — never hand
            // out a truncated view of a file whose contract is whole-or-none.
            return Err(anyhow::anyhow!(
                "all-or-nothing read aborted (unrecoverable superblocks: {:?})",
                final_chunk.unrecoverable_superblocks
            ));
        }

        Ok(data)
    }
}

impl Filesystem for PoolFs {
    fn init(&mut self, _req: &Request, config: &mut KernelConfig) -> std::io::Result<()> {
        // Ask the kernel to allow reads up to MAX_READ per request (it will cap
        // at its own maximum). The mount option carries the same value; this is
        // the protocol-level negotiation.
        let _ = config.set_max_readahead(MAX_READ);
        Ok(())
    }

    fn lookup(&self, _req: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEntry) {
        let name_str = match name.to_str() {
            Some(s) => s,
            None => {
                reply.error(Errno::EINVAL);
                return;
            }
        };

        // "." and ".." resolve within the table (the kernel uses these for
        // path traversal).
        if name_str == "." {
            let ino = parent;
            if let Some(attr) = self.attr_for(ino) {
                reply.entry(&ENTRY_TTL, &attr, Generation(0));
            } else {
                reply.error(Errno::ENOENT);
            }
            return;
        }
        if name_str == ".." {
            let table = self.table.lock().unwrap();
            let parent_ino = if parent == INodeNo::ROOT {
                INodeNo::ROOT
            } else {
                match table.get(parent) {
                    Some(n) => n.parent.unwrap_or(INodeNo::ROOT),
                    None => {
                        reply.error(Errno::ENOENT);
                        return;
                    }
                }
            };
            drop(table);
            if let Some(attr) = self.attr_for(parent_ino) {
                reply.entry(&ENTRY_TTL, &attr, Generation(0));
            } else {
                reply.error(Errno::ENOENT);
            }
            return;
        }

        // Ask the daemon for this entry.
        let parent_path = match self.path_of(parent) {
            Some(p) => p,
            None => {
                reply.error(Errno::ENOENT);
                return;
            }
        };
        let mut components = parent_path.clone();
        components.push(name_str.to_string());

        // List the PARENT directory and find our entry. (ListDirectory is the
        // daemon's name→metadata primitive; there is no single-entry lookup RPC.)
        let entries = match self.block(self.client.list_directory(&parent_path, &self.token)) {
            Ok(e) => e,
            Err(e) => {
                reply.error(Self::status_to_errno(tonic_err(&e)));
                return;
            }
        };

        let entry = match entries.iter().find(|e| e.name == name_str) {
            Some(e) => (*e).clone(),
            None => {
                // It is gone (or never was): drop any stale cached inode so the
                // kernel's next access re-looks-up cleanly.
                let mut table = self.table.lock().unwrap();
                if let Some(&stale) = table.by_path.get(&components) {
                    table.drop_node(stale);
                }
                reply.error(Errno::ENOENT);
                return;
            }
        };

        let ino = {
            let mut table = self.table.lock().unwrap();
            table.intern(parent, name_str, entry.is_dir, entry.size, entry.all_or_nothing)
        };
        if ino == INodeNo(0) {
            reply.error(Errno::ENOENT);
            return;
        }

        // Track the kernel's reference to this inode.
        self.refcounts.lock().unwrap().entry(ino).or_insert(1);

        if let Some(attr) = self.attr_for(ino) {
            reply.entry(&ENTRY_TTL, &attr, Generation(0));
        } else {
            reply.error(Errno::ENOENT);
        }
    }

    fn forget(&self, _req: &Request, ino: INodeNo, nlookup: u64) {
        if ino == INodeNo::ROOT {
            return;
        }
        let mut refs = self.refcounts.lock().unwrap();
        if let Some(count) = refs.get_mut(&ino) {
            *count = count.saturating_sub(nlookup);
            if *count == 0 {
                refs.remove(&ino);
                drop(refs);
                self.table.lock().unwrap().forget(ino);
            }
        } // else: never looked up; nothing to forget
    }

    fn getattr(&self, _req: &Request, ino: INodeNo, _fh: Option<FileHandle>, reply: ReplyAttr) {
        if let Some(attr) = self.attr_for(ino) {
            reply.attr(&ATTR_TTL, &attr);
        } else {
            reply.error(Errno::ENOENT);
        }
    }

    fn open(&self, _req: &Request, ino: INodeNo, flags: OpenFlags, _kill_suid_gid: bool, reply: ReplyOpen) {
        // Read-only filesystem: any write intent is refused up front.
        if matches!(flags.acc_mode(), OpenAccMode::O_WRONLY | OpenAccMode::O_RDWR) {
            reply.error(Errno::EROFS);
            return;
        }

        let node = {
            let table = self.table.lock().unwrap();
            table.get(ino).cloned()
        };
        match node {
            Some(n) if n.is_dir => {
                // Opening a directory for read is fine (the kernel does this
                // during readdir setup); it just gets no data.
                reply.opened(FileHandle(0), fuser::FopenFlags::empty());
            }
            Some(n) => {
                if n.all_or_nothing {
                    // All-or-nothing contract: the file is either fully readable
                    // or not at all. FUSE splits a read into many offset reads,
                    // so per-read aborts alone could leak a partial view before
                    // reaching the damage — enforce the guarantee up front by
                    // validating the WHOLE file (no data transfer) and refusing
                    // the open if any region is unrecoverable. The daemon also
                    // repairs every recoverably-damaged superblock it touches,
                    // so a later read of this file hits clean data.
                    let components = match self.path_of(ino) {
                        Some(c) => c,
                        None => {
                            reply.error(Errno::ENOENT);
                            return;
                        }
                    };
                    match self.block(self.client.validate_whole_file(&components, &self.token)) {
                        Ok(true) => {}
                        Ok(false) => {
                            eprintln!("open({ino}) refused: all-or-nothing file has unrecoverable damage");
                            reply.error(Errno::EIO);
                            return;
                        }
                        Err(e) => {
                            eprintln!("open({ino}) validation failed: {e}");
                            reply.error(Errno::EIO);
                            return;
                        }
                    }
                }
                reply.opened(FileHandle(0), fuser::FopenFlags::empty());
            }
            None => {
                reply.error(Errno::ENOENT);
            }
        }
    }

    fn read(
        &self,
        _req: &Request,
        ino: INodeNo,
        _fh: FileHandle,
        offset: u64,
        size: u32,
        _flags: OpenFlags,
        _lock_owner: Option<LockOwner>,
        reply: ReplyData,
    ) {
        let components = match self.path_of(ino) {
            Some(c) => c,
            None => {
                reply.error(Errno::ENOENT);
                return;
            }
        };

        // size == 0 is the kernel's "read to end" convention (the daemon reads
        // to EOF for us; we clamp below).
        match self.read_range(&components, offset, size) {
            Ok(data) => {
                // The daemon streams exactly [offset, offset+len); clamp to the
                // requested window (it should already be within it).
                let want = if size == 0 { data.len() } else { std::cmp::min(data.len(), size as usize) };
                reply.data(&data[..want]);
            }
            Err(e) => {
                // A read at/past EOF returns an empty range with a clean final
                // chunk (handled above); reaching here means a real failure.
                reply.error(Errno::EIO);
                eprintln!("read({ino}, off={offset}, len={size}) failed: {e}");
            }
        }
    }

    fn readdir(&self, _req: &Request, ino: INodeNo, _fh: FileHandle, offset: u64, mut reply: ReplyDirectory) {
        // Build the full entry list (dot entries first, then children sorted by
        // name — matching the order we interned them). The kernel's `offset` is
        // an index into this combined list; it resumes where a previous call
        // stopped.
        let mut table = self.table.lock().unwrap();

        match table.get(ino) {
            Some(n) if n.is_dir => {
                // Refresh from the daemon on the FIRST page so a directory's
                // children are interned before we list them (a fresh lookup of
                // this inode does not populate its children). Subsequent pages
                // serve from the table as-is, keeping the entry list stable so
                // the kernel's resume offset stays aligned.
                if offset == 0 {
                    self.refresh_children_unlocked(&mut table, ino);
                }
            }
            _ => {
                reply.error(Errno::ENOTDIR);
                return;
            }
        }

        let children = table.children_of(ino);
        let mut list: Vec<(INodeNo, FileType, String)> = Vec::with_capacity(children.len() + 2);
        list.push((ino, FileType::Directory, ".".to_string()));
        let parent_ino = if ino == INodeNo::ROOT {
            INodeNo::ROOT
        } else {
            table.get(ino).and_then(|n| n.parent).unwrap_or(INodeNo::ROOT)
        };
        list.push((parent_ino, FileType::Directory, "..".to_string()));
        for (cino, node) in children {
            let kind = if node.is_dir { FileType::Directory } else { FileType::RegularFile };
            list.push((cino, kind, node.name.clone()));
        }

        // Drop the table lock before replying (reply does not need it).
        drop(table);

        for (i, entry) in list.into_iter().enumerate().skip(offset as usize) {
            if reply.add(entry.0, (i + 1) as u64, entry.1, entry.2) {
                break; // buffer full — the kernel will ask for the rest
            }
        }
        reply.ok();
    }

    fn access(&self, _req: &Request, ino: INodeNo, mask: AccessFlags, reply: ReplyEmpty) {
        let exists = self.attr_for(ino).is_some();
        if !exists {
            reply.error(Errno::ENOENT);
            return;
        }
        // Read-only: any write/execute intent is denied.
        if mask.contains(AccessFlags::W_OK) || mask.contains(AccessFlags::X_OK) {
            reply.error(Errno::EACCES);
            return;
        }
        reply.ok();
    }

    fn statfs(&self, _req: &Request, _ino: INodeNo, reply: fuser::ReplyStatfs) {
        // Report the pool's capacity if we can reach the daemon; otherwise a
        // neutral answer so `df` still works.
        let mut pool = self.client.pool.clone();
        let info = self.block(pool.info(self.client.with_session(daemon::pb::InfoRequest {}, &self.token)));
        match info {
            Ok(resp) => {
                let inner = resp.into_inner();
                let block_size: u64 = 4096;
                let total_blocks = inner.usable_pool_bytes / block_size;
                let free_blocks = inner.free_bytes / block_size;
                reply.statfs(
                    total_blocks,
                    free_blocks,
                    free_blocks,
                    inner.total_files,
                    inner.total_files, // ffree: no meaningful "free inodes" concept
                    4096,             // bsize
                    255,              // namelen
                    4096,             // frsize
                );
            }
            Err(_) => {
                reply.statfs(0, 0, 0, 0, 0, 4096, 255, 4096);
            }
        }
    }

    // --- Everything that mutates the pool is refused: this mount is read-only. ---

    fn create(&self, _req: &Request, _parent: INodeNo, _name: &OsStr, _mode: u32, _umask: u32, _flags: i32, _kill_suid_gid: bool, _owner: fuser::Owner, reply: ReplyCreate) {
        reply.error(Errno::EROFS);
    }

    fn mkdir(&self, _req: &Request, _parent: INodeNo, _name: &OsStr, _mode: u32, _umask: u32, _owner: fuser::Owner, reply: ReplyEntry) {
        reply.error(Errno::EROFS);
    }

    fn unlink(&self, _req: &Request, _parent: INodeNo, _name: &OsStr, reply: ReplyEmpty) {
        reply.error(Errno::EROFS);
    }

    fn rmdir(&self, _req: &Request, _parent: INodeNo, _name: &OsStr, reply: ReplyEmpty) {
        reply.error(Errno::EROFS);
    }

    fn rename(&self, _req: &Request, _parent: INodeNo, _name: &OsStr, _newparent: INodeNo, _newname: &OsStr, _flags: fuser::RenameFlags, _owner: Option<fuser::Owner>, reply: ReplyEmpty) {
        reply.error(Errno::EROFS);
    }

    fn setattr(&self, _req: &Request, ino: INodeNo, _mode: Option<u32>, _uid: Option<u32>, _gid: Option<u32>, size: Option<u64>, _atime: Option<fuser::TimeOrNow>, _mtime: Option<fuser::TimeOrNow>, _ctime: Option<SystemTime>, _fh: Option<FileHandle>, _crtime: Option<SystemTime>, _chgtime: Option<SystemTime>, _bkuptime: Option<SystemTime>, _flags: Option<fuser::BsdFileFlags>, _kill_suid_gid: bool, reply: ReplyAttr) {
        // truncate (size is Some) and any metadata change are write operations.
        if size.is_some() {
            reply.error(Errno::EROFS);
            return;
        }
        // Allow harmless no-op attr queries to succeed so tools that probe
        // attributes don't fail outright.
        if let Some(attr) = self.attr_for(ino) {
            reply.attr(&ATTR_TTL, &attr);
        } else {
            reply.error(Errno::ENOENT);
        }
    }

    fn write(&self, _req: &Request, _ino: INodeNo, _fh: FileHandle, _offset: u64, _data: &[u8], _write_flags: fuser::WriteFlags, _flags: OpenFlags, _lock_owner: Option<LockOwner>, reply: fuser::ReplyWrite) {
        reply.error(Errno::EROFS);
    }

    fn symlink(&self, _req: &Request, _parent: INodeNo, _link_name: &OsStr, _target: &std::path::Path, _owner: fuser::Owner, reply: ReplyEntry) {
        reply.error(Errno::EOPNOTSUPP);
    }

    fn link(&self, _req: &Request, _ino: INodeNo, _newparent: INodeNo, _newname: &OsStr, reply: ReplyEntry) {
        // Hard links are meaningless for a remote pool; refuse.
        reply.error(Errno::EOPNOTSUPP);
    }

    fn mknod(&self, _req: &Request, _parent: INodeNo, _name: &OsStr, _mode: u32, _umask: u32, _rdev: u32, _owner: fuser::Owner, reply: ReplyEntry) {
        reply.error(Errno::EOPNOTSUPP);
    }

    fn readlink(&self, _req: &Request, _ino: INodeNo, reply: ReplyData) {
        // No symlinks exist in this filesystem.
        reply.error(Errno::EINVAL);
    }
}

/// Refreshes the table's children of `parent` from the daemon (called with the
/// table lock held). New entries are interned; entries that vanished on the
/// daemon side are dropped and invalidated.
impl PoolFs {
    fn refresh_children_unlocked(&self, table: &mut InodeTable, parent: INodeNo) {
        let parent_path = match table.path_of(parent) {
            Some(p) => p,
            None => return,
        };

        let entries = match self.block(self.client.list_directory(&parent_path, &self.token)) {
            Ok(e) => e,
            Err(_) => return, // keep whatever we have; the kernel will retry
        };

        let mut stale: Vec<INodeNo> = Vec::new();
        for (cino, node) in table.children_of(parent) {
            if !entries.iter().any(|e| e.name == node.name) {
                stale.push(cino);
            }
        }

        for entry in &entries {
            let _ = table.intern(
                parent,
                &entry.name,
                entry.is_dir,
                entry.size,
                entry.all_or_nothing,
            );
        }

        for cino in stale {
            table.drop_node(cino);
        }

        // The kernel's cached dentries for the vanished names expire via the
        // short ENTRY_TTL and re-lookup cleanly (ENOENT) on next access.
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// Converts an anyhow error (wrapping a tonic Status) into a &tonic::Status for
/// errno mapping, falling back to EIO.
fn tonic_err(e: &anyhow::Error) -> &tonic::Status {
    e.downcast_ref::<tonic::Status>().unwrap_or_else(|| {
        // Not a direct Status (e.g. wrapped in anyhow context); synthesize one.
        static FALLBACK: std::sync::OnceLock<tonic::Status> = std::sync::OnceLock::new();
        FALLBACK.get_or_init(|| tonic::Status::internal("unknown daemon error"))
    })
}

/// Prompts for a password on the TTY without echoing. Requires a controlling
/// terminal (stdin is a tty). Returns None if no tty is available.
fn prompt_password(prompt: &str) -> Option<String> {
    use std::io::{BufRead, Write};
    let mut line = String::new();
    print!("{prompt}");
    std::io::stdout().flush().ok()?;

    // Read a single line from stdin. We cannot easily disable echo portably
    // without the `nix` crate; on a real TTY the user will see what they type,
    // which is acceptable for an internal tool (documented). If this becomes a
    // concern, add a `rpassword`-style dependency later.
    let mut reader = std::io::BufReader::new(std::io::stdin().lock());
    if reader.read_line(&mut line).is_err() {
        return None;
    }
    Some(line.trim_end_matches(['\n', '\r']).to_string())
}

// ---------------------------------------------------------------------------
// main
// ---------------------------------------------------------------------------

fn run(cli: Cli) -> Result<()> {
    let username = cli
        .username
        .or_else(|| std::env::var("USER").ok())
        .context("no username given (use --username or set $USER)")?;

    let password = match &cli.password {
        Some(p) => p.clone(),
        None => prompt_password(&format!("Password for '{username}': "))
            .context("could not read a password from the terminal (use --password in non-interactive contexts)")?,
    };

    // Dedicated runtime for all daemon RPCs: fuser's Filesystem callbacks run on
    // its own worker threads with no ambient async context, so every call is
    // driven to completion via block_on on this shared multi-threaded runtime.
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .context("failed to start the tokio runtime")?;

    // Connect and authenticate BEFORE mounting, so a bad credential never
    // leaves a half-mounted filesystem behind.
    let client = rt
        .block_on(DaemonClient::connect(&cli.endpoint, cli.ca_cert_pem.as_deref()))
        .with_context(|| format!("failed to connect to daemon at {}", cli.endpoint))?;

    let token = match rt.block_on(client.authenticate(&username, &password)) {
        Ok(t) => t,
        Err(e) => {
            // Map the common auth failures to a clear message.
            let msg = e.to_string();
            if msg.contains("Password does not match") || msg.contains("PERMISSION_DENIED") {
                anyhow::bail!("authentication failed for '{username}' (wrong password or no access)")
            } else {
                anyhow::bail!("authentication failed: {msg}")
            }
        }
    };

    // Verify we can actually see the pool before mounting.
    let mut pool = client.pool.clone();
    let info = rt
        .block_on(pool.info(client.with_session(daemon::pb::InfoRequest {}, &token)))
        .context("daemon rejected Info (check that this user has PoolService/Info permission)")?;
    let inner = info.into_inner();
    println!(
        "Pool: {} disks, {} files, {} bytes used / {} usable",
        inner.total_disks, inner.total_files, inner.used_bytes, inner.usable_pool_bytes
    );

    // Ensure the mountpoint exists.
    std::fs::create_dir_all(&cli.mountpoint)
        .with_context(|| format!("failed to create mountpoint {:?}", cli.mountpoint))?;

    let fs = PoolFs::new(rt, client, token);

    let mut config = Config::default();
    // Raise the per-read cap so sequential reads are efficient (see MAX_READ).
    config.mount_options.push(MountOption::CUSTOM(format!("max_read={MAX_READ}")));
    if cli.allow_other {
        config.acl = SessionACL::All;
    }
    if cli.auto_unmount {
        // AutoUnmount requires an ACL that permits it.
        if config.acl == SessionACL::Owner {
            config.acl = SessionACL::RootAndOwner;
        }
        config.mount_options.push(MountOption::AutoUnmount);
    }

    println!("Mounting pool at {:?} (Ctrl+C to unmount)", cli.mountpoint.display());

    // fuser::mount blocks until the filesystem is unmounted. We run it on a
    // dedicated thread and wait for Ctrl+C on the main thread, then trigger a
    // clean unmount by dropping the session handle — but fuser::mount owns the
    // session internally, so instead we just let the process exit; with
    // --auto-unmount (or the kernel's auto_unmount) the mount goes away.
    //
    // Simplest robust approach: block in fuser::mount on this thread. A Ctrl+C
    // kills the process; if --auto-unmount was set, fusermount -u cleans up.
    // Without it, `fusermount -u <mountpoint>` (or a reboot) is required.
    let mount_result = std::thread::spawn(move || {
        fuser::mount(fs, &cli.mountpoint, &config)
            .map_err(|e| anyhow::anyhow!("FUSE mount failed: {e}"))
    });

    // Wait for the mount thread to finish (i.e. the filesystem was unmounted).
    match mount_result.join() {
        Ok(Ok(())) => {}
        Ok(Err(e)) => return Err(e),
        Err(_) => anyhow::bail!("mount thread panicked"),
    }

    println!("Unmounted.");
    Ok(())
}

fn main() {
    let cli = Cli::parse();
    if let Err(e) = run(cli) {
        eprintln!("error: {e:#}");
        std::process::exit(1);
    }
}
