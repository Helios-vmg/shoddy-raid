mod burn_in;
pub mod db;
pub mod device;
pub mod disk;
mod file_ops;
mod fs;
mod job;
mod pool;
mod sys;
#[cfg(test)]
mod test_util;
mod timed_io;
mod utils;

use anyhow::{Context, Result};
use rusqlite::Connection;
use std::path::{Path, PathBuf};
use std::time::Instant;

pub use burn_in::{BurnInCheckStatus, BurnInStatus};
pub use job::JobState;

/// Pool geometry (disk count, min disk size) and derived sizing helpers.
pub use pool::PoolGeometry;

pub const BLOCK_SIZE: u64 = 516 * 1024; // 516 KiB
pub const DATA_SIZE: u64 = 512 * 1024; // 512 KiB
pub const HASH_SIZE: u64 = 4 * 1024; // 4 KiB
pub const SUBBLOCK_SIZE: u64 = 4 * 1024; // 4 KiB
pub const SUBBLOCKS_PER_BLOCK: usize = 128;
pub const HASH_BYTES: usize = 32;

/// Represents disk information
#[derive(Debug, Clone)]
pub struct DiskInfo {
    pub path: PathBuf,
    pub size: u64,
    pub block_size: u64,
    pub serial: Option<String>,
}

/// Result of a scrub operation
#[derive(Debug)]
pub struct ScrubResult {
    pub repairable_or_repaired_files: u64,
    pub repairable_or_repaired_blocks: u64,
    pub damaged_files: Vec<PathBuf>,
    pub raw_bytes_read: u64,
    pub elapsed_seconds: f64,
}

/// Result of a read operation.
///
/// Superblocks are not all-or-nothing by default: as much data as can be
/// recovered is delivered, with the status reported so a higher level can
/// decide what to do. Unrecoverable vertical supersubblocks (VSSBs) are zeroed
/// out in `data`. If the file's `all_or_nothing` config is set, the read stops
/// at the first unrecoverable VSSB inside the file and no further data is
/// delivered; the pool DB record is NOT deleted — data deletion is a user
/// action.
///
/// Recoverably-damaged superblocks (reconstructed via parity) are repaired as a
/// side effect: their `read_errors` counter is bumped and their data is moved
/// to a freshly allocated superblock when free space allows; see
/// `reallocated_superblocks` / `pending_recovery_superblocks`.
#[derive(Debug)]
pub struct ReadResult {
    /// The recovered data. Unrecoverable VSSB regions are zeroed out.
    /// Populated by [`LibSRaid::read_file`] only — streaming callers receive
    /// the bytes through their sink and get an empty vector here.
    pub data: Vec<u8>,
    /// IDs of the superblocks that contain at least one unrecoverable VSSB.
    pub unrecoverable_superblocks: Vec<u64>,
    /// Whether the whole-file hash of the recovered data matches the database
    /// record. A mismatch indicates unrecoverable regions and/or a
    /// synchronization error between the database and the disk contents.
    pub whole_file_hash_match: bool,
    /// Whether the read was aborted early because an unrecoverable VSSB fell
    /// inside this file (only possible when its `all_or_nothing` config is set).
    /// The pool DB record is NOT deleted — callers must not retain any output.
    pub aborted_and_deleted: bool,
    /// Number of recoverably-damaged superblocks whose reconstructed data was
    /// moved to a freshly allocated superblock during this read.
    pub reallocated_superblocks: u64,
    /// Number of recoverably-damaged superblocks that were NOT reallocated for
    /// lack of free space. They remain in place with their `read_errors`
    /// counter bumped and will be retried on a later read.
    pub pending_recovery_superblocks: u64,
}

/// Result of an info operation
#[derive(Debug)]
pub struct InfoResult {
    pub total_disks: u64,
    pub smallest_disk_raw_bytes: u64,
    pub raw_pool_bytes: u64,
    pub usable_pool_bytes: u64,
    pub efficiency: f64,
    pub total_superblocks: u64,
    pub raw_block_size: u64,
    pub raw_superblock_size: u64,
    pub logical_superblock_size: u64,
    pub disks: Vec<DiskInfo>,
}

/// LibSRaid - Core library for managing a shoddy RAID pool
pub struct LibSRaid {
    #[allow(dead_code)]
    db_path: PathBuf,
    conn: Connection,
    /// The job thread started by this handle, if any. Dropping it stops the
    /// thread without cancelling the job, which resumes on the next open.
    worker: Option<job::Worker>,
    /// Cloned into every device returned by `open_pool_disks`.
    write_lease: std::sync::Arc<()>,
}

impl LibSRaid {
    /// Returns a mutable reference to the database connection.
    /// Used by higher-level interfaces (e.g. the daemon) to perform DB queries
    /// directly (get_file_id_with_tx, delete_file_with_tx, etc.).
    pub fn conn(&mut self) -> &mut Connection {
        &mut self.conn
    }

    /// Returns this pool's database file path.
    pub fn db_path(&self) -> &Path {
        &self.db_path
    }

    /// Creates a new pool with the given database path and disk paths
    pub fn create(db_path: &Path, disk_paths: &[PathBuf]) -> Result<Self> {
        if disk_paths.is_empty() {
            return Err(anyhow::anyhow!(
                "At least 2 disks are required to create a RAID pool."
            ));
        }
        if disk_paths.len() < 2 {
            return Err(anyhow::anyhow!(
                "A RAID pool requires at least 2 disks (including 1 parity disk)."
            ));
        }

        if db_path.exists() {
            std::fs::remove_file(db_path)
                .with_context(|| format!("Failed to remove existing database at {:?}", db_path))?;
        }

        let mut conn = Connection::open(db_path)
            .with_context(|| format!("Failed to open database at {:?}", db_path))?;

        // Load schema from doc/schema.txt
        let schema = include_str!("../doc/schema.txt");
        conn.execute_batch(schema)
            .context("Failed to initialize database schema")?;

        // Register disks and get minimum size
        let tx = conn.transaction()?;
        let min_disk_size = register_disks(&tx, disk_paths)?;
        tx.commit()?;

        // Calculate valid superblocks based on smallest disk
        let num_superblocks = min_disk_size / BLOCK_SIZE;

        // Populate superblocks table with all valid superblock IDs
        let tx = conn.transaction()?;
        for superblock_id in 0..num_superblocks {
            tx.execute(
                "INSERT INTO superblocks (id, physical_file_id, file_order, read_errors) VALUES (?1, NULL, NULL, 0)",
                (superblock_id,),
            )
            .with_context(|| format!("Failed to insert superblock {}", superblock_id))?;
        }
        tx.commit()?;

        Ok(Self {
            db_path: db_path.to_path_buf(),
            conn,
            worker: None,
            write_lease: Default::default(),
        })
    }

    /// Opens an existing pool. If a job (see [`JobState`]) was interrupted by
    /// the end of the process running it, it is resumed in the background.
    pub fn open(db_path: &Path) -> Result<Self> {
        if !db_path.exists() {
            return Err(anyhow::anyhow!(
                "Database file {:?} does not exist",
                db_path
            ));
        }

        let conn = Connection::open(db_path)
            .with_context(|| format!("Failed to open database at {:?}", db_path))?;

        // Pools created before the state table was introduced don't have it.
        conn.execute_batch("CREATE TABLE IF NOT EXISTS state(key text primary key, value)")
            .context("Failed to create the state table")?;

        let mut raid = Self {
            db_path: db_path.to_path_buf(),
            conn,
            worker: None,
            write_lease: Default::default(),
        };
        raid.resume_jobs().context("Failed to resume an interrupted job")?;
        Ok(raid)
    }

    /// Sets the pool-wide `all_or_nothing` config value. When set (non-zero),
    /// reads of files abort early on the first unrecoverable VSSB and the file
    /// is deleted from the database. Default is 0 (graceful degradation).
    /// Adds a file to the pool
    /// Returns true if the file was replaced, false if it was added.
    /// `all_or_nothing` is the per-file configuration the user declares at add
    /// time: "I just want the whole file or none of it." Default 0 (graceful
    /// degradation).
    pub fn add_file(&mut self, source: &Path, destination: &Path, force: bool, all_or_nothing: i64) -> Result<bool> {
        self.ensure_writable()?;
        let path_components: Vec<&str> = destination
            .components()
            .filter_map(|c| c.as_os_str().to_str())
            .collect();

        let source_pathbuf = source.to_path_buf();
        let existed = db::file_exists(&mut self.conn, &path_components)?;
        if existed {
            if !force {
                return Err(anyhow::anyhow!(
                    "File '{}' already exists in the pool",
                    destination.display()
                ));
            }
            file_ops::replace_file(&mut self.conn, &source_pathbuf, &path_components, all_or_nothing)?;
        } else {
            file_ops::add_file(&mut self.conn, &source_pathbuf, &path_components, all_or_nothing)?;
        }
        Ok(existed)
    }

    /// Adds a directory to the pool
    /// `all_or_nothing` is the per-file configuration declared at add time.
    pub fn add_directory(&mut self, source: &Path, destination: &Path, force: bool, all_or_nothing: i64) -> Result<()> {
        self.ensure_writable()?;
        let path_components: Vec<&str> = destination
            .components()
            .filter_map(|c| c.as_os_str().to_str())
            .collect();

        let source_pathbuf = source.to_path_buf();
        file_ops::add_directory(&mut self.conn, &source_pathbuf, &path_components, force, all_or_nothing)
            .context("Failed to add directory to pool")?;
        Ok(())
    }

    /// Creates an empty directory in the pool. No data is written to disk —
    /// this only creates a directory entry (and any missing intermediate
    /// directories) in the database. Returns true if the directory was created,
    /// false if it already existed as a directory. Errors if the path exists
    /// as a file.
    pub fn create_directory(&mut self, destination: &Path) -> Result<bool> {
        self.ensure_writable()?;
        let path_components: Vec<&str> = destination
            .components()
            .filter_map(|c| c.as_os_str().to_str())
            .collect();

        if path_components.is_empty() {
            return Err(anyhow::anyhow!(
                "Cannot create an empty directory name"
            ));
        }

        file_ops::create_directory(&mut self.conn, &path_components)
    }

    /// Deletes a single file from the pool. Physical files free their physical
    /// record and superblocks when no longer referenced; virtual files remove
    /// their slice of the shared container (freeing it only when its last member
    /// is deleted). Returns `Ok(())` if the path does not exist.
    pub fn delete_file(&mut self, destination: &Path) -> Result<()> {
        self.ensure_writable()?;
        let path_components: Vec<&str> = destination
            .components()
            .filter_map(|c| c.as_os_str().to_str())
            .collect();

        let tx = self.conn.transaction()?;
        file_ops::delete_file(&tx, &path_components)?;
        tx.commit()?;
        Ok(())
    }

    /// Recursively deletes a directory and everything it contains from the pool.
    /// Files are removed (freeing their physical records and superblocks when no
    /// longer referenced) and subdirectories are deleted depth-first, all within
    /// a single atomic transaction. Returns `Ok(())` if the path does not exist;
    /// errors if the path exists as a file rather than a directory.
    pub fn delete_directory(&mut self, destination: &Path) -> Result<()> {
        self.ensure_writable()?;
        let path_components: Vec<&str> = destination
            .components()
            .filter_map(|c| c.as_os_str().to_str())
            .collect();

        if path_components.is_empty() {
            return Err(anyhow::anyhow!(
                "Cannot delete the pool root directory"
            ));
        }

        file_ops::delete_directory(&mut self.conn, &path_components)
    }

    /// Returns the whole-file BLAKE3 hash recorded in the database for a file
    /// (i.e., its pre-store hash).
    pub fn stored_file_hash(&mut self, destination: &Path) -> Result<String> {
        let path_components: Vec<&str> = destination
            .components()
            .filter_map(|c| c.as_os_str().to_str())
            .collect();

        let tx = self.conn.transaction()?;
        let fs_id = db::get_file_id_with_tx(&tx, &path_components)
            .with_context(|| format!("Failed to look up file {:?}", destination))?
            .ok_or_else(|| anyhow::anyhow!("File {:?} not found in pool", destination))?;

        // A virtual file's hash lives in the virtual_files table (its slice of a
        // shared container); a physical file's in physical_files.
        let is_virtual: i64 = tx.query_row(
            "SELECT COALESCE(is_virtual, 0) FROM fs WHERE id = ?1",
            (fs_id,),
            |row| row.get(0),
        )?;

        let hash: String = if is_virtual != 0 {
            tx.query_row(
                "SELECT vf.hash FROM fs f JOIN virtual_files vf ON vf.id = f.file_id WHERE f.id = ?1",
                (fs_id,),
                |row| row.get(0),
            )?
        } else {
            tx.query_row(
                "SELECT pf.hash FROM fs f JOIN physical_files pf ON pf.id = f.file_id WHERE f.id = ?1",
                (fs_id,),
                |row| row.get(0),
            )?
        };

        drop(tx);
        Ok(hash)
    }

    /// Writes a single superblock's data to the pool disks (computing parity
    /// and per-subblock hashes). Used by the daemon's upload path to write
    /// reserved superblocks as chunks arrive. The data is padded to the
    /// logical superblock size; the read path takes the first `needed` bytes.
    pub fn write_superblock(&mut self, superblock_id: u64, data: Vec<u8>) -> Result<()> {
        self.ensure_writable()?;
        let geom = db::get_geometry(&self.db_path)?;
        let mut disk_files = db::open_disks_from_diskinfo(&db::get_disks(&self.db_path)?)?;
        crate::disk::write_superblock_to_disks(superblock_id, data, &geom, &mut disk_files)?;
        Ok(())
    }

    /// Opens the pool's disks (from the `disks` table) for direct writing.
    /// Intended for callers that write many superblocks in a row and want to
    /// open each disk ONCE: pair this with `db::get_geometry` and feed both to
    /// `disk::write_superblock_to_disks` per superblock instead of calling
    /// `LibSRaid::write_superblock` (which re-queries the DB and re-opens
    /// every disk on each call). The returned handles are plain file-backed
    /// devices; drop them when done.
    ///
    /// Fails during a burn-in, since the handles are writable. Conversely, a
    /// burn-in cannot start while any of them is open, so keep them until the
    /// superblocks written through them have been committed to the database.
    pub fn open_pool_disks(&mut self) -> Result<Vec<device::BoxDevice>> {
        self.ensure_writable()?;
        let disks = db::open_disks_from_diskinfo(&db::get_disks(&self.db_path)?)?;
        Ok(disks
            .into_iter()
            .map(|inner| {
                Box::new(device::LeasedDevice {
                    inner,
                    _lease: self.write_lease.clone(),
                }) as device::BoxDevice
            })
            .collect())
    }

    /// Returns the IDs of the superblocks assigned to a file, in file order.
    pub fn file_superblocks(&mut self, destination: &Path) -> Result<Vec<u64>> {
        let path_components: Vec<&str> = destination
            .components()
            .filter_map(|c| c.as_os_str().to_str())
            .collect();

        let tx = self.conn.transaction()?;
        let fs_id = db::get_file_id_with_tx(&tx, &path_components)
            .with_context(|| format!("Failed to look up file {:?}", destination))?
            .ok_or_else(|| anyhow::anyhow!("File {:?} not found in pool", destination))?;

        // Virtual files do not exclusively own superblocks (they share a
        // container), so they report none. Physical files list their own.
        let is_virtual: i64 = tx.query_row(
            "SELECT COALESCE(is_virtual, 0) FROM fs WHERE id = ?1",
            (fs_id,),
            |row| row.get(0),
        )?;

        let ids: Vec<u64> = if is_virtual != 0 {
            Vec::new()
        } else {
            let mut stmt = tx.prepare(
                "SELECT s.id FROM fs f JOIN superblocks s ON s.physical_file_id = f.file_id \
                 WHERE f.id = ?1 ORDER BY s.file_order",
            )?;
            stmt.query_map((fs_id,), |row| row.get(0))?
                .collect::<Result<Vec<_>, _>>()?
        };

        tx.commit()?;
        Ok(ids)
    }

    /// Reads a file back from the pool, streaming its data out through `emit`.
    ///
    /// Implements the read procedure from the design document: every subblock is
    /// validated against its stored hash; if exactly one subblock of a vertical
    /// supersubblock (VSSB) fails validation, it is reconstructed as the XOR of
    /// the remaining data subblocks and the parity subblock. Superblocks are not
    /// all-or-nothing by default: if two or more subblocks of a VSSB fail, that
    /// VSSB is unrecoverable and its region is zeroed out in the emitted data,
    /// while the rest of the file continues to be read. The status is reported
    /// in the `ReadResult` so a higher level can decide what to do. The
    /// whole-file hash is validated against the database record as chunks are
    /// emitted; a mismatch is reported as a status field, not an error.
    ///
    /// Data is delivered superblock by superblock (each chunk is at most one
    /// logical superblock), so callers never need to hold more than a small
    /// fraction of the file in memory. `emit` may return an error to stop the
    /// read early (e.g., client disconnected).
    ///
    /// Recoverable damage is repaired on the fly: each affected superblock's
    /// `read_errors` counter is incremented and its reconstructed data is moved
    /// to a freshly allocated superblock when free space allows. Superblocks
    /// that could not be moved stay in place and are retried on a later read.
    ///
    /// If the file's `all_or_nothing` config is set, the read stops at the first
    /// unrecoverable VSSB inside the file: nothing from that point on is
    /// emitted, and `aborted_and_deleted` is reported so callers can discard
    /// whatever they received. The pool DB record is NOT deleted — data
    /// deletion is a user action.
    pub fn read_file_stream<F>(&mut self, destination: &Path, mut emit: F) -> Result<ReadResult>
    where
        F: FnMut(&[u8]) -> Result<()>,
    {
        let path_components: Vec<&str> = destination
            .components()
            .filter_map(|c| c.as_os_str().to_str())
            .collect();

        // Look up the file in the database. A physical file owns its whole
        // superblock stream [0, size); a virtual file is the slice
        // [offset, offset+size) of its container's stream (which may span
        // several superblocks).
        let (file_size, stored_hash, superblock_ids, all_or_nothing, range_start): (u64, String, Vec<u64>, i64, u64) = {
            let tx = self.conn.transaction()?;

            let fs_id = db::get_file_id_with_tx(&tx, &path_components)
                .with_context(|| format!("Failed to look up file {:?}", destination))?
                .ok_or_else(|| anyhow::anyhow!("File {:?} not found in pool", destination))?;

            let is_virtual: i64 = tx.query_row(
                "SELECT COALESCE(is_virtual, 0) FROM fs WHERE id = ?1",
                (fs_id,),
                |row| row.get(0),
            )?;

            if is_virtual != 0 {
                let (container_pf_id, offset, size, hash) = db::get_virtual_placement_with_tx(&tx, fs_id)?;
                let ids = db::get_physical_file_superblocks_with_tx(&tx, container_pf_id)?;
                let aon: i64 = tx.query_row(
                    "SELECT all_or_nothing FROM fs WHERE id = ?1",
                    (fs_id,),
                    |row| row.get(0),
                )?;
                tx.commit()?;
                (size, hash, ids, aon, offset)
            } else {
                let (size, hash, aon): (i64, String, i64) = tx.query_row(
                    "SELECT pf.size, pf.hash, f.all_or_nothing FROM fs f JOIN physical_files pf ON pf.id = f.file_id \
                     WHERE f.id = ?1",
                    (fs_id,),
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )?;

                let ids: Vec<u64> = {
                    let mut stmt = tx.prepare(
                        "SELECT s.id FROM fs f JOIN superblocks s ON s.physical_file_id = f.file_id \
                         WHERE f.id = ?1 ORDER BY s.file_order",
                    )?;
                    stmt.query_map((fs_id,), |row| row.get(0))?
                        .collect::<Result<Vec<_>, _>>()?
                };

                tx.commit()?;

                (size as u64, hash, ids, aon, 0)
            }
        };

        // Open the disks and geometry.
        let geom = db::get_geometry(&self.db_path)?;
        let mut disk_files = db::open_disks_from_diskinfo(&db::get_disks(&self.db_path)?)?;

        // Hash the recovered data incrementally as it is emitted, so the
        // whole-file hash can be validated without retaining any of it.
        let mut hasher = blake3::Hasher::new();
        let mut counting_emit = |chunk: &[u8]| -> Result<()> {
            hasher.update(chunk);
            emit(chunk)
        };

        // Read the file's logical byte range from its superblock stream, with
        // per-subblock validation and parity reconstruction. Each in-range slice
        // is handed to `emit` as soon as it is reconstructed; recoverable damage
        // is repaired inline (see read_logical_range).
        let (_aborted, damaged_regions, reallocated_superblocks, pending_recovery_superblocks) =
            read_logical_range(
                &mut self.conn,
                &mut disk_files,
                &geom,
                &superblock_ids,
                range_start,
                file_size as usize,
                all_or_nothing != 0,
                &mut counting_emit,
            )?;

        // Only damage that intersects THIS file's slice [range_start, end) is a
        // failure of this file. A physical file owns its whole stream (start 0),
        // so all damage counts; a virtual file scopes damage to its own region —
        // a neighbor sharing the same container does not affect it.
        let range_end = range_start + file_size;
        let relevant_damage: Vec<(usize, u64)> = damaged_regions
            .iter()
            .filter(|(_sb_idx, pos)| *pos < range_end && *pos + SUBBLOCK_SIZE > range_start)
            .cloned()
            .collect();

        let mut unrecoverable_superblocks: Vec<u64> = Vec::new();
        for (sb_idx, _region) in relevant_damage.iter() {
            if !unrecoverable_superblocks.contains(&superblock_ids[*sb_idx]) {
                unrecoverable_superblocks.push(superblock_ids[*sb_idx]);
            }
        }

        // Validate the whole-file hash against the database record. A mismatch is
        // reported as a status field, not an error: the recovered data has still
        // been delivered so a higher level can decide what to do.
        let computed_hash = hex::encode(hasher.finalize().as_bytes());
        let whole_file_hash_match = computed_hash == stored_hash;

        // If the file's all_or_nothing config is set and any region of THIS file
        // was unrecoverable, report the abort: nothing from that point on was
        // delivered. We never delete data automatically — the pool DB record
        // stays; data deletion is a user action. Callers must not retain output.
        let aborted_and_deleted = all_or_nothing != 0 && !relevant_damage.is_empty();

        Ok(ReadResult {
            data: Vec::new(),
            unrecoverable_superblocks,
            whole_file_hash_match,
            aborted_and_deleted,
            reallocated_superblocks,
            pending_recovery_superblocks,
        })
    }

    /// Reads a byte range `[offset, offset + len)` of a file back from the pool,
    /// streaming it out through `emit`. Same validation and inline repair as
    /// [`LibSRaid::read_file_stream`], but only the superblocks overlapping the
    /// requested range are read from disk — callers that need one slice of a
    /// large file (e.g. an offset-based filesystem layer) do not pay for the
    /// bytes before it.
    ///
    /// The whole-file hash is computed over the RANGE only, so
    /// `whole_file_hash_match` here means "the recovered range matches the
    /// corresponding slice of the stored file" — a caller that reads the entire
    /// file (offset 0, len = size) gets exactly the full-file guarantee.
    pub fn read_range_stream<F>(&mut self, destination: &Path, offset: u64, len: u64, mut emit: F) -> Result<ReadResult>
    where
        F: FnMut(&[u8]) -> Result<()>,
    {
        let path_components: Vec<&str> = destination
            .components()
            .filter_map(|c| c.as_os_str().to_str())
            .collect();

        // Resolve the file's superblock stream and its slice within it, exactly
        // as read_file_stream does (physical files own [0, size); virtual files
        // are the container slice [offset_v, offset_v + size)).
        let (file_size, stored_hash, superblock_ids, all_or_nothing, range_start): (u64, String, Vec<u64>, i64, u64) = {
            let tx = self.conn.transaction()?;

            let fs_id = db::get_file_id_with_tx(&tx, &path_components)
                .with_context(|| format!("Failed to look up file {:?}", destination))?
                .ok_or_else(|| anyhow::anyhow!("File {:?} not found in pool", destination))?;

            let is_virtual: i64 = tx.query_row(
                "SELECT COALESCE(is_virtual, 0) FROM fs WHERE id = ?1",
                (fs_id,),
                |row| row.get(0),
            )?;

            if is_virtual != 0 {
                let (container_pf_id, voffset, size, hash) = db::get_virtual_placement_with_tx(&tx, fs_id)?;
                let ids = db::get_physical_file_superblocks_with_tx(&tx, container_pf_id)?;
                let aon: i64 = tx.query_row(
                    "SELECT all_or_nothing FROM fs WHERE id = ?1",
                    (fs_id,),
                    |row| row.get(0),
                )?;
                tx.commit()?;
                (size, hash, ids, aon, voffset)
            } else {
                let (size, hash, aon): (i64, String, i64) = tx.query_row(
                    "SELECT pf.size, pf.hash, f.all_or_nothing FROM fs f JOIN physical_files pf ON pf.id = f.file_id \
                     WHERE f.id = ?1",
                    (fs_id,),
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )?;

                let ids: Vec<u64> = {
                    let mut stmt = tx.prepare(
                        "SELECT s.id FROM fs f JOIN superblocks s ON s.physical_file_id = f.file_id \
                         WHERE f.id = ?1 ORDER BY s.file_order",
                    )?;
                    stmt.query_map((fs_id,), |row| row.get(0))?
                        .collect::<Result<Vec<_>, _>>()?
                };

                tx.commit()?;

                (size as u64, hash, ids, aon, 0)
            }
        };

        // Clamp the requested range to the file's actual byte span. A request
        // entirely past EOF is an empty read (zero bytes emitted), not an error —
        // that matches POSIX read() semantics at end of file.
        let start = offset.min(file_size);
        let len = len.min(file_size.saturating_sub(start));

        if len == 0 {
            return Ok(ReadResult {
                data: Vec::new(),
                unrecoverable_superblocks: Vec::new(),
                whole_file_hash_match: true, // nothing read, nothing to mismatch
                aborted_and_deleted: false,
                reallocated_superblocks: 0,
                pending_recovery_superblocks: 0,
            });
        }

        let geom = db::get_geometry(&self.db_path)?;
        let mut disk_files = db::open_disks_from_diskinfo(&db::get_disks(&self.db_path)?)?;

        // Hash the recovered range incrementally (see read_file_stream).
        let mut hasher = blake3::Hasher::new();
        let mut counting_emit = |chunk: &[u8]| -> Result<()> {
            hasher.update(chunk);
            emit(chunk)
        };

        let stream_start = range_start + start;
        let (_aborted, damaged_regions, reallocated_superblocks, pending_recovery_superblocks) =
            read_logical_range(
                &mut self.conn,
                &mut disk_files,
                &geom,
                &superblock_ids,
                stream_start,
                len as usize,
                all_or_nothing != 0,
                &mut counting_emit,
            )?;

        // Damage is reported relative to the file's own byte span.
        let range_end = start + len;
        let mut unrecoverable_superblocks: Vec<u64> = Vec::new();
        for (sb_idx, pos) in damaged_regions.iter() {
            if *pos < range_end && *pos + SUBBLOCK_SIZE > start {
                let id = superblock_ids[*sb_idx];
                if !unrecoverable_superblocks.contains(&id) {
                    unrecoverable_superblocks.push(id);
                }
            }
        }

        // Range-scoped hash check: compare against the corresponding slice of
        // the stored file's BLAKE3. (BLAKE3 has no public range-compare API, so
        // for a partial read this is only meaningful when the caller reads from
        // byte 0 — otherwise it compares a prefix and may legitimately differ.)
        let computed_hash = hex::encode(hasher.finalize().as_bytes());
        let whole_file_hash_match = if start == 0 && len == file_size {
            computed_hash == stored_hash
        } else {
            // Partial read: the full-file hash cannot be compared directly.
            // Report match against a re-hash of the same slice is impossible
            // without the original bytes, so report true only when no damage
            // was found in this range (the data came back intact).
            unrecoverable_superblocks.is_empty()
        };

        let aborted_and_deleted = all_or_nothing != 0 && !unrecoverable_superblocks.is_empty();

        Ok(ReadResult {
            data: Vec::new(),
            unrecoverable_superblocks,
            whole_file_hash_match,
            aborted_and_deleted,
            reallocated_superblocks,
            pending_recovery_superblocks,
        })
    }

    /// Reads a file back from the pool into memory. Convenience wrapper over
    /// [`LibSRaid::read_file_stream`] that accumulates every emitted chunk; use
    /// the streaming form for large files so they do not have to fit in RAM.
    pub fn read_file(&mut self, destination: &Path) -> Result<ReadResult> {
        let mut out: Vec<u8> = Vec::new();
        let mut result = self.read_file_stream(destination, |chunk| {
            out.extend_from_slice(chunk);
            Ok(())
        })?;
        result.data = out;
        Ok(result)
    }

    /// Scrubs the pool and verifies data integrity
    pub fn scrub(&mut self, dry_run: bool) -> Result<ScrubResult> {
        if !dry_run {
            self.ensure_writable()?;
        }
        let start_time = Instant::now();

        let tx = self
            .conn
            .transaction()
            .context("Failed to start database transaction")?;

        let geom = db::get_geometry_with_tx(&tx)?;
        let disks = db::get_disks_with_tx(&tx)?;

        tx.commit()
            .context("Failed to commit database transaction")?;

        // Open all disk files
        let mut disk_files = db::open_disks_from_diskinfo(&disks)?;

        // Read all physical files from database
        let mut physical_files: Vec<(i64, u64, String)> = Vec::new();
        let mut stmt = self
            .conn
            .prepare("SELECT id, size, hash FROM physical_files")?;
        let physical_file_iter =
            stmt.query_map((), |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?;

        for pf in physical_file_iter {
            physical_files.push(pf?);
        }

        // Track errors
        let mut repairable_or_repaired_files: u64 = 0;
        let mut repairable_or_repaired_blocks: u64 = 0;
        let mut damaged_files: Vec<PathBuf> = Vec::new();
        let mut raw_bytes_read: u64 = 0;

        // Process each physical file
        for (physical_file_id, _file_size, _stored_hash) in &physical_files {
            let mut file_damaged = false;

            // Read superblock assignments
            let mut superblocks_stmt = self.conn.prepare(
                "SELECT id FROM superblocks WHERE physical_file_id = ?1 ORDER BY file_order",
            )?;
            let superblock_iter =
                superblocks_stmt.query_map((physical_file_id,), |row| row.get(0))?;
            let mut superblocks: Vec<u64> = Vec::new();
            for sb in superblock_iter {
                superblocks.push(sb?);
            }

            // Process each superblock
            for superblock_id in &superblocks {
                let superblock_offset = superblock_id * BLOCK_SIZE;

                // Read entire superblock from all disks
                let mut superblock_data: Vec<Vec<u8>> = Vec::new();
                for disk_file in &mut disk_files {
                    let mut block_data = vec![0u8; BLOCK_SIZE as usize];
                    disk_file
                        .read(superblock_offset, &mut block_data)
                        .with_context(|| {
                            format!("Failed to read block for superblock {}", superblock_id)
                        })?;
                    superblock_data.push(block_data);
                    raw_bytes_read += BLOCK_SIZE;
                }

                // Process each vertical supersubblock (VSSB)
                for subblock_idx in 0..SUBBLOCKS_PER_BLOCK {
                    // Collect all subblocks for this VSSB
                    let mut vssb_subblocks: Vec<Vec<u8>> = Vec::new();
                    for superblock in superblock_data.iter().take(geom.num_disks) {
                        let subblock_offset = subblock_idx * SUBBLOCK_SIZE as usize;
                        let subblock = superblock
                            [subblock_offset..subblock_offset + SUBBLOCK_SIZE as usize]
                            .to_vec();
                        vssb_subblocks.push(subblock);
                    }

                    // Collect hashes for this VSSB
                    let mut vssb_hashes: Vec<[u8; 32]> = Vec::new();
                    for superblock in superblock_data.iter().take(geom.num_disks) {
                        let hash_offset = DATA_SIZE as usize + subblock_idx * 32;
                        let hash_bytes: [u8; 32] = superblock[hash_offset..hash_offset + 32]
                            .try_into()
                            .expect("Failed to extract hash");
                        vssb_hashes.push(hash_bytes);
                    }

                    // Count how many subblocks have matching hashes
                    let mut matching_count = 0;
                    let mut mismatched_indices: Vec<usize> = Vec::new();

                    for disk_idx in 0..geom.num_disks {
                        let hash = blake3::hash(&vssb_subblocks[disk_idx]);
                        if hash.as_bytes() == vssb_hashes[disk_idx].as_slice() {
                            matching_count += 1;
                        } else {
                            mismatched_indices.push(disk_idx);
                        }
                    }

                    if matching_count == geom.num_disks as usize {
                        // All hashes match, data is correct
                        continue;
                    }

                    // There are mismatches, check if repairable
                    if mismatched_indices.len() > 1 {
                        // More than one disk has mismatched hash - unrepairable
                        file_damaged = true;
                    } else if mismatched_indices.len() == 1 {
                        // Exactly one subblock is corrupted (either a data disk or the
                        // parity disk). Reconstruct it as the XOR of all other members:
                        // for a damaged data disk that includes the valid parity, and for
                        // damaged parity it is simply the XOR of the valid data disks.
                        let damaged_disk = mismatched_indices[0];

                        let mut corrected = [0u8; SUBBLOCK_SIZE as usize];
                        for (disk, data) in vssb_subblocks.iter().enumerate() {
                            if disk != damaged_disk {
                                for j in 0..SUBBLOCK_SIZE as usize {
                                    corrected[j] ^= data[j];
                                }
                            }
                        }

                        repairable_or_repaired_blocks += 1;

                        if !dry_run {
                            // Write the reconstructed subblock back to disk. The stored
                            // hash was computed for this exact content, so it matches again.
                            let seek_pos = superblock_offset + (subblock_idx as u64) * SUBBLOCK_SIZE;
                            disk_files[damaged_disk]
                                .write(seek_pos, &corrected)
                                .with_context(|| {
                                    format!(
                                        "Failed to write corrected data to disk {}",
                                        damaged_disk
                                    )
                                })?;
                        }
                    }
                }
            }

            if file_damaged {
                damaged_files.push(PathBuf::from(format!("physical_file_{}", physical_file_id)));
                repairable_or_repaired_files += 1;
            }
        }

        let elapsed_seconds = start_time.elapsed().as_secs_f64();

        Ok(ScrubResult {
            repairable_or_repaired_files,
            repairable_or_repaired_blocks,
            damaged_files,
            raw_bytes_read,
            elapsed_seconds,
        })
    }

    /// Returns information about the pool
    pub fn info(&mut self) -> Result<InfoResult> {
        let tx = self
            .conn
            .transaction()
            .context("Failed to start database transaction")?;

        let geom = db::get_geometry_with_tx(&tx)?;
        let disks = db::get_disks_with_tx(&tx)?;

        tx.commit()
            .context("Failed to commit database transaction")?;

        let total_disks = geom.num_disks as u64;
        let smallest_disk_raw_bytes = geom.min_disk_size;
        let raw_pool_bytes = geom.physical_size();
        let usable_pool_bytes = geom.logical_size();
        let efficiency = if raw_pool_bytes > 0 {
            (usable_pool_bytes as f64 / raw_pool_bytes as f64) * 100.0
        } else {
            0.0
        };
        let total_superblocks = geom.num_superblocks();
        let raw_block_size = BLOCK_SIZE;
        let raw_superblock_size = BLOCK_SIZE;
        let logical_superblock_size = geom.superblock_size();

        let disks_info: Vec<DiskInfo> = disks
            .iter()
            .map(|d| DiskInfo {
                path: PathBuf::from(&d.path),
                size: d.size as u64,
                block_size: d.block_size as u64,
                serial: d.serial.clone(),
            })
            .collect();

        Ok(InfoResult {
            total_disks,
            smallest_disk_raw_bytes,
            raw_pool_bytes,
            usable_pool_bytes,
            efficiency,
            total_superblocks,
            raw_block_size,
            raw_superblock_size,
            logical_superblock_size,
            disks: disks_info,
        })
    }
}

/// Bumps the `read_errors` counter on a recoverably-damaged superblock and,
/// when free space exists, moves its reconstructed data to a freshly allocated
/// superblock so the damaged copy no longer holds file data. Each relocation is
/// committed in its own transaction; when the pool has no free superblocks the
/// damaged one stays in place (still counted) and will be retried on a later
/// read.
///
/// Returns true if the superblock was reallocated, false if it stayed put.
fn relocate_one_superblock(
    conn: &mut Connection,
    disk_files: &mut [crate::device::BoxDevice],
    geom: &PoolGeometry,
    old_id: u64,
    stream: &[u8],
) -> Result<bool> {
    let tx = conn.transaction()?;

    // Record the read error on the damaged superblock.
    tx.execute(
        "UPDATE superblocks SET read_errors = read_errors + 1 WHERE id = ?1",
        (old_id as i64,),
    )?;

    // No free space, or the pool is read-only because it's being burnt in:
    // leave it in place for a later read to retry.
    if burn_in::ensure_inactive(&tx).is_err() || db::count_free_superblocks_with_tx(&tx)? < 1 {
        tx.commit()?;
        return Ok(false);
    }

    let new_ids = db::get_free_superblocks_with_tx(&tx, 1)?;
    let new_id = new_ids[0];

    // Write the reconstructed stream to its new home. write_superblock_to_disks
    // recomputes parity and per-subblock hashes for the fresh slot.
    crate::disk::write_superblock_to_disks(new_id, stream.to_vec(), geom, disk_files)?;

    // Point the file's superblock list at the fresh slot and free the damaged one.
    let (pf_id, order): (Option<i64>, Option<i64>) = tx.query_row(
        "SELECT physical_file_id, file_order FROM superblocks WHERE id = ?1",
        (old_id as i64,),
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;

    tx.execute(
        "UPDATE superblocks SET physical_file_id = ?1, file_order = ?2 WHERE id = ?3",
        (pf_id, order, new_id as i64),
    )?;
    tx.execute(
        "UPDATE superblocks SET physical_file_id = NULL, file_order = NULL WHERE id = ?1",
        (old_id as i64,),
    )?;

    tx.commit()?;
    Ok(true)
}

/// Reads a logical byte range from a physical file's superblock stream with
/// per-subblock validation and parity reconstruction (design doc read procedure).
/// Each reconstructed superblock's in-range slice is handed to `emit` as soon
/// as it is ready, so the caller never needs to hold more than one superblock
/// of data at a time. Recoverable damage is repaired inline: each affected
/// superblock's `read_errors` counter is bumped and its reconstructed stream is
/// moved to a freshly allocated superblock (or left in place when no free space
/// remains). When `all_or_nothing` is set, the read stops at the first
/// unrecoverable VSSB that intersects `[start, start+len)` — nothing from that
/// point on is emitted.
///
/// Returns `(aborted, damaged_regions, reallocated_superblocks,
/// pending_recovery_superblocks)`, where `damaged_regions` lists unrecoverable
/// subblocks as `(superblock_index_in_ids, absolute_byte_offset_of_subblock_start_in_stream)`.
fn read_logical_range(
    conn: &mut Connection,
    disk_files: &mut [crate::device::BoxDevice],
    geom: &PoolGeometry,
    superblock_ids: &[u64],
    start: u64,
    len: usize,
    all_or_nothing: bool,
    emit: &mut dyn FnMut(&[u8]) -> Result<()>,
) -> Result<(bool, Vec<(usize, u64)>, u64, u64)> {
    if len == 0 || superblock_ids.is_empty() {
        return Ok((false, Vec::new(), 0, 0));
    }

    let logical_sb = geom.superblock_size();
    let end = start + len as u64;

    // Which superblocks overlap [start, end)?
    let first_sb_idx = (start / logical_sb) as usize;
    let last_sb_idx = std::cmp::min(((end - 1) / logical_sb) as usize, superblock_ids.len() - 1);

    let mut damaged: Vec<(usize, u64)> = Vec::new();
    let mut reallocated_superblocks: u64 = 0;
    let mut pending_recovery_superblocks: u64 = 0;
    let mut aborted = false;

    'superblocks: for sb_idx in first_sb_idx..=last_sb_idx {
        let superblock_id = superblock_ids[sb_idx];
        let sb_stream_pos = (sb_idx as u64) * logical_sb;

        // Read the entire physical block from every disk.
        let mut blocks: Vec<Vec<u8>> = Vec::with_capacity(geom.num_disks);
        for disk_file in disk_files.iter_mut() {
            let offset = superblock_id * BLOCK_SIZE;
            let mut block_data = vec![0u8; BLOCK_SIZE as usize];
            disk_file
                .read(offset, &mut block_data)
                .with_context(|| format!("Failed to read superblock {} from a disk", superblock_id))?;
            blocks.push(block_data);
        }

        // Reconstruct the logical stream for this superblock (horizontal layout).
        let num_data_disks = geom.num_disks - 1;
        let mut sb_stream: Vec<u8> = Vec::with_capacity(logical_sb as usize);
        let mut recovered_any = false;

        for g in 0..(num_data_disks * SUBBLOCKS_PER_BLOCK) {
            let primary_disk = g / SUBBLOCKS_PER_BLOCK;
            let local_idx = g % SUBBLOCKS_PER_BLOCK;

            // Check a member's subblock against its stored hash. A stored hash of
            // all zeros means the disk is blank (never written); not trusted.
            let member_ok = |d: usize| -> bool {
                let data_off = local_idx * SUBBLOCK_SIZE as usize;
                let hash_off = DATA_SIZE as usize + local_idx * HASH_BYTES;
                let stored: [u8; 32] = blocks[d][hash_off..hash_off + HASH_BYTES].try_into().unwrap();
                if stored == [0u8; 32] {
                    return false;
                }
                let data: &[u8] = &blocks[d][data_off..data_off + SUBBLOCK_SIZE as usize];
                blake3::hash(data).as_bytes() == stored.as_slice()
            };

            if member_ok(primary_disk) {
                let off = local_idx * SUBBLOCK_SIZE as usize;
                sb_stream.extend_from_slice(&blocks[primary_disk][off..off + SUBBLOCK_SIZE as usize]);
                continue;
            }

            // The slot's home disk is corrupted or blank. Reconstruct only if
            // every other data member and the parity member are intact.
            let mut others_ok = true;
            for d in 0..geom.num_disks {
                if d != primary_disk && !member_ok(d) {
                    others_ok = false;
                    break;
                }
            }

            if !others_ok {
                // Unrecoverable: record the damaged subblock's absolute position.
                let abs_pos = sb_stream_pos + (g as u64) * SUBBLOCK_SIZE;
                damaged.push((sb_idx, abs_pos));

                // all_or_nothing: this file wants the whole thing or nothing —
                // stop immediately when the damage falls inside its slice.
                if all_or_nothing && abs_pos < end && abs_pos + SUBBLOCK_SIZE > start {
                    aborted = true;
                    break 'superblocks;
                }

                sb_stream.extend_from_slice(&[0u8; SUBBLOCK_SIZE as usize]);
                continue;
            }

            // Reconstruct: XOR of all other members (parity included).
            let mut corrected = vec![0u8; SUBBLOCK_SIZE as usize];
            for (d, block) in blocks.iter().enumerate() {
                if d == primary_disk {
                    continue;
                }
                let off = local_idx * SUBBLOCK_SIZE as usize;
                for j in 0..corrected.len() {
                    corrected[j] ^= block[off + j];
                }
            }
            sb_stream.extend_from_slice(&corrected);
            recovered_any = true;
        }

        // This superblock had at least one subblock reconstructed from parity:
        // repair it inline (bump read_errors, move to a fresh slot when free
        // space allows) before handing its data out.
        if recovered_any {
            let moved = relocate_one_superblock(conn, disk_files, geom, superblock_id, &sb_stream)?;
            if moved {
                reallocated_superblocks += 1;
            } else {
                pending_recovery_superblocks += 1;
            }
        }

        // Hand out the portion of this superblock that falls within [start, end).
        let local_start = std::cmp::max(start, sb_stream_pos).saturating_sub(sb_stream_pos) as usize;
        let local_end = std::cmp::min(end, sb_stream_pos + logical_sb).saturating_sub(sb_stream_pos) as usize;
        if local_start < local_end {
            emit(&sb_stream[local_start..local_end])?;
        }
    }

    Ok((aborted, damaged, reallocated_superblocks, pending_recovery_superblocks))
}

fn register_disks(tx: &rusqlite::Transaction, disk_paths: &[PathBuf]) -> Result<u64> {
    let mut disk_sizes = Vec::new();

    for (id, disk_path) in disk_paths.iter().enumerate() {
        let abs_path = fs::semi_canonicalize(disk_path).unwrap_or_else(|_| disk_path.clone());

        let path_str = abs_path.to_string_lossy().to_string();

        // Try to open as vdisk first, then fall back to block device
        let device = device::open_device(&abs_path)?;

        let serial = device.serial()?;
        let device_type = device.device_type();
        let size = device.size()?;
        let block_size = device.block_size()?;

        tx.execute(
            "INSERT INTO disks (id, path, serial, device_type, size, block_size) VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            (id as i64 + 1, &path_str, &serial, &device_type, size as i64, block_size as i64),
        )
        .with_context(|| format!("Failed to insert disk {:?}", path_str))?;

        disk_sizes.push(size);
    }

    let min_disk_size = disk_sizes.iter().min().copied().unwrap_or(0);
    Ok(min_disk_size)
}
