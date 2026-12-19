use crate::{
    device::{Device, open_device},
    pool::PoolGeometry,
    utils,
};
use anyhow::{Context, Result};
use rusqlite::{Connection, Transaction};
use std::collections::HashSet;
use std::path::{Path, PathBuf};

#[allow(dead_code)]
const BLOCK_SIZE: u64 = 516 * 1024; // 516 KiB

/// A superblock that has accumulated this many read errors is retired from
/// allocation: it no longer counts as free space. The counter is a property of
/// the slot, so freeing the slot (releasing its file) does NOT reset it — new
/// data must not be written onto a sector with a history of read failures.
pub(crate) const MAX_READ_ERRORS: i64 = 5;

#[allow(dead_code)]
pub struct DiskInfo {
    pub id: i64,
    pub path: PathBuf,
    pub serial: Option<String>,
    pub device_type: String,
    pub size: i64,
    pub block_size: i64,
}

/// Fails if the pool is being burnt in, during which it is read-only. Every
/// function in this module that allocates superblocks or changes the file tree
/// calls this, so callers that bypass `LibSRaid` and work on transactions
/// directly are covered too. Burn-in state is kept in the database, so this
/// also holds across processes.
pub fn ensure_writable_with_tx(tx: &Transaction) -> Result<()> {
    crate::burn_in::ensure_inactive(tx)
}

/// Returns the IDs of free superblocks without modifying the database.
/// Returns an error if there are not enough free superblocks available.
pub fn get_free_superblocks_with_tx(tx: &Transaction, required: i64) -> Result<Vec<u64>> {
    ensure_writable_with_tx(tx)?;
    // Get the IDs of free superblocks
    let mut superblock_ids = Vec::with_capacity(required as usize);
    let mut stmt =
        tx.prepare("SELECT id FROM superblocks WHERE physical_file_id IS NULL AND read_errors < ?1 ORDER BY read_errors ASC, id ASC LIMIT ?2")?;
    let superblock_iter = stmt.query_map((MAX_READ_ERRORS, required), |row| row.get(0))?;

    for superblock_id in superblock_iter {
        superblock_ids.push(superblock_id?);
    }

    let available = superblock_ids.len() as i64;
    if available < required {
        return Err(anyhow::anyhow!(
            "Not enough free superblocks. Required: {}, Available: {}",
            required,
            available
        ));
    }

    Ok(superblock_ids)
}

/// Returns the IDs of free superblocks, skipping any whose ID is present in
/// `excluded`. Unlike [`get_free_superblocks_with_tx`], the SELECT has no
/// LIMIT: it returns every free superblock (ordered by `read_errors`, then
/// `id`) and the excluded set is applied progressively as the rows are read,
/// so a reserved superblock only removes itself from contention rather than
/// poisoning the whole selection (which would happen if the lowest IDs were
/// reserved and then filtered out after a LIMIT). Returns an error if fewer
/// than `required` non-excluded free superblocks exist.
pub fn get_free_superblocks_except_with_tx(
    tx: &Transaction,
    required: i64,
    excluded: &HashSet<u64>,
) -> Result<Vec<u64>> {
    ensure_writable_with_tx(tx)?;
    let mut superblock_ids = Vec::with_capacity(required as usize);
    let mut stmt = tx.prepare(
        "SELECT id FROM superblocks WHERE physical_file_id IS NULL AND read_errors < ?1 ORDER BY read_errors ASC, id ASC",
    )?;
    let superblock_iter = stmt.query_map((MAX_READ_ERRORS,), |row| row.get(0))?;

    for superblock_id in superblock_iter {
        let id = superblock_id?;
        if excluded.contains(&id) {
            continue;
        }
        superblock_ids.push(id);
        if superblock_ids.len() as i64 >= required {
            break;
        }
    }

    let available = superblock_ids.len() as i64;
    if available < required {
        return Err(anyhow::anyhow!(
            "Not enough free superblocks. Required: {}, Available: {}",
            required,
            available
        ));
    }

    Ok(superblock_ids)
}

/// Returns the number of free superblocks: unassigned to any physical file and
/// not retired (`read_errors < MAX_READ_ERRORS`). This is the single source of
/// truth for "how much space is available" — every capacity check must use it.
pub fn count_free_superblocks_with_tx(tx: &Transaction) -> Result<i64> {
    let mut stmt = tx.prepare("SELECT COUNT(*) FROM superblocks WHERE physical_file_id IS NULL AND read_errors < ?1")?;
    Ok(stmt.query_row([MAX_READ_ERRORS], |row| row.get(0))?)
}

/// Returns the number of files in the pool (fs entries that are not directories
/// and reference a file record).
pub fn count_files_with_tx(tx: &Transaction) -> Result<i64> {
    let mut stmt = tx.prepare("SELECT COUNT(*) FROM fs WHERE is_dir = 0 AND file_id IS NOT NULL")?;
    Ok(stmt.query_row([], |row| row.get(0))?)
}

/// Returns the total stored bytes across all physical files. Virtual slices are
/// already counted inside their container's size, so summing `physical_files`
/// alone is exact.
pub fn sum_stored_bytes_with_tx(tx: &Transaction) -> Result<i64> {
    let mut stmt = tx.prepare("SELECT COALESCE(SUM(size), 0) FROM physical_files")?;
    Ok(stmt.query_row([], |row| row.get(0))?)
}

/// Returns the number of superblocks currently assigned to a physical file.
pub fn count_allocated_superblocks_with_tx(tx: &Transaction) -> Result<i64> {
    let mut stmt = tx.prepare("SELECT COUNT(DISTINCT id) FROM superblocks WHERE physical_file_id IS NOT NULL")?;
    Ok(stmt.query_row([], |row| row.get(0))?)
}

/// Number of retired superblocks — slots whose `read_errors` has reached the
/// [`MAX_READ_ERRORS`] threshold and which are therefore excluded from
/// allocation (the exact complement of [`count_free_superblocks_with_tx`]).
pub fn count_retired_superblocks_with_tx(tx: &Transaction) -> Result<i64> {
    let mut stmt = tx.prepare("SELECT COUNT(*) FROM superblocks WHERE read_errors >= ?1")?;
    Ok(stmt.query_row([MAX_READ_ERRORS], |row| row.get(0))?)
}

fn string_to_path(s: String) -> PathBuf {
    s.into()
}

pub fn get_disks_with_tx(tx: &Transaction) -> Result<Vec<DiskInfo>> {
    let mut stmt = tx
        .prepare("SELECT id, path, serial, device_type, size, block_size FROM disks ORDER BY id")?;
    let disks = stmt
        .query_map((), |row| {
            Ok(DiskInfo {
                id: row.get(0)?,
                path: string_to_path(row.get(1)?),
                serial: row.get(2)?,
                device_type: row.get(3)?,
                size: row.get(4)?,
                block_size: row.get(5)?,
            })
        })?
        .collect::<Result<Vec<_>, rusqlite::Error>>()?;

    Ok(disks)
}

pub fn open_disks_from_diskinfo(di: &[DiskInfo]) -> Result<Vec<Box<dyn Device>>> {
    let ret = di
        .iter()
        .map(|di| {
            open_device(&di.path)
                .with_context(|| format!("Failed to open disk file {}", di.path.display()))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(ret)
}

pub fn open_disks_with_tx(tx: &Transaction) -> Result<Vec<Box<dyn Device>>> {
    open_disks_from_diskinfo(&get_disks_with_tx(tx)?)
}

#[allow(dead_code)]
pub fn get_disks(db_path: &Path) -> Result<Vec<DiskInfo>> {
    if !db_path.exists() {
        return Err(anyhow::anyhow!(
            "Database file {:?} does not exist",
            db_path
        ));
    }
    let mut conn = Connection::open(db_path)
        .with_context(|| format!("Failed to open database at {:?}", db_path))?;
    get_disks_with_tx(&conn.transaction()?)
}

#[allow(dead_code)]
pub fn get_geometry(db_path: &Path) -> Result<PoolGeometry> {
    let mut conn = Connection::open(db_path)
        .with_context(|| format!("Failed to open database at {:?}", db_path))?;
    get_geometry_with_tx(&conn.transaction()?)
}

pub fn get_geometry_with_tx(tx: &Transaction) -> Result<PoolGeometry> {
    let disks = get_disks_with_tx(tx)?;
    if disks.is_empty() {
        return Err(anyhow::anyhow!("No disks registered in the pool."));
    }

    let num_disks = disks.len();
    let min_disk_size = disks.iter().map(|d| d.size as u64).min().unwrap_or(0);

    Ok(PoolGeometry::new(num_disks, min_disk_size))
}

/// Checks if there's enough space in the pool for the given file sizes.
/// Returns true if there are enough free superblocks, false otherwise.
///
/// # Arguments
/// * `tx` - Database transaction
/// * `file_sizes` - Slice of file sizes in bytes
pub fn has_enough_space_for_sizes_with_tx(tx: &Transaction, file_sizes: &[u64]) -> Result<bool> {
    let geom = get_geometry_with_tx(tx)?;

    let superblock_size = geom.superblock_size();

    if superblock_size == 0 {
        return Err(anyhow::anyhow!(
            "Invalid pool geometry: logical block size is zero"
        ));
    }

    // Calculate superblocks needed for each file individually, then sum
    let required_superblocks: u64 = file_sizes
        .iter()
        .map(|size| size.div_ceil(superblock_size))
        .sum();

    Ok(count_free_superblocks_with_tx(tx)? >= required_superblocks as i64)
}

pub fn get_file_id_with_tx(tx: &Transaction, dst_path: &[&str]) -> Result<Option<i64>> {
    // Get the root directory ID
    let root_id: i64 = tx.query_row("SELECT root FROM fs_root", [], |row| row.get(0))?;

    // Traverse the directory tree to find the parent directory of the file
    let mut current_id = root_id;
    for component in dst_path.iter().take(dst_path.len() - 1) {
        let parent_id: i64 = match tx.query_row(
            "SELECT id, is_dir FROM fs WHERE parent = ?1 AND name = ?2",
            (current_id, *component),
            |row| Ok((row.get(0)?, row.get(1)?)),
        ) {
            Ok((_, 0)) => {
                return Err(anyhow::anyhow!(
                    "Cannot access '{}': a file with the same name already exists",
                    *component
                ));
            }
            Ok((id, _)) => id,
            Err(_) => return Ok(None),
        };
        current_id = parent_id;
    }

    // Check if the file exists in the parent directory
    let file_name = dst_path[dst_path.len() - 1];
    let (id, is_dir): (i64, bool) = match tx.query_row(
        "SELECT id, is_dir FROM fs WHERE parent = ?1 AND name = ?2",
        (current_id, file_name),
        |row| Ok((row.get(0)?, row.get(1)?)),
    ) {
        Ok(result) => result,
        Err(rusqlite::Error::QueryReturnedNoRows) => return Ok(None),
        Err(err) => return Err(anyhow::anyhow!("Database query error: {}", err)),
    };

    // A directory at this path is NOT a file: report it as absent. Callers
    // (file_exists_with_tx, upload validation, delete) all treat the result
    // as "is there a FILE here", so an existing directory must be Ok(None),
    // not an error — otherwise uploading into an existing directory fails.
    if is_dir {
        Ok(None)
    } else {
        Ok(Some(id))
    }
}

/// Checks if a file with the given path exists in the database's filesystem.
/// A directory at this path is NOT a file: it reports false (see
/// `get_file_id_with_tx`). Use `is_dir_with_tx` to distinguish "absent" from
/// "exists as a directory".
pub fn file_exists_with_tx(tx: &Transaction, dst_path: &[&str]) -> Result<bool> {
    Ok(get_file_id_with_tx(tx, dst_path)?.is_some())
}

/// Checks if the path exists in the database's filesystem AS A DIRECTORY.
/// Returns false for both "absent" and "exists as a file".
pub fn is_dir_with_tx(tx: &Transaction, dst_path: &[&str]) -> Result<bool> {
    let root_id: i64 = tx.query_row("SELECT root FROM fs_root", [], |row| row.get(0))?;

    let mut current_id = root_id;
    for component in dst_path.iter() {
        match tx.query_row(
            "SELECT id, is_dir FROM fs WHERE parent = ?1 AND name = ?2",
            (current_id, *component),
            |row| Ok((row.get(0)?, row.get(1)?)),
        ) {
            Ok((id, 1)) => current_id = id,
            _ => return Ok(false), // absent or a file: not a directory path
        }
    }

    Ok(true)
}

/// Checks if a file with the given path exists in the database's filesystem.
/// path_components is a vector of directory/file names representing the path.
pub fn file_exists(conn: &mut Connection, dst_path: &[&str]) -> Result<bool> {
    let tx = conn.transaction()?;
    file_exists_with_tx(&tx, dst_path)
}

/// Adds a new physical file record and returns its ID.
fn add_physical_file(tx: &rusqlite::Transaction, size: u64, hash: &str) -> Result<i64> {
    tx.execute(
        "INSERT INTO physical_files (size, hash) VALUES (?1, ?2)",
        (size as i64, hash),
    )?;

    Ok(tx.last_insert_rowid())
}

/// Updates superblocks with physical_file_id and file_order.
fn assign_superblocks(
    tx: &rusqlite::Transaction,
    physical_file_id: i64,
    superblock_ids: &[u64],
) -> Result<()> {
    for (order, &superblock_id) in superblock_ids.iter().enumerate() {
        tx.execute(
            "UPDATE superblocks SET physical_file_id = ?1, file_order = ?2 WHERE id = ?3",
            (physical_file_id, order as i64, superblock_id as i64),
        )?;
    }
    Ok(())
}

/// Creates intermediate directories in the filesystem and returns the parent ID.
pub fn ensure_path(tx: &rusqlite::Transaction, path: &[&str]) -> Result<i64> {
    ensure_writable_with_tx(tx)?;
    // Get the root directory ID
    let root_id: i64 = tx.query_row("SELECT root FROM fs_root", [], |row| row.get(0))?;

    let mut current_id = root_id;

    // Create intermediate directories if they don't exist
    for component in path.iter().take(path.len() - 1) {
        let parent_id = match tx.query_row(
            "SELECT id, is_dir FROM fs WHERE parent = ?1 AND name = ?2",
            (current_id, *component),
            |row| Ok((row.get(0)?, row.get(1)?)),
        ) {
            Ok((_, 0)) => {
                return Err(anyhow::anyhow!(
                    "Cannot create directory '{}': a file with the same name already exists",
                    *component
                ));
            }
            Ok((id, _)) => id,
            Err(_) => {
                // Entry doesn't exist, create directory
                tx.execute(
                    "INSERT INTO fs (name, parent, is_dir, is_virtual) VALUES (?1, ?2, 1, 0)",
                    (*component, current_id),
                )?;
                tx.last_insert_rowid()
            }
        };
        current_id = parent_id;
    }

    Ok(current_id)
}

/// Creates an empty directory at the given path in the pool's filesystem tree,
/// creating any missing intermediate directories along the way. Returns true if
/// the directory was created and false if it already existed as a directory.
/// Errors if the final component exists as a file.
pub fn create_directory_with_tx(tx: &Transaction, dst_path: &[&str]) -> Result<bool> {
    let name = dst_path[dst_path.len() - 1];

    // Ensure all intermediate directories exist. `ensure_path` treats the last
    // component of its argument as the entry to be inserted by the caller, so
    // pass the full path: it creates every directory above `name` and returns
    // the ID of the parent directory.
    let parent_id = ensure_path(tx, dst_path)?;

    match tx.query_row(
        "SELECT id, is_dir FROM fs WHERE parent = ?1 AND name = ?2",
        (parent_id, name),
        |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)),
    ) {
        Ok((_, 1)) => Ok(false), // already exists as a directory
        Ok((_, _)) => Err(anyhow::anyhow!(
            "Cannot create directory '{}': a file with the same name already exists",
            utils::join_path(dst_path).display()
        )),
        Err(rusqlite::Error::QueryReturnedNoRows) => {
            tx.execute(
                "INSERT INTO fs (name, parent, is_dir, is_virtual) VALUES (?1, ?2, 1, 0)",
                (name, parent_id),
            )?;
            Ok(true)
        }
        Err(err) => Err(anyhow::anyhow!("Database query error: {}", err)),
    }
}

/// Adds a virtual file record — a slice of an existing container physical
/// file — and returns its `virtual_files` row ID. That ID is the value to
/// store in `fs.file_id` for the corresponding fs entry (with `is_virtual=1`).
pub fn add_virtual_file_with_tx(
    tx: &Transaction,
    container_pf_id: i64,
    offset: u64,
    size: u64,
    hash: &str,
) -> Result<i64> {
    tx.execute(
        "INSERT INTO virtual_files (physical_file_id, offset, size, hash) VALUES (?1, ?2, ?3, ?4)",
        (container_pf_id, offset as i64, size as i64, hash),
    )?;

    Ok(tx.last_insert_rowid())
}

/// Returns the placement of a virtual file (an fs entry with `is_virtual=1`):
/// its container physical-file ID, byte offset and size within the container's
/// logical stream, and the whole-file BLAKE3 hash.
pub fn get_virtual_placement_with_tx(
    tx: &Transaction,
    fs_id: i64,
) -> Result<(i64, u64, u64, String)> {
    let (container_pf_id, offset, size, hash): (i64, i64, i64, String) = tx.query_row(
        "SELECT vf.physical_file_id, vf.offset, vf.size, vf.hash \
         FROM fs f JOIN virtual_files vf ON vf.id = f.file_id WHERE f.id = ?1",
        (fs_id,),
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
    )?;

    Ok((container_pf_id, offset as u64, size as u64, hash))
}

/// Returns the size (bytes) of an fs entry's data, whether it is a physical
/// file or a virtual slice.
pub fn get_file_size_with_tx(tx: &Transaction, fs_id: i64) -> Result<u64> {
    let is_virtual: i64 = tx.query_row(
        "SELECT COALESCE(is_virtual, 0) FROM fs WHERE id = ?1",
        (fs_id,),
        |row| row.get(0),
    )?;

    if is_virtual != 0 {
        let size: i64 = tx.query_row(
            "SELECT size FROM virtual_files WHERE id = (SELECT file_id FROM fs WHERE id = ?1)",
            (fs_id,),
            |row| row.get(0),
        )?;
        Ok(size as u64)
    } else {
        let size: i64 = tx.query_row(
            "SELECT pf.size FROM fs f JOIN physical_files pf ON pf.id = f.file_id WHERE f.id = ?1",
            (fs_id,),
            |row| row.get(0),
        )?;
        Ok(size as u64)
    }
}

/// Returns the superblock IDs assigned to a physical file, in file order.
pub fn get_physical_file_superblocks_with_tx(tx: &Transaction, pf_id: i64) -> Result<Vec<u64>> {
    let mut stmt = tx.prepare(
        "SELECT id FROM superblocks WHERE physical_file_id = ?1 ORDER BY file_order",
    )?;
    let ids = stmt
        .query_map((pf_id,), |row| row.get::<_, i64>(0))?
        .collect::<Result<Vec<_>, _>>()?;

    Ok(ids.into_iter().map(|id| id as u64).collect())
}

pub fn commit_file_with_tx(
    tx: &Transaction,
    dst_path: &[&str],
    file_size: u64,
    file_hash: &str,
    allocated_ids: &[u64],
    all_or_nothing: i64,
) -> Result<()> {
    // Add physical file record
    let physical_file_id = add_physical_file(tx, file_size, file_hash)
        .context("Failed to add physical file record")?;

    // Assign superblocks to this file
    assign_superblocks(tx, physical_file_id, allocated_ids)
        .context("Failed to assign superblocks")?;

    // Create intermediate directories and add file entry
    let parent_id = ensure_path(tx, dst_path).context("Failed to ensure path")?;
    // The all_or_nothing value is a per-file configuration declared by the user
    // at add time: "I just want the whole file or none of it." Default 0
    // (graceful degradation).
    tx.execute(
        "INSERT INTO fs (name, parent, is_dir, is_virtual, file_id, all_or_nothing) VALUES (?1, ?2, 0, 0, ?3, ?4)",
        (&dst_path[dst_path.len() - 1], parent_id, physical_file_id, all_or_nothing),
    )?;

    Ok(())
}

fn delete_physical_file_with_tx(
    tx: &Transaction,
    file_id: i64,
    physical_file_id: i64,
) -> Result<()> {
    // Delete the file entry from fs
    tx.execute("DELETE FROM fs WHERE id = ?1", (file_id,))?;

    // Check if any OTHER files still reference this physical file. The column
    // `fs.file_id` holds the PHYSICAL file id, so count against that — NOT
    // against the just-deleted row's own `fs.id`. Comparing to the row id was a
    // latent bug: cleanup then depended on whether some surviving row happened
    // to have `file_id` equal to this row's numeric id (an ID coincidence), so
    // with many files physical records and their superblocks were sometimes
    // orphaned instead of freed.
    let ref_count: i64 = tx.query_row(
        "SELECT COUNT(*) FROM fs WHERE file_id = ?1",
        (physical_file_id,),
        |row| row.get(0),
    )?;

    if ref_count == 0 {
        // No other files reference this physical file, delete it
        tx.execute(
            "DELETE FROM physical_files WHERE id = ?1",
            (physical_file_id,),
        )?;

        // Reset all superblocks that were assigned to this file
        tx.execute(
            "UPDATE superblocks SET physical_file_id = NULL, file_order = NULL WHERE physical_file_id = ?1",
            (physical_file_id,),
        )?;
    }

    Ok(())
}

/// Deletes a VIRTUAL file from the pool: removes its fs entry and its
/// `virtual_files` row. The container physical file is shared with other
/// virtual files, so it (and its superblocks) is freed only when this was the
/// LAST virtual file referencing it. No data on disk is ever deleted — freeing
/// a container merely marks its superblocks as available for reuse.
pub fn delete_virtual_file_with_tx(tx: &Transaction, fs_id: i64) -> Result<()> {
    ensure_writable_with_tx(tx)?;
    let (vf_id, container_pf_id): (i64, i64) = tx.query_row(
        "SELECT vf.id, vf.physical_file_id \
         FROM fs f JOIN virtual_files vf ON vf.id = f.file_id WHERE f.id = ?1",
        (fs_id,),
        |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)),
    )?;

    // Remove the fs entry and its virtual_files record.
    tx.execute("DELETE FROM fs WHERE id = ?1", (fs_id,))?;
    tx.execute("DELETE FROM virtual_files WHERE id = ?1", (vf_id,))?;

    // Free the container only if no other virtual files still reference it.
    let ref_count: i64 = tx.query_row(
        "SELECT COUNT(*) FROM virtual_files WHERE physical_file_id = ?1",
        (container_pf_id,),
        |row| row.get(0),
    )?;

    if ref_count == 0 {
        tx.execute(
            "DELETE FROM physical_files WHERE id = ?1",
            (container_pf_id,),
        )?;
        tx.execute(
            "UPDATE superblocks SET physical_file_id = NULL, file_order = NULL WHERE physical_file_id = ?1",
            (container_pf_id,),
        )?;
    }

    Ok(())
}

/// Deletes a file from the pool. Physical files free their physical record and
/// superblocks when no other fs entry references them; virtual files remove
/// their slice and free the shared container only when it becomes empty (see
/// [`delete_virtual_file_with_tx`]).
pub fn delete_file_with_tx(tx: &Transaction, file_id: i64) -> Result<()> {
    ensure_writable_with_tx(tx)?;
    let (is_virtual, physical_file_id): (i64, Option<i64>) = tx.query_row(
        "SELECT is_virtual, file_id FROM fs WHERE id = ?1",
        (file_id,),
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;

    if is_virtual != 0 {
        delete_virtual_file_with_tx(tx, file_id)
    } else {
        let physical_file_id = physical_file_id
            .ok_or_else(|| anyhow::anyhow!("File {} has no physical file record", file_id))?;
        delete_physical_file_with_tx(tx, file_id, physical_file_id)
    }
}

/// Deletes a file from the pool by path. Physical files free their physical
/// record and superblocks when no longer referenced; virtual files remove
/// their slice (freeing the shared container only when it becomes empty).
#[allow(dead_code)]
pub fn delete_file(tx: &Transaction, path_components: &[&str]) -> Result<()> {
    let file_id = get_file_id_with_tx(tx, path_components).with_context(|| {
        format!(
            "Failed to find file at path {:?}",
            utils::join_path(path_components)
        )
    })?;

    let file_id = match file_id {
        Some(id) => id,
        None => {
            // File doesn't exist, nothing to delete
            return Ok(());
        }
    };

    delete_file_with_tx(tx, file_id)
}

/// Resolves a path to its directory row ID. Returns `Ok(None)` if the path does
/// not exist or exists as a file rather than a directory. An empty path resolves
/// to the pool root.
pub fn get_directory_id_with_tx(
    tx: &Transaction,
    dst_path: &[&str],
) -> Result<Option<i64>> {
    let root_id: i64 = tx.query_row("SELECT root FROM fs_root", [], |row| row.get(0))?;

    let mut current_id = root_id;
    for component in dst_path.iter() {
        match tx.query_row(
            "SELECT id, is_dir FROM fs WHERE parent = ?1 AND name = ?2",
            (current_id, *component),
            |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)),
        ) {
            Ok((id, 1)) => current_id = id,
            _ => return Ok(None), // absent or a file: not a directory path
        }
    }

    Ok(Some(current_id))
}

/// Recursively deletes the directory identified by `dir_id` and everything it
/// contains. Files are removed via [`delete_file_with_tx`] (which also frees
/// their physical file record and superblocks when no longer referenced);
/// subdirectories are processed depth-first so children are always deleted
/// before their parent, after which the directory's own row is removed.
pub fn delete_directory_with_tx(tx: &Transaction, dir_id: i64) -> Result<()> {
    ensure_writable_with_tx(tx)?;
    let children: Vec<(i64, i64)> = {
        let mut stmt = tx.prepare("SELECT id, is_dir FROM fs WHERE parent = ?1")?;
        stmt.query_map((dir_id,), |row| Ok((row.get(0)?, row.get(1)?)))?
            .collect::<Result<Vec<_>, _>>()?
    };

    for (child_id, is_dir) in children {
        if is_dir != 0 {
            delete_directory_with_tx(tx, child_id)?;
        } else {
            delete_file_with_tx(tx, child_id)?;
        }
    }

    // The directory is now empty; remove its own row.
    tx.execute("DELETE FROM fs WHERE id = ?1", (dir_id,))?;

    Ok(())
}
