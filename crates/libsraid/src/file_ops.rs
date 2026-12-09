use crate::db;
use crate::utils;
use anyhow::{Context, Result};
use blake3::Hasher;
use rusqlite::{Connection, Transaction};
use std::io::{Read, Seek};
use std::path::{Path, PathBuf};

/// Adds a file to the pool after verifying it doesn't already exist.
/// `all_or_nothing` is the per-file configuration the user declares at add time:
/// "I just want the whole file or none of it." Default 0 (graceful degradation).
pub fn add_file(
    conn: &mut Connection,
    real_file_path: &PathBuf,
    path_components: &[&str],
    all_or_nothing: i64,
) -> Result<()> {
    let tx = conn.transaction()?;
    let result = add_file_with_tx(&tx, real_file_path, path_components, all_or_nothing);
    tx.commit()?;
    result
}

fn add_file_with_tx(
    tx: &Transaction,
    real_file_path: &PathBuf,
    path_components: &[&str],
    all_or_nothing: i64,
) -> Result<()> {
    let geom = db::get_geometry_with_tx(tx)?;

    let file_size = std::fs::metadata(real_file_path)
        .with_context(|| format!("Failed to read file metadata {:?}", real_file_path))?
        .len();

    // Calculate number of superblocks needed
    let superblock_size = geom.superblock_size();
    if superblock_size == 0 {
        return Err(anyhow::anyhow!(
            "Invalid pool geometry: superblock size is zero"
        ));
    }
    let required_superblocks = file_size.div_ceil(superblock_size);

    // Allocate superblocks from the pool
    let allocated_ids = db::get_free_superblocks_with_tx(tx, required_superblocks as i64)
        .with_context(|| format!("Failed to allocate {} superblocks", required_superblocks))?;

    // Open all disk files
    let mut disk_files = db::open_disks_with_tx(tx)?;

    // Open the file for reading in chunks
    let mut file = std::fs::File::open(real_file_path)
        .with_context(|| format!("Failed to open file {:?}", real_file_path))?;

    // Create hasher for whole-file hash
    let mut hasher = Hasher::new();

    // Process each superblock
    for (i, &superblock_id) in allocated_ids.iter().enumerate() {
        let start = (i as u64) * superblock_size;
        if start >= file_size {
            continue;
        }
        let end = std::cmp::min(start + superblock_size, file_size);

        let superblock_size = (end - start) as usize;

        // Read superblock data from file
        let mut superblock_data = vec![0u8; superblock_size];
        file.seek(std::io::SeekFrom::Start(start))
            .with_context(|| format!("Failed to seek in file {real_file_path:?}"))?;
        file.read_exact(&mut superblock_data)
            .with_context(|| format!("Failed to read file {real_file_path:?}"))?;

        // Update hasher with superblock data
        hasher.update(&superblock_data);

        crate::disk::write_superblock_to_disks(superblock_id, superblock_data, &geom, &mut disk_files)?;
    }

    // Finalize with database transaction
    let final_hash = hex::encode(hasher.finalize().as_bytes());

    db::commit_file_with_tx(tx, path_components, file_size, &final_hash, &allocated_ids, all_or_nothing)
        .context("Failed to commit file to database")?;

    Ok(())
}

/// Deletes a file from the pool. Physical files free their physical record and
/// superblocks when no longer referenced; virtual files remove their slice of
/// the shared container (freeing it only when its last member is deleted).
pub fn delete_file(tx: &Transaction, path_components: &[&str]) -> Result<()> {
    let file_id = db::get_file_id_with_tx(tx, path_components).with_context(|| {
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

    db::delete_file_with_tx(tx, file_id)
}

/// Replaces an existing file in the pool with a new one.
/// `all_or_nothing` is the per-file configuration the user declares at add time.
pub fn replace_file(
    conn: &mut Connection,
    real_file_path: &PathBuf,
    path_components: &[&str],
    all_or_nothing: i64,
) -> Result<()> {
    let tx = conn.transaction()?;
    delete_file(&tx, path_components)?;
    add_file_with_tx(&tx, real_file_path, path_components, all_or_nothing)?;
    tx.commit()?;
    Ok(())
}

fn replace_file_with_tx(
    tx: &Transaction,
    real_file_path: &PathBuf,
    path_components: &[&str],
    all_or_nothing: i64,
) -> Result<()> {
    delete_file(tx, path_components)?;
    add_file_with_tx(tx, real_file_path, path_components, all_or_nothing)?;
    Ok(())
}

/// Recursively adds a directory to the pool.
///
/// # Arguments
/// * `conn` - Database connection
/// * `dir_path` - Path to the local directory to add
/// * `dst_path` - Path components where to store in the pool
/// * `force` - If true, overwrite existing files; otherwise fail if any destination exists
/// * `all_or_nothing` - Per-file configuration declared by the user at add time
pub fn add_directory(
    conn: &mut Connection,
    dir_path: &Path,
    dst_path: &[&str],
    force: bool,
    all_or_nothing: i64,
) -> Result<()> {
    let tx = conn.transaction()?;
    add_directory_with_tx(&tx, dir_path, dst_path, force, all_or_nothing)?;
    tx.commit()?;
    Ok(())
}

fn add_directory_with_tx(
    tx: &Transaction,
    dir_path: &Path,
    dst_path: &[&str],
    force: bool,
    all_or_nothing: i64,
) -> Result<()> {
    use std::fs;
    use std::path::Path;

    // Step 1: Recursively list all directory entries with their relative paths and sizes
    let mut entries: Vec<(PathBuf, u64, bool)> = Vec::new(); // (relative_path, size, is_dir)

    fn collect_entries(
        base_path: &Path,
        current_path: &Path,
        entries: &mut Vec<(PathBuf, u64, bool)>,
    ) -> Result<()> {
        let full_path = base_path.join(current_path);

        for entry in fs::read_dir(&full_path)
            .with_context(|| format!("Failed to read directory {:?}", full_path))?
        {
            let entry = entry?;
            let path = entry.path();
            let file_type = entry.file_type()?;
            let rel_path = path.strip_prefix(base_path).unwrap_or(&path).to_path_buf();

            if file_type.is_dir() {
                collect_entries(base_path, &rel_path, entries)?;
                entries.push((rel_path, 0, true));
            } else if file_type.is_file() {
                let size = fs::metadata(&path)?.len();
                entries.push((rel_path, size, false));
            }
        }

        Ok(())
    }

    collect_entries(dir_path, &PathBuf::new(), &mut entries)
        .context("Failed to collect directory entries")?;

    let sizes = entries
        .iter()
        .map(|(_, size, _)| *size)
        .collect::<Vec<u64>>();
    if !db::has_enough_space_for_sizes_with_tx(tx, &sizes)? {
        return Err(anyhow::anyhow!("Not enough space in pool."));
    }

    // Step 3: Determine destination location of each entry
    // Step 4: Check if destinations exist (unless force is specified)
    for (rel_path, _, _) in &entries {
        let mut full_dst_path = dst_path.to_vec();
        for component in rel_path.components() {
            let str_val = component.as_os_str().to_str().unwrap_or("");
            full_dst_path.push(str_val);
        }

        if force {
            continue;
        }

        if db::file_exists_with_tx(tx, &full_dst_path)? {
            let path_str = utils::join_path(&full_dst_path);
            return Err(anyhow::anyhow!(
                "'{}' already exists in the pool. Use --force to overwrite.",
                path_str.display()
            ));
        }
    }

    // Step 5: For every file, create or replace as necessary
    for (rel_path, _, is_dir) in entries {
        let mut full_dst_path = dst_path.to_vec();
        for component in rel_path.components() {
            let str_val = component.as_os_str().to_str().unwrap_or("");
            full_dst_path.push(str_val);
        }

        if is_dir {
            // Create directory entry in database
            db::ensure_path(tx, &full_dst_path).with_context(|| {
                format!(
                    "Failed to create directory {:?}",
                    utils::join_path(&full_dst_path)
                )
            })?;
            continue;
        }

        // Add or replace file
        let src_path = dir_path.join(&rel_path);

        if db::file_exists_with_tx(tx, &full_dst_path)? {
            replace_file_with_tx(tx, &src_path, &full_dst_path, all_or_nothing)?;
        } else {
            add_file_with_tx(tx, &src_path, &full_dst_path, all_or_nothing)?;
        }
    }

    Ok(())
}

/// Creates an empty directory in the pool. No data is written to disk — this
/// only creates a directory entry (and any missing intermediate directories)
/// in the database. Returns true if the directory was created, false if it
/// already existed as a directory. Errors if the path exists as a file.
pub fn create_directory(conn: &mut Connection, dst_path: &[&str]) -> Result<bool> {
    let tx = conn.transaction()?;
    let result = db::create_directory_with_tx(&tx, dst_path)?;
    tx.commit()?;
    Ok(result)
}

/// Recursively deletes a directory and everything it contains from the pool.
/// Files are removed (freeing their physical records and superblocks when no
/// longer referenced) and subdirectories are deleted depth-first. The whole
/// operation runs in a single transaction, so it is atomic: either every entry
/// under the directory is removed or none of them are.
///
/// Returns `Ok(())` if the path does not exist (nothing to delete), matching
/// the idempotent behavior of [`delete_file`]. Errors if the path exists as a
/// file rather than a directory, or if the path is empty (the pool root cannot
/// be deleted).
pub fn delete_directory(conn: &mut Connection, dst_path: &[&str]) -> Result<()> {
    if dst_path.is_empty() {
        return Err(anyhow::anyhow!(
            "Cannot delete the pool root directory"
        ));
    }

    let tx = conn.transaction()?;

    match db::get_directory_id_with_tx(&tx, dst_path)? {
        Some(dir_id) => {
            db::delete_directory_with_tx(&tx, dir_id)?;
            tx.commit()?;
            Ok(())
        }
        None => {
            // Not a directory. If it exists as a file that is an error; if it
            // is absent entirely there is nothing to delete.
            let is_file = db::file_exists_with_tx(&tx, dst_path)?;
            drop(tx);
            if is_file {
                Err(anyhow::anyhow!(
                    "'{}' is not a directory",
                    utils::join_path(dst_path).display()
                ))
            } else {
                Ok(())
            }
        }
    }
}
