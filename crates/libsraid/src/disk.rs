use crate::{
    device::Device,
    pool::{BLOCK_SIZE, PoolGeometry, SUBBLOCK_SIZE},
};
use anyhow::Result;

/// Writes a superblock to the pool using an already-open set of disks.
/// Pads short data with zeros up to the logical superblock size (the read
/// path takes only the first `needed` bytes, so padding is invisible).
///
/// Callers that write many superblocks in a row should open each disk ONCE
/// (`LibSRaid::open_pool_disks`) and pass the handles here for every
/// superblock, instead of re-opening the disks per call.
pub fn write_superblock_to_disks(
    superblock_id: u64,
    mut data: Vec<u8>,
    geom: &PoolGeometry,
    disk_files: &mut [Box<dyn Device>],
) -> Result<()> {
    // Defensive check: ensure disk_files.len() matches geom.num_disks
    if disk_files.len() != geom.num_disks {
        return Err(anyhow::anyhow!(
            "Disk file count mismatch: expected {}, got {}",
            geom.num_disks,
            disk_files.len()
        ));
    }

    // Calculate logical superblock size using PoolGeometry. Pad the tail with
    // zeros so that the logical stream is exactly the original bytes followed by
    // zero padding; this keeps the read path (which takes the first `needed`
    // bytes of each superblock) consistent with what was written.
    let logical_superblock_size = geom.superblock_size() as usize;

    if data.len() < logical_superblock_size {
        data.resize(logical_superblock_size, 0);
    }

    // Split data into 4096-byte subblocks
    let subblocks: Vec<Vec<u8>> = data
        .chunks_exact(SUBBLOCK_SIZE as usize)
        .map(|chunk| chunk.to_vec())
        .collect();

    // Further split into (num_disks - 1) groups of 128 subblocks each
    // Horizontal layout: fill each disk completely before moving to the next
    let num_data_disks = geom.num_disks - 1;
    let subblocks_per_disk = 128;

    let mut disk_data: Vec<Vec<Vec<u8>>> = vec![vec![]; num_data_disks];

    for (i, subblock) in subblocks.into_iter().enumerate() {
        let disk_index = i / subblocks_per_disk;
        disk_data[disk_index].push(subblock);
    }

    // Create parity data by XORing all data disks
    let mut parity: Vec<Vec<u8>> = Vec::with_capacity(subblocks_per_disk);
    for i in 0..subblocks_per_disk {
        let mut parity_block = [0u8; SUBBLOCK_SIZE as usize];
        for disk in disk_data.iter() {
            let data = &disk[i];
            for j in 0..SUBBLOCK_SIZE as usize {
                parity_block[j] ^= data[j];
            }
        }
        parity.push(parity_block.to_vec());
    }

    // Move parity into the back of disk_data
    disk_data.push(parity);

    // Compute BLAKE3 hashes for each subblock and append to each disk
    for disk in disk_data.iter_mut() {
        let mut hash_subblock = vec![0u8; 32 * 128]; // 32 bytes per hash * 128 subblocks
        for (i, subblock) in disk.iter().enumerate() {
            let hash = blake3::hash(subblock);
            hash_subblock[i * 32..(i + 1) * 32].copy_from_slice(hash.as_bytes());
        }
        disk.push(hash_subblock);
    }

    // Write each disk's data to its corresponding file: the 128 data subblocks
    // followed by the hash subblock, consecutively within that disk's block.
    let base_offset = superblock_id * BLOCK_SIZE;

    for (disk_idx, disk_data) in disk_data.iter().enumerate() {
        let mut offset = base_offset;
        for subblock_data in disk_data.iter() {
            disk_files[disk_idx].write(offset, &subblock_data)?;
            offset += subblock_data.len() as u64;
        }
    }

    Ok(())
}
