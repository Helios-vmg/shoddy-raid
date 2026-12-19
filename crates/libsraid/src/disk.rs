use crate::{
    device::Device,
    pool::{BLOCK_SIZE, PoolGeometry, SUBBLOCK_SIZE},
};
use anyhow::Result;

/// Writes a superblock to the pool using an already-open set of disks.
/// Pads short data with zeros up to the logical superblock size (the read
/// path takes only the first `needed` bytes, so padding is invisible).
///
/// Each disk receives its full block (data subblocks + hash section) as ONE
/// contiguous buffer in a SINGLE write — safe under parallel superblock
/// writers and friendly to full-disk encryption.
///
/// Callers that write many superblocks in a row should open each disk ONCE
/// (`LibSRaid::open_pool_disks`) and pass the handles here for every
/// superblock, instead of re-opening the disks per call.
pub fn write_superblock_to_disks(
    superblock_id: u64,
    data: Vec<u8>,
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

    // One large write per disk is what keeps this safe under parallel
    // superblock writers (no interleaved seeks on shared disks) and meshes
    // with full-disk encryption, which sees each block as one IO unit.
    let base_offset = superblock_id * BLOCK_SIZE;
    for (disk, block) in disk_files.iter_mut().zip(encode_superblock(data, geom)) {
        disk.write(base_offset, &block)?;
    }

    Ok(())
}

/// Encodes a logical superblock into the physical block of each disk (data
/// disks in order, parity last), hash sections included. Short data is padded
/// with zeros up to the logical superblock size.
pub(crate) fn encode_superblock(mut data: Vec<u8>, geom: &PoolGeometry) -> Vec<Vec<u8>> {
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

    // Assemble each disk's full block — the 128 data subblocks followed by
    // the hash section (32-byte BLAKE3 per subblock) — into ONE contiguous
    // buffer of exactly BLOCK_SIZE bytes.
    let mut blocks = Vec::with_capacity(disk_data.len());
    for subblocks in &disk_data {
        let mut block_buf: Vec<u8> = Vec::with_capacity(BLOCK_SIZE as usize);
        for subblock in subblocks {
            block_buf.extend_from_slice(subblock);
        }
        for subblock in subblocks {
            let hash = blake3::hash(subblock);
            block_buf.extend_from_slice(hash.as_bytes());
        }
        debug_assert_eq!(block_buf.len(), BLOCK_SIZE as usize);
        blocks.push(block_buf);
    }

    blocks
}
