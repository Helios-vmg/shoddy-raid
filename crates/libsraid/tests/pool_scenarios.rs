//! Integration tests for the shoddy-raid pool, covering the scenarios from
//! `doc/design.md`:
//!
//! - Scenario 1: multiple rounds of files are added; after each round every
//!   previously stored file must still be readable and byte-for-byte intact.
//! - Scenario 2: one virtual disk is deleted and replaced with a blank one;
//!   all files must remain intact (parity reconstruction).
//! - Scenario 3: a single bit is flipped in one superblock of a random file on
//!   one disk — everything must still be readable; flipping the same logical
//!   subblock on a second disk makes that file unrecoverable.

use libsraid::{LibSRaid, SUBBLOCK_SIZE};
use rand::{Rng, RngCore, SeedableRng};
use std::io::Write;
use std::path::{Path, PathBuf};
use tempfile::TempDir;

/// Logical size of one superblock in a 4-disk pool: 512 KiB * (4 - 1) = 1.5 MiB.
const LOGICAL_SUPERBLOCK_SIZE: u64 = 512 * 1024 * 3;
/// Physical block size on each disk: 512 KiB data + 4 KiB hashes.
const BLOCK_SIZE: u64 = 516 * 1024;
/// Number of disks in the test pools (last one is parity).
const NUM_DISKS: usize = 4;
/// Superblocks per disk, chosen so each vdisk stays small (~4.2 MiB).
const SUPERBLOCKS_PER_DISK: u64 = 8;

/// Generates a file at `dst` of exactly `size` bytes, filled with deterministic
/// pseudo-random data derived from `seed`.
fn generate_file(dst: &Path, seed: u64, size: u64) {
    let mut rng = rand::rngs::StdRng::seed_from_u64(seed);
    let mut buf = vec![0u8; 1 << 16];
    let mut written: u64 = 0;
    let mut file = std::fs::File::create(dst).expect("failed to create test file");
    while written < size {
        let n = std::cmp::min(buf.len() as u64, size - written) as usize;
        rng.fill_bytes(&mut buf[..n]);
        file.write_all(&buf[..n]).expect("failed to write test file");
        written += n as u64;
    }
}

/// Creates a fresh pool of `NUM_DISKS` virtual disks inside `dir`.
/// Returns the pool handle, the database path and the disk paths (in order).
fn create_pool(dir: &Path) -> (LibSRaid, PathBuf, Vec<PathBuf>) {
    let db_path = dir.join("pool.db");
    let disk_paths: Vec<PathBuf> = (0..NUM_DISKS)
        .map(|i| dir.join(format!("disk{i}.vdisk")))
        .collect();

    for path in &disk_paths {
        vdisk::VDisk::create(path, SUPERBLOCKS_PER_DISK * BLOCK_SIZE).expect("failed to create vdisk");
    }

    let raid = LibSRaid::create(&db_path, &disk_paths).expect("failed to create pool");
    (raid, db_path, disk_paths)
}

/// Adds `files` (source path, destination name, seed, size) to the pool.
fn add_files(raid: &mut LibSRaid, files: &[(PathBuf, String, u64, u64)]) {
    for (src, dst, _seed, _size) in files {
        let dst_path = Path::new(dst.as_str());
        raid.add_file(src, dst_path, false).unwrap_or_else(|e| {
            panic!("failed to add file {:?} to pool: {}", dst, e)
        });
    }
}

/// Reads every `files` entry back from the pool and asserts its contents are
/// intact: the BLAKE3 hash of the read-back data must equal the pre-store hash
/// recorded in the database when the file was added.
fn verify_all_files(raid: &mut LibSRaid, files: &[(PathBuf, String, u64, u64)]) {
    for (_src, dst, _seed, _size) in files {
        let dst_path = Path::new(dst.as_str());
        let read_back = raid.read_file(dst_path).unwrap_or_else(|e| {
            panic!("failed to read file {:?} back from pool: {}", dst, e)
        });

        let stored_hash = raid
            .stored_file_hash(dst_path)
            .expect("failed to look up stored hash");
        assert_eq!(
            hex::encode(blake3::hash(&read_back).as_bytes()),
            stored_hash,
            "contents of {:?} do not match the pre-store data",
            dst
        );
    }
}

/// Scenario 1: multiple rounds of files are added; after each round, all the
/// previous rounds must still be readable and their contents intact.
#[test]
fn scenario_1_multiple_rounds_stay_intact() {
    let dir = TempDir::new().expect("failed to create temp dir");

    // Round 1: a mix of tiny, mid-size and multi-superblock files.
    let round1 = vec![
        (dir.path().join("r1_small.bin"), "round1/small".to_string(), 1_000, 4096u64),
        (dir.path().join("r1_mid.bin"), "round1/mid".to_string(), 2_000, 700_000u64),
        (dir.path().join("r1_big.bin"), "round1/big".to_string(), 3_000, 3 * 1024 * 1024 + 12345),
    ];
    for (src, _dst, seed, size) in &round1 {
        generate_file(src, *seed, *size);
    }

    let (mut raid, _db_path, _disks) = create_pool(dir.path());

    add_files(&mut raid, &round1);
    verify_all_files(&mut raid, &round1);

    // Round 2: more files; round 1 must remain intact afterwards.
    let round2 = vec![
        (dir.path().join("r2_a.bin"), "round2/a".to_string(), 4_000, 1_500_000u64),
        (dir.path().join("r2_b.bin"), "round2/b".to_string(), 5_000, 900_000u64),
    ];
    for (src, _dst, seed, size) in &round2 {
        generate_file(src, *seed, *size);
    }

    add_files(&mut raid, &round2);
    verify_all_files(&mut raid, &round1);
    verify_all_files(&mut raid, &round2);

    // Round 3: a file that is exactly one logical superblock long.
    let round3 = vec![(dir.path().join("r3_exact.bin"), "round3/exact".to_string(), 6_000, LOGICAL_SUPERBLOCK_SIZE)];
    for (src, _dst, seed, size) in &round3 {
        generate_file(src, *seed, *size);
    }

    add_files(&mut raid, &round3);
    verify_all_files(&mut raid, &round1);
    verify_all_files(&mut raid, &round2);
    verify_all_files(&mut raid, &round3);
}

/// Scenario 2: one virtual disk is deleted and replaced with a blank one; all
/// files must still be intact.
#[test]
fn scenario_2_disk_replaced_with_blank() {
    let dir = TempDir::new().expect("failed to create temp dir");

    let files = vec![
        (dir.path().join("f1.bin"), "data/f1".to_string(), 10, 640_000u64),
        (dir.path().join("f2.bin"), "data/f2".to_string(), 11, 2 * 1024 * 1024 + 777),
        (dir.path().join("f3.bin"), "data/f3".to_string(), 12, 350_000u64),
    ];
    for (src, _dst, seed, size) in &files {
        generate_file(src, *seed, *size);
    }

    let (mut raid, _db_path, disk_paths) = create_pool(dir.path());
    add_files(&mut raid, &files);
    verify_all_files(&mut raid, &files);

    // Delete one of the *data* disks and replace it with a blank vdisk.
    let victim = 1; // second data disk (0-based)
    std::fs::remove_file(&disk_paths[victim]).expect("failed to remove disk");
    vdisk::VDisk::create(&disk_paths[victim], SUPERBLOCKS_PER_DISK * BLOCK_SIZE)
        .expect("failed to create replacement vdisk");

    // All files must still be readable and intact (parity reconstruction).
    verify_all_files(&mut raid, &files);
}

/// Scenario 2b: the parity disk itself is replaced with a blank one; since all
/// data disks are healthy, every file must remain readable.
#[test]
fn scenario_2b_parity_disk_replaced_with_blank() {
    let dir = TempDir::new().expect("failed to create temp dir");

    let files = vec![
        (dir.path().join("p1.bin"), "data/p1".to_string(), 20, 800_000u64),
        (dir.path().join("p2.bin"), "data/p2".to_string(), 21, 1_600_000u64),
    ];
    for (src, _dst, seed, size) in &files {
        generate_file(src, *seed, *size);
    }

    let (mut raid, _db_path, disk_paths) = create_pool(dir.path());
    add_files(&mut raid, &files);
    verify_all_files(&mut raid, &files);

    // Replace the parity disk (last one) with a blank vdisk.
    let victim = NUM_DISKS - 1;
    std::fs::remove_file(&disk_paths[victim]).expect("failed to remove parity disk");
    vdisk::VDisk::create(&disk_paths[victim], SUPERBLOCKS_PER_DISK * BLOCK_SIZE)
        .expect("failed to create replacement vdisk");

    verify_all_files(&mut raid, &files);
}

/// Flips a single bit at `offset` on the virtual disk at `disk_idx`.
fn flip_bit_on_disk(disk_path: &Path, offset: u64) {
    let mut d = vdisk::VDisk::open(disk_path).expect("failed to open vdisk");
    let mut byte = [0u8; 1];
    d.read(offset, &mut byte).expect("failed to read byte from vdisk");
    byte[0] ^= 0b1000_0000; // flip bit 7
    d.write(offset, &byte).expect("failed to write byte to vdisk");
}

/// Scenario 3a: a single bit flipped in one superblock of a random file on one
/// disk — all files must still be readable and intact. A scrub must then detect
/// and repair the damage.
#[test]
fn scenario_3_single_bit_flip_is_recoverable() {
    let dir = TempDir::new().expect("failed to create temp dir");

    // Use a file that spans at least two superblocks so its first superblock is
    // guaranteed to be fully filled with real (non-padded) data.
    let files = vec![
        (dir.path().join("s1.bin"), "store/s1".to_string(), 30, 4 * 1024 * 1024u64), // ~3 superblocks
        (dir.path().join("s2.bin"), "store/s2".to_string(), 31, 500_000u64),
    ];
    for (src, _dst, seed, size) in &files {
        generate_file(src, *seed, *size);
    }

    let (mut raid, _db_path, disk_paths) = create_pool(dir.path());
    add_files(&mut raid, &files);
    verify_all_files(&mut raid, &files);

    // Pick a random file and one of its superblocks.
    let mut rng = rand::thread_rng();
    let (_target_src, target_dst, _seed, _size) = files[rng.gen_range(0..files.len())].clone();
    let superblock_ids = raid.file_superblocks(Path::new(target_dst.as_str())).expect("failed to list superblocks");
    let superblock_id = superblock_ids[rng.gen_range(0..superblock_ids.len())];

    // Corrupt one subblock of that superblock on disk 0 (a data disk). The
    // flipped byte is kept inside the first 4 KiB (data region) of the subblock.
    let subblock_idx: usize = rng.gen_range(0..128);
    let offset = superblock_id * BLOCK_SIZE + (subblock_idx as u64) * SUBBLOCK_SIZE + 100;
    flip_bit_on_disk(&disk_paths[0], offset);

    // Despite the corruption, every file must still read back intact.
    verify_all_files(&mut raid, &files);

    // A scrub should detect and repair the single-disk damage.
    let result = raid.scrub(false).expect("scrub failed");
    assert!(
        result.repairable_or_repaired_blocks >= 1,
        "expected at least one repaired block, got {}",
        result.repairable_or_repaired_blocks
    );

    // After repair the target file must still match its (unchanged) pre-store hash.
    verify_all_files(&mut raid, &files);
}

/// Scenario 3b: the same logical subblock is corrupted on two different disks;
/// the affected file must become unrecoverable while other files stay intact.
#[test]
fn scenario_3_double_bit_flip_is_unrecoverable() {
    let dir = TempDir::new().expect("failed to create temp dir");

    // A multi-superblock target file plus a second, unrelated file.
    let files = vec![
        (dir.path().join("t1.bin"), "store/t1".to_string(), 40, 3 * 1024 * 1024 + 999), // spans superblocks
        (dir.path().join("t2.bin"), "store/t2".to_string(), 41, 300_000u64),
    ];
    for (src, _dst, seed, size) in &files {
        generate_file(src, *seed, *size);
    }

    let (mut raid, _db_path, disk_paths) = create_pool(dir.path());
    add_files(&mut raid, &files);
    verify_all_files(&mut raid, &files);

    // Target the first superblock of the multi-superblock file: it is fully
    // filled with real data on every data disk.
    let target_dst = "store/t1";
    let superblock_id = raid
        .file_superblocks(Path::new(target_dst))
        .expect("failed to list superblocks")[0];

    // Flip the same logical subblock on two different *data* disks (0 and 1).
    let offset = superblock_id * BLOCK_SIZE + 5 * SUBBLOCK_SIZE + 200;
    flip_bit_on_disk(&disk_paths[0], offset);
    flip_bit_on_disk(&disk_paths[1], offset);

    // The target file must now be unrecoverable.
    let err = raid
        .read_file(Path::new(target_dst))
        .expect_err("expected the doubly-corrupted file to fail");
    eprintln!("target read failed as expected: {err}");

    // Other files in the pool must remain intact.
    let other = raid.read_file(Path::new("store/t2")).expect("other file should still be readable");
    assert_eq!(
        hex::encode(blake3::hash(&other).as_bytes()),
        raid.stored_file_hash(Path::new("store/t2")).expect("failed to look up stored hash"),
        "unrelated file was affected by the corruption"
    );
}
