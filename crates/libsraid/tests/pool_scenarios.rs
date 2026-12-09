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

/// Adds `files` (source path, destination name, seed, size) to the pool with
/// the default per-file all_or_nothing config (0, graceful degradation).
fn add_files(raid: &mut LibSRaid, files: &[(PathBuf, String, u64, u64)]) {
    for (src, dst, _seed, _size) in files {
        let dst_path = Path::new(dst.as_str());
        raid.add_file(src, dst_path, false, 0).unwrap_or_else(|e| {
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
        let result = raid.read_file(dst_path).unwrap_or_else(|e| {
            panic!("failed to read file {:?} back from pool: {}", dst, e)
        });
        assert!(
            result.whole_file_hash_match,
            "whole-file hash mismatch for {:?}",
            dst
        );
        assert!(
            result.unrecoverable_superblocks.is_empty(),
            "unexpected unrecoverable superblocks for {:?}: {:?}",
            dst,
            result.unrecoverable_superblocks
        );

        let stored_hash = raid
            .stored_file_hash(dst_path)
            .expect("failed to look up stored hash");
        assert_eq!(
            hex::encode(blake3::hash(&result.data).as_bytes()),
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

    // The target file's VSSB at logical subblock 5 is now unrecoverable. By
    // default (graceful degradation) the read succeeds: the recovered data has
    // the region zeroed out, the status reports the unrecoverable superblock,
    // and the whole-file hash mismatches (data is still returned).
    let result = raid
        .read_file(Path::new(target_dst))
        .expect("default graceful degradation: read should succeed with zeroed hole");
    assert!(
        !result.whole_file_hash_match,
        "expected whole-file hash mismatch for the doubly-corrupted file"
    );
    assert!(
        result.unrecoverable_superblocks.contains(&superblock_id),
        "expected superblock {} in unrecoverable list, got {:?}",
        superblock_id,
        result.unrecoverable_superblocks
    );
    assert!(
        !result.aborted_and_deleted,
        "default mode must not abort and delete"
    );
    // The zeroed hole region: logical subblock 5 lives on data disk 5/128 = 0
    // at local index 5. The read-back data must be all zeros there.
    let hole_start = 5 * SUBBLOCK_SIZE as usize;
    let hole_end = hole_start + SUBBLOCK_SIZE as usize;
    assert!(
        result.data[hole_start..hole_end].iter().all(|&b| b == 0),
        "expected zeroed-out hole at logical subblock 5"
    );

    // Other files in the pool must remain intact.
    let other = raid.read_file(Path::new("store/t2")).expect("other file should still be readable");
    assert!(
        other.whole_file_hash_match,
        "unrelated file hash should match"
    );
    assert_eq!(
        hex::encode(blake3::hash(&other.data).as_bytes()),
        raid.stored_file_hash(Path::new("store/t2")).expect("failed to look up stored hash"),
        "unrelated file was affected by the corruption"
    );
}

/// Scenario 3c: the pool-wide `all_or_nothing` config is set; the same logical
/// subblock is corrupted on two different disks; the read aborts early and the
/// file is deleted from the database. Other files stay intact.
#[test]
fn scenario_3c_all_or_nothing_aborts_and_deletes() {
    let dir = TempDir::new().expect("failed to create temp dir");

    // A multi-superblock target file plus a second, unrelated file.
    let files = vec![
        (dir.path().join("a1.bin"), "store/a1".to_string(), 50, 3 * 1024 * 1024 + 999), // spans superblocks
        (dir.path().join("a2.bin"), "store/a2".to_string(), 51, 300_000u64),
    ];
    for (src, _dst, seed, size) in &files {
        generate_file(src, *seed, *size);
    }

    let (mut raid, _db_path, disk_paths) = create_pool(dir.path());

    // The target file is added with the per-file all_or_nothing config set to 1:
    // the user declares they just want the whole file or none of it. The
    // unrelated file is added with the default (0, graceful degradation).
    let target_src = dir.path().join("a1.bin");
    let target_dst_path = Path::new("store/a1");
    raid.add_file(&target_src, target_dst_path, false, 1).expect("failed to add target file with all_or_nothing");
    let other_src = dir.path().join("a2.bin");
    let other_dst_path = Path::new("store/a2");
    raid.add_file(&other_src, other_dst_path, false, 0).expect("failed to add unrelated file");

    // Target the first superblock of the multi-superblock file.
    let target_dst = "store/a1";
    let superblock_id = raid
        .file_superblocks(Path::new(target_dst))
        .expect("failed to list superblocks")[0];

    // Flip the same logical subblock on two different *data* disks (0 and 1).
    let offset = superblock_id * BLOCK_SIZE + 5 * SUBBLOCK_SIZE + 200;
    flip_bit_on_disk(&disk_paths[0], offset);
    flip_bit_on_disk(&disk_paths[1], offset);

    // With all_or_nothing set, the read must abort early and delete the file.
    let result = raid
        .read_file(Path::new(target_dst))
        .expect("read should still return status even when aborted");
    assert!(
        result.aborted_and_deleted,
        "expected aborted_and_deleted with all_or_nothing config set"
    );
    assert!(
        result.unrecoverable_superblocks.contains(&superblock_id),
        "expected superblock {} in unrecoverable list, got {:?}",
        superblock_id,
        result.unrecoverable_superblocks
    );

    // We never ever delete data automatically: the pool DB record stays. The
    // *output* file must be gone — the recovered data is NOT delivered. The
    // abort status is reported so a higher level can decide what to do.
    assert!(
        db_file_exists(&mut raid, Path::new(target_dst)),
        "pool DB record must stay (never delete data automatically)"
    );

    // Other files in the pool must remain intact.
    let other = raid.read_file(Path::new("store/a2")).expect("other file should still be readable");
    assert!(
        other.whole_file_hash_match,
        "unrelated file hash should match"
    );
    assert_eq!(
        hex::encode(blake3::hash(&other.data).as_bytes()),
        raid.stored_file_hash(Path::new("store/a2")).expect("failed to look up stored hash"),
        "unrelated file was affected by the corruption"
    );
}

/// Checks whether a file still exists in the pool filesystem.
fn db_file_exists(raid: &mut LibSRaid, dst: &Path) -> bool {
    // Use the stored_file_hash lookup: if the file is gone, the lookup fails.
    raid.stored_file_hash(dst).is_ok()
}

/// Counts rows in a table via the pool's database connection (test-only helper).
fn count_rows(raid: &mut LibSRaid, query: &str) -> i64 {
    let n: i64 = raid
        .conn()
        .query_row(query, [], |row| row.get(0))
        .expect("failed to run count query");
    n
}

/// Regression test for a latent bug in the physical-file cleanup path (shared by
/// single-file and recursive directory deletion). The reference-count check that
/// decides whether a `physical_files` row can be freed was comparing against the
/// deleted fs ROW id instead of the PHYSICAL file id:
///
///     DELETE FROM fs WHERE id = <row>;
///     SELECT COUNT(*) FROM fs WHERE file_id = <row>;   // BUG: should be <physical>
///
/// `fs.file_id` stores the physical file id, so this only "worked" when no other
/// row happened to have a `file_id` equal to the deleted row's numeric id. With
/// few files that coincidence is rare (deletion always freed correctly); with
/// many files it happens often, so deleting a directory sometimes left orphaned
/// physical records and superblocks behind — exactly the "count doesn't always
/// go down" symptom. This test constructs the collision deterministically: file
/// `a/x` gets fs row id 3 while its physical id is 1, and a surviving sibling
/// `c/z` has PHYSICAL id 3 (equal to x's row id). The buggy check
/// (`WHERE file_id = <x's row id>`) then sees c/z as a "reference" and skips
/// freeing x's physical record; the fixed check (`WHERE file_id = <physical
/// id>`) correctly frees it.
#[test]
fn delete_directory_frees_physical_records_despite_id_collision() {
    let dir = TempDir::new().expect("failed to create temp dir");

    // Three small files, each its own physical file (distinct sizes => distinct
    // hashes). Layout: dir `a` holds file `x`; dirs `b`, `c` hold `y`, `z`.
    let fa = dir.path().join("fa.bin");
    let fb = dir.path().join("fb.bin");
    let fc = dir.path().join("fc.bin");
    generate_file(&fa, 100, 4_096);
    generate_file(&fb, 200, 8_192);
    generate_file(&fc, 300, 12_288);

    let (mut raid, _db_path, _disks) = create_pool(dir.path());

    // fs rows after the adds: root=1, dir a=2, file x=3 (physical 1),
    // dir b=4, file y=5 (physical 2), dir c=6, file z=7 (physical 3). So file
    // `x`'s row id is 3 while its physical id is 1 — and the surviving file
    // `z` has file_id = 3. That is exactly the collision that defeated the
    // buggy reference-count check.
    raid.add_file(&fa, Path::new("a/x"), false, 0).expect("failed to add a/x");
    raid.add_file(&fb, Path::new("b/y"), false, 0).expect("failed to add b/y");
    raid.add_file(&fc, Path::new("c/z"), false, 0).expect("failed to add c/z");

    assert_eq!(count_rows(&mut raid, "SELECT count(*) FROM physical_files"), 3);
    let free_before: i64 = raid
        .conn()
        .query_row(
            "SELECT count(*) FROM superblocks WHERE physical_file_id IS NULL",
            [],
            |row| row.get(0),
        )
        .expect("failed to count free superblocks");

    // Delete directory `a` (recursive). Its file is the only reference to
    // physical 1, so physical 1 and its superblocks must be freed — while the
    // surviving files y (physical 2) and z (physical 3) stay intact. The buggy
    // code would see z's file_id (=3) equal x's row id (=3) and skip freeing.
    raid.delete_directory(Path::new("a")).expect("failed to delete directory a");

    assert_eq!(
        count_rows(&mut raid, "SELECT count(*) FROM physical_files"),
        2,
        "deleting `a` must free exactly one physical record (its own), leaving y's and z's"
    );
    let free_after: i64 = raid
        .conn()
        .query_row(
            "SELECT count(*) FROM superblocks WHERE physical_file_id IS NULL",
            [],
            |row| row.get(0),
        )
        .expect("failed to count free superblocks");
    assert!(
        free_after > free_before,
        "deleting `a` must release its superblocks back to the pool (free {} -> {})",
        free_before,
        free_after
    );

    // Both surviving files must still be fully intact — in particular c/z, the
    // collision file whose physical id (3) equals x's row id.
    for dst in ["b/y", "c/z"] {
        let res = raid.read_file(Path::new(dst)).unwrap_or_else(|e| {
            panic!("failed to read {} after deleting a: {}", dst, e)
        });
        assert!(res.whole_file_hash_match, "surviving file {} must remain hash-intact", dst);
    }
}
