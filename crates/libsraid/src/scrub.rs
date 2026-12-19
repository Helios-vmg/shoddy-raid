//! Scrub: reads every superblock that's in use, and repairs the damage that
//! parity can make up for.

use crate::db::MAX_READ_ERRORS;
use crate::job::{Context, Job, JobState, Outcome};
use crate::timed_io::{
    IoError, Op, Pending, TimedDisk, collect_blocks, on_all_disks, submit_superblock_read,
};
use crate::{BLOCK_SIZE, DATA_SIZE, HASH_BYTES, LibSRaid, SUBBLOCK_SIZE, SUBBLOCKS_PER_BLOCK};
use anyhow::{Result, anyhow};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior};
use std::collections::BTreeSet;
use std::path::PathBuf;
use std::time::Instant;

// Fields in the state table.
const DRY_RUN: &str = "dry_run";
/// Every superblock below this ID has been dealt with.
const CURSOR: &str = "cursor";
const TOTAL: &str = "total_superblocks";
const COMPLETED: &str = "completed_superblocks";
const BLOCKS: &str = "repairable_or_repaired_blocks";
/// Comma-separated IDs of physical files, as is the next one.
const REPAIRED_FILES: &str = "repaired_files";
const DAMAGED_FILES: &str = "damaged_files";
const WRITE_ERRORS: &str = "write_errors";
const BYTES_READ: &str = "raw_bytes_read";
const ELAPSED: &str = "elapsed_seconds";

/// Progress of the current scrub, or the outcome of the last one. Updated every
/// few seconds.
#[derive(Debug, Clone)]
pub struct ScrubStatus {
    pub state: JobState,
    /// Whether damage is only reported, rather than repaired.
    pub dry_run: bool,
    /// Superblocks in use when the scrub started.
    pub total_superblocks: u64,
    pub completed_superblocks: u64,
    /// Files with damage, all of which parity can make up for.
    pub repairable_or_repaired_files: u64,
    /// Subblocks (4 KiB) with damage that parity can make up for.
    pub repairable_or_repaired_blocks: u64,
    /// Files with damage beyond what parity can make up for. A block that can't
    /// be read in full counts as entirely damaged.
    pub damaged_files: Vec<PathBuf>,
    /// Repairs that couldn't be written to disk, plus failed flushes.
    pub write_errors: u64,
    pub raw_bytes_read: u64,
    /// Time spent so far, not counting any during which it was interrupted.
    pub elapsed_seconds: f64,
    /// Why the scrub failed or could not be resumed.
    pub error: Option<String>,
}

impl LibSRaid {
    /// Starts verifying the integrity of every file in the pool, in a background
    /// thread, repairing what can be repaired unless `dry_run` is set. The pool
    /// remains writable. Use [`LibSRaid::scrub_status`] to follow its progress.
    ///
    /// If the process ends first, the scrub resumes the next time the pool is
    /// opened. The same goes for dropping this `LibSRaid`, which stops the
    /// thread. Calling this after a scrub has ended, for whatever reason, starts
    /// over.
    ///
    /// Fails if a scrub or another job is already active.
    pub fn scrub(&mut self, dry_run: bool) -> Result<()> {
        let disks = self.timed_disks()?;
        self.scrub_with(dry_run, disks)
    }

    pub(crate) fn scrub_with(&mut self, dry_run: bool, disks: Vec<TimedDisk>) -> Result<()> {
        let lock = self.lock_for_job(Job::Scrub)?;
        if Job::Scrub.is_active(&self.conn)?
            && Job::Scrub.get(&self.conn, DRY_RUN)? != Some(dry_run)
        {
            return Err(anyhow!(
                "An unfinished scrub with a different dry_run setting must be cancelled first"
            ));
        }
        self.start_job(Job::Scrub, lock, disks, |tx| {
            let total: i64 = tx.query_row(
                "SELECT COUNT(*) FROM superblocks WHERE physical_file_id IS NOT NULL",
                [],
                |row| row.get(0),
            )?;
            Job::Scrub.set(tx, DRY_RUN, dry_run)?;
            Job::Scrub.set(tx, TOTAL, total)?;
            for field in [CURSOR, COMPLETED, BLOCKS, WRITE_ERRORS, BYTES_READ, ELAPSED] {
                Job::Scrub.set(tx, field, 0)?;
            }
            for field in [REPAIRED_FILES, DAMAGED_FILES] {
                Job::Scrub.set(tx, field, "")?;
            }
            Ok(())
        })
    }

    /// Tells the scrub to stop, in the same way as [`LibSRaid::cancel_burn_in`].
    /// Repairs made so far remain.
    pub fn cancel_scrub(&mut self) -> Result<bool> {
        self.cancel_job(Job::Scrub)
    }

    /// Returns the progress of the scrub, or the outcome of the last one.
    pub fn scrub_status(&self) -> Result<ScrubStatus> {
        let tx = self.conn.unchecked_transaction()?;
        let (state, error) = self.job_state(&tx, Job::Scrub)?;
        let count = |field| Job::Scrub.count(&tx, field);
        let damaged = get_ids(&tx, DAMAGED_FILES)?;
        Ok(ScrubStatus {
            state,
            dry_run: Job::Scrub.get(&tx, DRY_RUN)?.unwrap_or(false),
            total_superblocks: count(TOTAL)?,
            completed_superblocks: count(COMPLETED)?,
            repairable_or_repaired_files: get_ids(&tx, REPAIRED_FILES)?
                .difference(&damaged)
                .count() as u64,
            repairable_or_repaired_blocks: count(BLOCKS)?,
            damaged_files: damaged
                .iter()
                .map(|id| PathBuf::from(format!("physical_file_{}", id)))
                .collect(),
            write_errors: count(WRITE_ERRORS)?,
            raw_bytes_read: count(BYTES_READ)?,
            elapsed_seconds: Job::Scrub.get(&tx, ELAPSED)?.unwrap_or(0.0),
            error,
        })
    }
}

fn get_ids(conn: &Connection, field: &str) -> Result<BTreeSet<i64>> {
    let ids: String = Job::Scrub.get(conn, field)?.unwrap_or_default();
    ids.split(',')
        .filter(|id| !id.is_empty())
        .map(|id| Ok(id.parse()?))
        .collect()
}

fn set_ids(conn: &Connection, field: &str, ids: &BTreeSet<i64>) -> Result<()> {
    let ids: Vec<String> = ids.iter().map(|id| id.to_string()).collect();
    Job::Scrub.set(conn, field, ids.join(","))
}

/// What to do about a superblock.
#[derive(Debug, Default)]
struct Diagnosis {
    /// Subblocks that can be reconstructed.
    repairable: u64,
    /// Whether there are any that can't.
    unrecoverable: bool,
    /// The disks to be repaired, and their new blocks.
    repairs: Vec<(usize, Vec<u8>)>,
}

/// Examines a superblock by the block read from each disk, `None` being one that
/// couldn't be read.
fn diagnose(blocks: &[Option<Vec<u8>>]) -> Diagnosis {
    let subblock_size = SUBBLOCK_SIZE as usize;
    let mut diagnosis = Diagnosis::default();
    let mut repaired: Vec<Option<Vec<u8>>> = vec![None; blocks.len()];

    for i in 0..SUBBLOCKS_PER_BLOCK {
        let data = i * subblock_size..(i + 1) * subblock_size;
        let hash = DATA_SIZE as usize + i * HASH_BYTES..DATA_SIZE as usize + (i + 1) * HASH_BYTES;
        let is_intact = |block: &Option<Vec<u8>>| {
            block
                .as_ref()
                .is_some_and(|b| blake3::hash(&b[data.clone()]).as_bytes() == &b[hash.clone()])
        };
        let damaged: Vec<usize> = (0..blocks.len())
            .filter(|&disk| !is_intact(&blocks[disk]))
            .collect();
        match damaged[..] {
            [] => {}
            [disk] => {
                // Any member is the XOR of all the others, parity included.
                let mut subblock = vec![0u8; subblock_size];
                for (_, block) in blocks.iter().enumerate().filter(|(d, _)| *d != disk) {
                    for (x, byte) in subblock.iter_mut().zip(&block.as_ref().unwrap()[data.clone()])
                    {
                        *x ^= byte;
                    }
                }
                // It may be the hash that's damaged, so that's replaced too.
                let block = repaired[disk].get_or_insert_with(|| {
                    blocks[disk]
                        .clone()
                        .unwrap_or_else(|| vec![0; BLOCK_SIZE as usize])
                });
                block[hash].copy_from_slice(blake3::hash(&subblock).as_bytes());
                block[data].copy_from_slice(&subblock);
                diagnosis.repairable += 1;
            }
            _ => diagnosis.unrecoverable = true,
        }
    }

    for (disk, block) in repaired.into_iter().enumerate() {
        // A block that couldn't be read must be replaced whole or not at all:
        // what can't be reconstructed may become readable again some day.
        if let Some(block) = block
            && (blocks[disk].is_some() || !diagnosis.unrecoverable)
        {
            diagnosis.repairs.push((disk, block));
        }
    }
    diagnosis
}

struct Scrub<'a> {
    ctx: &'a mut Context,
    dry_run: bool,
    cursor: i64,
    completed: i64,
    blocks: i64,
    repaired_files: BTreeSet<i64>,
    damaged_files: BTreeSet<i64>,
    write_errors: i64,
    bytes_read: i64,
    /// Time spent before being resumed.
    elapsed_before: f64,
    start: Instant,
    /// Whether anything was written since the disks were last flushed.
    unflushed: bool,
}

/// A superblock being (`Vec<Pending>`) or having been (`Blocks`) read.
struct Reading<T> {
    id: i64,
    file_id: i64,
    blocks: T,
}
type Blocks = Vec<Option<Vec<u8>>>;

pub(crate) fn run_scrub(ctx: &mut Context) -> Result<Outcome> {
    let count = |field| Job::Scrub.count(&ctx.conn, field).map(|n| n as i64);
    let mut scrub = Scrub {
        dry_run: Job::Scrub.get(&ctx.conn, DRY_RUN)?.unwrap_or(false),
        cursor: count(CURSOR)?,
        completed: count(COMPLETED)?,
        blocks: count(BLOCKS)?,
        repaired_files: get_ids(&ctx.conn, REPAIRED_FILES)?,
        damaged_files: get_ids(&ctx.conn, DAMAGED_FILES)?,
        write_errors: count(WRITE_ERRORS)?,
        bytes_read: count(BYTES_READ)?,
        elapsed_before: Job::Scrub.get(&ctx.conn, ELAPSED)?.unwrap_or(0.0),
        start: Instant::now(),
        unflushed: false,
        ctx,
    };
    let outcome = scrub.run();
    let flushed = scrub.checkpoint()?;
    if matches!(outcome, Ok(Outcome::Completed)) && !flushed {
        return Err(anyhow!("Failed to flush the disks"));
    }
    outcome
}

impl Scrub<'_> {
    fn run(&mut self) -> Result<Outcome> {
        let mut current = self.start_reading(self.cursor)?.map(|r| self.finish_reading(r));
        while let Some(superblock) = current {
            if let Some(outcome) = self.ctx.interruption()? {
                return Ok(outcome);
            }
            // Keep the disks busy while examining what they returned.
            let next = self.start_reading(superblock.id + 1);
            let diagnosis = diagnose(&superblock.blocks);
            let next = next.map(|next| next.map(|r| self.finish_reading(r)));

            if diagnosis.repairable > 0 || diagnosis.unrecoverable {
                self.handle_damage(superblock.id, superblock.file_id, diagnosis)?;
            }
            self.completed += 1;
            self.bytes_read +=
                superblock.blocks.iter().flatten().count() as i64 * BLOCK_SIZE as i64;
            self.cursor = superblock.id + 1;
            if self.ctx.checkpoint_due() {
                self.checkpoint()?;
            }
            current = next?;
        }
        Ok(Outcome::Completed)
    }

    /// Starts reading the first superblock in use from the given ID on.
    fn start_reading(&mut self, from: i64) -> Result<Option<Reading<Vec<Pending>>>> {
        let next: Option<(i64, i64)> = self
            .ctx
            .conn
            .prepare_cached(
                "SELECT id, physical_file_id FROM superblocks \
                 WHERE id >= ?1 AND physical_file_id IS NOT NULL ORDER BY id LIMIT 1",
            )?
            .query_row([from], |row| Ok((row.get(0)?, row.get(1)?)))
            .optional()?;
        let Some((id, file_id)) = next else {
            return Ok(None);
        };
        Ok(Some(Reading {
            id,
            file_id,
            blocks: submit_superblock_read(&mut self.ctx.disks, id as u64)?,
        }))
    }

    fn finish_reading(&mut self, reading: Reading<Vec<Pending>>) -> Reading<Blocks> {
        Reading {
            id: reading.id,
            file_id: reading.file_id,
            blocks: collect_blocks(&mut self.ctx.disks, reading.blocks),
        }
    }

    fn handle_damage(&mut self, id: i64, file_id: i64, diagnosis: Diagnosis) -> Result<()> {
        // The file may have been deleted or moved since the superblock was read,
        // and another may be taking its place, which must be neither repaired
        // nor reported as damaged. As long as the superblock belongs to the same
        // file its contents can't have changed, and as long as this transaction
        // is open it can't be freed.
        let tx = self
            .ctx
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let current: Option<i64> = tx.query_row(
            "SELECT physical_file_id FROM superblocks WHERE id = ?1",
            [id],
            |row| row.get(0),
        )?;
        if current != Some(file_id) {
            return Ok(());
        }

        self.blocks += diagnosis.repairable as i64;
        if diagnosis.unrecoverable {
            self.damaged_files.insert(file_id);
        } else {
            self.repaired_files.insert(file_id);
        }
        if self.dry_run {
            return Ok(());
        }

        let offset = id as u64 * BLOCK_SIZE;
        let mut outcome = Ok(());
        for (disk, data) in diagnosis.repairs {
            let disk = &mut self.ctx.disks[disk];
            let pending = match disk.submit(Op::Write { offset, data }) {
                Ok(pending) => pending,
                Err(e) => {
                    // What's been noted about the other disks must be kept.
                    outcome = Err(e);
                    break;
                }
            };
            self.unflushed = true;
            match disk.wait(pending) {
                Ok(_) => {}
                Err(error) => {
                    self.write_errors += 1;
                    // An abandoned write may still happen at any time. That does
                    // no harm to this file, but it would to any later one.
                    if matches!(error, IoError::Abandoned) {
                        tx.execute(
                            "UPDATE superblocks SET read_errors = MAX(read_errors, ?1) \
                             WHERE id = ?2",
                            (MAX_READ_ERRORS, id),
                        )?;
                    }
                }
            }
        }
        tx.commit()?;
        outcome
    }

    /// Flushes any repairs and records the progress made. If the disks can't be
    /// flushed, the progress is left for a later checkpoint to record, and this
    /// returns false.
    fn checkpoint(&mut self) -> Result<bool> {
        let mut flushed = true;
        if self.unflushed {
            flushed = on_all_disks(&mut self.ctx.disks, || Op::Sync)?
                .iter()
                .all(|r| r.is_ok());
            self.unflushed = !flushed;
            self.write_errors += !flushed as i64;
        }
        let tx = self.ctx.write_transaction()?;
        if flushed {
            for (field, value) in [
                (CURSOR, self.cursor),
                (COMPLETED, self.completed),
                (BLOCKS, self.blocks),
                (BYTES_READ, self.bytes_read),
            ] {
                Job::Scrub.set(&tx, field, value)?;
            }
            set_ids(&tx, REPAIRED_FILES, &self.repaired_files)?;
            set_ids(&tx, DAMAGED_FILES, &self.damaged_files)?;
            let elapsed = self.elapsed_before + self.start.elapsed().as_secs_f64();
            Job::Scrub.set(&tx, ELAPSED, elapsed)?;
        }
        Job::Scrub.set(&tx, WRITE_ERRORS, self.write_errors)?;
        tx.commit()?;
        Ok(flushed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_util::*;
    use std::path::Path;

    /// `add_file` stores files of this many superblocks.
    const FILE_SUPERBLOCKS: u64 = 2;

    fn finish(raid: &LibSRaid) -> ScrubStatus {
        wait_for(|| raid.scrub_status().unwrap().state);
        raid.scrub_status().unwrap()
    }

    fn scrub(raid: &mut LibSRaid, dry_run: bool) -> ScrubStatus {
        raid.scrub(dry_run).unwrap();
        let status = finish(raid);
        assert_eq!(status.state, JobState::Completed, "{:?}", status);
        assert_eq!(status.dry_run, dry_run);
        assert_eq!(status.completed_superblocks, status.total_superblocks);
        status
    }

    /// Reads a file, which must not need any help from parity.
    fn assert_undamaged(raid: &mut LibSRaid, name: &str) {
        let read = raid.read_file(Path::new(name)).unwrap();
        assert!(read.whole_file_hash_match);
        assert_eq!(read.reallocated_superblocks, 0);
    }

    #[test]
    fn repairs_unless_dry_run() {
        let mut pool = create_pool();
        pool.add_file("a").unwrap();
        pool.add_file("b").unwrap();
        pool.corrupt(0, 0);
        pool.corrupt(2, 1);
        // Unused, hence ignored.
        pool.corrupt(0, 6);

        for dry_run in [true, true, false] {
            let status = scrub(&mut pool.raid, dry_run);
            assert_eq!(status.total_superblocks, 2 * FILE_SUPERBLOCKS);
            assert_eq!(status.repairable_or_repaired_blocks, 2);
            assert_eq!(status.repairable_or_repaired_files, 1);
            assert!(status.damaged_files.is_empty());
            assert_eq!(status.write_errors, 0);
        }
        let status = scrub(&mut pool.raid, true);
        assert_eq!(status.repairable_or_repaired_blocks, 0);
        assert_undamaged(&mut pool.raid, "a");
        assert_undamaged(&mut pool.raid, "b");
    }

    #[test]
    fn reports_unrecoverable_files() {
        let mut pool = create_pool();
        pool.add_file("a").unwrap();
        pool.corrupt(0, 0);
        pool.corrupt(1, 0);
        pool.corrupt(0, 1);
        let status = scrub(&mut pool.raid, false);
        assert_eq!(status.damaged_files, [PathBuf::from("physical_file_1")]);
        assert_eq!(status.repairable_or_repaired_files, 0);
        assert_eq!(status.repairable_or_repaired_blocks, 1);
    }

    #[test]
    fn rebuilds_replaced_disk() {
        let mut pool = create_pool();
        pool.add_file("a").unwrap();
        let blank = std::fs::File::create(&pool.disk_paths[1]).unwrap();
        blank.set_len(NUM_SUPERBLOCKS * BLOCK_SIZE).unwrap();
        let status = scrub(&mut pool.raid, false);
        let expected = FILE_SUPERBLOCKS * SUBBLOCKS_PER_BLOCK as u64;
        assert_eq!(status.repairable_or_repaired_blocks, expected);
        assert_undamaged(&mut pool.raid, "a");
    }

    #[test]
    fn survives_failing_io() {
        let mut pool = create_pool();
        pool.add_file("a").unwrap();
        // The read is repaired by rewriting the block; the write never returns.
        let disks = pool.faulty_disks(|write, offset| match offset / BLOCK_SIZE {
            0 if !write => Some(Fault::Fail),
            1 if !write => Some(Fault::Hang),
            1 => Some(Fault::Hang),
            _ => None,
        });
        pool.raid.scrub_with(false, disks).unwrap();
        let status = finish(&pool.raid);
        assert_eq!(status.state, JobState::Completed, "{:?}", status);
        assert_eq!(status.write_errors, 1);
        assert_eq!(status.repairable_or_repaired_files, 1);
        assert_eq!(pool.read_errors(), [0, MAX_READ_ERRORS, 0, 0, 0, 0, 0, 0]);
    }

    #[test]
    fn unreadable_block_is_not_replaced_in_part() {
        let mut pool = create_pool();
        pool.add_file("a").unwrap();
        pool.corrupt(0, 0);
        let before = std::fs::read(&pool.disk_paths[1]).unwrap();
        let disks =
            pool.faulty_disks(|write, offset| (!write && offset == 0).then_some(Fault::Fail));
        pool.raid.scrub_with(false, disks).unwrap();
        let status = finish(&pool.raid);
        assert_eq!(status.damaged_files.len(), 1);
        assert!(before == std::fs::read(&pool.disk_paths[1]).unwrap());
    }

    #[test]
    fn leaves_superblocks_alone_that_were_freed_meanwhile() {
        let mut pool = create_pool();
        pool.add_file("a").unwrap();
        pool.add_file("b").unwrap();
        pool.corrupt(0, 0);
        let before = std::fs::read(&pool.disk_paths[0]).unwrap();
        // Superblock 0 has been read by the time 1 is.
        let gate = pool.start_gated(false, 1, |raid, disks| raid.scrub_with(false, disks));
        pool.raid.delete_file(Path::new("a")).unwrap();
        gate.open();
        let status = finish(&pool.raid);
        assert_eq!(status.state, JobState::Completed);
        assert_eq!(status.repairable_or_repaired_blocks, 0);
        assert!(before == std::fs::read(&pool.disk_paths[0]).unwrap());
    }

    #[test]
    fn resumes_on_open() {
        let mut pool = create_pool();
        pool.add_file("a").unwrap();
        pool.add_file("b").unwrap();
        for superblock in 0..2 * FILE_SUPERBLOCKS {
            pool.corrupt(0, superblock);
        }
        let gate = pool.start_gated(false, 2, |raid, disks| raid.scrub_with(false, disks));
        pool.interrupt(gate);
        let status = pool.raid.scrub_status().unwrap();
        assert_eq!(status.state, JobState::Interrupted);
        let completed = status.completed_superblocks;
        assert!(completed > 0 && completed < 4, "{:?}", status);
        assert_eq!(status.repairable_or_repaired_blocks, completed);
        assert!(pool.raid.scrub(true).is_err());

        let raid = LibSRaid::open(&pool.db_path).unwrap();
        let status = finish(&raid);
        assert_eq!(status.state, JobState::Completed);
        assert!(!status.dry_run);
        assert_eq!(status.repairable_or_repaired_blocks, 4);
        assert_eq!(status.repairable_or_repaired_files, 2);
        assert_undamaged(&mut pool.raid, "a");
        assert_undamaged(&mut pool.raid, "b");
    }

    #[test]
    fn can_be_cancelled() {
        let mut pool = create_pool();
        pool.add_file("a").unwrap();
        pool.add_file("b").unwrap();
        let gate = pool.start_gated(false, 2, |raid, disks| raid.scrub_with(true, disks));
        assert!(pool.raid.burn_in().is_err());
        pool.raid.ensure_writable().unwrap();
        assert!(pool.raid.cancel_scrub().unwrap());
        gate.open();
        let status = finish(&pool.raid);
        assert_eq!(status.state, JobState::Cancelled);
        assert!(status.completed_superblocks < 4);
        scrub(&mut pool.raid, false);
    }
}
