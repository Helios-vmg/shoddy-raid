//! Burn-in: an initial pass that writes random data to every unused superblock
//! in the pool, and a check that afterwards reads the whole pool back.

use crate::db::{self, MAX_READ_ERRORS};
use crate::disk::encode_superblock;
use crate::job::{Context, Job, JobState, Outcome};
use crate::timed_io::{
    IoError, Op, Pending, TimedDisk, collect_blocks, on_all_disks, submit_superblock_read, wait_all,
};
use crate::{BLOCK_SIZE, DATA_SIZE, HASH_BYTES, LibSRaid, SUBBLOCK_SIZE, SUBBLOCKS_PER_BLOCK};
use anyhow::{Result, anyhow};
use rand::rngs::StdRng;
use rand::{RngCore, SeedableRng};
use rusqlite::{Connection, OptionalExtension};
use std::sync::Arc;
use std::time::Instant;

// Fields in the state table. Both jobs have the first two.
/// Every superblock below this ID has been dealt with.
const CURSOR: &str = "cursor";
const TOTAL: &str = "total_superblocks";
// Of the burn-in:
const COMPLETED: &str = "completed_superblocks";
const WRITE_ERRORS: &str = "write_errors";
// Of the check:
const SCANNED: &str = "scanned_superblocks";
const UNVERIFIED: &str = "unverified_superblocks";
const DEGRADED: &str = "degraded_superblocks";
const UNREADABLE: &str = "unreadable_superblocks";
const BYTES_READ: &str = "raw_bytes_read";
const ELAPSED: &str = "elapsed_seconds";

/// Progress of the current burn-in, or the outcome of the last one. Updated
/// every few seconds.
#[derive(Debug, Clone)]
pub struct BurnInStatus {
    /// The pool is read-only while this is `Running`, `Interrupted` or
    /// `Cancelling`.
    pub state: JobState,
    /// Superblocks to be written: those unused when the burn-in started.
    pub total_superblocks: u64,
    /// Superblocks dealt with so far, including those that failed.
    pub completed_superblocks: u64,
    /// Superblocks that couldn't be written to every disk, plus failed flushes.
    pub write_errors: u64,
    /// Why the burn-in failed or could not be resumed.
    pub error: Option<String>,
}

/// Progress of the current burn-in check, or the outcome of the last one.
/// Updated every few seconds.
#[derive(Debug, Clone)]
pub struct BurnInCheckStatus {
    pub state: JobState,
    /// Superblocks to be scanned, as of when the check started.
    pub total_superblocks: u64,
    pub scanned_superblocks: u64,
    /// Of the scanned superblocks, the unused ones the burn-in never got to.
    /// With nothing known about their contents, they were only checked for
    /// being readable.
    pub unverified_superblocks: u64,
    /// Superblocks with damage that parity can make up for.
    pub degraded_superblocks: u64,
    /// Superblocks with damage beyond what parity can make up for. A block that
    /// can't be read in full counts as entirely damaged.
    pub unreadable_superblocks: u64,
    pub raw_bytes_read: u64,
    /// Time spent so far, not counting any during which it was interrupted.
    pub elapsed_seconds: f64,
    /// Why the check failed or could not be resumed.
    pub error: Option<String>,
}

/// Fails if the pool is read-only because of a burn-in.
pub(crate) fn ensure_inactive(conn: &Connection) -> Result<()> {
    if Job::BurnIn.is_active(conn)? {
        return Err(anyhow!(
            "The pool is being burnt in. Writing is not possible until that finishes or is cancelled"
        ));
    }
    Ok(())
}

impl LibSRaid {
    /// Fails if the pool is being burnt in, during which it is read-only.
    pub fn ensure_writable(&self) -> Result<()> {
        ensure_inactive(&self.conn)
    }

    /// Starts writing random data to every unused superblock in the pool, in a
    /// background thread. The pool is read-only until that finishes or is
    /// cancelled. Use [`LibSRaid::burn_in_status`] to follow its progress.
    ///
    /// If the process ends first, the burn-in resumes the next time the pool is
    /// opened. The same goes for dropping this `LibSRaid`, which stops the
    /// thread. Calling this after a burn-in has ended, for whatever reason,
    /// starts over.
    ///
    /// A superblock that can't be written has its `read_errors` counter
    /// incremented. If a write had to be abandoned, the superblock is retired
    /// altogether: the disk could still execute the write at any later time,
    /// destroying whatever had been stored there since.
    ///
    /// Fails if a burn-in or another job is already active, or if any disk
    /// returned by [`LibSRaid::open_pool_disks`] is still open.
    pub fn burn_in(&mut self) -> Result<()> {
        let disks = self.timed_disks()?;
        self.burn_in_with(disks)
    }

    pub(crate) fn burn_in_with(&mut self, disks: Vec<TimedDisk>) -> Result<()> {
        let lock = self.lock_for_job(Job::BurnIn)?;
        if Arc::strong_count(&self.write_lease) > 1 {
            return Err(anyhow!("The pool's disks are open for writing, e.g. by an upload in progress"));
        }
        self.start_job(Job::BurnIn, lock, disks, |tx| {
            let total = db::count_free_superblocks_with_tx(tx)?;
            Job::BurnIn.set(tx, TOTAL, total)?;
            for field in [CURSOR, COMPLETED, WRITE_ERRORS] {
                Job::BurnIn.set(tx, field, 0)?;
            }
            Ok(())
        })
    }

    /// Tells the burn-in to stop, and returns immediately. It's first done with
    /// the superblock being written, which takes as long as the IO timeouts allow
    /// if a disk isn't responding. Until then its state is
    /// [`JobState::Cancelling`], and the pool remains read-only. Returns false if
    /// there was nothing to cancel.
    pub fn cancel_burn_in(&mut self) -> Result<bool> {
        self.cancel_job(Job::BurnIn)
    }

    /// Returns the progress of the burn-in, or the outcome of the last one.
    pub fn burn_in_status(&self) -> Result<BurnInStatus> {
        let tx = self.conn.unchecked_transaction()?;
        let (state, error) = self.job_state(&tx, Job::BurnIn)?;
        Ok(BurnInStatus {
            state,
            total_superblocks: Job::BurnIn.count(&tx, TOTAL)?,
            completed_superblocks: Job::BurnIn.count(&tx, COMPLETED)?,
            write_errors: Job::BurnIn.count(&tx, WRITE_ERRORS)?,
            error,
        })
    }

    /// Starts reading the entire pool, used and unused superblocks alike, in a
    /// background thread, incrementing the `read_errors` counter of every
    /// superblock that is degraded or can't be read. Nothing is repaired. Unused
    /// superblocks that have already been retired because of their errors are
    /// skipped. Use [`LibSRaid::burn_in_check_status`] to follow its progress.
    ///
    /// Unlike during the burn-in itself, the pool remains writable. The check is
    /// resumed under the same circumstances as the burn-in.
    ///
    /// Fails if a burn-in check or another job is already active.
    pub fn burn_in_check(&mut self) -> Result<()> {
        let disks = self.timed_disks()?;
        self.burn_in_check_with(disks)
    }

    pub(crate) fn burn_in_check_with(&mut self, disks: Vec<TimedDisk>) -> Result<()> {
        let lock = self.lock_for_job(Job::BurnInCheck)?;
        self.start_job(Job::BurnInCheck, lock, disks, |tx| {
            let total: i64 = tx.query_row(
                "SELECT COUNT(*) FROM superblocks \
                 WHERE physical_file_id IS NOT NULL OR read_errors < ?1",
                [MAX_READ_ERRORS],
                |row| row.get(0),
            )?;
            Job::BurnInCheck.set(tx, TOTAL, total)?;
            for field in [
                CURSOR, SCANNED, UNVERIFIED, DEGRADED, UNREADABLE, BYTES_READ, ELAPSED,
            ] {
                Job::BurnInCheck.set(tx, field, 0)?;
            }
            Ok(())
        })
    }

    /// Tells the burn-in check to stop, in the same way as
    /// [`LibSRaid::cancel_burn_in`]. Errors found so far remain counted.
    pub fn cancel_burn_in_check(&mut self) -> Result<bool> {
        self.cancel_job(Job::BurnInCheck)
    }

    /// Returns the progress of the burn-in check, or the outcome of the last one.
    pub fn burn_in_check_status(&self) -> Result<BurnInCheckStatus> {
        let tx = self.conn.unchecked_transaction()?;
        let (state, error) = self.job_state(&tx, Job::BurnInCheck)?;
        let count = |field| Job::BurnInCheck.count(&tx, field);
        Ok(BurnInCheckStatus {
            state,
            total_superblocks: count(TOTAL)?,
            scanned_superblocks: count(SCANNED)?,
            unverified_superblocks: count(UNVERIFIED)?,
            degraded_superblocks: count(DEGRADED)?,
            unreadable_superblocks: count(UNREADABLE)?,
            raw_bytes_read: count(BYTES_READ)?,
            elapsed_seconds: Job::BurnInCheck.get(&tx, ELAPSED)?.unwrap_or(0.0),
            error,
        })
    }
}

/// A superblock ID, and the block to be written to each disk.
type EncodedSuperblock = (i64, Vec<Vec<u8>>);

struct BurnIn<'a> {
    ctx: &'a mut Context,
    rng: StdRng,
    cursor: i64,
    completed: i64,
    write_errors: i64,
}

pub(crate) fn run_burn_in(ctx: &mut Context) -> Result<Outcome> {
    let count = |field| Job::BurnIn.count(&ctx.conn, field).map(|n| n as i64);
    BurnIn {
        cursor: count(CURSOR)?,
        completed: count(COMPLETED)?,
        write_errors: count(WRITE_ERRORS)?,
        rng: StdRng::from_entropy(),
        ctx,
    }
    .run()
}

impl BurnIn<'_> {
    fn run(&mut self) -> Result<Outcome> {
        let mut next = self.encode_next(self.cursor)?;
        while let Some((id, blocks)) = next {
            if let Some(outcome) = self.ctx.interruption()? {
                self.checkpoint()?;
                return Ok(outcome);
            }

            let offset = id as u64 * BLOCK_SIZE;
            let pending = self
                .ctx
                .disks
                .iter_mut()
                .zip(blocks)
                .map(|(disk, data)| disk.submit(Op::Write { offset, data }))
                .collect();
            // Get the next one ready while the disks are busy. Errors have to
            // wait: this must not return with writes in progress.
            let encoded = self.encode_next(id + 1);
            self.finish_write(id, pending)?;
            next = encoded?;

            self.cursor = id + 1;
            self.completed += 1;
            if self.ctx.checkpoint_due() {
                self.checkpoint()?;
            }
        }

        self.cursor = self.ctx.geom.num_superblocks() as i64;
        if !self.checkpoint()? {
            return Err(anyhow!("Failed to flush the disks"));
        }
        Ok(Outcome::Completed)
    }

    /// Finds the next unused superblock and fills it with random data.
    fn encode_next(&mut self, from: i64) -> Result<Option<EncodedSuperblock>> {
        let id: Option<i64> = self
            .ctx
            .conn
            .prepare_cached(
                "SELECT id FROM superblocks WHERE id >= ?1 AND physical_file_id IS NULL \
                 AND read_errors < ?2 ORDER BY id LIMIT 1",
            )?
            .query_row((from, MAX_READ_ERRORS), |row| row.get(0))
            .optional()?;
        Ok(id.map(|id| {
            let mut data = vec![0u8; self.ctx.geom.superblock_size() as usize];
            self.rng.fill_bytes(&mut data);
            (id, encode_superblock(data, &self.ctx.geom))
        }))
    }

    fn finish_write(&mut self, id: i64, pending: Vec<Result<Pending>>) -> Result<()> {
        let results = wait_all(&mut self.ctx.disks, pending);
        let abandoned = results
            .iter()
            .any(|r| matches!(r, Ok(Err(IoError::Abandoned))));
        let failed = results.iter().any(|r| matches!(r, Ok(Err(_))));
        if failed {
            self.write_errors += 1;
            self.ctx.conn.execute(
                "UPDATE superblocks SET read_errors = \
                 CASE WHEN ?1 THEN MAX(read_errors, ?2) ELSE read_errors + 1 END WHERE id = ?3",
                (abandoned, MAX_READ_ERRORS, id),
            )?;
        }
        for result in results {
            let _ = result?;
        }
        Ok(())
    }

    /// Flushes the disks and records the progress made. If they can't be
    /// flushed, the progress is left for a later checkpoint to record, and this
    /// returns false.
    fn checkpoint(&mut self) -> Result<bool> {
        let flushed = on_all_disks(&mut self.ctx.disks, || Op::Sync)?
            .iter()
            .all(|r| r.is_ok());
        if !flushed {
            self.write_errors += 1;
        }
        let tx = self.ctx.write_transaction()?;
        if flushed {
            Job::BurnIn.set(&tx, CURSOR, self.cursor)?;
            Job::BurnIn.set(&tx, COMPLETED, self.completed)?;
        }
        Job::BurnIn.set(&tx, WRITE_ERRORS, self.write_errors)?;
        tx.commit()?;
        Ok(flushed)
    }
}

#[derive(Debug, PartialEq)]
enum Health {
    Intact,
    Degraded,
    Unreadable,
}

impl Health {
    fn from_damaged_members(count: usize) -> Self {
        match count {
            0 => Health::Intact,
            1 => Health::Degraded,
            _ => Health::Unreadable,
        }
    }
}

/// Judges a superblock by the block read from each disk, `None` being one that
/// couldn't be read. If `verify` is false, the contents are not looked at.
fn examine(blocks: &[Option<Vec<u8>>], verify: bool) -> Health {
    let missing = blocks.iter().filter(|b| b.is_none()).count();
    if !verify || missing > 1 {
        return Health::from_damaged_members(missing);
    }

    let mut health = Health::from_damaged_members(missing);
    let subblock_size = SUBBLOCK_SIZE as usize;
    for i in 0..SUBBLOCKS_PER_BLOCK {
        let mut damaged = missing;
        let mut xor = vec![0u8; subblock_size];
        for block in blocks.iter().flatten() {
            let subblock = &block[i * subblock_size..][..subblock_size];
            let hash = &block[DATA_SIZE as usize + i * HASH_BYTES..][..HASH_BYTES];
            if blake3::hash(subblock).as_bytes() != hash {
                damaged += 1;
            }
            for (x, byte) in xor.iter_mut().zip(subblock) {
                *x ^= byte;
            }
        }
        // Every hash matching but not the parity means that a disk returned
        // stale data, having silently dropped a write.
        if damaged == 0 && xor.iter().any(|&x| x != 0) {
            damaged = 1;
        }
        match Health::from_damaged_members(damaged) {
            Health::Intact => {}
            Health::Degraded => health = Health::Degraded,
            Health::Unreadable => return Health::Unreadable,
        }
    }
    health
}

/// A scan of the entire pool.
struct Check<'a> {
    ctx: &'a mut Context,
    /// Unused superblocks from this ID on were not reached by the burn-in.
    burnt_in: i64,
    cursor: i64,
    scanned: i64,
    unverified: i64,
    degraded: i64,
    unreadable: i64,
    bytes_read: i64,
    /// Time spent before being resumed.
    elapsed_before: f64,
    start: Instant,
    /// Superblocks whose counters are yet to be incremented.
    unrecorded: Vec<i64>,
}

/// A superblock being (`Vec<Pending>`) or having been (`Blocks`) read.
struct Scanned<T> {
    id: i64,
    verify: bool,
    blocks: T,
}
type Blocks = Vec<Option<Vec<u8>>>;

pub(crate) fn run_check(ctx: &mut Context) -> Result<Outcome> {
    let count = |field| Job::BurnInCheck.count(&ctx.conn, field).map(|n| n as i64);
    let mut check = Check {
        burnt_in: Job::BurnIn.count(&ctx.conn, CURSOR)? as i64,
        cursor: count(CURSOR)?,
        scanned: count(SCANNED)?,
        unverified: count(UNVERIFIED)?,
        degraded: count(DEGRADED)?,
        unreadable: count(UNREADABLE)?,
        bytes_read: count(BYTES_READ)?,
        elapsed_before: Job::BurnInCheck.get(&ctx.conn, ELAPSED)?.unwrap_or(0.0),
        start: Instant::now(),
        unrecorded: Vec::new(),
        ctx,
    };
    let outcome = check.run();
    // Whatever was found counts, even if the scan couldn't be finished.
    check.checkpoint()?;
    outcome
}

impl Check<'_> {
    fn run(&mut self) -> Result<Outcome> {
        let mut current = self.start_reading(self.cursor)?.map(|r| self.finish_reading(r));
        while let Some(superblock) = current {
            if let Some(outcome) = self.ctx.interruption()? {
                return Ok(outcome);
            }
            let Scanned { id, verify, blocks } = superblock;
            // Keep the disks busy while examining what they returned.
            let next = self.start_reading(id + 1);
            let mut health = examine(&blocks, verify);
            let next = next.map(|next| next.map(|r| self.finish_reading(r)));

            // The superblock may have been being written to when it was read. If
            // so, that's over by now.
            if health != Health::Intact
                && blocks.iter().all(|b| b.is_some())
                && let Ok(pending) = submit_superblock_read(&mut self.ctx.disks, id as u64)
            {
                health = examine(&collect_blocks(&mut self.ctx.disks, pending), verify);
            }

            self.scanned += 1;
            self.unverified += !verify as i64;
            self.bytes_read += blocks.iter().flatten().count() as i64 * BLOCK_SIZE as i64;
            match health {
                Health::Intact => {}
                Health::Degraded => self.degraded += 1,
                Health::Unreadable => self.unreadable += 1,
            }
            if health != Health::Intact {
                self.unrecorded.push(id);
            }
            self.cursor = id + 1;
            if self.ctx.checkpoint_due() {
                self.checkpoint()?;
            }
            current = next?;
        }
        Ok(Outcome::Completed)
    }

    /// Starts reading the first superblock to be scanned from the given ID on.
    fn start_reading(&mut self, from: i64) -> Result<Option<Scanned<Vec<Pending>>>> {
        let next: Option<(i64, bool)> = self
            .ctx
            .conn
            .prepare_cached(
                "SELECT id, physical_file_id IS NOT NULL FROM superblocks WHERE id >= ?1 \
                 AND (physical_file_id IS NOT NULL OR read_errors < ?2) ORDER BY id LIMIT 1",
            )?
            .query_row((from, MAX_READ_ERRORS), |row| {
                Ok((row.get(0)?, row.get(1)?))
            })
            .optional()?;
        let Some((id, used)) = next else {
            return Ok(None);
        };
        Ok(Some(Scanned {
            id,
            verify: used || id < self.burnt_in,
            blocks: submit_superblock_read(&mut self.ctx.disks, id as u64)?,
        }))
    }

    fn finish_reading(&mut self, reading: Scanned<Vec<Pending>>) -> Scanned<Blocks> {
        Scanned {
            id: reading.id,
            verify: reading.verify,
            blocks: collect_blocks(&mut self.ctx.disks, reading.blocks),
        }
    }

    /// Records the progress made along with the errors found, so that no error
    /// is counted twice or not at all if the check is interrupted.
    fn checkpoint(&mut self) -> Result<()> {
        let tx = self.ctx.write_transaction()?;
        for id in &self.unrecorded {
            tx.prepare_cached("UPDATE superblocks SET read_errors = read_errors + 1 WHERE id = ?1")?
                .execute([id])?;
        }
        for (field, value) in [
            (CURSOR, self.cursor),
            (SCANNED, self.scanned),
            (UNVERIFIED, self.unverified),
            (DEGRADED, self.degraded),
            (UNREADABLE, self.unreadable),
            (BYTES_READ, self.bytes_read),
        ] {
            Job::BurnInCheck.set(&tx, field, value)?;
        }
        let elapsed = self.elapsed_before + self.start.elapsed().as_secs_f64();
        Job::BurnInCheck.set(&tx, ELAPSED, elapsed)?;
        tx.commit()?;
        self.unrecorded.clear();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::PoolGeometry;
    use crate::test_util::*;
    use std::path::Path;

    fn finish_burn_in(raid: &LibSRaid) -> BurnInStatus {
        wait_for(|| raid.burn_in_status().unwrap().state);
        raid.burn_in_status().unwrap()
    }

    fn finish_check(raid: &LibSRaid) -> BurnInCheckStatus {
        wait_for(|| raid.burn_in_check_status().unwrap().state);
        raid.burn_in_check_status().unwrap()
    }

    /// Burns in the pool, which must go well.
    fn burn_in(raid: &mut LibSRaid) {
        raid.burn_in().unwrap();
        let status = finish_burn_in(raid);
        assert_eq!(status.state, JobState::Completed, "{:?}", status);
        assert_eq!(status.write_errors, 0);
    }

    /// Checks the pool, which must turn up nothing.
    fn assert_clean(raid: &mut LibSRaid) {
        raid.burn_in_check().unwrap();
        let status = finish_check(raid);
        assert_eq!(status.state, JobState::Completed, "{:?}", status);
        assert_eq!(status.total_superblocks, NUM_SUPERBLOCKS);
        assert_eq!(status.scanned_superblocks, NUM_SUPERBLOCKS);
        assert_eq!(status.unverified_superblocks, 0);
        assert_eq!(status.degraded_superblocks, 0);
        assert_eq!(status.unreadable_superblocks, 0);
        let size = NUM_SUPERBLOCKS * BLOCK_SIZE * NUM_DISKS as u64;
        assert_eq!(status.raw_bytes_read, size);
    }

    #[test]
    fn writes_unused_superblocks_only() {
        let mut pool = create_pool();
        pool.add_file("before").unwrap();
        let status = pool.raid.burn_in_status().unwrap();
        assert_eq!(status.state, JobState::NotStarted);

        burn_in(&mut pool.raid);
        // The file takes up two superblocks.
        let status = pool.raid.burn_in_status().unwrap();
        assert_eq!(status.total_superblocks, NUM_SUPERBLOCKS - 2);
        assert_eq!(status.completed_superblocks, NUM_SUPERBLOCKS - 2);

        assert_clean(&mut pool.raid);
        assert_eq!(pool.read_errors(), [0; NUM_SUPERBLOCKS as usize]);

        let read = pool.raid.read_file(Path::new("before")).unwrap();
        assert!(read.whole_file_hash_match);
        assert_eq!(read.reallocated_superblocks, 0);
        pool.add_file("after").unwrap();
    }

    #[test]
    fn rejects_writes_while_running() {
        let mut pool = create_pool();
        pool.add_file("file").unwrap();
        pool.corrupt(0, 0);
        let gate = pool.start_gated(true, 3, LibSRaid::burn_in_with);

        let file = Path::new("file");
        assert!(pool.add_file("other").is_err());
        assert!(pool.raid.create_directory(Path::new("dir")).is_err());
        assert!(pool.raid.delete_file(file).is_err());
        assert!(pool.raid.delete_directory(Path::new("dir")).is_err());
        assert!(pool.raid.write_superblock(5, vec![0]).is_err());
        assert!(pool.raid.open_pool_disks().is_err());
        assert!(pool.raid.scrub(false).is_err());
        assert!(pool.raid.burn_in().is_err());
        assert!(pool.raid.burn_in_check().is_err());

        // Including those that don't go through LibSRaid's methods.
        let tx = pool.raid.conn().transaction().unwrap();
        let id = db::get_file_id_with_tx(&tx, &["file"]).unwrap().unwrap();
        assert!(db::delete_file_with_tx(&tx, id).is_err());
        assert!(db::ensure_path(&tx, &["a", "b"]).is_err());
        assert!(db::get_free_superblocks_with_tx(&tx, 1).is_err());
        assert!(db::get_free_superblocks_except_with_tx(&tx, 1, &Default::default()).is_err());
        drop(tx);

        // Reading works, but doesn't move damaged superblocks.
        let read = pool.raid.read_file(file).unwrap();
        assert!(read.whole_file_hash_match);
        assert_eq!(read.reallocated_superblocks, 0);
        assert_eq!(read.pending_recovery_superblocks, 1);

        assert!(!pool.raid.cancel_burn_in_check().unwrap());
        assert!(pool.raid.cancel_burn_in().unwrap());
        let status = pool.raid.burn_in_status().unwrap();
        assert_eq!(status.state, JobState::Cancelling);
        assert!(pool.raid.ensure_writable().is_err());
        gate.open();
        assert_eq!(finish_burn_in(&pool.raid).state, JobState::Cancelled);
        assert!(!pool.raid.cancel_burn_in().unwrap());
        pool.add_file("other").unwrap();
    }

    #[test]
    fn does_not_start_while_disks_are_open_for_writing() {
        let mut pool = create_pool();
        let disks = pool.raid.open_pool_disks().unwrap();
        assert!(pool.raid.burn_in().is_err());
        pool.raid.ensure_writable().unwrap();
        drop(disks);
        burn_in(&mut pool.raid);
    }

    #[test]
    fn resumes_on_open() {
        let mut pool = create_pool();
        let gate = pool.start_gated(true, 2, LibSRaid::burn_in_with);

        // Not taken over while it's still running.
        let other = LibSRaid::open(&pool.db_path).unwrap();
        assert!(other.worker.is_none());
        assert_eq!(other.burn_in_status().unwrap().state, JobState::Running);

        pool.interrupt(gate);
        let status = other.burn_in_status().unwrap();
        assert_eq!(status.state, JobState::Interrupted);
        assert_eq!(status.completed_superblocks, 3);
        assert!(other.ensure_writable().is_err());

        let mut raid = LibSRaid::open(&pool.db_path).unwrap();
        assert!(raid.worker.is_some());
        let status = finish_burn_in(&raid);
        assert_eq!(status.state, JobState::Completed);
        assert_eq!(status.completed_superblocks, NUM_SUPERBLOCKS);
        assert_clean(&mut raid);
    }

    #[test]
    fn missing_disk_does_not_lose_progress_on_resume() {
        let mut pool = create_pool();
        let gate = pool.start_gated(true, 2, LibSRaid::burn_in_with);
        pool.interrupt(gate);

        let away = pool.dir.path().join("away");
        std::fs::rename(&pool.disk_paths[1], &away).unwrap();
        let mut raid = LibSRaid::open(&pool.db_path).unwrap();
        let status = finish_burn_in(&raid);
        assert_eq!(status.state, JobState::Interrupted);
        assert!(status.error.is_some());
        // Only one job may be unfinished at a time.
        assert!(raid.burn_in_check().is_err());
        assert!(raid.scrub(true).is_err());

        std::fs::rename(&away, &pool.disk_paths[1]).unwrap();
        raid.burn_in().unwrap();
        let status = finish_burn_in(&raid);
        assert_eq!(status.state, JobState::Completed);
        assert!(status.error.is_none());
        assert_eq!(status.completed_superblocks, NUM_SUPERBLOCKS);
    }

    #[test]
    fn interrupted_burn_in_can_be_cancelled() {
        let mut pool = create_pool();
        let gate = pool.start_gated(true, 2, LibSRaid::burn_in_with);
        pool.interrupt(gate);
        // With no one running it, this takes effect right away.
        assert!(pool.raid.cancel_burn_in().unwrap());
        let status = pool.raid.burn_in_status().unwrap();
        assert_eq!(status.state, JobState::Cancelled);
        pool.raid.ensure_writable().unwrap();
        assert!(LibSRaid::open(&pool.db_path).unwrap().worker.is_none());
    }

    #[test]
    fn opening_migrates_pools_without_state_table() {
        let pool = create_pool();
        pool.raid.conn.execute_batch("DROP TABLE state").unwrap();
        let mut raid = LibSRaid::open(&pool.db_path).unwrap();
        raid.ensure_writable().unwrap();
        burn_in(&mut raid);
    }

    #[test]
    fn hanging_write_retires_superblock() {
        let mut pool = create_pool();
        let disks = pool
            .faulty_disks(|write, offset| (write && offset == 2 * BLOCK_SIZE).then_some(Fault::Hang));
        pool.raid.burn_in_with(disks).unwrap();
        let status = finish_burn_in(&pool.raid);
        assert_eq!(status.state, JobState::Completed, "{:?}", status);
        assert_eq!(status.write_errors, 1);
        assert_eq!(pool.read_errors(), [0, 0, MAX_READ_ERRORS, 0, 0, 0, 0, 0]);
    }

    #[test]
    fn failed_write_is_counted() {
        let mut pool = create_pool();
        let disks = pool
            .faulty_disks(|write, offset| (write && offset == 2 * BLOCK_SIZE).then_some(Fault::Fail));
        pool.raid.burn_in_with(disks).unwrap();
        assert_eq!(finish_burn_in(&pool.raid).state, JobState::Completed);
        assert_eq!(pool.read_errors(), [0, 0, 1, 0, 0, 0, 0, 0]);
    }

    #[test]
    fn unresponsive_disk_fails_burn_in() {
        let mut pool = create_pool();
        let disks = pool.faulty_disks(|write, _| write.then_some(Fault::Hang));
        pool.raid.burn_in_with(disks).unwrap();
        let status = finish_burn_in(&pool.raid);
        assert_eq!(status.state, JobState::Failed);
        assert!(status.error.unwrap().contains("not responding"));
        pool.raid.ensure_writable().unwrap();
    }

    #[test]
    fn check_counts_damage() {
        let mut pool = create_pool();
        burn_in(&mut pool.raid);
        pool.corrupt(0, 1);
        pool.corrupt(0, 3);
        pool.corrupt(2, 3);

        let disks = pool.faulty_disks(|write, offset| match offset / BLOCK_SIZE {
            5 if !write => Some(Fault::Hang),
            6 if !write => Some(Fault::Fail),
            _ => None,
        });
        pool.raid.burn_in_check_with(disks).unwrap();
        let status = finish_check(&pool.raid);
        assert_eq!(status.state, JobState::Completed, "{:?}", status);
        assert_eq!(status.scanned_superblocks, NUM_SUPERBLOCKS);
        assert_eq!(status.degraded_superblocks, 3);
        assert_eq!(status.unreadable_superblocks, 1);
        assert_eq!(pool.read_errors(), [0, 1, 0, 1, 0, 1, 1, 0]);
    }

    #[test]
    fn check_records_errors_found_before_disk_is_given_up_on() {
        let mut pool = create_pool();
        let disks = pool.faulty_disks(|_, _| Some(Fault::Hang));
        pool.raid.burn_in_check_with(disks).unwrap();
        let status = finish_check(&pool.raid);
        assert_eq!(status.state, JobState::Failed);
        assert_eq!(status.degraded_superblocks, 4);
        assert_eq!(pool.read_errors(), [1, 1, 1, 1, 0, 0, 0, 0]);
    }

    #[test]
    fn check_without_burn_in_does_not_count_blank_superblocks() {
        let mut pool = create_pool();
        pool.raid.burn_in_check().unwrap();
        let status = finish_check(&pool.raid);
        assert_eq!(status.state, JobState::Completed);
        assert_eq!(status.unverified_superblocks, NUM_SUPERBLOCKS);
        assert_eq!(pool.read_errors(), [0; NUM_SUPERBLOCKS as usize]);
    }

    #[test]
    fn check_resumes_on_open_without_counting_twice() {
        let mut pool = create_pool();
        burn_in(&mut pool.raid);
        for superblock in 0..NUM_SUPERBLOCKS {
            pool.corrupt(0, superblock);
        }
        let gate = pool.start_gated(false, 4, LibSRaid::burn_in_check_with);
        pool.interrupt(gate);
        let status = pool.raid.burn_in_check_status().unwrap();
        assert_eq!(status.state, JobState::Interrupted);
        let scanned = status.scanned_superblocks;
        assert!(scanned > 0 && scanned < NUM_SUPERBLOCKS, "{:?}", status);
        assert_eq!(status.degraded_superblocks, scanned);

        let raid = LibSRaid::open(&pool.db_path).unwrap();
        let status = finish_check(&raid);
        assert_eq!(status.state, JobState::Completed);
        assert_eq!(status.degraded_superblocks, NUM_SUPERBLOCKS);
        assert_eq!(pool.read_errors(), [1; NUM_SUPERBLOCKS as usize]);
        // The burn-in's own outcome is unaffected.
        assert_eq!(raid.burn_in_status().unwrap().state, JobState::Completed);
    }

    #[test]
    fn check_can_be_cancelled_and_allows_writes() {
        let mut pool = create_pool();
        burn_in(&mut pool.raid);
        let gate = pool.start_gated(false, 4, LibSRaid::burn_in_check_with);
        pool.add_file("file").unwrap();
        assert!(pool.raid.burn_in().is_err());
        assert!(pool.raid.burn_in_check().is_err());

        assert!(pool.raid.cancel_burn_in_check().unwrap());
        gate.open();
        let status = finish_check(&pool.raid);
        assert_eq!(status.state, JobState::Cancelled);
        assert!(status.scanned_superblocks < NUM_SUPERBLOCKS);

        // Starts over, rather than from where it was cancelled.
        assert_clean(&mut pool.raid);
    }

    #[test]
    fn stale_block_is_noticed() {
        let geom = PoolGeometry::new(NUM_DISKS, BLOCK_SIZE);
        let encode = |byte| encode_superblock(vec![byte; geom.superblock_size() as usize], &geom);
        let mut blocks: Vec<_> = encode(1).into_iter().map(Some).collect();
        assert_eq!(examine(&blocks, true), Health::Intact);
        blocks[0] = encode(2).into_iter().next();
        assert_eq!(examine(&blocks, true), Health::Degraded);
    }
}
