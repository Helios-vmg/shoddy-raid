//! Long-running operations on the whole pool, such as the burn-in.
//!
//! A job runs in a background thread and keeps its state in the `state` table,
//! under keys starting with its name. That makes it survive the process running
//! it, and lets any process query or cancel it. Only one job can be active at a
//! time. An OS file lock next to the database tells whether some process is
//! actually running it: unlike anything stored in the database, the lock goes
//! away with its process no matter how that ends.

use crate::device::open_device_uncached;
use crate::timed_io::{DeviceOpener, IoError, Op, TimedDisk, on_all_disks};
use crate::{LibSRaid, PoolGeometry, burn_in, db, scrub};
use anyhow::{Context as _, Result, anyhow};
use rusqlite::types::FromSql;
use rusqlite::{Connection, OptionalExtension, ToSql, Transaction, TransactionBehavior};
use std::fs::{File, TryLockError};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

/// How long a disk may take to fulfill a request before it's given up on.
const IO_TIMEOUT: Duration = Duration::from_secs(30);

/// Progress is recorded after this many superblocks or this much time,
/// whichever comes first. An interrupted job repeats at most this much.
const CHECKPOINT_SUPERBLOCKS: u64 = 256;
const CHECKPOINT_INTERVAL: Duration = Duration::from_secs(5);

// Fields every job has.
const STATE: &str = "state";
const ERROR: &str = "error";

// Values of the STATE field. A job is active during the first two.
const RUNNING: &str = "running";
const CANCELLING: &str = "cancelling";
const CANCELLED: &str = "cancelled";
const COMPLETED: &str = "completed";
const FAILED: &str = "failed";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JobState {
    NotStarted,
    /// In progress, in this process or another.
    Running,
    /// Unfinished, but no process is working on it. It resumes when the pool is
    /// next opened, or by starting it again.
    Interrupted,
    /// Cancelled, but still busy with its last superblock.
    Cancelling,
    Cancelled,
    Completed,
    /// Given up on, e.g. because a disk stopped responding.
    Failed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Job {
    BurnIn,
    BurnInCheck,
    Scrub,
}

impl Job {
    const ALL: [Job; 3] = [Job::BurnIn, Job::BurnInCheck, Job::Scrub];

    fn name(self) -> &'static str {
        match self {
            Job::BurnIn => "burn_in",
            Job::BurnInCheck => "burn_in_check",
            Job::Scrub => "scrub",
        }
    }

    fn run(self, ctx: &mut Context) -> Result<Outcome> {
        match self {
            Job::BurnIn => burn_in::run_burn_in(ctx),
            Job::BurnInCheck => burn_in::run_check(ctx),
            Job::Scrub => scrub::run_scrub(ctx),
        }
    }

    fn key(self, field: &str) -> String {
        format!("{}_{}", self.name(), field)
    }

    pub(crate) fn get<T: FromSql>(self, conn: &Connection, field: &str) -> Result<Option<T>> {
        Ok(conn
            .prepare_cached("SELECT value FROM state WHERE key = ?1")?
            .query_row([self.key(field)], |row| row.get::<_, Option<T>>(0))
            .optional()?
            .flatten())
    }

    pub(crate) fn set(self, conn: &Connection, field: &str, value: impl ToSql) -> Result<()> {
        conn.prepare_cached("INSERT OR REPLACE INTO state (key, value) VALUES (?1, ?2)")?
            .execute((self.key(field), value))?;
        Ok(())
    }

    /// Reads a counter, which is 0 if it was never set.
    pub(crate) fn count(self, conn: &Connection, field: &str) -> Result<u64> {
        Ok(self.get::<i64>(conn, field)?.unwrap_or(0) as u64)
    }

    pub(crate) fn is_active(self, conn: &Connection) -> Result<bool> {
        let state: Option<String> = self.get(conn, STATE)?;
        Ok(matches!(state.as_deref(), Some(RUNNING | CANCELLING)))
    }

    /// Completes a cancellation on behalf of a process that ended in the middle
    /// of it. The caller must hold the lock.
    fn finish_cancelling(self, conn: &Connection) -> Result<()> {
        conn.execute(
            "UPDATE state SET value = ?1 WHERE key = ?2 AND value = ?3",
            (CANCELLED, self.key(STATE), CANCELLING),
        )?;
        Ok(())
    }
}

/// How a job ended, other than by failing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Outcome {
    Completed,
    Cancelled,
    /// Stopped, to be resumed later.
    Interrupted,
}

/// A running job's thread. Dropping it stops the thread and waits for it,
/// leaving the job to be resumed later.
pub(crate) struct Worker {
    shutdown: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}

impl Worker {
    fn is_finished(&self) -> bool {
        self.thread.as_ref().is_none_or(|t| t.is_finished())
    }

    pub(crate) fn request_shutdown(&self) {
        self.shutdown.store(true, Ordering::Relaxed);
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        self.request_shutdown();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

/// Takes the lock that whoever is running a job must hold. Returns `None` if
/// it's taken. Released by dropping it.
fn try_lock(db_path: &Path) -> Result<Option<File>> {
    let mut path = db_path.as_os_str().to_owned();
    path.push(".job.lock");
    let file = File::options()
        .create(true)
        .truncate(false)
        .write(true)
        .open(&path)
        .with_context(|| format!("Failed to open lock file {:?}", path))?;
    match file.try_lock() {
        Ok(()) => Ok(Some(file)),
        Err(TryLockError::WouldBlock) => Ok(None),
        Err(TryLockError::Error(e)) => Err(e).context("Failed to lock the pool"),
    }
}

impl LibSRaid {
    pub(crate) fn timed_disks(&mut self) -> Result<Vec<TimedDisk>> {
        let disks = db::get_disks_with_tx(&self.conn.transaction()?)?;
        Ok(disks
            .into_iter()
            .map(|disk| {
                let name = disk.path.display().to_string();
                let open: DeviceOpener = Arc::new(move || open_device_uncached(&disk.path));
                TimedDisk::new(name, open, IO_TIMEOUT)
            })
            .collect())
    }

    /// Takes the lock in order to start a job. Fails if any job is running, or
    /// if one other than `job` is waiting to be resumed.
    pub(crate) fn lock_for_job(&mut self, job: Job) -> Result<File> {
        let mut active = None;
        for other in Job::ALL {
            if other.is_active(&self.conn)? {
                active = Some(other);
            }
        }
        // Join a thread that's done, or about to be, so its lock is released.
        if active.is_none() || self.worker.as_ref().is_some_and(|w| w.is_finished()) {
            self.worker = None;
        }
        let lock = try_lock(&self.db_path)?;
        match (active, lock) {
            (Some(active), None) => Err(anyhow!("A {} is already running", active.name())),
            (None, None) => Err(anyhow!("Another job is already running")),
            (Some(active), Some(_)) if active != job => {
                Err(anyhow!("An unfinished {} must be cancelled first", active.name()))
            }
            (_, Some(lock)) => {
                job.finish_cancelling(&self.conn)?;
                Ok(lock)
            }
        }
    }

    /// Starts a job, or resumes it if it's active, in which case `init` is not
    /// called. `init` must set every field of the job to its initial value.
    pub(crate) fn start_job(
        &mut self,
        job: Job,
        lock: File,
        disks: Vec<TimedDisk>,
        init: impl FnOnce(&Transaction) -> Result<()>,
    ) -> Result<()> {
        let geom = db::get_geometry_with_tx(&self.conn.transaction()?)?;
        let conn = Connection::open(&self.db_path)
            .with_context(|| format!("Failed to open database at {:?}", self.db_path))?;
        conn.busy_timeout(Duration::from_secs(60))?;

        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let resumed = job.is_active(&tx)?;
        if !resumed {
            job.set(&tx, STATE, RUNNING)?;
            init(&tx)?;
        }
        job.set(&tx, ERROR, None::<String>)?;
        tx.commit()?;

        let shutdown = Arc::new(AtomicBool::new(false));
        let context = Context {
            job,
            conn,
            geom,
            disks,
            shutdown: shutdown.clone(),
            since_checkpoint: 0,
            last_checkpoint: Instant::now(),
            _lock: lock,
        };
        let spawned = std::thread::Builder::new()
            .name(format!("sraid-{}", job.name()))
            .spawn(move || context.run(resumed));
        match spawned {
            Ok(thread) => {
                self.worker = Some(Worker {
                    shutdown,
                    thread: Some(thread),
                });
                Ok(())
            }
            Err(e) => {
                if !resumed {
                    job.set(&self.conn, STATE, FAILED)?;
                }
                Err(e).with_context(|| format!("Failed to start the {} thread", job.name()))
            }
        }
    }

    /// Tells a job to stop, without waiting for it to. Returns false if there was
    /// nothing to cancel.
    pub(crate) fn cancel_job(&mut self, job: Job) -> Result<bool> {
        if !job.is_active(&self.conn)? {
            return Ok(false);
        }
        self.conn.execute(
            "UPDATE state SET value = ?1 WHERE key = ?2 AND value = ?3",
            (CANCELLING, job.key(STATE), RUNNING),
        )?;
        // If it's not running, there's no one else to complete the cancellation.
        if let Some(_lock) = try_lock(&self.db_path)? {
            job.finish_cancelling(&self.conn)?;
        }
        Ok(true)
    }

    /// Returns a job's state, and what went wrong if it failed or could not be
    /// resumed. `tx` must be a transaction, for the result to be consistent.
    pub(crate) fn job_state(
        &self,
        tx: &Transaction,
        job: Job,
    ) -> Result<(JobState, Option<String>)> {
        let state: Option<String> = job.get(tx, STATE)?;
        let state = match state.as_deref() {
            None => JobState::NotStarted,
            Some(RUNNING) => {
                // The transaction keeps the job from recording its end between
                // reading the state and looking at the lock.
                let running_here = self.worker.as_ref().is_some_and(|w| !w.is_finished());
                if !running_here && try_lock(&self.db_path)?.is_some() {
                    JobState::Interrupted
                } else {
                    JobState::Running
                }
            }
            Some(CANCELLING) => JobState::Cancelling,
            Some(CANCELLED) => JobState::Cancelled,
            Some(COMPLETED) => JobState::Completed,
            Some(FAILED) => JobState::Failed,
            Some(other) => return Err(anyhow!("Unknown job state {:?}", other)),
        };
        Ok((state, job.get(tx, ERROR)?))
    }

    /// Resumes whichever job was interrupted, if any. Called on opening the pool.
    pub(crate) fn resume_jobs(&mut self) -> Result<()> {
        for job in Job::ALL {
            if !job.is_active(&self.conn)? {
                continue;
            }
            // If it's locked, it was not interrupted: it's running elsewhere.
            let Some(lock) = try_lock(&self.db_path)? else {
                return Ok(());
            };
            job.finish_cancelling(&self.conn)?;
            // May also have finished elsewhere since the check above.
            if job.is_active(&self.conn)? {
                let disks = self.timed_disks()?;
                return self.start_job(job, lock, disks, |_| Ok(()));
            }
        }
        Ok(())
    }
}

/// What a job has to work with while it runs.
pub(crate) struct Context {
    job: Job,
    pub(crate) conn: Connection,
    pub(crate) geom: PoolGeometry,
    pub(crate) disks: Vec<TimedDisk>,
    shutdown: Arc<AtomicBool>,
    since_checkpoint: u64,
    last_checkpoint: Instant,
    _lock: File,
}

impl Context {
    fn run(mut self, resumed: bool) {
        let job = self.job;
        let (state, error) = match self.probe_disks() {
            // Most likely a disk isn't attached (yet). Don't lose the progress
            // made over that: leave it to be resumed another time.
            Err(e) if resumed => (RUNNING, Some(e)),
            Err(e) => (FAILED, Some(e)),
            Ok(()) => match job.run(&mut self) {
                Ok(Outcome::Completed) => (COMPLETED, None),
                Ok(Outcome::Cancelled) => (CANCELLED, None),
                Ok(Outcome::Interrupted) => (RUNNING, None),
                Err(e) => (FAILED, Some(e)),
            },
        };
        // If the database isn't working, there's nowhere to report that to. The
        // job is then seen as interrupted.
        let _ = self.finish(state, error);
    }

    fn finish(&mut self, state: &str, error: Option<anyhow::Error>) -> Result<()> {
        let job = self.job;
        let tx = self.write_transaction()?;
        if state != RUNNING {
            job.set(&tx, STATE, state)?;
        }
        job.set(&tx, ERROR, error.map(|e| format!("{:#}", e)))?;
        tx.commit()?;
        Ok(())
    }

    fn probe_disks(&mut self) -> Result<()> {
        let results = on_all_disks(&mut self.disks, || Op::Sync)?;
        for (disk, result) in self.disks.iter().zip(results) {
            match result {
                Ok(_) => {}
                Err(IoError::Failed(e)) => {
                    return Err(e.context(format!("Disk {} is not usable", disk.name())));
                }
                Err(IoError::Abandoned) => {
                    return Err(anyhow!("Disk {} is not responding", disk.name()));
                }
            }
        }
        Ok(())
    }

    pub(crate) fn write_transaction(&mut self) -> Result<Transaction<'_>> {
        Ok(self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?)
    }

    /// Returns how the job must end if it has been told to. To be checked for
    /// every superblock.
    pub(crate) fn interruption(&self) -> Result<Option<Outcome>> {
        let state: Option<String> = self.job.get(&self.conn, STATE)?;
        Ok(if state.as_deref() != Some(RUNNING) {
            Some(Outcome::Cancelled)
        } else if self.shutdown.load(Ordering::Relaxed) {
            Some(Outcome::Interrupted)
        } else {
            None
        })
    }

    /// To be called for every superblock. Returns true if it's time to record
    /// the progress made.
    pub(crate) fn checkpoint_due(&mut self) -> bool {
        self.since_checkpoint += 1;
        let due = self.since_checkpoint >= CHECKPOINT_SUPERBLOCKS
            || self.last_checkpoint.elapsed() >= CHECKPOINT_INTERVAL;
        if due {
            self.since_checkpoint = 0;
            self.last_checkpoint = Instant::now();
        }
        due
    }
}
