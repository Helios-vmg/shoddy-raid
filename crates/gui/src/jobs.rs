//! The daemon's background jobs (scrub, burn-in, burn-in check). They differ in
//! their RPCs and in what they report, but are presented and controlled alike;
//! this module hides the differences.

use crate::client::{DaemonClient, with_session};
use daemon::pb;
use std::time::Instant;
use tonic::Status;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Job {
    Scrub,
    BurnIn,
    BurnInCheck,
}

impl Job {
    pub const ALL: [Job; 3] = [Job::Scrub, Job::BurnIn, Job::BurnInCheck];

    pub fn name(self) -> &'static str {
        match self {
            Job::Scrub => "scrub",
            Job::BurnIn => "burn-in",
            Job::BurnInCheck => "burn-in check",
        }
    }

    /// Starts the job, or resumes it if it was interrupted. `dry_run` applies to
    /// scrubs only.
    pub async fn start(self, client: &DaemonClient, token: &str, dry_run: bool) -> Result<(), Status> {
        let mut pool = client.pool();
        match self {
            Job::Scrub => pool.scrub(with_session(pb::ScrubRequest { dry_run }, token)).await.map(drop),
            Job::BurnIn => pool.burn_in(with_session(pb::BurnInRequest {}, token)).await.map(drop),
            Job::BurnInCheck => pool.burn_in_check(with_session(pb::BurnInCheckRequest {}, token)).await.map(drop),
        }
    }

    pub async fn status(self, client: &DaemonClient, token: &str) -> Result<JobStatus, Status> {
        let mut pool = client.pool();
        Ok(match self {
            Job::Scrub => pool.scrub_status(with_session(pb::ScrubStatusRequest {}, token)).await?.into_inner().into(),
            Job::BurnIn => pool.burn_in_status(with_session(pb::BurnInStatusRequest {}, token)).await?.into_inner().into(),
            Job::BurnInCheck => pool.burn_in_check_status(with_session(pb::BurnInCheckStatusRequest {}, token)).await?.into_inner().into(),
        })
    }

    pub async fn cancel(self, client: &DaemonClient, token: &str) -> Result<(), Status> {
        let mut pool = client.pool();
        match self {
            Job::Scrub => pool.cancel_scrub(with_session(pb::CancelScrubRequest {}, token)).await,
            Job::BurnIn => pool.cancel_burn_in(with_session(pb::CancelBurnInRequest {}, token)).await,
            Job::BurnInCheck => pool.cancel_burn_in_check(with_session(pb::CancelBurnInCheckRequest {}, token)).await,
        }
        .map(drop)
    }
}

/// Progress of a job, or the outcome of the last one of its kind.
#[derive(Debug, Clone)]
pub struct JobStatus {
    pub state: pb::JobState,
    /// Always false for jobs other than scrubs.
    pub dry_run: bool,
    pub completed_superblocks: u64,
    pub total_superblocks: u64,
    /// What else there is to report, one item per line.
    pub details: String,
    /// Empty if there was no error.
    pub error: String,
}

impl JobStatus {
    /// Whether the job is being worked on, so its status is bound to change.
    pub fn is_running(&self) -> bool {
        matches!(self.state, pb::JobState::Running | pb::JobState::Cancelling)
    }

    /// Whether the job keeps any other from being started.
    pub fn is_unfinished(&self) -> bool {
        self.is_running() || self.state == pb::JobState::Interrupted
    }

    pub fn progress(&self) -> f32 {
        (self.completed_superblocks as f32 / self.total_superblocks.max(1) as f32).min(1.0)
    }

    pub fn state_name(&self) -> &'static str {
        match self.state {
            pb::JobState::NotStarted => "Not started",
            pb::JobState::Running => "Running",
            pb::JobState::Interrupted => "Interrupted",
            pb::JobState::Cancelling => "Cancelling",
            pb::JobState::Cancelled => "Cancelled",
            pb::JobState::Completed => "Completed",
            pb::JobState::Failed => "Failed",
        }
    }
}

impl From<pb::ScrubStatusResponse> for JobStatus {
    fn from(s: pb::ScrubStatusResponse) -> Self {
        let repair = if s.dry_run { "Repairable" } else { "Repaired" };
        JobStatus {
            state: s.state(),
            dry_run: s.dry_run,
            completed_superblocks: s.completed_superblocks,
            total_superblocks: s.total_superblocks,
            details: format!(
                "{} files: {}\n{} blocks: {}\nDamaged: {}\nFailed writes: {}\nBytes read: {}\nElapsed: {:.3}s",
                repair,
                s.repairable_or_repaired_files,
                repair,
                s.repairable_or_repaired_blocks,
                s.damaged_files.join(", "),
                s.write_errors,
                s.raw_bytes_read,
                s.elapsed_seconds,
            ),
            error: s.error,
        }
    }
}

impl From<pb::BurnInStatusResponse> for JobStatus {
    fn from(s: pb::BurnInStatusResponse) -> Self {
        JobStatus {
            state: s.state(),
            dry_run: false,
            completed_superblocks: s.completed_superblocks,
            total_superblocks: s.total_superblocks,
            details: format!("Failed writes: {}", s.write_errors),
            error: s.error,
        }
    }
}

impl From<pb::BurnInCheckStatusResponse> for JobStatus {
    fn from(s: pb::BurnInCheckStatusResponse) -> Self {
        JobStatus {
            state: s.state(),
            dry_run: false,
            completed_superblocks: s.scanned_superblocks,
            total_superblocks: s.total_superblocks,
            details: format!(
                "Degraded superblocks: {}\nUnreadable superblocks: {}\nNot burnt in, only checked for being readable: {}\nBytes read: {}\nElapsed: {:.3}s",
                s.degraded_superblocks,
                s.unreadable_superblocks,
                s.unverified_superblocks,
                s.raw_bytes_read,
                s.elapsed_seconds,
            ),
            error: s.error,
        }
    }
}

/// What the UI knows about one of the jobs.
pub struct JobInfo {
    pub job: Job,
    pub status: Option<JobStatus>,
    /// Why the status couldn't be obtained, e.g. for lack of permission.
    pub status_error: Option<String>,
    /// When to next request the status. `None` while there's no reason to expect
    /// it to change, or while a request is in flight.
    pub poll_at: Option<Instant>,
}

impl JobInfo {
    pub fn all() -> [JobInfo; 3] {
        Job::ALL.map(|job| JobInfo { job, status: None, status_error: None, poll_at: None })
    }
}
