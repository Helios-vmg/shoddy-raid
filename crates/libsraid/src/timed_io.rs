//! Disk IO that can be given up on.
//!
//! A failing disk may keep retrying a request for minutes, or forever, and the
//! thread that issued it cannot be interrupted in the meantime: on Linux it is
//! in uninterruptible sleep, where not even signals are delivered. The only
//! dependable way to cancel such a request is to not be the one waiting for it.
//! Every disk therefore gets its own IO thread. If a request takes too long,
//! that thread is abandoned along with its file handle and buffer (it ends by
//! itself if the request ever finishes), and a new one is started.

use crate::BLOCK_SIZE;
use crate::device::BoxDevice;
use anyhow::{Result, anyhow};
use std::sync::Arc;
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender, TryRecvError};
use std::time::{Duration, Instant};

/// Abandoned requests that may be pending on a disk at once. Past this, the
/// disk as a whole is considered unresponsive.
const MAX_ABANDONED: usize = 4;

/// Requests that may fail in a row before the disk as a whole is considered
/// failed. High enough to get across a large damaged region (512 MiB).
const MAX_CONSECUTIVE_FAILURES: usize = 1024;

pub(crate) type DeviceOpener = Arc<dyn Fn() -> Result<BoxDevice> + Send + Sync>;

pub(crate) enum Op {
    Read { offset: u64, len: usize },
    Write { offset: u64, data: Vec<u8> },
    Sync,
}

#[derive(Debug)]
pub(crate) enum IoError {
    /// The request failed, and is over.
    Failed(anyhow::Error),
    /// The request was abandoned. It may still be executed at any later time.
    Abandoned,
}

type Reply = Result<Vec<u8>>;

struct Request {
    op: Op,
    reply: Sender<Reply>,
}

/// A request in progress. Pass it to [`TimedDisk::wait`].
pub(crate) struct Pending {
    reply: Receiver<Reply>,
    deadline: Instant,
}

pub(crate) struct TimedDisk {
    name: String,
    open: DeviceOpener,
    timeout: Duration,
    /// The current IO thread. Dropping the sender lets it end.
    thread: Option<Sender<Request>>,
    abandoned: Vec<Receiver<Reply>>,
    consecutive_failures: usize,
}

impl TimedDisk {
    pub(crate) fn new(name: String, open: DeviceOpener, timeout: Duration) -> Self {
        Self {
            name,
            open,
            timeout,
            thread: None,
            abandoned: Vec::new(),
            consecutive_failures: 0,
        }
    }

    #[cfg(test)]
    pub(crate) fn set_timeout(&mut self, timeout: Duration) {
        self.timeout = timeout;
    }

    pub(crate) fn name(&self) -> &str {
        &self.name
    }

    /// Issues a request without waiting for it. Fails only if the disk as a
    /// whole must be given up on.
    pub(crate) fn submit(&mut self, op: Op) -> Result<Pending> {
        self.abandoned
            .retain(|reply| matches!(reply.try_recv(), Err(TryRecvError::Empty)));
        if self.abandoned.len() >= MAX_ABANDONED {
            return Err(anyhow!("Disk {} is not responding", self.name));
        }
        if self.consecutive_failures >= MAX_CONSECUTIVE_FAILURES {
            return Err(anyhow!(
                "Disk {} failed {} requests in a row",
                self.name,
                self.consecutive_failures
            ));
        }

        let (reply, receiver) = mpsc::channel();
        let mut request = Request { op, reply };
        if let Some(thread) = &self.thread {
            match thread.send(request) {
                Ok(()) => return Ok(self.pending(receiver)),
                // The thread is gone (it panicked). Start over with a new one.
                Err(mpsc::SendError(r)) => request = r,
            }
        }
        let thread = spawn_io_thread(self.open.clone())?;
        let _ = thread.send(request);
        self.thread = Some(thread);
        Ok(self.pending(receiver))
    }

    fn pending(&self, reply: Receiver<Reply>) -> Pending {
        Pending {
            reply,
            deadline: Instant::now() + self.timeout,
        }
    }

    /// Waits for a request to finish. Returns the data read, if any.
    pub(crate) fn wait(&mut self, pending: Pending) -> Result<Vec<u8>, IoError> {
        let remaining = pending.deadline.saturating_duration_since(Instant::now());
        let result = match pending.reply.recv_timeout(remaining) {
            Ok(reply) => reply.map_err(IoError::Failed),
            Err(RecvTimeoutError::Disconnected) => {
                Err(IoError::Failed(anyhow!("The IO thread ended unexpectedly")))
            }
            // Too slow, so it has failed regardless of the outcome. Still, give
            // the disk as long again to finish: while it's busy, the next
            // request would most likely time out without any fault of its own.
            Err(RecvTimeoutError::Timeout) => match pending.reply.recv_timeout(self.timeout) {
                Err(RecvTimeoutError::Timeout) => {
                    self.thread = None;
                    self.abandoned.push(pending.reply);
                    Err(IoError::Abandoned)
                }
                _ => Err(IoError::Failed(anyhow!(
                    "The request took longer than {:?}",
                    self.timeout
                ))),
            },
        };
        match &result {
            Ok(_) => self.consecutive_failures = 0,
            Err(_) => self.consecutive_failures += 1,
        }
        result
    }
}

/// Issues one request per disk and waits for all of them, even if some fail.
/// Fails only if a disk must be given up on.
pub(crate) fn on_all_disks(
    disks: &mut [TimedDisk],
    op: impl Fn() -> Op,
) -> Result<Vec<Result<Vec<u8>, IoError>>> {
    let pending = disks.iter_mut().map(|disk| disk.submit(op())).collect();
    wait_all(disks, pending).into_iter().collect()
}

pub(crate) fn wait_all(
    disks: &mut [TimedDisk],
    pending: Vec<Result<Pending>>,
) -> Vec<Result<Result<Vec<u8>, IoError>>> {
    disks
        .iter_mut()
        .zip(pending)
        .map(|(disk, pending)| pending.map(|p| disk.wait(p)))
        .collect()
}

/// Starts reading a superblock's block from every disk. To be followed by
/// [`collect_blocks`].
pub(crate) fn submit_superblock_read(disks: &mut [TimedDisk], id: u64) -> Result<Vec<Pending>> {
    disks
        .iter_mut()
        .map(|disk| {
            disk.submit(Op::Read {
                offset: id * BLOCK_SIZE,
                len: BLOCK_SIZE as usize,
            })
        })
        .collect()
}

/// Returns the block read from each disk, or `None` if it couldn't be read.
pub(crate) fn collect_blocks(
    disks: &mut [TimedDisk],
    pending: Vec<Pending>,
) -> Vec<Option<Vec<u8>>> {
    disks
        .iter_mut()
        .zip(pending)
        .map(|(disk, pending)| disk.wait(pending).ok())
        .collect()
}

fn spawn_io_thread(open: DeviceOpener) -> Result<Sender<Request>> {
    let (sender, requests) = mpsc::channel::<Request>();
    std::thread::Builder::new()
        .name("sraid-disk-io".to_string())
        .spawn(move || {
            // Opening may hang as well, so it's done here, as part of a request.
            let mut device: Option<BoxDevice> = None;
            for Request { op, reply } in requests {
                let _ = reply.send(execute(&open, &mut device, op));
            }
        })?;
    Ok(sender)
}

fn execute(open: &DeviceOpener, device: &mut Option<BoxDevice>, op: Op) -> Reply {
    let device = match device {
        Some(device) => device,
        None => device.insert(open()?),
    };
    match op {
        Op::Read { offset, len } => {
            let mut data = vec![0u8; len];
            device.read(offset, &mut data)?;
            Ok(data)
        }
        Op::Write { offset, data } => device.write(offset, &data).map(|()| Vec::new()),
        Op::Sync => device.sync().map(|()| Vec::new()),
    }
}
