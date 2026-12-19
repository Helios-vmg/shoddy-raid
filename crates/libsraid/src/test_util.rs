//! A pool with disks that misbehave on demand, for testing jobs.

use crate::device::{BoxDevice, Device, open_device_uncached};
use crate::job::JobState;
use crate::timed_io::{DeviceOpener, TimedDisk};
use crate::{BLOCK_SIZE, LibSRaid, SUBBLOCK_SIZE};
use anyhow::{Result, anyhow};
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use tempfile::TempDir;

pub(crate) const NUM_DISKS: usize = 3;
pub(crate) const NUM_SUPERBLOCKS: u64 = 8;
pub(crate) const TIMEOUT: Duration = Duration::from_millis(100);

#[derive(Clone, Copy, PartialEq)]
pub(crate) enum Fault {
    Hang,
    Fail,
}

/// Misbehaves as told by `fault`, given whether it's a write and its offset.
struct FaultyDevice {
    inner: BoxDevice,
    fault: FaultFn,
}
type FaultFn = Arc<dyn Fn(bool, u64) -> Option<Fault> + Send + Sync>;

impl FaultyDevice {
    fn act(&self, write: bool, offset: u64) -> Result<()> {
        match (self.fault)(write, offset) {
            None => Ok(()),
            Some(Fault::Fail) => Err(anyhow!("simulated failure")),
            Some(Fault::Hang) => loop {
                std::thread::park();
            },
        }
    }
}

impl Device for FaultyDevice {
    fn size(&self) -> Result<u64> {
        self.inner.size()
    }
    fn block_size(&self) -> Result<u64> {
        self.inner.block_size()
    }
    fn serial(&self) -> Result<Option<String>> {
        self.inner.serial()
    }
    fn device_type(&self) -> &str {
        self.inner.device_type()
    }
    fn write(&mut self, offset: u64, data: &[u8]) -> Result<()> {
        self.act(true, offset)?;
        self.inner.write(offset, data)
    }
    fn read(&mut self, offset: u64, dst: &mut [u8]) -> Result<()> {
        self.act(false, offset)?;
        self.inner.read(offset, dst)
    }
    fn sync(&mut self) -> Result<()> {
        self.inner.sync()
    }
}

pub(crate) struct Pool {
    pub(crate) raid: LibSRaid,
    pub(crate) db_path: PathBuf,
    pub(crate) disk_paths: Vec<PathBuf>,
    pub(crate) dir: TempDir,
}

/// Uses plain files for disks, so that uncached block device IO is covered.
pub(crate) fn create_pool() -> Pool {
    let dir = TempDir::new().unwrap();
    let disk_paths: Vec<_> = (0..NUM_DISKS)
        .map(|i| dir.path().join(format!("disk{i}")))
        .collect();
    for path in &disk_paths {
        let file = File::create(path).unwrap();
        file.set_len(NUM_SUPERBLOCKS * BLOCK_SIZE).unwrap();
    }
    let db_path = dir.path().join("pool.db");
    let raid = LibSRaid::create(&db_path, &disk_paths).unwrap();
    Pool {
        raid,
        db_path,
        disk_paths,
        dir,
    }
}

#[derive(Default)]
pub(crate) struct Gate(Arc<AtomicBool>);

impl Gate {
    pub(crate) fn open(&self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

impl Pool {
    /// The pool's disks, with a fault in the second one.
    pub(crate) fn faulty_disks(
        &self,
        fault: impl Fn(bool, u64) -> Option<Fault> + Send + Sync + 'static,
    ) -> Vec<TimedDisk> {
        let fault: FaultFn = Arc::new(fault);
        let disks = self.disk_paths.iter().cloned().enumerate();
        disks
            .map(|(i, path)| {
                let fault = fault.clone();
                let open: DeviceOpener = Arc::new(move || {
                    let inner = open_device_uncached(&path)?;
                    let fault = fault.clone();
                    Ok(if i == 1 {
                        Box::new(FaultyDevice { inner, fault })
                    } else {
                        inner
                    })
                });
                TimedDisk::new(format!("disk{i}"), open, TIMEOUT)
            })
            .collect()
    }

    /// Has `start` start a job on the pool's disks that gets stuck writing to or
    /// reading the given superblock until the returned gate is opened. Returns
    /// once it has got there.
    pub(crate) fn start_gated(
        &mut self,
        write: bool,
        superblock: u64,
        start: impl FnOnce(&mut LibSRaid, Vec<TimedDisk>) -> Result<()>,
    ) -> Gate {
        let gate = Gate::default();
        let (reached, wait_reached) = std::sync::mpsc::channel();
        let opened = gate.0.clone();
        let mut disks = self.faulty_disks(move |is_write, offset| {
            if is_write == write && offset / BLOCK_SIZE == superblock {
                let _ = reached.send(());
                while !opened.load(Ordering::Relaxed) {
                    std::thread::sleep(Duration::from_millis(1));
                }
            }
            None
        });
        for disk in &mut disks {
            disk.set_timeout(Duration::from_secs(60));
        }
        start(&mut self.raid, disks).unwrap();
        wait_reached.recv().unwrap();
        gate
    }

    /// Stops the running job the way the end of the process would, right after
    /// the superblock it's stuck on.
    pub(crate) fn interrupt(&mut self, gate: Gate) {
        let worker = self.raid.worker.take().unwrap();
        worker.request_shutdown();
        gate.open();
    }

    /// Opens the gate as soon as the job it's blocking is being cancelled.
    pub(crate) fn open_on_cancel(
        &self,
        gate: Gate,
        state: impl Fn(&LibSRaid) -> JobState + Send + 'static,
    ) -> std::thread::JoinHandle<()> {
        let raid = LibSRaid::open(&self.db_path).unwrap();
        std::thread::spawn(move || {
            while state(&raid) != JobState::Cancelling {
                std::thread::sleep(Duration::from_millis(1));
            }
            gate.open();
        })
    }

    pub(crate) fn add_file(&mut self, name: &str) -> Result<bool> {
        let source = self.dir.path().join("source");
        std::fs::write(&source, vec![7u8; 1_500_000]).unwrap();
        self.raid.add_file(&source, Path::new(name), false, 0)
    }

    pub(crate) fn read_errors(&self) -> Vec<i64> {
        let mut stmt = self
            .raid
            .conn
            .prepare("SELECT read_errors FROM superblocks ORDER BY id")
            .unwrap();
        let rows = stmt.query_map([], |row| row.get(0)).unwrap();
        rows.collect::<Result<_, _>>().unwrap()
    }

    pub(crate) fn corrupt(&self, disk: usize, superblock: u64) {
        let mut device = open_device_uncached(&self.disk_paths[disk]).unwrap();
        let mut data = vec![0u8; SUBBLOCK_SIZE as usize];
        device.read(superblock * BLOCK_SIZE, &mut data).unwrap();
        data[0] ^= 1;
        device.write(superblock * BLOCK_SIZE, &data).unwrap();
    }
}

/// Polls the state of a job until it's no longer running, and returns it.
pub(crate) fn wait_for(state: impl Fn() -> JobState) -> JobState {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let state = state();
        if !matches!(state, JobState::Running | JobState::Cancelling) {
            return state;
        }
        assert!(Instant::now() < deadline, "stuck in state {:?}", state);
        std::thread::sleep(Duration::from_millis(5));
    }
}
