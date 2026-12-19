use crate::sys;
use anyhow::Result;
use std::io::{Read, Seek, Write};
use std::path::Path;

/// The `Send + Sync` supertraits make `Box<dyn Device>` shareable across
/// threads, so callers (e.g. the daemon's upload path) can hold a set of open
/// disks in long-lived state and reuse it from async contexts. Both concrete
/// implementations are plain data over an OS file handle, which is Send+Sync.
pub trait Device: Send + Sync {
    fn size(&self) -> Result<u64>;
    fn block_size(&self) -> Result<u64>;
    fn serial(&self) -> Result<Option<String>>;
    fn device_type(&self) -> &str;
    fn write(&mut self, offset: u64, data: &[u8]) -> Result<()>;
    fn read(&mut self, offset: u64, dst: &mut [u8]) -> Result<()>;
    /// Flushes everything written so far to stable storage.
    fn sync(&mut self) -> Result<()>;
}

/// Owned handle to an open disk (virtual or physical block device).
pub type BoxDevice = Box<dyn Device>;

pub fn open_device(path: &Path) -> Result<Box<dyn Device>> {
    // Try to open as a vdisk first; fall back to a plain block device. We rely
    // on VDisk::open (which validates the magic number and version) rather than
    // is_vdisk, because is_vdisk also checks that the file size matches the
    // header's allocated-block count, which can be stale if the vdisk was
    // created but never had its changes committed.
    match vdisk::VDisk::open(path) {
        Ok(v) => Ok(Box::new(v)),
        Err(_) => Ok(Box::new(BlockDevice::open(path)?)),
    }
}

/// Like [`open_device`], but block devices bypass the OS page cache. Needed
/// when the point of the IO is to exercise the disk itself: a cached read says
/// nothing about the medium, and a cached write reports success before the disk
/// has seen it. IO on the returned device must be 4 KiB-aligned in both offset
/// and length. Falls back to cached IO where uncached IO is unsupported.
pub(crate) fn open_device_uncached(path: &Path) -> Result<BoxDevice> {
    match vdisk::VDisk::open(path) {
        Ok(_) => Ok(Box::new(SharedVDisk {
            path: path.to_path_buf(),
        })),
        Err(_) => match BlockDevice::open_uncached(path) {
            Ok(d) => Ok(Box::new(d)),
            Err(_) => Ok(Box::new(BlockDevice::open(path)?)),
        },
    }
}

/// A vdisk that others may be writing to while it's open. An open `VDisk` never
/// notices blocks allocated through another handle, and if made to write to one,
/// allocates it a second time. This one is therefore opened anew for every
/// request.
struct SharedVDisk {
    path: std::path::PathBuf,
}

impl SharedVDisk {
    fn open(&self) -> Result<vdisk::VDisk> {
        vdisk::VDisk::open(&self.path)
    }
}

impl Device for SharedVDisk {
    fn size(&self) -> Result<u64> {
        Device::size(&self.open()?)
    }
    fn block_size(&self) -> Result<u64> {
        Device::block_size(&self.open()?)
    }
    fn serial(&self) -> Result<Option<String>> {
        Device::serial(&self.open()?)
    }
    fn device_type(&self) -> &str {
        "vdisk"
    }
    fn write(&mut self, offset: u64, data: &[u8]) -> Result<()> {
        Device::write(&mut self.open()?, offset, data)
    }
    fn read(&mut self, offset: u64, dst: &mut [u8]) -> Result<()> {
        Device::read(&mut self.open()?, offset, dst)
    }
    fn sync(&mut self) -> Result<()> {
        Device::sync(&mut self.open()?)
    }
}

/// A writable pool disk handed out by `LibSRaid::open_pool_disks`. It holds a
/// lease for as long as it is open, so that a burn-in (which overwrites every
/// superblock the database lists as free) cannot start underneath a caller that
/// is writing to superblocks it has not committed yet.
pub(crate) struct LeasedDevice {
    pub(crate) inner: BoxDevice,
    pub(crate) _lease: std::sync::Arc<()>,
}

impl Device for LeasedDevice {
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
        self.inner.write(offset, data)
    }
    fn read(&mut self, offset: u64, dst: &mut [u8]) -> Result<()> {
        self.inner.read(offset, dst)
    }
    fn sync(&mut self) -> Result<()> {
        self.inner.sync()
    }
}

/// Memory alignment required of buffers used for uncached IO.
const DIRECT_IO_ALIGN: usize = 4096;

pub struct BlockDevice {
    /// Scratch space for aligned transfers; `Some` if the page cache is bypassed.
    bounce: Option<Vec<u8>>,
    file: std::fs::File,
    size: u64,
    block_size: u64,
    serial: Option<String>,
}

impl BlockDevice {
    pub fn open(path: &Path) -> Result<Self> {
        let mut options = std::fs::OpenOptions::new();
        options.read(true).write(true);
        Self::open_with(path, &options, None)
    }

    fn open_uncached(path: &Path) -> Result<Self> {
        let mut options = std::fs::OpenOptions::new();
        options.read(true).write(true);
        #[cfg(target_os = "linux")]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.custom_flags(libc::O_DIRECT);
        }
        #[cfg(target_os = "windows")]
        {
            use std::os::windows::fs::OpenOptionsExt;
            options.custom_flags(windows_sys::Win32::Storage::FileSystem::FILE_FLAG_NO_BUFFERING);
        }
        Self::open_with(path, &options, Some(Vec::new()))
    }

    fn open_with(
        path: &Path,
        options: &std::fs::OpenOptions,
        bounce: Option<Vec<u8>>,
    ) -> Result<Self> {
        let block_size = sys::get_block_size(path)?.unwrap_or(4096);
        let serial = sys::get_disk_serial(path)?;

        let mut file = options.open(path)?;

        let size = file.seek(std::io::SeekFrom::End(0))?;
        file.seek(std::io::SeekFrom::Start(0))?;

        Ok(Self {
            bounce,
            file,
            size,
            block_size,
            serial,
        })
    }
}

/// Returns a `len`-byte slice of `buf` aligned for uncached IO, growing it if
/// necessary.
fn aligned_slice(buf: &mut Vec<u8>, len: usize) -> &mut [u8] {
    if buf.len() < len + DIRECT_IO_ALIGN {
        buf.resize(len + DIRECT_IO_ALIGN, 0);
    }
    let start = buf.as_ptr().align_offset(DIRECT_IO_ALIGN);
    &mut buf[start..start + len]
}

impl Device for BlockDevice {
    fn size(&self) -> Result<u64> {
        Ok(self.size)
    }
    fn block_size(&self) -> Result<u64> {
        Ok(self.block_size)
    }
    fn serial(&self) -> Result<Option<String>> {
        Ok(self.serial.clone())
    }
    fn device_type(&self) -> &str {
        "block"
    }

    fn write(&mut self, offset: u64, data: &[u8]) -> Result<()> {
        self.file.seek(std::io::SeekFrom::Start(offset))?;
        match &mut self.bounce {
            Some(bounce) => {
                let buf = aligned_slice(bounce, data.len());
                buf.copy_from_slice(data);
                self.file.write_all(buf)?;
            }
            None => self.file.write_all(data)?,
        }
        Ok(())
    }

    fn read(&mut self, offset: u64, dst: &mut [u8]) -> Result<()> {
        self.file.seek(std::io::SeekFrom::Start(offset))?;
        match &mut self.bounce {
            Some(bounce) => {
                let buf = aligned_slice(bounce, dst.len());
                self.file.read_exact(buf)?;
                dst.copy_from_slice(buf);
            }
            None => self.file.read_exact(dst)?,
        }
        Ok(())
    }

    fn sync(&mut self) -> Result<()> {
        self.file.sync_data()?;
        Ok(())
    }
}

impl Device for vdisk::VDisk {
    fn size(&self) -> Result<u64> {
        Ok(self.size())
    }
    fn block_size(&self) -> Result<u64> {
        Ok(4096)
    }
    fn serial(&self) -> Result<Option<String>> {
        Ok(Some(self.serial()))
    }
    fn device_type(&self) -> &str {
        "vdisk"
    }

    fn write(&mut self, offset: u64, data: &[u8]) -> Result<()> {
        self.write(offset, data)?;
        Ok(())
    }

    fn read(&mut self, offset: u64, dst: &mut [u8]) -> Result<()> {
        self.read(offset, dst)?;
        Ok(())
    }

    fn sync(&mut self) -> Result<()> {
        self.sync()
    }
}
