mod utils;

use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use libsraid::{JobState, LibSRaid};
use std::io::Write;
use std::path::PathBuf;

#[derive(Parser)]
#[command(name = "shoddy-raid")]
#[command(about = "A command line tool for managing a shoddy raid pool", long_about = None)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Create a new pool
    Create {
        /// Path to the SQLite database
        db_path: PathBuf,

        /// Paths to disk files or devices
        disk_paths: Vec<PathBuf>,
    },
    /// Display information about a pool
    Info {
        /// Path to the SQLite database
        db_path: PathBuf,
    },
    /// Add a file to the pool
    AddFile {
        /// Path to the SQLite database
        db_path: PathBuf,

        /// Path to the file to add
        file_path: PathBuf,

        /// Name to store the file as in the filesystem
        #[arg(short, long)]
        name: String,

        /// Overwrite existing file
        #[arg(long)]
        force: bool,

        /// Per-file all-or-nothing configuration: the user declares they just
        /// want the whole file or none of it. Default 0 (graceful degradation).
        #[arg(long)]
        all_or_nothing: Option<i64>,
    },
    /// Add a directory to the pool
    AddDirectory {
        /// Path to the SQLite database
        db_path: PathBuf,

        /// Path to the directory to add
        dir_path: PathBuf,

        /// Name to store the directory as in the filesystem
        #[arg(short, long)]
        name: String,

        /// Overwrite existing files
        #[arg(long)]
        force: bool,

        /// Per-file all-or-nothing configuration declared at add time.
        #[arg(long)]
        all_or_nothing: Option<i64>,
    },
    /// Create an empty directory in the pool
    CreateDirectory {
        /// Path to the SQLite database
        db_path: PathBuf,

        /// Name of the directory to create in the pool filesystem
        #[arg(short, long)]
        name: String,
    },
    /// Scrub the pool and verify data integrity
    Scrub {
        /// Path to the SQLite database
        db_path: PathBuf,
    },
    /// Read a file back from the pool
    ReadFile {
        /// Path to the SQLite database
        db_path: PathBuf,

        /// Name of the file to read as in the pool filesystem
        #[arg(short, long)]
        name: String,

        /// Path to the local file to write the recovered data to
        #[arg(short, long)]
        out: PathBuf,
    },
    /// Create a new virtual disk file
    CreateVdisk {
        /// Path to the vdisk file to create
        vdisk_path: PathBuf,

        /// Size of the vdisk (e.g., "1G", "500M")
        #[arg(short, long)]
        size: String,
    },
    /// Run the daemon: constantly listening gRPC server on an existing pool
    Daemon {
        /// Path to the JSON daemon config file
        #[arg(short, long)]
        config: PathBuf,
    },
}

fn main() -> Result<()> {
    let cli = Cli::parse();

    match cli.command {
        Commands::Create {
            db_path,
            disk_paths,
        } => {
            if disk_paths.is_empty() {
                return Err(anyhow::anyhow!(
                    "At least 2 disks are required to create a RAID pool."
                ));
            }
            if disk_paths.len() < 2 {
                return Err(anyhow::anyhow!(
                    "A RAID pool requires at least 2 disks (including 1 parity disk)."
                ));
            }

            println!("Creating pool database at: {:?}", db_path);
            LibSRaid::create(&db_path, &disk_paths).context("Failed to create raid pool")?;

            println!(
                "Successfully initialized pool with {} disks.",
                disk_paths.len()
            );
        }
        Commands::AddFile {
            db_path,
            file_path,
            name,
            force,
            all_or_nothing,
        } => {
            println!("Adding file to pool:");
            println!("  Database:  {:?}", db_path);
            println!("  File:      {:?}", file_path);
            println!("  Name:      {}", name);

            let dst_path = PathBuf::from(&name);
            let aon = all_or_nothing.unwrap_or(0);

            let mut raid = LibSRaid::open(&db_path)
                .with_context(|| format!("Failed to open pool at {db_path:?}"))?;
            let result = raid
                .add_file(&file_path, &dst_path, force, aon)
                .context("Failed to add file to pool")?;

            let result = if !result { "added to" } else { "replaced in" };

            println!(
                "  File '{}' successfully {} pool",
                dst_path.display(),
                result
            );
        }
        Commands::AddDirectory {
            db_path,
            dir_path,
            name,
            force,
            all_or_nothing,
        } => {
            println!("Adding directory to pool:");
            println!("  Database:  {:?}", db_path);
            println!("  Directory: {:?}", dir_path);
            println!("  Name:      {}", name);

            let dst_path = PathBuf::from(&name);
            let aon = all_or_nothing.unwrap_or(0);

            let mut raid = LibSRaid::open(&db_path)
                .with_context(|| format!("Failed to open pool at {db_path:?}"))?;
            raid.add_directory(&dir_path, &dst_path, force, aon)
                .context("Failed to add directory to pool")?;

            println!(
                "  Directory '{}' successfully added to pool",
                dst_path.display()
            );
        }
        Commands::CreateDirectory { db_path, name } => {
            let dst_path = PathBuf::from(&name);

            let mut raid = LibSRaid::open(&db_path)
                .with_context(|| format!("Failed to open pool at {db_path:?}"))?;
            let created = raid
                .create_directory(&dst_path)
                .context("Failed to create directory in pool")?;

            println!(
                "  Directory '{}' successfully {}",
                dst_path.display(),
                if created { "created in" } else { "already existed in" }
            );
        }
        Commands::Scrub { db_path } => {
            let mut raid = LibSRaid::open(&db_path)
                .with_context(|| format!("Failed to open pool at {db_path:?}"))?;
            // One that was interrupted has been resumed by opening the pool.
            let status = raid.scrub_status()?;
            if status.state != JobState::Running || status.dry_run {
                raid.scrub(false).context("Failed to scrub pool")?;
            }

            let result = loop {
                let status = raid.scrub_status()?;
                eprint!(
                    "\rScrubbed {} of {} superblocks",
                    status.completed_superblocks, status.total_superblocks
                );
                if !matches!(status.state, JobState::Running | JobState::Cancelling) {
                    eprintln!();
                    break status;
                }
                std::thread::sleep(std::time::Duration::from_millis(200));
            };
            if result.state != JobState::Completed {
                return Err(anyhow::anyhow!(
                    "The scrub did not finish ({:?}): {}",
                    result.state,
                    result.error.as_deref().unwrap_or("no error reported")
                ));
            }

            println!("Scrub completed:");
            println!(
                "  Repairable or repaired files: {}",
                result.repairable_or_repaired_files
            );
            println!(
                "  Repairable or repaired blocks: {}",
                result.repairable_or_repaired_blocks
            );
            println!("  Damaged files: {}", result.damaged_files.len());
            println!("  Failed writes: {}", result.write_errors);
            println!(
                "  Raw bytes read: {}",
                utils::format_bytes(result.raw_bytes_read)
            );
            println!("  Elapsed seconds: {:.3}", result.elapsed_seconds);
        }
        Commands::ReadFile { db_path, name, out } => {
            println!("Reading file from pool:");
            println!("  Database:  {:?}", db_path);
            println!("  Name:      {}", name);
            println!("  Output:    {:?}", out);

            let dst_path = PathBuf::from(&name);

            let mut raid = LibSRaid::open(&db_path)
                .with_context(|| format!("Failed to open pool at {db_path:?}"))?;

            // Stream the recovered data straight into the output file, chunk by
            // chunk — the whole file never needs to fit in memory. Unrecoverable
            // VSSB regions arrive zeroed out. We never ever delete data
            // automatically: when the read aborts early (all_or_nothing config
            // set), the output file must be gone — whatever partial bytes were
            // written are removed and nothing more is delivered. The pool DB
            // record stays; data deletion is a user action.
            let mut out_file = std::fs::File::create(&out)
                .with_context(|| format!("Failed to create output file {:?}", out))?;
            let mut bytes_written: u64 = 0;
            let result = raid
                .read_file_stream(&dst_path, |chunk| {
                    out_file
                        .write_all(chunk)
                        .with_context(|| "Failed to write recovered data to output file")?;
                    bytes_written += chunk.len() as u64;
                    Ok(())
                })
                .context("Failed to read file from pool")?;

            if result.aborted_and_deleted {
                // The output file must be gone: remove whatever partial data was
                // written before the abort.
                drop(out_file);
                std::fs::remove_file(&out)
                    .with_context(|| format!("Failed to remove aborted output file {:?}", out))?;
                println!("  WARNING:      Read aborted early (all_or_nothing config set); output file gone, data not delivered");
            } else {
                println!("Read completed:");
                println!(
                    "  Recovered bytes: {}",
                    utils::format_bytes(bytes_written)
                );
                println!(
                    "  Unrecoverable superblocks: {}",
                    result.unrecoverable_superblocks.len()
                );
                for sb in &result.unrecoverable_superblocks {
                    println!("    Superblock {}", sb);
                }
                println!(
                    "  Whole-file hash match: {}",
                    if result.whole_file_hash_match { "yes" } else { "no (database and disk contents out of sync)" }
                );
            }
        }
        Commands::CreateVdisk { vdisk_path, size } => {
            // Parse the size string (e.g., "1G", "500M")
            let size_bytes = utils::parse_size(&size)
                .map_err(|e| anyhow::anyhow!("Invalid size format: {}", e))?;

            println!("Creating vdisk:");
            println!("  Path: {}", vdisk_path.display());
            println!("  Size: {}", utils::format_bytes(size_bytes));

            vdisk::VDisk::create(&vdisk_path, size_bytes).context("Failed to create vdisk")?;

            println!("  Vdisk successfully created");
        }
        Commands::Info { db_path } => {
            let mut raid = LibSRaid::open(&db_path)
                .with_context(|| format!("Failed to open pool at {db_path:?}"))?;
            let info = raid.info().context("Failed to retrieve pool info")?;

            // Check if there is disk size mismatch
            let size_mismatch = info
                .disks
                .iter()
                .any(|d| d.size != info.smallest_disk_raw_bytes);

            println!("====================================================");
            println!("SHODDY-RAID POOL INFO");
            println!("====================================================");
            println!("Database Path: {:?}", db_path);
            println!(
                "Disk Count:    {} ({} Data, 1 Parity)",
                info.total_disks,
                info.total_disks - 1
            );
            if size_mismatch {
                println!("WARNING:       Disks have mismatched sizes! Pool size is constrained");
                println!(
                    "               by the smallest disk size: {}",
                    utils::format_bytes(info.smallest_disk_raw_bytes)
                );
            }
            println!("----------------------------------------------------");
            println!("Geometry & Capacity:");
            println!(
                "  Block size:          {} KiB ({})",
                info.raw_block_size / 1024,
                info.raw_block_size
            );
            println!(
                "  Total Superblocks:   {}",
                utils::add_thousands_separators(info.total_superblocks)
            );
            println!(
                "  Logical Capacity:    {}",
                utils::format_bytes(info.usable_pool_bytes)
            );
            println!(
                "  Physical Capacity:   {}",
                utils::format_bytes(info.raw_pool_bytes)
            );
            println!("  Space Efficiency:    {:.1}%", info.efficiency);
            println!("----------------------------------------------------");
            println!("Registered Disks:");
            for disk in &info.disks {
                println!(
                    "  Path: {} (Size: {}, Block Size: {} KiB, Serial: {})",
                    disk.path.display(),
                    utils::format_bytes(disk.size),
                    disk.block_size / 1024,
                    disk.serial.as_deref().unwrap_or("N/A")
                );
            }
            println!("====================================================");
        }
        Commands::Daemon { config } => {
            println!("Starting daemon mode:");
            println!("  Config: {:?}", config);

            let daemon_config = daemon::config::DaemonConfig::load(&config)
                .with_context(|| format!("Failed to load daemon config {:?}", config))?;

            // The run function builds the TLS config internally from the
            // daemon config's TLS settings (cert/key paths or generation params).
            tokio::runtime::Runtime::new()?
                .block_on(daemon::run(daemon_config))
                .map_err(|e| anyhow::anyhow!("Failed to run daemon: {:#}", e))?;
        }
    }

    Ok(())
}
