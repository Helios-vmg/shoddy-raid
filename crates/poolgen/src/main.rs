//! Populates an existing shoddy-raid pool with a randomized tree of files for
//! evaluation. The pool must already exist (created via the `shoddy-raid` CLI);
//! this tool only adds data to it.
//!
//! Each run generates 250 files between 32 KiB and 128 MiB, with sizes drawn
//! from an exponential distribution over bit lengths (see
//! `generate_exponential_distribution`) so that all magnitudes are represented.
//! A fresh random seed is used on every run; the file contents are just garbage.

use anyhow::{Context, Result};
use clap::Parser;
use libsraid::LibSRaid;
use rand::{Rng, RngCore, SeedableRng};
use std::fs::File;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::Instant;

/// Number of files generated per run.
const NUM_FILES: usize = 250;
/// Minimum file size: 32 KiB.
const MIN_FILE_SIZE: u64 = 32 * 1024;
/// Maximum file size: 128 MiB.
const MAX_FILE_SIZE: u64 = 128 * 1024 * 1024;

// ---------------------------------------------------------------------------
// File size generation
// ---------------------------------------------------------------------------

/// Generates numbers in a range such that all bit lengths are represented in
/// the distribution. For example, if generating an 8-bit number, [0; 1] would be
/// picked 1/8 of the time, [2; 3] another 1/8, [4; 7] another 1/8, and so on.
/// A uniform distribution predominantly prefers longer bit lengths, which is less
/// useful for testing.
fn generate_exponential_distribution(rng: &mut rand::rngs::StdRng, min: u64, max: u64) -> u64 {
    let base = max as f64 / min as f64;
    // Note: rng.r#gen::<f64>() is a uniform generator in [0; 1).
    let ret = (base.powf(rng.r#gen::<f64>()) * min as f64).round();
    if ret < min as f64 {
        return min;
    }
    if ret > max as f64 {
        return max;
    }
    ret as u64
}

// ---------------------------------------------------------------------------
// Tree generation
// ---------------------------------------------------------------------------

/// A directory in the generated tree.
struct TreeNode {
    name: String,
    entries: Vec<Entry>,
}

/// An entry inside a directory: either a subdirectory or a file.
enum Entry {
    Dir(TreeNode),
    File(String),
}

/// Generates unique names for directories and files.
struct NameGen {
    dir_counter: usize,
    file_counter: usize,
}

impl NameGen {
    fn new() -> Self {
        Self {
            dir_counter: 0,
            file_counter: 0,
        }
    }

    fn next_dir(&mut self) -> String {
        let name = format!("dir_{}", self.dir_counter);
        self.dir_counter += 1;
        name
    }

    fn next_file(&mut self) -> String {
        let name = format!("file_{}", self.file_counter);
        self.file_counter += 1;
        name
    }
}

/// Recursively generates a directory containing exactly `file_count` files.
fn gen_dir(rng: &mut rand::rngs::StdRng, names: &mut NameGen, file_count: usize) -> TreeNode {
    let name = names.next_dir();

    if file_count == 0 {
        return TreeNode {
            name,
            entries: Vec::new(),
        };
    }

    // A directory is a leaf (files directly inside it) when it holds few files
    // or by chance; otherwise it splits its files among subdirectories.
    let make_leaf = file_count <= 3 || rng.gen_range(0u8..=4) == 0;
    if make_leaf {
        let entries = (0..file_count).map(|_| Entry::File(names.next_file())).collect();
        return TreeNode { name, entries };
    }

    let max_children = std::cmp::min(file_count, 5);
    let n_children = rng.gen_range(2usize..=max_children);

    // Split file_count into n_children positive parts (as evenly as possible).
    let base = file_count / n_children;
    let rem = file_count % n_children;
    let mut entries = Vec::with_capacity(n_children);
    for i in 0..n_children {
        let part = base + if i < rem { 1 } else { 0 };
        entries.push(Entry::Dir(gen_dir(rng, names, part)));
    }

    TreeNode { name, entries }
}

/// Generates the top-level directories of the tree, holding exactly `num_files` files.
fn generate_tree(rng: &mut rand::rngs::StdRng, names: &mut NameGen, num_files: usize) -> Vec<Entry> {
    let n_top = (rng.gen_range(3usize..=6)).min(num_files);

    let base = num_files / n_top;
    let rem = num_files % n_top;
    let mut entries = Vec::with_capacity(n_top);
    for i in 0..n_top {
        let part = base + if i < rem { 1 } else { 0 };
        entries.push(Entry::Dir(gen_dir(rng, names, part)));
    }

    entries
}

/// Collects the pool paths of all files (DFS pre-order), e.g. ["dir_0", "dir_3", "file_7"].
fn collect_paths(entries: &[Entry], prefix: &mut Vec<String>, out: &mut Vec<Vec<String>>) {
    for entry in entries {
        match entry {
            Entry::Dir(dir) => {
                let saved = prefix.len();
                prefix.push(dir.name.clone());
                collect_paths(&dir.entries, prefix, out);
                prefix.truncate(saved);
            }
            Entry::File(name) => {
                let mut path = prefix.clone();
                path.push(name.clone());
                out.push(path);
            }
        }
    }
}

// ---------------------------------------------------------------------------
// File data generation
// ---------------------------------------------------------------------------

/// Generates a file at `dst` of exactly `size` bytes, filled with pseudo-random
/// garbage. The contents are just filler; no particular statistical properties
/// are required.
fn generate_file_data(dst: &Path, size: u64) -> Result<()> {
    let mut rng = rand::rngs::StdRng::from_entropy();
    const CHUNK: usize = 64 * 1024;
    let mut buf = vec![0u8; CHUNK];

    let mut file = File::create(dst).with_context(|| format!("Failed to create {:?}", dst))?;
    let mut written: u64 = 0;
    while written < size {
        let n = std::cmp::min(buf.len() as u64, size - written) as usize;
        rng.fill_bytes(&mut buf[..n]);
        file.write_all(&buf[..n])
            .with_context(|| format!("Failed to write {:?}", dst))?;
        written += n as u64;
    }

    Ok(())
}

// ---------------------------------------------------------------------------
// CLI
// ---------------------------------------------------------------------------

#[derive(Parser)]
#[command(name = "poolgen")]
#[command(about = "Populates an existing shoddy-raid pool with a randomized tree of files for evaluation")]
struct Cli {
    /// Path to the database of an EXISTING pool to populate
    #[arg(long)]
    db: PathBuf,
}

fn format_bytes(bytes: u64) -> String {
    const KIB: f64 = 1024.0;
    const MIB: f64 = KIB * 1024.0;
    const GIB: f64 = MIB * 1024.0;

    if bytes as f64 >= GIB {
        format!("{:.2} GiB", bytes as f64 / GIB)
    } else if bytes as f64 >= MIB {
        format!("{:.2} MiB", bytes as f64 / MIB)
    } else if bytes as f64 >= KIB {
        format!("{:.2} KiB", bytes as f64 / KIB)
    } else {
        format!("{} B", bytes)
    }
}

fn main() -> Result<()> {
    let cli = Cli::parse();

    // ---- Phase 1: generate the tree and file sizes. ----
    let mut rng = rand::rngs::StdRng::from_entropy();
    let mut names = NameGen::new();
    let top_entries = generate_tree(&mut rng, &mut names, NUM_FILES);

    let mut paths: Vec<Vec<String>> = Vec::with_capacity(NUM_FILES);
    collect_paths(&top_entries, &mut Vec::new(), &mut paths);
    if paths.len() != NUM_FILES {
        return Err(anyhow::anyhow!(
            "Internal error: generated {} files instead of {}",
            paths.len(),
            NUM_FILES
        ));
    }

    let sizes: Vec<u64> = (0..NUM_FILES)
        .map(|_| generate_exponential_distribution(&mut rng, MIN_FILE_SIZE, MAX_FILE_SIZE))
        .collect();

    let total_bytes: u64 = sizes.iter().sum();

    // ---- Phase 2: open the existing pool. ----
    let mut raid = LibSRaid::open(&cli.db)
        .with_context(|| format!("Failed to open existing pool at {:?}", cli.db))?;

    // ---- Phase 3: generate file data and add it to the pool, printing each
    // path as it is generated. Files are written one at a time into a single
    // staging file so peak extra disk usage is bounded by the largest file size.
    let staging_path = std::env::temp_dir()
        .join(format!("poolgen-staging-{}.bin", std::process::id()));

    println!(
        "Populating pool with {} files ({} total):",
        paths.len(),
        format_bytes(total_bytes)
    );
    let populate_start = Instant::now();
    for (i, path_components) in paths.iter().enumerate() {
        generate_file_data(&staging_path, sizes[i])?;

        let dst: PathBuf = path_components.iter().collect();
        raid.add_file(&staging_path, &dst, false, 0)
            .with_context(|| format!("Failed to add file {:?} to pool", dst))?;

        println!(
            "  [{}/{}] {} ({} bytes)",
            i + 1,
            paths.len(),
            dst.display(),
            sizes[i]
        );
    }
    std::fs::remove_file(&staging_path).ok();
    let populate_elapsed = populate_start.elapsed();

    // ---- Summary. ----
    println!("\nPool populated successfully.");
    println!("  Files stored:      {}", paths.len());
    println!(
        "  Total data:        {} ({} bytes)",
        format_bytes(total_bytes),
        total_bytes
    );
    println!(
        "  Pool database:     {}",
        cli.db.display()
    );
    println!("  Populate time:     {:.2} s", populate_elapsed.as_secs_f64());

    Ok(())
}
