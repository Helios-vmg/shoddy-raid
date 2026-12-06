use anyhow::Result;
use clap::Parser;
use daemon::config::DaemonConfig;

#[derive(Parser)]
#[command(name = "shoddy-raid-daemon")]
#[command(about = "A daemon for managing an existing shoddy raid pool via gRPC", long_about = None)]
struct Cli {
    /// Path to the JSON daemon config file
    #[arg(short, long)]
    config: std::path::PathBuf,
}

fn main() -> Result<()> {
    let cli = Cli::parse();

    let config = DaemonConfig::load(&cli.config)
        .map_err(|e| anyhow::anyhow!("Failed to load daemon config: {}", e))?;

    // Run the daemon. The run function builds the TLS config internally from
    // the daemon config's TLS settings (cert/key paths or generation params).
    tokio::runtime::Runtime::new()?
        .block_on(daemon::run(config))
        .map_err(|e| anyhow::anyhow!("Failed to run daemon: {}", e))?;

    Ok(())
}