use anyhow::Result;
use clap::Parser;
use web::config::WebConfig;

#[derive(Parser)]
#[command(name = "shoddy-raid-web")]
#[command(about = "A web interface for the shoddy raid pool, connecting to the daemon", long_about = None)]
struct Cli {
    /// Path to the JSON web config file
    #[arg(short, long)]
    config: std::path::PathBuf,
}

fn main() -> Result<()> {
    let cli = Cli::parse();

    let config = WebConfig::load(&cli.config)
        .map_err(|e| anyhow::anyhow!("Failed to load web config: {}", e))?;

    // Run the web server.
    tokio::runtime::Runtime::new()?
        .block_on(web::run(config))
        .map_err(|e| anyhow::anyhow!("Failed to run web server: {}", e))?;

    Ok(())
}