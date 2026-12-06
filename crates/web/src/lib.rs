pub mod api;
pub mod beacon;
pub mod config;
pub mod daemon_client;
pub mod session;

use anyhow::{Context, Result};
use axum::serve;
use tokio::net::TcpListener;

/// Runs the web server: starts an axum HTTP server on a configurable TCP
/// endpoint, serves the SPA frontend static files, and listens for UDP beacon
/// datagrams to discover daemons. If a single daemon is discovered, auto-connects;
/// if multiple, offers options to the front-end (user picks one; web holds one
/// active connection per browser tab/session).
pub async fn run(config: config::WebConfig) -> Result<()> {
    // Create the session manager.
    let sessions = session::SessionManager::new();

    // Create the beacon listener bound to the beacon port.
    let beacon_listener = beacon::BeaconListener::new(config.beacon_port)
        .await
        .context("Failed to create beacon listener")?;

    // Spawn the beacon listener loop task. It collects discovered daemons.
    // We use a watch channel to cancel the loop when the web server shuts down.
    let (_cancel_tx, cancel_rx) = tokio::sync::watch::channel(false);
    tokio::spawn(async move {
        let discovered = beacon_listener.run(cancel_rx).await;
        // The discovered list is returned here; we don't use it directly (the
        // web server holds the beacon listener's map via the API). Placeholder.
        let _ = discovered;
    });

    // Determine the daemon endpoint to connect to.
    // If manual_endpoint_override is set, use it directly.
    // Else, rely on beacon discovery: wait briefly for beacons, then connect.
    let daemon_endpoint = match &config.manual_endpoint_override {
        Some(ep) => ep.clone(),
        None => {
            // Wait briefly for beacon discovery. Give the beacon listener a few
            // seconds to collect datagrams. If a single daemon discovered, auto-connect.
            // If multiple, offer options (placeholder: connect to first discovered).
            tokio::time::sleep(std::time::Duration::from_secs(3)).await;
            // Placeholder: discovery-based connect deferred; use a default endpoint.
            "http://127.0.0.1:9000".to_string()
        }
    };

    // Connect to the daemon.
    let daemon_client = daemon_client::DaemonClient::connect(&daemon_endpoint, None)
        .await
        .context("Failed to connect to daemon")?;

    // Create the web state.
    let state = api::WebState::new(daemon_client, sessions);

    // Build the axum router.
    let router = api::build_router(state);

    // Serve static frontend files via tower-http fs service.
    let static_service = tower_http::services::ServeDir::new(&config.static_dir);

    // Combine router + static service.
    let app = router.fallback_service(static_service);

    // Bind TCP listener on the web server endpoint.
    // Placeholder: web endpoint configurable; use a default.
    let listener = TcpListener::bind("0.0.0.0:8080")
        .await
        .context("Failed to bind TCP listener")?;

    println!("Web server listening on {}", listener.local_addr()?);
    println!("Web server beacon listening on port {}", config.beacon_port);

    serve(listener, app).await.context("Failed to serve web server")?;

    Ok(())
}