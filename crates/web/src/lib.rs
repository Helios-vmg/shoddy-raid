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

    // Create the beacon listener bound to the beacon port. Capture a handle to
    // its shared daemon map BEFORE moving the listener into the task, so the
    // API layer can query discovered daemons while the listener runs.
    let beacon_listener = beacon::BeaconListener::new(config.beacon_port)
        .await
        .context("Failed to create beacon listener")?;
    let daemon_map: beacon::DaemonMap = beacon_listener.shared();

    // Spawn the beacon listener loop task. It collects discovered daemons into
    // the shared map (read by the API layer). We use a watch channel to cancel
    // the loop when the web server shuts down.
    let (_cancel_tx, cancel_rx) = tokio::sync::watch::channel(false);
    tokio::spawn(async move {
        if let Err(e) = beacon_listener.run(cancel_rx).await {
            eprintln!("Beacon listener stopped: {e:#}");
        }
    });

    // Determine the endpoint + TLS cert for the backend /api/... client.
    // Precedence: manual override > first beacon-discovered daemon > last-resort default.
    let (daemon_endpoint, tls_cert_pem) = match &config.manual_endpoint_override {
        Some(ep) => (ep.clone(), None),
        None => {
            // Give the beacon listener a few seconds to collect datagrams, then use
            // the first discovered daemon that has a usable URL. The UDP source IP is
            // recorded as daemon_host so browser_url() yields an address other hosts
            // can actually reach (the listen host like 0.0.0.0 is not routable).
            tokio::time::sleep(std::time::Duration::from_secs(3)).await;
            let daemons = daemon_map.read().await.values().cloned().collect::<Vec<_>>();
            match daemons.iter().find(|d| d.browser_url().is_some()) {
                Some(d) => (d.browser_url().unwrap(), d.tls_cert_pem.clone()),
                // No beacon seen yet: fall back to the conventional local endpoint.
                None => ("http://127.0.0.1:9000".to_string(), None),
            }
        }
    };

    // Connect to the daemon (tonic connect is lazy; no TCP until the first RPC).
    let daemon_client = daemon_client::DaemonClient::connect(&daemon_endpoint, tls_cert_pem.as_deref())
        .await
        .context("Failed to connect to daemon")?;

    // Create the web state (includes the shared beacon daemon map so the
    // front-end can learn the real daemon endpoint via /api/daemon-endpoint).
    let state = api::WebState::new(daemon_client, sessions, daemon_map);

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