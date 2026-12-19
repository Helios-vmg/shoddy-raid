//! Cross-platform native GUI for shoddy-raid.
//!
//! egui/eframe immediate-mode UI. A dedicated tokio runtime runs on a
//! background thread; the UI sends `Command`s to it and receives `Event`s back
//! over mpsc channels, polled each frame in the egui update loop. No async
//! code runs inside egui callbacks.
//!
//! Features (full web-UI parity plus upload):
//!   - Login / logout (session token kept in memory, attached to every call)
//!   - Pool details (Info)
//!   - Browser with breadcrumb + file download (ReadFile stream)
//!   - Upload a file or directory (BeginUpload -> ONE batched WriteUploadFile
//!     call carrying all entries' data in ~1 MiB messages -> commit at stream
//!     end; Cancel -> AbortUpload). Also supports OS drag-and-drop of
//!     multiple files/directories into the browser window: a confirmation
//!     dialog offers all-or-nothing or cancel before one atomic upload.
//!   - Delete a file (DeleteFile)
//!   - Background jobs: scrub (dry-run toggle), burn-in and burn-in check, each
//!     with live progress and cancel
//!   - Admin tools: users/groups/permissions, reset password, change own password
//!   - Daemon discovery via the daemon's UDP beacon (same mechanism the web UI
//!     uses): a listener thread collects beacon offers and the login screen
//!     lists them for selection. CLI args still override: [endpoint] [ca_cert].
//!
//! Module layout:
//!   - `messages`: the Command/Event protocol between UI and worker
//!   - `worker`: the background thread owning the tokio runtime + daemon client
//!   - `app`: UI state and event handling
//!   - `ui`: egui drawing code
//!   - `client`: gRPC client wrapper (token attachment, upload streaming)
//!   - `jobs`: the daemon's background jobs (scrub, burn-in, burn-in check)
//!   - `beacon`: UDP daemon discovery
//!   - `config`: persisted user settings (beacon port)

use anyhow::Result;
use eframe::egui;
use std::sync::mpsc as std_mpsc;

mod app;
mod beacon;
mod client;
mod config;
mod jobs;
mod messages;
#[cfg(test)]
mod tests;
mod ui;
mod worker;

use app::App;
use messages::Command;
use ui::GuiApp;
use worker::spawn_worker;

fn main() -> Result<()> {
    let endpoint = std::env::args().nth(1);
    let ca_cert = std::env::args().nth(2);

    // Beacon port precedence: CLI arg > saved user config > default (9501).
    let beacon_port: u16 = std::env::args()
        .nth(3)
        .and_then(|s| s.parse().ok())
        .or_else(|| config::load().map(|c| c.beacon_port))
        .unwrap_or(config::default_beacon_port());

    // Beacon discovery runs in the background from startup; the login screen
    // lists whatever offers arrive. A CLI endpoint still works as an override:
    // it is preselected by being sent first on Connect (see draw_login).
    let (daemon_tx, daemon_rx) = std_mpsc::channel::<beacon::DiscoveredDaemon>();
    let initial_stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    beacon::spawn_listener(beacon_port, daemon_tx.clone(), std::sync::Arc::clone(&initial_stop));

    let (cmd_tx, cmd_rx) = std_mpsc::channel::<Command>();
    let (evt_tx, evt_rx) = std_mpsc::channel::<messages::Event>();
    spawn_worker(endpoint.unwrap_or_else(|| "http://127.0.0.1:9443".to_string()), ca_cert.clone(), cmd_rx, evt_tx);

    let mut app = App::new(cmd_tx, evt_rx, daemon_rx, daemon_tx, ca_cert, beacon_port);
    app.beacon_stop = Some(initial_stop);
    let options = eframe::NativeOptions {
        viewport: egui::ViewportBuilder::default().with_inner_size([900.0, 600.0]),
        ..Default::default()
    };
    eframe::run_native(
        "shoddy-raid",
        options,
        Box::new(|_cc| Ok(Box::new(GuiApp::new(app)) as Box<dyn eframe::App>)),
    )?;
    Ok(())
}
