//! egui drawing code: the eframe app wrapper and the per-view draw functions.
//! All UI state lives in `App` (see `app`); this module only renders it and
//! translates widget interactions into `Command`s.

use crate::app::{App, DownloadState, PendingDrop, View};
use crate::config;
use crate::jobs::Job;
use crate::messages::{Command, UploadEntry};
use daemon::pb;
use eframe::egui;
use std::collections::HashSet;
use std::path::PathBuf;

// ---------------------------------------------------------------------------
// eframe app.
// ---------------------------------------------------------------------------
pub struct GuiApp {
    pub app: App,
}

impl GuiApp {
    pub fn new(app: App) -> Self {
        GuiApp { app }
    }
}

impl eframe::App for GuiApp {
    fn ui(&mut self, ui: &mut egui::Ui, _frame: &mut eframe::Frame) {
        self.app.poll_events();
        // eframe only repaints on input or explicit request. Command results
        // (pool details, delete, list, upload progress, ...) arrive later via
        // worker events; without further input nothing would trigger a redraw
        // until the mouse moves. Keep redrawing (~10 fps) while any command is
        // still in flight so results appear promptly.
        if let Some(wait) = self.app.poll_jobs() {
            ui.ctx().request_repaint_after(wait);
        }
        if self.app.pending_ops > 0 {
            ui.ctx().request_repaint_after(std::time::Duration::from_millis(100));
        }
        let app = &mut self.app;

        // Drag-and-drop from the OS file manager (native): collect the dropped
        // paths once per frame and stage them for confirmation in the browser.
        // egui delivers them via RawInput::dropped_files; on native each
        // handle's path() is an absolute local path.
        let dropped: Vec<PathBuf> = ui.ctx().input(|i| {
            i.raw.dropped_files.iter().map(|f| f.path().to_path_buf()).collect()
        });
        if !dropped.is_empty() {
            handle_drops(app, &dropped);
        }

        egui::Frame::central_panel(ui.style()).show(ui, |ui| {
            // Top bar
            ui.horizontal(|ui| {
                ui.heading("shoddy-raid");
                if app.logged_in {
                    ui.label(format!("user: {}", app.username));
                    let daemon = app.daemon_url.clone().unwrap_or_else(|| "not connected".to_string());
                    ui.label(format!("daemon: {}", daemon));
                    // Toggle: fetch on first show, hide afterwards.
                    let pd_label = if app.show_pool_details { "Hide pool details" } else { "Pool details" };
                    if ui.button(pd_label).clicked() {
                        if app.show_pool_details {
                            app.show_pool_details = false;
                        } else {
                            app.send(Command::Info);
                        }
                    }
                    if ui.button("Admin tools").clicked() {
                        app.view = View::Admin;
                        // One may be running already, or have been run before.
                        app.refresh_jobs();
                        app.send(Command::ListUsers);
                        app.send(Command::ListGroups);
                        app.send(Command::ListPermissions);
                    }
                    if ui.button("Browser").clicked() {
                        app.view = View::Browser;
                        app.send(Command::ListDir { path: app.current_path.clone() });
                    }
                    if ui.button("Change password").clicked() {
                        app.change_old.clear();
                        app.change_new.clear();
                        app.status = "Enter old and new password".to_string();
                    }
                    if ui.button("Log out").clicked() {
                        app.send(Command::Logout);
                    }
                }
            });

            ui.separator();

            // Status line
            if !app.status.is_empty() {
                ui.label(app.status.clone());
                if ui.button("OK").clicked(){
                    app.status.clear();
                }
                ui.separator();
            }

            match app.view {
                View::Login => draw_login(ui, app),
                View::Browser => draw_browser(ui, app),
                View::Admin => draw_admin(ui, app),
            }
        });
    }
}

fn draw_login(ui: &mut egui::Ui, app: &mut App) {
    ui.add_space(20.0);
    ui.heading("Login");

    // Daemon discovery (UDP beacon offers, same mechanism as the web UI).
    ui.group(|ui| {
        ui.horizontal(|ui| {
            ui.label(format!("Daemon (beacon port {}):", app.beacon_port));
            if ui.button("Rescan").clicked() {
                app.discovered_daemons.clear();
                app.selected_daemon = 0;
            }
        });
        // Custom beacon port: a UDP socket only receives datagrams sent to its
        // own bound port, so this must match the daemon's beacon_port. The
        // value is saved in the user config dir and reused on next launch.
        ui.horizontal(|ui| {
            ui.label("Beacon port:");
            let resp = ui.text_edit_singleline(&mut app.beacon_port_text);
            // Enter in the field applies the port (same as clicking Apply).
            // egui drops focus on the frame Enter is pressed, so detect it via
            // lost_focus() + key_pressed(Enter) — the documented idiom.
            let enter_applied = resp.lost_focus()
                && ui.ctx().input(|i| i.key_pressed(egui::Key::Enter));
            if enter_applied || ui.button("Apply").clicked() {
                match app.beacon_port_text.trim().parse::<u16>() {
                    Ok(port) => {
                        app.apply_beacon_port(port);
                        app.discovered_daemons.clear();
                        app.selected_daemon = 0;
                        app.status = format!("Listening on beacon port {} (saved to user config)", port);
                    }
                    Err(_) => {
                        app.status = "Beacon port: not a valid port number".to_string();
                    }
                }
            }
            if let Some(dir) = config::dir_display() {
                ui.label(format!("(saved in {})", dir));
            }
        });
        let n = app.discovered_daemons.len();
        if n == 0 {
            ui.label("No daemons discovered yet — waiting for beacon offers…");
        } else {
            let labels: Vec<String> = app
                .discovered_daemons
                .iter()
                .map(|d| format!("[{}] {} (tls={})", d.daemon_id, d.url, d.tls))
                .collect();
            let mut sel = app.selected_daemon.min(n - 1);
            if egui::ComboBox::from_label("Daemon:")
                .selected_text(labels.get(sel).cloned().unwrap_or_default())
                .show_ui(ui, |ui| {
                    for (i, l) in labels.iter().enumerate() {
                        ui.selectable_value(&mut sel, i, l.clone());
                    }
                })
                .response
                .changed()
            {
                app.selected_daemon = sel;
            }
            // Show the raw endpoint (as advertised by the daemon) for the
            // selected offer, in case the user wants to connect manually.
            if let Some(d) = app.discovered_daemons.get(app.selected_daemon.min(n - 1)) {
                ui.label(format!("endpoint: {}", d.endpoint));
            }
        }
    });

    ui.add_space(10.0);
    // Focus the username field on startup (once), so typing goes straight in.
    let user_id = egui::Id::unique("login-username");
    if app.focus_username_once {
        app.focus_username_once = false;
        ui.ctx().memory_mut(|mem| mem.request_focus(user_id));
    }
    ui.horizontal(|ui| {
        ui.label("Username:");
        ui.add(egui::TextEdit::singleline(&mut app.login_user).id(user_id));
    });
    let mut login_requested = false;
    ui.horizontal(|ui| {
        ui.label("Password:");
        // Passwords are masked (dots) instead of echoed in plaintext.
        let resp = ui.add(egui::TextEdit::singleline(&mut app.login_pass).password(true));
        // Enter in the password field attempts login (same as clicking Login).
        // egui drops focus on the frame Enter is pressed, so detect it via
        // lost_focus() + key_pressed(Enter) — the documented idiom.
        if resp.lost_focus() && ui.ctx().input(|i| i.key_pressed(egui::Key::Enter)) {
            login_requested = true;
        }
    });
    if ui.button("Login").clicked() {
        login_requested = true;
    }
    if login_requested {
        // Connect (or reconnect) to the selected daemon first; commands are
        // processed in order, so Login runs against the new client.
        let selected = app.discovered_daemons.get(app.selected_daemon).cloned();
        let endpoint = selected.as_ref().map(|d| d.url.clone()).unwrap_or_else(|| "http://127.0.0.1:9443".to_string());
        // Trust the cert the daemon advertised in its beacon offer (web-UI
        // parity); fall back to a CLI-provided CA file for manual endpoints.
        let tls_cert_pem = selected.and_then(|d| d.tls_cert_pem);
        let ca_cert_path = app.ca_cert_path.clone();
        app.send(Command::Connect { endpoint, tls_cert_pem, ca_cert_path });
        let u = app.login_user.clone();
        let p = app.login_pass.clone();
        app.send(Command::Login { username: u, password: p });
    }

    ui.add_space(10.0);
    ui.label("Tip: pass the endpoint, CA cert and beacon port as CLI args (overrides saved config):");
    ui.label("  gui [endpoint] [ca_cert.pem] [beacon_port]");
}

/// Formats a byte count the way the web UI does (KiB/MiB/GiB/TiB, 1 decimal).
fn fmt_bytes(n: u64) -> String {
    const UNITS: [&str; 5] = ["B", "KiB", "MiB", "GiB", "TiB"];
    let mut v = n as f64;
    let mut i = 0;
    while v >= 1024.0 && i < UNITS.len() - 1 {
        v /= 1024.0;
        i += 1;
    }
    if i == 0 {
        format!("{} {}", n, UNITS[0])
    } else {
        format!("{:.1} {}", v, UNITS[i])
    }
}

/// One label/value row of the pool details panel.
fn info_row(ui: &mut egui::Ui, label: String, value: String) {
    ui.horizontal(|ui| {
        ui.label(label);
        ui.strong(value);
    });
}

fn draw_browser(ui: &mut egui::Ui, app: &mut App) {
    // Drag-and-drop confirmation (see handle_drops): while a batch is staged,
    // show only this panel so nothing else in the browser can be touched.
    if app.pending_drop.is_some() {
        draw_pending_drop_dialog(ui, app);
        return;
    }

    // Delete confirmation (file or directory): while a path is staged, show
    // only this panel. Directory deletes are recursive and destructive —
    // they remove the whole subtree.
    if app.pending_delete_dir.is_some() {
        draw_delete_dialog(ui, app, true);
        return;
    }
    if app.pending_delete_file.is_some() {
        draw_delete_dialog(ui, app, false);
        return;
    }

    // Pool details (shown while the toggle is on and Info has been fetched).
    if app.show_pool_details {
        match app.info.clone() {
            Some(info) => {
                ui.group(|ui| {
                    info_row(ui, "Total disks".into(), info.total_disks.to_string());
                    info_row(ui, "Raw pool size".into(), fmt_bytes(info.raw_pool_bytes));
                    info_row(
                        ui,
                        format!("Usable pool size (RAID efficiency {:.1}%)", info.efficiency),
                        fmt_bytes(info.usable_pool_bytes),
                    );
                    info_row(ui, "Used space".into(), fmt_bytes(info.used_bytes));
                    info_row(ui, "Free space".into(), fmt_bytes(info.free_bytes));

                    // Used vs free bar of the usable pool (web-UI parity).
                    let total = info.used_bytes + info.free_bytes;
                    if total > 0 {
                        let pct = ((info.used_bytes as f64 / total as f64) * 100.0).clamp(0.0, 100.0) as f32;
                        let bar_w = ui.available_width().max(50.0);
                        let rect = egui::Rect::from_min_size(ui.cursor().min, egui::vec2(bar_w, 14.0));
                        let fill_rect = egui::Rect::from_min_max(rect.min, egui::pos2(rect.min.x + bar_w * pct / 100.0, rect.max.y));
                        ui.painter().rect_filled(rect, 2.0, ui.visuals().widgets.noninteractive.bg_fill);
                        ui.painter().rect_filled(fill_rect, 2.0, ui.visuals().selection.bg_fill);
                        ui.advance_cursor_after_rect(rect);
                        ui.label(format!(
                            "Used {} ({:.1}%)   Free {}",
                            fmt_bytes(info.used_bytes), pct, fmt_bytes(info.free_bytes)
                        ));
                    }

                    info_row(ui, "Total files".into(), info.total_files.to_string());
                    info_row(ui, "Stored file bytes".into(), fmt_bytes(info.stored_file_bytes));
                    info_row(
                        ui,
                        "Superblocks (allocated / total)".into(),
                        format!("{}/{}", info.allocated_superblocks, info.total_superblocks),
                    );
                    info_row(ui, "Logical superblock size".into(), fmt_bytes(info.logical_superblock_size));

                    if info.unusable_superblocks > 0 {
                        info_row(
                            ui,
                            "Unusable superblocks (retired)".into(),
                            info.unusable_superblocks.to_string(),
                        );
                    } else {
                        info_row(ui, "Unusable superblocks".into(), "none detected".into());
                    }

                    // Per-disk table (web-UI parity).
                    if !info.disks.is_empty() {
                        ui.strong(format!("Disks ({})", info.disks.len()));
                        for d in &info.disks {
                            let serial = d.serial.clone().unwrap_or_else(|| "—".to_string());
                            ui.horizontal(|ui| {
                                ui.label(d.path.clone());
                                ui.separator();
                                ui.label(fmt_bytes(d.size));
                                ui.label(fmt_bytes(d.block_size));
                                ui.label(serial);
                            });
                        }
                    }
                });
                ui.separator();
            }
            None => {
                // Toggle is on but the fetch hasn't landed yet.
                ui.label("Loading pool details…");
                ui.separator();
            }
        }
    }

    // Breadcrumb. Clone the components first: send() needs &mut app, which
    // conflicts with an iterator holding a borrow of current_path.
    let path_comps = app.current_path.clone();
    ui.horizontal(|ui| {
        if ui.button("root").clicked() {
            app.send(Command::ListDir { path: vec![] });
        }
        for (i, comp) in path_comps.iter().enumerate() {
            ui.label("/");
            let label = comp.clone();
            if ui.button(label).clicked() {
                let path = path_comps[..i + 1].to_vec();
                app.send(Command::ListDir { path });
            }
        }
    });

    ui.horizontal(|ui| {
        if ui.button("📁 New folder").clicked() {
            app.show_new_folder = true;
            app.new_folder_name.clear();
        }
    });

    // Inline "new folder" prompt: name the directory to create inside the
    // current path (the daemon creates missing intermediate directories too).
    if app.show_new_folder {
        ui.group(|ui| {
            ui.horizontal(|ui| {
                ui.label("New folder in");
                let shown = if app.current_path.is_empty() { "root".to_string() } else { app.current_path.join("/") };
                ui.strong(shown);
            });
            let mut create_requested = false;
            ui.horizontal(|ui| {
                ui.label("Name:");
                let resp = ui.text_edit_singleline(&mut app.new_folder_name);
                // Enter in the name field creates (same as clicking Create).
                // egui drops focus on the frame Enter is pressed, so detect it
                // via lost_focus() + key_pressed(Enter) — the documented idiom.
                if resp.lost_focus() && ui.ctx().input(|i| i.key_pressed(egui::Key::Enter)) {
                    create_requested = true;
                }
            });
            ui.horizontal(|ui| {
                if ui.button("Create").clicked() {
                    create_requested = true;
                }
                if ui.button("Cancel").clicked() {
                    app.show_new_folder = false;
                    app.new_folder_name.clear();
                }
            });
            if create_requested {
                let name = app.new_folder_name.trim().to_string();
                if name.is_empty() {
                    app.status = "Folder name must not be empty".to_string();
                } else {
                    let mut path = app.current_path.clone();
                    // Allow nested names (e.g. "a/b") in one prompt.
                    for comp in name.split('/') {
                        if !comp.is_empty() {
                            path.push(comp.to_string());
                        }
                    }
                    app.send(Command::CreateDirectory { path });
                }
            }
        });
    }

    ui.separator();

    // Upload status. Drag-and-drop is the upload path (see handle_drops);
    // while an upload runs we show progress and a cancel button.
    if app.upload.active {
        // Progress is byte-based, not entry-count based: a batch of many small
        // files plus one large one should track actual transfer.
        let total = app.upload.total_bytes.max(1);
        let fraction = (app.upload.sent_bytes as f32 / total as f32).clamp(0.0, 1.0);
        ui.add(egui::ProgressBar::new(fraction).text(format!(
            "Uploading: {} of {} ({:.1}%)",
            fmt_bytes(app.upload.sent_bytes),
            fmt_bytes(app.upload.total_bytes),
            fraction * 100.0
        )));
        if ui.button("Cancel upload").clicked() {
            let sid = app.upload.session_id.clone();
            app.send(Command::AbortUpload { session_id: sid });
        }
    }

    // Download status. While a ReadFile stream is in flight we show live
    // progress (bytes received vs the file size from the listing) so large
    // files don't look frozen.
    if app.download.active {
        let total = app.download.total_bytes.max(1);
        let fraction = (app.download.bytes_read as f32 / total as f32).clamp(0.0, 1.0);
        ui.add(egui::ProgressBar::new(fraction).text(format!(
            "Downloading {}: {} of {} ({:.1}%)",
            app.download.path.join("/"),
            fmt_bytes(app.download.bytes_read),
            fmt_bytes(app.download.total_bytes),
            fraction * 100.0
        )));
    }

    ui.separator();

    // Entries table, scrollable on its own: the breadcrumb and controls above
    // stay fixed while a long listing overflows the window. Clone the list
    // first: send() needs &mut app, which conflicts with an iterator holding
    // a borrow of entries. A TableBuilder gives properly aligned columns
    // (impossible with per-row horizontals).
    let mut entries = app.entries.clone();
    // Directories first, then case-insensitive name order. sort_by_key is a
    // decorated sort: each key (!is_dir, lowercased name) is computed once.
    entries.sort_by_key(|e| (!e.is_dir, e.name.to_lowercase()));
    egui::ScrollArea::vertical()
        .auto_shrink([false, false])
        .show(ui, |ui| {
            egui_extras::TableBuilder::new(ui)
                .striped(true)
                // No table-level resizable(): with it on, a non-last remainder
                // column gets its width stored after the first frame and stops
                // tracking the window. Without it, Name (remainder) is
                // recomputed every frame as "available minus all other columns",
                // which is exactly what we want. Trade-off: no drag-to-resize.
                .cell_layout(egui::Layout::left_to_right(egui::Align::Center))
                .column(egui_extras::Column::remainder())      // Name: takes all leftover width
                .column(egui_extras::Column::auto())           // Size
                .column(egui_extras::Column::auto())           // Hash
                .column(egui_extras::Column::auto())           // AON
                .column(egui_extras::Column::auto())           // SBs
                .column(egui_extras::Column::auto())           // Actions
                .header(28.0, |mut header| {
                    header.col(|ui| {
                        ui.strong("Name");
                    });
                    header.col(|ui| {
                        ui.strong("Size");
                    });
                    header.col(|ui| {
                        ui.strong("Hash");
                    });
                    header.col(|ui| {
                        ui.strong("AON");
                    });
                    header.col(|ui| {
                        ui.strong("SBs");
                    });
                    // Actions column has no header text.
                    header.col(|_ui| {});
                })
                .body(|mut body| {
                    for entry in &entries {
                        body.row(28.0, |mut row| {
                            // Name cell: icon + name; directory names are clickable.
                            row.col(|ui| {
                                if entry.is_dir {
                                    ui.label("📁");
                                    let name = entry.name.clone();
                                    if ui.button(name).clicked() {
                                        let mut path = app.current_path.clone();
                                        path.push(entry.name.clone());
                                        app.send(Command::ListDir { path });
                                    }
                                } else {
                                    ui.label("📄");
                                    ui.label(entry.name.clone());
                                }
                            });
                            // Size / hash / flags are file-only; directories show a dash.
                            if entry.is_dir {
                                row.col(|ui| {
                                    ui.label("—");
                                });
                                row.col(|ui| {
                                    ui.label("—");
                                });
                                row.col(|ui| {
                                    ui.label("—");
                                });
                                row.col(|ui| {
                                    ui.label("—");
                                });
                            } else {
                                row.col(|ui| {
                                    ui.label(fmt_bytes(entry.file_size));
                                });
                                row.col(|ui| {
                                    ui.label(short_hash(&entry.stored_hash));
                                });
                                row.col(|ui| {
                                    ui.label(entry.all_or_nothing.to_string());
                                });
                                row.col(|ui| {
                                    ui.label(entry.superblock_count.to_string());
                                });
                            }
                            // Actions cell.
                            row.col(|ui| {
                                if entry.is_dir {
                                    // Recursive delete is destructive (removes the whole subtree),
                                    // so stage it for confirmation instead of sending immediately.
                                    if ui.button("Delete dir").clicked() {
                                        let mut path = app.current_path.clone();
                                        path.push(entry.name.clone());
                                        app.pending_delete_dir = Some(path);
                                    }
                                } else {
                                    if ui.button("Download").clicked() {
                                        let mut path = app.current_path.clone();
                                        path.push(entry.name.clone());
                                        let save_to = rfd::FileDialog::new()
                                            .set_file_name(&entry.name)
                                            .save_file();
                                        if let Some(save_to) = save_to {
                                            // Arm the progress bar before sending: the
                                            // worker reports bytes as chunks arrive.
                                            app.download = DownloadState {
                                                active: true,
                                                path: path.clone(),
                                                total_bytes: entry.file_size,
                                                bytes_read: 0,
                                            };
                                            app.send(Command::Download { path, save_to });
                                        }
                                    }
                                    // Deletion is destructive, so stage it for
                                    // confirmation instead of sending immediately.
                                    if ui.button("Delete").clicked() {
                                        let mut path = app.current_path.clone();
                                        path.push(entry.name.clone());
                                        app.pending_delete_file = Some(path);
                                    }
                                }
                            });
                        });
                    }
                });
        });
}

fn short_hash(h: &str) -> String {
    if h.len() > 12 {
        format!("{}…", &h[..12])
    } else {
        h.to_string()
    }
}

fn walk_dir(base: &PathBuf, dir: &PathBuf, out: &mut Vec<UploadEntry>) {
    if let Ok(entries) = std::fs::read_dir(dir) {
        for e in entries.flatten() {
            let p = e.path();
            if p.is_dir() {
                walk_dir(base, &p, out);
            } else if p.is_file() {
                let rel = p.strip_prefix(base).unwrap_or(&p);
                let comps = rel.components()
                    .map(|c| c.as_os_str().to_string_lossy().to_string())
                    .collect::<Vec<_>>();
                let size = std::fs::metadata(&p).map(|m| m.len()).unwrap_or(0);
                out.push(UploadEntry {
                    source_path: p.clone(),
                    path_components: comps,
                    file_size: size,
                });
            }
        }
    }
}

/// Stages a batch of dropped files/directories for confirmation in the browser
/// view. Dropped files land directly under the current directory; dropped
/// directories keep their top-level name (contents go to <current>/<dir>/...).
/// Nothing is sent to the daemon until the user confirms in the dialog.
fn handle_drops(app: &mut App, roots: &[PathBuf]) {
    if app.view != View::Browser {
        app.status = "Switch to the browser view to upload dropped files".to_string();
        return;
    }
    if app.upload.active {
        app.status = "An upload is already in progress; cancel it first".to_string();
        return;
    }
    let mut entries: Vec<UploadEntry> = Vec::new();
    for root in roots {
        entries.extend(collect_drop_entries(root));
    }
    // Dedupe by destination path (the daemon does not check intra-request
    // duplicates): dropping the same folder twice, or a folder and a file it
    // contains, must upload each file once. First occurrence wins.
    let mut seen: HashSet<Vec<String>> = HashSet::new();
    entries.retain(|e| {
        let dest: Vec<String> = app.current_path.iter().cloned().chain(e.path_components.iter().cloned()).collect();
        seen.insert(dest)
    });
    if entries.is_empty() {
        app.status = "No files to upload".to_string();
        return;
    }
    let total_bytes = entries.iter().map(|e| e.file_size).sum::<u64>();
    app.pending_drop = Some(PendingDrop {
        roots: roots.to_vec(),
        entries,
        total_bytes,
        // Default off; the user opts in via the checkbox in the confirm dialog.
        all_or_nothing: false,
    });
}

/// Collects upload entries for one dropped path. A file becomes a single entry
/// named after itself (lands directly under the destination). A directory keeps
/// its top-level name: every contained file lands under <destination>/<dir>/... .
fn collect_drop_entries(root: &PathBuf) -> Vec<UploadEntry> {
    if !root.is_dir() {
        let size = std::fs::metadata(root).map(|m| m.len()).unwrap_or(0);
        let name = root.file_name().map(|n| n.to_string_lossy().to_string()).unwrap_or_else(|| "file".to_string());
        return vec![UploadEntry {
            source_path: root.clone(),
            path_components: vec![name],
            file_size: size,
        }];
    }
    let dir_name = root.file_name().map(|n| n.to_string_lossy().to_string()).unwrap_or_else(|| "dir".to_string());
    let mut out: Vec<UploadEntry> = Vec::new();
    walk_dir(root, root, &mut out);
    for e in &mut out {
        e.path_components.insert(0, dir_name.clone());
    }
    out
}

/// The drag-and-drop confirmation panel. Shows the staged batch (count, size,
/// dropped roots), the destination (current directory), an all-or-nothing
/// checkbox, and Upload / Cancel buttons. Only on Upload is a single atomic
/// BeginUpload session sent; Cancel discards the batch without sending anything.
fn draw_pending_drop_dialog(ui: &mut egui::Ui, app: &mut App) {
    let Some(pending) = app.pending_drop.as_ref() else { return };
    // Copy out everything we need so the immutable borrow of pending_drop ends
    // before any mutation below.
    let n_files = pending.entries.len();
    let total_bytes = pending.total_bytes;
    let roots: Vec<String> = pending.roots.iter().map(|r| r.display().to_string()).collect();

    ui.add_space(10.0);
    ui.group(|ui| {
        ui.heading(format!("Upload {} files ({} bytes)", n_files, fmt_bytes(total_bytes)));
        let dest = if app.current_path.is_empty() { "/".to_string() } else { format!("/{}", app.current_path.join("/")) };
        ui.label(format!("Destination: {}", dest));
        ui.label("Dropped items:");
        for r in &roots {
            ui.label(format!("  \u{2022} {}", r));
        }
        // all-or-nothing applies to every file of this batch (per-file column
        // on each fs row the daemon creates).
        if let Some(p) = app.pending_drop.as_mut() {
            ui.checkbox(&mut p.all_or_nothing, "all-or-nothing");
        }
    });
    ui.horizontal(|ui| {
        if ui.button("Upload").clicked() {
            let Some(p) = app.pending_drop.take() else { return };
            // Prime the upload-progress state; the existing event handlers
            // (BeginUploadOk -> UploadFiles, progress, commit) take over from
            // here.
            app.upload.entries = p.entries.clone();
            app.upload.total_bytes = p.total_bytes;
            app.upload.sent_bytes = 0;
            app.upload.current_entry = 0;
            app.upload.message = String::new();
            app.send(Command::BeginUpload {
                dst_root: app.current_path.clone(),
                entries: p.entries,
                all_or_nothing: if p.all_or_nothing { 1 } else { 0 },
            });
        }
        if ui.button("Cancel").clicked() {
            app.pending_drop = None;
            app.status = "Upload cancelled".to_string();
        }
    });
}

/// The delete confirmation panel (browser view), shared by file and directory
/// deletes (`is_dir` selects which). Shows the target path and a warning that
/// it cannot be undone; only on Delete is Command::DeleteFile or
/// Command::DeleteDirectory sent, Cancel discards the staged path.
fn draw_delete_dialog(ui: &mut egui::Ui, app: &mut App, is_dir: bool) {
    let staged: Option<&Vec<String>> = if is_dir {
        app.pending_delete_dir.as_ref()
    } else {
        app.pending_delete_file.as_ref()
    };
    let Some(path) = staged else { return };
    // Trailing slash only for directories (a file is not a container).
    let display = if path.is_empty() { "/".to_string() } else { format!("/{}{}", path.join("/"), if is_dir { "/" } else { "" }) };

    ui.add_space(10.0);
    ui.group(|ui| {
        if is_dir {
            ui.heading(format!("Delete directory {}", display));
            ui.label(
                "This recursively deletes the directory and everything inside it \
                 (all files free their superblocks). This cannot be undone.",
            );
        } else {
            ui.heading(format!("Delete file {}", display));
            ui.label("This deletes the file and frees its superblocks. This cannot be undone.");
        }
    });
    ui.horizontal(|ui| {
        if ui.button("Delete").clicked() {
            let staged = if is_dir { app.pending_delete_dir.take() } else { app.pending_delete_file.take() };
            if let Some(path) = staged {
                if is_dir {
                    app.send(Command::DeleteDirectory { path });
                } else {
                    app.send(Command::DeleteFile { path });
                }
            }
        }
        if ui.button("Cancel").clicked() {
            if is_dir {
                app.pending_delete_dir = None;
            } else {
                app.pending_delete_file = None;
            }
            app.status = "Delete cancelled".to_string();
        }
    });
}

fn draw_admin(ui: &mut egui::Ui, app: &mut App) {
    // The admin view is long (users, groups, edit panels); make the whole
    // body scrollable when it overflows the window.
    egui::ScrollArea::vertical()
        .auto_shrink([false, false])
        .show(ui, |ui| {
            draw_admin_body(ui, app);
        });
}

/// The controls, progress and outcome of one of the daemon's background jobs.
fn draw_job(ui: &mut egui::Ui, app: &mut App, job: Job) {
    // Only one job may be unfinished at a time.
    let blocked = app.jobs.iter().any(|j| j.job != job && j.status.as_ref().is_some_and(|s| s.is_unfinished()));
    let info = app.jobs.iter().find(|j| j.job == job).unwrap();
    let status = info.status.clone();
    let status_error = info.status_error.clone();
    let state = status.as_ref().map(|s| s.state).unwrap_or_default();
    let running = status.as_ref().is_some_and(|s| s.is_running());
    let interrupted = state == pb::JobState::Interrupted;

    ui.group(|ui| {
        let (title, description) = match job {
            Job::Scrub => ("Scrub", "Verifies every file, and repairs what can be repaired."),
            Job::BurnIn => ("Burn-in", "Writes random data to all unused space. The pool is read-only meanwhile."),
            Job::BurnInCheck => ("Burn-in check", "Reads the entire pool, and takes note of bad superblocks."),
        };
        ui.label(title);
        ui.weak(description);
        if job == Job::Scrub {
            ui.add_enabled_ui(!running && !interrupted, |ui| {
                ui.checkbox(&mut app.scrub_dry_run, "dry run");
            });
        }
        ui.horizontal(|ui| {
            let verb = if interrupted { "Resume" } else { "Start" };
            let start = egui::Button::new(format!("{} {}", verb, job.name()));
            if ui.add_enabled(!running && !blocked, start).clicked() {
                let dry_run = match &status {
                    Some(s) if interrupted => s.dry_run,
                    _ => app.scrub_dry_run,
                };
                app.send(Command::StartJob { job, dry_run });
            }
            // An interrupted job can be cancelled too, instead of resumed.
            let cancel = egui::Button::new(format!("Cancel {}", job.name()));
            if ui.add_enabled(state == pb::JobState::Running || interrupted, cancel).clicked() {
                app.send(Command::CancelJob { job });
            }
        });
        if let Some(s) = status.filter(|s| s.state != pb::JobState::NotStarted) {
            let dry_run = if s.dry_run { " (dry run)" } else { "" };
            ui.label(format!("{}{}", s.state_name(), dry_run));
            if s.is_unfinished() {
                ui.add(egui::ProgressBar::new(s.progress()).text(format!(
                    "{:.1}% ({} of {} superblocks)",
                    s.progress() * 100.0,
                    s.completed_superblocks,
                    s.total_superblocks,
                )));
            }
            ui.label(s.details);
            if !s.error.is_empty() {
                ui.label(format!("Error: {}", s.error));
            }
        }
        if let Some(e) = status_error {
            ui.label(format!("Status not available: {}", e));
        }
    });
}

pub(crate) fn draw_admin_body(ui: &mut egui::Ui, app: &mut App) {
    ui.heading("Admin tools");

    // Change own password
    ui.group(|ui| {
        ui.label("Change my password");
        ui.horizontal(|ui| {
            ui.label("Old:");
            ui.text_edit_singleline(&mut app.change_old);
        });
        ui.horizontal(|ui| {
            ui.label("New:");
            ui.text_edit_singleline(&mut app.change_new);
        });
        if ui.button("Change").clicked() {
            let u = app.username.clone();
            let o = app.change_old.clone();
            let n = app.change_new.clone();
            app.send(Command::ChangeOwnPassword { username: u, old_password: o, new_password: n });
        }
    });

    ui.separator();

    for job in Job::ALL {
        draw_job(ui, app, job);
        ui.separator();
    }

    // Create user / group
    ui.group(|ui| {
        ui.label("Create user");
        ui.horizontal(|ui| {
            ui.label("Username:");
            ui.text_edit_singleline(&mut app.new_user);
        });
        ui.horizontal(|ui| {
            ui.label("Password:");
            ui.text_edit_singleline(&mut app.new_user_pass);
        });
        if ui.button("Create user").clicked() {
            let u = app.new_user.clone();
            let p = app.new_user_pass.clone();
            app.send(Command::CreateUser { username: u, password: p });
        }
        ui.horizontal(|ui| {
            ui.label("Group name:");
            ui.text_edit_singleline(&mut app.new_group);
        });
        if ui.button("Create group").clicked() {
            let n = app.new_group.clone();
            app.send(Command::CreateGroup { name: n });
        }
    });

    ui.separator();

    // Users list
    ui.heading("Users");
    for user in &app.users {
        ui.horizontal(|ui| {
            ui.label(format!("{}  [groups: {}]", user.username, user.group_names.join(",")));
            ui.label(format!("perms: {}", user.permissions));
            let uname = user.username.clone();
            if ui.button("Edit").clicked() {
                app.edit_user = Some(uname.clone());
                app.edit_user_perms = user.permissions.clone();
                app.edit_user_groups = user.group_names.join(",");
            }
            if ui.button("Reset password").clicked() {
                app.reset_user = Some(uname);
                app.reset_pass.clear();
            }
        });
    }

    // User edit panel
    if let Some(uname) = app.edit_user.clone() {
        ui.group(|ui| {
            ui.label(format!("Edit user: {}", uname));
            ui.horizontal(|ui| {
                ui.label("Permissions (comma-separated, '*' = all):");
                ui.text_edit_singleline(&mut app.edit_user_perms);
            });
            ui.horizontal(|ui| {
                ui.label("Groups (comma-separated):");
                ui.text_edit_singleline(&mut app.edit_user_groups);
            });
            if ui.button("Save user").clicked() {
                let perms = app.edit_user_perms.clone();
                let groups = app.edit_user_groups.split(',')
                    .map(|s| s.trim())
                    .filter(|s| !s.is_empty())
                    .map(|s| s.to_string())
                    .collect::<Vec<_>>();
                app.send(Command::SetUserPermissions { username: uname.clone(), permissions: perms });
                app.send(Command::SetGroupsForUser { username: uname.clone(), group_names: groups });
                app.edit_user = None;
            }
            if ui.button("Cancel").clicked() {
                app.edit_user = None;
            }
        });
    }

    // Reset password panel
    if let Some(uname) = app.reset_user.clone() {
        ui.group(|ui| {
            ui.label(format!("Reset password for: {}", uname));
            ui.horizontal(|ui| {
                ui.label("New password:");
                ui.text_edit_singleline(&mut app.reset_pass);
            });
            if ui.button("Confirm reset").clicked() {
                let np = app.reset_pass.clone();
                app.send(Command::ResetUserPassword { username: uname.clone(), new_password: np });
                app.reset_user = None;
            }
            if ui.button("Cancel").clicked() {
                app.reset_user = None;
            }
        });
    }

    // Groups list
    ui.heading("Groups");
    for group in &app.groups {
        ui.horizontal(|ui| {
            ui.label(format!("{}  [perms: {}]", group.name, group.permissions));
            let gname = group.name.clone();
            if ui.button("Edit").clicked() {
                app.edit_group = Some(gname);
                app.edit_group_perms = group.permissions.clone();
            }
        });
    }

    // Group edit panel
    if let Some(gname) = app.edit_group.clone() {
        ui.group(|ui| {
            ui.label(format!("Edit group: {}", gname));
            ui.horizontal(|ui| {
                ui.label("Permissions (comma-separated, '*' = all):");
                ui.text_edit_singleline(&mut app.edit_group_perms);
            });
            if ui.button("Save group").clicked() {
                let perms = app.edit_group_perms.clone();
                app.send(Command::SetGroupPermissions { name: gname.clone(), permissions: perms });
                app.edit_group = None;
            }
            if ui.button("Cancel").clicked() {
                app.edit_group = None;
            }
        });
    }
}
