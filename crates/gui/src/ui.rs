//! egui drawing code: the eframe app wrapper and the per-view draw functions.
//! All UI state lives in `App` (see `app`); this module only renders it and
//! translates widget interactions into `Command`s.

use crate::app::{App, View};
use crate::config;
use crate::messages::{Command, UploadEntry};
use eframe::egui;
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
        let app = &mut self.app;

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

                    if !info.unusable_superblock_ids.is_empty() {
                        let ids = info.unusable_superblock_ids.iter().map(|id| id.to_string()).collect::<Vec<_>>().join(", ");
                        info_row(ui, format!("Unusable superblocks ({})", info.unusable_superblocks), ids);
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

    // Breadcrumb
    ui.horizontal(|ui| {
        if ui.button("root").clicked() {
            app.send(Command::ListDir { path: vec![] });
        }
        for (i, comp) in app.current_path.iter().enumerate() {
            ui.label("/");
            let label = comp.clone();
            if ui.button(label).clicked() {
                let path = app.current_path[..i + 1].to_vec();
                app.send(Command::ListDir { path });
            }
        }
    });

    ui.separator();

    // Upload controls
    ui.horizontal(|ui| {
        ui.label("Upload to:");
        ui.text_edit_singleline(&mut app.dst_root);
        ui.checkbox(&mut app.all_or_nothing, "all-or-nothing");
        if ui.button("Upload file...").clicked() {
            start_upload(app, false);
        }
        if ui.button("Upload directory...").clicked() {
            start_upload(app, true);
        }
        if app.upload.active {
            if ui.button("Cancel upload").clicked() {
                let sid = app.upload.session_id.clone();
                app.send(Command::AbortUpload { session_id: sid });
            }
        }
    });

    // Upload progress
    if app.upload.active {
        let total = app.upload.total_bytes.max(1);
        let pct = (app.upload.sent_bytes as f32 / total as f32) * 100.0;
        let pct_str = format!("{:.1}", pct);
        ui.label(format!(
            "Uploading entry {}/{}: {}%",
            app.upload.current_entry + 1,
            app.upload.entries.len(),
            pct_str
        ));
    }

    ui.separator();

    // Entries table
    for entry in &app.entries {
        ui.horizontal(|ui| {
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
                ui.label(format!(
                    "{}  ({} bytes, hash={}, aon={}, sbs={})",
                    entry.name,
                    entry.file_size,
                    short_hash(&entry.stored_hash),
                    entry.all_or_nothing,
                    entry.superblock_count,
                ));
                if ui.button("Download").clicked() {
                    let mut path = app.current_path.clone();
                    path.push(entry.name.clone());
                    let save_to = rfd::FileDialog::new()
                        .set_file_name(&entry.name)
                        .save_file();
                    if let Some(save_to) = save_to {
                        app.send(Command::Download { path, save_to });
                    }
                }
                if ui.button("Delete").clicked() {
                    let mut path = app.current_path.clone();
                    path.push(entry.name.clone());
                    app.send(Command::DeleteFile { path });
                }
            }
        });
    }
}

fn short_hash(h: &str) -> String {
    if h.len() > 12 {
        format!("{}…", &h[..12])
    } else {
        h.to_string()
    }
}

/// Starts an upload: opens a file/directory picker, walks the tree into
/// entries, and sends BeginUpload.
fn start_upload(app: &mut App, is_dir: bool) {
    let picked = if is_dir {
        rfd::FileDialog::new().pick_folder()
    } else {
        rfd::FileDialog::new().pick_file()
    };
    if let Some(picked) = picked {
        let entries = collect_entries(&picked, is_dir);
        if entries.is_empty() {
            app.status = "No files to upload".to_string();
            return;
        }
        let total = entries.iter().map(|e| e.file_size).sum::<u64>();
        let dst_root = parse_dst_root(&app.dst_root);
        app.upload.entries = entries.clone();
        app.upload.total_bytes = total;
        app.upload.sent_bytes = 0;
        app.upload.current_entry = 0;
        app.upload.message = String::new();
        app.send(Command::BeginUpload {
            dst_root,
            entries,
            all_or_nothing: if app.all_or_nothing { 1 } else { 0 },
        });
    }
}

/// Parses the destination root text field into path components.
fn parse_dst_root(s: &str) -> Vec<String> {
    s.split('/')
        .filter(|c| !c.is_empty())
        .map(|c| c.to_string())
        .collect()
}

/// Recursively collects files under a local path into upload entries.
/// For a single file, returns one entry with the file's name.
fn collect_entries(path: &PathBuf, is_dir: bool) -> Vec<UploadEntry> {
    let mut out: Vec<UploadEntry> = Vec::new();
    if !is_dir {
        let size = std::fs::metadata(path).map(|m| m.len()).unwrap_or(0);
        let name = path.file_name().map(|n| n.to_string_lossy().to_string()).unwrap_or_else(|| "file".to_string());
        out.push(UploadEntry {
            source_path: path.clone(),
            path_components: vec![name],
            file_size: size,
        });
        return out;
    }
    walk_dir(path, path, &mut out);
    out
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

fn draw_admin(ui: &mut egui::Ui, app: &mut App) {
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

    // Scrub
    ui.group(|ui| {
        ui.label("Scrub");
        ui.checkbox(&mut app.scrub_dry_run, "dry run");
        if ui.button("Run scrub").clicked() {
            app.send(Command::Scrub { dry_run: app.scrub_dry_run });
        }
        if let Some(r) = app.scrub_result.clone() {
            ui.label(r);
        }
    });

    ui.separator();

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
