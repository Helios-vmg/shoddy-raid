//! Background worker: owns the tokio runtime, the daemon client, and the
//! session token. The UI sends `Command`s over an mpsc channel and receives
//! `Event`s back; this module translates each command into gRPC calls against
//! the daemon and reports the outcome.
//!
//! The client is established lazily on the first Connect command (sent by the
//! login screen), so a failed initial connection never kills the worker — the
//! user can pick another beacon-discovered daemon and retry.

use crate::client::{self, stream_upload_session, with_session};
use crate::messages::{Command, Event};
use daemon::pb;
use futures_util::StreamExt; // for .chain() on the BeginUpload entry batches
use std::io::Write;
use std::sync::mpsc as std_mpsc;

/// Spawns the worker thread. `endpoint`/`ca_cert` are the CLI defaults, used
/// only if a command arrives before any Connect (the login screen always
/// sends Connect first).
pub fn spawn_worker(
    endpoint: String,
    ca_cert: Option<String>,
    cmd_rx: std_mpsc::Receiver<Command>,
    evt_tx: std_mpsc::Sender<Event>,
) {
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Runtime::new().expect("failed to start tokio runtime");
        runtime.block_on(async move {
            // Default endpoint/cert (CLI args). Used only if a command arrives
            // before any Connect; the login screen always sends Connect first.
            let default_endpoint = endpoint;
            let default_cert = ca_cert;
            let mut client: Option<client::DaemonClient> = None;
            let mut token: Option<String> = None;

            while let Ok(cmd) = cmd_rx.recv() {
                match cmd {
                    Command::Connect { endpoint, tls_cert_pem, ca_cert_path } => {
                        // Drop any previous session: the token belongs to the
                        // old daemon and is meaningless on a new one.
                        token = None;
                        // Prefer the beacon-advertised cert (inline PEM); fall
                        // back to reading a CA file from disk if only a path
                        // was provided (CLI endpoint).
                        let mut cert_pem: Option<String> = tls_cert_pem.clone();
                        if cert_pem.is_none() {
                            if let Some(p) = &ca_cert_path {
                                match std::fs::read_to_string(p) {
                                    Ok(c) => cert_pem = Some(c),
                                    Err(e) => {
                                        evt_tx.send(Event::ConnectErr { message: format!("Failed to read CA cert {}: {}", p, e) }).ok();
                                    }
                                }
                            }
                        }
                        match client::DaemonClient::connect(&endpoint, cert_pem.as_deref()).await {
                            Ok(c) => {
                                client = Some(c);
                                evt_tx.send(Event::ConnectOk { endpoint }).ok();
                            }
                            Err(e) => {
                                evt_tx.send(Event::ConnectErr { message: format!("Failed to connect to {}: {}", endpoint, e) }).ok();
                            }
                        }
                    }
                    Command::Logout => {
                        if let (Some(c), Some(t)) = (&client, token.clone()) {
                            let _ = c.auth().logout(with_session(pb::LogoutRequest { token: t.clone() }, &t)).await;
                        }
                        token = None;
                        evt_tx.send(Event::LogoutOk).ok();
                    }
                    Command::Login { username, password } => {
                        // Resolve the client: use the connected one if present,
                        // otherwise connect to the CLI default endpoint.
                        let c = match &client {
                            Some(c) => c.clone(),
                            None => match client::DaemonClient::connect(&default_endpoint, default_cert.as_deref()).await {
                                Ok(c) => { client = Some(c.clone()); c }
                                Err(e) => {
                                    evt_tx.send(Event::LoginErr { message: format!("Failed to connect to {}: {}", default_endpoint, e) }).ok();
                                    continue;
                                }
                            },
                        };
                        let resp = c.auth().authenticate(pb::AuthenticateRequest {
                            username: username.clone(),
                            password,
                        }).await;
                        match resp {
                            Ok(r) => {
                                let t = r.into_inner().token;
                                token = Some(t.clone());
                                evt_tx.send(Event::LoginOk { token: t, username }).ok();
                            }
                            Err(e) => {
                                evt_tx.send(Event::LoginErr { message: e.message().to_string() }).ok();
                            }
                        }
                    }
                    Command::Info => {
                        let Some(c) = client.as_ref() else { continue };
                        let tok = token.clone().unwrap_or_default();
                        let resp = c.pool().info(with_session(pb::InfoRequest {}, &tok)).await;
                        match resp {
                            Ok(r) => {
                                evt_tx.send(Event::InfoOk { info: r.into_inner() }).ok();
                            }
                            Err(e) => {
                                evt_tx.send(Event::InfoErr { message: e.message().to_string() }).ok();
                            }
                        }
                    }
                    Command::ListDir { path } => {
                        let Some(c) = client.as_ref() else { continue };
                        let tok = token.clone().unwrap_or_default();
                        let resp = c.pool().list_directory(with_session(pb::ListDirectoryRequest {
                            path_components: path.clone(),
                        }, &tok)).await;
                        match resp {
                            Ok(r) => {
                                evt_tx.send(Event::ListDirOk { path, entries: r.into_inner().entries }).ok();
                            }
                            Err(e) => {
                                evt_tx.send(Event::ListDirErr { message: e.message().to_string() }).ok();
                            }
                        }
                    }
                    Command::Download { path, save_to } => {
                        let Some(c) = client.as_ref() else { continue };
                        let tok = token.clone().unwrap_or_default();
                        let resp = c.pool().read_file(with_session(pb::ReadFileRequest {
                            path_components: path.clone(),
                            offset: 0,
                            length: 0,
                        }, &tok)).await;
                        match resp {
                            Ok(r) => {
                                let mut stream = r.into_inner();
                                let mut out = std::fs::File::create(&save_to).ok();
                                let mut final_status: Option<pb::ReadFileChunk> = None;
                                let mut ok = true;
                                // Cumulative bytes received, reported to the UI
                                // after every chunk so a large file shows live
                                // progress instead of nothing until completion.
                                let mut bytes_read: u64 = 0;
                                loop {
                                    let msg = stream.message().await;
                                    match msg {
                                        Ok(Some(c)) => {
                                            let len = c.data.len() as u64;
                                            if c.r#final {
                                                final_status = Some(c);
                                            } else if let Some(f) = out.as_mut() {
                                                f.write_all(&c.data).ok();
                                            }
                                            bytes_read += len;
                                            evt_tx.send(Event::DownloadProgress { bytes_read }).ok();
                                        }
                                        Ok(None) => break,
                                        Err(e) => {
                                            ok = false;
                                            evt_tx.send(Event::DownloadErr { message: e.message().to_string() }).ok();
                                            break;
                                        }
                                    }
                                }
                                if ok {
                                    let fs = final_status.unwrap_or(pb::ReadFileChunk {
                                        data: vec![], r#final: true, unrecoverable_superblocks: vec![],
                                        whole_file_hash_match: false, aborted_and_deleted: false,
                                    });
                                    // All-or-nothing abort: the partial bytes must not be
                                    // kept — remove whatever was written so far. The pool
                                    // DB record stays; data deletion is a user action.
                                    if fs.aborted_and_deleted {
                                        let _ = std::fs::remove_file(&save_to);
                                    }
                                    let msg = format!(
                                        "hash_match={} unrecoverable={} aborted={}",
                                        fs.whole_file_hash_match, fs.unrecoverable_superblocks.len(), fs.aborted_and_deleted
                                    );
                                    evt_tx.send(Event::DownloadOk { path, message: msg }).ok();
                                }
                            }
                            Err(e) => {
                                evt_tx.send(Event::DownloadErr { message: e.message().to_string() }).ok();
                            }
                        }
                    }
                    Command::BeginUpload { dst_root, entries, all_or_nothing } => {
                        let tok = token.clone().unwrap_or_default();
                        let Some(c) = client.as_ref() else { continue };
                        // BeginUpload is client-streaming: the first message
                        // carries dst_root + all_or_nothing, then one entry per
                        // message in bounded batches. No single gRPC message
                        // grows with the number of files, so a directory with
                        // thousands of entries never hits the 4 MiB default
                        // message limit (a unary request carrying them all would).
                        let req_entries: Vec<pb::UploadEntry> = entries.iter().map(|e| pb::UploadEntry {
                            path_components: e.path_components.clone(),
                            file_size: e.file_size,
                        }).collect();
                        const BATCH_BYTES: usize = 1024 * 1024; // ~1 MiB per message
                        let mut batches: Vec<Vec<pb::UploadEntry>> = Vec::new();
                        let mut cur: Vec<pb::UploadEntry> = Vec::new();
                        let mut cur_bytes: usize = 0;
                        for e in req_entries {
                            let sz = e.path_components.iter().map(|s| s.len()).sum::<usize>() + 8;
                            if !cur.is_empty() && cur_bytes + sz > BATCH_BYTES {
                                batches.push(std::mem::take(&mut cur));
                                cur_bytes = 0;
                            }
                            cur_bytes += sz;
                            cur.push(e);
                        }
                        if !cur.is_empty() {
                            batches.push(cur);
                        }
                        // Header message first (the daemon reads dst_root and
                        // all_or_nothing from it), then the entry batches.
                        let stream = futures_util::stream::once(async move { pb::BeginUploadRequest {
                            dst_root,
                            entries: Vec::new(),
                            all_or_nothing,
                        }}).chain(futures_util::stream::iter(batches.into_iter().map(|batch| pb::BeginUploadRequest {
                            dst_root: Vec::<String>::new(),
                            entries: batch,
                            all_or_nothing: 0,
                        })));
                        let resp = c.pool().begin_upload(with_session(stream, &tok)).await;
                        match resp {
                            Ok(r) => {
                                let b = r.into_inner();
                                evt_tx.send(Event::BeginUploadOk {
                                    session_id: b.session_id,
                                    committed: b.committed,
                                    files_committed: b.files_committed,
                                    stored_bytes: b.stored_bytes,
                                    write_order: b.write_order,
                                }).ok();
                            }
                            Err(e) => {
                                evt_tx.send(Event::BeginUploadErr { message: e.message().to_string() }).ok();
                            }
                        }
                    }
                    Command::UploadFiles { session_id, entries, write_order } => {
                        let Some(c) = client.as_ref() else { continue };
                        let tok = token.clone().unwrap_or_default();
                        // Send order: virtual entries first (in the daemon's
                        // write_order — smallest virtual file first), then any
                        // physical entries not listed, in declaration order.
                        // Virtual files pack into a shared container stream, so
                        // the daemon enforces this relative order.
                        let mut order: Vec<usize> = write_order.iter().map(|&i| i as usize).collect();
                        for i in 0..entries.len() {
                            if !order.contains(&i) {
                                order.push(i);
                            }
                        }
                        // Upload the WHOLE session in ONE WriteUploadFile RPC.
                        // The client bundles ≤1 MiB of data per message (chunks
                        // of different files may share a message), so thousands
                        // of small files cost as few gRPC frames as possible
                        // instead of one RPC per file. Memory stays ~3 MiB
                        // regardless of total size — directories larger than RAM
                        // can be uploaded without buffering them whole. Live
                        // progress: the reader thread reports cumulative bytes,
                        // so the UI bar tracks the whole upload continuously.
                        let ordered_entries: Vec<(u32, std::path::PathBuf)> = order.iter()
                            .map(|&idx| (idx as u32, entries[idx].source_path.clone()))
                            .collect();
                        let resp = stream_upload_session(&mut c.pool(), session_id.clone(), ordered_entries, &tok, Some(evt_tx.clone())).await;
                        match resp {
                            Ok(w) => {
                                evt_tx.send(Event::WriteFileOk {
                                    received_bytes: w.received_bytes,
                                    complete: w.complete,
                                    committed: w.committed,
                                    files_committed: w.files_committed,
                                    stored_bytes: w.stored_bytes,
                                }).ok();
                            }
                            Err(e) => {
                                // The upload failed (e.g. a local file couldn't
                                // be read because it's locked). Release the
                                // daemon's reservation so the reserved
                                // superblocks/paths are freed for subsequent
                                // uploads. This is essential when the reader
                                // thread failed on the FIRST file: the stream
                                // is empty, so the daemon never learned the
                                // session_id and could not release it itself —
                                // without this the reservation leaks and every
                                // later upload fails with "insufficient space"
                                // until the daemon restarts. AbortUpload is
                                // idempotent, so it's safe even when the daemon
                                // already released the session on its own error
                                // path.
                                let _ = c.pool().abort_upload(with_session(pb::AbortUploadRequest {
                                    session_id: session_id.clone(),
                                }, &tok)).await;
                                evt_tx.send(Event::WriteFileErr { message: e.to_string() }).ok();
                            }
                        }
                    }
                    Command::AbortUpload { session_id } => {
                        let Some(c) = client.as_ref() else { continue };
                        let tok = token.clone().unwrap_or_default();
                        let resp = c.pool().abort_upload(with_session(pb::AbortUploadRequest {
                            session_id,
                        }, &tok)).await;
                        match resp {
                            Ok(_) => {
                                evt_tx.send(Event::AbortUploadOk).ok();
                            }
                            Err(e) => {
                                evt_tx.send(Event::AbortUploadErr { message: e.message().to_string() }).ok();
                            }
                        }
                    }
                    Command::CreateDirectory { path } => {
                        let Some(c) = client.as_ref() else { continue };
                        let tok = token.clone().unwrap_or_default();
                        let resp = c.pool().create_directory(with_session(pb::CreateDirectoryRequest {
                            path_components: path.clone(),
                        }, &tok)).await;
                        match resp {
                            Ok(r) => {
                                evt_tx.send(Event::CreateDirectoryOk { path, created: r.into_inner().created }).ok();
                            }
                            Err(e) => {
                                evt_tx.send(Event::CreateDirectoryErr { message: e.message().to_string() }).ok();
                            }
                        }
                    }
                    Command::DeleteFile { path } => {
                        let Some(c) = client.as_ref() else { continue };
                        let tok = token.clone().unwrap_or_default();
                        let resp = c.pool().delete_file(with_session(pb::DeleteFileRequest {
                            path_components: path.clone(),
                        }, &tok)).await;
                        match resp {
                            Ok(_) => {
                                evt_tx.send(Event::DeleteFileOk { path }).ok();
                            }
                            Err(e) => {
                                evt_tx.send(Event::DeleteFileErr { message: e.message().to_string() }).ok();
                            }
                        }
                    }
                    Command::DeleteDirectory { path } => {
                        let Some(c) = client.as_ref() else { continue };
                        let tok = token.clone().unwrap_or_default();
                        let resp = c.pool().delete_directory(with_session(pb::DeleteDirectoryRequest {
                            path_components: path.clone(),
                        }, &tok)).await;
                        match resp {
                            Ok(_) => {
                                evt_tx.send(Event::DeleteDirectoryOk { path }).ok();
                            }
                            Err(e) => {
                                evt_tx.send(Event::DeleteDirectoryErr { message: e.message().to_string() }).ok();
                            }
                        }
                    }
                    Command::Scrub { dry_run } => {
                        let Some(c) = client.as_ref() else { continue };
                        let tok = token.clone().unwrap_or_default();
                        let resp = c.pool().scrub(with_session(pb::ScrubRequest { dry_run }, &tok)).await;
                        match resp {
                            Ok(_) => {
                                evt_tx.send(Event::ScrubOk).ok();
                            }
                            Err(e) => {
                                evt_tx.send(Event::ScrubErr { message: e.message().to_string() }).ok();
                            }
                        }
                    }
                    Command::ScrubStatus => {
                        let Some(c) = client.as_ref() else { continue };
                        let tok = token.clone().unwrap_or_default();
                        let resp = c.pool().scrub_status(with_session(pb::ScrubStatusRequest {}, &tok)).await;
                        match resp {
                            Ok(r) => {
                                evt_tx.send(Event::ScrubStatusOk { status: r.into_inner() }).ok();
                            }
                            Err(e) => {
                                evt_tx.send(Event::ScrubStatusErr { message: e.message().to_string() }).ok();
                            }
                        }
                    }
                    Command::CancelScrub => {
                        let Some(c) = client.as_ref() else { continue };
                        let tok = token.clone().unwrap_or_default();
                        let resp = c.pool().cancel_scrub(with_session(pb::CancelScrubRequest {}, &tok)).await;
                        match resp {
                            Ok(_) => {
                                evt_tx.send(Event::CancelScrubOk).ok();
                            }
                            Err(e) => {
                                evt_tx.send(Event::CancelScrubErr { message: e.message().to_string() }).ok();
                            }
                        }
                    }
                    Command::ListUsers => {
                        let Some(c) = client.as_ref() else { continue };
                        let tok = token.clone().unwrap_or_default();
                        let resp = c.auth().list_users(with_session(pb::ListUsersRequest {}, &tok)).await;
                        match resp {
                            Ok(r) => {
                                evt_tx.send(Event::ListUsersOk { users: r.into_inner().users }).ok();
                            }
                            Err(e) => {
                                evt_tx.send(Event::ListUsersErr { message: e.message().to_string() }).ok();
                            }
                        }
                    }
                    Command::ListGroups => {
                        let Some(c) = client.as_ref() else { continue };
                        let tok = token.clone().unwrap_or_default();
                        let resp = c.auth().list_groups(with_session(pb::ListGroupsRequest {}, &tok)).await;
                        match resp {
                            Ok(r) => {
                                evt_tx.send(Event::ListGroupsOk { groups: r.into_inner().groups }).ok();
                            }
                            Err(e) => {
                                evt_tx.send(Event::ListGroupsErr { message: e.message().to_string() }).ok();
                            }
                        }
                    }
                    Command::ListPermissions => {
                        let Some(c) = client.as_ref() else { continue };
                        let tok = token.clone().unwrap_or_default();
                        let resp = c.auth().list_permissions(with_session(pb::ListPermissionsRequest {}, &tok)).await;
                        match resp {
                            Ok(r) => {
                                evt_tx.send(Event::ListPermissionsOk { permissions: r.into_inner().permissions }).ok();
                            }
                            Err(e) => {
                                evt_tx.send(Event::ListPermissionsErr { message: e.message().to_string() }).ok();
                            }
                        }
                    }
                    Command::CreateUser { username, password } => {
                        let Some(c) = client.as_ref() else { continue };
                        let tok = token.clone().unwrap_or_default();
                        let resp = c.auth().create_user(with_session(pb::CreateUserRequest { username, password }, &tok)).await;
                        match resp {
                            Ok(_) => {
                                evt_tx.send(Event::CreateUserOk).ok();
                            }
                            Err(e) => {
                                evt_tx.send(Event::CreateUserErr { message: e.message().to_string() }).ok();
                            }
                        }
                    }
                    Command::CreateGroup { name } => {
                        let Some(c) = client.as_ref() else { continue };
                        let tok = token.clone().unwrap_or_default();
                        let resp = c.auth().create_group(with_session(pb::CreateGroupRequest { name }, &tok)).await;
                        match resp {
                            Ok(_) => {
                                evt_tx.send(Event::CreateGroupOk).ok();
                            }
                            Err(e) => {
                                evt_tx.send(Event::CreateGroupErr { message: e.message().to_string() }).ok();
                            }
                        }
                    }
                    Command::SetGroupsForUser { username, group_names } => {
                        let Some(c) = client.as_ref() else { continue };
                        let tok = token.clone().unwrap_or_default();
                        let resp = c.auth().set_groups_for_user(with_session(pb::SetGroupsForUserRequest { username, group_names }, &tok)).await;
                        match resp {
                            Ok(_) => {
                                evt_tx.send(Event::SetGroupsForUserOk).ok();
                            }
                            Err(e) => {
                                evt_tx.send(Event::SetGroupsForUserErr { message: e.message().to_string() }).ok();
                            }
                        }
                    }
                    Command::SetUserPermissions { username, permissions } => {
                        let Some(c) = client.as_ref() else { continue };
                        let tok = token.clone().unwrap_or_default();
                        let resp = c.auth().set_user_permissions(with_session(pb::SetUserPermissionsRequest { username, permissions }, &tok)).await;
                        match resp {
                            Ok(_) => {
                                evt_tx.send(Event::SetUserPermissionsOk).ok();
                            }
                            Err(e) => {
                                evt_tx.send(Event::SetUserPermissionsErr { message: e.message().to_string() }).ok();
                            }
                        }
                    }
                    Command::SetGroupPermissions { name, permissions } => {
                        let Some(c) = client.as_ref() else { continue };
                        let tok = token.clone().unwrap_or_default();
                        let resp = c.auth().set_group_permissions(with_session(pb::SetGroupPermissionsRequest { name, permissions }, &tok)).await;
                        match resp {
                            Ok(_) => {
                                evt_tx.send(Event::SetGroupPermissionsOk).ok();
                            }
                            Err(e) => {
                                evt_tx.send(Event::SetGroupPermissionsErr { message: e.message().to_string() }).ok();
                            }
                        }
                    }
                    Command::ResetUserPassword { username, new_password } => {
                        let Some(c) = client.as_ref() else { continue };
                        let tok = token.clone().unwrap_or_default();
                        let resp = c.auth().reset_user_password(with_session(pb::ResetUserPasswordRequest { username, new_password }, &tok)).await;
                        match resp {
                            Ok(_) => {
                                evt_tx.send(Event::ResetUserPasswordOk).ok();
                            }
                            Err(e) => {
                                evt_tx.send(Event::ResetUserPasswordErr { message: e.message().to_string() }).ok();
                            }
                        }
                    }
                    Command::ChangeOwnPassword { username, old_password, new_password } => {
                        let Some(c) = client.as_ref() else { continue };
                        let tok = token.clone().unwrap_or_default();
                        let resp = c.auth().change_own_password(with_session(pb::ChangeOwnPasswordRequest { username, old_password, new_password }, &tok)).await;
                        match resp {
                            Ok(_) => {
                                evt_tx.send(Event::ChangeOwnPasswordOk).ok();
                            }
                            Err(e) => {
                                evt_tx.send(Event::ChangeOwnPasswordErr { message: e.message().to_string() }).ok();
                            }
                        }
                    }
                }
            }
        });
    });
}
