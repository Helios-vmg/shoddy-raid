//! A small gRPC client used to smoke-test the daemon.
//! Connects to the daemon endpoint and exercises the RPCs.
//!
//! The daemon enforces per-RPC permissions on every call except Authenticate,
//! so this client authenticates as root first (root holds the "*" wildcard)
//! and attaches the session token to every subsequent request. It also
//! verifies the login-time permission model: a user's effective permissions
//! are fixed at login and only change after re-authentication.

use anyhow::Result;
use daemon::pb;
use daemon::pb::pool_service_client::PoolServiceClient;
use daemon::pb::auth_service_client::AuthServiceClient;
use tonic::metadata::MetadataMap;
use tonic::transport::{Channel, ClientTlsConfig, Endpoint};

/// Wraps a message in a Request carrying the session token metadata.
fn with_session<T>(message: T, token: &str) -> tonic::Request<T> {
    let mut map = MetadataMap::new();
    map.insert("shoddyraid-session", token.parse().unwrap());
    let mut request = tonic::Request::new(message);
    *request.metadata_mut() = map;
    request
}

/// Wraps a batched-chunk message into a client-streaming Request carrying the
/// session token metadata. Used to drive the WriteUploadFile RPC: one call
/// per session, each message bundling ≤~1 MiB of chunks (any mix of entries).
fn with_session_stream(message: pb::WriteUploadFileRequest, token: &str) -> tonic::Request<tokio_stream::Iter<std::vec::IntoIter<pb::WriteUploadFileRequest>>> {
    let mut map = MetadataMap::new();
    map.insert("shoddyraid-session", token.parse().unwrap());
    let stream = tokio_stream::iter(vec![message]);
    let mut request = tonic::Request::new(stream);
    *request.metadata_mut() = map;
    request
}

/// Builds a single WriteUploadFileRequest bundling the given (entry, data)
/// pairs into ≤1 MiB messages' worth of chunks.
fn bundle(session_id: &str, parts: &[(u32, &[u8])]) -> pb::WriteUploadFileRequest {
    let mut chunks = Vec::new();
    for (idx, data) in parts {
        for piece in data.chunks(1024 * 1024) {
            chunks.push(pb::WriteUploadFileChunk {
                session_id: session_id.to_string(),
                entry_index: *idx,
                data: piece.to_vec(),
            });
        }
    }
    pb::WriteUploadFileRequest { chunks }
}

/// Builds the client-streaming BeginUpload Request: header message (dst_root +
/// all_or_nothing) first, then one entry-batch message.
fn begin_upload_stream(dst_root: Vec<String>, entries: Vec<pb::UploadEntry>, token: &str) -> tonic::Request<tokio_stream::wrappers::ReceiverStream<pb::BeginUploadRequest>> {
    let (tx, rx) = tokio::sync::mpsc::channel::<pb::BeginUploadRequest>(2);
    std::thread::spawn(move || {
        tx.blocking_send(pb::BeginUploadRequest { dst_root, all_or_nothing: 0, entries: Vec::new() }).ok();
        tx.blocking_send(pb::BeginUploadRequest { dst_root: Vec::<String>::new(), all_or_nothing: 0, entries }).ok();
    });
    let stream = tokio_stream::wrappers::ReceiverStream::new(rx);
    let mut map = MetadataMap::new();
    map.insert("shoddyraid-session", token.parse().unwrap());
    let mut request = tonic::Request::new(stream);
    *request.metadata_mut() = map;
    request
}

#[tokio::main]
async fn main() -> Result<()> {
    let endpoint_str = std::env::args().nth(1).unwrap_or_else(|| "http://127.0.0.1:9000".to_string());

    let channel = if endpoint_str.starts_with("https") {
        // TLS: use a self-signed cert, so disable cert verification via a
        // custom tls config with the server's own cert as CA.
        let cert = std::fs::read_to_string("/tmp/shoddy-test/server.pem")?;
        let tls = ClientTlsConfig::new()
            .ca_certificate(tonic::transport::Certificate::from_pem(&cert))
            .domain_name("localhost");
        Endpoint::from_shared(endpoint_str)?
            .tls_config(tls)?
            .connect()
            .await?
    } else {
        Channel::from_shared(endpoint_str)?.connect().await?
    };

    let mut pool = PoolServiceClient::new(channel.clone());
    let mut auth = AuthServiceClient::new(channel);

    // 0. Authenticate as root (root holds the "*" wildcard permission).
    let resp = auth.authenticate(pb::AuthenticateRequest {
        username: "root".to_string(),
        password: "root".to_string(),
    }).await?;
    let token = resp.into_inner().token;
    println!("AUTH: authenticated as root, token={}", &token[..8]);

    // 0b. ListPermissions must return the wildcard first, then all grantable
    // RPC names (24). ChangeOwnPassword is ungated and never listed; the gated
    // admin ChangePassword IS listed.
    let resp = auth.list_permissions(with_session(pb::ListPermissionsRequest {}, &token)).await?;
    let perms = resp.into_inner().permissions;
    assert_eq!(perms.first(), Some(&"*".to_string()), "wildcard must be listed first");
    assert_eq!(perms.len(), 27, "expected wildcard + 26 grantable RPC names");
    assert!(!perms.iter().any(|p| p == "AuthService/ChangeOwnPassword"),
        "ungated ChangeOwnPassword must not be a grantable permission");
    assert!(perms.iter().any(|p| p == "AuthService/ChangePassword"),
        "gated admin ChangePassword must be a grantable permission");
    assert!(perms.iter().any(|p| p == "PoolService/Upload"),
        "single upload permission must be a grantable permission");
    assert!(perms.iter().any(|p| p == "PoolService/CreateDirectory"),
        "CreateDirectory must be a grantable permission");
    println!("LIST_PERMISSIONS: {} entries ({} shown)", perms.len(), &perms[..3].join(","));

    // 1. Info (requires PoolService/Info — granted by root's full permission list).
    let resp = pool.info(with_session(pb::InfoRequest {}, &token)).await?;
    let info = resp.into_inner();
    println!("INFO: total_disks={} usable={} superblocks={}",
        info.total_disks, info.usable_pool_bytes, info.total_superblocks);
    for d in &info.disks {
        println!("  disk: path={} size={} block_size={} serial={:?}",
            d.path, d.size, d.block_size, d.serial);
    }

    // 2. FileMetadata
    let resp = pool.file_metadata(with_session(pb::FileMetadataRequest {
        path_components: vec!["testfile.bin".to_string()],
    }, &token)).await?;
    let meta = resp.into_inner();
    println!("METADATA: hash={} size={} superblocks={:?}",
        meta.stored_hash, meta.file_size, meta.superblock_ids);

    // 3. ReadFile (server-streaming)
    let mut stream = pool.read_file(with_session(pb::ReadFileRequest {
        path_components: vec!["testfile.bin".to_string()],
        offset: 0,
        length: 0,
    }, &token)).await?.into_inner();
    let mut total_bytes = 0u64;
    let mut chunks = 0u64;
    let mut final_status = None;
    while let Some(chunk) = stream.message().await? {
        total_bytes += chunk.data.len() as u64;
        chunks += 1;
        if chunk.r#final {
            final_status = Some(chunk);
        }
    }
    let fs = final_status.expect("no final chunk");
    println!("READ: chunks={} bytes={} hash_match={} unrecoverable={:?} aborted={}",
        chunks, total_bytes, fs.whole_file_hash_match, fs.unrecoverable_superblocks, fs.aborted_and_deleted);

    // 4. ReadFileStatus
    let resp = pool.read_file_status(with_session(pb::ReadFileStatusRequest {
        path_components: vec!["testfile.bin".to_string()],
    }, &token)).await?;
    let st = resp.into_inner();
    println!("STATUS: hash_match={} unrecoverable={:?} aborted={} size={}",
        st.whole_file_hash_match, st.unrecoverable_superblocks, st.aborted_and_deleted, st.file_size);

    // 5. Auth management + permission model checks (all as root).
    auth.create_user(with_session(pb::CreateUserRequest {
        username: "alice".to_string(),
        password: "hunter2".to_string(),
    }, &token)).await?;
    println!("AUTH: created user alice");

    // 5a. Setting a user's permissions to "*" stores the wildcard verbatim;
    // effective-permission lookups report it back as the bare "*".
    auth.set_user_permissions(with_session(pb::SetUserPermissionsRequest {
        username: "alice".to_string(),
        permissions: "*".to_string(),
    }, &token)).await?;
    let resp = auth.get_user_permissions(with_session(pb::GetUserPermissionsRequest {
        username: "alice".to_string(),
    }, &token)).await?;
    let effective = resp.into_inner().effective_permissions;
    assert_eq!(effective, "*", "wildcard must be stored and reported verbatim");
    println!("WILDCARD: alice '*' stored verbatim, effective perms report '*'");

    auth.create_group(with_session(pb::CreateGroupRequest {
        name: "readers".to_string(),
    }, &token)).await?;
    println!("AUTH: created group readers");

    auth.set_groups_for_user(with_session(pb::SetGroupsForUserRequest {
        username: "alice".to_string(),
        group_names: vec!["readers".to_string()],
    }, &token)).await?;
    println!("AUTH: alice in group readers");

    // Alice's own permissions: only ReadFile. The readers group adds Info, so
    // her effective set (computed at login) is the union of both.
    auth.set_user_permissions(with_session(pb::SetUserPermissionsRequest {
        username: "alice".to_string(),
        permissions: "PoolService/ReadFile".to_string(),
    }, &token)).await?;
    println!("AUTH: alice own perms = PoolService/ReadFile");

    auth.set_group_permissions(with_session(pb::SetGroupPermissionsRequest {
        name: "readers".to_string(),
        permissions: "PoolService/Info".to_string(),
    }, &token)).await?;
    println!("AUTH: readers group perms = PoolService/Info");

    let resp = auth.get_user_permissions(with_session(pb::GetUserPermissionsRequest {
        username: "alice".to_string(),
    }, &token)).await?;
    let effective = resp.into_inner().effective_permissions;
    println!("AUTH: alice effective perms = {}", effective);
    assert_eq!(effective, "PoolService/Info,PoolService/ReadFile", "union failed");

    // 5a. Enforcement check with a user who has no permissions at all.
    auth.create_user(with_session(pb::CreateUserRequest {
        username: "bob".to_string(),
        password: "bobpass".to_string(),
    }, &token)).await?;

    let bob_token = auth.authenticate(pb::AuthenticateRequest {
        username: "bob".to_string(),
        password: "bobpass".to_string(),
    }).await?.into_inner().token;

    // Bob has no permissions: Info must be denied.
    let err = pool.info(with_session(pb::InfoRequest {}, &bob_token)).await.unwrap_err();
    println!("ENFORCEMENT: bob Info -> code={:?} message={:?}", err.code(), err.message());
    assert_eq!(err.code(), tonic::Code::PermissionDenied, "expected permission_denied for bob");

    // Grant bob PoolService/Info. His EXISTING token must still be denied
    // (permissions are fixed at login time).
    auth.set_user_permissions(with_session(pb::SetUserPermissionsRequest {
        username: "bob".to_string(),
        permissions: "PoolService/Info".to_string(),
    }, &token)).await?;

    let err = pool.info(with_session(pb::InfoRequest {}, &bob_token)).await.unwrap_err();
    println!("ENFORCEMENT: bob (old token) Info -> code={:?} (still denied, expected)", err.code());
    assert_eq!(err.code(), tonic::Code::PermissionDenied, "old session must keep its login-time permissions");

    // A fresh login picks up the new grant.
    let bob_token2 = auth.authenticate(pb::AuthenticateRequest {
        username: "bob".to_string(),
        password: "bobpass".to_string(),
    }).await?.into_inner().token;
    pool.info(with_session(pb::InfoRequest {}, &bob_token2)).await?;
    println!("ENFORCEMENT: bob (new token) Info -> allowed");

    // 5b. Alice's fresh login must allow both her own and the group permission.
    let alice_token = auth.authenticate(pb::AuthenticateRequest {
        username: "alice".to_string(),
        password: "hunter2".to_string(),
    }).await?.into_inner().token;
    pool.info(with_session(pb::InfoRequest {}, &alice_token)).await?; // via group readers
    println!("ENFORCEMENT: alice Info -> allowed (group permission)");

    let resp = auth.get_groups_for_user(with_session(pb::GetGroupsForUserRequest {
        username: "alice".to_string(),
    }, &token)).await?;
    println!("AUTH: alice groups = {:?}", resp.into_inner().group_names);

    // 6a. ChangePassword is the GATED admin operation: it may target any user,
    // so root (holding "*") can change alice's password knowing her old one.
    auth.change_password(with_session(pb::ChangePasswordRequest {
        username: "alice".to_string(),
        old_password: "hunter2".to_string(),
        new_password: "newpass".to_string(),
    }, &token)).await?;
    println!("CHANGE_PASSWORD (root->alice): allowed via AuthService/ChangePassword grant");

    // 6b. ChangeOwnPassword is ungated but SELF-ONLY. Root must be denied when
    // it names a different user (username != session owner); the owner may
    // change their own password with no permission grant at all.
    let err = auth.change_own_password(with_session(pb::ChangeOwnPasswordRequest {
        username: "alice".to_string(),
        old_password: "hunter2".to_string(),
        new_password: "newpass".to_string(),
    }, &token)).await.unwrap_err();
    println!("CHANGE_OWN (root->alice): code={:?} message={:?}", err.code(), err.message());
    assert_eq!(err.code(), tonic::Code::PermissionDenied,
        "ChangeOwnPassword must be self-only; root naming alice is denied");

    // Alice changes her OWN password using her own session token — no grant needed.
    // (Her current password is "newpass", set by root in 6a.)
    auth.change_own_password(with_session(pb::ChangeOwnPasswordRequest {
        username: "alice".to_string(),
        old_password: "newpass".to_string(),
        new_password: "finalpass".to_string(),
    }, &alice_token)).await?;
    println!("CHANGE_OWN (alice->self): allowed, password updated");

    // The new password now works and the previous one no longer does.
    let ok = auth.authenticate(pb::AuthenticateRequest {
        username: "alice".to_string(),
        password: "finalpass".to_string(),
    }).await?.into_inner().token;
    assert!(!ok.is_empty(), "fresh login with new password must succeed");
    let bad = auth.authenticate(pb::AuthenticateRequest {
        username: "alice".to_string(),
        password: "newpass".to_string(),
    }).await.unwrap_err();
    assert_eq!(bad.code(), tonic::Code::PermissionDenied, "previous password must no longer authenticate");
    println!("CHANGE_OWN (verify): finalpass authenticates, previous 'newpass' rejected");

    // 7. SelectiveScrub -> must return "not implemented" (permission passes, impl pending).
    let err = pool.selective_scrub(with_session(pb::SelectiveScrubRequest {
        path_components: vec!["testfile.bin".to_string()],
    }, &token)).await.unwrap_err();
    println!("SELECTIVE_SCRUB: code={:?} message={:?}", err.code(), err.message());
    assert_eq!(err.code(), tonic::Code::Unimplemented, "expected unimplemented");

    // 8. Scrub
    pool.scrub(with_session(pb::ScrubRequest { dry_run: true }, &token)).await?;
    let scrub = loop {
        let status = pool.scrub_status(with_session(pb::ScrubStatusRequest {}, &token)).await?.into_inner();
        if !matches!(status.state(), pb::JobState::Running | pb::JobState::Cancelling) {
            break status;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    };
    assert_eq!(scrub.state(), pb::JobState::Completed, "scrub failed: {}", scrub.error);
    println!("SCRUB: repairable_files={} repairable_blocks={} damaged={:?} bytes_read={} elapsed={:.3}",
        scrub.repairable_or_repaired_files, scrub.repairable_or_repaired_blocks,
        scrub.damaged_files, scrub.raw_bytes_read, scrub.elapsed_seconds);

    // 9. Logout invalidates the session.
    auth.logout(with_session(pb::LogoutRequest { token: bob_token2.clone() }, &token)).await?;
    let err = pool.info(with_session(pb::InfoRequest {}, &bob_token2)).await.unwrap_err();
    println!("LOGOUT: bob (logged out) Info -> code={:?} message={:?}", err.code(), err.message());
    assert_eq!(err.code(), tonic::Code::Unauthenticated, "expected unauthenticated after logout");

    // 10. Atomic upload session protocol (all gated by the single
    // "PoolService/Upload" permission, which root's "*" grants).
    //
    // 10a. Upload a small nested structure over BeginUpload + ONE WriteUploadFile
    // call carrying both entries' data (bundled chunks). The daemon commits when
    // the stream ends with every entry complete; that result carries committed=true.
    // BeginUpload is client-streaming: header message (dst_root +
    // all_or_nothing) first, then the entry batches.
    let begin = pool.begin_upload(begin_upload_stream(
        vec!["up".to_string()],
        vec![
            pb::UploadEntry { path_components: vec!["a.txt".to_string()], file_size: 5 },
            pb::UploadEntry { path_components: vec!["sub".to_string(), "b.txt".to_string()], file_size: 3 },
        ],
        &token,
    )).await?.into_inner();
    assert!(!begin.committed, "non-empty upload must not commit at Begin");
    let session_id = begin.session_id;
    println!("UPLOAD: began session {} (logical_sb={})", &session_id[..8], begin.logical_superblock_size);

    // Write BOTH entries in ONE WriteUploadFile call (the new protocol: one
    // call per session; each message bundles ≤~1 MiB of chunks). The daemon
    // commits when the stream ends with every entry complete.
    let r = pool.write_upload_file(with_session_stream(
        bundle(&session_id, &[(0, b"hello"), (1, b"xyz")]),
        &token,
    )).await?.into_inner();
    println!("UPLOAD: session -> received={} complete={} committed={} files={} bytes={}",
        r.received_bytes, r.complete, r.committed, r.files_committed, r.stored_bytes);
    assert_eq!(r.received_bytes, 8, "8 bytes accepted across both entries");
    assert!(r.complete, "both entries must be complete");
    assert!(r.committed, "stream end with all entries complete must commit");
    assert_eq!(r.files_committed, 2, "two files committed");
    assert_eq!(r.stored_bytes, 8, "8 bytes stored");

    // Verify the committed structure is visible and reads back correctly.
    let resp = pool.list_directory(with_session(pb::ListDirectoryRequest {
        path_components: vec!["up".to_string()],
    }, &token)).await?.into_inner();
    let names = resp.entries.iter().map(|e| e.name.clone()).collect::<Vec<_>>();
    println!("UPLOAD: list up/ -> {}", names.join(","));
    assert!(names.contains(&"a.txt".to_string()), "a.txt must be visible after commit");
    assert!(names.contains(&"sub".to_string()), "sub dir must be visible after commit");

    let resp = pool.list_directory(with_session(pb::ListDirectoryRequest {
        path_components: vec!["up".to_string(), "sub".to_string()],
    }, &token)).await?.into_inner();
    let names = resp.entries.iter().map(|e| e.name.clone()).collect::<Vec<_>>();
    println!("UPLOAD: list up/sub -> {}", names.join(","));
    assert!(names.contains(&"b.txt".to_string()), "b.txt must be visible after commit");

    // Read back a.txt and verify content + hash.
    let mut stream = pool.read_file(with_session(pb::ReadFileRequest {
        path_components: vec!["up".to_string(), "a.txt".to_string()],
        offset: 0,
        length: 0,
    }, &token)).await?.into_inner();
    let mut data = Vec::new();
    let mut final_status = None;
    while let Some(chunk) = stream.message().await? {
        if chunk.r#final {
            final_status = Some(chunk);
        } else {
            data.extend_from_slice(&chunk.data);
        }
    }
    assert_eq!(data, b"hello".to_vec(), "a.txt content must round-trip");
    assert!(final_status.unwrap().whole_file_hash_match, "a.txt hash must match");
    println!("UPLOAD: read back up/a.txt = {:?} (hash match)", data);

    // 10b. Conflict: a second BeginUpload on an overlapping path must fail with
    // ALREADY_EXISTS while the first session's reservation is still held.
    let err = pool.begin_upload(begin_upload_stream(
        vec!["up".to_string()],
        vec![pb::UploadEntry { path_components: vec!["a.txt".to_string()], file_size: 1 }],
        &token,
    )).await.unwrap_err();
    println!("UPLOAD: conflict on up/a.txt -> code={:?} message={:?}", err.code(), err.message());
    assert_eq!(err.code(), tonic::Code::AlreadyExists, "overlapping path must be rejected");

    // 10c. Abort releases the reservation: after aborting a fresh session, a
    // second BeginUpload on the same path succeeds.
    let begin = pool.begin_upload(begin_upload_stream(
        vec!["up2".to_string()],
        vec![pb::UploadEntry { path_components: vec!["c.txt".to_string()], file_size: 4 }],
        &token,
    )).await?.into_inner();
    let sid2 = begin.session_id;
    pool.abort_upload(with_session(pb::AbortUploadRequest { session_id: sid2.clone() }, &token)).await?;
    println!("UPLOAD: aborted session {}", &sid2[..8]);
    let begin = pool.begin_upload(begin_upload_stream(
        vec!["up2".to_string()],
        vec![pb::UploadEntry { path_components: vec!["c.txt".to_string()], file_size: 4 }],
        &token,
    )).await?.into_inner();
    assert!(!begin.committed, "non-empty upload must not commit at Begin");
    let sid3 = begin.session_id;
    // Complete it so the pool is left consistent.
    let r = pool.write_upload_file(with_session_stream(
        bundle(&sid3, &[(0, b"data")]),
        &token,
    )).await?.into_inner();
    assert!(r.committed, "single-entry upload must commit on completion");
    println!("UPLOAD: up2/c.txt committed after abort+retry");

    // 10d. Zero-byte entry: an upload whose only entry is empty commits at
    // Begin time (committed=true, nothing to write).
    let begin = pool.begin_upload(begin_upload_stream(
        vec!["up3".to_string()],
        vec![pb::UploadEntry { path_components: vec!["empty.txt".to_string()], file_size: 0 }],
        &token,
    )).await?.into_inner();
    println!("UPLOAD: zero-byte upload committed={} files={}", begin.committed, begin.files_committed);
    assert!(begin.committed, "zero-byte upload must commit at Begin");
    assert_eq!(begin.files_committed, 1, "one zero-byte file committed");

    // 10e. Early clean end: a stream that ends before the declared size must
    // fail and release the reservation (a subsequent BeginUpload on the same
    // path succeeds).
    let begin = pool.begin_upload(begin_upload_stream(
        vec!["up4".to_string()],
        vec![pb::UploadEntry { path_components: vec!["d.txt".to_string()], file_size: 10 }],
        &token,
    )).await?.into_inner();
    let sid4 = begin.session_id;
    let err = pool.write_upload_file(with_session_stream(
        bundle(&sid4, &[(0, b"short")]), // only 5 of the declared 10 bytes
        &token,
    )).await.unwrap_err();
    println!("UPLOAD: early end -> code={:?} message={:?}", err.code(), err.message());
    assert_eq!(err.code(), tonic::Code::FailedPrecondition, "early end must fail");
    // Reservation released: retry succeeds.
    let begin = pool.begin_upload(begin_upload_stream(
        vec!["up4".to_string()],
        vec![pb::UploadEntry { path_components: vec!["d.txt".to_string()], file_size: 10 }],
        &token,
    )).await?.into_inner();
    let sid5 = begin.session_id;
    let r = pool.write_upload_file(with_session_stream(
        bundle(&sid5, &[(0, b"0123456789")]),
        &token,
    )).await?.into_inner();
    assert!(r.committed, "retry must commit");
    println!("UPLOAD: up4/d.txt committed after early-end retry");

    // 11. CreateDirectory (gated by PoolService/CreateDirectory).
    // Idempotent assertions so the smoke test also passes against a pool that
    // already carries these paths from an earlier run.
    let resp = pool.create_directory(with_session(pb::CreateDirectoryRequest {
        path_components: vec!["cdtest".to_string(), "nested".to_string()],
    }, &token)).await?.into_inner();
    println!("CREATEDIR: cdtest/nested -> created={}", resp.created);

    // A second call on the same (now existing) directory must succeed and
    // report created=false.
    let resp = pool.create_directory(with_session(pb::CreateDirectoryRequest {
        path_components: vec!["cdtest".to_string(), "nested".to_string()],
    }, &token)).await?.into_inner();
    assert!(!resp.created, "existing directory must report created=false");
    println!("CREATEDIR: cdtest/nested (repeat) -> created={} (idempotent)", resp.created);

    // The new directory must be visible in the pool filesystem.
    let resp = pool.list_directory(with_session(pb::ListDirectoryRequest {
        path_components: vec!["cdtest".to_string()],
    }, &token)).await?.into_inner();
    assert!(resp.entries.iter().any(|e| e.name == "nested" && e.is_dir),
        "cdtest/nested must be listed as a directory");
    println!("CREATEDIR: cdtest/ lists nested dir");

    // Conflict: creating a directory where a file already exists (up/a.txt)
    // must fail with ALREADY_EXISTS.
    let err = pool.create_directory(with_session(pb::CreateDirectoryRequest {
        path_components: vec!["up".to_string(), "a.txt".to_string()],
    }, &token)).await.unwrap_err();
    println!("CREATEDIR: conflict on up/a.txt -> code={:?} message={:?}", err.code(), err.message());
    assert_eq!(err.code(), tonic::Code::AlreadyExists, "file-name conflict must be AlreadyExists");

    // Empty path_components is a client error.
    let err = pool.create_directory(with_session(pb::CreateDirectoryRequest {
        path_components: Vec::<String>::new(),
    }, &token)).await.unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument, "empty path must be invalid_argument");
    println!("CREATEDIR: empty path -> code={:?}", err.code());

    // Enforcement: a user without the PoolService/CreateDirectory grant is
    // denied (bob's effective set is only PoolService/Info at this point).
    let bob_token3 = auth.authenticate(pb::AuthenticateRequest {
        username: "bob".to_string(),
        password: "bobpass".to_string(),
    }).await?.into_inner().token;
    let err = pool.create_directory(with_session(pb::CreateDirectoryRequest {
        path_components: vec!["cdtest".to_string(), "denied".to_string()],
    }, &bob_token3)).await.unwrap_err();
    assert_eq!(err.code(), tonic::Code::PermissionDenied, "ungranted CreateDirectory must be denied");
    println!("CREATEDIR: bob (no grant) -> code={:?} (permission_denied)", err.code());

    println!("ALL CHECKS PASSED");
    Ok(())
}