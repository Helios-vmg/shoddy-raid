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
    assert_eq!(perms.len(), 25, "expected wildcard + 24 grantable RPC names");
    assert!(!perms.iter().any(|p| p == "AuthService/ChangeOwnPassword"),
        "ungated ChangeOwnPassword must not be a grantable permission");
    assert!(perms.iter().any(|p| p == "AuthService/ChangePassword"),
        "gated admin ChangePassword must be a grantable permission");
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
    let resp = pool.scrub(with_session(pb::ScrubRequest { dry_run: true }, &token)).await?;
    let scrub = resp.into_inner();
    println!("SCRUB: repairable_files={} repairable_blocks={} damaged={:?} bytes_read={} elapsed={:.3}",
        scrub.repairable_or_repaired_files, scrub.repairable_or_repaired_blocks,
        scrub.damaged_files, scrub.raw_bytes_read, scrub.elapsed_seconds);

    // 9. Logout invalidates the session.
    auth.logout(with_session(pb::LogoutRequest { token: bob_token2.clone() }, &token)).await?;
    let err = pool.info(with_session(pb::InfoRequest {}, &bob_token2)).await.unwrap_err();
    println!("LOGOUT: bob (logged out) Info -> code={:?} message={:?}", err.code(), err.message());
    assert_eq!(err.code(), tonic::Code::Unauthenticated, "expected unauthenticated after logout");

    println!("ALL CHECKS PASSED");
    Ok(())
}