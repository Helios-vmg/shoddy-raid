//! A small gRPC client used to smoke-test the daemon.
//! Connects to the daemon endpoint and exercises the RPCs.

use anyhow::Result;
use daemon::pb;
use daemon::pb::pool_service_client::PoolServiceClient;
use daemon::pb::auth_service_client::AuthServiceClient;
use tonic::transport::{Channel, ClientTlsConfig, Endpoint};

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

    // 1. Info
    let resp = pool.info(pb::InfoRequest {}).await?;
    let info = resp.into_inner();
    println!("INFO: total_disks={} usable={} superblocks={}",
        info.total_disks, info.usable_pool_bytes, info.total_superblocks);
    for d in &info.disks {
        println!("  disk: path={} size={} block_size={} serial={:?}",
            d.path, d.size, d.block_size, d.serial);
    }

    // 2. FileMetadata
    let resp = pool.file_metadata(pb::FileMetadataRequest {
        path_components: vec!["testfile.bin".to_string()],
    }).await?;
    let meta = resp.into_inner();
    println!("METADATA: hash={} size={} superblocks={:?}",
        meta.stored_hash, meta.file_size, meta.superblock_ids);

    // 3. ReadFile (server-streaming)
    let mut stream = pool.read_file(pb::ReadFileRequest {
        path_components: vec!["testfile.bin".to_string()],
    }).await?.into_inner();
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
    let resp = pool.read_file_status(pb::ReadFileStatusRequest {
        path_components: vec!["testfile.bin".to_string()],
    }).await?;
    let st = resp.into_inner();
    println!("STATUS: hash_match={} unrecoverable={:?} aborted={} size={}",
        st.whole_file_hash_match, st.unrecoverable_superblocks, st.aborted_and_deleted, st.file_size);

    // 5. Auth: CreateUser, CreateGroup, SetGroupsForUser, SetUserPermissions, GetUserPermissions
    auth.create_user(pb::CreateUserRequest {
        username: "alice".to_string(),
        password: "hunter2".to_string(),
    }).await?;
    println!("AUTH: created user alice");

    auth.create_group(pb::CreateGroupRequest {
        name: "readers".to_string(),
    }).await?;
    println!("AUTH: created group readers");

    auth.set_groups_for_user(pb::SetGroupsForUserRequest {
        username: "alice".to_string(),
        group_names: vec!["readers".to_string()],
    }).await?;
    println!("AUTH: alice in group readers");

    auth.set_user_permissions(pb::SetUserPermissionsRequest {
        username: "alice".to_string(),
        permissions_bitmask: 0b0001,
    }).await?;
    println!("AUTH: alice own perms = 0b0001");

    auth.set_group_permissions(pb::SetGroupPermissionsRequest {
        name: "readers".to_string(),
        permissions_bitmask: 0b0010,
    }).await?;
    println!("AUTH: readers group perms = 0b0010");

    let resp = auth.get_user_permissions(pb::GetUserPermissionsRequest {
        username: "alice".to_string(),
    }).await?;
    let perms = resp.into_inner();
    println!("AUTH: alice effective perms = {:#b} (expect 0b0011 = own|group)",
        perms.effective_permissions_bitmask);
    assert_eq!(perms.effective_permissions_bitmask, 0b0011, "OR-mask failed");

    let resp = auth.get_groups_for_user(pb::GetGroupsForUserRequest {
        username: "alice".to_string(),
    }).await?;
    println!("AUTH: alice groups = {:?}", resp.into_inner().group_names);

    // 6. ChangePassword
    auth.change_password(pb::ChangePasswordRequest {
        username: "alice".to_string(),
        old_password: "hunter2".to_string(),
        new_password: "newpass".to_string(),
    }).await?;
    println!("AUTH: changed alice password");

    // 7. SelectiveScrub -> must return "not implemented"
    let err = pool.selective_scrub(pb::SelectiveScrubRequest {
        path_components: vec!["testfile.bin".to_string()],
    }).await.unwrap_err();
    println!("SELECTIVE_SCRUB: code={:?} message={:?}", err.code(), err.message());
    assert_eq!(err.code(), tonic::Code::Unimplemented, "expected unimplemented");

    // 8. Scrub
    let resp = pool.scrub(pb::ScrubRequest { dry_run: true }).await?;
    let scrub = resp.into_inner();
    println!("SCRUB: repairable_files={} repairable_blocks={} damaged={:?} bytes_read={} elapsed={:.3}",
        scrub.repairable_or_repaired_files, scrub.repairable_or_repaired_blocks,
        scrub.damaged_files, scrub.raw_bytes_read, scrub.elapsed_seconds);

    println!("ALL CHECKS PASSED");
    Ok(())
}