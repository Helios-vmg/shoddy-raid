mod auth;
pub mod config;

use anyhow::{Context, Result};
use libsraid::LibSRaid;
use std::sync::Arc;
use tonic::{Request, Response, Status, transport::Server};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;

pub mod pb {
    tonic::include_proto!("shoddyraid");
}

use pb::pool_service_server::{PoolService, PoolServiceServer};
use pb::auth_service_server::{AuthService, AuthServiceServer};

/// The daemon holds an existing pool handle and an auth DB connection.
/// It works on an *existing* pool only (open, not create).
///
/// `LibSRaid` methods that mutate the pool (add_file, read_file, scrub, etc.)
/// take `&mut self`, but the tonic generated service trait methods are `&self`.
/// So `LibSRaid` is wrapped in a `tokio::sync::Mutex` to provide interior
/// mutability across async handler calls.
///
/// `rusqlite::Connection` is not `Sync`, so the auth DB connection is also
/// wrapped in a `tokio::sync::Mutex` to satisfy the `Send + Sync + 'static`
/// bound required by the tonic generated service traits.
///
/// The inner Mutexes are wrapped in `Arc` so that `DaemonState` itself is
/// `Clone` (each clone shares the same underlying pool and auth DB), which is
/// required because the tonic generated `*ServiceServer::new` takes ownership
/// of a service instance and both services must share the same state.
#[derive(Clone)]
pub struct DaemonState {
    raid: Arc<tokio::sync::Mutex<LibSRaid>>,
    auth_conn: Arc<tokio::sync::Mutex<rusqlite::Connection>>,
}

impl DaemonState {
    /// Opens the existing pool and the auth DB, initializes auth schema.
    pub fn new(pool_db_path: &std::path::Path, auth_db_path: &std::path::Path) -> Result<Self> {
        let raid = LibSRaid::open(pool_db_path)
            .with_context(|| format!("Failed to open pool at {:?}", pool_db_path))?;

        let auth_conn = rusqlite::Connection::open(auth_db_path)
            .with_context(|| format!("Failed to open auth DB at {:?}", auth_db_path))?;

        // Initialize auth schema
        let schema = include_str!("../doc/auth_schema.txt");
        auth_conn.execute_batch(schema)
            .context("Failed to initialize auth DB schema")?;

        Ok(Self {
            raid: Arc::new(tokio::sync::Mutex::new(raid)),
            auth_conn: Arc::new(tokio::sync::Mutex::new(auth_conn)),
        })
    }
}

/// Joins path components into a single PathBuf (e.g. ["a", "b", "c"] -> "a/b/c").
fn path_from_components(components: &[&str]) -> std::path::PathBuf {
    components.join("/").into()
}

/// Implements the PoolService gRPC trait.
/// Each RPC handler calls the corresponding LibSRaid method.
/// SelectiveScrub returns "not implemented" error.
#[tonic::async_trait]
impl PoolService for DaemonState {
    async fn info(
        &self,
        _request: Request<pb::InfoRequest>,
    ) -> Result<Response<pb::InfoResult>, Status> {
        let mut raid = self.raid.lock().await;
        let info = raid
            .info()
            .map_err(|e| Status::internal(format!("Failed to retrieve pool info: {}", e)))?;

        let disks_info: Vec<pb::DiskInfo> = info
            .disks
            .iter()
            .map(|d| pb::DiskInfo {
                path: d.path.to_string_lossy().to_string(),
                size: d.size,
                block_size: d.block_size,
                serial: d.serial.clone(),
            })
            .collect();

        Ok(Response::new(pb::InfoResult {
            total_disks: info.total_disks,
            smallest_disk_raw_bytes: info.smallest_disk_raw_bytes,
            raw_pool_bytes: info.raw_pool_bytes,
            usable_pool_bytes: info.usable_pool_bytes,
            efficiency: info.efficiency,
            total_superblocks: info.total_superblocks,
            raw_block_size: info.raw_block_size,
            raw_superblock_size: info.raw_superblock_size,
            logical_superblock_size: info.logical_superblock_size,
            disks: disks_info,
        }))
    }

    type ReadFileStream = ReceiverStream<Result<pb::ReadFileChunk, Status>>;

    async fn read_file(
        &self,
        request: Request<pb::ReadFileRequest>,
    ) -> Result<Response<Self::ReadFileStream>, Status> {
        let req = request.into_inner();
        let path_components: Vec<&str> = req.path_components.iter().map(|s| s.as_str()).collect();
        let dst_path = path_from_components(&path_components);

        let mut raid = self.raid.lock().await;
        let result = raid
            .read_file(&dst_path)
            .map_err(|e| Status::internal(format!("Failed to read file from pool: {}", e)))?;

        // Stream 1 MiB max contiguous data chunks, then final status message.
        let (tx, rx) = mpsc::channel(32);
        tokio::spawn(async move {
            const CHUNK_SIZE: usize = 1024 * 1024; // 1 MiB
            let data = &result.data;
            let mut offset = 0usize;
            while offset < data.len() {
                let end = std::cmp::min(offset + CHUNK_SIZE, data.len());
                let chunk = data[offset..end].to_vec();
                let msg = pb::ReadFileChunk {
                    data: chunk,
                    r#final: false,
                    unrecoverable_superblocks: vec![],
                    whole_file_hash_match: false,
                    aborted_and_deleted: false,
                };
                if tx.send(Ok(msg)).await.is_err() {
                    break;
                }
                offset = end;
            }
            // Final chunk carries the status fields.
            let final_msg = pb::ReadFileChunk {
                data: vec![],
                r#final: true,
                unrecoverable_superblocks: result.unrecoverable_superblocks,
                whole_file_hash_match: result.whole_file_hash_match,
                aborted_and_deleted: result.aborted_and_deleted,
            };
            let _ = tx.send(Ok(final_msg)).await;
        });

        Ok(Response::new(ReceiverStream::new(rx)))
    }

    async fn add_file(
        &self,
        request: Request<pb::AddFileRequest>,
    ) -> Result<Response<pb::AddFileResponse>, Status> {
        let req = request.into_inner();
        let source_path = std::path::PathBuf::from(&req.source_path);
        let path_components: Vec<&str> = req.path_components.iter().map(|s| s.as_str()).collect();
        let dst_path = path_from_components(&path_components);

        let mut raid = self.raid.lock().await;
        let replaced = raid
            .add_file(&source_path, &dst_path, req.force, req.all_or_nothing)
            .map_err(|e| Status::internal(format!("Failed to add file to pool: {}", e)))?;

        Ok(Response::new(pb::AddFileResponse { replaced }))
    }

    async fn add_directory(
        &self,
        request: Request<pb::AddDirectoryRequest>,
    ) -> Result<Response<pb::AddDirectoryResponse>, Status> {
        let req = request.into_inner();
        let source_path = std::path::PathBuf::from(&req.source_path);
        let path_components: Vec<&str> = req.path_components.iter().map(|s| s.as_str()).collect();
        let dst_path = path_from_components(&path_components);

        let mut raid = self.raid.lock().await;
        raid
            .add_directory(&source_path, &dst_path, req.force, req.all_or_nothing)
            .map_err(|e| Status::internal(format!("Failed to add directory to pool: {}", e)))?;

        Ok(Response::new(pb::AddDirectoryResponse {}))
    }

    async fn delete_file(
        &self,
        request: Request<pb::DeleteFileRequest>,
    ) -> Result<Response<pb::DeleteFileResponse>, Status> {
        let req = request.into_inner();
        let path_components: Vec<&str> = req.path_components.iter().map(|s| s.as_str()).collect();

        // Look up the file ID in the DB, then delete it.
        let mut raid = self.raid.lock().await;
        let tx = raid
            .conn()
            .transaction()
            .map_err(|e| Status::internal(format!("Failed to start DB transaction: {}", e)))?;

        let file_id = libsraid::db::get_file_id_with_tx(&tx, &path_components)
            .map_err(|e| Status::internal(format!("Failed to find file at path: {}", e)))?;

        match file_id {
            Some(id) => {
                libsraid::db::delete_file_with_tx(&tx, id)
                    .map_err(|e| Status::internal(format!("Failed to delete file: {}", e)))?;
                tx.commit()
                    .map_err(|e| Status::internal(format!("Failed to commit DB transaction: {}", e)))?;
            }
            None => {
                // File doesn't exist, nothing to delete.
                drop(tx);
            }
        }

        Ok(Response::new(pb::DeleteFileResponse {}))
    }

    async fn scrub(
        &self,
        request: Request<pb::ScrubRequest>,
    ) -> Result<Response<pb::ScrubResult>, Status> {
        let req = request.into_inner();
        let mut raid = self.raid.lock().await;
        let result = raid
            .scrub(req.dry_run)
            .map_err(|e| Status::internal(format!("Failed to scrub pool: {}", e)))?;

        let damaged_files: Vec<String> = result
            .damaged_files
            .iter()
            .map(|p| p.to_string_lossy().to_string())
            .collect();

        Ok(Response::new(pb::ScrubResult {
            repairable_or_repaired_files: result.repairable_or_repaired_files,
            repairable_or_repaired_blocks: result.repairable_or_repaired_blocks,
            damaged_files,
            raw_bytes_read: result.raw_bytes_read,
            elapsed_seconds: result.elapsed_seconds,
        }))
    }

    async fn selective_scrub(
        &self,
        _request: Request<pb::SelectiveScrubRequest>,
    ) -> Result<Response<pb::ScrubResult>, Status> {
        Err(Status::unimplemented("not implemented"))
    }

    async fn file_metadata(
        &self,
        request: Request<pb::FileMetadataRequest>,
    ) -> Result<Response<pb::FileMetadataResponse>, Status> {
        let req = request.into_inner();
        let path_components: Vec<&str> = req.path_components.iter().map(|s| s.as_str()).collect();
        let dst_path = path_from_components(&path_components);

        let mut raid = self.raid.lock().await;
        let stored_hash = raid
            .stored_file_hash(&dst_path)
            .map_err(|e| Status::internal(format!("Failed to look up stored hash: {}", e)))?;

        let superblock_ids = raid
            .file_superblocks(&dst_path)
            .map_err(|e| Status::internal(format!("Failed to look up superblock IDs: {}", e)))?;

        // File size from DB record.
        let file_size = {
            let tx = raid
                .conn()
                .transaction()
                .map_err(|e| Status::internal(format!("Failed to start DB transaction: {}", e)))?;
            let fs_id = libsraid::db::get_file_id_with_tx(&tx, &path_components)
                .map_err(|e| Status::internal(format!("Failed to find file: {}", e)))?
                .ok_or_else(|| Status::not_found("File not found in pool"))?;
            let size: i64 = tx.query_row(
                "SELECT pf.size FROM fs f JOIN physical_files pf ON pf.id = f.file_id WHERE f.id = ?1",
                (fs_id,),
                |row| row.get(0),
            )
            .map_err(|e| Status::internal(format!("Failed to query file size: {}", e)))?;
            drop(tx);
            size as u64
        };

        Ok(Response::new(pb::FileMetadataResponse {
            stored_hash,
            superblock_ids,
            file_size,
        }))
    }

    async fn read_file_status(
        &self,
        request: Request<pb::ReadFileStatusRequest>,
    ) -> Result<Response<pb::ReadFileStatusResponse>, Status> {
        let req = request.into_inner();
        let path_components: Vec<&str> = req.path_components.iter().map(|s| s.as_str()).collect();
        let dst_path = path_from_components(&path_components);

        // Lightweight metadata-only read query: status fields, no data delivery.
        let mut raid = self.raid.lock().await;
        let file_size: u64 = {
            let tx = raid
                .conn()
                .transaction()
                .map_err(|e| Status::internal(format!("Failed to start DB transaction: {}", e)))?;
            let fs_id = libsraid::db::get_file_id_with_tx(&tx, &path_components)
                .map_err(|e| Status::internal(format!("Failed to find file: {}", e)))?
                .ok_or_else(|| Status::not_found("File not found in pool"))?;
            let size: i64 = tx.query_row(
                "SELECT pf.size FROM fs f JOIN physical_files pf ON pf.id = f.file_id WHERE f.id = ?1",
                (fs_id,),
                |row| row.get(0),
            )
            .map_err(|e| Status::internal(format!("Failed to query file size: {}", e)))?;
            drop(tx);
            size as u64
        };

        // Perform the read to get status fields (whole_file_hash_match,
        // unrecoverable_superblocks, aborted_and_deleted). The data is NOT
        // delivered — this is a metadata-only query.
        let result = raid
            .read_file(&dst_path)
            .map_err(|e| Status::internal(format!("Failed to read file for status: {}", e)))?;

        Ok(Response::new(pb::ReadFileStatusResponse {
            whole_file_hash_match: result.whole_file_hash_match,
            unrecoverable_superblocks: result.unrecoverable_superblocks,
            aborted_and_deleted: result.aborted_and_deleted,
            file_size,
        }))
    }
}

/// Implements the AuthService gRPC trait.
/// Each RPC handler calls the corresponding auth function from auth.rs.
#[tonic::async_trait]
impl AuthService for DaemonState {
    async fn create_user(
        &self,
        request: Request<pb::CreateUserRequest>,
    ) -> Result<Response<pb::CreateUserResponse>, Status> {
        let req = request.into_inner();
        let conn = self.auth_conn.lock().await;
        auth::create_user(&conn, &req.username, &req.password)
            .map_err(|e| Status::internal(format!("Failed to create user: {}", e)))?;
        Ok(Response::new(pb::CreateUserResponse {}))
    }

    async fn change_password(
        &self,
        request: Request<pb::ChangePasswordRequest>,
    ) -> Result<Response<pb::ChangePasswordResponse>, Status> {
        let req = request.into_inner();
        let conn = self.auth_conn.lock().await;
        auth::change_password(&conn, &req.username, &req.old_password, &req.new_password)
            .map_err(|e| Status::internal(format!("Failed to change password: {}", e)))?;
        Ok(Response::new(pb::ChangePasswordResponse {}))
    }

    async fn create_group(
        &self,
        request: Request<pb::CreateGroupRequest>,
    ) -> Result<Response<pb::CreateGroupResponse>, Status> {
        let req = request.into_inner();
        let conn = self.auth_conn.lock().await;
        auth::create_group(&conn, &req.name)
            .map_err(|e| Status::internal(format!("Failed to create group: {}", e)))?;
        Ok(Response::new(pb::CreateGroupResponse {}))
    }

    async fn set_groups_for_user(
        &self,
        request: Request<pb::SetGroupsForUserRequest>,
    ) -> Result<Response<pb::SetGroupsForUserResponse>, Status> {
        let req = request.into_inner();
        let conn = self.auth_conn.lock().await;
        auth::set_groups_for_user(&conn, &req.username, &req.group_names)
            .map_err(|e| Status::internal(format!("Failed to set groups for user: {}", e)))?;
        Ok(Response::new(pb::SetGroupsForUserResponse {}))
    }

    async fn get_groups_for_user(
        &self,
        request: Request<pb::GetGroupsForUserRequest>,
    ) -> Result<Response<pb::GetGroupsForUserResponse>, Status> {
        let req = request.into_inner();
        let conn = self.auth_conn.lock().await;
        let group_names = auth::get_groups_for_user(&conn, &req.username)
            .map_err(|e| Status::internal(format!("Failed to get groups for user: {}", e)))?;
        Ok(Response::new(pb::GetGroupsForUserResponse { group_names }))
    }

    async fn set_user_permissions(
        &self,
        request: Request<pb::SetUserPermissionsRequest>,
    ) -> Result<Response<pb::SetUserPermissionsResponse>, Status> {
        let req = request.into_inner();
        let conn = self.auth_conn.lock().await;
        auth::set_user_permissions(&conn, &req.username, req.permissions_bitmask)
            .map_err(|e| Status::internal(format!("Failed to set user permissions: {}", e)))?;
        Ok(Response::new(pb::SetUserPermissionsResponse {}))
    }

    async fn get_user_permissions(
        &self,
        request: Request<pb::GetUserPermissionsRequest>,
    ) -> Result<Response<pb::GetUserPermissionsResponse>, Status> {
        let req = request.into_inner();
        let conn = self.auth_conn.lock().await;
        let effective_permissions = auth::get_user_permissions(&conn, &req.username)
            .map_err(|e| Status::internal(format!("Failed to get user permissions: {}", e)))?;
        Ok(Response::new(pb::GetUserPermissionsResponse {
            effective_permissions_bitmask: effective_permissions,
        }))
    }

    async fn set_group_permissions(
        &self,
        request: Request<pb::SetGroupPermissionsRequest>,
    ) -> Result<Response<pb::SetGroupPermissionsResponse>, Status> {
        let req = request.into_inner();
        let conn = self.auth_conn.lock().await;
        auth::set_group_permissions(&conn, &req.name, req.permissions_bitmask)
            .map_err(|e| Status::internal(format!("Failed to set group permissions: {}", e)))?;
        Ok(Response::new(pb::SetGroupPermissionsResponse {}))
    }

    async fn get_group_permissions(
        &self,
        request: Request<pb::GetGroupPermissionsRequest>,
    ) -> Result<Response<pb::GetGroupPermissionsResponse>, Status> {
        let req = request.into_inner();
        let conn = self.auth_conn.lock().await;
        let permissions_bitmask = auth::get_group_permissions(&conn, &req.name)
            .map_err(|e| Status::internal(format!("Failed to get group permissions: {}", e)))?;
        Ok(Response::new(pb::GetGroupPermissionsResponse { permissions_bitmask }))
    }
}

/// Runs the daemon: starts a tonic gRPC server on a configurable TCP endpoint
/// with TLS, exposing PoolService and AuthService.
pub async fn run(config: config::DaemonConfig) -> Result<()> {
    let state = DaemonState::new(
        &config.pool_db_path,
        &config.auth_db_path,
    )
    .context("Failed to initialize daemon state")?;

    let addr: std::net::SocketAddr = config.endpoint.parse()
        .with_context(|| format!("Failed to parse endpoint address {:?}", config.endpoint))?;

    println!("Daemon listening on {}", addr);

    // Set max decoding message size to accommodate 1 MiB streaming chunks.
    let pool_svc = PoolServiceServer::new(state.clone())
        .max_decoding_message_size(1024 * 1024);
    let auth_svc = AuthServiceServer::new(state.clone());

    // Build the tonic TLS config from the daemon config's TLS settings.
    let tls_config = config.build_tls_config()
        .with_context(|| "Failed to build TLS config")?;

    // TLS transport if certs are configured.
    if let Some(tls_config) = tls_config {
        Server::builder()
            .tls_config(tls_config)?
            .add_service(pool_svc)
            .add_service(auth_svc)
            .serve(addr)
            .await
            .context("Failed to serve daemon")?;
    } else {
        Server::builder()
            .add_service(pool_svc)
            .add_service(auth_svc)
            .serve(addr)
            .await
            .context("Failed to serve daemon")?;
    }

    Ok(())
}