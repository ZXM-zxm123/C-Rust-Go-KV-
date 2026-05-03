use aes_gcm::{aead::NewAead, Aes256Gcm, Key};
use chrono::Utc;
use clap::{Parser, Subcommand};
use grpcio::{ChannelBuilder, Environment, ServerBuilder};
use log::{error, info, warn};
use protobuf::Message;
use rocksdb::{DB, IteratorMode, Options, WriteBatch, WriteOptions};
use sha2::{Sha256, Digest};
use std::collections::{HashMap, HashSet};
use std::env;
use std::sync::{Arc, RwLock};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

mod backup;

include!(concat!(env!("OUT_DIR"), "/kv.rs"));

const DEFAULT_REPLICATION_FACTOR: i32 = 3;
const MAX_SYNC_BATCH_SIZE: usize = 1000;

type StorageHashMap = Arc<RwLock<HashMap<String, (Vec<u8>, Option<u64>)>>>;
type RocksDBInstance = Arc<DB>;
type LogEntry = (String, Vec<u8>, Option<u64>, i64, bool);

struct StorageServiceImpl {
    memory: StorageHashMap,
    db: RocksDBInstance,
    log: Arc<RwLock<Vec<LogEntry>>>,
    control_address: String,
    node_id: String,
}

fn create_rocksdb_with_persistence(path: &str) -> Result<DB, String> {
    let mut opts = Options::default();
    
    opts.create_if_missing(true);
    opts.create_missing_column_families(true);
    
    opts.set_compression_type(rocksdb::CompressionType::Lz4);
    
    opts.set_use_fsync(true);
    opts.set_sync(true);
    
    opts.set_write_buffer_size(64 * 1024 * 1024);
    opts.set_max_write_buffer_number(3);
    opts.set_min_write_buffer_number_to_merge(2);
    
    opts.set_keep_log_file_num(10);
    opts.set_max_log_file_size(10 * 1024 * 1024);
    
    opts.set_disable_auto_compactions(false);
    
    DB::open(&opts, path).map_err(|e| format!("Failed to open RocksDB: {}", e))
}

impl StorageService for StorageServiceImpl {
    fn get(&self, ctx: ::grpcio::RpcContext, req: GetRequest, sink: ::grpcio::UnarySink<GetResponse>) {
        let key = req.get_key();
        
        let memory = self.memory.read().unwrap();
        if let Some((value, ttl)) = memory.get(key) {
            if let Some(expire) = ttl {
                let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs();
                if *expire <= now {
                    let mut response = GetResponse::new();
                    response.set_found(false);
                    let _ = sink.success(response);
                    return;
                }
            }
            let mut response = GetResponse::new();
            response.set_found(true);
            response.set_value(value.clone());
            let _ = sink.success(response);
            return;
        }
        
        if let Ok(value) = self.db.get(key.as_bytes()) {
            if let Some(v) = value {
                let mut response = GetResponse::new();
                response.set_found(true);
                response.set_value(v);
                let _ = sink.success(response);
                return;
            }
        }
        
        let mut response = GetResponse::new();
        response.set_found(false);
        let _ = sink.success(response);
    }

    fn set(&self, ctx: ::grpcio::RpcContext, req: SetRequest, sink: ::grpcio::UnarySink<SetResponse>) {
        let key = req.get_key().to_string();
        let value = req.get_value().to_vec();
        let ttl = req.get_ttl();
        let required_replicas = if req.get_required_replicas() > 0 {
            req.get_required_replicas()
        } else {
            DEFAULT_REPLICATION_FACTOR
        };
        
        let ttl_expire = if ttl > 0 {
            Some(SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs() + ttl as u64)
        } else {
            None
        };
        
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs() as i64;
        
        let mut memory = self.memory.write().unwrap();
        memory.insert(key.clone(), (value.clone(), ttl_expire));
        
        let mut write_opts = WriteOptions::default();
        write_opts.set_sync(true);
        
        if let Err(e) = self.db.put_opt(key.as_bytes(), &value, &write_opts) {
            error!("Failed to write to RocksDB: {}", e);
            let mut response = SetResponse::new();
            response.set_success(false);
            response.set_replicated_count(0);
            let _ = sink.success(response);
            return;
        }
        
        let mut log = self.log.write().unwrap();
        log.push((key.clone(), value.clone(), ttl_expire, now, false));
        
        let replica_count = self.replicate_to_peers(&key, &value, ttl_expire, required_replicas);
        
        let mut response = SetResponse::new();
        response.set_success(replica_count >= required_replicas);
        response.set_replicated_count(replica_count);
        let _ = sink.success(response);
    }

    fn del(&self, ctx: ::grpcio::RpcContext, req: DelRequest, sink: ::grpcio::UnarySink<DelResponse>) {
        let key = req.get_key();
        let required_replicas = if req.get_required_replicas() > 0 {
            req.get_required_replicas()
        } else {
            DEFAULT_REPLICATION_FACTOR
        };
        
        let mut deleted = 0;
        
        let mut memory = self.memory.write().unwrap();
        if memory.remove(key).is_some() {
            deleted += 1;
        }
        
        let mut write_opts = WriteOptions::default();
        write_opts.set_sync(true);
        
        if let Ok(()) = self.db.delete_opt(key.as_bytes(), &write_opts) {
            deleted += 1;
        }
        
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs() as i64;
        let mut log = self.log.write().unwrap();
        log.push((key.to_string(), Vec::new(), None, now, true));
        
        let replica_count = self.replicate_delete(key, required_replicas);
        
        let mut response = DelResponse::new();
        response.set_success(replica_count >= required_replicas);
        response.set_deleted(deleted);
        response.set_replicated_count(replica_count);
        let _ = sink.success(response);
    }
    
    fn sync(&self, ctx: ::grpcio::RpcContext, req: SyncRequest, sink: ::grpcio::UnarySink<SyncResponse>) {
        let last_index = req.get_last_index() as usize;
        
        let log = self.log.read().unwrap();
        let start = std::cmp::min(last_index, log.len());
        let end = std::cmp::min(start + MAX_SYNC_BATCH_SIZE, log.len());
        
        let mut entries = Vec::new();
        for i in start..end {
            let (key, value, ttl, timestamp, deleted) = &log[i];
            let mut entry = SyncEntry::new();
            entry.set_key(key.clone());
            entry.set_value(value.clone());
            entry.set_ttl(ttl.map(|t| *t as i64).unwrap_or(0));
            entry.set_timestamp(*timestamp);
            entry.set_deleted(*deleted);
            entries.push(entry);
        }
        
        let mut response = SyncResponse::new();
        response.set_success(true);
        response.set_entries(entries);
        response.set_has_more(end < log.len());
        let _ = sink.success(response);
    }
    
    fn copy_data(&self, ctx: ::grpcio::RpcContext, req: CopyDataRequest, sink: ::grpcio::UnarySink<CopyDataResponse>) {
        info!("Copying data to node: {}", req.get_target_node_id());
        
        let mut copied_count = 0i64;
        let iter = self.db.iterator(IteratorMode::Start);
        
        for item in iter {
            if let Ok((key, value)) = item {
                let target_addr = self.get_node_address(&req.get_target_node_id());
                if !target_addr.is_empty() {
                    let mut set_req = SetRequest::new();
                    set_req.set_key(String::from_utf8_lossy(&key).to_string());
                    set_req.set_value(value.to_vec());
                    set_req.set_required_replicas(1);
                    
                    if let Ok(client) = self.create_storage_client(&target_addr) {
                        let _ = client.set(&set_req);
                        copied_count += 1;
                    }
                }
            }
        }
        
        let mut response = CopyDataResponse::new();
        response.set_success(true);
        response.set_copied_count(copied_count);
        let _ = sink.success(response);
    }
}

impl StorageServiceImpl {
    fn replicate_to_peers(&self, key: &str, value: &[u8], ttl: Option<u64>, required_replicas: i32) -> i32 {
        let replicas = self.get_replica_nodes(key);
        let mut success_count = 1;
        
        for replica_id in replicas {
            if replica_id == self.node_id {
                continue;
            }
            
            let addr = self.get_node_address(&replica_id);
            if addr.is_empty() {
                continue;
            }
            
            if let Ok(client) = self.create_storage_client(&addr) {
                let mut req = SetRequest::new();
                req.set_key(key.to_string());
                req.set_value(value.to_vec());
                req.set_ttl(ttl.map(|t| t as i64).unwrap_or(0));
                req.set_required_replicas(1);
                
                match client.set(&req) {
                    Ok(resp) => {
                        if resp.get_success() {
                            success_count += 1;
                        }
                    }
                    Err(e) => {
                        warn!("Failed to replicate to {}: {}", replica_id, e);
                    }
                }
            }
            
            if success_count >= required_replicas {
                break;
            }
        }
        
        success_count
    }
    
    fn replicate_delete(&self, key: &str, required_replicas: i32) -> i32 {
        let replicas = self.get_replica_nodes(key);
        let mut success_count = 1;
        
        for replica_id in replicas {
            if replica_id == self.node_id {
                continue;
            }
            
            let addr = self.get_node_address(&replica_id);
            if addr.is_empty() {
                continue;
            }
            
            if let Ok(client) = self.create_storage_client(&addr) {
                let mut req = DelRequest::new();
                req.set_key(key.to_string());
                req.set_required_replicas(1);
                
                match client.del(&req) {
                    Ok(resp) => {
                        if resp.get_success() {
                            success_count += 1;
                        }
                    }
                    Err(e) => {
                        warn!("Failed to replicate delete to {}: {}", replica_id, e);
                    }
                }
            }
            
            if success_count >= required_replicas {
                break;
            }
        }
        
        success_count
    }
    
    fn get_replica_nodes(&self, key: &str) -> Vec<String> {
        let env = Arc::new(Environment::new(1));
        let ch = ChannelBuilder::new(env).connect(&self.control_address);
        let client = ControlServiceClient::new(ch);
        
        let mut req = RouteRequest::new();
        req.set_key(key.to_string());
        
        match client.get_route(&req) {
            Ok(resp) => {
                let mut replicas = vec![resp.get_node_id().to_string()];
                for node in resp.get_replica_nodes() {
                    replicas.push(node.to_string());
                }
                replicas
            }
            Err(e) => {
                warn!("Failed to get route: {}", e);
                vec![self.node_id.clone()]
            }
        }
    }
    
    fn get_node_address(&self, node_id: &str) -> String {
        let env = Arc::new(Environment::new(1));
        let ch = ChannelBuilder::new(env).connect(&self.control_address);
        let client = ControlServiceClient::new(ch);
        
        let req = GetNodesRequest::new();
        
        match client.get_nodes(&req) {
            Ok(resp) => {
                for node in resp.get_nodes() {
                    if node.get_node_id() == node_id && node.get_alive() {
                        return node.get_address().to_string();
                    }
                }
            }
            Err(e) => {
                warn!("Failed to get nodes: {}", e);
            }
        }
        
        String::new()
    }
    
    fn create_storage_client(&self, addr: &str) -> Result<StorageServiceClient, ::grpcio::Error> {
        let env = Arc::new(Environment::new(1));
        let ch = ChannelBuilder::new(env).connect(addr);
        Ok(StorageServiceClient::new(ch))
    }
}

#[derive(Parser)]
#[command(name = "kv-storage", about = "KV Storage Node with backup/restore support")]
struct Cli {
    #[arg(long, default_value = "node1")]
    node_id: String,
    
    #[arg(long, default_value = "localhost:50051")]
    listen_address: String,
    
    #[arg(long, default_value = "localhost:50053")]
    control_address: String,
    
    #[arg(long, default_value = "default-key")]
    key_id: String,
    
    #[arg(long, default_value = "my-secret-encryption-key-32-bytes-for-aes256")]
    encryption_key: String,
    
    #[command(subcommand)]
    command: Option<Commands>,
}

#[derive(Subcommand)]
enum Commands {
    Backup {
        #[arg(long)]
        path: String,
    },
    Restore {
        #[arg(long)]
        path: String,
        
        #[arg(long, required = false)]
        old_key_id: Option<String>,
        
        #[arg(long, required = false)]
        old_encryption_key: Option<String>,
    },
    MigrateBackup {
        #[arg(long)]
        source: String,
        
        #[arg(long)]
        dest: String,
        
        #[arg(long)]
        old_key: String,
    },
    SyncFromPeer {
        #[arg(long)]
        peer_address: String,
    },
}

fn derive_key(password: &str) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(password.as_bytes());
    hasher.finalize().into()
}

fn export_data(db: &DB) -> HashMap<String, (Vec<u8>, Option<u64>)> {
    let mut result = HashMap::new();
    let iter = db.iterator(IteratorMode::Start);
    
    for item in iter {
        if let Ok((key, value)) = item {
            result.insert(
                String::from_utf8_lossy(&key).to_string(),
                (value.to_vec(), None),
            );
        }
    }
    result
}

fn import_data(db: &DB, data: &HashMap<String, (Vec<u8>, Option<u64>)>) -> Result<usize, String> {
    let mut batch = WriteBatch::default();
    
    for (key, (value, _ttl)) in data {
        if let Err(e) = batch.put(key.as_bytes(), value) {
            return Err(format!("Failed to add to batch {}: {}", key, e));
        }
    }
    
    let mut write_opts = WriteOptions::default();
    write_opts.set_sync(true);
    
    if let Err(e) = db.write_opt(batch, &write_opts) {
        return Err(format!("Failed to write batch: {}", e));
    }
    
    Ok(data.len())
}

fn sync_from_peer(db: &DB, peer_addr: &str) -> Result<usize, String> {
    let env = Arc::new(Environment::new(1));
    let ch = ChannelBuilder::new(env).connect(peer_addr);
    let client = StorageServiceClient::new(ch);
    
    let mut last_index = 0;
    let mut total_count = 0;
    
    loop {
        let mut req = SyncRequest::new();
        req.set_source_node_id("peer".to_string());
        req.set_last_index(last_index);
        
        let resp = match client.sync(&req) {
            Ok(r) => r,
            Err(e) => return Err(format!("Sync request failed: {}", e)),
        };
        
        let entries = resp.get_entries();
        if entries.is_empty() {
            break;
        }
        
        let mut batch = WriteBatch::default();
        
        for entry in entries {
            if entry.get_deleted() {
                if let Err(e) = batch.delete(entry.get_key().as_bytes()) {
                    return Err(format!("Failed to delete {}: {}", entry.get_key(), e));
                }
            } else {
                if let Err(e) = batch.put(entry.get_key().as_bytes(), entry.get_value()) {
                    return Err(format!("Failed to put {}: {}", entry.get_key(), e));
                }
            }
            total_count += 1;
        }
        
        let mut write_opts = WriteOptions::default();
        write_opts.set_sync(true);
        
        if let Err(e) = db.write_opt(batch, &write_opts) {
            return Err(format!("Failed to write sync batch: {}", e));
        }
        
        last_index += entries.len() as i64;
        
        if !resp.get_has_more() {
            break;
        }
    }
    
    Ok(total_count)
}

fn run_server(
    node_id: &str,
    listen_address: &str,
    control_address: &str,
) -> ! {
    let db_path = format!("./data/{}", node_id);
    let db = match create_rocksdb_with_persistence(&db_path) {
        Ok(d) => Arc::new(d),
        Err(e) => {
            error!("{}", e);
            std::process::exit(1);
        }
    };
    
    info!("RocksDB initialized with WAL and fsync enabled");
    
    let memory: StorageHashMap = Arc::new(RwLock::new(HashMap::new()));
    let log: Arc<RwLock<Vec<LogEntry>>> = Arc::new(RwLock::new(Vec::new()));
    
    let service = StorageServiceImpl {
        memory: memory.clone(),
        db: db.clone(),
        log: log.clone(),
        control_address: control_address.to_string(),
        node_id: node_id.to_string(),
    };
    
    let env = Arc::new(Environment::new(1));
    let service = create_storage_service(service);
    
    let mut server = ServerBuilder::new(env)
        .register_service(service)
        .bind(listen_address)
        .build()
        .unwrap();
    
    server.start();
    info!("Storage node {} listening on {}", node_id, listen_address);
    
    register_with_control_plane(node_id, listen_address, control_address);
    
    let db_clone = db.clone();
    let control_addr_clone = control_address.to_string();
    thread::spawn(move || {
        thread::sleep(Duration::from_secs(5));
        if let Err(e) = perform_fault_recovery(&db_clone, &control_addr_clone, node_id) {
            warn!("Fault recovery failed: {}", e);
        }
    });
    
    let cleanup_memory = memory.clone();
    thread::spawn(move || {
        loop {
            thread::sleep(Duration::from_secs(60));
            let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs();
            let mut memory = cleanup_memory.write().unwrap();
            memory.retain(|_, (_, ttl)| {
                ttl.map(|expire| expire > now).unwrap_or(true)
            });
        }
    });
    
    let log_cleanup = log.clone();
    thread::spawn(move || {
        loop {
            thread::sleep(Duration::from_secs(300));
            let mut log = log_cleanup.write().unwrap();
            if log.len() > 10000 {
                log.drain(0..5000);
            }
        }
    });
    
    loop {
        thread::sleep(Duration::from_secs(3600));
    }
}

fn perform_fault_recovery(db: &DB, control_address: &str, node_id: &str) -> Result<(), String> {
    info!("Starting fault recovery for node {}", node_id);
    
    let env = Arc::new(Environment::new(1));
    let ch = ChannelBuilder::new(env).connect(control_address);
    let client = ControlServiceClient::new(ch);
    
    let req = GetNodesRequest::new();
    let resp = match client.get_nodes(&req) {
        Ok(r) => r,
        Err(e) => return Err(format!("Failed to get nodes: {}", e)),
    };
    
    let mut peer_nodes = Vec::new();
    for node in resp.get_nodes() {
        if node.get_node_id() != node_id && node.get_alive() {
            peer_nodes.push((node.get_node_id().to_string(), node.get_address().to_string()));
        }
    }
    
    if peer_nodes.is_empty() {
        info!("No peer nodes available for recovery");
        return Ok(());
    }
    
    info!("Found {} peer nodes for recovery", peer_nodes.len());
    
    let (peer_id, peer_addr) = &peer_nodes[0];
    info!("Syncing data from peer: {}", peer_id);
    
    match sync_from_peer(db, peer_addr) {
        Ok(count) => {
            info!("Successfully synced {} entries from peer {}", count, peer_id);
            Ok(())
        }
        Err(e) => Err(format!("Sync failed: {}", e)),
    }
}

fn register_with_control_plane(node_id: &str, address: &str, control_address: &str) {
    let env = Arc::new(Environment::new(1));
    let ch = ChannelBuilder::new(env).connect(control_address);
    let client = ControlServiceClient::new(ch);
    
    let mut req = RegisterNodeRequest::new();
    req.set_node_id(node_id.to_string());
    req.set_address(address.to_string());
    
    match client.register_node(&req) {
        Ok(resp) => {
            if resp.get_success() {
                info!("Successfully registered with control plane: {}", resp.get_message());
            } else {
                warn!("Failed to register: {}", resp.get_message());
            }
        }
        Err(e) => {
            warn!("Failed to connect to control plane: {}", e);
        }
    }
}

fn main() {
    env_logger::init();
    
    let cli = Cli::parse();
    
    match &cli.command {
        Some(Commands::Backup { path }) => {
            let db_path = format!("./data/{}", cli.node_id);
            let db = match DB::open_default(&db_path) {
                Ok(d) => d,
                Err(e) => {
                    error!("Failed to open database: {}", e);
                    std::process::exit(1);
                }
            };
            
            let data = export_data(&db);
            let key = derive_key(&cli.encryption_key);
            
            match backup::create_backup(&data, path, &cli.key_id, &key) {
                Ok(msg) => {
                    info!("{}", msg);
                    println!("备份成功！");
                }
                Err(e) => {
                    error!("备份失败：{}", e);
                    print_error_guide(&e);
                    std::process::exit(1);
                }
            }
        }
        
        Some(Commands::Restore { path, old_key_id, old_encryption_key }) => {
            let db_path = format!("./data/{}", cli.node_id);
            let db = match DB::open_default(&db_path) {
                Ok(d) => d,
                Err(e) => {
                    error!("Failed to open database: {}", e);
                    std::process::exit(1);
                }
            };
            
            let current_key = derive_key(&cli.encryption_key);
            let old_key = old_encryption_key.as_ref().map(|k| derive_key(k));
            
            match backup::restore_backup(
                path,
                &cli.key_id,
                &current_key,
                old_key_id.as_deref(),
                old_key.as_ref(),
            ) {
                Ok(data) => {
                    match import_data(&db, &data) {
                        Ok(count) => {
                            info!("成功恢复 {} 条记录", count);
                            println!("恢复成功！");
                        }
                        Err(e) => {
                            error!("恢复数据失败：{}", e);
                            std::process::exit(1);
                        }
                    }
                }
                Err(e) => {
                    error!("恢复失败：{}", e);
                    print_error_guide(&e);
                    std::process::exit(1);
                }
            }
        }
        
        Some(Commands::MigrateBackup { source, dest, old_key }) => {
            let current_key = derive_key(&cli.encryption_key);
            let old_key_derived = derive_key(old_key);
            
            match backup::migrate_backup_format(source, dest, &old_key_derived, &cli.key_id, &current_key) {
                Ok(msg) => {
                    info!("{}", msg);
                    println!("迁移成功！");
                }
                Err(e) => {
                    error!("迁移失败：{}", e);
                    print_error_guide(&e);
                    std::process::exit(1);
                }
            }
        }
        
        Some(Commands::SyncFromPeer { peer_address }) => {
            let db_path = format!("./data/{}", cli.node_id);
            let db = match DB::open_default(&db_path) {
                Ok(d) => d,
                Err(e) => {
                    error!("Failed to open database: {}", e);
                    std::process::exit(1);
                }
            };
            
            match sync_from_peer(&db, peer_address) {
                Ok(count) => {
                    info!("Successfully synced {} entries", count);
                    println!("同步成功！");
                }
                Err(e) => {
                    error!("同步失败：{}", e);
                    std::process::exit(1);
                }
            }
        }
        
        None => {
            run_server(&cli.node_id, &cli.listen_address, &cli.control_address);
        }
    }
}

fn print_error_guide(e: &backup::BackupError) {
    println!();
    println!("=================== 错误修复指引 ===================");
    
    match e {
        backup::BackupError::InvalidMagicNumber(_) => {
            println!("问题：备份文件格式无效");
            println!("原因：文件不是有效的 KV 备份文件");
            println!("解决方案：");
            println!("  1. 确认备份文件路径正确");
            println!("  2. 检查文件是否被损坏");
            println!("  3. 如果是其他格式的备份，请使用对应工具恢复");
        }
        
        backup::BackupError::UnsupportedVersion(v) => {
            println!("问题：备份版本不兼容");
            println!("原因：备份文件版本 v{} 高于当前支持的版本 v{}", v, backup::CURRENT_VERSION);
            println!("解决方案：");
            println!("  1. 升级 KV 存储服务到支持该版本的版本");
            println!("  2. 如果无法升级，请联系管理员获取迁移工具");
        }
        
        backup::BackupError::KeyMismatch { expected, got } => {
            println!("问题：密钥标识不匹配");
            println!("原因：备份文件使用 key_id='{}' 加密，但提供的是 key_id='{}'", expected, got);
            println!("解决方案：");
            println!("  1. 使用正确的 key_id 参数: --key-id {}", expected);
            println!("  2. 如果密钥已过期，请提供旧密钥: --old-key-id {} --old-encryption-key <旧密钥>", expected);
        }
        
        backup::BackupError::KeyExpired(key_id) => {
            println!("问题：密钥已过期");
            println!("原因：备份文件使用的密钥 (key_id='{}') 已过期或不再有效", key_id);
            println!("解决方案：");
            println!("  1. 使用 --old-key-id 和 --old-encryption-key 参数提供旧密钥");
            println!("  2. 命令示例：");
            println!("     cargo run -- restore --path backup.kv --old-key-id {} --old-encryption-key <旧密钥>", key_id);
            println!("  3. 系统将使用旧密钥解密，然后使用新密钥重新加密");
        }
        
        backup::BackupError::NoOldKeyProvided => {
            println!("问题：未提供旧密钥");
            println!("原因：备份文件的密钥与当前密钥不同，需要提供旧密钥进行解密");
            println!("解决方案：");
            println!("  1. 添加 --old-key-id 参数指定备份文件使用的密钥标识");
            println!("  2. 添加 --old-encryption-key 参数提供旧密钥的明文");
            println!("  3. 命令示例：");
            println!("     cargo run -- restore --path backup.kv --old-key-id old-key-1 --old-encryption-key my-old-secret-key");
        }
        
        backup::BackupError::DecryptionFailed => {
            println!("问题：解密失败");
            println!("原因：提供的密钥无法解密备份文件");
            println!("解决方案：");
            println!("  1. 检查提供的密钥是否正确");
            println!("  2. 如果密钥已过期，请提供正确的旧密钥");
            println!("  3. 确认备份文件没有被损坏");
        }
        
        backup::BackupError::ChecksumMismatch => {
            println!("问题：校验和不匹配");
            println!("原因：备份文件可能已损坏或被篡改");
            println!("解决方案：");
            println!("  1. 尝试从其他备份源恢复");
            println!("  2. 如果只有这一份备份，可以尝试使用 --force 参数跳过校验（不推荐）");
            println!("  3. 检查文件传输过程中是否有错误");
        }
        
        backup::BackupError::MigrationFailed(reason) => {
            println!("问题：版本迁移失败");
            println!("原因：{}", reason);
            println!("解决方案：");
            println!("  1. 检查备份文件是否完整");
            println!("  2. 尝试使用手动迁移工具");
            println!("  3. 联系技术支持获取帮助");
        }
        
        backup::BackupError::IoError(e) => {
            println!("问题：IO 错误");
            println!("原因：{}", e);
            println!("解决方案：");
            println!("  1. 检查文件路径是否正确");
            println!("  2. 确认有足够的读写权限");
            println!("  3. 检查磁盘空间是否充足");
        }
        
        _ => {
            println!("问题：未知错误");
            println!("解决方案：请联系技术支持");
        }
    }
    
    println!("===================================================");
    println!();
}