use aes_gcm::{aead::NewAead, Aes256Gcm, Key};
use chrono::Utc;
use clap::{Parser, Subcommand};
use grpcio::{ChannelBuilder, Environment, ServerBuilder};
use log::{error, info, warn};
use protobuf::Message;
use rocksdb::{DB, IteratorMode, Options};
use sha2::{Sha256, Digest};
use std::collections::HashMap;
use std::env;
use std::sync::{Arc, RwLock};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

mod backup;

include!(concat!(env!("OUT_DIR"), "/kv.rs"));

type StorageHashMap = Arc<RwLock<HashMap<String, (Vec<u8>, Option<u64>)>>>;
type RocksDBInstance = Arc<DB>;

struct StorageServiceImpl {
    memory: StorageHashMap,
    db: RocksDBInstance,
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
        
        let ttl_expire = if ttl > 0 {
            Some(SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs() + ttl as u64)
        } else {
            None
        };
        
        let mut memory = self.memory.write().unwrap();
        memory.insert(key.clone(), (value.clone(), ttl_expire));
        
        if let Err(e) = self.db.put(key.as_bytes(), &value) {
            error!("Failed to write to RocksDB: {}", e);
            let mut response = SetResponse::new();
            response.set_success(false);
            let _ = sink.success(response);
            return;
        }
        
        let mut response = SetResponse::new();
        response.set_success(true);
        let _ = sink.success(response);
    }

    fn del(&self, ctx: ::grpcio::RpcContext, req: DelRequest, sink: ::grpcio::UnarySink<DelResponse>) {
        let key = req.get_key();
        let mut deleted = 0;
        
        let mut memory = self.memory.write().unwrap();
        if memory.remove(key).is_some() {
            deleted += 1;
        }
        
        if let Ok(()) = self.db.delete(key.as_bytes()) {
            deleted += 1;
        }
        
        let mut response = DelResponse::new();
        response.set_success(true);
        response.set_deleted(deleted);
        let _ = sink.success(response);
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
    let mut count = 0;
    for (key, (value, _ttl)) in data {
        if let Err(e) = db.put(key.as_bytes(), value) {
            return Err(format!("Failed to write {}: {}", key, e));
        }
        count += 1;
    }
    Ok(count)
}

fn run_server(
    node_id: &str,
    listen_address: &str,
    control_address: &str,
) -> ! {
    let db_path = format!("./data/{}", node_id);
    let mut opts = Options::default();
    opts.create_if_missing(true);
    opts.set_compression_type(rocksdb::CompressionType::Lz4);
    
    let db = match DB::open(&opts, &db_path) {
        Ok(d) => Arc::new(d),
        Err(e) => {
            error!("Failed to open RocksDB: {}", e);
            std::process::exit(1);
        }
    };
    
    let memory: StorageHashMap = Arc::new(RwLock::new(HashMap::new()));
    
    let service = StorageServiceImpl {
        memory: memory.clone(),
        db: db.clone(),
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
    
    loop {
        thread::sleep(Duration::from_secs(3600));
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