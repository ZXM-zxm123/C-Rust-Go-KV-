use grpcio::{ChannelBuilder, Environment, ServerBuilder};
use log::{error, info, warn};
use protobuf::Message;
use rocksdb::{DB, Options};
use sha2::{Sha256, Digest};
use std::collections::HashMap;
use std::env;
use std::sync::{Arc, RwLock};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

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
    
    let args: Vec<String> = env::args().collect();
    if args.len() < 3 {
        error!("Usage: {} <node_id> <listen_address> [control_address]", args[0]);
        std::process::exit(1);
    }
    
    let node_id = &args[1];
    let listen_address = &args[2];
    let control_address = if args.len() > 3 { &args[3] } else { "localhost:50053" };
    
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