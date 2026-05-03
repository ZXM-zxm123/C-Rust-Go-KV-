use grpcio_compiler::prost::compile_protos;
use std::env;
use std::path::Path;

fn main() {
    let out_dir = env::var("OUT_DIR").unwrap();
    let proto_dir = Path::new("..").join("proto");
    let proto_file = proto_dir.join("kv.proto");
    
    compile_protos(&[&proto_file], &[&proto_dir], &out_dir).unwrap();
}