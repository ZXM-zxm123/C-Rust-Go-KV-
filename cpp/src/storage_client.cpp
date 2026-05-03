#include "storage_client.h"
#include "kv.grpc.pb.h"
#include <grpcpp/grpcpp.h>

struct StorageClientImpl {
    std::unique_ptr<kv::StorageService::Stub> stub;
};

StorageClient::StorageClient(const std::string& address) : address_(address) {
    auto channel = grpc::CreateChannel(address, grpc::InsecureChannelCredentials());
    auto stub = std::make_unique<kv::StorageService::Stub>(channel);
    stub_ = {new StorageClientImpl{std::move(stub)}, [](void* p) { delete static_cast<StorageClientImpl*>(p); }};
}

StorageClient::~StorageClient() {}

bool StorageClient::get(const std::string& key, std::string& value) {
    auto* impl = static_cast<StorageClientImpl*>(stub_.get());
    grpc::ClientContext context;
    kv::GetRequest req;
    kv::GetResponse resp;
    
    req.set_key(key);
    grpc::Status status = impl->stub->Get(&context, req, &resp);
    
    if (status.ok() && resp.found()) {
        value = resp.value();
        return true;
    }
    return false;
}

bool StorageClient::set(const std::string& key, const std::string& value, int64_t ttl) {
    auto* impl = static_cast<StorageClientImpl*>(stub_.get());
    grpc::ClientContext context;
    kv::SetRequest req;
    kv::SetResponse resp;
    
    req.set_key(key);
    req.set_value(value);
    req.set_ttl(ttl);
    
    grpc::Status status = impl->stub->Set(&context, req, &resp);
    return status.ok() && resp.success();
}

bool StorageClient::del(const std::string& key, int& deleted) {
    auto* impl = static_cast<StorageClientImpl*>(stub_.get());
    grpc::ClientContext context;
    kv::DelRequest req;
    kv::DelResponse resp;
    
    req.set_key(key);
    grpc::Status status = impl->stub->Del(&context, req, &resp);
    
    if (status.ok()) {
        deleted = resp.deleted();
        return resp.success();
    }
    return false;
}