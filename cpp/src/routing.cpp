#include "routing.h"
#include "kv.grpc.pb.h"
#include <grpcpp/grpcpp.h>
#include <sstream>

Router::Router(const std::string& control_address) : control_address_(control_address) {
    update_routes();
}

Router::~Router() {}

bool Router::get_route(const std::string& key, NodeInfo& node) {
    std::lock_guard<std::mutex> lock(mutex_);
    
    if (nodes_.empty()) {
        return false;
    }
    
    size_t index = hash_key(key) % nodes_.size();
    auto it = nodes_.begin();
    std::advance(it, index);
    node = it->second;
    
    return true;
}

void Router::update_routes() {
    auto channel = grpc::CreateChannel(control_address_, grpc::InsecureChannelCredentials());
    std::unique_ptr<kv::ControlService::Stub> stub = kv::ControlService::NewStub(channel);
    
    grpc::ClientContext context;
    kv::GetNodesRequest req;
    kv::GetNodesResponse resp;
    
    grpc::Status status = stub->GetNodes(&context, req, &resp);
    
    if (status.ok()) {
        std::lock_guard<std::mutex> lock(mutex_);
        nodes_.clear();
        
        for (const auto& node_info : resp.nodes()) {
            NodeInfo node;
            node.node_id = node_info.node_id();
            node.address = node_info.address();
            if (node_info.alive()) {
                nodes_[node.node_id] = node;
            }
        }
    }
}

size_t Router::hash_key(const std::string& key) const {
    std::hash<std::string> hasher;
    return hasher(key);
}