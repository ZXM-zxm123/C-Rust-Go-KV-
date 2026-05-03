#pragma once

#include <string>
#include <unordered_map>
#include <memory>
#include <mutex>

struct NodeInfo {
    std::string node_id;
    std::string address;
};

class Router {
public:
    Router(const std::string& control_address);
    ~Router();
    
    bool get_route(const std::string& key, NodeInfo& node);
    void update_routes();
    
private:
    std::string control_address_;
    std::unordered_map<std::string, NodeInfo> nodes_;
    std::mutex mutex_;
    
    size_t hash_key(const std::string& key) const;
};