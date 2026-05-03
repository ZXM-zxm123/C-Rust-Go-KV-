#pragma once

#include <string>
#include <memory>

class StorageClient {
public:
    StorageClient(const std::string& address);
    ~StorageClient();
    
    bool get(const std::string& key, std::string& value);
    bool set(const std::string& key, const std::string& value, int64_t ttl = 0);
    bool del(const std::string& key, int& deleted);
    
private:
    std::string address_;
    std::unique_ptr<void, void(*)(void*)> stub_;
};