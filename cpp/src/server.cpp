#include "server.h"
#include "resp_parser.h"
#include "routing.h"
#include "storage_client.h"
#include <iostream>

struct ClientData {
    uv_tcp_t handle;
    std::string buffer;
    Router* router;
};

KVProxyServer::KVProxyServer(const std::string& listen_addr, const std::string& control_addr)
    : listen_addr_(listen_addr), control_addr_(control_addr) {
    loop_ = uv_default_loop();
}

KVProxyServer::~KVProxyServer() {
    stop();
}

bool KVProxyServer::start() {
    int r;
    
    r = uv_tcp_init(loop_, &server_);
    if (r != 0) {
        std::cerr << "uv_tcp_init failed: " << uv_strerror(r) << std::endl;
        return false;
    }
    
    sockaddr_in addr;
    r = uv_ip4_addr(listen_addr_.c_str(), std::stoi(listen_addr_.substr(listen_addr_.find(':') + 1)), &addr);
    if (r != 0) {
        std::cerr << "uv_ip4_addr failed: " << uv_strerror(r) << std::endl;
        return false;
    }
    
    r = uv_tcp_bind(&server_, (const sockaddr*)&addr, 0);
    if (r != 0) {
        std::cerr << "uv_tcp_bind failed: " << uv_strerror(r) << std::endl;
        return false;
    }
    
    r = uv_listen((uv_stream_t*)&server_, 128, on_connection);
    if (r != 0) {
        std::cerr << "uv_listen failed: " << uv_strerror(r) << std::endl;
        return false;
    }
    
    std::cout << "Proxy server listening on " << listen_addr_ << std::endl;
    uv_run(loop_, UV_RUN_DEFAULT);
    
    return true;
}

void KVProxyServer::stop() {
    uv_stop(loop_);
    uv_close((uv_handle_t*)&server_, nullptr);
}

void KVProxyServer::on_connection(uv_stream_t* server, int status) {
    if (status != 0) {
        std::cerr << "Connection error: " << uv_strerror(status) << std::endl;
        return;
    }
    
    auto* client = new ClientData;
    client->router = new Router("localhost:50053");
    
    uv_tcp_init(uv_default_loop(), &client->handle);
    client->handle.data = client;
    
    if (uv_accept(server, (uv_stream_t*)&client->handle) == 0) {
        uv_read_start((uv_stream_t*)&client->handle, alloc_buffer, on_read);
    } else {
        uv_close((uv_handle_t*)&client->handle, on_close);
    }
}

void KVProxyServer::on_read(uv_stream_t* client, ssize_t nread, const uv_buf_t* buf) {
    auto* data = static_cast<ClientData*>(client->data);
    
    if (nread < 0) {
        if (nread != UV_EOF) {
            std::cerr << "Read error: " << uv_strerror(static_cast<int>(nread)) << std::endl;
        }
        uv_close((uv_handle_t*)client, on_close);
        free_buffer(*buf);
        return;
    }
    
    if (nread > 0) {
        data->buffer.append(buf->base, nread);
        
        RespParser parser;
        std::vector<std::unique_ptr<RespValue>> results;
        
        if (parser.parse(data->buffer.data(), data->buffer.size(), results)) {
            for (const auto& value : results) {
                if (value->type == RespType::ARRAY && !value->array_value.empty()) {
                    const auto& cmd = value->array_value[0];
                    std::string cmd_str = cmd->str_value;
                    
                    if (cmd_str == "GET" && value->array_value.size() >= 2) {
                        std::string key = value->array_value[1]->str_value;
                        NodeInfo node;
                        
                        if (data->router->get_route(key, node)) {
                            StorageClient storage(node.address);
                            std::string val;
                            
                            if (storage.get(key, val)) {
                                std::string response = serialize_bulk_string(val);
                                uv_buf_t response_buf = uv_buf_init(new char[response.size()], response.size());
                                memcpy(response_buf.base, response.data(), response.size());
                                
                                uv_write_t* req = new uv_write_t;
                                uv_write(req, client, &response_buf, 1, on_write);
                            } else {
                                std::string response = "$-1\r\n";
                                uv_buf_t response_buf = uv_buf_init(new char[response.size()], response.size());
                                memcpy(response_buf.base, response.data(), response.size());
                                
                                uv_write_t* req = new uv_write_t;
                                uv_write(req, client, &response_buf, 1, on_write);
                            }
                        }
                    } else if (cmd_str == "SET" && value->array_value.size() >= 3) {
                        std::string key = value->array_value[1]->str_value;
                        std::string val = value->array_value[2]->str_value;
                        NodeInfo node;
                        
                        if (data->router->get_route(key, node)) {
                            StorageClient storage(node.address);
                            
                            if (storage.set(key, val)) {
                                std::string response = "+OK\r\n";
                                uv_buf_t response_buf = uv_buf_init(new char[response.size()], response.size());
                                memcpy(response_buf.base, response.data(), response.size());
                                
                                uv_write_t* req = new uv_write_t;
                                uv_write(req, client, &response_buf, 1, on_write);
                            }
                        }
                    } else if (cmd_str == "DEL" && value->array_value.size() >= 2) {
                        std::string key = value->array_value[1]->str_value;
                        NodeInfo node;
                        
                        if (data->router->get_route(key, node)) {
                            StorageClient storage(node.address);
                            int deleted = 0;
                            
                            if (storage.del(key, deleted)) {
                                std::string response = serialize_integer(deleted);
                                uv_buf_t response_buf = uv_buf_init(new char[response.size()], response.size());
                                memcpy(response_buf.base, response.data(), response.size());
                                
                                uv_write_t* req = new uv_write_t;
                                uv_write(req, client, &response_buf, 1, on_write);
                            }
                        }
                    }
                }
            }
            data->buffer.clear();
        }
    }
    
    free_buffer(*buf);
}

void KVProxyServer::on_write(uv_write_t* req, int status) {
    if (status != 0) {
        std::cerr << "Write error: " << uv_strerror(status) << std::endl;
    }
    
    if (req->bufs != nullptr) {
        delete[] req->bufs->base;
    }
    delete req;
}

void KVProxyServer::on_close(uv_handle_t* handle) {
    auto* client = static_cast<ClientData*>(handle->data);
    delete client->router;
    delete client;
}

uv_buf_t KVProxyServer::alloc_buffer(uv_handle_t* handle, size_t suggested_size) {
    char* buf = new char[suggested_size];
    return uv_buf_init(buf, suggested_size);
}

void KVProxyServer::free_buffer(uv_buf_t buf) {
    delete[] buf.base;
}