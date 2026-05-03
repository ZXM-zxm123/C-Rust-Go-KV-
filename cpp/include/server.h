#pragma once

#include <uv.h>
#include <memory>
#include <string>

class KVProxyServer {
public:
    KVProxyServer(const std::string& listen_addr, const std::string& control_addr);
    ~KVProxyServer();
    
    bool start();
    void stop();
    
private:
    uv_loop_t* loop_;
    uv_tcp_t server_;
    std::string listen_addr_;
    std::string control_addr_;
    
    static void on_connection(uv_stream_t* server, int status);
    static void on_read(uv_stream_t* client, ssize_t nread, const uv_buf_t* buf);
    static void on_write(uv_write_t* req, int status);
    static void on_close(uv_handle_t* handle);
    
    static uv_buf_t alloc_buffer(uv_handle_t* handle, size_t suggested_size);
    static void free_buffer(uv_buf_t buf);
};