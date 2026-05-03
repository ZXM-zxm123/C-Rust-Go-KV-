#include "server.h"
#include <iostream>
#include <string>

int main(int argc, char* argv[]) {
    if (argc < 3) {
        std::cerr << "Usage: " << argv[0] << " <listen_address> <control_address>" << std::endl;
        std::cerr << "Example: " << argv[0] << " 0.0.0.0:6379 localhost:50053" << std::endl;
        return 1;
    }
    
    std::string listen_addr = argv[1];
    std::string control_addr = argv[2];
    
    KVProxyServer server(listen_addr, control_addr);
    
    if (!server.start()) {
        std::cerr << "Failed to start proxy server" << std::endl;
        return 1;
    }
    
    return 0;
}