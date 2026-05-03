# C-Rust-Go-KV-
使用 C++ 编写网络层（基于 libuv 或 asio），解析 RESP 协议，将请求按 key 哈希路由到后端 Rust 节点。Rust 实现存储引擎：支持内存中的 HashMap 和磁盘持久化（RocksDB 绑定），提供 get/set/del 等命令。Go 实现控制平面：维护节点列表和路由表，通过 Raft 协调集群状态。三服务通过 gRPC 通信。输出三端代码及配置，支持单机多节点模拟。
