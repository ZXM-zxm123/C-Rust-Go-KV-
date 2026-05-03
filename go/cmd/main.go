package main

import (
    "flag"
    "log"
    "net"
    "os"
    "path/filepath"

    "google.golang.org/grpc"
    "google.golang.org/grpc/reflection"

    "kv-control/pkg/proto"
    "kv-control/pkg/server"
    "kv-control/raft"
)

func main() {
    listenAddr := flag.String("listen", ":50053", "Control plane listen address")
    raftAddr := flag.String("raft-addr", ":8080", "Raft listen address")
    dataDir := flag.String("data-dir", "./data", "Data directory")
    joinAddr := flag.String("join", "", "Join address")
    isLeader := flag.Bool("leader", false, "Is this the leader node")
    flag.Parse()

    os.MkdirAll(*dataDir, 0755)

    raft, err := raft.NewRaftNode(*raftAddr, *dataDir, *joinAddr, *isLeader)
    if err != nil {
        log.Fatalf("Failed to create Raft node: %v", err)
    }

    s := server.NewControlServer(raft)

    lis, err := net.Listen("tcp", *listenAddr)
    if err != nil {
        log.Fatalf("Failed to listen: %v", err)
    }

    grpcServer := grpc.NewServer()
    proto.RegisterControlServiceServer(grpcServer, s)
    reflection.Register(grpcServer)

    log.Printf("Control plane listening on %s", *listenAddr)
    if err := grpcServer.Serve(lis); err != nil {
        log.Fatalf("Failed to serve: %v", err)
    }
}