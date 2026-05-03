package server

import (
    "context"
    "log"
    "time"

    "kv-control/pkg/proto"
    "kv-control/raft"
)

type ControlServer struct {
    proto.UnimplementedControlServiceServer
    raft *raft.RaftNode
}

func NewControlServer(r *raft.RaftNode) *ControlServer {
    return &ControlServer{raft: r}
}

func (s *ControlServer) GetRoute(ctx context.Context, req *proto.RouteRequest) (*proto.RouteResponse, error) {
    nodes := s.raft.GetNodes()
    
    if len(nodes) == 0 {
        return &proto.RouteResponse{}, nil
    }
    
    idx := hashKey(req.Key) % len(nodes)
    node := nodes[idx]
    
    return &proto.RouteResponse{
        NodeId:  node.NodeId,
        Address: node.Address,
    }, nil
}

func (s *ControlServer) RegisterNode(ctx context.Context, req *proto.RegisterNodeRequest) (*proto.RegisterNodeResponse, error) {
    if !s.raft.IsLeader() {
        return &proto.RegisterNodeResponse{
            Success: false,
            Message: "Not the leader",
        }, nil
    }
    
    node := &raft.NodeInfo{
        NodeId:        req.NodeId,
        Address:       req.Address,
        Alive:         true,
        LastHeartbeat: time.Now().Unix(),
    }
    
    if err := s.raft.RegisterNode(node); err != nil {
        return &proto.RegisterNodeResponse{
            Success: false,
            Message: err.Error(),
        }, nil
    }
    
    log.Printf("Node registered: %s -> %s", req.NodeId, req.Address)
    
    return &proto.RegisterNodeResponse{
        Success: true,
        Message: "Node registered successfully",
    }, nil
}

func (s *ControlServer) GetNodes(ctx context.Context, req *proto.GetNodesRequest) (*proto.GetNodesResponse, error) {
    nodes := s.raft.GetNodes()
    
    protoNodes := make([]*proto.NodeInfo, 0, len(nodes))
    for _, node := range nodes {
        protoNodes = append(protoNodes, &proto.NodeInfo{
            NodeId:        node.NodeId,
            Address:       node.Address,
            Alive:         node.Alive,
            LastHeartbeat: node.LastHeartbeat,
        })
    }
    
    return &proto.GetNodesResponse{Nodes: protoNodes}, nil
}

func (s *ControlServer) UpdateRoute(ctx context.Context, req *proto.UpdateRouteRequest) (*proto.UpdateRouteResponse, error) {
    if !s.raft.IsLeader() {
        return &proto.UpdateRouteResponse{Success: false}, nil
    }
    
    if err := s.raft.UpdateRoute(req.KeyPrefix, req.NodeId); err != nil {
        return &proto.UpdateRouteResponse{Success: false}, nil
    }
    
    return &proto.UpdateRouteResponse{Success: true}, nil
}

func hashKey(key string) int {
    h := 0
    for _, c := range key {
        h = 31*h + int(c)
    }
    if h < 0 {
        h = -h
    }
    return h
}