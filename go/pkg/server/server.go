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
	primary := nodes[idx]
	
	replicas := s.getReplicas(req.Key, primary.NodeId, nodes)
	
	replicaNodes := make([]string, 0, len(replicas))
	for _, r := range replicas {
		replicaNodes = append(replicaNodes, r.NodeId)
	}
	
	return &proto.RouteResponse{
		NodeId:       primary.NodeId,
		Address:      primary.Address,
		ReplicaNodes: replicaNodes,
	}, nil
}

func (s *ControlServer) getReplicas(key string, primaryId string, nodes []*raft.NodeInfo) []*raft.NodeInfo {
	replicationFactor := 3
	replicaCount := 0
	replicas := make([]*raft.NodeInfo, 0, replicationFactor-1)
	
	for i := 1; i < len(nodes); i++ {
		idx := (hashKey(key) + i) % len(nodes)
		node := nodes[idx]
		if node.NodeId != primaryId && node.Alive {
			replicas = append(replicas, node)
			replicaCount++
			if replicaCount >= replicationFactor-1 {
				break
			}
		}
	}
	
	return replicas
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
			NodeId:         node.NodeId,
			Address:        node.Address,
			Alive:          node.Alive,
			LastHeartbeat:  node.LastHeartbeat,
			IsLeader:       node.IsLeader,
			LastLogIndex:   node.LastLogIndex,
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