package raft

import (
	"fmt"
	"log"
	"net"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/hashicorp/raft"
	"github.com/hashicorp/raft-boltdb/v2"
)

type NodeInfo struct {
	NodeId         string
	Address        string
	Alive          bool
	LastHeartbeat  int64
	IsLeader       bool
	LastLogIndex   int64
}

type RaftNode struct {
	raft          *raft.Raft
	nodes         []*NodeInfo
	nodesLock     sync.RWMutex
	routes        map[string]string
	routesLock    sync.RWMutex
	replicationFactor int
}

func NewRaftNode(addr, dataDir, joinAddr string, isLeader bool) (*RaftNode, error) {
	config := raft.DefaultConfig()
	config.LocalID = raft.ServerID(addr)

	logPath := filepath.Join(dataDir, "raft-log")
	os.MkdirAll(logPath, 0755)

	logStore, err := raftboltdb.NewBoltStore(filepath.Join(logPath, "raft.db"))
	if err != nil {
		return nil, fmt.Errorf("failed to create log store: %v", err)
	}

	stableStore, err := raftboltdb.NewBoltStore(filepath.Join(logPath, "stable.db"))
	if err != nil {
		return nil, fmt.Errorf("failed to create stable store: %v", err)
	}

	snapshotStore, err := raft.NewFileSnapshotStore(logPath, 3, os.Stderr)
	if err != nil {
		return nil, fmt.Errorf("failed to create snapshot store: %v", err)
	}

	transport, err := raft.NewTCPTransport(addr, nil, 3, 10*time.Second, os.Stderr)
	if err != nil {
		return nil, fmt.Errorf("failed to create transport: %v", err)
	}

	r, err := raft.NewRaft(config, (*fsm)(nil), logStore, stableStore, snapshotStore, transport)
	if err != nil {
		return nil, fmt.Errorf("failed to create raft: %v", err)
	}

	node := &RaftNode{
		raft:              r,
		nodes:             make([]*NodeInfo, 0),
		routes:            make(map[string]string),
		replicationFactor: 3,
	}

	if isLeader && joinAddr == "" {
		configuration := raft.Configuration{
			Servers: []raft.Server{
				{
					ID:      config.LocalID,
					Address: transport.LocalAddr(),
				},
			},
		}
		r.BootstrapCluster(configuration)
	} else if joinAddr != "" {
		join(addr, joinAddr)
	}

	go node.heartbeatChecker()
	go node.leaderMonitor()

	return node, nil
}

func (r *RaftNode) IsLeader() bool {
	return r.raft.State() == raft.Leader
}

func (r *RaftNode) GetNodes() []*NodeInfo {
	r.nodesLock.RLock()
	defer r.nodesLock.RUnlock()
	
	result := make([]*NodeInfo, 0, len(r.nodes))
	for _, node := range r.nodes {
		result = append(result, node)
	}
	return result
}

func (r *RaftNode) RegisterNode(node *NodeInfo) error {
	r.nodesLock.Lock()
	defer r.nodesLock.Unlock()
	
	for i, n := range r.nodes {
		if n.NodeId == node.NodeId {
			node.IsLeader = r.nodes[i].IsLeader
			node.LastLogIndex = r.nodes[i].LastLogIndex
			r.nodes[i] = node
			return nil
		}
	}
	
	r.nodes = append(r.nodes, node)
	return nil
}

func (r *RaftNode) UpdateRoute(keyPrefix, nodeId string) error {
	r.routesLock.Lock()
	defer r.routesLock.Unlock()
	
	r.routes[keyPrefix] = nodeId
	return nil
}

func (r *RaftNode) heartbeatChecker() {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	
	for range ticker.C {
		r.nodesLock.Lock()
		now := time.Now().Unix()
		for _, node := range r.nodes {
			if now-node.LastHeartbeat > 60 {
				node.Alive = false
				log.Printf("Node %s marked as dead (last heartbeat: %ds ago)", node.NodeId, now-node.LastHeartbeat)
			}
		}
		r.nodesLock.Unlock()
	}
}

func (r *RaftNode) leaderMonitor() {
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()
	
	for range ticker.C {
		isLeader := r.IsLeader()
		lastIndex := r.raft.LastIndex()
		
		r.nodesLock.Lock()
		for _, node := range r.nodes {
			if node.NodeId == string(r.raft.LocalID()) {
				node.IsLeader = isLeader
				node.LastLogIndex = lastIndex
				break
			}
		}
		r.nodesLock.Unlock()
	}
}

func join(localAddr, joinAddr string) {
	for i := 0; i < 10; i++ {
		conn, err := net.Dial("tcp", joinAddr)
		if err == nil {
			conn.Close()
			break
		}
		time.Sleep(time.Second)
	}
	
	log.Printf("Attempting to join raft cluster at %s", joinAddr)
}

type fsm struct{}

func (f *fsm) Apply(l *raft.Log) interface{} { return nil }
func (f *fsm) Snapshot() (raft.FSMSnapshot, error) { return nil, nil }
func (f *fsm) Restore(rc raft.RestoreCloser) error { return nil }