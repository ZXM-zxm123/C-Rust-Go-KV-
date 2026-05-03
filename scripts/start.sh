#!/bin/bash

echo "Starting KV Store cluster..."

mkdir -p ./data

echo "Starting Control Plane (Leader)..."
cd go && go run cmd/main.go -listen ":50053" -raft-addr ":8080" -data-dir "../data/control1" -leader &
CONTROL_PID=$!
sleep 2

echo "Starting Storage Node 1..."
cd ../rust && cargo run -- node1 localhost:50051 localhost:50053 &
STORAGE1_PID=$!
sleep 1

echo "Starting Storage Node 2..."
cargo run -- node2 localhost:50052 localhost:50053 &
STORAGE2_PID=$!
sleep 1

echo "Starting Storage Node 3..."
cargo run -- node3 localhost:50054 localhost:50053 &
STORAGE3_PID=$!
sleep 1

echo "Starting Proxy Server..."
cd ../cpp/build && ./kv-proxy 0.0.0.0:6379 localhost:50053 &
PROXY_PID=$!

echo "All services started:"
echo "Control Plane: PID $CONTROL_PID"
echo "Storage Node 1: PID $STORAGE1_PID"
echo "Storage Node 2: PID $STORAGE2_PID"
echo "Storage Node 3: PID $STORAGE3_PID"
echo "Proxy Server: PID $PROXY_PID"
echo ""
echo "Use redis-cli to connect: redis-cli -h localhost -p 6379"
echo ""
echo "To stop all services: kill $CONTROL_PID $STORAGE1_PID $STORAGE2_PID $STORAGE3_PID $PROXY_PID"

wait