echo "Starting KV Store cluster..."

New-Item -ItemType Directory -Force -Path "./data"

echo "Starting Control Plane (Leader)..."
cd go
Start-Process go -ArgumentList "run cmd/main.go -listen :50053 -raft-addr :8080 -data-dir ../data/control1 -leader" -NoNewWindow -PassThru
cd ..

Start-Sleep -Seconds 2

echo "Starting Storage Node 1..."
cd rust
Start-Process cargo -ArgumentList "run -- node1 localhost:50051 localhost:50053" -NoNewWindow -PassThru
Start-Sleep -Seconds 1

echo "Starting Storage Node 2..."
Start-Process cargo -ArgumentList "run -- node2 localhost:50052 localhost:50053" -NoNewWindow -PassThru
Start-Sleep -Seconds 1

echo "Starting Storage Node 3..."
Start-Process cargo -ArgumentList "run -- node3 localhost:50054 localhost:50053" -NoNewWindow -PassThru
Start-Sleep -Seconds 1

echo "Starting Proxy Server..."
cd ../cpp/build
Start-Process .\kv-proxy.exe -ArgumentList "0.0.0.0:6379 localhost:50053" -NoNewWindow -PassThru

echo "All services started."
echo "Use redis-cli to connect: redis-cli -h localhost -p 6379"