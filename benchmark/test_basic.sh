#!/bin/bash
# test_basic.sh

HOST="127.0.0.1"
PORT=7069

echo "=== LSM KV Store Basic Benchmark ==="
echo "Server: $HOST:$PORT"
echo

# 1. 小数据测试（100字节）
echo "1. Small data (100 bytes):"
redis-benchmark -h $HOST -p $PORT \
  -c 50 \
  -n 100000 \
  -d 100 \
  -t set,get \
  -q

echo
# 2. 大数据测试（10KB）
echo "2. Large data (10KB):"
redis-benchmark -h $HOST -p $PORT \
  -c 50 \
  -n 50000 \
  -d 10240 \
  -t set,get \
  -q

echo
# 3. 高并发测试
echo "3. High concurrency:"
for clients in 10 50 100 200 500; do
    echo "  Clients: $clients"
    redis-benchmark -h $HOST -p $PORT \
      -c $clients \
      -n 50000 \
      -t set \
      -q
done

echo
