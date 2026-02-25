# TinyKV

TinyKV 是一个基于 LSM 树的轻量级键值存储数据库，支持 RESP 协议（Redis Serialization Protocol），提供高性能的键值存储服务。

## 项目介绍

TinyKV 是一个用 C++ 实现的键值存储数据库，具有以下特点：

- **高性能**：基于 LSM 树（Log-Structured Merge Tree）实现，提供高效的读写性能
- **支持 RESP 协议**：兼容 Redis 客户端，可以使用 Redis 客户端与服务器通信
- **事件驱动**：采用 Reactor 模式处理网络 I/O，提高并发处理能力
- **异步处理**：支持协程异步执行，进一步提升性能
- **可配置**：通过配置文件调整服务器参数

## 架构设计

TinyKV 采用分层架构设计，主要包括以下几个部分：

1. **网络层**：基于 Reactor 模式实现，包括 MainReactor 和 SubReactor
   - MainReactor：负责接受新的客户端连接
   - SubReactor：负责处理客户端的请求和响应

2. **协议层**：实现 RESP 协议的解析和序列化
   - Parser：解析客户端发送的 RESP 格式请求
   - Request：表示客户端的请求
   - Response：表示服务器的响应
   - CommandProcessor：处理客户端命令，与存储引擎交互

3. **存储层**：基于 LSM 树实现的存储引擎
   - Memtable：内存中的有序表，用于接收写操作
   - SSTable：磁盘上的有序表，用于持久化数据
   - BloomFilter：用于加速查找
   - WriteAheadLog：用于数据恢复

4. **工具层**：提供各种工具类和辅助功能
   - Coroutine：协程实现，用于异步处理
   - AsyncIO：异步 I/O 操作
   - parseConfig：配置文件解析

## 核心功能

### 存储引擎功能
- **SET**：设置键值对
- **GET**：获取键对应的值
- **DEL**：删除键值对
- **SCAN**：扫描范围内的键值对

### 服务器功能
- **PING**：测试服务器是否响应
- **INFO**：获取服务器信息

### 主从复制功能
- **全量同步**：主节点生成一致性快照，传输给从节点
- **增量同步**：主节点实时将WAL条目传输给从节点
- **故障恢复**：从节点断开连接后自动重连
- **复制状态监控**：通过INFO命令查看复制状态

## 目录结构

```
tinykv/
├── bin/              # 可执行文件目录
├── build/            # 构建目录
├── example/          # 示例代码
│   ├── LSMTreeTest.cpp   # LSM 树测试
│   ├── client_main.cpp   # 客户端主程序
│   └── server_main.cpp   # 服务器主程序
├── include/          # 头文件目录
│   ├── Reactors/     # Reactor 相关头文件
│   ├── client/       # 客户端相关头文件
│   ├── core/         # 核心存储引擎头文件
│   ├── protocol/     # 协议相关头文件
│   ├── server/       # 服务器相关头文件
│   └── utils/        # 工具类头文件
├── src/              # 源文件目录
│   ├── Reactors/     # Reactor 相关源文件
│   ├── client/       # 客户端相关源文件
│   ├── core/         # 核心存储引擎源文件
│   ├── protocol/     # 协议相关源文件
│   ├── server/       # 服务器相关源文件
│   └── utils/        # 工具类源文件
├── CMakeLists.txt    # CMake 配置文件
└── lsmConfig.conf    # 服务器配置文件
```

## 编译和安装

### 环境要求
- C++20 或更高版本
- CMake 3.10 或更高版本
- pthread 库

### 编译步骤

1. **创建构建目录**
   ```bash
   mkdir -p build
   cd build
   ```

2. **配置项目**
   ```bash
   cmake ..
   ```

3. **编译项目**
   ```bash
   make
   ```

4. **运行测试**
   ```bash
   make test
   ```

## 使用方法

### 启动服务器

```bash
./bin/servertest [config_file]
```

其中，`config_file` 是配置文件路径，默认为 `lsmConfig.conf`。

### 配置文件说明

配置文件 `lsmConfig.conf` 包含以下参数：

#### 服务器配置
- `port`：服务器监听端口，默认 7069
- `sub_reactor_count`：子 Reactor 数量，默认使用 CPU 核心数

#### 存储引擎配置
- `memtable_max_size`：Memtable 最大大小，默认 64MB
- `level0_max_tables`：Level 0 最大 SSTable 数量，默认 4
- `level_base_size`：每层基础大小，默认 1MB
- `level_multiplier`：每层大小倍增系数，默认 10
- `max_levels`：最大层级数，默认 3
- `data_dir`：数据目录，默认 ./lsm_data
- `enable_wal`：是否启用 WAL，默认 true
- `block_size`：SSTable 块大小，默认 4KB
- `write_buffer_size`：写缓冲区大小，默认 4MB
- `sstable_size_limit`：SSTable 大小限制，默认 2MB

#### 主从复制配置
- `node_role`：节点角色 (master/slave)，默认 master
- `master_address`：主节点地址 (当角色为 slave 时需要)
- `master_port`：主节点端口 (当角色为 slave 时需要)
- `replica_timeout`：复制超时时间 (毫秒)，默认 5000
- `heartbeat_interval`：心跳间隔 (毫秒)，默认 1000
- `replica_factor`：复制因子 (主节点最大从节点数)，默认 3

### 客户端使用

TinyKV 提供了两种客户端使用方式：

1. **使用 TinyKV 客户端**
   ```bash
   ./bin/client [host] [port]
   ```

   例如：
   ```bash
   ./bin/client 127.0.0.1 7069
   ```

   客户端支持以下命令：
   - `SET key value`：设置键值对
   - `GET key`：获取键对应的值
   - `DEL key`：删除键值对
   - `SCAN start end`：扫描范围内的键值对
   - `PING`：测试服务器是否响应
   - `INFO`：获取服务器信息
   - `EXIT`：退出客户端

2. **使用 Redis 客户端**
   由于 TinyKV 支持 RESP 协议，可以使用 Redis 客户端与服务器通信：
   ```bash
   redis-cli -h 127.0.0.1 -p 7069
   ```

### 主从模式使用

#### 1. 配置文件设置

##### 1.1 主节点配置
在 `lsmConfig.conf` 文件中设置：
```conf
# 复制配置
node_role=master
port=7069
# 复制因子 (主节点最大从节点数)
replica_factor=3
# 复制超时时间 (毫秒)
replica_timeout=5000
# 心跳间隔 (毫秒)
heartbeat_interval=1000
```

##### 1.2 从节点配置
创建 `lsmConfig_slave.conf` 文件：
```conf
# 复制配置
node_role=slave
port=7070  # 从节点使用不同端口
# 主节点地址
master_address=127.0.0.1
# 主节点端口
master_port=7069
# 复制超时时间 (毫秒)
replica_timeout=5000
# 心跳间隔 (毫秒)
heartbeat_interval=1000
```

#### 2. 启动节点

##### 2.1 启动主节点
```bash
./bin/server lsmConfig.conf
```

主节点启动成功后会显示：
```
Server initialized successfully
Listening on port 7069...
[Replication] Master replication started
```

##### 2.2 启动从节点
```bash
./bin/server lsmConfig_slave.conf
```

从节点启动成功后会显示：
```
Server initialized successfully
Listening on port 7070...
[Replication] Slave replication started
[Replication] Connecting to master 127.0.0.1:7069
[Replication] Connected to master 127.0.0.1:7069
[Replication] Requesting snapshot from master
[Replication] Snapshot received and loaded
```

#### 3. 验证主从复制

##### 3.1 在主节点上执行写操作
```bash
redis-cli -h 127.0.0.1 -p 7069 set key value
```

##### 3.2 在从节点上验证数据同步
```bash
redis-cli -h 127.0.0.1 -p 7070 get key
```

如果复制正常，从节点会返回 `value`。

## 测试

### 运行 LSM 树测试

```bash
./bin/lsmtest
```

### 运行服务器测试

```bash
./bin/servertest
```

### 运行客户端测试

```bash
./bin/client localhost 7069
```

## 技术栈

- **C++20**：使用现代 C++ 特性
- **CMake**：构建系统
- **LSM 树**：存储引擎
- **RESP 协议**：客户端-服务器通信协议
- **Reactor 模式**：网络 I/O 处理
- **协程**：异步处理

## 总结

TinyKV 是一个轻量级的键值存储数据库，具有以下优点：

- **高性能**：基于 LSM 树和事件驱动设计，提供高效的读写性能
- **兼容性**：支持 RESP 协议，可以使用 Redis 客户端
- **可扩展性**：模块化设计，易于扩展功能
- **可配置**：通过配置文件调整服务器参数

TinyKV 适用于需要高性能键值存储的场景，如缓存、会话存储等。

## 性能测试

### 测试环境

- **CPU**: Intel Core i7-11700K
- **内存**: 16GB
- **磁盘**: NVMe SSD
- **操作系统**: Ubuntu 22.04 LTS
- **测试工具**: redis-benchmark

### 测试结果

#### 1. 小数据测试（100字节）

| 命令 | QPS | p50延迟(ms) |
|------|-----|------------|
| SET  | 53,418 | 0.503 |
| GET  | 50,709 | 0.495 |

#### 2. 大数据测试（10KB）

| 命令 | QPS | p50延迟(ms) |
|------|-----|------------|
| SET  | 15,978  | 3.119 |
| GET  | 43,522 | 0.583 |

#### 3. 高并发测试（SET命令，不同客户端数量）

| 客户端数量 | QPS | p50延迟(ms) |
|-----------|-----|------------|
| 10        | 48,483 | 0.143 |
| 50        | 52,316 | 0.503 |
| 100       | 52,520 | 0.967 |
| 200       | 51,525 | 1.919 |
| 500       | 50,981 | 4.887 |



## 未来计划

- 支持更多 Redis 命令
- 实现集群功能
- 增加数据备份和恢复机制
- 优化存储引擎性能
- 增加更多配置选项
