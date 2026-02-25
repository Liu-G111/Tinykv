
# LSM Tree RESP 协议实现

## 1. 概述

本目录包含基于Redis RESP（REdis Serialization Protocol）协议的实现，用于LSM树存储引擎的客户端-服务器通信。RESP是一种高效、简单、可读性强的序列化协议，支持多种数据类型，适合高并发网络通信。

## 2. 核心组件

### 2.1 请求处理

#### 请求类型

| 请求类型 | 别名 | 功能 | 参数 |
|---------|------|------|------|
| SET | PUT | 设置键值对 | `SET key value` |
| GET | - | 获取键对应的值 | `GET key` |
| DEL | REMOVE | 删除键 | `DEL key` |
| SCAN | - | 范围查询 | `SCAN start_key end_key [count]` |

#### 请求结构

- **类型**：`Request`类
- **主要成员**：
  - `type_`：请求类型
  - `args_`：参数列表
  - `key_`：操作的键
  - `value_`：设置的值
  - `start_key_`：扫描起始键
  - `end_key_`：扫描结束键
  - `count_`：扫描计数

### 2.2 响应处理

#### 响应状态

| 状态 | 描述 |
|------|------|
| OK | 请求成功 |
| ERROR | 请求错误 |
| NOT_FOUND | 键不存在 |
| INVALID_REQUEST | 无效请求格式 |
| SERVER_ERROR | 服务器内部错误 |

#### 响应格式

| 类型 | 格式 | 示例 |
|------|------|------|
| 状态响应 | `+OK\r\n` | `+OK\r\n` |
| 错误响应 | `-ERR message\r\n` | `-ERR Invalid command\r\n` |
| 值响应 | `$len\r\nvalue\r\n` | `$5\r\nvalue\r\n` |
| 空值响应 | `$-1\r\n` | `$-1\r\n` |
| 数组响应 | `*count\r\n$keylen\r\nkey\r\n$valuelen\r\nvalue\r\n...` | `*4\r\n$3\r\nkey\r\n$5\r\nvalue\r\n$4\r\nkey2\r\n$6\r\nvalue2\r\n` |

#### 响应结构

- **类型**：`Response`类
- **主要成员**：
  - `status_`：响应状态
  - `message_`：响应消息
  - `value_`：返回的值
  - `scan_results_`：扫描结果列表
  - `has_more_`：是否有更多结果

### 2.3 协议解析器

#### 功能

- 解析RESP格式的请求
- 序列化响应为RESP格式
- 支持流式解析（处理不完整请求）
- 支持多种RESP数据类型

#### 解析能力

| 数据类型 | 格式 | 支持 |
|---------|------|------|
| 数组 | `*count\r\n...` | ✅ |
| 字符串 | `$len\r\nvalue\r\n` | ✅ |
| 整数 | `:value\r\n` | ✅ |
| 状态 | `+status\r\n` | ✅ |
| 错误 | `-error\r\n` | ✅ |

## 3. 使用示例

### 3.1 解析请求

```cpp
#include "protocol/Parser.hpp"
#include "protocol/Request.hpp"

// 创建解析器
protocol::Parser parser;

// 追加数据
parser.AppendData("*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nvalue\r\n");

// 解析请求
protocol::Request request;
if (parser.ParseRequest(request)) {
    // 处理请求
    if (request.GetType() == protocol::RequestType::SET) {
        const std::string& key = request.GetKey();
        const std::string& value = request.GetValue();
        // 调用LSM树API
    }
    
    // 清理已解析数据
    parser.RemoveParsedData();
}
```

### 3.2 序列化响应

```cpp
#include "protocol/Parser.hpp"
#include "protocol/Response.hpp"

// 创建响应
protocol::Response response;
response.SetStatus(protocol::ResponseStatus::OK);
response.SetValue("value");

// 序列化响应
protocol::Parser parser;
std::string resp_str = parser.SerializeResponse(response);
// resp_str: "$5\r\nvalue\r\n"

// 发送响应
// send(socket, resp_str.data(), resp_str.size(), 0);
```

### 3.3 处理扫描结果

```cpp
#include "protocol/Response.hpp"

// 创建响应
protocol::Response response;
response.SetStatus(protocol::ResponseStatus::OK);

// 添加扫描结果
response.AddScanResult("key1", "value1");
response.AddScanResult("key2", "value2");

// 序列化响应
// *4\r\n$4\r\nkey1\r\n$6\r\nvalue1\r\n$4\r\nkey2\r\n$6\r\nvalue2\r\n"
```

## 4. 设计特点

### 4.1 模块化设计

- 清晰的分离请求、响应和解析器
- 易于扩展和维护
- 松耦合的组件设计

### 4.2 类型安全

- 使用枚举类表示请求类型和响应状态
- 强类型的参数处理
- 避免运行时类型错误

### 4.3 高效实现

- 基于字符串流的解析和序列化
- 避免不必要的内存分配
- 支持流式处理，减少内存占用

### 4.4 良好的错误处理

- 详细的错误状态
- 完善的边界检查
- 清晰的错误信息

## 5. 技术规格

### 5.1 支持的协议版本

- RESP 2.0

### 5.2 字符编码

- UTF-8

### 5.3 数据类型支持

- 字符串键值对
- 范围查询结果

### 5.4 性能特性

- 解析速度：O(n)，n为请求大小
- 序列化速度：O(n)，n为响应大小
- 内存使用：低内存占用，适合高并发场景

## 6. 扩展与定制

### 6.1 添加新的请求类型

1. 在 `RequestType` 枚举中添加新类型
2. 在 `StringToRequestType` 函数中添加类型映射
3. 在 `Request::SetArgs` 中添加参数处理逻辑
4. 在应用层添加相应的处理逻辑

### 6.2 定制响应格式

- 修改 `Response::ToRESP` 方法
- 添加新的响应类型支持
- 调整序列化逻辑

## 7. 测试建议

### 7.1 单元测试

- 测试各种请求类型的解析
- 测试各种响应格式的序列化
- 测试边界情况和错误处理

### 7.2 集成测试

- 与LSM树引擎集成测试
- 测试高并发场景
- 测试网络通信中的协议解析

### 7.3 性能测试

- 测试解析和序列化的性能
- 测试内存使用情况
- 测试在高负载下的表现

## 8. 与Redis RESP的兼容性

本实现与Redis RESP协议兼容，但有以下限制：

- 仅支持LSM树相关的命令
- 不支持Redis特有的复杂数据类型（如列表、哈希等）
- 不支持事务和管道命令

## 9. 复制相关命令

### 9.1 复制命令列表

| 请求类型 | 功能 | 参数 | 用途 |
|---------|------|------|------|
| REPLICA | 复制操作 | `REPLICA <subcommand> [args]` | 主从复制控制 |
| SNAPSHOT | 快照操作 | `SNAPSHOT <subcommand> [args]` | 快照传输和管理 |
| WAL_SYNC | WAL同步 | `WAL_SYNC <offset> [entries]` | WAL条目同步 |
| HEARTBEAT | 心跳检测 | `HEARTBEAT [offset]` | 主从连接检测 |
| INFO | 服务器信息 | `INFO [section]` | 包含复制状态信息 |

### 9.2 复制命令详情

#### 9.2.1 REPLICA命令
- **子命令**：
  - `STATUS`：获取复制状态
  - `SYNC`：开始同步
  - `STOP`：停止复制
- **使用场景**：
  - 从节点请求主节点开始复制
  - 检查复制状态

#### 9.2.2 SNAPSHOT命令
- **子命令**：
  - `REQUEST`：请求快照
  - `SEND`：发送快照
  - `LOAD`：加载快照
- **使用场景**：
  - 全量同步时从节点请求主节点发送快照
  - 主节点向从节点传输快照
  - 从节点加载接收到的快照

#### 9.2.3 WAL_SYNC命令
- **参数**：
  - `offset`：WAL偏移量
  - `entries`：WAL条目数据
- **使用场景**：
  - 主节点向从节点传输WAL条目
  - 从节点接收并应用WAL条目

#### 9.2.4 HEARTBEAT命令
- **参数**：
  - `offset`：当前WAL偏移量（可选）
- **使用场景**：
  - 主从节点定期发送心跳，检测连接状态
  - 携带WAL偏移量，用于同步状态检查

#### 9.2.5 INFO命令扩展
- **复制状态信息**：
  - `role`：节点角色（master/slave）
  - `master_host`：主节点主机
  - `master_port`：主节点端口
  - `master_link_status`：主从连接状态
  - `master_last_io_seconds_ago`：上次IO时间
  - `slave_repl_offset`：从节点复制偏移量
  - `master_repl_offset`：主节点复制偏移量
  - `repl_backlog_active`：复制积压缓冲区状态
  - `repl_backlog_size`：复制积压缓冲区大小
  - `repl_backlog_first_byte_offset`：复制积压缓冲区起始偏移量
  - `repl_backlog_histlen`：复制积压缓冲区历史长度

### 9.3 复制协议流程

#### 9.3.1 全量同步流程
1. 从节点发送 `SNAPSHOT REQUEST` 命令
2. 主节点响应 `SNAPSHOT SEND` 命令，传输快照数据
3. 从节点接收快照并发送 `SNAPSHOT LOAD` 命令
4. 从节点加载快照完成后，发送 `WAL_SYNC` 命令请求增量同步

#### 9.3.2 增量同步流程
1. 主节点处理写操作，生成WAL条目
2. 主节点发送 `WAL_SYNC` 命令，包含新的WAL条目
3. 从节点接收并应用WAL条目
4. 主从节点定期发送 `HEARTBEAT` 命令，维护连接状态

### 9.4 复制命令处理
- **命令解析**：在 `commondParse.hpp` 中添加复制命令解析方法
- **命令执行**：在 `commondParse.cpp` 中实现复制命令的执行逻辑
- **异步处理**：复制命令支持异步执行，提高性能

## 10. 总结

本RESP协议实现为LSM树存储引擎提供了高效、可靠的客户端-服务器通信机制。其模块化设计、类型安全、高效实现和良好的错误处理使其适合高并发场景。通过本实现，LSM树存储引擎可以方便地与各种客户端进行通信，支持基本的键值操作和范围查询。

复制相关命令的扩展进一步增强了系统的可靠性和可用性，通过主从复制机制，确保数据的安全性和服务的连续性。复制协议的设计遵循了高效、可靠的原则，支持全量同步和增量同步，能够适应各种网络环境和系统负载情况。