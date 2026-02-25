#pragma once

#include <string>

namespace core
{
    // 复制配置
    struct ReplicationConfig
    {
        std::string node_role = "master";       // 节点角色 (master/slave)
        std::string master_address = "127.0.0.1"; // 主节点地址
        uint16_t master_port = 7069;              // 主节点端口
        int replica_timeout = 5000;               // 复制超时时间 (毫秒)
        int heartbeat_interval = 1000;            // 心跳间隔 (毫秒)
        int replica_factor = 3;                   // 复制因子
    };
}
