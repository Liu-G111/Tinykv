#pragma once

#include <string>
#include <vector>
#include <memory>
#include <mutex>
#include <atomic>
#include <thread>
#include <condition_variable>
#include <unordered_map>

#include "core/ReplicationConfig.hpp"
#include "core/LSMtree.hpp"
#include "core/WriteAheadLog.hpp"

namespace core
{
    class LSMtree; // 前向声明

    // 从节点状态
    enum class SlaveState
    {
        CONNECTING,    // 连接中
        SYNCING,       // 同步中
        RUNNING,       // 运行中
        DISCONNECTED   // 断开连接
    };

    // 从节点信息
    struct SlaveInfo
    {
        std::string address;       // 从节点地址
        uint16_t port;             // 从节点端口
        int fd;                    // 网络连接文件描述符
        SlaveState state;          // 从节点状态
        uint64_t replication_offset; // 复制位点
        std::chrono::steady_clock::time_point last_heartbeat; // 最后一次心跳时间

        SlaveInfo() : port(0), fd(-1), state(SlaveState::DISCONNECTED), replication_offset(0) {}
        SlaveInfo(const std::string &addr, uint16_t p, int f) 
            : address(addr), port(p), fd(f), state(SlaveState::CONNECTING), replication_offset(0) {}
    };

    // 复制管理器
    class ReplicationManager
    {
    private:
        ReplicationConfig config_;            // 复制配置
        std::shared_ptr<core::LSMtree> storage_;     // LSM树实例
        std::shared_ptr<core::WriteAheadLog> wal_;   // WAL实例

        // 从节点相关
        std::vector<SlaveInfo> slaves_;        // 从节点列表
        mutable std::mutex slaves_mutex_;              // 从节点列表锁
        std::thread replication_thread_;       // 复制线程
        std::atomic<bool> running_;            // 是否运行中

        // 主节点相关
        int master_fd_;                        // 主节点连接文件描述符
        std::string master_address_;           // 主节点地址
        uint16_t master_port_;                 // 主节点端口
        std::atomic<bool> connected_to_master_; // 是否已连接到主节点
        std::thread slave_thread_;             // 从节点线程
        uint64_t replication_offset_;          // 从节点复制位点

    private:
        // 主节点方法
        void MasterLoop();                     // 主节点复制循环
        void HandleSlaveConnection(int fd, const std::string &addr, uint16_t port); // 处理从节点连接
        void SendSnapshot(int fd, const std::string &addr, uint16_t port); // 发送快照
        void ReplicateWALEntries();            // 复制WAL条目
        void SendHeartbeat();                  // 发送心跳

        // 从节点方法
        void SlaveLoop();                      // 从节点复制循环
        bool ConnectToMaster();                // 连接到主节点
        void RequestSnapshot();                // 请求快照
        void ReceiveWALEntries();              // 接收WAL条目
        void ReplayWALEntry(const WALEntry &entry); // 重放WAL条目

        // 网络工具方法
        bool SendData(int fd, const std::string &data); // 发送数据
        bool ReceiveData(int fd, std::string &data); // 接收数据
        void CloseConnection(int fd);           // 关闭连接

    public:
        ReplicationManager(const ReplicationConfig &config, const std::shared_ptr<core::LSMtree> &storage);
        ~ReplicationManager();

        // 启动复制
        bool Start();

        // 停止复制
        void Stop();

        // 处理复制命令
        bool HandleReplicationCommand(const std::string &command, const std::string &data, std::string &response, int fd, const std::string &addr, uint16_t port);

        // 获取复制状态
        std::string GetReplicationStatus() const;



        // 检查是否为主节点
        bool IsMaster() const { return config_.node_role == "master"; }

        // 检查是否为从节点
        bool IsSlave() const { return config_.node_role == "slave"; }

        // 检查复制是否健康
        bool IsReplicationHealthy() const;
    };
}
