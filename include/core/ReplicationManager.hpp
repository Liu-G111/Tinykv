#pragma once

#include <string>
#include <vector>
#include <memory>
#include <mutex>
#include <atomic>
#include <thread>
#include <condition_variable>
#include <deque>
#include <chrono>

#include "core/ReplicationConfig.hpp"
#include "core/LSMtree.hpp"
#include "core/WriteAheadLog.hpp"

namespace core
{
    class LSMtree; // 前向声明

    // 循环发送整块数据（处理部分发送 + EWOULDBLOCK 等待），返回是否全部发送成功
    bool send_all_fd(int fd, const std::string &data);

    // 从节点状态
    enum class SlaveState
    {
        CONNECTING,    // 连接中
        SYNCING,       // 正在接收快照（传输中不检查超时）
        WAIT_ACK,      // 快照已发完，等待从库落盘确认
        RUNNING,       // 运行中（增量同步）
        DISCONNECTED   // 断开连接
    };

    // 从节点信息（由 slaves_mutex_ 保护状态字段，io_mutex 保护 fd 上的 IO）
    struct SlaveInfo
    {
        std::string address;       // 从节点地址
        uint16_t port = 0;         // 从节点端口
        int fd = -1;               // 网络连接文件描述符
        SlaveState state = SlaveState::DISCONNECTED;
        uint64_t next_sequence = 0;   // 下一条需要发送的序列号
        uint64_t wal_pin = 0;         // 该从库持有（或快照持有）的 WAL pin
        std::chrono::steady_clock::time_point last_heartbeat;
        std::chrono::steady_clock::time_point snapshot_deadline;
        std::mutex io_mutex;       // 保护 fd 上的发送/关闭
        bool closed = false;

        SlaveInfo() = default;
        SlaveInfo(const std::string &addr, uint16_t p, int f)
            : address(addr), port(p), fd(f), state(SlaveState::CONNECTING) {}
    };
    using SlavePtr = std::shared_ptr<SlaveInfo>;

    // 接收结果：区分"暂时没有数据"和"连接已断开"
    enum class RecvStatus
    {
        Ok,
        Timeout,
        Closed
    };

    // 复制管理器
    class ReplicationManager
    {
    private:
        ReplicationConfig config_;                   // 复制配置
        std::shared_ptr<core::LSMtree> storage_;     // LSM树实例
        std::shared_ptr<core::WriteAheadLog> wal_;   // WAL实例

        // ---- 主节点 ----
        std::vector<SlavePtr> slaves_;               // 从节点列表
        mutable std::mutex slaves_mutex_;            // 只保护列表与状态字段，绝不持它做 IO
        std::thread replication_thread_;             // 增量同步线程
        std::thread snapshot_thread_;                // 快照发送线程（单线程串行）
        std::deque<SlavePtr> snapshot_queue_;
        std::mutex snapshot_mutex_;
        std::condition_variable snapshot_cv_;
        std::atomic<bool> running_;                  // 是否运行中

        // ---- 从节点 ----
        int master_fd_ = -1;                         // 主节点连接
        std::string master_address_;
        uint16_t master_port_ = 0;
        std::atomic<bool> connected_to_master_;
        std::thread slave_thread_;
        uint64_t replication_offset_ = 0;            // 下一条期望的序列号
        std::string recv_buffer_;                    // 主→从方向的分帧缓冲

    private:
        // 主节点方法
        void MasterLoop();
        void SnapshotWorkerLoop();
        void HandleSlaveConnection(int fd, const std::string &addr, uint16_t port);
        void CloseSlave(const SlavePtr &slave);
        bool SendFileToSlave(const SlavePtr &slave, const std::string &relative_path, const std::string &file_path);
        void ReplicateWALEntries();
        void SendHeartbeat();

        // 从节点方法
        void SlaveLoop();
        bool ConnectToMaster();
        bool RequestSnapshot();
        RecvStatus ReceiveWALEntries();
        void ReplayWALEntry(const WALEntry &entry);
        void SendSlaveHeartbeat();

        // 分帧读取（主→从方向）
        RecvStatus FillBuffer();
        RecvStatus ReceiveLine(std::string &line);
        RecvStatus ReceiveBytes(size_t count, std::string &out);
        void ResetReceiveState();

    public:
        ReplicationManager(const ReplicationConfig &config, const std::shared_ptr<core::LSMtree> &storage);
        ~ReplicationManager();

        bool Start();
        void Stop();

        // 主节点：处理从库命令（在 Reactor 线程上调用，不能做长耗时 IO）
        bool HandleReplicationCommand(const std::string &command, const std::string &data, std::string &response, int fd, const std::string &addr, uint16_t port);

        // 主节点：从库确认快照已落盘
        bool HandleSnapshotAck(int fd);

        // 主节点：该 fd 是否属于某个从库连接
        bool OwnsFd(int fd) const;

        // 主节点：关闭从库连接（在 io_mutex 下关闭 fd）
        void CloseSlaveConnection(int fd);

        // 发送整块数据（转发 send_all_fd）
        bool SendAll(int fd, const std::string &data);
        bool SendAllToSlave(const SlavePtr &slave, const std::string &data);

        std::string GetReplicationStatus() const;

        bool IsMaster() const { return config_.node_role == "master"; }
        bool IsSlave() const { return config_.node_role == "slave"; }

        bool IsReplicationHealthy() const;
    };
}
