#pragma once

#include <vector>
#include <memory>
#include <string>
#include <map>
#include <atomic>
#include <thread>
#include <condition_variable>

#include "core/Memtable.hpp"
#include "core/SSTable.hpp"
#include "core/WriteAheadLog.hpp"

#include "core/ReplicationManager.hpp"

namespace core
{
    class ReplicationManager; // 前向声明
    class LSMtree;            // 前向声明

    struct LSMTreeConfig{
        size_t memtable_max_size = 64 * 1024 * 1024; // 64MB
        size_t level0_max_tables = 4;                // L0最大SSTable数量
        size_t level_base_size = 1 * 1024 * 1024;   // 1MB
        int level_multiplier = 10;                   // 每层大小倍数
        int max_levels = 7;                          // 最大层级
        std::string data_dir = "./lsm_data";         // 数据目录
        bool enable_wal = "true";                      // 是否启用WAL
        size_t block_size = 4096;                    // SSTable块大小
        size_t write_buffer_size = 4 * 1024 * 1024;  // 写缓冲区大小
        size_t sstable_size_limit = 2 * 1024 * 1024; // SSTable大小限制 (2MB)
    };

    // LSM树状态
    enum class LSMstate
    {
        RUNNING,      // 运行中
        FLUSHING,     // 刷盘中
        COMPACTING,   // 压缩中
        CLOSING,       // 关闭中
        CLOSED        // 已关闭
    };


    // 快照捕获中的一个 SSTable 引用
    struct CapturedTable
    {
        int level = 0;
        std::shared_ptr<SSTable> table;
    };

    // 快照捕获结果：只能在内存中活着的这段时间里保证文件与 WAL 区间可用。
    // move-only；析构时自动 EndSnapshot（释放 WAL pin），异常路径也不会漏。
    struct SnapshotCapture
    {
        uint64_t sequence = 0;                    // S：快照包含 ts < S 的写入
        uint64_t wal_pin = 0;                     // WAL 保留区间 id
        std::vector<CapturedTable> tables;        // 各层 SSTable 的 shared_ptr
        std::vector<Entry> memtable_entries;      // 未刷盘条目（active 轮转 + immutable）
        LSMtree *owner = nullptr;                 // 释放 pin 时需要

        SnapshotCapture() = default;
        SnapshotCapture(const SnapshotCapture &) = delete;
        SnapshotCapture &operator=(const SnapshotCapture &) = delete;
        SnapshotCapture(SnapshotCapture &&other) noexcept;
        SnapshotCapture &operator=(SnapshotCapture &&other) noexcept;
        ~SnapshotCapture();
    };

    // LSM树主类
    class LSMtree
    {
    private:
        // 核心组件
        std::shared_ptr<MemTableManager> memtable_manager_;
        std::shared_ptr<WriteAheadLog> wal_;
        std::vector<std::shared_ptr<SSTableManager>> sstable_levels_;
        std::shared_ptr<core::ReplicationManager> replication_manager_; // 复制管理器

        // 配置和状态
        LSMTreeConfig config_;
        std::atomic<LSMstate> state_;
        std::atomic<uint64_t> sequence_num_; // 序列号（用于时间戳）

        // 后台线程
        std::thread flush_thread_;  // 后台刷盘线程
        std::thread compaction_thread_; // 后台压缩线程
        std::atomic<bool> stop_background_thread_;

        // 同步原语
        std::mutex operation_mutex_;
        std::condition_variable flush_cv_; // 刷盘条件变量
        std::condition_variable compaction_cv_; // 压缩条件变量

    private:
        bool init_data_directory();     // 初始化数据目录
        bool load_existing_sstables();  // 加载已有的SSTable
        bool recover_from_wal();        // 从WAL恢复数据

        void flush_background_task(); // 后台刷盘任务
        void compaction_background_task(); // 后台压缩任务

        // 刷盘MemTable到SSTable（两段式：无锁建表 + 短锁安装）
        // rotation 必须来自 MemTableManager 的 immutable 列表；安装后按 id 移除
        bool flush_memtable(const MemTableRotation &rotation, uint64_t *out_max_ts = nullptr);

        // 排空所有 immutable MemTable（每个 rotation 一张 L0 表）
        void drain_immutable_memtables();

        // 合并压缩
        bool compact_level(int level);
        std::vector<std::shared_ptr<SSTable>> compact_tables(const std::vector<std::shared_ptr<SSTable>> &input_tables, int target_level);

        // 生成SSTable文件名
        std::string generate_sstable_filename(int level, uint64_t timestamp);

        std::atomic<uint64_t> last_file_ts_{0}; // 已分配的最大文件时间戳

        // 是否有压缩正在进行（含锁外的合并阶段）。受 operation_mutex_ 保护地置位/清零，
        // 读取可无锁。用于对外观测，并防止同一时刻出现两个压缩。
        std::atomic<bool> compaction_active_{false};

        // WAL 保留区间（pin）：pin id -> 必须保留的最小 ts
        // 必须在 wal_pin_mutex_ 下访问
        std::mutex wal_pin_mutex_;
        std::map<uint64_t, uint64_t> wal_pins_;
        uint64_t next_pin_id_ = 1;
        // 已进入已安装 SSTable 的最大 ts；-1 表示还没有任何数据落盘
        std::atomic<int64_t> flushed_through_{-1};

    public:
        // LSMtree(const std::string &config_file);

        LSMtree(const LSMTreeConfig &config);
        ~LSMtree();

        // 设置复制管理器
        void SetReplicationManager(const std::shared_ptr<core::ReplicationManager> &replication_manager);

        bool open();

        bool close();

        // 插入或更新键值对
        bool Put(const std::string &key, const std::string &value);

        // 删除键值对
        bool Remove(const std::string &key);

        // 获取键对应的值
        std::optional<std::string> Get(const std::string &key);

        // 范围扫描
        std::vector<std::pair<std::string, std::string>> Scan(const std::string &start_key, const std::string &end_key);

        // 手动触发刷盘和压缩
        void trigger_flush();
        void trigger_compaction();

        // 获取统计信息
        struct Statistics
        {
            size_t memtable_size;
            size_t memtable_entries;
            size_t immutable_memtables;
            std::vector<size_t> level_sizes;
            std::vector<size_t> level_tables;
            uint64_t sequence_number;
        };

        Statistics get_statistics() const;

        // 配置
        const LSMTreeConfig &config() const { return config_; }

        // 分配一个严格递增的 SSTable 文件时间戳（同一时钟 tick 内也不会重复）
        uint64_t next_file_timestamp();

        // 下一条待分配的序列号（快照点语义：快照包含 ts < next_sequence 的写入）
        uint64_t next_sequence() const { return sequence_num_.load(); }

        // WAL 保留区间：seq 是必须保留的最小 ts（含）
        uint64_t PinWAL(uint64_t seq);
        void UpdateWALPin(uint64_t pin, uint64_t seq);
        void UnpinWAL(uint64_t pin);

        // 原子地判断并截断 WAL：只有"全部落盘"且"无 pin 需要"时才清空
        bool TryTruncateWAL();

        // 状态
        LSMstate state() const { return state_; }
        bool is_running() const { return state_ == LSMstate::RUNNING; }
        // 压缩是否正在进行。压缩期间 state_ 仍是 RUNNING（写路径不受影响），
        // 所以用独立标志而不是 state_。
        bool is_compacting() const { return compaction_active_.load(); }

        // 复制相关
        std::shared_ptr<WriteAheadLog> GetWAL() const { return wal_; }

        // 快照捕获：只在内存里做一次短临界区，不碰磁盘
        // 返回空表示 LSMtree 不在 RUNNING 状态
        std::optional<SnapshotCapture> BeginSnapshot();

        // 释放快照 pin（幂等）：正常路径由 SnapshotCapture 析构调用
        void EndSnapshot(SnapshotCapture &capture);

        bool CreateSnapshot(const std::string &snapshot_path);  // 创建快照
        bool LoadSnapshot(const std::string &snapshot_path);    // 从快照加载数据
        // 从快照加载并返回快照点序列号（从库用来对齐增量位点）
        bool LoadSnapshot(const std::string &snapshot_path, uint64_t *out_sequence);

        // 快照物化辅助（备份接口与测试使用）
        bool WriteSnapshotMetadata(const std::string &dir, uint64_t sequence);
        bool WriteMemTableDump(const std::string &dir, const std::vector<Entry> &entries);
        bool ReadSnapshotSequence(const std::string &dir, uint64_t *out_sequence);

        // 应用一条复制来的 WAL 条目：保留主库时间戳，不重新分配
        bool ApplyReplicatedEntry(const WALEntry &entry);
    };
}