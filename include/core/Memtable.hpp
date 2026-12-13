#pragma once

#include <string>
#include <vector>
#include <memory>
#include <mutex>
#include <optional>

namespace core
{

    // 键值对结构体
    struct Entry
    {
        std::string key;
        std::string value;
        uint64_t timestamp; // 用于版本控制
        bool is_deleted;    // 标记是否为删除操作 墓碑标记

        Entry() = default;  

        Entry(const std::string &k, const std::string &v, uint64_t ts, bool del = false)
            : key(k), value(v), timestamp(ts), is_deleted(del) {}

        bool operator<(const Entry &other) const
        {
            if (key != other.key)
            {
                return key < other.key;
            }
            // 相同key时，时间戳大的在前面（新的在前面）
            return timestamp > other.timestamp;
        }
    };

    // 跳表节点
    template <typename T>
    struct SkipListNode
    {
        T value;
        std::vector<std::shared_ptr<SkipListNode<T>>> forward; // 多级指针
        int level;                                             // 节点所在层数

        SkipListNode(const T &val, int lvl)
            : value(val), level(lvl)
        {
            forward.resize(lvl + 1, nullptr);
        }
    };

    // 跳表实现的MemTable
    class SkipListMemTable
    {
    private:
        std::shared_ptr<SkipListNode<Entry>> head_; // 头节点
        int max_level_;                             // 最大层数
        int current_level_;                         // 当前层数
        size_t size_;
        size_t mem_usage_;
        mutable std::mutex mutex_; // 线程安全锁

        int RandomLevel(); // 生成随机层数
    public:
        SkipListMemTable(int max_level = 16);
        ~SkipListMemTable();

        // 插入或更新键值对
        bool put(const std::string &key, const std::string &value, uint64_t timestamp);

        // 删除键值对（使用墓碑标记）
        bool remove(const std::string &key, uint64_t timestamp);

        // 获取键对应的条目（包括删除条目）
        std::optional<Entry> get_entry(const std::string &key) const;

        // 获取键对应的值（如果存在且未被删除）
        std::optional<std::string> get(const std::string &key) const;

        // 扫描键值对范围（返回所有未被删除的键值对）
        std::vector<Entry> scan(const std::string &start_key, const std::string &end_key) const;
        
        // 扫描键值对范围（返回所有键值对，包括已删除的）
        std::vector<Entry> scan_all(const std::string &start_key, const std::string &end_key) const;

        // 返回当前MemTable中的键值对数量
        size_t size() const { return size_; }

        // 返回当前MemTable占用的内存大小（字节数）
        size_t MemoryUsage() const { return mem_usage_; }

        bool empty() const { return size_ == 0; }

        // 清空MemTable
        void clear();
    };

    // MemTable 轮转单元：一次 switch_memtable 产生一个 rotation
    // id 单调递增，供刷盘线程按 FIFO 回收
    struct MemTableRotation
    {
        uint64_t id = 0;
        // 轮转时的只读条目快照。用 shared_ptr 共享同一份数据：immutable 列表、
        // 刷盘线程、快照捕获都只拷指针，不再各复制一份整表（32MB 表拷一次要 10ms+）。
        std::shared_ptr<const std::vector<Entry>> entries;

        // entries 未设置时也安全（视为空）
        const std::vector<Entry> &items() const;
        size_t size() const { return items().size(); }
        bool empty() const { return items().empty(); }
    };

    // MemTable管理器
    class MemTableManager
    {
    private:
        std::unique_ptr<SkipListMemTable> memtable_;          // 当前活跃的MemTable
        std::vector<MemTableRotation> immutable_memtables_;   // 不可变MemTable列表（FIFO）
        mutable std::mutex mutex_;                            // 线程安全锁
        size_t max_size_;                                     // 最大MemTable大小阈值
        uint64_t next_rotation_id_ = 1;                       // 下一个轮转 id

    public:
        MemTableManager(size_t max_size = 64 * 1024 * 1024); // 默认64MB
        ~MemTableManager() = default;

        // 插入或更新键值对
        bool Put(const std::string &key, const std::string &value, uint64_t timestamp);

        // 删除键值对
        bool Remove(const std::string &key, uint64_t timestamp);

        // 获取键对应的值（如果存在且未被删除）
        std::optional<std::string> Get(const std::string &key) const;

        // 扫描键值对范围（返回所有未被删除的键值对）
        std::vector<Entry> scan(const std::string &start_key, const std::string &end_key) const;

        // 检查是否需要刷新当前MemTable
        bool should_flush() const;

        // 切换到新的MemTable（创建新的active，返回旧的轮转单元，它同时进入 immutable 列表）
        MemTableRotation switch_memtable();

        // 返回当前活跃MemTable大小
        size_t active_memtable_size() const;

        // 移除已刷盘的不可变MemTable（按 rotation id）
        void remove_immutable_memtable(uint64_t id);

        // 返回不可变MemTable数量
        size_t immutable_memtable_count() const;

        // 是否存在待刷盘的不可变MemTable
        bool has_immutable() const;

        // 最旧的轮转单元副本（FIFO），无则返回 nullopt
        std::optional<MemTableRotation> oldest_immutable() const;

        // 所有不可变MemTable条目的副本（快照捕获使用）
        std::vector<Entry> immutable_entries() const;

        // 检查键是否被删除
        bool IsDeleted(const std::string &key) const
        {
            std::lock_guard<std::mutex> lock(mutex_);

            // 首先检查活跃MemTable中的条目（包括删除条目）
            auto active_entry = memtable_->get_entry(key);
            if (active_entry.has_value())
            {
                return active_entry->is_deleted;
            }

            // 检查不可变MemTable，找到最新版本的条目
            std::optional<Entry> latest_entry;

            for (const auto &immutable : immutable_memtables_)
            {
                for (const auto &entry : immutable.items())
                {
                    if (entry.key == key)
                    {
                        if (!latest_entry.has_value() || entry.timestamp > latest_entry->timestamp)
                        {
                            latest_entry = entry;
                        }
                    }
                }
            }

            if (latest_entry.has_value())
            {
                return latest_entry.value().is_deleted;
            }

            return false;
        }

        size_t size() const
        {
            std::lock_guard<std::mutex> lock(mutex_);
            return memtable_->size();
        }
    };
}
