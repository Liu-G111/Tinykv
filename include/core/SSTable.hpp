#pragma once

#include <string>
#include <vector>
#include <map>
#include <memory>
#include <fstream>
#include <optional>
#include <mutex>
#include "core/Memtable.hpp"

namespace core
{
    // SSTable的元数据
    struct SSTableMetadata
    {
        uint64_t min_key;     // 最小键
        uint64_t max_key;     // 最大键
        uint64_t entry_count; // 键值对数量
        uint64_t data_start;  // 数据区起始位置
        uint64_t data_end;    // 数据区结束位置
        uint64_t index_start; // 索引区起始位置
        uint64_t index_end;   // 索引区结束位置
        uint32_t version;     // 版本号
        uint64_t timestamp;   // 创建时间戳
        uint64_t footer_offset; // 页脚偏移量
    };

    // SSTable块（用于稀疏索引）
    struct DataBlock
    {
        std::string first_key; // 块的第一个键
        std::string last_key;  // 块最后一个键

        uint64_t offset; // 数据偏移量
        uint32_t size;   // 块大小
    };

    // SSTable文件格式：
    // [Header]
    // [Data Blocks]
    // [Index Blocks]
    // [Footer (Metadata)]

    // SSTable（Sorted String Table）
    class SSTable
    {
    private:
        std::string file_path_;
        SSTableMetadata metadata_;
        std::map<std::string, DataBlock> index_blocks_; // 稀疏索引块
        std::vector<std::string> bloom_filter_;         // 简单布隆过滤器实现
        mutable std::mutex mutex_;
        bool owned_ = false; // 是否由本对象负责删除文件（最后一个引用释放时删除）

        //
        bool load_metadata();
        bool load_index_blocks();
        bool build_bloom_filter();

    public:
        SSTable(const std::string &file_path);
        ~SSTable();

        // 从MemTable创建SSTable
        static std::shared_ptr<SSTable> Create_from_MemTable(const std::string &file_path, const std::vector<Entry> &entries, int level);

        // 从文件加载
        bool load();

        // 文件所有权：为 true 时，最后一个 shared_ptr 析构会删除文件
        void set_owned(bool owned) { owned_ = owned; }
        bool owned() const { return owned_; }

        // 查找键对应的值
        std::optional<std::string> get(const std::string &key) const;

        // 范围扫描
        std::vector<Entry> scan(const std::string &start_key, const std::string &end_key) const;
        // 范围扫描（可选择包含删除标记）
        std::vector<Entry> scan(const std::string &start_key, const std::string &end_key, bool include_deleted) const;

        // 检查键是否可能存在（使用布隆过滤器）
        bool might_contain(const std::string &key) const;

        // 获取元数据
        const SSTableMetadata &metadata() const { return metadata_; }

        // 获取文件路径
        const std::string &file_path() const { return file_path_; }

        // 获取键范围
        std::pair<std::string, std::string> key_range() const;

        // 获取文件大小
        size_t file_size() const;
    };

    // SSTable管理器（管理一个层级的所有SSTable）
    class SSTableManager
    {
    private:
        int level_; // 层级号
        std::vector<std::shared_ptr<SSTable>> sstables_;
        size_t total_size_;
        size_t max_size_; // 该层级的最大允许大小
        mutable std::mutex mutex_;

    public:
        SSTableManager(int level, size_t max_size);
        ~SSTableManager() = default;

        // 添加新的SSTable
        void add_sstable(const std::shared_ptr<SSTable> &sstable);

        // 移除SSTable
        void remove_sstable(const std::shared_ptr<SSTable> &sstable);

        // 查找键对应的值
        std::optional<std::string> get(const std::string &key) const;
        
        // 范围扫描
        std::vector<Entry> scan(const std::string &start_key, const std::string &end_key) const;

        // 获取需要合并的表（根据重叠的键范围）
        std::vector<std::shared_ptr<SSTable>> get_merge_for_compaction(const std::string &start_key, const std::string &end_key) const;

        // 统计信息
        size_t total_size() const
        {
            return total_size_;
        }
        size_t sstable_count() const { return sstables_.size(); }
        bool should_compact() const;

        // 获取该层级所有SSTable
        const std::vector<std::shared_ptr<SSTable>> &sstables() const { return sstables_; }

        // 加锁复制当前层级的 SSTable 列表（供快照捕获使用，避免持锁做 IO）
        std::vector<std::shared_ptr<SSTable>> snapshot_tables() const;


        // 清空所有SSTable
        void clear();
    };

}