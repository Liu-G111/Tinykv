
#include <algorithm>
#include <filesystem>
#include <cstring>
#include <iostream>
#include "core/SSTable.hpp"
#include "core/BloomFilter.hpp"

namespace core {

// SSTable implementation
SSTable::SSTable(const std::string &file_path)
    : file_path_(file_path)
{
}

SSTable::~SSTable()
{
    // 文件生命周期由最后一个 shared_ptr 拥有者决定。
    // 删除失败只记录日志，不抛异常（析构中抛异常会 terminate）。
    if (owned_)
    {
        std::error_code ec;
        std::filesystem::remove(file_path_, ec);
        if (ec)
        {
            std::cerr << "[SSTable] Failed to remove " << file_path_ << ": " << ec.message() << std::endl;
        }
    }
}

bool SSTable::load_metadata()
{
    std::ifstream file(file_path_, std::ios::binary);
    if (!file.is_open()) {
        return false;
    }
    
    // 读取文件末尾的元数据
    file.seekg(-static_cast<int64_t>(sizeof(SSTableMetadata)), std::ios::end);
    file.read(reinterpret_cast<char*>(&metadata_), sizeof(SSTableMetadata));
    
    file.close();
    return true;
}

bool SSTable::load_index_blocks()
{
    std::ifstream file(file_path_, std::ios::binary);
    if (!file.is_open()) {
        return false;
    }
    
    // 定位到索引块开始位置
    file.seekg(metadata_.index_start);
    
    // 读取索引块数量
    uint32_t index_count = 0;
    file.read(reinterpret_cast<char*>(&index_count), sizeof(uint32_t));
    
    // 读取每个索引块
    for (uint32_t i = 0; i < index_count; ++i) {
        DataBlock block;
        
        // 读取第一个键
        uint32_t key_len = 0;
        file.read(reinterpret_cast<char*>(&key_len), sizeof(uint32_t));
        block.first_key.resize(key_len);
        file.read(&block.first_key[0], key_len);
        
        // 读取最后一个键
        uint32_t last_key_len = 0;
        file.read(reinterpret_cast<char*>(&last_key_len), sizeof(uint32_t));
        block.last_key.resize(last_key_len);
        file.read(&block.last_key[0], last_key_len);
        
        // 读取偏移量和大小
        file.read(reinterpret_cast<char*>(&block.offset), sizeof(uint64_t));
        file.read(reinterpret_cast<char*>(&block.size), sizeof(uint32_t));
        
        // 添加到索引块映射
        index_blocks_[block.first_key] = block;
    }
    
    file.close();
    return true;
}

bool SSTable::build_bloom_filter()
{
    // 简单实现，实际应该从文件中读取
    return true;
}

bool SSTable::load()
{
    std::lock_guard<std::mutex> lock(mutex_);
    
    // 加载元数据
    if (!load_metadata()) {
        return false;
    }
    
    // 加载索引块
    if (!load_index_blocks()) {
        return false;
    }
    
    // 构建布隆过滤器
    if (!build_bloom_filter()) {
        return false;
    }
    
    return true;
}

std::shared_ptr<SSTable> SSTable::Create_from_MemTable(const std::string &file_path, const std::vector<Entry> &entries, int level)
{
    if (entries.empty()) {
        return nullptr;
    }
    
    // 创建输出文件
    std::ofstream file(file_path, std::ios::binary | std::ios::trunc);
    if (!file.is_open()) {
        return nullptr;
    }
    
    // 计算元数据
    SSTableMetadata metadata;
    metadata.min_key = 0; // 简化实现
    metadata.max_key = 0; // 简化实现
    metadata.entry_count = entries.size();
    metadata.data_start = 0;
    
    // 使用条目中的最大时间戳作为SSTable的时间戳
    metadata.timestamp = 0;
    for (const auto &entry : entries) {
        if (entry.timestamp > metadata.timestamp) {
            metadata.timestamp = entry.timestamp;
        }
    }
    metadata.version = 1;
    
    // 写入数据块
    metadata.data_start = file.tellp();
    for (const auto &entry : entries) {
        // 写入键长度
        uint32_t key_len = entry.key.size();
        file.write(reinterpret_cast<const char*>(&key_len), sizeof(uint32_t));
        // 写入键
        file.write(entry.key.data(), key_len);
        // 写入值长度
        uint32_t value_len = entry.value.size();
        file.write(reinterpret_cast<const char*>(&value_len), sizeof(uint32_t));
        // 写入值
        file.write(entry.value.data(), value_len);
        // 写入时间戳
        file.write(reinterpret_cast<const char*>(&entry.timestamp), sizeof(uint64_t));
        // 写入删除标记
        file.write(reinterpret_cast<const char*>(&entry.is_deleted), sizeof(bool));
    }
    metadata.data_end = file.tellp();
    
    // 写入索引块
    metadata.index_start = file.tellp();
    uint32_t index_count = 1; // 简化实现，只有一个索引块
    file.write(reinterpret_cast<const char*>(&index_count), sizeof(uint32_t));
    
    // 写入索引条目
    DataBlock block;
    block.first_key = entries.front().key;
    block.last_key = entries.back().key;
    block.offset = metadata.data_start;
    block.size = metadata.data_end - metadata.data_start;
    
    // 写入第一个键
    uint32_t key_len = block.first_key.size();
    file.write(reinterpret_cast<const char*>(&key_len), sizeof(uint32_t));
    file.write(block.first_key.data(), key_len);
    // 写入最后一个键
    key_len = block.last_key.size();
    file.write(reinterpret_cast<const char*>(&key_len), sizeof(uint32_t));
    file.write(block.last_key.data(), key_len);
    // 写入偏移量和大小
    file.write(reinterpret_cast<const char*>(&block.offset), sizeof(uint64_t));
    file.write(reinterpret_cast<const char*>(&block.size), sizeof(uint32_t));
    
    metadata.index_end = file.tellp();
    
    // 写入布隆过滤器
    BloomFilter filter;
    for (const auto &entry : entries) {
        filter.add(entry.key);
    }
    // 简化实现，实际应该序列化过滤器
    
    // 写入元数据
    metadata.footer_offset = file.tellp();
    file.write(reinterpret_cast<const char*>(&metadata), sizeof(SSTableMetadata));
    
    file.close();
    
    // 创建SSTable对象并返回
    auto sstable = std::make_shared<SSTable>(file_path);
    sstable->metadata_ = metadata;
    sstable->index_blocks_[block.first_key] = block;
    sstable->set_owned(true);

    return sstable;
}

std::optional<std::string> SSTable::get(const std::string &key) const
{
    std::lock_guard<std::mutex> lock(mutex_);
    
    // 检查键范围
    if (index_blocks_.empty()) {
        return std::nullopt;
    }
    
    // 查找可能包含该键的数据块
    DataBlock target_block;
    bool found_block = false;
    
    // 输出调试信息
    // std::cerr << "SSTable::get: Looking for key: " << key << std::endl;
    // std::cerr << "SSTable::get: Number of index blocks: " << index_blocks_.size() << std::endl;
    
    for (const auto &[first_key, block] : index_blocks_) {
        // std::cerr << "SSTable::get: Checking index block: first_key=" << block.first_key 
                  //<< ", last_key=" << block.last_key 
                  //<< ", offset=" << block.offset 
                  //<< ", size=" << block.size << std::endl;
        
        if (key >= block.first_key && key <= block.last_key) {
            target_block = block;
            found_block = true;
            // std::cerr << "SSTable::get: Found target block!" << std::endl;
            break;
        }
    }
    
    if (!found_block) {
        // std::cerr << "SSTable::get: No data block found for key: " << key << std::endl;
        return std::nullopt;
    }
    
    // 打开文件并读取数据块
    std::ifstream file(file_path_, std::ios::binary);
    if (!file.is_open()) {
        // std::cerr << "SSTable::get: Failed to open file: " << file_path_ << std::endl;
        return std::nullopt;
    }
    
    // 定位到数据块
    file.seekg(target_block.offset);
    // std::cerr << "SSTable::get: Reading data from offset: " << target_block.offset 
              // << " (size: " << target_block.size << ")" << std::endl;
    
    // 读取数据块中的所有条目
    while (file.tellg() < target_block.offset + target_block.size) {
        Entry entry;
        
        // 读取键长度
        uint32_t key_len = 0;
        if (!file.read(reinterpret_cast<char*>(&key_len), sizeof(uint32_t))) {
            // std::cerr << "SSTable::get: Failed to read key length" << std::endl;
            break;
        }
        // 读取键
        entry.key.resize(key_len);
        if (!file.read(&entry.key[0], key_len)) {
            // std::cerr << "SSTable::get: Failed to read key" << std::endl;
            break;
        }
        // 读取值长度
        uint32_t value_len = 0;
        if (!file.read(reinterpret_cast<char*>(&value_len), sizeof(uint32_t))) {
            // std::cerr << "SSTable::get: Failed to read value length" << std::endl;
            break;
        }
        // 读取值
        entry.value.resize(value_len);
        if (!file.read(&entry.value[0], value_len)) {
            // std::cerr << "SSTable::get: Failed to read value" << std::endl;
            break;
        }
        // 读取时间戳
        if (!file.read(reinterpret_cast<char*>(&entry.timestamp), sizeof(uint64_t))) {
            // std::cerr << "SSTable::get: Failed to read timestamp" << std::endl;
            break;
        }
        // 读取删除标记
        if (!file.read(reinterpret_cast<char*>(&entry.is_deleted), sizeof(bool))) {
            // std::cerr << "SSTable::get: Failed to read deletion marker" << std::endl;
            break;
        }
        
        // 输出调试信息
        // std::cerr << "SSTable::get: Read entry: key=" << entry.key 
                  //<< ", value=" << entry.value 
                  //<< ", timestamp=" << entry.timestamp 
                  //<< ", is_deleted=" << entry.is_deleted << std::endl;
        
        // 检查是否找到目标键
        if (entry.key == key) {
            file.close();
            // std::cerr << "SSTable::get: Found key!" << std::endl;
            if (!entry.is_deleted) {
                return entry.value;
            } else {
                // std::cerr << "SSTable::get: Key is deleted" << std::endl;
                return std::nullopt;
            }
        }
    }
    
    // std::cerr << "SSTable::get: Reached end of data block, key not found" << std::endl;
    
    file.close();
    return std::nullopt;
}

std::vector<Entry> SSTable::scan(const std::string &start_key, const std::string &end_key, bool include_deleted) const
{
    std::lock_guard<std::mutex> lock(mutex_);
    
    std::vector<Entry> result;
    
    bool start_key_is_empty = (start_key == "");
    bool end_key_is_empty = (end_key == "");
    
    // 查找所有可能包含范围内键的数据块
    std::vector<DataBlock> relevant_blocks;
    for (const auto &[_, block] : index_blocks_) {
        bool block_in_range = false;
        if (start_key_is_empty && end_key_is_empty) {
            block_in_range = true;
        } else if (start_key_is_empty) {
            block_in_range = (block.first_key <= end_key);
        } else if (end_key_is_empty) {
            block_in_range = (block.last_key >= start_key);
        } else {
            block_in_range = (block.last_key >= start_key && block.first_key <= end_key);
        }
        
        if (block_in_range) {
            relevant_blocks.push_back(block);
        }
    }
    
    if (relevant_blocks.empty()) {
        return result;
    }
    
    // 打开文件
    std::ifstream file(file_path_, std::ios::binary);
    if (!file.is_open()) {
        return result;
    }
    
    // 遍历所有相关数据块
    for (const auto &block : relevant_blocks) {
        // 定位到数据块
        file.seekg(block.offset);
        
        // 读取数据块中的所有条目
        while (file.tellg() < block.offset + block.size) {
            Entry entry;
            
            // 读取键长度
            uint32_t key_len = 0;
            if (!file.read(reinterpret_cast<char*>(&key_len), sizeof(uint32_t))) break;
            // 读取键
            entry.key.resize(key_len);
            if (!file.read(&entry.key[0], key_len)) break;
            // 读取值长度
            uint32_t value_len = 0;
            if (!file.read(reinterpret_cast<char*>(&value_len), sizeof(uint32_t))) break;
            // 读取值
            entry.value.resize(value_len);
            if (!file.read(&entry.value[0], value_len)) break;
            // 读取时间戳
            if (!file.read(reinterpret_cast<char*>(&entry.timestamp), sizeof(uint64_t))) break;
            // 读取删除标记
            if (!file.read(reinterpret_cast<char*>(&entry.is_deleted), sizeof(bool))) break;
            
            // 检查是否在范围内
            bool entry_in_range = false;
            if (start_key_is_empty && end_key_is_empty) {
                entry_in_range = true;
            } else if (start_key_is_empty) {
                entry_in_range = (entry.key <= end_key);
            } else if (end_key_is_empty) {
                entry_in_range = (entry.key >= start_key);
            } else {
                entry_in_range = (entry.key >= start_key && entry.key <= end_key);
            }
            
            if (entry_in_range) {
                if (include_deleted || !entry.is_deleted) {
                    result.push_back(entry);
                }
            }
        }
    }
    
    file.close();
    
    // 按键和时间戳排序
    std::sort(result.begin(), result.end());
    
    return result;
}

std::vector<Entry> SSTable::scan(const std::string &start_key, const std::string &end_key) const
{
    return scan(start_key, end_key, false);
}

bool SSTable::might_contain(const std::string &key) const
{
    std::lock_guard<std::mutex> lock(mutex_);
    
    // 简化实现，实际应该使用布隆过滤器
    for (const auto &[_, block] : index_blocks_) {
        if (key >= block.first_key && key <= block.last_key) {
            return true;
        }
    }
    
    return false;
}

std::pair<std::string, std::string> SSTable::key_range() const
{
    if (index_blocks_.empty()) {
        return {"", ""};
    }
    
    auto first_block = index_blocks_.begin()->second;
    auto last_block = index_blocks_.rbegin()->second;
    
    return {first_block.first_key, last_block.last_key};
}

size_t SSTable::file_size() const
{
    // 用 error_code 版本：后台刷盘/压缩线程会在 add_sstable / remove_sstable 里调用它，
    // 文件可能已经被并发的 shared_ptr 析构删除（或目录被清理）。抛异常会直接 terminate。
    std::error_code ec;
    const auto size = std::filesystem::file_size(file_path_, ec);
    if (ec)
    {
        return 0;
    }
    return static_cast<size_t>(size);
}

// SSTableManager implementation
SSTableManager::SSTableManager(int level, size_t max_size)
    : level_(level),
      total_size_(0),
      max_size_(max_size)
{
}

void SSTableManager::add_sstable(const std::shared_ptr<SSTable> &sstable)
{
    std::lock_guard<std::mutex> lock(mutex_);

    sstable->set_owned(true); // 交给引用计数管理文件生命周期
    sstables_.push_back(sstable);
    total_size_ += sstable->file_size();
    
    // 按键范围排序（Level 0 不需要排序，因为键范围可能重叠）
    if (level_ > 0) {
        std::sort(sstables_.begin(), sstables_.end(), [](const auto &a, const auto &b) {
            return a->key_range().first < b->key_range().first;
        });
    }
}

void SSTableManager::remove_sstable(const std::shared_ptr<SSTable> &sstable)
{
    std::lock_guard<std::mutex> lock(mutex_);

    auto it = std::find(sstables_.begin(), sstables_.end(), sstable);
    if (it != sstables_.end())
    {
        // 先记账再移除：文件此时一定还存在（本函数持有引用）
        total_size_ -= (*it)->file_size();
        // 只从层级移除，不删文件；文件由最后一个 shared_ptr 析构负责删除，
        // 这样快照/读者持有引用时文件不会消失。
        sstables_.erase(it);
    }
}

std::optional<std::string> SSTableManager::get(const std::string &key) const
{
    std::lock_guard<std::mutex> lock(mutex_);
    
    // 遍历SSTable，从新到旧（Level 0 中后添加的表更新）
    //std::cerr << "SSTableManager::get: Looking for key: " << key << std::endl;
    //std::cerr << "SSTableManager::get: Number of SSTables: " << sstables_.size() << std::endl;
    
    for (auto it = sstables_.rbegin(); it != sstables_.rend(); ++it) {
        const auto &sstable = *it;
        
        //std::cerr << "SSTableManager::get: Checking SSTable: " << sstable->file_path() << std::endl;
        
        // 先检查布隆过滤器
        if (!sstable->might_contain(key)) {
            //std::cerr << "SSTableManager::get: Bloom filter says key not present, skipping" << std::endl;
            continue;
        }
        
        // 查找键
        auto result = sstable->get(key);
        if (result.has_value()) {
            // std::cerr << "SSTableManager::get: Found key in SSTable!" << std::endl;
            return result;
        }
        //std::cerr << "SSTableManager::get: Key not found in this SSTable" << std::endl;
    }
    
    //std::cerr << "SSTableManager::get: Key not found in any SSTable" << std::endl;
    return std::nullopt;
}

std::vector<Entry> SSTableManager::scan(const std::string &start_key, const std::string &end_key) const
{
    std::lock_guard<std::mutex> lock(mutex_);
    
    std::vector<Entry> result;
    
    // 遍历所有SSTable
    for (const auto &sstable : sstables_) {
        auto entries = sstable->scan(start_key, end_key);
        result.insert(result.end(), entries.begin(), entries.end());
    }
    
    // 按键和时间戳排序，去重（保留最新的版本）
    if (!result.empty()) {
        // 排序
        std::sort(result.begin(), result.end());
        
        // 去重
        auto last = std::unique(result.begin(), result.end(), [](const Entry &a, const Entry &b) {
            return a.key == b.key;
        });
        result.erase(last, result.end());
    }
    
    return result;
}

std::vector<std::shared_ptr<SSTable>> SSTableManager::get_merge_for_compaction(const std::string &start_key, const std::string &end_key) const
{
    std::lock_guard<std::mutex> lock(mutex_);
    
    std::vector<std::shared_ptr<SSTable>> result;
    
    for (const auto &sstable : sstables_) {
        auto [sstable_start, sstable_end] = sstable->key_range();
        if (sstable_end >= start_key && sstable_start <= end_key) {
            result.push_back(sstable);
        }
    }
    
    return result;
}

bool SSTableManager::should_compact() const
{
    return total_size_ > max_size_;
}

std::vector<std::shared_ptr<SSTable>> SSTableManager::snapshot_tables() const
{
    std::lock_guard<std::mutex> lock(mutex_);
    return sstables_;
}

void SSTableManager::clear()
{
    std::lock_guard<std::mutex> lock(mutex_);

    // 只清空层级；文件由各 SSTable 的最后引用析构时删除，
    // 因此仍持有引用的快照/读者不会读到已删除的文件。
    sstables_.clear();
    total_size_ = 0;
}

}  // namespace core
