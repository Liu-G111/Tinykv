
#include <cstring>
#include <chrono>
#include <algorithm>
#include "core/WriteAheadLog.hpp"

namespace core {

// WALEntry implementation
std::string WALEntry::serialize() const
{
    std::string data;
    
    // 写入类型
    data.push_back(static_cast<char>(type));
    
    // 写入时间戳
    data.append(reinterpret_cast<const char*>(&timestamp), sizeof(uint64_t));
    
    // 写入键大小和键
    uint32_t actual_key_size = key.size();
    data.append(reinterpret_cast<const char*>(&actual_key_size), sizeof(uint32_t));
    data.append(key);
    
    // 写入值大小和值
    uint32_t actual_value_size = value.size();
    data.append(reinterpret_cast<const char*>(&actual_value_size), sizeof(uint32_t));
    data.append(value);
    
    return data;
}

WALEntry WALEntry::deserialize(const std::string &data)
{
    WALEntry entry;
    size_t offset = 0;
    
    // 读取类型
    entry.type = static_cast<WALEntry::Type>(data[offset++]);
    
    // 读取时间戳
    memcpy(&entry.timestamp, data.data() + offset, sizeof(uint64_t));
    offset += sizeof(uint64_t);
    
    // 读取键大小和键
    memcpy(&entry.key_size, data.data() + offset, sizeof(uint32_t));
    offset += sizeof(uint32_t);
    entry.key.assign(data.data() + offset, entry.key_size);
    offset += entry.key_size;
    
    // 读取值大小和值
    memcpy(&entry.value_size, data.data() + offset, sizeof(uint32_t));
    offset += sizeof(uint32_t);
    entry.value.assign(data.data() + offset, entry.value_size);
    
    return entry;
}

// WriteAheadLog implementation
WriteAheadLog::WriteAheadLog(const std::string &file_path)
    : log_file_path_(file_path)
{
    open_for_writeing();
}

WriteAheadLog::~WriteAheadLog()
{
    std::unique_lock<std::shared_mutex> lock(file_mutex_);
    if (log_file_.is_open()) {
        log_file_.close();
    }
    if (read_file_.is_open()) {
        read_file_.close();
    }
}

bool WriteAheadLog::open_for_writeing()
{
    log_file_.open(log_file_path_, std::ios::binary | std::ios::app);
    if (!log_file_.is_open()) {
        return false;
    }
    
    // 获取当前文件大小
    log_file_.seekp(0, std::ios::end);
    file_size_.store(static_cast<size_t>(log_file_.tellp()));
    
    return true;
}

bool WriteAheadLog::open_for_reading()
{
    read_file_.open(log_file_path_, std::ios::binary);
    return read_file_.is_open();
}

// append ： data  = | entry_size | entry_data |
bool WriteAheadLog::append(const WALEntry &entry)
{
    // 先取共享锁（与截断互斥），再串行化写者
    std::shared_lock<std::shared_mutex> file_lock(file_mutex_);
    std::lock_guard<std::mutex> append_lock(append_mutex_);
    
    if (!log_file_.is_open()) {
        if (!open_for_writeing()) {
            return false;
        }
    }
    
    // 序列化条目
    std::string data = entry.serialize();
    
    // 写入条目大小
    uint32_t entry_size = static_cast<uint32_t>(data.size());
    log_file_.write(reinterpret_cast<const char*>(&entry_size), sizeof(uint32_t));
    
    // 写入条目数据
    log_file_.write(data.data(), entry_size);
    
    // 刷新数据到磁盘，确保日志实时更新
    log_file_.flush();
    
    // 两次 write + flush 全部完成后才更新可见计数，
    // 读方法按 file_size() 快照读取，因此不会看到半条记录
    file_size_.store(file_size_.load() + sizeof(uint32_t) + entry_size);

    uint64_t prev = last_sequence_.load();
    while (entry.timestamp > prev &&
           !last_sequence_.compare_exchange_weak(prev, entry.timestamp)) {
    }
    entry_count_.fetch_add(1);
    
    return true;
}

bool WriteAheadLog::append_put(const std::string &key, const std::string &value, uint64_t timestamp)
{
    WALEntry entry(WALEntry::Type::PUT, key, value, timestamp);
    
    return append(entry);
}

bool WriteAheadLog::append_delete(const std::string &key, uint64_t timestamp)
{
    WALEntry entry(WALEntry::Type::DELETE, key, "", timestamp);
    
    return append(entry);
}

std::vector<WALEntry> WriteAheadLog::recover()
{
    std::vector<WALEntry> entries;
    ReadGuard guard(this);
    std::shared_lock<std::shared_mutex> file_lock(file_mutex_);
    
    if (!open_for_reading()) {
        return entries;
    }
    
    // 读取所有日志条目
    while (true) {
        // 读取条目大小
        uint32_t entry_size = 0;
        if (!read_file_.read(reinterpret_cast<char*>(&entry_size), sizeof(uint32_t))) {
            break;
        }
        
        // 读取条目数据
        std::string entry_data;
        entry_data.resize(entry_size);
        if (!read_file_.read(&entry_data[0], entry_size)) {
            break;
        }
        
        // 反序列化条目
        entries.push_back(WALEntry::deserialize(entry_data));
    }
    
    read_file_.close();
    return entries;
}

bool WriteAheadLog::clear()
{
    // 等待所有读者结束后独占文件
    std::unique_lock<std::shared_mutex> file_lock(file_mutex_);
    
    // 关闭文件
    if (log_file_.is_open()) {
        log_file_.close();
    }
    
    // 重新创建空文件
    log_file_.open(log_file_path_, std::ios::binary | std::ios::trunc);
    if (!log_file_.is_open()) {
        return false;
    }
    
    // 更新计数
    file_size_.store(0);
    last_sequence_.store(0);
    entry_count_.store(0);
    
    return true;
}

bool WriteAheadLog::TryClear()
{
    // 在 state_mutex_ 下检查读者数并完成截断，避免 TOCTOU
    std::lock_guard<std::mutex> state_lock(state_mutex_);
    if (active_readers_ > 0) {
        // 有复制线程/快照正在扫描：直接跳过本次截断，不等待
        return false;
    }
    
    std::unique_lock<std::shared_mutex> file_lock(file_mutex_);
    
    if (log_file_.is_open()) {
        log_file_.close();
    }
    log_file_.open(log_file_path_, std::ios::binary | std::ios::trunc);
    if (!log_file_.is_open()) {
        return false;
    }
    
    file_size_.store(0);
    last_sequence_.store(0);
    entry_count_.store(0);
    
    return true;
}

void WriteAheadLog::reset()
{
    std::lock_guard<std::mutex> state_lock(state_mutex_);
    std::unique_lock<std::shared_mutex> file_lock(file_mutex_);
    
    if (log_file_.is_open()) {
        log_file_.close();
    }
    if (read_file_.is_open()) {
        read_file_.close();
    }
    
    log_file_.open(log_file_path_, std::ios::binary | std::ios::trunc);
    file_size_.store(0);
    last_sequence_.store(0);
    entry_count_.store(0);
}

void WriteAheadLog::flush()
{
    std::shared_lock<std::shared_mutex> file_lock(file_mutex_);
    
    if (log_file_.is_open()) {
        log_file_.flush();
    }
}

std::vector<WALEntry> WriteAheadLog::GetEntriesFromOffset(size_t offset)
{
    std::vector<WALEntry> entries;
    ReadGuard guard(this);
    std::shared_lock<std::shared_mutex> file_lock(file_mutex_);
    
    size_t end_offset = file_size_.load();
    if (offset >= end_offset) {
        return entries;
    }
    
    std::ifstream file(log_file_path_, std::ios::binary);
    if (!file.is_open()) {
        return entries;
    }
    
    file.seekg(static_cast<std::streamoff>(offset), std::ios::beg);
    if (!file.good()) {
        return entries;
    }
    
    size_t pos = offset;
    while (pos < end_offset) {
        uint32_t entry_size = 0;
        if (pos + sizeof(uint32_t) > end_offset) {
            break;
        }
        if (!file.read(reinterpret_cast<char*>(&entry_size), sizeof(uint32_t))) {
            break;
        }
        pos += sizeof(uint32_t);
        
        if (pos + entry_size > end_offset) {
            break;
        }
        std::string entry_data;
        entry_data.resize(entry_size);
        if (!file.read(&entry_data[0], entry_size)) {
            break;
        }
        pos += entry_size;
        
        entries.push_back(WALEntry::deserialize(entry_data));
    }
    
    return entries;
}

std::vector<WALEntry> WriteAheadLog::GetEntriesFromTimestamp(uint64_t timestamp)
{
    // 语义：保留时间戳严格大于 timestamp 的条目
    std::vector<WALEntry> all = GetEntriesFromSequence(timestamp + 1);
    return all;
}

std::vector<WALEntry> WriteAheadLog::GetEntriesFromSequence(uint64_t next_seq)
{
    std::vector<WALEntry> entries;
    ReadGuard guard(this);
    std::shared_lock<std::shared_mutex> file_lock(file_mutex_);

    // 快照可读范围：append 完成后才会推进 file_size_，
    // 因此这里不会读到写了一半的条目
    const size_t end_offset = file_size_.load();
    if (end_offset == 0) {
        return entries;
    }

    std::ifstream file(log_file_path_, std::ios::binary);
    if (!file.is_open()) {
        return entries;
    }

    size_t pos = 0;
    while (pos < end_offset) {
        uint32_t entry_size = 0;
        if (pos + sizeof(uint32_t) > end_offset) {
            break;
        }
        if (!file.read(reinterpret_cast<char*>(&entry_size), sizeof(uint32_t))) {
            break;
        }
        pos += sizeof(uint32_t);

        if (pos + entry_size > end_offset) {
            break;
        }
        std::string entry_data;
        entry_data.resize(entry_size);
        if (!file.read(&entry_data[0], entry_size)) {
            break;
        }
        pos += entry_size;

        WALEntry entry = WALEntry::deserialize(entry_data);
        if (entry.timestamp >= next_seq) {
            entries.push_back(std::move(entry));
        }
    }

    return entries;
}

}  // namespace core
