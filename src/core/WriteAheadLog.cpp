
#include <cstring>
#include <chrono>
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
    : log_file_path_(file_path),
      file_size_(0)
{
    open_for_writeing();
}

WriteAheadLog::~WriteAheadLog()
{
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
    file_size_ = log_file_.tellp();
    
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
    std::lock_guard<std::mutex> lock(mutex_);
    
    if (!log_file_.is_open()) {
        if (!open_for_writeing()) {
            return false;
        }
    }
    
    // 序列化条目
    std::string data = entry.serialize();
    
    // 写入条目大小
    uint32_t entry_size = data.size();
    log_file_.write(reinterpret_cast<const char*>(&entry_size), sizeof(uint32_t));
    
    // 写入条目数据
    log_file_.write(data.data(), entry_size);
    
    // 刷新数据到磁盘，确保日志实时更新
    log_file_.flush();
    
    // 更新文件大小
    file_size_ += sizeof(uint32_t) + entry_size;
    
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
    std::lock_guard<std::mutex> lock(mutex_);
    
    // 关闭文件
    if (log_file_.is_open()) {
        log_file_.close();
    }
    
    // 重新创建空文件
    log_file_.open(log_file_path_, std::ios::binary | std::ios::trunc);
    if (!log_file_.is_open()) {
        return false;
    }
    
    // 更新文件大小
    file_size_ = 0;
    
    return true;
}

void WriteAheadLog::flush()
{
    std::lock_guard<std::mutex> lock(mutex_);
    
    if (log_file_.is_open()) {
        log_file_.flush();
    }
}

std::vector<WALEntry> WriteAheadLog::GetEntriesFromOffset(size_t offset)
{
    std::vector<WALEntry> entries;
    std::ifstream file(log_file_path_, std::ios::binary);
    
    if (!file.is_open()) {
        return entries;
    }
    
    // 定位到指定偏移量
    file.seekg(offset, std::ios::beg);
    if (!file.good()) {
        return entries;
    }
    
    // 读取从偏移量开始的所有日志条目
    while (true) {
        // 读取条目大小
        uint32_t entry_size = 0;
        if (!file.read(reinterpret_cast<char*>(&entry_size), sizeof(uint32_t))) {
            break;
        }
        
        // 读取条目数据
        std::string entry_data;
        entry_data.resize(entry_size);
        if (!file.read(&entry_data[0], entry_size)) {
            break;
        }
        
        // 反序列化条目
        entries.push_back(WALEntry::deserialize(entry_data));
    }
    
    file.close();
    return entries;
}

std::vector<WALEntry> WriteAheadLog::GetEntriesFromTimestamp(uint64_t timestamp)
{
    std::vector<WALEntry> entries;
    std::ifstream file(log_file_path_, std::ios::binary);
    
    if (!file.is_open()) {
        return entries;
    }
    
    // 读取所有日志条目
    while (true) {
        // 读取条目大小
        uint32_t entry_size = 0;
        if (!file.read(reinterpret_cast<char*>(&entry_size), sizeof(uint32_t))) {
            break;
        }
        
        // 读取条目数据
        std::string entry_data;
        entry_data.resize(entry_size);
        if (!file.read(&entry_data[0], entry_size)) {
            break;
        }
        
        // 反序列化条目
        WALEntry entry = WALEntry::deserialize(entry_data);
        
        // 只添加时间戳大于指定时间戳的条目
        if (entry.timestamp > timestamp) {
            entries.push_back(entry);
        }
    }
    
    file.close();
    return entries;
}

std::vector<WALEntry> WriteAheadLog::GetEntriesFromSequence(uint64_t next_seq)
{
    std::vector<WALEntry> entries;
    std::ifstream file(log_file_path_, std::ios::binary);

    if (!file.is_open()) {
        return entries;
    }

    while (true) {
        uint32_t entry_size = 0;
        if (!file.read(reinterpret_cast<char*>(&entry_size), sizeof(uint32_t))) {
            break;
        }

        std::string entry_data;
        entry_data.resize(entry_size);
        if (!file.read(&entry_data[0], entry_size)) {
            break;
        }

        WALEntry entry = WALEntry::deserialize(entry_data);
        if (entry.timestamp >= next_seq) {
            entries.push_back(std::move(entry));
        }
    }

    file.close();
    return entries;
}

}  // namespace core
