#pragma once

#include <string>
#include <vector>
#include <fstream>
#include <mutex>

namespace core
{
    // WAL日志条目
    struct WALEntry
    {
        enum class Type
        {
            PUT = 0,
            DELETE = 1
        };

        Type type;
        std::string key;
        std::string value; // 对于DELETE操作，value可以为空

        uint64_t timestamp;
        uint32_t key_size;
        uint32_t value_size;

        WALEntry() = default;

        WALEntry(Type type, const std::string &key, const std::string &value, uint64_t timestamp)
            : type(type), key(key), value(value), timestamp(timestamp),
              key_size(key.size()), value_size(value.size()) {}

        // 序列化日志条目
        std::string serialize() const;
        // 反序列化日志条目
        static WALEntry deserialize(const std::string &data);
    };

    // WAL日志管理器
    class WriteAheadLog
    {
    private:
        std::string log_file_path_;
        std::ofstream log_file_;
        std::ifstream read_file_;
        std::mutex mutex_;
        size_t file_size_;

        // 打开文件
        bool open_for_writeing();
        bool open_for_reading();

    public:
        WriteAheadLog(const std::string &file_path);
        ~WriteAheadLog();

        // 写入日志条目
        bool append(const WALEntry &entry);
        bool append_put(const std::string &key, const std::string &value, uint64_t timestamp);
        bool append_delete(const std::string &key, uint64_t timestamp);

        // 读取并恢复所有日志条目
        std::vector<WALEntry> recover();

        // 清空日志文件（MemTable刷盘后调用）
        bool clear();
        
        // 获取当前日志文件大小
        size_t file_size() const { return file_size_; }

        // 强制刷新到磁盘
        void flush();

        // 复制相关方法
        size_t GetCurrentOffset() const { return file_size_; }
        std::vector<WALEntry> GetEntriesFromOffset(size_t offset);
        std::vector<WALEntry> GetEntriesFromTimestamp(uint64_t timestamp);

        // 返回 timestamp >= next_seq 的条目（next_seq 为"下一条需要发送的序列号"）
        std::vector<WALEntry> GetEntriesFromSequence(uint64_t next_seq);
    };
} // namespace core