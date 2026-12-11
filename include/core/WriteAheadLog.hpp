#pragma once

#include <string>
#include <vector>
#include <fstream>
#include <mutex>
#include <shared_mutex>
#include <atomic>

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
    //
    // 并发模型：读写分离
    //  - append() 与所有读方法取 file_mutex_ 的共享锁，clear()/reset() 取独占锁，
    //    因此复制线程扫描大 WAL 时写路径仍可继续 append（只在 append_mutex_ 短暂排队）。
    //  - 读方法按 file_size_ 快照的 end_offset 读取，不会读到写了一半的条目。
    //  - TryClear() 在 state_mutex_ 下检查 active_readers_，有读者直接跳过本次截断，
    //    绝不等待扫描结束（避免快照捕获因 WAL 扫描而长时间持锁）。
    class WriteAheadLog
    {
    private:
        std::string log_file_path_;
        std::ofstream log_file_;
        std::ifstream read_file_;

        mutable std::shared_mutex file_mutex_; // 保护文件内容：读共享、截断独占
        std::mutex append_mutex_;              // 串行化多个写者
        mutable std::mutex state_mutex_;       // 保护 active_readers_
        mutable size_t active_readers_ = 0;

        std::atomic<size_t> file_size_{0};      // 已完整写入的字节数
        std::atomic<uint64_t> last_sequence_{0}; // 文件中的最大 ts
        std::atomic<uint64_t> entry_count_{0};   // 文件中的条目数

        // 打开文件
        bool open_for_writeing();
        bool open_for_reading();

        // 读方法进入/退出登记（RAII），供 TryClear 判断是否可截断
        struct ReadGuard
        {
            const WriteAheadLog *wal;
            explicit ReadGuard(const WriteAheadLog *w) : wal(w)
            {
                std::lock_guard<std::mutex> lock(wal->state_mutex_);
                ++wal->active_readers_;
            }
            ~ReadGuard()
            {
                std::lock_guard<std::mutex> lock(wal->state_mutex_);
                --wal->active_readers_;
            }
            ReadGuard(const ReadGuard &) = delete;
            ReadGuard &operator=(const ReadGuard &) = delete;
        };

    public:
        WriteAheadLog(const std::string &file_path);
        ~WriteAheadLog();

        // 写入日志条目
        bool append(const WALEntry &entry);
        bool append_put(const std::string &key, const std::string &value, uint64_t timestamp);
        bool append_delete(const std::string &key, uint64_t timestamp);

        // 读取并恢复所有日志条目
        std::vector<WALEntry> recover();

        // 清空日志文件（MemTable刷盘后调用）——会等待正在进行的读结束
        bool clear();

        // 没有读者时立即清空并返回 true；有读者则跳过并返回 false（不等待）
        bool TryClear();

        // 关闭并截断文件、重新打开，重置所有计数（LoadSnapshot 使用）
        void reset();

        // 获取当前日志文件大小（已完整写入的字节数）
        size_t file_size() const { return file_size_.load(); }

        // 文件中最大的时间戳（空文件为 0）
        uint64_t last_sequence() const { return last_sequence_.load(); }

        // 文件中的条目数
        uint64_t entry_count() const { return entry_count_.load(); }

        // 强制刷新到磁盘
        void flush();

        // 复制相关方法
        size_t GetCurrentOffset() const { return file_size_.load(); }
        std::vector<WALEntry> GetEntriesFromOffset(size_t offset);
        std::vector<WALEntry> GetEntriesFromTimestamp(uint64_t timestamp);

        // 返回 timestamp >= next_seq 的条目（next_seq 为"下一条需要发送的序列号"）
        std::vector<WALEntry> GetEntriesFromSequence(uint64_t next_seq);
    };
} // namespace core
