#include "core/ReplicationManager.hpp"
#include <iostream>
#include <sstream>
#include <algorithm>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <cstring>
#include "platform.hpp"

namespace core
{
    // ---- 网络辅助 ----

    bool send_all_fd(int fd, const std::string &data)
    {
        const char *p = data.data();
        size_t remaining = data.size();

        while (remaining > 0)
        {
            ssize_t n = send(TK_SOCK(fd), p, static_cast<int>(remaining), 0);
            if (n < 0)
            {
                const int err = TK_ERR;
#ifdef _WIN32
                if (err == TK_WOULDBLOCK)
#else
                if (err == EINTR)
                {
                    continue;
                }
                else if (err == EAGAIN || err == EWOULDBLOCK)
#endif
                {
                    // 部分发送后缓冲区满：等待可写再继续
                    if (tk_wait_writable(fd, 1000) == 1)
                    {
                        continue;
                    }
                    return false;
                }
                return false;
            }
            if (n == 0)
            {
                return false;
            }
            p += n;
            remaining -= static_cast<size_t>(n);
        }
        return true;
    }

    // ---- 生命周期 ----

    ReplicationManager::ReplicationManager(const ReplicationConfig &config, const std::shared_ptr<LSMtree> &storage)
        : config_(config), storage_(storage),
          running_(false), connected_to_master_(false)
    {
        master_address_ = config_.master_address;
        master_port_ = config_.master_port;

        wal_ = storage_->GetWAL();
        if (!wal_)
        {
            std::cerr << "[Replication] Failed to get WAL instance from LSMtree" << std::endl;
        }
    }

    ReplicationManager::~ReplicationManager()
    {
        Stop();
    }

    bool ReplicationManager::Start()
    {
        if (running_.load())
        {
            return true;
        }
        running_ = true;

        if (IsMaster())
        {
            // 快照 worker 必须先起来，才能接收 SNAPSHOT 请求
            snapshot_thread_ = std::thread(&ReplicationManager::SnapshotWorkerLoop, this);
            replication_thread_ = std::thread(&ReplicationManager::MasterLoop, this);
            std::cerr << "[Replication] Master replication started" << std::endl;
        }
        else if (IsSlave())
        {
            slave_thread_ = std::thread(&ReplicationManager::SlaveLoop, this);
            std::cerr << "[Replication] Slave replication started" << std::endl;
        }

        return true;
    }

    void ReplicationManager::Stop()
    {
        if (!running_.exchange(false))
        {
            return;
        }

        // 先停快照 worker（它会按 running_ 退出排队）
        {
            std::lock_guard<std::mutex> lock(snapshot_mutex_);
            snapshot_queue_.clear();
        }
        snapshot_cv_.notify_all();
        if (snapshot_thread_.joinable())
        {
            snapshot_thread_.join();
        }
        if (replication_thread_.joinable())
        {
            replication_thread_.join();
        }

        // 从库：shutdown 让阻塞的 recv 立刻返回，再 join
        if (master_fd_ != -1)
        {
            tk_shutdown(master_fd_);
        }
        if (slave_thread_.joinable())
        {
            slave_thread_.join();
        }

        // 关闭所有从库连接（先搬移列表，释放全局锁再做 IO）
        std::vector<SlavePtr> slaves;
        {
            std::lock_guard<std::mutex> lock(slaves_mutex_);
            slaves.swap(slaves_);
        }
        for (auto &slave : slaves)
        {
            CloseSlave(slave);
        }

        if (master_fd_ != -1)
        {
            tk_close_fd(master_fd_);
            master_fd_ = -1;
        }
        connected_to_master_ = false;

        std::cerr << "[Replication] Replication stopped" << std::endl;
    }

    // ---- 主节点 ----

    void ReplicationManager::MasterLoop()
    {
        while (running_)
        {
            ReplicateWALEntries();
            SendHeartbeat();

            // 超时清理：WAIT_ACK 有独立截止时间；RUNNING 按最后活跃时间判断
            std::vector<SlavePtr> expired;
            {
                std::lock_guard<std::mutex> lock(slaves_mutex_);
                const auto now = std::chrono::steady_clock::now();
                for (const auto &slave : slaves_)
                {
                    if (slave->state == SlaveState::WAIT_ACK && now > slave->snapshot_deadline)
                    {
                        expired.push_back(slave);
                    }
                    else if (slave->state == SlaveState::RUNNING)
                    {
                        auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
                                           now - slave->last_heartbeat)
                                           .count();
                        if (elapsed > config_.replica_timeout)
                        {
                            expired.push_back(slave);
                        }
                    }
                }
            }
            for (const auto &slave : expired)
            {
                std::cerr << "[Replication] Slave " << slave->address << ":" << slave->port
                          << " timed out, disconnecting" << std::endl;
                CloseSlaveConnection(slave->fd);
            }

            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
    }

    void ReplicationManager::HandleSlaveConnection(int fd, const std::string &addr, uint16_t port)
    {
        std::cerr << "[Replication] New slave connection from " << addr << ":" << port << std::endl;

        auto slave = std::make_shared<SlaveInfo>(addr, port, fd);
        slave->state = SlaveState::CONNECTING;
        slave->last_heartbeat = std::chrono::steady_clock::now();

        std::lock_guard<std::mutex> lock(slaves_mutex_);
        // 同一 fd 重复注册时替换旧记录
        for (auto &existing : slaves_)
        {
            if (existing->fd == fd)
            {
                existing = slave;
                return;
            }
        }
        slaves_.push_back(slave);
    }

    bool ReplicationManager::SendAll(int fd, const std::string &data)
    {
        return send_all_fd(fd, data);
    }

    bool ReplicationManager::SendAllToSlave(const SlavePtr &slave, const std::string &data)
    {
        // io_mutex 覆盖整个发送过程：保证一帧（甚至多帧）不会被心跳/WAL 插入打断
        std::lock_guard<std::mutex> io(slave->io_mutex);
        if (slave->closed || slave->fd < 0)
        {
            return false;
        }
        return send_all_fd(slave->fd, data);
    }

    bool ReplicationManager::SendFileToSlave(const SlavePtr &slave, const std::string &relative_path,
                                             const std::string &file_path)
    {
        std::error_code ec;
        const auto size = std::filesystem::file_size(file_path, ec);
        if (ec)
        {
            std::cerr << "[Replication] Failed to stat " << file_path << ": " << ec.message() << std::endl;
            return false;
        }

        std::ifstream file(file_path, std::ios::binary);
        if (!file.is_open())
        {
            std::cerr << "[Replication] Failed to open " << file_path << std::endl;
            return false;
        }

        // 整个文件在同一个 io_mutex 临界区内完成：头、长度、内容不会被打断
        std::lock_guard<std::mutex> io(slave->io_mutex);
        if (slave->closed || slave->fd < 0)
        {
            return false;
        }

        std::string header = "FILE:" + relative_path + "\r\n" + std::to_string(size) + "\r\n";
        if (!send_all_fd(slave->fd, header))
        {
            return false;
        }

        std::vector<char> buffer(64 * 1024);
        while (file.read(buffer.data(), static_cast<std::streamsize>(buffer.size())) ||
               file.gcount() > 0)
        {
            std::string chunk(buffer.data(), static_cast<size_t>(file.gcount()));
            if (!send_all_fd(slave->fd, chunk))
            {
                return false;
            }
        }
        return true;
    }

    void ReplicationManager::SnapshotWorkerLoop()
    {
        while (running_)
        {
            SlavePtr slave;
            {
                std::unique_lock<std::mutex> lock(snapshot_mutex_);
                snapshot_cv_.wait_for(lock, std::chrono::milliseconds(200), [this]()
                                      { return !running_ || !snapshot_queue_.empty(); });
                if (!running_)
                {
                    break;
                }
                if (snapshot_queue_.empty())
                {
                    continue;
                }
                slave = snapshot_queue_.front();
                snapshot_queue_.pop_front();
            }

            if (slave->closed)
            {
                continue;
            }

            std::cerr << "[Replication] Sending snapshot to " << slave->address << ":" << slave->port << std::endl;

            // 1. 短暂的内存临界区捕获（含 WAL pin）
            auto capture = storage_->BeginSnapshot();
            if (!capture.has_value())
            {
                std::cerr << "[Replication] BeginSnapshot failed" << std::endl;
                CloseSlaveConnection(slave->fd);
                continue;
            }

            // 2. pin 转交给 slave：必须把自己的置 0，否则 capture 析构会提前解除
            slave->wal_pin = capture->wal_pin;
            capture->wal_pin = 0;
            {
                std::lock_guard<std::mutex> lock(slaves_mutex_);
                slave->next_sequence = capture->sequence;
            }
            storage_->UpdateWALPin(slave->wal_pin, capture->sequence);

            bool ok = SendAllToSlave(slave, "SNAPSHOT_START\r\n");

            // 3. 逐张发送活文件（shared_ptr 保证文件存在）
            for (const auto &captured : capture->tables)
            {
                if (!ok)
                {
                    break;
                }
                const std::string filename = std::filesystem::path(captured.table->file_path()).filename().string();
                const std::string relative = "level" + std::to_string(captured.level) + "/" + filename;
                ok = SendFileToSlave(slave, relative, captured.table->file_path());
            }

            // 4. MemTable dump（如有）：写到 data_dir/snapshots 下的临时目录再发送
            std::string dump_dir;
            if (ok && !capture->memtable_entries.empty())
            {
                dump_dir = storage_->config().data_dir + "/snapshots/dump_" +
                           std::to_string(capture->sequence);
                std::error_code ec;
                std::filesystem::create_directories(dump_dir + "/level0", ec);
                ok = storage_->WriteMemTableDump(dump_dir, capture->memtable_entries);
                if (ok)
                {
                    for (const auto &entry : std::filesystem::directory_iterator(dump_dir + "/level0", ec))
                    {
                        if (entry.path().extension() == ".sst")
                        {
                            ok = SendFileToSlave(slave, "level0/" + entry.path().filename().string(),
                                                 entry.path().string());
                            if (!ok)
                            {
                                break;
                            }
                        }
                    }
                }
            }

            // 5. metadata 直接按捕获结果生成（不依赖磁盘状态）
            if (ok)
            {
                std::ostringstream meta;
                meta << "format_version: 2\n";
                meta << "sequence_number: " << capture->sequence << "\n";
                meta << "level_count: " << storage_->config().max_levels << "\n";
                std::vector<size_t> counts(static_cast<size_t>(storage_->config().max_levels), 0);
                for (const auto &captured : capture->tables)
                {
                    if (captured.level >= 0 && captured.level < storage_->config().max_levels)
                    {
                        counts[static_cast<size_t>(captured.level)]++;
                    }
                }
                for (int i = 0; i < storage_->config().max_levels; ++i)
                {
                    meta << "level" << i << "_tables: " << counts[static_cast<size_t>(i)] << "\n";
                }
                const std::string content = meta.str();
                std::lock_guard<std::mutex> io(slave->io_mutex);
                if (!slave->closed && slave->fd >= 0)
                {
                    ok = send_all_fd(slave->fd, "FILE:snapshot.metadata\r\n" +
                                                    std::to_string(content.size()) + "\r\n" + content);
                }
                else
                {
                    ok = false;
                }
            }

            if (ok)
            {
                ok = SendAllToSlave(slave, "SNAPSHOT_END\r\n");
            }

            if (!dump_dir.empty())
            {
                std::error_code ec;
                std::filesystem::remove_all(dump_dir, ec);
            }

            // 6. 释放捕获的表引用；pin 已转交，不再由 capture 释放
            capture.reset();

            if (!ok)
            {
                std::cerr << "[Replication] Failed to send snapshot to " << slave->address << std::endl;
                CloseSlaveConnection(slave->fd);
                continue;
            }

            // 7. 等待从库确认落盘
            {
                std::lock_guard<std::mutex> lock(slaves_mutex_);
                slave->state = SlaveState::WAIT_ACK;
                slave->snapshot_deadline = std::chrono::steady_clock::now() + std::chrono::seconds(30);
            }
            std::cerr << "[Replication] Snapshot sent to " << slave->address << ", waiting for ACK" << std::endl;
        }
    }

    void ReplicationManager::ReplicateWALEntries()
    {
        std::vector<SlavePtr> targets;
        {
            std::lock_guard<std::mutex> lock(slaves_mutex_);
            for (const auto &slave : slaves_)
            {
                if (slave->state == SlaveState::RUNNING && slave->fd != -1)
                {
                    targets.push_back(slave);
                }
            }
        }

        // 全局锁已释放，逐个从库做 IO
        for (const auto &slave : targets)
        {
            const uint64_t from = slave->next_sequence;
            auto entries = wal_->GetEntriesFromSequence(from);
            if (entries.empty())
            {
                continue;
            }

            bool failed = false;
            for (const auto &entry : entries)
            {
                const std::string payload = entry.serialize();
                const std::string frame = "WAL_SYNC\r\n" + std::to_string(payload.size()) + "\r\n" + payload;
                if (!SendAllToSlave(slave, frame))
                {
                    std::cerr << "[Replication] Failed to send WAL entry to " << slave->address << ":"
                              << slave->port << std::endl;
                    failed = true;
                    break;
                }
                slave->next_sequence = entry.timestamp + 1;
                if (slave->wal_pin != 0)
                {
                    storage_->UpdateWALPin(slave->wal_pin, slave->next_sequence);
                }
            }

            if (failed)
            {
                CloseSlaveConnection(slave->fd);
            }
        }
    }

    void ReplicationManager::SendHeartbeat()
    {
        std::vector<SlavePtr> targets;
        {
            std::lock_guard<std::mutex> lock(slaves_mutex_);
            for (const auto &slave : slaves_)
            {
                // 只在 RUNNING 发心跳：SYNCING/WAIT_ACK 期间心跳会污染快照流
                if (slave->state == SlaveState::RUNNING && slave->fd != -1)
                {
                    targets.push_back(slave);
                }
            }
        }

        for (const auto &slave : targets)
        {
            if (!SendAllToSlave(slave, "HEARTBEAT\r\n"))
            {
                CloseSlaveConnection(slave->fd);
            }
        }
    }

    bool ReplicationManager::OwnsFd(int fd) const
    {
        std::lock_guard<std::mutex> lock(slaves_mutex_);
        return std::any_of(slaves_.begin(), slaves_.end(),
                           [fd](const SlavePtr &slave)
                           { return slave->fd == fd; });
    }

    void ReplicationManager::CloseSlaveConnection(int fd)
    {
        if (fd < 0)
        {
            return;
        }

        SlavePtr target;
        {
            std::lock_guard<std::mutex> lock(slaves_mutex_);
            auto it = std::find_if(slaves_.begin(), slaves_.end(),
                                   [fd](const SlavePtr &slave) { return slave->fd == fd; });
            if (it == slaves_.end())
            {
                // 不是复制连接：直接关掉即可
                tk_close_fd(fd);
                return;
            }
            target = *it;
            slaves_.erase(it);
        }

        CloseSlave(target);
    }

    void ReplicationManager::CloseSlave(const SlavePtr &slave)
    {
        {
            std::lock_guard<std::mutex> io(slave->io_mutex);
            if (!slave->closed)
            {
                slave->closed = true;
                if (slave->fd >= 0)
                {
                    tk_close_fd(slave->fd);
                }
                slave->fd = -1;
            }
        }
        if (slave->wal_pin != 0)
        {
            storage_->UnpinWAL(slave->wal_pin);
            slave->wal_pin = 0;
        }
        slave->state = SlaveState::DISCONNECTED;
    }

    // ---- 分帧读取（主 → 从方向） ----

    RecvStatus ReplicationManager::FillBuffer()
    {
        if (master_fd_ < 0)
        {
            return RecvStatus::Closed;
        }

        char buffer[8192];
        ssize_t n = recv(TK_SOCK(master_fd_), buffer, sizeof(buffer), 0);
        if (n > 0)
        {
            recv_buffer_.append(buffer, static_cast<size_t>(n));
            return RecvStatus::Ok;
        }
        if (n == 0)
        {
            return RecvStatus::Closed;
        }

        const int err = TK_ERR;
        if (err == TK_WOULDBLOCK || err == TK_TIMEOUT)
        {
            return RecvStatus::Timeout;
        }
        return RecvStatus::Closed;
    }

    RecvStatus ReplicationManager::ReceiveLine(std::string &line)
    {
        while (true)
        {
            const size_t pos = recv_buffer_.find("\r\n");
            if (pos != std::string::npos)
            {
                line = recv_buffer_.substr(0, pos);
                recv_buffer_.erase(0, pos + 2);
                return RecvStatus::Ok;
            }

            RecvStatus status = FillBuffer();
            if (status != RecvStatus::Ok)
            {
                // 超时返回时缓冲区保持不变，调用方可以重试
                return status;
            }
        }
    }

    RecvStatus ReplicationManager::ReceiveBytes(size_t count, std::string &out)
    {
        while (recv_buffer_.size() < count)
        {
            RecvStatus status = FillBuffer();
            if (status != RecvStatus::Ok)
            {
                return status;
            }
        }
        out.assign(recv_buffer_, 0, count);
        recv_buffer_.erase(0, count);
        return RecvStatus::Ok;
    }

    void ReplicationManager::ResetReceiveState()
    {
        recv_buffer_.clear();
    }

    // ---- 从节点 ----

    void ReplicationManager::SlaveLoop()
    {
        while (running_)
        {
            if (!connected_to_master_)
            {
                if (!ConnectToMaster())
                {
                    std::this_thread::sleep_for(std::chrono::milliseconds(config_.replica_timeout));
                    continue;
                }
                connected_to_master_ = true;
                std::cerr << "[Replication] Connected to master, requesting snapshot" << std::endl;
                if (!RequestSnapshot())
                {
                    std::cerr << "[Replication] Snapshot request failed, will retry" << std::endl;
                    if (master_fd_ != -1)
                    {
                        tk_close_fd(master_fd_);
                        master_fd_ = -1;
                    }
                    connected_to_master_ = false;
                    ResetReceiveState();
                    std::this_thread::sleep_for(std::chrono::milliseconds(500));
                    continue;
                }
            }

            RecvStatus status = ReceiveWALEntries();
            if (status == RecvStatus::Closed)
            {
                std::cerr << "[Replication] Connection to master lost" << std::endl;
                ResetReceiveState();
                if (master_fd_ != -1)
                {
                    tk_close_fd(master_fd_);
                    master_fd_ = -1;
                }
                connected_to_master_ = false;
                continue;
            }

            // 超时：保持连接，靠 RESP 心跳维持主库侧的存活判断
            SendSlaveHeartbeat();
        }
    }

    bool ReplicationManager::ConnectToMaster()
    {
        std::cerr << "[Replication] Connecting to master " << master_address_ << ":" << master_port_ << std::endl;

        master_fd_ = static_cast<int>(socket(AF_INET, SOCK_STREAM, 0));
        if (master_fd_ == -1)
        {
            std::cerr << "[Replication] Failed to create socket" << std::endl;
            return false;
        }

        sockaddr_in master_addr{};
        master_addr.sin_family = AF_INET;
        master_addr.sin_port = htons(static_cast<uint16_t>(master_port_));
        if (inet_pton(AF_INET, master_address_.c_str(), &master_addr.sin_addr) != 1)
        {
            std::cerr << "[Replication] Invalid master address" << std::endl;
            tk_close_fd(master_fd_);
            master_fd_ = -1;
            return false;
        }

        if (connect(TK_SOCK(master_fd_), reinterpret_cast<sockaddr *>(&master_addr),
                    sizeof(master_addr)) == -1)
        {
            std::cerr << "[Replication] Failed to connect to master" << std::endl;
            tk_close_fd(master_fd_);
            master_fd_ = -1;
            return false;
        }

        // 阻塞 socket + 收超时：让 SlaveLoop 能周期性检查 running_ 并发心跳
        tk_set_recv_timeout(master_fd_, 500);
        ResetReceiveState();

        if (!SendAll(master_fd_, "*1\r\n$7\r\nREPLICA\r\n"))
        {
            std::cerr << "[Replication] Failed to send REPLICA command" << std::endl;
            tk_close_fd(master_fd_);
            master_fd_ = -1;
            return false;
        }

        std::string line;
        RecvStatus status;
        do
        {
            status = ReceiveLine(line);
        } while (status == RecvStatus::Timeout && running_);

        if (status != RecvStatus::Ok || line != "+OK")
        {
            std::cerr << "[Replication] Unexpected REPLICA response: " << line << std::endl;
            tk_close_fd(master_fd_);
            master_fd_ = -1;
            return false;
        }

        std::cerr << "[Replication] Handshake with master completed" << std::endl;
        return true;
    }

    bool ReplicationManager::RequestSnapshot()
    {
        if (master_fd_ == -1)
        {
            return false;
        }

        if (!SendAll(master_fd_, "*1\r\n$8\r\nSNAPSHOT\r\n"))
        {
            std::cerr << "[Replication] Failed to send SNAPSHOT command" << std::endl;
            return false;
        }

        std::string line;
        RecvStatus status;
        do
        {
            status = ReceiveLine(line);
        } while (status == RecvStatus::Timeout && running_);

        if (status != RecvStatus::Ok || line != "+OK")
        {
            std::cerr << "[Replication] Unexpected SNAPSHOT response: " << line << std::endl;
            return false;
        }

        // 下载到 data_dir/snapshots 下：LoadSnapshot 只清理 level* 与 wal.log，
        // 不会删掉这里的源目录
        const std::string download_dir = storage_->config().data_dir + "/snapshots/recv_" +
                                         std::to_string(std::chrono::system_clock::now().time_since_epoch().count());
        std::error_code ec;
        std::filesystem::create_directories(download_dir, ec);
        if (ec)
        {
            std::cerr << "[Replication] Failed to create download dir: " << ec.message() << std::endl;
            return false;
        }

        std::cerr << "[Replication] Receiving snapshot into " << download_dir << std::endl;

        while (running_)
        {
            status = ReceiveLine(line);
            if (status == RecvStatus::Timeout)
            {
                continue;
            }
            if (status != RecvStatus::Ok)
            {
                std::cerr << "[Replication] Connection lost while receiving snapshot" << std::endl;
                std::filesystem::remove_all(download_dir, ec);
                return false;
            }

            if (line == "SNAPSHOT_START")
            {
                continue;
            }
            if (line == "SNAPSHOT_END")
            {
                break;
            }
            if (line.rfind("FILE:", 0) == 0)
            {
                const std::string relative = line.substr(5);

                std::string size_line;
                do
                {
                    status = ReceiveLine(size_line);
                } while (status == RecvStatus::Timeout && running_);
                if (status != RecvStatus::Ok)
                {
                    std::filesystem::remove_all(download_dir, ec);
                    return false;
                }

                size_t file_size = 0;
                try
                {
                    file_size = static_cast<size_t>(std::stoull(size_line));
                }
                catch (const std::exception &)
                {
                    std::cerr << "[Replication] Invalid file size: " << size_line << std::endl;
                    std::filesystem::remove_all(download_dir, ec);
                    return false;
                }

                const std::string target = download_dir + "/" + relative;
                std::filesystem::create_directories(std::filesystem::path(target).parent_path(), ec);

                std::ofstream out(target, std::ios::binary | std::ios::trunc);
                if (!out.is_open())
                {
                    std::cerr << "[Replication] Failed to create " << target << std::endl;
                    std::filesystem::remove_all(download_dir, ec);
                    return false;
                }

                size_t written = 0;
                while (written < file_size && running_)
                {
                    std::string chunk;
                    status = ReceiveBytes(std::min<size_t>(file_size - written, 64 * 1024), chunk);
                    if (status == RecvStatus::Timeout)
                    {
                        continue;
                    }
                    if (status != RecvStatus::Ok)
                    {
                        std::cerr << "[Replication] Connection lost while receiving file " << relative << std::endl;
                        out.close();
                        std::filesystem::remove_all(download_dir, ec);
                        return false;
                    }
                    out.write(chunk.data(), static_cast<std::streamsize>(chunk.size()));
                    written += chunk.size();
                }
                out.close();
                continue;
            }

            // HEARTBEAT / +OK 等：直接忽略，保证流不会因为无关行而错位
        }

        if (!running_)
        {
            std::filesystem::remove_all(download_dir, ec);
            return false;
        }

        std::cerr << "[Replication] Snapshot downloaded, loading into storage" << std::endl;
        uint64_t sequence = 0;
        if (!storage_->LoadSnapshot(download_dir, &sequence))
        {
            std::cerr << "[Replication] Failed to load snapshot" << std::endl;
            std::filesystem::remove_all(download_dir, ec);
            return false;
        }

        replication_offset_ = sequence;
        std::filesystem::remove_all(download_dir, ec);

        // 确认落盘完成，主库才会开始发 WAL
        if (!SendAll(master_fd_, "*1\r\n$12\r\nSNAPSHOT_ACK\r\n"))
        {
            std::cerr << "[Replication] Failed to send SNAPSHOT_ACK" << std::endl;
            return false;
        }

        std::cerr << "[Replication] Snapshot loaded at sequence " << sequence << std::endl;
        return true;
    }

    RecvStatus ReplicationManager::ReceiveWALEntries()
    {
        if (master_fd_ == -1 || !connected_to_master_)
        {
            return RecvStatus::Closed;
        }

        while (running_)
        {
            std::string line;
            RecvStatus status = ReceiveLine(line);
            if (status != RecvStatus::Ok)
            {
                return status;
            }

            if (line != "WAL_SYNC")
            {
                // HEARTBEAT 等控制帧：忽略
                continue;
            }

            std::string size_line;
            do
            {
                status = ReceiveLine(size_line);
            } while (status == RecvStatus::Timeout && running_);
            if (status != RecvStatus::Ok)
            {
                return status;
            }

            size_t size = 0;
            try
            {
                size = static_cast<size_t>(std::stoull(size_line));
            }
            catch (const std::exception &)
            {
                std::cerr << "[Replication] Invalid WAL frame size: " << size_line << std::endl;
                return RecvStatus::Closed;
            }

            std::string data;
            do
            {
                status = ReceiveBytes(size, data);
            } while (status == RecvStatus::Timeout && running_);
            if (status != RecvStatus::Ok)
            {
                return status;
            }

            ReplayWALEntry(WALEntry::deserialize(data));
        }

        return RecvStatus::Closed;
    }

    void ReplicationManager::ReplayWALEntry(const WALEntry &entry)
    {
        // 保留主库时间戳，避免主从版本序分叉
        if (entry.type != WALEntry::Type::PUT && entry.type != WALEntry::Type::DELETE)
        {
            return;
        }

        if (!storage_->ApplyReplicatedEntry(entry))
        {
            std::cerr << "[Replication] Failed to apply replicated entry ts=" << entry.timestamp << std::endl;
        }

        // 下一条期望的序列号
        replication_offset_ = entry.timestamp + 1;
    }

    void ReplicationManager::SendSlaveHeartbeat()
    {
        if (master_fd_ == -1)
        {
            return;
        }
        // 必须是 RESP 帧：主库 Parser 要求以 * 开头
        SendAll(master_fd_, "*1\r\n$9\r\nHEARTBEAT\r\n");
    }

    // ---- 命令入口（Reactor 线程） ----

    bool ReplicationManager::HandleReplicationCommand(const std::string &command, const std::string &data,
                                                      std::string &response, int fd, const std::string &addr,
                                                      uint16_t port)
    {
        (void)data;

        if (command == "REPLICA")
        {
            response = "+OK\r\n";
            // 裸 +OK 必须同步发一次，保证它在快照数据之前到达
            if (fd != -1 && !SendAll(fd, response))
            {
                std::cerr << "[Replication] Failed to send REPLICA response" << std::endl;
                return false;
            }
            if (fd != -1 && !addr.empty() && port != 0)
            {
                HandleSlaveConnection(fd, addr, port);
            }
            return true;
        }

        if (command == "SNAPSHOT")
        {
            response = "+OK\r\n";
            if (fd != -1 && !SendAll(fd, response))
            {
                std::cerr << "[Replication] Failed to send SNAPSHOT response" << std::endl;
                return false;
            }

            SlavePtr slave;
            {
                std::lock_guard<std::mutex> lock(slaves_mutex_);
                for (const auto &existing : slaves_)
                {
                    if (existing->fd == fd)
                    {
                        slave = existing;
                        break;
                    }
                }
            }
            if (!slave)
            {
                if (fd == -1 || addr.empty() || port == 0)
                {
                    std::cerr << "[Replication] Invalid snapshot request parameters" << std::endl;
                    return false;
                }
                HandleSlaveConnection(fd, addr, port);
                std::lock_guard<std::mutex> lock(slaves_mutex_);
                for (const auto &existing : slaves_)
                {
                    if (existing->fd == fd)
                    {
                        slave = existing;
                        break;
                    }
                }
            }
            if (!slave)
            {
                return false;
            }

            {
                std::lock_guard<std::mutex> lock(slaves_mutex_);
                slave->state = SlaveState::SYNCING;
            }

            // 入队后立即返回，不阻塞事件循环
            {
                std::lock_guard<std::mutex> lock(snapshot_mutex_);
                snapshot_queue_.push_back(slave);
            }
            snapshot_cv_.notify_one();
            return true;
        }

        if (command == "HEARTBEAT")
        {
            // 只更新活跃时间，不回任何字节（避免额外流量与帧错位）
            std::lock_guard<std::mutex> lock(slaves_mutex_);
            for (const auto &slave : slaves_)
            {
                if (slave->fd == fd)
                {
                    slave->last_heartbeat = std::chrono::steady_clock::now();
                    break;
                }
            }
            response.clear();
            return true;
        }

        if (command == "WAL_SYNC")
        {
            response.clear();
            return true;
        }

        response = "-ERR unknown replication command\r\n";
        return false;
    }

    bool ReplicationManager::HandleSnapshotAck(int fd)
    {
        std::lock_guard<std::mutex> lock(slaves_mutex_);
        for (const auto &slave : slaves_)
        {
            if (slave->fd != fd)
            {
                continue;
            }
            if (slave->state != SlaveState::WAIT_ACK)
            {
                return false;
            }
            slave->state = SlaveState::RUNNING;
            slave->last_heartbeat = std::chrono::steady_clock::now();
            if (slave->wal_pin != 0)
            {
                storage_->UpdateWALPin(slave->wal_pin, slave->next_sequence);
            }
            std::cerr << "[Replication] Slave " << slave->address << ":" << slave->port
                      << " acknowledged snapshot, incremental sync starts at "
                      << slave->next_sequence << std::endl;
            return true;
        }
        return false;
    }

    std::string ReplicationManager::GetReplicationStatus() const
    {
        std::stringstream ss;

        if (IsMaster())
        {
            std::lock_guard<std::mutex> lock(slaves_mutex_);
            ss << "# Replication\n";
            ss << "role: master\n";
            ss << "slave_count: " << slaves_.size() << "\n";
            for (size_t i = 0; i < slaves_.size(); ++i)
            {
                const auto &slave = slaves_[i];
                ss << "slave" << i << ": address=" << slave->address << ", port=" << slave->port << ", state=";
                switch (slave->state)
                {
                case SlaveState::CONNECTING:
                    ss << "connecting";
                    break;
                case SlaveState::SYNCING:
                    ss << "syncing";
                    break;
                case SlaveState::WAIT_ACK:
                    ss << "wait_ack";
                    break;
                case SlaveState::RUNNING:
                    ss << "running";
                    break;
                case SlaveState::DISCONNECTED:
                    ss << "disconnected";
                    break;
                }
                ss << ", next_sequence=" << slave->next_sequence << "\n";
            }
        }
        else if (IsSlave())
        {
            ss << "# Replication\n";
            ss << "role: slave\n";
            ss << "master_address: " << config_.master_address << "\n";
            ss << "master_port: " << config_.master_port << "\n";
            ss << "connected: " << (connected_to_master_ ? "yes" : "no") << "\n";
            ss << "replication_offset: " << replication_offset_ << "\n";
        }

        return ss.str();
    }

    bool ReplicationManager::IsReplicationHealthy() const
    {
        if (IsMaster())
        {
            std::lock_guard<std::mutex> lock(slaves_mutex_);
            for (const auto &slave : slaves_)
            {
                if (slave->state != SlaveState::RUNNING)
                {
                    return false;
                }
            }
            return true;
        }
        if (IsSlave())
        {
            return connected_to_master_;
        }
        return true;
    }
}
