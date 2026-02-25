#include "core/ReplicationManager.hpp"
#include <iostream>
#include <sstream>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <unistd.h>
#include <fcntl.h>
#include <sys/select.h>
#include <chrono>
#include <filesystem>
#include <cstring>

namespace core
{
    ReplicationManager::ReplicationManager(const ReplicationConfig &config, const std::shared_ptr<LSMtree> &storage)
        : config_(config), storage_(storage),
          running_(false), master_fd_(-1), connected_to_master_(false), replication_offset_(0)
    {
        // 从LSM树中获取WAL实例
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
        running_ = true;

        if (IsMaster())
        {
            // 启动主节点复制线程
            replication_thread_ = std::thread(&ReplicationManager::MasterLoop, this);
            std::cerr << "[Replication] Master replication started" << std::endl;
        }
        else if (IsSlave())
        {
            // 启动从节点复制线程
            slave_thread_ = std::thread(&ReplicationManager::SlaveLoop, this);
            std::cerr << "[Replication] Slave replication started" << std::endl;
        }

        return true;
    }

    void ReplicationManager::Stop()
    {
        running_ = false;

        if (replication_thread_.joinable())
        {
            replication_thread_.join();
        }

        if (slave_thread_.joinable())
        {
            slave_thread_.join();
        }

        // 关闭所有从节点连接
        std::lock_guard<std::mutex> lock(slaves_mutex_);
        for (auto &slave : slaves_)
        {
            if (slave.fd != -1)
            {
                CloseConnection(slave.fd);
            }
        }
        slaves_.clear();

        // 关闭主节点连接
        if (master_fd_ != -1)
        {
            CloseConnection(master_fd_);
            master_fd_ = -1;
        }

        std::cerr << "[Replication] Replication stopped" << std::endl;
    }

    void ReplicationManager::MasterLoop()
    {
        while (running_)
        {
            // 处理从节点连接
            // 这里需要集成到网络事件循环中，暂时留空

            // 复制WAL条目
            ReplicateWALEntries();

            // 发送心跳
            SendHeartbeat();

            // 检查从节点状态
            std::lock_guard<std::mutex> lock(slaves_mutex_);
            auto now = std::chrono::steady_clock::now();
            for (auto &slave : slaves_)
            {
                if (slave.state != SlaveState::DISCONNECTED)
                {
                    auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(now - slave.last_heartbeat).count();
                    // 只有当从节点不是正在同步快照或正在连接时，才检查超时
                    if (elapsed > config_.replica_timeout && slave.state != SlaveState::SYNCING && slave.state != SlaveState::CONNECTING)
                    {
                        std::cerr << "[Replication] Slave " << slave.address << ":" << slave.port << " timeout, disconnecting" << std::endl;
                        CloseConnection(slave.fd);
                        slave.state = SlaveState::DISCONNECTED;
                        slave.fd = -1;
                    }
                }
            }

            // 休眠一段时间
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }
    }

    void ReplicationManager::HandleSlaveConnection(int fd, const std::string &addr, uint16_t port)
    {
        std::cerr << "[Replication] New slave connection from " << addr << ":" << port << std::endl;

        // 创建从节点信息
        SlaveInfo slave(addr, port, fd);
        slave.state = SlaveState::CONNECTING;
        slave.last_heartbeat = std::chrono::steady_clock::now();

        // 添加到从节点列表
        std::lock_guard<std::mutex> lock(slaves_mutex_);
        slaves_.push_back(slave);

        // 等待从节点请求快照
        std::cerr << "[Replication] Slave connection established, waiting for snapshot request" << std::endl;
    }

    void ReplicationManager::SendSnapshot(int fd, const std::string &addr, uint16_t port)
    {
        std::cerr << "[Replication] Sending snapshot to " << addr << ":" << port << std::endl;

        // 更新从节点状态为同步中
        {
            std::lock_guard<std::mutex> lock(slaves_mutex_);
            for (auto &slave : slaves_)
            {
                if (slave.fd == fd)
                {
                    slave.state = SlaveState::SYNCING;
                    break;
                }
            }
        }

        try
        {
            // 1. 生成快照
            std::string snapshot_path = "./snapshot_" + std::to_string(std::chrono::system_clock::now().time_since_epoch().count());
            if (!storage_->CreateSnapshot(snapshot_path))
            {
                std::cerr << "[Replication] Failed to create snapshot" << std::endl;
                CloseConnection(fd);
                return;
            }

            // 2. 发送快照元数据
            // 构建快照元数据
            std::string metadata = "SNAPSHOT_START\r\n";

            // 发送元数据
            if (!SendData(fd, metadata))
            {
                std::cerr << "[Replication] Failed to send snapshot metadata" << std::endl;
                std::filesystem::remove_all(snapshot_path);
                CloseConnection(fd);
                return;
            }

            // 3. 传输快照文件
            // 遍历快照目录中的所有文件
            for (const auto &entry : std::filesystem::recursive_directory_iterator(snapshot_path))
            {
                if (entry.is_regular_file())
                {
                    // 发送文件路径
                    std::string file_path = entry.path().string();
                    std::string relative_path = file_path.substr(snapshot_path.size() + 1);
                    std::string file_header = "FILE:" + relative_path + "\r\n";
                    if (!SendData(fd, file_header))
                    {
                        std::cerr << "[Replication] Failed to send file header for " << relative_path << std::endl;
                        std::filesystem::remove_all(snapshot_path);
                        CloseConnection(fd);
                        return;
                    }

                    // 发送文件大小
                    std::uintmax_t file_size = std::filesystem::file_size(entry.path());
                    std::string size_str = std::to_string(file_size) + "\r\n";
                    if (!SendData(fd, size_str))
                    {
                        std::cerr << "[Replication] Failed to send file size for " << relative_path << std::endl;
                        std::filesystem::remove_all(snapshot_path);
                        CloseConnection(fd);
                        return;
                    }

                    // 发送文件内容
                    std::ifstream file(entry.path(), std::ios::binary);
                    if (!file.is_open())
                    {
                        std::cerr << "[Replication] Failed to open file " << relative_path << std::endl;
                        std::filesystem::remove_all(snapshot_path);
                        CloseConnection(fd);
                        return;
                    }

                    char buffer[4096];
                    while (file.read(buffer, sizeof(buffer)) || file.gcount() > 0)
                    {
                        std::streamsize bytes_read = file.gcount();
                        if (!SendData(fd, std::string(buffer, bytes_read)))
                        {
                            std::cerr << "[Replication] Failed to send file content for " << relative_path << std::endl;
                            std::filesystem::remove_all(snapshot_path);
                            file.close();
                            CloseConnection(fd);
                            return;
                        }
                    }
                    file.close();
                }
            }

            // 4. 发送快照结束标记
            std::string end_marker = "SNAPSHOT_END\r\n";
            if (!SendData(fd, end_marker))
            {
                std::cerr << "[Replication] Failed to send snapshot end marker" << std::endl;
                std::filesystem::remove_all(snapshot_path);
                CloseConnection(fd);
                return;
            }

            // 5. 发送快照完成后，更新从节点的复制位点和状态
            std::lock_guard<std::mutex> lock(slaves_mutex_);
            for (auto &slave : slaves_)
            {
                if (slave.fd == fd)
                {
                    // 初始化复制位点为0，后续会根据时间戳进行复制
                    slave.replication_offset = 0;
                    slave.state = SlaveState::RUNNING;
                    break;
                }
            }

            // 6. 清理快照目录
            std::filesystem::remove_all(snapshot_path);

            std::cerr << "[Replication] Snapshot sent to " << addr << ":" << port << std::endl;
        }
        catch (const std::exception &e)
        {
            std::cerr << "[Replication] Failed to send snapshot: " << e.what() << std::endl;
            CloseConnection(fd);
        }
    }

    void ReplicationManager::ReplicateWALEntries()
    {
        std::lock_guard<std::mutex> lock(slaves_mutex_);

        for (auto &slave : slaves_)
        {
            if (slave.state == SlaveState::RUNNING && slave.fd != -1)
            {
                // 获取从上次复制位点开始的WAL条目
                std::vector<WALEntry> entries = wal_->GetEntriesFromTimestamp(slave.replication_offset);

                for (const auto &entry : entries)
                {
                    // 构建WAL同步命令
                    std::string wal_sync_cmd = "WAL_SYNC\r\n";
                    std::string entry_data = entry.serialize();
                    std::string data_size = std::to_string(entry_data.size()) + "\r\n";

                    // 发送命令和数据
                    if (!SendData(slave.fd, wal_sync_cmd) ||
                        !SendData(slave.fd, data_size) ||
                        !SendData(slave.fd, entry_data))
                    {
                        std::cerr << "[Replication] Failed to send WAL entry to slave " << slave.address << ":" << slave.port << std::endl;
                        CloseConnection(slave.fd);
                        slave.state = SlaveState::DISCONNECTED;
                        slave.fd = -1;
                        break;
                    }

                    // 更新复制位点为条目的时间戳，与从节点保持一致
                    slave.replication_offset = entry.timestamp;
                }
            }
        }
    }

    void ReplicationManager::SendHeartbeat()
    {
        std::lock_guard<std::mutex> lock(slaves_mutex_);
        for (auto &slave : slaves_)
        {
            if ((slave.state == SlaveState::RUNNING || slave.state == SlaveState::SYNCING) && slave.fd != -1)
            {
                // 发送心跳命令
                std::string heartbeat_cmd = "HEARTBEAT\r\n";
                SendData(slave.fd, heartbeat_cmd);
                slave.last_heartbeat = std::chrono::steady_clock::now();
            }
        }
    }

    void ReplicationManager::SlaveLoop()
    {
        while (running_)
        {
            if (!connected_to_master_)
            {
                // 尝试连接主节点
                if (ConnectToMaster())
                {
                    connected_to_master_ = true;
                    // 请求快照
                    RequestSnapshot();
                }
                else
                {
                    // 连接失败，休眠一段时间后重试
                    std::this_thread::sleep_for(std::chrono::milliseconds(config_.replica_timeout));
                    continue;
                }
            }

            // 接收WAL条目
            ReceiveWALEntries();

            // 发送心跳
            if (master_fd_ != -1)
            {
                std::string heartbeat_cmd = "HEARTBEAT\r\n";
                SendData(master_fd_, heartbeat_cmd);
            }

            // 休眠一段时间
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }
    }

    bool ReplicationManager::ConnectToMaster()
    {
        std::cerr << "[Replication] Connecting to master " << config_.master_address << ":" << config_.master_port << std::endl;

        // 创建socket
        master_fd_ = socket(AF_INET, SOCK_STREAM, 0);
        if (master_fd_ == -1)
        {
            std::cerr << "[Replication] Failed to create socket: " << strerror(errno) << std::endl;
            return false;
        }

        // 设置地址
        struct sockaddr_in master_addr;
        memset(&master_addr, 0, sizeof(master_addr));
        master_addr.sin_family = AF_INET;
        master_addr.sin_port = htons(config_.master_port);
        if (inet_pton(AF_INET, config_.master_address.c_str(), &master_addr.sin_addr) != 1)
        {
            std::cerr << "[Replication] Invalid master address" << std::endl;
            CloseConnection(master_fd_);
            master_fd_ = -1;
            return false;
        }

        // 连接
        if (connect(master_fd_, (struct sockaddr *)&master_addr, sizeof(master_addr)) == -1)
        {
            std::cerr << "[Replication] Failed to connect to master: " << strerror(errno) << std::endl;
            CloseConnection(master_fd_);
            master_fd_ = -1;
            return false;
        }

        std::cerr << "[Replication] Connected to master " << config_.master_address << ":" << config_.master_port << std::endl;

        // 发送REPLICA命令（使用RESP格式）
        std::string replica_cmd = "*1\r\n$7\r\nREPLICA\r\n";
        if (!SendData(master_fd_, replica_cmd))
        {
            std::cerr << "[Replication] Failed to send replica command" << std::endl;
            CloseConnection(master_fd_);
            master_fd_ = -1;
            return false;
        }

        // 接收主节点的响应
        std::string response;
        if (!ReceiveData(master_fd_, response))
        {
            std::cerr << "[Replication] Failed to receive response for replica command" << std::endl;
            CloseConnection(master_fd_);
            master_fd_ = -1;
            return false;
        }

        // 处理主节点的响应
        if (response != "+OK\r\n")
        {
            std::cerr << "[Replication] Invalid response for replica command: " << response << std::endl;
            CloseConnection(master_fd_);
            master_fd_ = -1;
            return false;
        }

        return true;
    }

    void ReplicationManager::RequestSnapshot()
    {
        std::cerr << "[Replication] Requesting snapshot from master" << std::endl;

        // 发送SNAPSHOT命令（使用RESP格式）
        std::string snapshot_cmd = "*1\r\n$8\r\nSNAPSHOT\r\n";
        if (!SendData(master_fd_, snapshot_cmd))
        {
            std::cerr << "[Replication] Failed to send snapshot command" << std::endl;
            CloseConnection(master_fd_);
            master_fd_ = -1;
            connected_to_master_ = false;
            return;
        }

        // 接收主节点的响应
        std::string response;
        if (!ReceiveData(master_fd_, response))
        {
            std::cerr << "[Replication] Failed to receive response for snapshot command" << std::endl;
            CloseConnection(master_fd_);
            master_fd_ = -1;
            connected_to_master_ = false;
            return;
        }

        // 处理主节点的响应
        if (response != "+OK\r\n")
        {
            std::cerr << "[Replication] Invalid response for snapshot command: " << response << std::endl;
            CloseConnection(master_fd_);
            master_fd_ = -1;
            connected_to_master_ = false;
            return;
        }

        // 接收快照
        try
        {
            // 1. 创建临时快照目录
            std::string snapshot_path = "./snapshot_" + std::to_string(std::chrono::system_clock::now().time_since_epoch().count());
            std::filesystem::create_directories(snapshot_path);

            // 2. 接收快照数据
            std::string buffer;
            bool in_snapshot = false;
            std::string current_file;
            std::uintmax_t current_file_size = 0;
            std::ofstream current_file_stream;
            std::cerr << "[Replication] Waiting for snapshot data..." << std::endl;

            while (true)
            {
                // 接收数据
                std::string data;
                if (!ReceiveData(master_fd_, data))
                {
                    std::cerr << "receive " << master_fd_ << " " << data.size() << std::endl;
                    std::cerr << "[Replication] Failed to receive snapshot data" << std::endl;
                    std::filesystem::remove_all(snapshot_path);
                    connected_to_master_ = false;
                    return;
                }

                buffer.append(data);
                std::cerr << "[Replication] Received " << data.size() << " bytes, buffer size now " << buffer.size() << std::endl;

                // 处理缓冲区中的数据
                size_t pos = 0;
                while (pos < buffer.size())
                {
                    std::cerr << "[Replication] Processing buffer at position " << pos << " of " << buffer.size() << std::endl;
                    if (!in_snapshot)
                    {
                        // 查找快照开始标记
                        size_t start_pos = buffer.find("SNAPSHOT_START\r\n", pos);
                        if (start_pos == std::string::npos)
                        {
                            std::cerr << "[Replication] Waiting for SNAPSHOT_START\r\n" << std::endl;
                            break;
                        }
                        std::cerr << "[Replication] Found SNAPSHOT_START\r\n at position " << start_pos << std::endl;
                        pos = start_pos + 15; // 跳过 "SNAPSHOT_START\r\n"
                        in_snapshot = true;
                    }
                    else if (current_file.empty())
                    {
                        // 查找文件头
                        size_t file_pos = buffer.find("FILE:", pos);
                        if (file_pos == std::string::npos)
                        {
                            // 查找快照结束标记
                            size_t end_pos = buffer.find("SNAPSHOT_END\r\n", pos);
                            if (end_pos != std::string::npos)
                            {
                                // 快照接收完成
                                pos = end_pos + 13; // 跳过 "SNAPSHOT_END\r\n"
                                in_snapshot = false;

                                // 加载快照
                                if (!storage_->LoadSnapshot(snapshot_path))
                                {
                                    std::cerr << "[Replication] Failed to load snapshot" << std::endl;
                                    std::filesystem::remove_all(snapshot_path);
                                    connected_to_master_ = false;
                                    return;
                                }

                                // 验证快照加载成功（添加验证逻辑）
                                std::string verify_path = storage_->config().data_dir + "/verify_snapshot";
                                std::filesystem::copy(snapshot_path, verify_path);

                                // 清理快照目录
                                // std::filesystem::remove_all(snapshot_path);

                                std::cerr << "[Replication] Snapshot received and loaded" << std::endl;
                                return;
                            }
                            std::cerr << "[Replication] Waiting for FILE: header" << std::endl;
                            break;
                        }

                        // 查找行尾
                        size_t end_pos = buffer.find("\r\n", file_pos);
                        if (end_pos == std::string::npos)
                        {
                            std::cerr << "[Replication] Waiting for end of FILE: header" << std::endl;
                            break;
                        }

                        // 提取文件路径
                        current_file = buffer.substr(file_pos + 5, end_pos - (file_pos + 5));
                        std::cerr << "[Replication] Found file: " << current_file << std::endl;
                        pos = end_pos + 2;

                        // 创建文件目录
                        std::string file_dir = snapshot_path + "/" + std::filesystem::path(current_file).parent_path().string();
                        std::filesystem::create_directories(file_dir);
                    }
                    else if (current_file_size == 0)
                    {
                        // 查找文件大小
                        size_t size_pos = buffer.find("\r\n", pos);
                        if (size_pos == std::string::npos)
                        {
                            std::cerr << "[Replication] Waiting for file size" << std::endl;
                            break;
                        }

                        // 提取文件大小
                        std::string size_str = buffer.substr(pos, size_pos - pos);
                        current_file_size = std::stoull(size_str);
                        std::cerr << "[Replication] Found file size: " << current_file_size << std::endl;
                        pos = size_pos + 2;

                        // 打开文件流
                        std::string file_path = snapshot_path + "/" + current_file;
                        current_file_stream.open(file_path, std::ios::binary);
                        if (!current_file_stream.is_open())
                        {
                            std::cerr << "[Replication] Failed to open file " << current_file << " for writing" << std::endl;
                            std::filesystem::remove_all(snapshot_path);
                            connected_to_master_ = false;
                            return;
                        }
                    }
                    else if (current_file_stream.is_open())
                    {
                        // 写入文件内容
                        size_t bytes_to_write = std::min(buffer.size() - pos, static_cast<size_t>(current_file_size));
                        std::cerr << "[Replication] Writing " << bytes_to_write << " bytes to file " << current_file << std::endl;
                        current_file_stream.write(buffer.data() + pos, bytes_to_write);
                        current_file_size -= bytes_to_write;
                        pos += bytes_to_write;

                        // 检查文件是否写入完成
                        if (current_file_size == 0)
                        {
                            std::cerr << "[Replication] File " << current_file << " written successfully" << std::endl;
                            current_file_stream.close();
                            current_file.clear();
                            // 重置文件大小
                            current_file_size = 0;
                        }
                    }
                }

                // 保留未处理的数据
                if (pos < buffer.size())
                {
                    std::cerr << "[Replication] Keeping unprocessed data from position " << pos << " to " << buffer.size() << std::endl;
                    buffer = buffer.substr(pos);
                }
                else
                {
                    std::cerr << "[Replication] Buffer processed completely, clearing" << std::endl;
                    buffer.clear();
                }
            }
        }
        catch (const std::exception &e)
        {
            std::cerr << "[Replication] Failed to receive snapshot: " << e.what() << std::endl;
            CloseConnection(master_fd_);
            master_fd_ = -1;
            connected_to_master_ = false;
        }
    }

    void ReplicationManager::ReceiveWALEntries()
    {
        if (master_fd_ == -1 || !connected_to_master_)
        {
            return;
        }

        try
        {
            // 接收WAL条目数据
            std::string buffer;
            while (true)
            {
                // 接收数据
                std::string data;
                if (!ReceiveData(master_fd_, data))
                {
                    std::cerr << "[Replication] Failed to receive WAL entries" << std::endl;
                    connected_to_master_ = false;
                    return;
                }

                buffer.append(data);

                // 处理缓冲区中的数据
                size_t pos = 0;
                while (pos < buffer.size())
                {
                    // 查找WAL_SYNC命令
                    size_t wal_sync_pos = buffer.find("WAL_SYNC\r\n", pos);
                    if (wal_sync_pos == std::string::npos)
                    {
                        break;
                    }
                    pos = wal_sync_pos + 10; // 跳过 "WAL_SYNC\r\n"

                    // 查找数据大小
                    size_t size_pos = buffer.find("\r\n", pos);
                    if (size_pos == std::string::npos)
                    {
                        break;
                    }

                    // 提取数据大小
                    std::string size_str = buffer.substr(pos, size_pos - pos);
                    size_t data_size = std::stoull(size_str);
                    pos = size_pos + 2;

                    // 检查缓冲区是否有足够的数据
                    if (buffer.size() - pos < data_size)
                    {
                        break;
                    }

                    // 提取WAL条目数据
                    std::string entry_data = buffer.substr(pos, data_size);
                    pos += data_size;

                    // 反序列化WAL条目
                    WALEntry entry = WALEntry::deserialize(entry_data);

                    // 重放WAL条目
                    ReplayWALEntry(entry);

                    // 更新复制位点
                    replication_offset_ = entry.timestamp;
                }

                // 保留未处理的数据
                if (pos < buffer.size())
                {
                    buffer = buffer.substr(pos);
                }
                else
                {
                    buffer.clear();
                }
            }
        }
        catch (const std::exception &e)
        {
            std::cerr << "[Replication] Failed to receive WAL entries: " << e.what() << std::endl;
            connected_to_master_ = false;
        }
    }

    void ReplicationManager::ReplayWALEntry(const WALEntry &entry)
    {
        // 根据WAL条目类型执行相应的操作
        switch (entry.type)
        {
        case WALEntry::Type::PUT:
            storage_->Put(entry.key, entry.value);
            break;
        case WALEntry::Type::DELETE:
            storage_->Remove(entry.key);
            break;
        default:
            break;
        }

        // 更新复制位点
        replication_offset_ = entry.timestamp;
    }

    bool ReplicationManager::SendData(int fd, const std::string &data)
    {
        ssize_t sent = send(fd, data.c_str(), data.size(), 0);
        if (sent == -1)
        {
            std::cerr << "[Replication] Failed to send data: " << strerror(errno) << std::endl;
            return false;
        }
        return sent == data.size();
    }

    bool ReplicationManager::ReceiveData(int fd, std::string &data)
    {
        char buffer[4096];
        ssize_t received = recv(fd, buffer, sizeof(buffer), 0);
        if (received == -1)
        {
            std::cerr << "[Replication] Failed to receive data: " << strerror(errno) << std::endl;
            return false;
        }
        else if (received == 0)
        {
            // 连接关闭
            return false;
        }

        data.append(buffer, received);
        return true;
    }

    void ReplicationManager::CloseConnection(int fd)
    {
        if (fd != -1)
        {
            close(fd);
        }
    }

    // 修改 HandleReplicationCommand 方法，确保它在处理从节点的请求时，正确发送响应，并处理任何可能的错误
    bool ReplicationManager::HandleReplicationCommand(const std::string &command, const std::string &data, std::string &response, int fd, const std::string &addr, uint16_t port)
    {
        if (command == "REPLICA")
        {
            // 从节点请求成为主节点的从节点
            response = "+OK\r\n";
            // 发送响应到从节点
            if (fd != -1)
            {
                if (!SendData(fd, response))
                {
                    std::cerr << "[Replication] Failed to send response for REPLICA command" << std::endl;
                    CloseConnection(fd);
                    return false;
                }
            }
            // 处理从节点连接，但是只有在文件描述符有效的情况下
            if (fd != -1 && !addr.empty() && port != 0)
            {
                HandleSlaveConnection(fd, addr, port);
            }
            else
            {
                std::cerr << "[Replication] Invalid slave connection parameters: fd=" << fd << ", addr=" << addr << ", port=" << port << std::endl;
            }
            return true;
        }
        else if (command == "SNAPSHOT")
        {
            // 从节点请求快照
            response = "+OK\r\n";
            // 发送响应到从节点
            if (fd != -1)
            {
                if (!SendData(fd, response))
                {
                    std::cerr << "[Replication] Failed to send response for SNAPSHOT command" << std::endl;
                    CloseConnection(fd);
                    return false;
                }
            }
            // 发送快照，但是只有在文件描述符有效的情况下
            if (fd != -1 && !addr.empty() && port != 0)
            {
                SendSnapshot(fd, addr, port);
            }
            else
            {
                std::cerr << "[Replication] Invalid snapshot request parameters: fd=" << fd << ", addr=" << addr << ", port=" << port << std::endl;
            }
            return true;
        }
        else if (command == "WAL_SYNC")
        {
            // 主节点发送WAL条目
            // 这里需要处理WAL条目
            response = "+OK\r\n";
            // 发送响应到从节点
            if (fd != -1)
            {
                if (!SendData(fd, response))
                {
                    std::cerr << "[Replication] Failed to send response for WAL_SYNC command" << std::endl;
                    CloseConnection(fd);
                    return false;
                }
            }
            return true;
        }
        else if (command == "HEARTBEAT")
        {
            // 心跳命令
            response = "+OK\r\n";
            // 发送响应到从节点
            if (fd != -1)
            {
                if (!SendData(fd, response))
                {
                    std::cerr << "[Replication] Failed to send response for HEARTBEAT command" << std::endl;
                    CloseConnection(fd);
                    return false;
                }
            }
            return true;
        }
        else
        {
            response = "-ERR unknown replication command\r\n";
            // 发送响应到从节点
            if (fd != -1)
            {
                if (!SendData(fd, response))
                {
                    std::cerr << "[Replication] Failed to send response for unknown command" << std::endl;
                    CloseConnection(fd);
                    return false;
                }
            }
            return false;
        }
    }

    std::string ReplicationManager::GetReplicationStatus() const
    {
        std::stringstream ss;

        if (IsMaster())
        {
            ss << "# Replication\n";
            ss << "role: master\n";
            ss << "slave_count: " << slaves_.size() << "\n";

            std::lock_guard<std::mutex> lock(slaves_mutex_);
            for (size_t i = 0; i < slaves_.size(); ++i)
            {
                const auto &slave = slaves_[i];
                ss << "slave" << i << ": address=" << slave.address << ", port=" << slave.port << ", state=";
                switch (slave.state)
                {
                case SlaveState::CONNECTING:
                    ss << "connecting";
                    break;
                case SlaveState::SYNCING:
                    ss << "syncing";
                    break;
                case SlaveState::RUNNING:
                    ss << "running";
                    break;
                case SlaveState::DISCONNECTED:
                    ss << "disconnected";
                    break;
                }
                ss << ", offset=" << slave.replication_offset << "\n";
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
            // 检查从节点状态
            std::lock_guard<std::mutex> lock(slaves_mutex_);
            for (const auto &slave : slaves_)
            {
                if (slave.state != SlaveState::RUNNING)
                {
                    return false;
                }
            }
            return true;
        }
        else if (IsSlave())
        {
            // 检查是否连接到主节点
            return connected_to_master_;
        }
        return true;
    }
}
