#include "protocol/commondParse.hpp"
#include <sstream>
#include <algorithm>
#include <cctype>
#include <iostream>

CommandProcessor::CommandProcessor(const std::shared_ptr<core::LSMtree> &storage, const std::shared_ptr<core::ReplicationManager> &replication_manager, int fd, const std::string &addr, uint16_t port)
    : storage_(storage), replication_manager_(replication_manager), fd_(fd), addr_(addr), port_(port)
{
    // 注册命令处理函数
    RegisterCommands();
}

void CommandProcessor::RegisterCommands()
{
    // 注册SET命令处理函数
    command_table_["SET"] = [this](const protocol::Request &request, protocol::Response &response) {
        this->cmd_set(request, response);
    };
    
    // 注册GET命令处理函数
    command_table_["GET"] = [this](const protocol::Request &request, protocol::Response &response) {
        this->cmd_get(request, response);
    };
    
    // 注册DEL命令处理函数
    command_table_["DEL"] = [this](const protocol::Request &request, protocol::Response &response) {
        this->cmd_del(request, response);
    };
    
    // 注册SCAN命令处理函数
    command_table_["SCAN"] = [this](const protocol::Request &request, protocol::Response &response) {
        this->cmd_scan(request, response);
    };
    
    // 注册EXISTS命令处理函数
    command_table_["EXISTS"] = [this](const protocol::Request &request, protocol::Response &response) {
        this->cmd_exists(request, response);
    };
    
    // 注册PING命令处理函数
    command_table_["PING"] = [this](const protocol::Request &request, protocol::Response &response) {
        this->cmd_ping(request, response);
    };
    
    // 注册INFO命令处理函数
    command_table_["INFO"] = [this](const protocol::Request &request, protocol::Response &response) {
        this->cmd_info(request, response);
    };
    
    // 注册PUT命令作为SET的别名
    command_table_["PUT"] = command_table_["SET"];
    
    // 注册REMOVE命令作为DEL的别名
    command_table_["REMOVE"] = command_table_["DEL"];
    
    // 注册复制相关命令
    command_table_["REPLICA"] = [this](const protocol::Request &request, protocol::Response &response) {
        this->cmd_replica(request, response);
    };
    
    command_table_["SNAPSHOT"] = [this](const protocol::Request &request, protocol::Response &response) {
        this->cmd_snapshot(request, response);
    };
    
    command_table_["WAL_SYNC"] = [this](const protocol::Request &request, protocol::Response &response) {
        this->cmd_wal_sync(request, response);
    };
    
    command_table_["HEARTBEAT"] = [this](const protocol::Request &request, protocol::Response &response) {
        this->cmd_heartbeat(request, response);
    };

    command_table_["SNAPSHOT_ACK"] = [this](const protocol::Request &request, protocol::Response &response) {
        this->cmd_snapshot_ack(request, response);
    };
}

bool CommandProcessor::ProcessRequest(std::string &request_bytes, std::string &response_bytes)
{
    // 将请求字节添加到解析器缓冲区
    parser_.AppendData(request_bytes);
    
    // 清空输入缓冲区，因为数据已经被复制到parser的缓冲区中
    request_bytes.clear();
    
    // 解析请求
    protocol::Request request;
    if (!parser_.ParseRequest(request)) {
        // 解析失败，可能是因为数据不完整，返回false但不生成错误响应
        return false;
    }
    
    // 处理请求
    protocol::Response response;
    ProcessRequest(request, response);
    
    // 序列化响应
    response_bytes = parser_.SerializeResponse(response);
    
    // 移除已解析的数据
    parser_.RemoveParsedData();
    
    return true;
}

void CommandProcessor::ProcessRequest(const protocol::Request &request, protocol::Response &response)
{
    // 获取请求的参数列表
    const auto &args = request.GetArgs();
    if (args.empty()) {
        response.SetStatus(protocol::ResponseStatus::ERROR);
        response.SetMessage("Empty request");
        return;
    }
    
    // 获取命令名称（第一个参数）
    std::string command = args[0];

    // std::string command = protocol::RequestTypeToString(request.GetType());
    
    // 转换为大写
    std::transform(command.begin(), command.end(), command.begin(), 
                   [](unsigned char c) { return std::toupper(c); });
    
    // 查找命令处理函数
    auto it = command_table_.find(command);
    if (it != command_table_.end()) {
        // 调用命令处理函数
        it->second(request, response);
    } else {
        // 命令未找到
        response.SetStatus(protocol::ResponseStatus::ERROR);
        response.SetMessage("Unknown command: " + command);
    }
}

void CommandProcessor::cmd_set(const protocol::Request &request, protocol::Response &response)
{
    // 获取键和值
    const std::string &key = request.GetKey();
    const std::string &value = request.GetValue();
    
    // 从库只读：复制写入走 ApplyReplicatedEntry，不经过命令层
    if (replication_manager_ && replication_manager_->IsSlave()) {
        response.SetStatus(protocol::ResponseStatus::ERROR);
        response.SetMessage("READONLY You can't write against a read only replica.");
        return;
    }

    // 检查参数
    if (key.empty() || value.empty()) {
        response.SetStatus(protocol::ResponseStatus::ERROR);
        response.SetMessage("Invalid arguments for SET command");
        return;
    }
    
    // 调用LSM树的Put方法
    bool success = storage_->Put(key, value);
    
    // 设置响应
    if (success) {
        response.SetStatus(protocol::ResponseStatus::OK);
        response.SetMessage("OK");
    } else {
        response.SetStatus(protocol::ResponseStatus::SERVER_ERROR);
        response.SetMessage("Failed to execute SET command");
    }
}

void CommandProcessor::cmd_get(const protocol::Request &request, protocol::Response &response)
{
    // 获取键
    const std::string &key = request.GetKey();
    
    // 检查参数
    if (key.empty()) {
        response.SetStatus(protocol::ResponseStatus::ERROR);
        response.SetMessage("Invalid arguments for GET command");
        return;
    }
    
    // 调用LSM树的Get方法
    auto result = storage_->Get(key);
    
    // 设置响应
    if (result.has_value()) {
        response.SetStatus(protocol::ResponseStatus::OK);
        response.SetValue(result.value());
    } else {
        response.SetStatus(protocol::ResponseStatus::NOT_FOUND);
    }
}

void CommandProcessor::cmd_del(const protocol::Request &request, protocol::Response &response)
{
    // 获取键
    const std::string &key = request.GetKey();
    
    // 从库只读
    if (replication_manager_ && replication_manager_->IsSlave()) {
        response.SetStatus(protocol::ResponseStatus::ERROR);
        response.SetMessage("READONLY You can't write against a read only replica.");
        return;
    }

    // 检查参数
    if (key.empty()) {
        response.SetStatus(protocol::ResponseStatus::ERROR);
        response.SetMessage("Invalid arguments for DEL command");
        return;
    }
    
    // 调用LSM树的Remove方法
    bool success = storage_->Remove(key);
    
    // 设置响应
    if (success) {
        response.SetStatus(protocol::ResponseStatus::OK);
        response.SetMessage("OK");
    } else {
        response.SetStatus(protocol::ResponseStatus::SERVER_ERROR);
        response.SetMessage("Failed to execute DEL command");
    }
}

void CommandProcessor::cmd_scan(const protocol::Request &request, protocol::Response &response)
{
    // 获取扫描参数
    const std::string &start_key = request.GetStartKey();
    const std::string &end_key = request.GetEndKey();
    int count = request.GetCount();
    
    // 调用LSM树的Scan方法
    auto results = storage_->Scan(start_key, end_key);
    
    // 设置响应
    if (!results.empty()) {
        response.SetStatus(protocol::ResponseStatus::OK);
        response.SetScanResults(results);
    } else {
        response.SetStatus(protocol::ResponseStatus::OK);
    }
}

void CommandProcessor::cmd_exists(const protocol::Request &request, protocol::Response &response)
{
    // 获取键
    const std::string &key = request.GetKey();
    
    // 检查参数
    if (key.empty()) {
        response.SetStatus(protocol::ResponseStatus::ERROR);
        response.SetMessage("Invalid arguments for EXISTS command");
        return;
    }
    
    // 调用LSM树的Get方法
    auto result = storage_->Get(key);
    
    // 设置响应
    if (result.has_value()) {
        response.SetStatus(protocol::ResponseStatus::OK);
        response.SetValue("1");
    } else {
        response.SetStatus(protocol::ResponseStatus::OK);
        response.SetValue("0");
    }
}

void CommandProcessor::cmd_ping(const protocol::Request &request, protocol::Response &response)
{
    // PING命令直接返回PONG
    response.SetStatus(protocol::ResponseStatus::OK);
    response.SetMessage("PONG");
}

void CommandProcessor::cmd_info(const protocol::Request &request, protocol::Response &response)
    {
        // 获取LSM树的统计信息
        auto stats = storage_->get_statistics();
        
        // 构建INFO响应
        std::stringstream ss;
        ss << "# Server\n";
        ss << "version: 1.0.0\n";
        ss << "# Storage\n";
        ss << "memtable_size: " << stats.memtable_size << "\n";
        ss << "memtable_entries: " << stats.memtable_entries << "\n";
        ss << "immutable_memtables: " << stats.immutable_memtables << "\n";
        ss << "sequence_number: " << stats.sequence_number << "\n";
        ss << "# Levels\n";
        for (size_t i = 0; i < stats.level_sizes.size(); ++i)
        {
            ss << "level" << i << "_size: " << stats.level_sizes[i] << "\n";
            ss << "level" << i << "_tables: " << stats.level_tables[i] << "\n";
        }
        
        // 添加复制状态信息
        if (replication_manager_)
        {
            ss << replication_manager_->GetReplicationStatus();
        }
        
        // 设置响应
        response.SetStatus(protocol::ResponseStatus::OK);
        response.SetValue(ss.str());
    }

void CommandProcessor::cmd_replica(const protocol::Request &request, protocol::Response &response)
{
    if (!replication_manager_)
    {
        response.SetStatus(protocol::ResponseStatus::ERROR);
        response.SetMessage("Replication manager not initialized");
        return;
    }

    std::cerr << "CommandProcessor::cmd_replica: Handling REPLICA command" << std::endl;

    for (const auto &arg : request.GetArgs())
    {
        std::cerr << arg << " ";
    }
    std::cerr << std::endl;
    // 处理从节点请求成为主节点的从节点
    std::string response_str;
    bool success = replication_manager_->HandleReplicationCommand("REPLICA", "", response_str, fd_, addr_, port_);
    
    if (success)
    {
        // HandleReplicationCommand 已经同步发过裸 +OK，这里不要再发第二次
        response.SetSilent(true);
    }
    else
    {
        response.SetStatus(protocol::ResponseStatus::ERROR);
        response.SetMessage("Failed to handle replica request");
    }
}

void CommandProcessor::cmd_snapshot(const protocol::Request &request, protocol::Response &response)
{
    if (!replication_manager_)
    {
        response.SetStatus(protocol::ResponseStatus::ERROR);
        response.SetMessage("Replication manager not initialized");
        return;
    }

    std::cerr << "CommandProcessor::cmd_snapshot: Handling SNAPSHOT command" << std::endl;
    // 处理从节点请求快照
    std::string response_str;
    bool success = replication_manager_->HandleReplicationCommand("SNAPSHOT", "", response_str, fd_, addr_, port_);
    
    if (success)
    {
        response.SetSilent(true);
    }
    else
    {
        response.SetStatus(protocol::ResponseStatus::ERROR);
        response.SetMessage("Failed to handle snapshot request");
    }
}

void CommandProcessor::cmd_wal_sync(const protocol::Request &request, protocol::Response &response)
{
    if (!replication_manager_)
    {
        response.SetStatus(protocol::ResponseStatus::ERROR);
        response.SetMessage("Replication manager not initialized");
        return;
    }

    std::cerr << "CommandProcessor::cmd_wal_sync: Handling WAL_SYNC command" << std::endl;
    // 处理WAL条目同步
    std::string response_str;
    bool success = replication_manager_->HandleReplicationCommand("WAL_SYNC", "", response_str, fd_, addr_, port_);
    
    if (success)
    {
        response.SetSilent(true);
    }
    else
    {
        response.SetStatus(protocol::ResponseStatus::ERROR);
        response.SetMessage("Failed to handle WAL sync request");
    }
}

void CommandProcessor::cmd_heartbeat(const protocol::Request &request, protocol::Response &response)
{
    if (!replication_manager_)
    {
        response.SetStatus(protocol::ResponseStatus::ERROR);
        response.SetMessage("Replication manager not initialized");
        return;
    }

    // 处理心跳命令
    std::string response_str;
    bool success = replication_manager_->HandleReplicationCommand("HEARTBEAT", "", response_str, fd_, addr_, port_);
    
    // 心跳不需要任何应答字节
    response.SetSilent(true);
}

void CommandProcessor::cmd_snapshot_ack(const protocol::Request &request, protocol::Response &response)
{
    if (!replication_manager_)
    {
        response.SetStatus(protocol::ResponseStatus::ERROR);
        response.SetMessage("Replication manager not initialized");
        return;
    }

    // 从库落盘完成：主库把 WAIT_ACK 置为 RUNNING，之后才开始发增量 WAL
    replication_manager_->HandleSnapshotAck(fd_);
    response.SetSilent(true);
}
