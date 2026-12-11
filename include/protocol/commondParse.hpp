#pragma once
#include <string>
#include <unordered_map>
#include <functional>
#include <vector>
#include <optional>
#include "core/LSMtree.hpp"
#include "core/ReplicationManager.hpp"
#include "protocol/Request.hpp"
#include "protocol/Response.hpp"
#include "protocol/Parser.hpp"

// 命令处理器类，集成RESP协议与LSM树
class CommandProcessor
{
private:
    // 命令处理函数表
    std::unordered_map<std::string, std::function<void(const protocol::Request&, protocol::Response&)>> command_table_;
    
    // LSM树实例指针
    std::shared_ptr<core::LSMtree> storage_;
    
    // 复制管理器实例指针
    std::shared_ptr<core::ReplicationManager> replication_manager_;
    
    // RESP协议解析器
    protocol::Parser parser_;

    int fd_;
    const std::string addr_;
    uint16_t port_;

    public :
    /**
     * 构造函数
     * @param storage LSM树实例
     * @param replication_manager 复制管理器实例
     */
    CommandProcessor(const std::shared_ptr<core::LSMtree> &storage, const std::shared_ptr<core::ReplicationManager> &replication_manager = nullptr, int fd = -1, const std::string &addr = "", uint16_t port = 0);

    ~CommandProcessor() = default;
    
    /**
     * 处理RESP请求，生成RESP响应
     * @param request_bytes 请求字节流
     * @param response_bytes 响应字节流
     * @return 是否成功处理
     */
    bool ProcessRequest(std::string &request_bytes, std::string &response_bytes);
    
    /**
     * 处理请求对象，生成响应对象
     * @param request 请求对象
     * @param response 响应对象
     */
    void ProcessRequest(const protocol::Request &request, protocol::Response &response);

private:
    /**
     * 注册所有命令处理函数
     */
    void RegisterCommands();
    
    /**
     * SET命令处理
     * @param request 请求对象
     * @param response 响应对象
     */
    void cmd_set(const protocol::Request &request, protocol::Response &response);
    
    /**
     * GET命令处理
     * @param request 请求对象
     * @param response 响应对象
     */
    void cmd_get(const protocol::Request &request, protocol::Response &response);
    
    /**
     * DEL命令处理
     * @param request 请求对象
     * @param response 响应对象
     */
    void cmd_del(const protocol::Request &request, protocol::Response &response);
    
    /**
     * SCAN命令处理
     * @param request 请求对象
     * @param response 响应对象
     */
    void cmd_scan(const protocol::Request &request, protocol::Response &response);
    
    /**
     * EXISTS命令处理
     * @param request 请求对象
     * @param response 响应对象
     */
    void cmd_exists(const protocol::Request &request, protocol::Response &response);
    
    /**
     * PING命令处理
     * @param request 请求对象
     * @param response 响应对象
     */
    void cmd_ping(const protocol::Request &request, protocol::Response &response);
    
    /**
     * INFO命令处理
     * @param request 请求对象
     * @param response 响应对象
     */
    void cmd_info(const protocol::Request &request, protocol::Response &response);
    
    /**
     * REPLICA命令处理
     * @param request 请求对象
     * @param response 响应对象
     */
    void cmd_replica(const protocol::Request &request, protocol::Response &response);
    
    /**
     * SNAPSHOT命令处理
     * @param request 请求对象
     * @param response 响应对象
     */
    void cmd_snapshot(const protocol::Request &request, protocol::Response &response);
    
    /**
     * WAL_SYNC命令处理
     * @param request 请求对象
     * @param response 响应对象
     */
    void cmd_wal_sync(const protocol::Request &request, protocol::Response &response);
    
    /**
     * HEARTBEAT命令处理
     * @param request 请求对象
     * @param response 响应对象
     */
    void cmd_heartbeat(const protocol::Request &request, protocol::Response &response);

    /**
     * SNAPSHOT_ACK 命令处理（从库确认快照已落盘）
     */
    void cmd_snapshot_ack(const protocol::Request &request, protocol::Response &response);
};