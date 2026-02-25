#pragma once

#include <string>
#include <vector>
#include <sys/socket.h>
#include <netinet/in.h>

#include "client/resp_parser.hpp"

namespace client {

// 客户端类
class TinykvClient {
private:
    int sockfd_;
    struct sockaddr_in server_addr_;
    bool connected_;
    
public:
    /**
     * 构造函数
     * @param ip 服务器IP地址
     * @param port 服务器端口
     */
    TinykvClient(const std::string& ip, int port);
    
    /**
     * 析构函数
     */
    ~TinykvClient();
    
    /**
     * 连接到服务器
     * @return 是否连接成功
     */
    bool Connect();
    
    /**
     * 断开与服务器的连接
     */
    void Disconnect();
    
    /**
     * 发送命令
     * @param command_parts 命令部分
     * @return 服务器响应
     */
    std::string SendCommand(const std::vector<std::string>& command_parts);
    
    /**
     * 检查连接状态
     * @return 是否已连接
     */
    bool IsConnected() const;
};

// 命令处理器
class CommandHandler {
private:
    TinykvClient& client_;
    bool running_;
    
public:
    /**
     * 构造函数
     * @param client 客户端实例
     */
    CommandHandler(TinykvClient& client);
    
    /**
     * 析构函数
     */
    ~CommandHandler();
    
    /**
     * 启动命令处理循环
     */
    void Start();
    
    /**
     * 停止命令处理循环
     */
    void Stop();
    
private:
    /**
     * 处理命令
     * @param line 命令行
     */
    void ProcessCommand(const std::string& line);
    
    /**
     * 分割命令
     * @param line 命令行
     * @return 命令部分
     */
    std::vector<std::string> SplitCommand(const std::string& line);
};

} // namespace client