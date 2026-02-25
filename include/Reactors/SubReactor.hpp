#pragma once
#include <memory>
#include <unordered_map>
#include <atomic>
#include <vector>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <unistd.h>
#include <iostream>

#include "utils/coroutine/Coroutine.hpp"
#include "Reactors/event_loop.hpp"
#include "protocol/commondParse.hpp"

namespace Reactors
{
    struct TcpConnection;
    using TcpConnectionPtr = std::shared_ptr<struct TcpConnection>;

    struct TcpConnection
    {
        int fd;
        sockaddr_in client_addr;
        std::unique_ptr<CommandProcessor> command_processor;
        bool closed = false; // 连接是否已关闭
        std::string read_buffer;

        TcpConnection(int fd_, const sockaddr_in &addr_, const std::shared_ptr<core::LSMtree> &storage, const std::shared_ptr<core::ReplicationManager> &replication_manager = nullptr)
            : fd(fd_), client_addr(addr_) {
            char addr_str[INET_ADDRSTRLEN];
            inet_ntop(AF_INET, &addr_.sin_addr, addr_str, sizeof(addr_str));
            command_processor = std::make_unique<CommandProcessor>(storage, replication_manager, fd_, std::string(addr_str), ntohs(addr_.sin_port));
        }
    };

    class SubReactor
    {
    private:
        EventLoop sub_loop_;
        std::unordered_map<int, TcpConnectionPtr> connections_;
        std::atomic<size_t> connection_count_{0};

        // 待处理连接队列
        moodycamel::ConcurrentQueue<std::pair<int, sockaddr_in>> pending_fds_;
        
        // LSM树实例
        std::shared_ptr<core::LSMtree> storage_;
        
        // 复制管理器实例
        std::shared_ptr<core::ReplicationManager> replication_manager_;

    public:
        SubReactor(const std::shared_ptr<core::LSMtree> &storage, const std::shared_ptr<core::ReplicationManager> &replication_manager = nullptr, const std::string &root_dir = "");
        ~SubReactor();

        // 启动子Reactor的事件循环
        void Start();

        // 停止子Reactor的事件循环
        void Stop();

        size_t GetConnectionCount() const;

        // 添加新连接
        void AddConnection(int client_fd, const sockaddr_in &addr);

        void HandlePendingConnections();

        EventLoop *GetEventLoop()
        {
            return &sub_loop_;
        }

    private:
        // 为新连接创建处理逻辑
        void CreateConnection(int fd, const sockaddr_in &addr);

        // 处理连接的协程函数
        void HandleConnection(TcpConnectionPtr conn);

        // 发送响应的协程函数
        void SendResponse(TcpConnectionPtr conn, const std::string &response);

        // 关闭连接
        void CloseConnection(TcpConnectionPtr conn);

        // 设置非阻塞
        void SetNonBlocking(int fd);

        // 设置TCP_NODELAY
        void SetTcpNoDelay(int fd);

        // 读事件处理
        void OnRead(TcpConnectionPtr conn);
    };
}
