#pragma once
#include <memory>
#include <unordered_map>
#include <atomic>
#include <vector>
#include <iostream>

#include "platform.hpp"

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
        bool closed = false;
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

        moodycamel::ConcurrentQueue<std::pair<int, sockaddr_in>> pending_fds_;

        std::shared_ptr<core::LSMtree> storage_;
        std::shared_ptr<core::ReplicationManager> replication_manager_;

    public:
        SubReactor(const std::shared_ptr<core::LSMtree> &storage, const std::shared_ptr<core::ReplicationManager> &replication_manager = nullptr, const std::string &root_dir = "");
        ~SubReactor();

        void Start();
        void Stop();
        size_t GetConnectionCount() const;
        void AddConnection(int client_fd, const sockaddr_in &addr);
        void HandlePendingConnections();

        EventLoop *GetEventLoop()
        {
            return &sub_loop_;
        }

    private:
        void CreateConnection(int fd, const sockaddr_in &addr);
        void HandleConnection(TcpConnectionPtr conn);
        void SendResponse(TcpConnectionPtr conn, const std::string &response);
        void CloseConnection(TcpConnectionPtr conn);
        void SetNonBlocking(int fd);
        void SetTcpNoDelay(int fd);
        void OnRead(TcpConnectionPtr conn);
    };
}
