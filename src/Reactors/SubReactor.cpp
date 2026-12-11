#include "Reactors/SubReactor.hpp"
#include "core/LSMtree.hpp"

namespace Reactors
{
    SubReactor::SubReactor(const std::shared_ptr<core::LSMtree> &storage, const std::shared_ptr<core::ReplicationManager> &replication_manager, const std::string &root_dir)
        : sub_loop_(),
          connections_(),
          pending_fds_(1024),
          storage_(storage),
          replication_manager_(replication_manager)
    {
    }

    SubReactor::~SubReactor()
    {
        Stop();
    }

    void SubReactor::Start()
    {
        sub_loop_.Run();
    }

    void SubReactor::Stop()
    {
        sub_loop_.Stop();
    }

    size_t SubReactor::GetConnectionCount() const
    {
        return connection_count_.load(std::memory_order_acquire);
    }

    void SubReactor::AddConnection(int client_fd, const sockaddr_in &addr)
    {
        if (client_fd < 0)
        {
            return;
        }

        try
        {
            pending_fds_.enqueue(std::make_pair(client_fd, addr));

            sub_loop_.QueueInLoop([this]()
                                  { HandlePendingConnections(); });
        }
        catch (const std::exception &e)
        {
            tk_close_fd(client_fd);
        }
    }

    void SubReactor::HandlePendingConnections()
    {
        constexpr size_t BATCH_SIZE = 32;
        std::pair<int, sockaddr_in> connections[BATCH_SIZE];

        try
        {
            size_t count = pending_fds_.try_dequeue_bulk(connections, BATCH_SIZE);

            for (size_t i = 0; i < count; ++i)
            {
                auto [fd, addr] = connections[i];

                if (fd < 0)
                {
                    continue;
                }

                CreateConnection(fd, addr);
            }

            if (count == BATCH_SIZE)
            {
                sub_loop_.QueueInLoop([this]()
                                      { HandlePendingConnections(); });
            }
        }
        catch (const std::exception &e)
        {
        }
    }

    void SubReactor::CreateConnection(int fd, const sockaddr_in &addr)
    {
        if (connections_.find(fd) != connections_.end())
        {
            return;
        }
        auto conn = std::make_shared<TcpConnection>(fd, addr, storage_, replication_manager_);

        conn->read_buffer.clear();
        SetNonBlocking(fd);
        SetTcpNoDelay(fd);
        sub_loop_.UpdateChannel(fd, EventLoop::EventType::kReadEvent, std::bind(&SubReactor::OnRead, this, conn));

        connections_[fd] = conn;
        connection_count_.fetch_add(1, std::memory_order_release);
    }

    void SubReactor::OnRead(TcpConnectionPtr conn)
    {
        char buff[4096];
        int nread = static_cast<int>(recv(static_cast<SOCKET>(conn->fd), buff, sizeof(buff), 0));

        if (nread <= 0)
        {
#ifdef _WIN32
            if (TK_ERR == TK_WOULDBLOCK)
#else
            if (errno == EAGAIN || errno == EWOULDBLOCK)
#endif
            {
                return;
            }
            CloseConnection(conn);
            return;
        }

        conn->read_buffer.append(buff, nread);

        sub_loop_.QueueInLoop([this, conn]()
                              { HandleConnection(conn); });
    }

    void SubReactor::HandleConnection(TcpConnectionPtr conn)
    {
        try
        {
            if (conn->read_buffer.empty() || conn->closed)
            {
                return;
            }

            std::string response;
            bool success = conn->command_processor->ProcessRequest(conn->read_buffer, response);
            if (success)
            {
                SendResponse(conn, response);
                conn->read_buffer.clear();
            }
        }
        catch (const std::exception &e)
        {
            std::cerr << "HandleConnection failed: " << e.what() << std::endl;
            CloseConnection(conn);
        }
    }

    void SubReactor::SetNonBlocking(int fd)
    {
        tk_set_nonblocking(fd);
    }

    void SubReactor::SetTcpNoDelay(int fd)
    {
        int opt = 1;
        setsockopt(static_cast<SOCKET>(fd), IPPROTO_TCP, TCP_NODELAY, (const char*)&opt, sizeof(opt));
    }

    void SubReactor::SendResponse(TcpConnectionPtr conn, const std::string &response)
    {
        try
        {
            const char* data = response.data();
            size_t remaining = response.size();

            while (remaining > 0)
            {
                ssize_t n = send(static_cast<SOCKET>(conn->fd), data, static_cast<int>(remaining), 0);
                if (n < 0)
                {
#ifdef _WIN32
                    if (TK_ERR == TK_WOULDBLOCK)
#else
                    if (errno == EAGAIN || errno == EWOULDBLOCK)
#endif
                    {
                        return;
                    }
                    else
                    {
                        CloseConnection(conn);
                        return;
                    }
                }
                else if (n == 0)
                {
                    CloseConnection(conn);
                    return;
                }
                else
                {
                    data += n;
                    remaining -= n;
                }
            }
        }
        catch (const std::exception &e)
        {
            std::cerr << "SendResponse failed: " << e.what() << std::endl;
            CloseConnection(conn);
        }
    }

    void SubReactor::CloseConnection(TcpConnectionPtr conn)
    {
        if (conn->closed)
        {
            return;
        }
        conn->closed = true;

        sub_loop_.RemoveChannel(conn->fd);

        // 复制连接由 ReplicationManager 持有：由它在 io_mutex 下关闭 fd，
        // 避免与快照/增量发送线程并发操作同一个 socket
        if (replication_manager_ && replication_manager_->OwnsFd(conn->fd))
        {
            replication_manager_->CloseSlaveConnection(conn->fd);
        }
        else
        {
            tk_close_fd(conn->fd);
        }

        connections_.erase(conn->fd);

        connection_count_.fetch_sub(1, std::memory_order_release);
    }
}
