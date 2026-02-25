#include "Reactors/SubReactor.hpp"
#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/tcp.h>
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

    // 启动子Reactor的事件循环
    void SubReactor::Start()
    {
        sub_loop_.Run();
    }

    // 停止子Reactor的事件循环
    void SubReactor::Stop()
    {
        // 停止事件循环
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
            close(client_fd);
        }
    }

    // 处理待处理的连接
    void SubReactor::HandlePendingConnections()
    {
        constexpr size_t BATCH_SIZE = 32;
        std::pair<int, sockaddr_in> connections[BATCH_SIZE];

        try
        {
            // 批量出队连接
            size_t count = pending_fds_.try_dequeue_bulk(connections, BATCH_SIZE);

            for (size_t i = 0; i < count; ++i)
            {
                auto [fd, addr] = connections[i];

                // 安全检查
                if (fd < 0)
                {
                    continue; // 跳过无效的文件描述符
                }

                CreateConnection(fd, addr);
            }

            // 如果队列中还有更多连接，继续处理
            if (count == BATCH_SIZE)
            {
                sub_loop_.QueueInLoop([this]()
                                      { HandlePendingConnections(); });
            }
        }
        catch (const std::exception &e)
        {
            // 处理异常（如日志记录）
        }
    }

    // 为新连接创建处理逻辑
    void SubReactor::CreateConnection(int fd, const sockaddr_in &addr)
    {
        // 检查连接是否已经存在
        if (connections_.find(fd) != connections_.end())
        {
            return; // 连接已存在，避免重复添加
        }
        auto conn = std::make_shared<TcpConnection>(fd, addr, storage_, replication_manager_);

        conn->read_buffer.clear();
        // 设置非阻塞和TCP_NODELAY
        SetNonBlocking(fd);
        SetTcpNoDelay(fd);
        // 注册读事件
        sub_loop_.UpdateChannel(fd, EventLoop::EventType::kReadEvent, std::bind(&SubReactor::OnRead, this, conn));

        connections_[fd] = conn;
        connection_count_.fetch_add(1, std::memory_order_release);
    }

    // 读事件处理
    void SubReactor::OnRead(TcpConnectionPtr conn)
    {
        char buff[4096];
        int nread = read(conn->fd, buff, sizeof(buff));

        if (nread <= 0)
        {
            if (errno == EAGAIN || errno == EWOULDBLOCK)
            {
                return;
            }
            CloseConnection(conn);
            return;
        }

        // 将新读取的数据追加到缓冲区
        conn->read_buffer.append(buff, nread);

        // 使用事件循环的队列异步处理连接
        sub_loop_.QueueInLoop([this, conn]() {
            HandleConnection(conn);
        });
    }

    // 处理连接的协程函数
    void SubReactor::HandleConnection(TcpConnectionPtr conn)
    {
        try
        {
            if (conn->read_buffer.empty() || conn->closed)
            {
                return;
            }

            // 使用CommandProcessor处理请求
            std::string response;
            bool success = conn->command_processor->ProcessRequest(conn->read_buffer, response);
            if (success)
            {
                // 发送响应
                SendResponse(conn, response);
                // 清空已处理的请求数据
                conn->read_buffer.clear();
            }
            // 即使处理失败，也不要阻塞，继续处理下一个请求
        } catch (const std::exception &e) {
            std::cerr << "HandleConnection failed: " << e.what() << std::endl;
            CloseConnection(conn);
        }
    }

    // 设置非阻塞
    void SubReactor::SetNonBlocking(int fd)
    {
        int flags = fcntl(fd, F_GETFL, 0);
        fcntl(fd, F_SETFL, flags | O_NONBLOCK);
    }

    // 设置TCP_NODELAY
    void SubReactor::SetTcpNoDelay(int fd)
    {
        int opt = 1;
        setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &opt, sizeof(opt));
    }

    // 发送响应的协程函数
    void SubReactor::SendResponse(TcpConnectionPtr conn, const std::string &response)
    {
        try
        {
            const char* data = response.data();
            size_t remaining = response.size();
            
            while (remaining > 0)
            {
                ssize_t n = write(conn->fd, data, remaining);
                if (n < 0)
                {
                    if (errno == EAGAIN || errno == EWOULDBLOCK)
                    {
                        // 非阻塞模式下资源暂时不可用，等待下一次写事件
                        return;
                    }
                    else
                    {
                        // 其他错误，关闭连接
                        CloseConnection(conn);
                        return;
                    }
                }
                else if (n == 0)
                {
                    // 连接关闭
                    CloseConnection(conn);
                    return;
                }
                else
                {
                    // 更新已发送数据量
                    data += n;
                    remaining -= n;
                }
            }
        } catch (const std::exception &e)
        {
            std::cerr << "SendResponse failed: " << e.what() << std::endl;
            CloseConnection(conn);
        }
    }

    // 关闭连接
    void SubReactor::CloseConnection(TcpConnectionPtr conn)
    {
        if (conn->closed)
        {
            return;
        }
        conn->closed = true;
        
        // 移除事件监听
        sub_loop_.RemoveChannel(conn->fd);
        
        // 关闭文件描述符
        close(conn->fd);
        
        // 从连接映射中移除
        connections_.erase(conn->fd);
        
        // 减少连接计数
        connection_count_.fetch_sub(1, std::memory_order_release);
    }

}