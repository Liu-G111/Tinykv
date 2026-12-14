#pragma once
#include <memory>
#include <vector>
#include <thread>
#include <atomic>

#include "platform.hpp"
#include "Reactors/event_loop.hpp"
#include "Reactors/LoadBalancer.hpp"
#include "Reactors/SubReactor.hpp"

namespace Reactors
{
    class MainReactor
    {
    private:
        EventLoop main_loop_;
        LoadBalancer& load_balancer_;
        int listen_fd_;
        std::thread::id main_thread_id;
        bool owns_load_balancer_;

    public:
        MainReactor(LoadBalancer &load_balancer)
            : main_loop_(),
              load_balancer_(load_balancer),
              listen_fd_(-1),
              main_thread_id(std::this_thread::get_id()),
              owns_load_balancer_(false)
        {
        }

        MainReactor(int thread_num = std::thread::hardware_concurrency())
            : main_loop_(),
              load_balancer_(*new LoadBalancer(thread_num)),
              listen_fd_(-1),
              main_thread_id(std::this_thread::get_id()),
              owns_load_balancer_(true)
        {
        }

        ~MainReactor()
        {
            if (listen_fd_ >= 0)
            {
                tk_close_fd(listen_fd_);
            }
            if (owns_load_balancer_)
            {
                delete &load_balancer_;
            }
        }

        bool SetListenSocket(int port, int backlog = 1024)
        {
            listen_fd_ = static_cast<int>(socket(AF_INET, SOCK_STREAM, 0));
            if (listen_fd_ < 0)
            {
                return false;
            }

            int opt = 1;
            setsockopt(static_cast<SOCKET>(listen_fd_), SOL_SOCKET, SO_REUSEADDR, (const char*)&opt, sizeof(opt));
#ifdef SO_REUSEPORT
            setsockopt(static_cast<SOCKET>(listen_fd_), SOL_SOCKET, SO_REUSEPORT, (const char*)&opt, sizeof(opt));
#endif

            sockaddr_in addr;
            memset(&addr, 0, sizeof(addr));
            addr.sin_family = AF_INET;
            addr.sin_addr.s_addr = htonl(INADDR_ANY);
            addr.sin_port = htons(static_cast<u_short>(port));

            if (bind(static_cast<SOCKET>(listen_fd_), (sockaddr *)&addr, sizeof(addr)) < 0)
            {
                tk_close_fd(listen_fd_);
                listen_fd_ = -1;
                return false;
            }

            if (listen(static_cast<SOCKET>(listen_fd_), backlog) < 0)
            {
                tk_close_fd(listen_fd_);
                listen_fd_ = -1;
                return false;
            }

            tk_set_nonblocking(listen_fd_);

            main_loop_.UpdateChannel(
                listen_fd_,
                EventLoop::kReadEvent,
                std::bind(&MainReactor::OnAccept, this, listen_fd_));

            return true;
        }

        void Start()
        {
            main_loop_.Run();
        }

        void Stop()
        {
            main_loop_.Stop();
        }

        void OnAccept(int listen_fd)
        {
            sockaddr_in client_addr;
#ifdef _WIN32
            int client_len = sizeof(client_addr);
#else
            socklen_t client_len = sizeof(client_addr);
#endif

            while (true)
            {
                int client_fd = static_cast<int>(accept(static_cast<SOCKET>(listen_fd_), (sockaddr *)&client_addr, &client_len));
                if (client_fd < 0)
                {
#ifdef _WIN32
                    if (TK_ERR == TK_WOULDBLOCK)
#else
                    if (errno == EAGAIN || errno == EWOULDBLOCK)
#endif
                    {
                        break;
                    }
                    else
                    {
                        std::cerr << "[MainReactor] accept error: " << TK_ERR << std::endl;
#ifndef _WIN32
                        // EMFILE/ENFILE/EBADF/EINVAL 不是瞬时错误，继续 accept 只会
                        // 在水平触发的 epoll 里原地空转，先把本轮循环让出去。
                        if (TK_ERR == EMFILE || TK_ERR == ENFILE ||
                            TK_ERR == EBADF || TK_ERR == EINVAL)
                        {
                            break;
                        }
#endif
                        continue;
                    }
                }

                std::cerr << "[MainReactor] Accepted fd=" << client_fd << std::endl;

                SetSocketOptions(client_fd);

                SubReactor *target = load_balancer_.Select();
                if (target)
                {
                    target->AddConnection(client_fd, client_addr);
                }
                else
                {
                    tk_close_fd(client_fd);
                }
            }
        }

    private:
        void SetSocketOptions(int fd)
        {
            int yes = 1;
            setsockopt(static_cast<SOCKET>(fd), IPPROTO_TCP, TCP_NODELAY, (const char*)&yes, sizeof(yes));
            setsockopt(static_cast<SOCKET>(fd), SOL_SOCKET, SO_KEEPALIVE, (const char*)&yes, sizeof(yes));
        }
    };
}
