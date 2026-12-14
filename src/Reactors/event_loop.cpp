#include "Reactors/event_loop.hpp"
#include <iostream>
#include <cerrno>
#include <cstring>
#include <chrono>
#include <thread>

#ifdef _WIN32
#ifndef FD_SETSIZE
#define FD_SETSIZE 4096
#endif
#include <winsock2.h>
#include <ws2tcpip.h>
#else
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <unistd.h>
#endif

namespace Reactors
{
    Reactors::EventLoop *Reactors::EventLoop::global_event_loop_ = nullptr;
    thread_local Reactors::EventLoop *Reactors::EventLoop::current_event_loop_ = nullptr;

    EventLoop *EventLoop::GetCurrentEventLoop()
    {
        return current_event_loop_;
    }

    void EventLoop::SetGlobalEventLoop(EventLoop *loop)
    {
        global_event_loop_ = loop;
    }

#ifdef _WIN32
    EventLoop::EventLoop()
        : wakeup_fd_(-1),
          wakeup_write_fd_(-1),
          looping_(false),
          quit_(false)
    {
        max_fd_ = 0;
        FD_ZERO(&read_fds_);
        FD_ZERO(&write_fds_);

        // Create a loopback TCP socket pair for wakeup
        SOCKET lsock = socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        addr.sin_port = 0;
        bind(lsock, (sockaddr*)&addr, sizeof(addr));
        listen(lsock, 1);
        int len = sizeof(addr);
        getsockname(lsock, (sockaddr*)&addr, &len);

        SOCKET read_sock = socket(AF_INET, SOCK_STREAM, IPPROTO_TCP);
        connect(read_sock, (sockaddr*)&addr, sizeof(addr));
        SOCKET write_sock = accept(lsock, nullptr, nullptr);
        closesocket(lsock);

        wakeup_fd_ = static_cast<int>(read_sock);
        wakeup_write_fd_ = static_cast<int>(write_sock);

        // Set both to non-blocking
        u_long mode = 1;
        ioctlsocket(read_sock, FIONBIO, &mode);
        ioctlsocket(write_sock, FIONBIO, &mode);

        UpdateChannel(wakeup_fd_, kReadEvent, [this](int)
                      { HandleWakeup(); });
    }

    EventLoop::~EventLoop()
    {
        tk_close_fd(wakeup_fd_);
        tk_close_fd(wakeup_write_fd_);
    }

#else

    EventLoop::EventLoop()
        : wakeup_fd_(-1),
          looping_(false),
          quit_(false)
    {
        epoll_fd_ = epoll_create1(EPOLL_CLOEXEC);
        wakeup_fd_ = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
        // epoll_wait 的事件缓冲区必须预先分配：空 vector 的 data() 是 nullptr，
        // 会让 epoll_wait(epfd, nullptr, 0, timeout) 每次都返回 EINVAL(-1)，
        // 事件循环空转 100% CPU 且永远收不到任何事件（连接堆在 accept 队列里）。
        active_events_.resize(1024);
        UpdateChannel(wakeup_fd_, kReadEvent, [this](int)
                      { HandleWakeup(); });
    }

    EventLoop::~EventLoop()
    {
        close(epoll_fd_);
        close(wakeup_fd_);
    }

#endif

    void EventLoop::Run()
    {
        current_event_loop_ = this;
        looping_ = true;
        quit_ = false;
        Loop();
        looping_ = false;
    }

    void EventLoop::Stop()
    {
        quit_ = true;
        if (looping_)
        {
            WakeUp();
        }
    }

    void EventLoop::QueueInLoop(const std::function<void()> &task)
    {
        pending_tasks_.enqueue(task);
        WakeUp();
    }

    void EventLoop::WakeUp()
    {
#ifdef _WIN32
        char one = 1;
        send(static_cast<SOCKET>(wakeup_write_fd_), &one, 1, 0);
#else
        uint64_t one = 1;
        write(wakeup_fd_, &one, sizeof(one));
#endif
    }

    void EventLoop::UpdateChannel(int fd, EventType events, const EventCallback &read_cb, const EventCallback &write_cb)
    {
        auto it = channels_.find(fd);
        if (it == channels_.end())
        {
            channels_[fd] = {fd, events, read_cb, write_cb};
        }
        else
        {
            it->second.events = events;
            it->second.read_callback = read_cb;
            it->second.write_callback = write_cb;
        }

#ifndef _WIN32
        struct epoll_event ev;
        memset(&ev, 0, sizeof(ev));
        ev.data.fd = fd;
        ev.events = static_cast<uint32_t>(events);

        if (it == channels_.end())
        {
            epoll_ctl(epoll_fd_, EPOLL_CTL_ADD, fd, &ev);
        }
        else
        {
            epoll_ctl(epoll_fd_, EPOLL_CTL_MOD, fd, &ev);
        }
#endif
    }

    void EventLoop::RemoveChannel(int fd)
    {
        auto it = channels_.find(fd);
        if (it != channels_.end())
        {
#ifndef _WIN32
            epoll_ctl(epoll_fd_, EPOLL_CTL_DEL, fd, nullptr);
#endif
            channels_.erase(it);
        }
    }

    void EventLoop::HandleWakeup()
    {
#ifdef _WIN32
        char buf[64];
        recv(static_cast<SOCKET>(wakeup_fd_), buf, sizeof(buf), 0);
#else
        uint64_t one = 0;
        read(wakeup_fd_, &one, sizeof(one));
#endif
    }

    void EventLoop::DoPendingTasks()
    {
        std::function<void()> task;
        while (pending_tasks_.try_dequeue(task))
        {
            task();
        }
    }

    void EventLoop::ResumeCoroutines()
    {
        std::vector<std::shared_ptr<Utils::Coroutine::Coroutine>> batch_coroutines;
        std::shared_ptr<Utils::Coroutine::Coroutine> coroutine;

        while (batch_coroutines.size() < 100 && coroutines_.try_dequeue(coroutine))
        {
            batch_coroutines.push_back(coroutine);
        }

        for (auto &coroutine : batch_coroutines)
        {
            if (coroutine && !coroutine->done())
            {
                coroutine->resume();
                if (!coroutine->done())
                {
                    coroutines_.enqueue(coroutine);
                }
            }
        }
    }

    void EventLoop::checkAsyncIO(int fd, uint32_t events)
    {
        std::lock_guard<std::mutex> lock(async_io_mutex_);

        auto it = async_io_waiters_.find(fd);
        if (it != async_io_waiters_.end())
        {
            for (auto &wait : it->second)
            {
                if ((events & kReadEvent && wait.op_type == Utils::Asyn::AsyncOpType::READ) ||
                    (events & kWriteEvent && wait.op_type == Utils::Asyn::AsyncOpType::WRITE))
                {
                    wait.callback();
                }
            }

            it->second.erase(
                std::remove_if(it->second.begin(), it->second.end(),
                               [events, this](const AsyncIOWait &wait)
                               {
                                   return (events & kReadEvent && wait.op_type == Utils::Asyn::AsyncOpType::READ) ||
                                          (events & kWriteEvent && wait.op_type == Utils::Asyn::AsyncOpType::WRITE);
                               }),
                it->second.end());
        }
    }

    void EventLoop::AddCoroutine(std::shared_ptr<Utils::Coroutine::Coroutine> coroutine)
    {
        coroutines_.enqueue(coroutine);
        WakeUp();
    }

    void EventLoop::Loop()
    {
#ifdef _WIN32
        while (!quit_)
        {
            FD_ZERO(&read_fds_);
            FD_ZERO(&write_fds_);
            max_fd_ = 0;

            fd_set error_fds;
            FD_ZERO(&error_fds);

            for (auto &[fd, channel] : channels_)
            {
                if (channel.events & kReadEvent)
                {
                    FD_SET(static_cast<SOCKET>(fd), &read_fds_);
                }
                if (channel.events & kWriteEvent)
                {
                    FD_SET(static_cast<SOCKET>(fd), &write_fds_);
                }
                FD_SET(static_cast<SOCKET>(fd), &error_fds);
                if (fd > max_fd_) max_fd_ = fd;
            }

            if (channels_.empty())
            {
                DoPendingTasks();
                ResumeCoroutines();
                Sleep(1);
                continue;
            }

            fd_set read_set = read_fds_;
            fd_set write_set = write_fds_;
            fd_set error_set = error_fds;

            timeval tv;
            tv.tv_sec = 0;
            tv.tv_usec = 100000;

            int num_events = select(0, &read_set, &write_set, &error_set, &tv);

            if (num_events > 0)
            {
                for (auto &[fd, channel] : channels_)
                {
                    uint32_t revents = 0;

                    if (FD_ISSET(static_cast<SOCKET>(fd), &read_set))
                        revents |= kReadEvent;
                    if (FD_ISSET(static_cast<SOCKET>(fd), &write_set))
                        revents |= kWriteEvent;
                    if (FD_ISSET(static_cast<SOCKET>(fd), &error_set))
                        revents |= kErrorEvent;

                    if (revents == 0) continue;

                    checkAsyncIO(fd, revents);

                    if ((revents & kReadEvent) && channel.read_callback)
                    {
                        channel.read_callback(fd);
                    }
                    if ((revents & kWriteEvent) && channel.write_callback)
                    {
                        channel.write_callback(fd);
                    }
                    if (revents & kErrorEvent)
                    {
                        if (channel.read_callback)
                            channel.read_callback(fd);
                        else if (channel.write_callback)
                            channel.write_callback(fd);
                    }
                }
            }

            DoPendingTasks();
            ResumeCoroutines();
        }
#else
        while (!quit_)
        {
            int num_events = epoll_wait(epoll_fd_, active_events_.data(), static_cast<int>(active_events_.size()), 100);

            if (num_events > 0)
            {
                for (int i = 0; i < num_events; ++i)
                {
                    int fd = active_events_[i].data.fd;
                    auto it = channels_.find(fd);
                    if (it != channels_.end())
                    {
                        uint32_t revents = active_events_[i].events;
                        checkAsyncIO(fd, revents);

                        if (revents & EPOLLIN && it->second.read_callback)
                        {
                            it->second.read_callback(fd);
                        }
                        if (revents & EPOLLOUT && it->second.write_callback)
                        {
                            it->second.write_callback(fd);
                        }
                        if (revents & EPOLLERR)
                        {
                            if (it->second.read_callback)
                                it->second.read_callback(fd);
                            else if (it->second.write_callback)
                                it->second.write_callback(fd);
                        }
                    }
                }

                if (static_cast<size_t>(num_events) == active_events_.size())
                {
                    active_events_.resize(active_events_.size() * 2);
                }
            }
            else if (num_events < 0)
            {
                // 不要静默 continue：EINVAL/EBADF 会变成死循环空转，
                // 这里至少打日志并让出 CPU，避免把问题掩盖成"客户端卡住"。
                if (errno == EINTR)
                {
                    continue;
                }
                std::cerr << "[EventLoop] epoll_wait error: " << strerror(errno) << std::endl;
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }

            DoPendingTasks();
            ResumeCoroutines();
        }
#endif
    }

    void EventLoop::AddAsyncIOWait(int fd, Utils::Asyn::AsyncOpType op_type,
                                   const std::function<void()> &callback)
    {
        std::lock_guard<std::mutex> lock(async_io_mutex_);

        EventLoop::EventType events = EventLoop::kNoneEvent;
        if (op_type == Utils::Asyn::AsyncOpType::READ)
        {
            events = EventLoop::kReadEvent;
        }
        else if (op_type == Utils::Asyn::AsyncOpType::WRITE)
        {
            events = EventLoop::kWriteEvent;
        }

        if (channels_.find(fd) == channels_.end())
        {
            UpdateChannel(fd, events);
        }
        else
        {
            auto &channel = channels_[fd];
            if ((channel.events & events) != events)
            {
                channel.events = static_cast<EventLoop::EventType>(channel.events | events);
                UpdateChannel(fd, channel.events, channel.read_callback, channel.write_callback);
            }
        }

        async_io_waiters_[fd].emplace_back(op_type, callback);
    }

    void EventLoop::RemoveAsyncIOWait(int fd, Utils::Asyn::AsyncOpType op_type)
    {
        std::lock_guard<std::mutex> lock(async_io_mutex_);

        auto it = async_io_waiters_.find(fd);
        if (it != async_io_waiters_.end())
        {
            it->second.erase(
                std::remove_if(it->second.begin(), it->second.end(),
                               [op_type](const AsyncIOWait &wait)
                               {
                                   return wait.op_type == op_type;
                               }),
                it->second.end());

            if (it->second.empty())
            {
                async_io_waiters_.erase(it);

                auto channel_it = channels_.find(fd);
                if (channel_it != channels_.end() &&
                    channel_it->second.read_callback == nullptr &&
                    channel_it->second.write_callback == nullptr)
                {
                    RemoveChannel(fd);
                }
            }
        }
    }
}
