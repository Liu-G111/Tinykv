#include "Reactors/event_loop.hpp"
#include <iostream>

namespace Reactors
{
    // 全局事件循环指针
    Reactors::EventLoop *Reactors::EventLoop::global_event_loop_ = nullptr;
    thread_local Reactors::EventLoop *Reactors::EventLoop::current_event_loop_ = nullptr;
    EventLoop *EventLoop::GetCurrentEventLoop()
    {
        return current_event_loop_;
    }
    // 设置全局事件循环
    void EventLoop::SetGlobalEventLoop(EventLoop *loop)
    {
        global_event_loop_ = loop;
    }

    EventLoop::EventLoop()
        : epoll_fd_(epoll_create1(EPOLL_CLOEXEC)),
          wakeup_fd_(eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC)),
          looping_(false),
          quit_(false),
          active_events_(16)
    {
        UpdateChannel(wakeup_fd_, kReadEvent, [this](int)
                      { HandleWakeup(); });
    }

    EventLoop::~EventLoop()
    {
        close(epoll_fd_);
        close(wakeup_fd_);
    }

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
        uint64_t one = 1;
        write(wakeup_fd_, &one, sizeof(one));
    }

    // 事件注册
    void EventLoop::UpdateChannel(int fd, EventType events, const EventCallback &read_cb, const EventCallback &write_cb)
    {
        struct epoll_event ev;
        memset(&ev, 0, sizeof(ev));
        ev.data.fd = fd;
        ev.events = static_cast<uint32_t>(events);

        auto it = channels_.find(fd);
        if (it == channels_.end())
        {
            channels_[fd] = {fd, events, read_cb, write_cb};
            epoll_ctl(epoll_fd_, EPOLL_CTL_ADD, fd, &ev);
        }
        else
        {
            it->second.events = events;
            it->second.read_callback = read_cb;
            it->second.write_callback = write_cb;
            epoll_ctl(epoll_fd_, EPOLL_CTL_MOD, fd, &ev);
        }
    }

    // 事件注销
    void EventLoop::RemoveChannel(int fd)
    {
        auto it = channels_.find(fd);
        if (it != channels_.end())
        {
            epoll_ctl(epoll_fd_, EPOLL_CTL_DEL, fd, nullptr);
            channels_.erase(it);
        }
    }

    // 处理唤醒事件
    void EventLoop::HandleWakeup()
    {
        uint64_t one = 0;
        read(wakeup_fd_, &one, sizeof(one));
    }

    // 处理挂起任务
    void EventLoop::DoPendingTasks()
    {
        std::function<void()> task;

        while (pending_tasks_.try_dequeue(task))
        {
            task();
        }
    }

    // 恢复协程
    // 恢复协程
    void EventLoop::ResumeCoroutines()
    {
        std::vector<std::shared_ptr<Utils::Coroutine::Coroutine>> batch_coroutines;
        std::shared_ptr<Utils::Coroutine::Coroutine> coroutine;

        // 批量获取协程，减少队列操作次数
        while (batch_coroutines.size() < 100 && coroutines_.try_dequeue(coroutine))
        {
            batch_coroutines.push_back(coroutine);
        }

        // 处理获取到的协程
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

    // 检查异步I/O等待
    void EventLoop::checkAsyncIO(int fd, uint32_t events)
    {
        std::lock_guard<std::mutex> lock(async_io_mutex_);

        auto it = async_io_waiters_.find(fd);
        if (it != async_io_waiters_.end())
        {
            for (auto &wait : it->second)
            {
                if ((events & EPOLLIN && wait.op_type == Utils::Asyn::AsyncOpType::READ) ||
                    (events & EPOLLOUT && wait.op_type == Utils::Asyn::AsyncOpType::WRITE))
                {
                    wait.callback(); // 触发异步I/O回调
                }
            }

            // 清理已触发的等待
            it->second.erase(
                std::remove_if(it->second.begin(), it->second.end(),
                               [events](const AsyncIOWait &wait)
                               {
                                   return (events & EPOLLIN && wait.op_type == Utils::Asyn::AsyncOpType::READ) ||
                                          (events & EPOLLOUT && wait.op_type == Utils::Asyn::AsyncOpType::WRITE);
                               }),
                it->second.end());
        }
    }

    // 添加协程到事件循环
    void EventLoop::AddCoroutine(std::shared_ptr<Utils::Coroutine::Coroutine> coroutine)
    {
        coroutines_.enqueue(coroutine);
        
        WakeUp(); // 唤醒事件循环以处理新协程
    }

    // 事件循环 核心函数
    void EventLoop::Loop()
    {
        while (!quit_)
        {
            int num_events = epoll_wait(epoll_fd_, active_events_.data(), static_cast<int>(active_events_.size()), 100);

            if (num_events > 0)
            {
                // 处理活跃事件
                for (int i = 0; i < num_events; ++i)
                {
                    int fd = active_events_[i].data.fd;
                    auto it = channels_.find(fd);
                    if (it != channels_.end())
                    {
                        uint32_t revents = active_events_[i].events;
                        // 检查异步I/O等待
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

                // 扩容
                if (static_cast<size_t>(num_events) == active_events_.size())
                {
                    active_events_.resize(active_events_.size() * 2);
                }
            }
            else if (num_events == -1)
            {
                // 处理错误
                continue;
            }

            // 处理待处理任务
            DoPendingTasks();

            // 恢复协程
            ResumeCoroutines();
        }
    }

    // 添加异步I/O等待
    void EventLoop::AddAsyncIOWait(int fd, Utils::Asyn::AsyncOpType op_type,
                                   const std::function<void()> &callback)
    {
        std::lock_guard<std::mutex> lock(async_io_mutex_);

        // 确保文件描述符已注册到epoll
        EventLoop::EventType events = EventLoop::kNoneEvent;
        if (op_type == Utils::Asyn::AsyncOpType::READ)
        {
            events = EventLoop::kReadEvent;
        }
        else if (op_type == Utils::Asyn::AsyncOpType::WRITE)
        {
            events = EventLoop::kWriteEvent;
        }

        // 如果文件描述符尚未注册，先注册到epoll
        if (channels_.find(fd) == channels_.end())
        {
            UpdateChannel(fd, events);
        }
        else
        {
            // 如果已注册，确保包含所需的事件类型
            auto &channel = channels_[fd];
            if ((channel.events & events) != events)
            {
                channel.events = static_cast<EventLoop::EventType>(channel.events | events);
                UpdateChannel(fd, channel.events, channel.read_callback, channel.write_callback);
            }
        }

        async_io_waiters_[fd].emplace_back(op_type, callback);
    }

    // 移除异步I/O等待
    void EventLoop::RemoveAsyncIOWait(int fd, Utils::Asyn::AsyncOpType op_type)
    {
        std::lock_guard<std::mutex> lock(async_io_mutex_);

        auto it = async_io_waiters_.find(fd);
        if (it != async_io_waiters_.end())
        {
            // 移除指定操作类型的等待
            it->second.erase(
                std::remove_if(it->second.begin(), it->second.end(),
                               [op_type](const AsyncIOWait &wait)
                               {
                                   return wait.op_type == op_type;
                               }),
                it->second.end());

            // 如果没有更多等待，清理映射
            if (it->second.empty())
            {
                async_io_waiters_.erase(it);

                // 如果文件描述符没有其他用途，从epoll中移除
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