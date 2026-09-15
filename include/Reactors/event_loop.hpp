#pragma once
#include <vector>
#include <unordered_map>
#include <functional>
#include <string.h> // for memset
#include <memory>
#include <mutex>
#include <atomic>

#include "platform.hpp"

#include "utils/coroutine/Coroutine.hpp"
#include "utils/concurrentqueue.h"
#include "utils/asyn/AsyncIO.hpp"

#ifdef _WIN32
#include <winsock2.h>
#include <ws2tcpip.h>
#else
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <unistd.h>
#endif

namespace Reactors
{
    class EventLoop
    {
    public:
        using EventCallback = std::function<void(int)>;
        using TimerCallback = std::function<void()>;

        enum EventType
        {
            kNoneEvent = 0,
#ifdef _WIN32
            kReadEvent = 1,
            kWriteEvent = 2,
            kErrorEvent = 4,
#else
            kReadEvent = EPOLLIN,
            kWriteEvent = EPOLLOUT,
            kErrorEvent = EPOLLERR
#endif
        };

        EventLoop();
        ~EventLoop();

        EventLoop(const EventLoop &) = delete;
        EventLoop &operator=(const EventLoop &) = delete;
        EventLoop(EventLoop &&) = delete;
        EventLoop &operator=(EventLoop &&) = delete;

        void Run();
        void Stop();
        void QueueInLoop(const std::function<void()> &task);
        void WakeUp();
        int GetWakeupFd() const { return wakeup_fd_; }

        void UpdateChannel(int fd, EventType events, const EventCallback &read_cb = nullptr, const EventCallback &write_cb = nullptr);
        void RemoveChannel(int fd);

    private:
        void HandleWakeup();
        void DoPendingTasks();
        void ResumeCoroutines();
        void Loop();
        void checkAsyncIO(int fd, uint32_t events);

    public:
        void AddCoroutine(std::shared_ptr<Utils::Coroutine::Coroutine> coroutine);
        void AddAsyncIOWait(int fd, Utils::Asyn::AsyncOpType op_type,
                            const std::function<void()> &callback);
        void RemoveAsyncIOWait(int fd, Utils::Asyn::AsyncOpType op_type);
        static void SetGlobalEventLoop(EventLoop *loop);
        static EventLoop *GetCurrentEventLoop();

    private:
        static EventLoop *global_event_loop_;
        static thread_local EventLoop *current_event_loop_;

        int wakeup_fd_;
#ifdef _WIN32
        int wakeup_write_fd_;
#endif
        std::atomic<bool> looping_;
        std::atomic<bool> quit_;

        struct Channel
        {
            int fd;
            EventType events;
            EventCallback read_callback;
            EventCallback write_callback;
        };

        std::unordered_map<int, Channel> channels_;

#ifdef _WIN32
        // Windows: use select() with manual fd tracking
        fd_set read_fds_;
        fd_set write_fds_;
        int max_fd_;
#else
        int epoll_fd_;
        std::vector<epoll_event> active_events_;
#endif

        moodycamel::ConcurrentQueue<std::function<void()>> pending_tasks_;
        moodycamel::ConcurrentQueue<std::shared_ptr<Utils::Coroutine::Coroutine>> coroutines_;

        struct AsyncIOWait
        {
            Utils::Asyn::AsyncOpType op_type;
            std::function<void()> callback;
        };
        std::unordered_map<int, std::vector<AsyncIOWait>> async_io_waiters_;
        std::mutex async_io_mutex_;
    };
}
