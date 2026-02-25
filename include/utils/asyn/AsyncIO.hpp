#pragma once
#include <coroutine>
#include <functional>
#include <sys/epoll.h>
#include <unistd.h>
#include <errno.h>
#include "../coroutine/Coroutine.hpp"

// 前向声明
namespace Reactors
{
    class EventLoop;
}

namespace Utils::Asyn
{

    // 异步I/O操作类型
    enum class AsyncOpType
    {
        READ,
        WRITE
    };

    // 异步I/O等待器
    class AsyncIOAwaiter
    {
        int fd_;
        AsyncOpType op_type_;
        void *buffer_;
        size_t size_;
        ssize_t result_;
        std::coroutine_handle<void> handle_;
        Reactors::EventLoop *event_loop_;

    public:
        AsyncIOAwaiter(int fd, AsyncOpType op_type, void *buffer, size_t size)
            : fd_(fd), op_type_(op_type), buffer_(buffer), size_(size), result_(-1), event_loop_(nullptr) {}

        bool await_ready() noexcept
        {
            // 立即尝试非阻塞操作
            if (op_type_ == AsyncOpType::READ)
            {
                this->result_ = read(fd_, buffer_, size_);
                return this->result_ >= 0 || (errno != EAGAIN && errno != EWOULDBLOCK);
            }
            else
            {
                this->result_ = write(fd_, buffer_, size_);
                return this->result_ >= 0 || (errno != EAGAIN && errno != EWOULDBLOCK);
            }
        }

        void await_suspend(std::coroutine_handle<void> handle) noexcept
        {
            handle_ = handle;
            // 获取当前协程对象
            auto current_coroutine = Utils::Coroutine::Coroutine::current();
            if (current_coroutine)
            {
                // 我们需要找到包含这个 handle_ 的 Coroutine 对象
                // 但由于我们无法从 handle_ 直接获取 Coroutine 对象，
                // 我们只能使用 current_coroutine
                // 注意：这假设 current_coroutine 就是我们要恢复的协程
            }
            // 注册到事件循环，等待I/O就绪
            RegisterIOCallback();
        }

        ssize_t await_resume() const noexcept
        {
            return result_;
        }

    private:
        void RegisterIOCallback(); // 实现在 AsyncIO.cpp 中

        void OnIOReady();
    };

    // 异步读取操作
    inline AsyncIOAwaiter async_read(int fd, void *buffer, size_t size)
    {
        return AsyncIOAwaiter(fd, AsyncOpType::READ, buffer, size);
    }

    // 异步写入操作
    inline AsyncIOAwaiter async_write(int fd, const void *buffer, size_t size)
    {
        return AsyncIOAwaiter(fd, AsyncOpType::WRITE, const_cast<void *>(buffer), size);
    }
}