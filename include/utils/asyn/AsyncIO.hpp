#pragma once
#include <coroutine>
#include <functional>
#include "platform.hpp"
#include "../coroutine/Coroutine.hpp"

#ifdef _WIN32
#ifndef FD_SETSIZE
#define FD_SETSIZE 4096
#endif
#include <winsock2.h>
#else
#include <sys/epoll.h>
#include <unistd.h>
#include <errno.h>
#endif

namespace Reactors
{
    class EventLoop;
}

namespace Utils::Asyn
{
    enum class AsyncOpType
    {
        READ,
        WRITE
    };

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
            if (op_type_ == AsyncOpType::READ)
            {
                this->result_ = recv(static_cast<SOCKET>(fd_), static_cast<char*>(buffer_), static_cast<int>(size_), 0);
#ifdef _WIN32
                return this->result_ >= 0 || (TK_ERR != TK_WOULDBLOCK);
#else
                return this->result_ >= 0 || (errno != EAGAIN && errno != EWOULDBLOCK);
#endif
            }
            else
            {
                this->result_ = send(static_cast<SOCKET>(fd_), static_cast<const char*>(buffer_), static_cast<int>(size_), 0);
#ifdef _WIN32
                return this->result_ >= 0 || (TK_ERR != TK_WOULDBLOCK);
#else
                return this->result_ >= 0 || (errno != EAGAIN && errno != EWOULDBLOCK);
#endif
            }
        }

        void await_suspend(std::coroutine_handle<void> handle) noexcept
        {
            handle_ = handle;
            auto current_coroutine = Utils::Coroutine::Coroutine::current();
            if (current_coroutine)
            {
            }
            RegisterIOCallback();
        }

        ssize_t await_resume() const noexcept
        {
            return result_;
        }

    private:
        void RegisterIOCallback();
        void OnIOReady();
    };

    inline AsyncIOAwaiter async_read(int fd, void *buffer, size_t size)
    {
        return AsyncIOAwaiter(fd, AsyncOpType::READ, buffer, size);
    }

    inline AsyncIOAwaiter async_write(int fd, const void *buffer, size_t size)
    {
        return AsyncIOAwaiter(fd, AsyncOpType::WRITE, const_cast<void *>(buffer), size);
    }
}
