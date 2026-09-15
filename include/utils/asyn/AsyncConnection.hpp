#pragma once

#include "utils/asyn/AsyncIO.hpp"
#include <coroutine>
#include <string>

namespace Utils::Asyn
{
    class AsyncConnection
    {
        int fd_;
    public:
        AsyncConnection(int fd) : fd_(fd) {}

        struct ReadAwaiter
        {
            int fd_;
            char *buffer_;
            size_t size_;
            ssize_t result_;

            ReadAwaiter(int fd, char *buffer, size_t size)
                : fd_(fd), buffer_(buffer), size_(size), result_(0) {}

            bool await_ready() { return false; }

            void await_suspend(std::coroutine_handle<void> handle)
            {
                auto current_coroutine = Core::Coroutine::current();
                if (!current_coroutine)
                    return;

                auto event_loop = current_coroutine->get_event_loop();
                if (!event_loop)
                    return;

                event_loop->AddAsyncIOWait(fd_, Core::AsyncOpType::READ,
                                           [this]()
                                           {
                                               this->result_ = recv(static_cast<SOCKET>(fd_), buffer_, static_cast<int>(size_), 0);
                                               if (result_ < 0)
                                               {
#ifdef _WIN32
                                                   result_ = -static_cast<ssize_t>(TK_ERR);
#else
                                                   result_ = -errno;
#endif
                                               }
                                               auto current_coroutine = Core::Coroutine::current();
                                               if (current_coroutine)
                                               {
                                                   current_coroutine->resume();
                                               }
                                           });
            }

            ssize_t await_resume() { return result_; }
        };

        struct WriteAwaiter
        {
            int fd_;
            const char *buffer_;
            size_t size_;
            ssize_t result_;

            WriteAwaiter(int fd, const char *buffer, size_t size)
                : fd_(fd), buffer_(buffer), size_(size), result_(0) {}

            bool await_ready() { return false; }

            void await_suspend(std::coroutine_handle<void> handle)
            {
                auto current_coroutine = Core::Coroutine::current();
                if (!current_coroutine)
                    return;

                auto event_loop = current_coroutine->get_event_loop();
                if (!event_loop)
                    return;

                event_loop->AddAsyncIOWait(fd_, Core::AsyncOpType::WRITE,
                                           [this]()
                                           {
                                               this->result_ = send(static_cast<SOCKET>(fd_), buffer_, static_cast<int>(size_), 0);
                                               if (result_ < 0)
                                               {
#ifdef _WIN32
                                                   result_ = -static_cast<ssize_t>(TK_ERR);
#else
                                                   result_ = -errno;
#endif
                                               }
                                               auto current_coroutine = Core::Coroutine::current();
                                               if (current_coroutine)
                                               {
                                                   current_coroutine->resume();
                                               }
                                           });
            }

            ssize_t await_resume() { return result_; }
        };
    };
}
