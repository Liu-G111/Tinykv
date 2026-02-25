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

        // 异步读取HTTP请求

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

                // 注册异步读取等待
                event_loop->AddAsyncIOWait(fd_, Core::AsyncOpType::READ,
                                           [this]()
                                           {
                                               this->result_ = read(fd_, buffer_, size_);
                                               if (result_ < 0)
                                               {
                                                   result_ = -errno;
                                               }
                                               // 恢复协程
                                               auto current_coroutine = Core::Coroutine::current();
                                               if (current_coroutine)
                                               {
                                                   current_coroutine->resume();
                                               }
                                           });
            }

            ssize_t await_resume() { return result_; }
        };

        // 异步写入HTTP响应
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

                // 注册异步写入等待
                event_loop->AddAsyncIOWait(fd_, Core::AsyncOpType::WRITE,
                                           [this]()
                                           {
                                               this->result_ = write(fd_, buffer_, size_);
                                               if (result_ < 0)
                                               {
                                                   result_ = -errno;
                                               }
                                               // 恢复协程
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