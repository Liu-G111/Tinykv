/*
Core::Coroutine：用于表示无返回值（void）的协程任务；
Core::Task<T>：用于表示有返回值（类型为 T）的协程任务
*/
#pragma once

#include <coroutine>
#include <functional>
#include <memory>
#include <thread>

namespace Reactors
{
    class EventLoop;
}

namespace Utils::Coroutine
{
    class Coroutine
    {
    public:
        struct promise_type
        {
            Coroutine get_return_object()
            {
                return Coroutine{std::coroutine_handle<promise_type>::from_promise(*this)};               
            }

            std::suspend_always initial_suspend() { return {}; }
            std::suspend_always final_suspend() noexcept {
                Coroutine::current_ = nullptr;
                return {}; 
            }
            void return_void() {}
            void unhandled_exception() { std::terminate(); }
        };

        Coroutine(std::coroutine_handle<promise_type> handle)
            : handle_(handle), event_loop_(nullptr) {}

        // 移动构造函数
        Coroutine(Coroutine &&other) noexcept
            : handle_(other.handle_), event_loop_(other.event_loop_)
        {
            other.handle_ = std::coroutine_handle<promise_type>{};
            other.event_loop_ = nullptr;
        }

        // 移动赋值运算符
        Coroutine &operator=(Coroutine &&other) noexcept
        {
            if (this != &other)
            {
                if (handle_)
                {
                    handle_.destroy();
                }
                handle_ = other.handle_;
                event_loop_ = other.event_loop_;
                other.handle_ = std::coroutine_handle<promise_type>{};
                other.event_loop_ = nullptr;
            }
            return *this;
        }

        // 禁止拷贝
        Coroutine(const Coroutine &) = delete;
        Coroutine &operator=(const Coroutine &) = delete;

        ~Coroutine()
        {
            if (handle_)
            {
                handle_.destroy();
                handle_ = std::coroutine_handle<promise_type>{};
            }
        }

        bool resume()
        {
            // 协程是否已经结束
            if (handle_ && !handle_.done())
            {
                // 在恢复协程前设置当前协程
                auto * prev_coroutine = current_;
                current_ = this;

                handle_.resume();

                current_ = prev_coroutine;
                return true;
            }
            return false;
        }

        bool done() const
        {
            return !handle_ || handle_.done();
        }

        explicit operator bool() const
        {
            return static_cast<bool>(handle_);
        }

        // 设置事件循环
        void set_event_loop(Reactors::EventLoop *loop)
        {
            event_loop_ = loop;
        }

        // 获取事件循环
        Reactors::EventLoop *get_event_loop() const
        {
            return event_loop_;
        }

        // 获取当前协程
        static Coroutine *current()
        {
            return current_;
        }

    private:
        std::coroutine_handle<promise_type> handle_;
        Reactors::EventLoop *event_loop_;

        static thread_local Coroutine *current_;
    };

    inline thread_local Coroutine *Coroutine::current_ = nullptr;

    // 协程任务封装
    template <typename T = void>
    class Task
    {
    public:
        struct promise_type
        {
            Task get_return_object()
            {
                return Task{std::coroutine_handle<promise_type>::from_promise(*this)};
            }

            std::suspend_always initial_suspend() { return {}; }
            std::suspend_always final_suspend() noexcept { return {}; }

            void return_value(T value) { value_ = value; }
            void unhandled_exception() { std::terminate(); }

            T value_;
        };

        std::coroutine_handle<promise_type> handle_;

        Task(std::coroutine_handle<promise_type> handle) : handle_(handle) {}
        ~Task()
        {
            if (handle_)
                handle_.destroy();
        }

        T get()
        {
            while (!handle_.done())
            {
                handle_.resume();
            }
            return std::move(handle_.promise().value_);
        }
    };
}