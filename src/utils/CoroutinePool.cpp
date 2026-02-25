
#include <iostream>
#include "utils/coroutine/CoroutinePool.hpp"
#include "Reactors/event_loop.hpp"

namespace Utils::Coroutine
{
    CoroutinePool::CoroutinePool(size_t pool_size)
        : pool_size_(pool_size), stop_(false)
    {
        // 预先创建指定数量的协程
        for (size_t i = 0; i < pool_size_; ++i)
        {
            auto coroutine = std::make_shared<Coroutine>(Worker());
            coroutines_.push_back(coroutine);

            // 获取当前线程的事件循环，如果没有则创建一个
            auto event_loop = Reactors::EventLoop::GetCurrentEventLoop();
            if (!event_loop)
            {
                // 如果没有事件循环，这里可以根据项目实际情况处理
                // 例如：使用全局事件循环或抛出异常
                throw std::runtime_error("No event loop found for coroutine pool");
            }

            coroutine->set_event_loop(event_loop);
            event_loop->AddCoroutine(coroutine);
        }
    }

    CoroutinePool::~CoroutinePool()
    {
        Stop();
    }

    void CoroutinePool::Submit(Task task)
    {
        if (stop_)
        {
            throw std::runtime_error("Coroutine pool has been stopped");
        }

        {
            std::lock_guard<std::mutex> lock(task_mutex_);
            task_queue_.push(std::move(task));
        }

        // 通知一个协程有新任务
        task_cv_.notify_one();
    }

    void CoroutinePool::Stop()
    {
        stop_ = true;

        // 唤醒所有协程，让它们退出
        task_cv_.notify_all();

        // 等待所有协程完成
        for (auto &coroutine : coroutines_)
        {
            // 这里可以根据项目实际情况处理
            // 例如：等待协程完成或强制销毁
        }

        coroutines_.clear();
    }

    size_t CoroutinePool::TaskCount() const
    {
        std::lock_guard<std::mutex> lock(task_mutex_);
        return task_queue_.size();
    }

    Coroutine CoroutinePool::Worker()
    {
        while (!stop_)
        {
            Task task;

            // 从任务队列获取任务
            {
                std::unique_lock<std::mutex> lock(task_mutex_);
                // 等待直到有任务或停止
                task_cv_.wait(lock, [this]()
                              { return stop_ || !task_queue_.empty(); });

                if (stop_ && task_queue_.empty())
                {
                    co_return;
                }

                if (!task_queue_.empty())
                {
                    task = std::move(task_queue_.front());
                    task_queue_.pop();
                }
            }

            // 执行任务
            if (task)
            {
                task();
            }

            // 协程挂起，等待下一次调度
            co_await std::suspend_always{};
        }

        co_return;
    }
}