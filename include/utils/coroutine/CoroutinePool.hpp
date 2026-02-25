#pragma once
#include <vector>
#include <queue>
#include <functional>
#include <mutex>
#include <condition_variable>
#include <atomic>
#include "utils/coroutine/Coroutine.hpp"

namespace Utils::Coroutine
{
    class CoroutinePool
    {
    public:
        using Task = std::function<void()>;

        // 构造函数：创建指定数量的协程
        explicit CoroutinePool(size_t pool_size = 10);

        // 析构函数：停止并销毁所有协程
        ~CoroutinePool();

        // 禁止拷贝和移动
        CoroutinePool(const CoroutinePool &) = delete;
        CoroutinePool &operator=(const CoroutinePool &) = delete;
        CoroutinePool(CoroutinePool &&) = delete;
        CoroutinePool &operator=(CoroutinePool &&) = delete;

        // 提交任务到协程池
        void Submit(Task task);

        // 停止协程池
        void Stop();

        // 获取当前协程池大小
        size_t Size() const { return pool_size_; }

        // 获取当前等待的任务数量
        size_t TaskCount() const;

    private:
        // 工作协程函数：循环获取并执行任务
        Coroutine Worker();

        // 协程池大小
        size_t pool_size_;

        // 停止标志
        std::atomic<bool> stop_;

        // 任务队列
        std::queue<Task> task_queue_;

        // 保护任务队列的互斥锁
        mutable std::mutex task_mutex_;

        // 任务条件变量
        std::condition_variable task_cv_;

        // 协程列表
        std::vector<std::shared_ptr<Coroutine>> coroutines_;
    };
}