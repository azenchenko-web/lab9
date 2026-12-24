#pragma once
#include <cstddef>
#include <functional>
#include <future>
#include <memory>
#include <stdexcept>
#include <thread>
#include <type_traits>
#include <vector>
#include "SafeQueue.hpp"

class ThreadPool {
public:
    explicit ThreadPool(std::size_t threads = std::thread::hardware_concurrency()) {
        if (threads == 0) {
            threads = 1;
        }
        workers_.reserve(threads);
        for (std::size_t i = 0; i < threads; ++i) {
            workers_.emplace_back([this] { worker_loop(); });
        }
    }

    ThreadPool(const ThreadPool &) = delete;
    ThreadPool &operator=(const ThreadPool &) = delete;

    ~ThreadPool() { shutdown(); }

    // Приймає будь-яку функцію з довільними аргументами і повертає std::future
    template <typename F, typename... Args>
    auto submit(F &&f, Args &&...args) -> std::future<std::invoke_result_t<F, Args...>> {
        using ReturnType = std::invoke_result_t<F, Args...>;

        // packaged_task не копіюється, тому загортаємо його в shared_ptr
        auto task = std::make_shared<std::packaged_task<ReturnType()>>(
            std::bind(std::forward<F>(f), std::forward<Args>(args)...));
        std::future<ReturnType> result = task->get_future();

        if (!queue_.push([task] { (*task)(); })) {
            throw std::runtime_error("Спроба додати задачу у зупинений ThreadPool");
        }
        return result;
    }

    // Забороняє нові задачі, але робочі потоки довиконують усе, що вже є в черзі
    void shutdown() {
        queue_.stop();
        for (auto &worker : workers_) {
            if (worker.joinable()) {
                worker.join();
            }
        }
    }

private:
    void worker_loop() {
        std::function<void()> task;
        while (queue_.wait_and_pop(task)) {
            task();
        }
    }

    SafeQueue<std::function<void()>> queue_;
    std::vector<std::thread> workers_;
};