#include "core/concurrency/ThreadPool.h"
#include "core/util/Logger.h"

#include <stdexcept>

ThreadPool::ThreadPool(std::size_t n_threads) : n_threads_(n_threads) {
    if (n_threads_ == 0) {
        throw std::invalid_argument("ThreadPool: n_threads must be > 0");
    }
    threads_.reserve(n_threads_);
    for (std::size_t i = 0; i < n_threads_; ++i) {
        // Лямбда захватывает this — пул должен пережить все свои потоки.
        // Это гарантирует деструктор через join в shutdown().
        threads_.emplace_back([this] { worker_loop(); });
    }
}

ThreadPool::~ThreadPool() {
    shutdown();
}

void ThreadPool::submit(std::function<void()> task) {
    if (!task) {
        throw std::invalid_argument("ThreadPool::submit: empty task");
    }
    {
        std::lock_guard<std::mutex> lk(mtx_);
        if (stop_) {
            throw std::runtime_error("ThreadPool::submit: pool is stopped");
        }
        tasks_.push(std::move(task));
    }
    // notify_one ПОСЛЕ отпускания лока: разбуженный воркер не будет
    // ждать мьютекс, который мы ещё держим. Это микрооптимизация,
    // но именно она отличает "работает" от "работает быстро".
    cv_.notify_one();
}

void ThreadPool::shutdown() {
    std::call_once(shutdown_once_, [this] {
        {
            std::lock_guard<std::mutex> lk(mtx_);
            stop_ = true;
        }
        cv_.notify_all();
        for (auto& t : threads_) {
            if (t.joinable()) t.join();
        }
    });
}

void ThreadPool::worker_loop() {
    while (true) {
        std::function<void()> task;
        {
            std::unique_lock<std::mutex> lk(mtx_);
            cv_.wait(lk, [this] { return stop_ || !tasks_.empty(); });

            if (tasks_.empty()) {
                // stop_ == true и очередь пуста — graceful shutdown завершён
                // для этого воркера.
                return;
            }
            task = std::move(tasks_.front());
            tasks_.pop();
        }
        // Выполняем ВНЕ лока: иначе воркеры сериализуются на мьютексе
        // и пул превращается в один поток.
        try {
            task();
        } catch (const std::exception& e) {
            // Задача упала — пул продолжает жить. Иначе первый throw
            // в handle_client убил бы воркер, и join() в shutdown() завис.
            LOG_ERROR("pool", "task threw: " << e.what());
        } catch (...) {
            LOG_ERROR("pool", "task threw unknown exception");
        }
    }
}
