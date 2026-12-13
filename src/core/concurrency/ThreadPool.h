#pragma once

// ThreadPool — пул фиксированного размера для выполнения задач.
//
// Модель: N потоков-воркеров, каждый в цикле берёт std::function<void()>
// из внутренней очереди и выполняет. Задачи кладутся через submit().
//
// Очередь НЕ ограничена. Осознанный выбор: acceptor (TcpServer) не должен
// блокироваться на submit — иначе медленные клиенты затормозят приём новых.
// Риск: если задачи копятся быстрее, чем выполняются, память растёт.
// В проде — bounded с политикой drop/block; для курсовой приемлемо.
//
// shutdown() graceful: дожидается завершения уже лежащих в очереди задач,
// потом join'ит потоки. Вызывается из ~ThreadPool, можно и явно.
//
// Нельзя вызывать shutdown() из задачи, выполняемой в этом же пуле:
// join самого себя — std::system_error. Это стандартное ограничение.

#include <condition_variable>
#include <cstddef>
#include <functional>
#include <mutex>
#include <queue>
#include <thread>
#include <vector>

class ThreadPool {
public:
    // Бросает std::invalid_argument, если n_threads == 0.
    explicit ThreadPool(std::size_t n_threads);
    ~ThreadPool();

    ThreadPool(const ThreadPool&) = delete;
    ThreadPool& operator=(const ThreadPool&) = delete;

    // Положить задачу в очередь. Бросает std::runtime_error,
    // если пул уже остановлен, и std::invalid_argument для пустой задачи.
    void submit(std::function<void()> task);

    // Остановить пул: дождаться завершения текущих задач и join'ить потоки.
    // Идемпотентно. Можно вызывать из любого потока, кроме воркеров пула.
    void shutdown();

    // Число потоков (== n_threads из конструктора).
    std::size_t size() const { return n_threads_; }

private:
    void worker_loop();

    const std::size_t n_threads_;
    std::vector<std::thread> threads_;

    mutable std::mutex mtx_;
    std::condition_variable cv_;
    std::queue<std::function<void()>> tasks_;
    bool stop_ = false;      // под mtx_
    std::once_flag shutdown_once_;
};
