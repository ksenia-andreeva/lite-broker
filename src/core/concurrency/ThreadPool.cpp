// ThreadPool (.h/.cpp) — пул потоков фиксированного размера для выполнения задач.
//
// Назначение: параллельное выполнение задач из очереди фиксированным числом воркеров.
//
// Особенности реализации (.cpp): задачи извлекаются под мьютексом, а выполняются вне
// блокировки (иначе пул вырождается в один поток); исключения в задачах перехватываются
// и логируются, чтобы не убить воркер; shutdown() через std::call_once гарантирует
// однократный join потоков после дренирования очереди.

#include "core/concurrency/ThreadPool.h"
#include "core/util/Logger.h"
#include <stdexcept>

ThreadPool::ThreadPool(std::size_t n_threads) : n_threads_(n_threads) { // конструктор: инициализирует и запускает воркеры
    if (n_threads_ == 0) throw std::invalid_argument("ThreadPool: n_threads must be > 0"); // нулевой пул запрещён
    threads_.reserve(n_threads_); // резервирует место под vector потоков
    for (std::size_t i = 0; i < n_threads_; ++i) {
        threads_.emplace_back([this] { worker_loop(); }); // запускает поток, выполняющий цикл воркера
    }
}

ThreadPool::~ThreadPool() { shutdown(); } // деструктор гарантирует плавное завершение потоков

void ThreadPool::submit(std::function<void()> task) { // добавляет задачу в очередь
    if (!task) throw std::invalid_argument("ThreadPool::submit: empty task"); // пустая задача недопустима
    {
        std::lock_guard<std::mutex> lk(mtx_); // блокирует очередь задач
        if (stop_) throw std::runtime_error("ThreadPool::submit: pool is stopped"); // нельзя добавлять после остановки
        tasks_.push(std::move(task)); // помещает задачу в конец очереди
    }
    cv_.notify_one(); // будит одного воркера (после отпускания лока)
}

void ThreadPool::shutdown() { // плавная остановка пула (выполняется один раз)
    std::call_once(shutdown_once_, [this] { // идемпотентность через std::call_once
        {
            std::lock_guard<std::mutex> lk(mtx_); // блокировка при смене флага
            stop_ = true; // запрещает новые submit и даёт сигнал воркерам
        }
        cv_.notify_all(); // будит всех воркеров
        for (auto& t : threads_) { // дожидается завершения каждого потока
            if (t.joinable()) t.join(); // join после дренирования очереди задач
        }
    });
}

void ThreadPool::worker_loop() { // цикл выполнения задач одним воркером
    while (true) {
        std::function<void()> task;
        {
            std::unique_lock<std::mutex> lk(mtx_); // блокирует очередь для ожидания
            cv_.wait(lk, [this] { return stop_ || !tasks_.empty(); }); // ждёт задачу или сигнал остановки
            if (tasks_.empty()) return; // stop_ и пустая очередь — штатный выход воркера
            task = std::move(tasks_.front()); // извлекает первую задачу
            tasks_.pop(); // удаляет её из очереди
        }
        try {
            task(); // выполняет задачу вне мьютекса (параллелизм воркеров)
        } catch (const std::exception& e) {
            LOG_ERROR("pool", "task threw: " << e.what()); // логирует исключение задачи, пул продолжает работу
        } catch (...) {
            LOG_ERROR("pool", "task threw unknown exception"); // логирует неизвестное исключение
        }
    }
}