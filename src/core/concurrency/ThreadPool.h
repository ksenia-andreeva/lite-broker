// ThreadPool (.h) — пул потоков фиксированного размера для выполнения задач.
//
// Назначение: выполняет std::function<void()> задачи в ограниченном наборе рабочих потоков;
// поддерживает постановку задач (submit) и плавную остановку с доработкой очереди (shutdown).
//
// Особенности реализации (.h): внутренняя очередь задач не ограничена (acceptor не должен
// блокироваться); shutdown идемпотентен через std::once_flag; копирование запрещено;
// пул должен переживать свои потоки (join в shutdown/деструкторе).

#pragma once

#include <condition_variable>
#include <cstddef>
#include <functional>
#include <mutex>
#include <queue>
#include <thread>
#include <vector>

class ThreadPool { // пул фиксированного числа рабочих потоков
public:
    explicit ThreadPool(std::size_t n_threads); // конструктор: создаёт и запускает n_threads воркеров (бросает при 0)
    ~ThreadPool(); // деструктор: вызывает shutdown() и дожидается завершения потоков

    ThreadPool(const ThreadPool&) = delete; // запрет копирования (владеет потоками и синхронизацией)
    ThreadPool& operator=(const ThreadPool&) = delete; // запрет присваивания

    void submit(std::function<void()> task); // ставит задачу в очередь (бросает при остановленном пуле или пустой задаче)
    void shutdown(); // плавная остановка: дорабатывает очередь и join'ит потоки (идемпотентно)

    std::size_t size() const { return n_threads_; } // число рабочих потоков (неизменно)

private:
    void worker_loop(); // главный цикл воркера: ждёт задачу, забирает, выполняет вне лока

    const std::size_t n_threads_; // количество воркеров
    std::vector<std::thread> threads_; // массив потоков-воркеров
    mutable std::mutex mtx_; // мьютекс для защиты очереди задач и флага stop_
    std::condition_variable cv_; // условная переменная для пробуждения воркеров
    std::queue<std::function<void()>> tasks_; // неограниченная очередь задач (FIFO)
    bool stop_ = false; // флаг остановки (под mtx_)
    std::once_flag shutdown_once_; // защита от повторного выполнения shutdown()
};