// BoundedQueue (.h) — потокобезопасная ограниченная очередь (шаблон, header-only).
//
// Назначение: буфер между производителями и потребителями с механизмом backpressure;
// блокирует push при переполнении и pop при пустоте, поддерживает закрытие очереди.
//
// Особенности реализации (.h): синхронизация через std::mutex и две условные переменные
// (not_empty_, not_full_); std::deque для O(1) на обоих концах; предикаты в wait()
// защищают от ложных пробуждений; close() идемпотентен и будит все ожидающие потоки.

#pragma once

#include <condition_variable>
#include <cstddef>
#include <deque>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <utility>

template <typename T>
class BoundedQueue { // очередь с фиксированной максимальной ёмкостью
public:
    explicit BoundedQueue(std::size_t capacity) : capacity_(capacity) { // конструктор задаёт лимит элементов
        if (capacity_ == 0) throw std::invalid_argument("BoundedQueue: capacity must be > 0"); // нулевая ёмкость запрещена
    }

    BoundedQueue(const BoundedQueue&) = delete; // запрет копирования (мьютекс и CV не копируются)
    BoundedQueue& operator=(const BoundedQueue&) = delete; // запрет присваивания

    void push(T value) { // кладёт элемент; блокируется, если очередь полна
        std::unique_lock<std::mutex> lk(mtx_); // захват мьютекса для ожидания на CV
        not_full_.wait(lk, [this] { return closed_ || q_.size() < capacity_; }); // ждёт места или закрытия (защита от ложных пробуждений)
        if (closed_) throw std::runtime_error("BoundedQueue: push on closed queue"); // закрытая очередь не принимает данные
        q_.push_back(std::move(value)); // добавляет элемент в конец
        not_empty_.notify_one(); // будит одного ожидающего потребителя
    }

    T pop() { // забирает элемент; блокируется, если очередь пуста
        std::unique_lock<std::mutex> lk(mtx_); // захват мьютекса для ожидания на CV
        not_empty_.wait(lk, [this] { return closed_ || !q_.empty(); }); // ждёт элемента или закрытия
        if (q_.empty()) throw std::runtime_error("BoundedQueue: pop on closed empty queue"); // пустая закрытая очередь — ошибка
        T value = std::move(q_.front()); // извлекает первый элемент
        q_.pop_front(); // удаляет его из очереди
        not_full_.notify_one(); // будит одного ожидающего производителя
        return value; // возвращает элемент по значению/перемещением
    }

    std::optional<T> try_pop() { // неблокирующая попытка извлечь элемент
        std::lock_guard<std::mutex> lk(mtx_); // короткая блокировка без ожидания на CV
        if (q_.empty()) return std::nullopt; // если пусто — возвращает пустой optional
        T value = std::move(q_.front()); // извлекает первый элемент
        q_.pop_front(); // удаляет его из очереди
        not_full_.notify_one(); // уведомляет ожидающего производителя
        return value; // возвращает элемент
    }

    void close() { // закрывает очередь и будит всех ожидающих (идемпотентно)
        {
            std::lock_guard<std::mutex> lk(mtx_); // блокировка на время изменения флага
            closed_ = true; // выставляет флаг закрытия
        }
        not_empty_.notify_all(); // будит всех потребителей (после отпускания лока)
        not_full_.notify_all(); // будит всех производителей
    }

    bool is_closed() const { // проверяет, закрыта ли очередь
        std::lock_guard<std::mutex> lk(mtx_); // защита чтения флага мьютексом
        return closed_; // текущее состояние флага
    }

    std::size_t size() const { // возвращает текущее число элементов
        std::lock_guard<std::mutex> lk(mtx_); // защита чтения контейнера
        return q_.size(); // размер очереди
    }

    std::size_t capacity() const { return capacity_; } // возвращает максимальную ёмкость (неизменна)

private:
    const std::size_t capacity_; // максимальное число элементов (const, не требует блокировки)
    mutable std::mutex mtx_; // мьютекс для защиты q_ и closed_ (mutable для const-методов)
    std::condition_variable not_empty_; // условная переменная «есть данные для чтения»
    std::condition_variable not_full_; // условная переменная «есть место для записи»
    std::deque<T> q_; // внутренний буфер элементов
    bool closed_ = false; // флаг закрытия очереди (под mtx_)
};