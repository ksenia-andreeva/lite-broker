#pragma once

// BoundedQueue<T> — потокобезопасная очередь с ограничением по размеру.
//
// Семантика:
//   push(T)        — ждёт, пока освободится место, кладёт, будит not_empty.
//   pop() -> T     — ждёт, пока появится элемент, забирает, будит not_full.
//   try_pop()      — не блокируется: вернуть optional<T> (пусто, если пусто/закрыто).
//   close()        — будит ВСЕХ ждущих и запрещает дальнейшие операции.
//   is_closed()    — true после close().
//   size()         — текущее число элементов (под локом).
//
// Почему header-only: это шаблон, тело должно быть видно в каждой точке
// использования. В CMakeLists.txt добавлять не нужно.
//
// Почему std::deque: push_back/pop_front за O(1) с обоих концов,
// не требует realloc'а всего буфера, как std::vector при росте.

#include <condition_variable>
#include <cstddef>
#include <deque>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <utility>

template <typename T>
class BoundedQueue {
public:
    explicit BoundedQueue(std::size_t capacity)
        : capacity_(capacity) {
        if (capacity_ == 0) {
            throw std::invalid_argument("BoundedQueue: capacity must be > 0");
        }
    }

    // Запрещаем копирование: мьютекс и CV не копируются.
    BoundedQueue(const BoundedQueue&) = delete;
    BoundedQueue& operator=(const BoundedQueue&) = delete;

    // Положить элемент. Блокируется, если очередь полна.
    // Бросает std::runtime_error, если очередь закрыта (close()).
    // Если очередь закрыта и полна — приоритет у ошибки «закрыта»:
    // producer должен узнать, что работать больше нельзя.
    void push(T value) {
        std::unique_lock<std::mutex> lk(mtx_);
        not_full_.wait(lk, [this] {
            return closed_ || q_.size() < capacity_;
        });
        if (closed_) {
            throw std::runtime_error("BoundedQueue: push on closed queue");
        }
        q_.push_back(std::move(value));
        not_empty_.notify_one();
    }

    // Забрать элемент. Блокируется, если очередь пуста.
    // Бросает std::runtime_error, если очередь закрыта и пуста.
    T pop() {
        std::unique_lock<std::mutex> lk(mtx_);
        not_empty_.wait(lk, [this] {
            return closed_ || !q_.empty();
        });
        if (q_.empty()) {
            // Сюда попадаем только если closed_ == true и очередь пуста.
            throw std::runtime_error("BoundedQueue: pop on closed empty queue");
        }
        T value = std::move(q_.front());
        q_.pop_front();
        not_full_.notify_one();
        return value;
    }

    // Неблокирующая попытка забрать элемент.
    // Возвращает std::nullopt, если очередь пуста или закрыта.
    // Не бросает — удобно для циклов "пока есть работа, обрабатывай".
    std::optional<T> try_pop() {
        std::lock_guard<std::mutex> lk(mtx_);
        if (q_.empty()) {
            return std::nullopt;
        }
        T value = std::move(q_.front());
        q_.pop_front();
        not_full_.notify_one();
        return value;
    }

    // Закрыть очередь. Будит всех ждущих. Идемпотентно.
    // После close() push() и pop() бросают (если нечего/некуда),
    // try_pop() возвращает nullopt.
    void close() {
        {
            std::lock_guard<std::mutex> lk(mtx_);
            closed_ = true;
        }
        // notify_all будим ПОСЛЕ отпускания лока — иначе разбуженный поток
        // сразу встанет в очередь за мьютексом, который мы ещё держим.
        // Это не баг, но лишняя задержка; notify под локом — антипаттерн.
        not_empty_.notify_all();
        not_full_.notify_all();
    }

    bool is_closed() const {
        std::lock_guard<std::mutex> lk(mtx_);
        return closed_;
    }

    std::size_t size() const {
        std::lock_guard<std::mutex> lk(mtx_);
        return q_.size();
    }

    std::size_t capacity() const {
        return capacity_;
    }

private:
    const std::size_t capacity_;

    mutable std::mutex mtx_;
    std::condition_variable not_empty_;
    std::condition_variable not_full_;
    std::deque<T> q_;
    bool closed_ = false;
};
