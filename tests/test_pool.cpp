#include "core/concurrency/ThreadPool.h"

#include <atomic>
#include <chrono>
#include <cstdio>
#include <stdexcept>
#include <thread>

extern int g_checks;
extern int g_failures;
#define CHECK(cond) do { \
    ++g_checks; \
    if (!(cond)) { ++g_failures; \
        std::fprintf(stderr, "FAIL %s:%d: %s\n", __FILE__, __LINE__, #cond); } \
} while (0)
#define CHECK_THROWS(expr) do { \
    ++g_checks; bool _threw = false; \
    try { (void)(expr); } catch (...) { _threw = true; } \
    if (!_threw) { ++g_failures; \
        std::fprintf(stderr, "FAIL %s:%d: expected throw: %s\n", \
                     __FILE__, __LINE__, #expr); } \
} while (0)

void test_pool() {
    // --- n_threads == 0 — ошибка ----------------------------------------------
    // Ловит: пул без воркеров, в котором задача висит вечно.
    {
        CHECK_THROWS(ThreadPool(0));
    }

    // --- 100 задач на 4 потока выполняются ровно один раз ---------------------
    // Ловит: потерянные задачи (воркер пропустил задачу) и задвоенные
    // (воркер взял одну дважды). Это базовый контракт пула.
    {
        std::atomic<int> counter{0};
        {
            ThreadPool pool(4);
            for (int i = 0; i < 100; ++i) {
                pool.submit([&] { counter.fetch_add(1, std::memory_order_relaxed); });
            }
        }  // ~ThreadPool → shutdown() → join → все 100 должны успеть
        CHECK(counter.load() == 100);
    }

    // --- деструктор дренирует задачи (graceful shutdown) ----------------------
    // Ловит: shutdown бросает незавершённые задачи. Для брокера важно:
    // SIGTERM не должен обрывать handle_client клиента.
    {
        std::atomic<int> counter{0};
        {
            ThreadPool pool(2);
            for (int i = 0; i < 20; ++i) {
                pool.submit([&] {
                    std::this_thread::sleep_for(std::chrono::milliseconds(5));
                    counter.fetch_add(1, std::memory_order_relaxed);
                });
            }
        }  // деструктор должен дождаться всех 20
        CHECK(counter.load() == 20);
    }

    // --- задачи выполняются параллельно, а не последовательно ----------------
    // Ловит: пул вырождается в один поток (например, если бы task()
    // выполнялась под мьютексом). 16 задач по 10 мс на 4 потоках:
    // при параллельном исполнении максимум одновременно > 1.
    {
        std::atomic<int> cur{0};
        std::atomic<int> max_seen{0};
        {
            ThreadPool pool(4);
            for (int i = 0; i < 16; ++i) {
                pool.submit([&] {
                    int c = cur.fetch_add(1, std::memory_order_relaxed) + 1;
                    int prev = max_seen.load(std::memory_order_relaxed);
                    while (c > prev &&
                           !max_seen.compare_exchange_weak(prev, c,
                               std::memory_order_relaxed)) {}
                    std::this_thread::sleep_for(std::chrono::milliseconds(10));
                    cur.fetch_sub(1, std::memory_order_relaxed);
                });
            }
        }
        // Точное значение max_seen зависит от планировщика, но при 4 потоках
        // и 16 задачах по 10 мс он должен быть > 1 практически всегда.
        // Если тест флакует — ослабь до >= 1 (но тогда теряется смысл).
        CHECK(max_seen.load() >= 2);
    }

    // --- медленная задача не блокирует быстрые --------------------------------
    // Ловит: submit работает синхронно (acceptor ждёт worker'а).
    // Для брокера: медленный клиент не должен задерживать приём новых.
    {
        std::atomic<bool> slow_done{false};
        std::atomic<bool> fast_ran{false};
        {
            ThreadPool pool(4);
            pool.submit([&] {
                std::this_thread::sleep_for(std::chrono::milliseconds(200));
                slow_done.store(true);
            });
            pool.submit([&] { fast_ran.store(true); });

            std::this_thread::sleep_for(std::chrono::milliseconds(100));
            CHECK(fast_ran.load());   // быстрая уже выполнена
            CHECK(!slow_done.load()); // медленная ещё спит
        }
    }

    // --- submit после shutdown бросает ----------------------------------------
    // Ловит: молчаливое проглатывание задачи после shutdown —
    // программист должен узнать об ошибке.
    {
        ThreadPool pool(2);
        pool.shutdown();
        CHECK_THROWS(pool.submit([] {}));
    }

    // --- shutdown идемпотентен ------------------------------------------------
    // Ловит: двойной join → std::system_error. Деструктор вызывает shutdown,
    // но пользователь тоже может — второй вызов должен быть no-op.
    {
        ThreadPool pool(2);
        pool.shutdown();
        pool.shutdown();   // не должно ни бросать, ни вешать
        ++g_checks;        // дошли — считаем успехом
    }

    // --- исключение в задаче не роняет пул ------------------------------------
    // Ловит: первое throw в задаче убивает воркер, и shutdown зависает.
    // Пул должен поймать, залогировать, продолжить.
    {
        std::atomic<bool> ok{false};
        {
            ThreadPool pool(2);
            pool.submit([] { throw std::runtime_error("boom"); });
            pool.submit([&] { ok.store(true); });
        }  // если пул упал — деструктор зависнет, тест не дойдёт до CHECK
        CHECK(ok.load());
    }

    // --- submit пустой задачи бросает -----------------------------------------
    // Ловит: std::function{} (пустая) кладётся в очередь, воркер падает
    // на вызове — исключение, которое маскирует настоящую причину.
    {
        ThreadPool pool(2);
        CHECK_THROWS(pool.submit(std::function<void()>{}));
    }
}
