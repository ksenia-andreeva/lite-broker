#include "core/concurrency/BoundedQueue.h"

#include <atomic>
#include <cstdio>
#include <thread>
#include <vector>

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

void test_queue() {
    // --- capacity == 0 — ошибка -----------------------------------------------
    // Ловит: очередь, в которую никогда нельзя ничего положить (push
    // зависнет навсегда). Лучше упасть при создании.
    {
        CHECK_THROWS(BoundedQueue<int>(0));
    }

    // --- базовый FIFO ---------------------------------------------------------
    // Ловит: перепутанный порядок (push_back/pop_back вместо pop_front),
    // потерю элементов.
    {
        BoundedQueue<int> q(4);
        q.push(1);
        q.push(2);
        q.push(3);
        CHECK(q.size() == 3);
        CHECK(q.pop() == 1);
        CHECK(q.pop() == 2);
        CHECK(q.pop() == 3);
        CHECK(q.size() == 0);
    }

    // --- try_pop на пустой ----------------------------------------------------
    // Ловит: try_pop блокируется или бросает вместо nullopt.
    {
        BoundedQueue<int> q(4);
        auto v = q.try_pop();
        CHECK(!v.has_value());
        q.push(42);
        auto v2 = q.try_pop();
        CHECK(v2.has_value() && *v2 == 42);
    }

    // --- push в полную очередь блокируется ------------------------------------
    // Ловит: push игнорирует capacity и кладёт сверх лимита
    // (тогда backpressure не работает).
    // Проверяем через try_pop с задержкой: если push не блокируется,
    // size() станет 3 сразу; если блокируется — 2, пока не заберём.
    {
        BoundedQueue<int> q(2);
        q.push(10);
        q.push(20);  // полна

        std::atomic<bool> pushed{false};
        std::thread producer([&] {
            q.push(30);  // должен заблокироваться
            pushed.store(true);
        });

        // Даём producer'у шанс попытаться (и заблокироваться).
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
        CHECK(!pushed.load());            // ещё не положил
        CHECK(q.size() == 2);             // размер не вырос

        CHECK(q.pop() == 10);             // освобождаем место
        producer.join();                  // producer должен проснуться и положить
        CHECK(pushed.load());
        CHECK(q.size() == 2);             // 20, 30
        CHECK(q.pop() == 20);
        CHECK(q.pop() == 30);
    }

    // --- close() будит ждущий pop ---------------------------------------------
    // Ловит: worker навсегда висит в pop() после shutdown.
    // Это самый частый баг ThreadPool: join() не возвращается.
    {
        BoundedQueue<int> q(4);
        std::atomic<bool> woke{false};
        std::thread consumer([&] {
            try {
                (void)q.pop();
            } catch (const std::runtime_error&) {
                woke.store(true);
            }
        });
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
        CHECK(!woke.load());          // спит
        q.close();
        consumer.join();              // должен проснуться и выйти
        CHECK(woke.load());
    }

    // --- close() будит ждущий push --------------------------------------------
    // Ловит: producer навсегда висит в push() после shutdown.
    {
        BoundedQueue<int> q(1);
        q.push(1);  // полна
        std::atomic<bool> woke{false};
        std::thread producer([&] {
            try {
                q.push(2);
            } catch (const std::runtime_error&) {
                woke.store(true);
            }
        });
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
        CHECK(!woke.load());
        q.close();
        producer.join();
        CHECK(woke.load());
    }

    // --- try_pop после close --------------------------------------------------
    // Ловит: try_pop бросает после close вместо nullopt.
    // Семантика: "нечего брать" — это nullopt, а не ошибка.
    {
        BoundedQueue<int> q(2);
        q.close();
        CHECK(!q.try_pop().has_value());
    }

    // --- многопоточный producer/consumer --------------------------------------
    // Ловит: гонку данных, потерянные/задвоенные элементы, перепутанный
    // порядок. 4 producer'а кладут по 500, 4 consumer'а забирают,
    // сумма всех элементов должна быть ровно 4*500.
    // Под TSan — ловит гонки в самом BoundedQueue.
    {
        constexpr int kProducers = 4;
        constexpr int kConsumers = 4;
        constexpr int kPerProducer = 500;

        BoundedQueue<int> q(32);  // маленькая, чтобы реально упираться в лимит
        std::atomic<long long> sum{0};
        std::atomic<int> consumed{0};

        std::vector<std::thread> producers;
        for (int p = 0; p < kProducers; ++p) {
            producers.emplace_back([&q, p] {
                for (int i = 0; i < kPerProducer; ++i) {
                    q.push(p * kPerProducer + i);
                }
            });
        }

        std::vector<std::thread> consumers;
        for (int c = 0; c < kConsumers; ++c) {
            consumers.emplace_back([&] {
                while (true) {
                    auto v = q.try_pop();
                    if (!v.has_value()) {
                        if (q.is_closed()) break;
                        // очередь временно пуста — уступаем CPU и пробуем снова
                        std::this_thread::yield();
                        continue;
                    }
                    sum.fetch_add(*v, std::memory_order_relaxed);
                    consumed.fetch_add(1, std::memory_order_relaxed);
                }
            });
        }

        for (auto& t : producers) t.join();
        q.close();  // после всех producer'ов — сигнал consumer'ам выходить
        for (auto& t : consumers) t.join();

        const long long expected_sum =
            static_cast<long long>(kProducers) * kPerProducer *
            (kProducers * kPerProducer - 1) / 2;
        // Сумма 0..(N-1), где N = kProducers*kPerProducer.
        CHECK(consumed.load() == kProducers * kPerProducer);
        CHECK(sum.load() == expected_sum);
    }
}
