#include "core/broker/TopicRegistry.h"

#include <atomic>
#include <chrono>
#include <cstdio>
#include <stdexcept>
#include <string>
#include <thread>

extern int g_checks;
extern int g_failures;
#define CHECK(cond) do { \
    ++g_checks; \
    if (!(cond)) { ++g_failures; \
        std::fprintf(stderr, "FAIL %s:%d: %s\n", __FILE__, __LINE__, #cond); } \
} while (0)

namespace {
// Собрать Subscriber с лямбдой-счётчиком.
Subscriber make_counter(uint64_t id, std::atomic<int>& counter,
                        std::string* last = nullptr) {
    return Subscriber{
        .id = id,
        .send = [&counter, last](std::string_view msg) {
            counter.fetch_add(1);
            if (last) *last = std::string(msg);
        },
    };
}
}  // namespace

void test_topic_registry() {
    // --- subscribe: базовый --------------------------------------------------
    {
        TopicRegistry r;
        std::atomic<int> cnt{0};
        CHECK(r.subscribe("news", make_counter(1, cnt)));
        CHECK(r.subscriber_count("news") == 1);
        CHECK(r.subscribe("news", make_counter(2, cnt)));
        CHECK(r.subscriber_count("news") == 2);
    }

    // --- subscribe: дубликат id — false, no-op -------------------------------
    // Ловит: клиент дважды отправляет SUBSCRIBE на тот же топик и получает
    // два MESSAGE на один PUBLISH. Возврат false позволяет ответить ERROR.
    {
        TopicRegistry r;
        std::atomic<int> cnt{0};
        CHECK(r.subscribe("news", make_counter(1, cnt)));
        CHECK(!r.subscribe("news", make_counter(1, cnt)));
        CHECK(r.subscriber_count("news") == 1);
    }

    // --- subscribe на разные топики — независимо -----------------------------
    // Один клиент может быть в нескольких топиках.
    {
        TopicRegistry r;
        std::atomic<int> cnt{0};
        CHECK(r.subscribe("news",   make_counter(1, cnt)));
        CHECK(r.subscribe("sports", make_counter(1, cnt)));
        CHECK(r.subscriber_count("news")   == 1);
        CHECK(r.subscriber_count("sports") == 1);
        CHECK(r.total_subscriptions() == 2);
    }

    // --- unsubscribe: удаляет, повторный — no-op ------------------------------
    {
        TopicRegistry r;
        std::atomic<int> cnt{0};
        r.subscribe("news", make_counter(1, cnt));
        r.subscribe("news", make_counter(2, cnt));
        r.unsubscribe("news", 1);
        CHECK(r.subscriber_count("news") == 1);
        r.unsubscribe("news", 1);   // no-op
        CHECK(r.subscriber_count("news") == 1);
        r.unsubscribe("nonexistent", 1);  // no-op
        ++g_checks;
    }

    // --- unsubscribe_all: со всех топиков ------------------------------------
    // При обрыве соединения клиента — снять все его подписки.
    {
        TopicRegistry r;
        std::atomic<int> cnt{0};
        r.subscribe("news",   make_counter(1, cnt));
        r.subscribe("sports", make_counter(1, cnt));
        r.subscribe("sports", make_counter(2, cnt));
        r.unsubscribe_all(1);
        CHECK(r.subscriber_count("news")   == 0);
        CHECK(r.subscriber_count("sports") == 1);
        CHECK(r.total_subscriptions() == 1);
    }

    // --- subscribers_of возвращает КОПИЮ -------------------------------------
    // Ловит: caller мутирует «выданный» вектор, а реестр страдает.
    {
        TopicRegistry r;
        std::atomic<int> cnt{0};
        r.subscribe("news", make_counter(1, cnt));
        auto copy = r.subscribers_of("news");
        CHECK(copy.size() == 1);
        copy.clear();  // мутируем копию
        CHECK(r.subscriber_count("news") == 1);  // реестр не пострадал
    }
    {
        TopicRegistry r;
        CHECK(r.subscribers_of("nonexistent").empty());
    }

    // --- broadcast: доставляет всем ------------------------------------------
    {
        TopicRegistry r;
        std::atomic<int> c1{0}, c2{0}, c3{0};
        std::string last1, last2, last3;
        r.subscribe("news", make_counter(1, c1, &last1));
        r.subscribe("news", make_counter(2, c2, &last2));
        r.subscribe("news", make_counter(3, c3, &last3));

        size_t n = r.broadcast("news", "hello");
        CHECK(n == 3);
        CHECK(c1.load() == 1);
        CHECK(c2.load() == 1);
        CHECK(c3.load() == 1);
        CHECK(last1 == "hello");
        CHECK(last2 == "hello");
        CHECK(last3 == "hello");
    }

    // --- broadcast: пустой топик ---------------------------------------------
    {
        TopicRegistry r;
        CHECK(r.broadcast("empty", "msg") == 0);
    }

    // --- broadcast: не доставляет в другие топики ----------------------------
    // Ловит: broadcast игнорирует topic и рассылает всем.
    {
        TopicRegistry r;
        std::atomic<int> c_news{0}, c_sports{0};
        r.subscribe("news",   make_counter(1, c_news));
        r.subscribe("sports", make_counter(2, c_sports));
        r.broadcast("news", "x");
        CHECK(c_news.load()   == 1);
        CHECK(c_sports.load() == 0);
    }

    // --- broadcast: исключение в send не роняет остальных --------------------
    // Ловит: один упавший клиент рушит broadcast для других.
    {
        TopicRegistry r;
        std::atomic<int> ok1{0}, ok3{0};
        r.subscribe("news", Subscriber{
            .id = 1,
            .send = [](std::string_view) { throw std::runtime_error("boom"); },
        });
        r.subscribe("news", make_counter(2, ok1));
        r.subscribe("news", make_counter(3, ok3));
        size_t n = r.broadcast("news", "x");  // не бросает
        CHECK(n == 3);                         // попытка была
        CHECK(ok1.load() == 1);                // сосед получил
        CHECK(ok3.load() == 1);
    }

    // --- broadcast: медленный send не блокирует subscribe --------------------
    // КЛЮЧЕВОЙ тест архитектурного решения: копия под локом, отправка вне.
    // Медленный подписчик спит 100 мс. В это время subscribe из другого
    // потока должен выполниться за <<100 мс (лок отпущен).
    {
        TopicRegistry r;
        std::atomic<bool> in_send{false};
        std::atomic<bool> slow_done{false};
        r.subscribe("t", Subscriber{
            .id = 1,
            .send = [&](std::string_view) {
                in_send.store(true);
                std::this_thread::sleep_for(std::chrono::milliseconds(100));
                slow_done.store(true);
            },
        });

        std::thread broadcaster([&] { r.broadcast("t", "x"); });

        // Ждём, пока медленный send начнётся.
        for (int i = 0; i < 1000 && !in_send.load(); ++i) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        CHECK(in_send.load());
        CHECK(!slow_done.load());  // ещё спит

        // subscribe во время медленного send — должен быть быстрым.
        auto t0 = std::chrono::steady_clock::now();
        std::atomic<int> dummy{0};
        r.subscribe("t", make_counter(2, dummy));
        auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - t0).count();
        CHECK(elapsed < 50);          // лок отпущен — subscribe быстрый
        CHECK(!slow_done.load());     // медленный всё ещё в send

        broadcaster.join();
        CHECK(slow_done.load());
        CHECK(r.subscriber_count("t") == 2);
    }

    // --- новый подписчик во время broadcast НЕ получает текущее сообщение ----
    // Семантика: broadcast работает с копией, добавленные позже — только
    // следующее сообщение. Это не баг, это контракт (документируется).
    {
        TopicRegistry r;
        std::atomic<bool> in_send{false};
        std::atomic<int> c1{0}, c2{0};
        r.subscribe("t", Subscriber{
            .id = 1,
            .send = [&](std::string_view) {
                in_send.store(true);
                std::this_thread::sleep_for(std::chrono::milliseconds(50));
                c1.fetch_add(1);
            },
        });

        std::thread broadcaster([&] { r.broadcast("t", "first"); });
        for (int i = 0; i < 1000 && !in_send.load(); ++i) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        r.subscribe("t", make_counter(2, c2));  // добавляем во время send
        broadcaster.join();
        CHECK(c1.load() == 1);
        CHECK(c2.load() == 0);  // не получил "first"

        // Следующий broadcast — оба получают.
        r.broadcast("t", "second");
        CHECK(c1.load() == 2);
        CHECK(c2.load() == 1);
    }

    // --- конкурентные broadcast из нескольких потоков -----------------------
    // Ловит: гонку в broadcast (например, если бы лок не защищал копию).
    // 4 потока × 100 broadcast'ов → 400 вызовов send у одного подписчика.
    {
        TopicRegistry r;
        std::atomic<int> calls{0};
        r.subscribe("t", make_counter(1, calls));

        constexpr int kThreads = 4;
        constexpr int kPerThread = 100;
        std::vector<std::thread> threads;
        for (int i = 0; i < kThreads; ++i) {
            threads.emplace_back([&] {
                for (int k = 0; k < kPerThread; ++k) {
                    r.broadcast("t", "msg");
                }
            });
        }
        for (auto& t : threads) t.join();
        CHECK(calls.load() == kThreads * kPerThread);
    }

    // --- конкурентные subscribe/unsubscribe --------------------------------
    // Ловит: гонку в map (если бы лок не защищал subs_).
    // 4 потока добавляют/удаляют подписки независимых клиентов.
    {
        TopicRegistry r;
        constexpr int kThreads = 4;
        constexpr int kOps = 200;
        std::vector<std::thread> threads;
        for (int t = 0; t < kThreads; ++t) {
            threads.emplace_back([&, t] {
                std::atomic<int> dummy{0};
                for (int i = 0; i < kOps; ++i) {
                    uint64_t id = static_cast<uint64_t>(t * 1000 + i);
                    r.subscribe("t", make_counter(id, dummy));
                    r.unsubscribe("t", id);
                }
            });
        }
        for (auto& th : threads) th.join();
        CHECK(r.subscriber_count("t") == 0);  // всё удалено
    }

    // --- topics() ------------------------------------------------------------
    {
        TopicRegistry r;
        std::atomic<int> cnt{0};
        r.subscribe("a", make_counter(1, cnt));
        r.subscribe("b", make_counter(2, cnt));
        auto ts = r.topics();
        CHECK(ts.size() == 2);
    }
}
