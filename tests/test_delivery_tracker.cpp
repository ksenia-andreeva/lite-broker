#include "core/broker/DeliveryTracker.h"

#include <atomic>
#include <chrono>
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

void test_delivery_tracker() {
    // --- track + ack --------------------------------------------------------
    {
        DeliveryTracker t;
        t.track(1, "news", "hello");
        CHECK(t.in_flight() == 1);
        CHECK(t.ack(1));
        CHECK(t.in_flight() == 0);
    }

    // --- ack несуществующего — false ---------------------------------------
    {
        DeliveryTracker t;
        CHECK(!t.ack(999));
    }

    // --- track идемпотентен ------------------------------------------------
    {
        DeliveryTracker t;
        t.track(1, "a", "x");
        t.track(1, "a", "x");  // no-op
        CHECK(t.in_flight() == 1);
    }

    // --- scan_expired: ничего не просрочено при большом timeout -----------
    {
        DeliveryTracker t;
        t.track(1, "a", "x");
        auto expired = t.scan_expired(10'000);
        CHECK(expired.empty());
    }

    // --- scan_expired: всё просрочено при timeout=0 -----------------------
    {
        DeliveryTracker t;
        t.track(1, "a", "x");
        auto expired = t.scan_expired(0);
        CHECK(expired.size() == 1);
        CHECK(expired[0].id == 1);
        CHECK(expired[0].topic == "a");
        CHECK(expired[0].delivered_count == 1);
        // После scan трекер всё ещё хранит запись (retry, не удаление).
        CHECK(t.in_flight() == 1);
    }

    // --- scan_expired: delivered_count инкрементится -----------------------
    {
        DeliveryTracker t;
        t.track(1, "a", "x");
        auto e1 = t.scan_expired(0);
        auto e2 = t.scan_expired(0);
        auto e3 = t.scan_expired(0);
        CHECK(e1[0].delivered_count == 1);
        CHECK(e2[0].delivered_count == 2);
        CHECK(e3[0].delivered_count == 3);
    }

    // --- clear --------------------------------------------------------------
    {
        DeliveryTracker t;
        t.track(1, "a", "x");
        t.track(2, "b", "y");
        t.clear();
        CHECK(t.in_flight() == 0);
    }

    // --- многопоточный track/ack -------------------------------------------
    // 4 потока × 100 track, потом ack. Под TSan — ловит гонку.
    {
        DeliveryTracker t;
        constexpr int kThreads = 4;
        constexpr int kOps = 100;
        std::vector<std::thread> threads;
        for (int th = 0; th < kThreads; ++th) {
            threads.emplace_back([&t, th] {
                for (int i = 0; i < kOps; ++i) {
                    uint64_t id = static_cast<uint64_t>(th * 1000 + i + 1);
                    t.track(id, "t", "m");
                    (void)t.ack(id);
                }
            });
        }
        for (auto& th : threads) th.join();
        CHECK(t.in_flight() == 0);  // всё ack'нуто
    }
}
