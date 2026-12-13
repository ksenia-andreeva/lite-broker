#include "core/broker/PendingBuffer.h"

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

namespace {
PendingMessage mk(uint64_t id, const char* topic, const char* payload) {
    PendingMessage m;
    m.id      = id;
    m.topic   = topic;
    m.payload = payload;
    return m;
}
}  // namespace

void test_pending_buffer() {
    // --- add + messages_for ------------------------------------------------
    {
        PendingBuffer pb;
        pb.add(mk(1, "news", "hello"));
        auto v = pb.messages_for("news");
        CHECK(v.size() == 1);
        CHECK(v[0].id == 1);
        CHECK(v[0].payload == "hello");
        CHECK(pb.total() == 1);
    }

    // --- несколько топиков независимы ---------------------------------------
    {
        PendingBuffer pb;
        pb.add(mk(1, "a", "x"));
        pb.add(mk(2, "b", "y"));
        pb.add(mk(3, "a", "z"));
        CHECK(pb.messages_for("a").size() == 2);
        CHECK(pb.messages_for("b").size() == 1);
        CHECK(pb.messages_for("nope").empty());
        CHECK(pb.total() == 3);
    }

    // --- remove по id -------------------------------------------------------
    {
        PendingBuffer pb;
        pb.add(mk(1, "a", "x"));
        pb.add(mk(2, "a", "y"));
        pb.add(mk(3, "b", "z"));
        pb.remove(2);
        CHECK(pb.messages_for("a").size() == 1);
        CHECK(pb.messages_for("a")[0].id == 1);
        CHECK(pb.total() == 2);
    }

    // --- remove несуществующего — no-op -------------------------------------
    {
        PendingBuffer pb;
        pb.add(mk(1, "a", "x"));
        pb.remove(999);
        CHECK(pb.total() == 1);
    }

    // --- clear --------------------------------------------------------------
    {
        PendingBuffer pb;
        pb.add(mk(1, "a", "x"));
        pb.add(mk(2, "b", "y"));
        pb.clear();
        CHECK(pb.total() == 0);
        CHECK(pb.messages_for("a").empty());
    }

    // --- многопоточность: add/remove/messages_for ---------------------------
    // 4 потока × 100 add, потом remove по одному. Под TSan — ловит гонку.
    {
        PendingBuffer pb;
        constexpr int kThreads = 4;
        constexpr int kOps = 100;
        std::vector<std::thread> threads;
        for (int t = 0; t < kThreads; ++t) {
            threads.emplace_back([&pb, t] {
                for (int i = 0; i < kOps; ++i) {
                    uint64_t id = static_cast<uint64_t>(t * 1000 + i + 1);
                    pb.add(mk(id, "t", "m"));
                }
            });
        }
        for (auto& th : threads) th.join();
        CHECK(pb.total() == static_cast<size_t>(kThreads * kOps));

        // Удаляем все — по одному id из каждого потока.
        for (int t = 0; t < kThreads; ++t) {
            for (int i = 0; i < kOps; ++i) {
                pb.remove(static_cast<uint64_t>(t * 1000 + i + 1));
            }
        }
        CHECK(pb.total() == 0);
    }
}
