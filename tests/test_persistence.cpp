#include "core/storage/Database.h"
#include "core/storage/PersistenceManager.h"
#include "core/storage/Statement.h"

#include <chrono>
#include <cstdint>
#include <cstdio>
#include <filesystem>
#include <stdexcept>
#include <string>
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

namespace fs = std::filesystem;

namespace {
std::string tmp_path(const char* name) {
    fs::path p = fs::temp_directory_path() / name;
    std::error_code ec;
    fs::remove(p, ec);
    return p.string();
}
}  // namespace

void test_persistence() {
    // --- конструктор: диапазоны ----------------------------------------------
    {
        std::string p = tmp_path("broker_test_pm_bad.db");
        Database db(p);
        CHECK_THROWS(PersistenceManager(db, 0,   10));
        CHECK_THROWS(PersistenceManager(db, 100, 0));
    }

    // --- базовый flush: enqueue + flush → записано ---------------------------
    {
        std::string p = tmp_path("broker_test_pm_basic.db");
        {
            Database db(p);
            PersistenceManager pm(db, 100, 10);
            pm.start();
            pm.enqueue_message(1, "news", "hello");
            pm.enqueue_message(2, "news", "world");
            pm.flush();

            Statement s(db.thread_local_connection(),
                "SELECT COUNT(*) FROM messages;");
            CHECK(s.step());
            CHECK(s.column_int64(0) == 2);
        }
        // Переоткрываем — данные на диске.
        {
            Database db(p);
            Statement s(db.conn(), "SELECT COUNT(*) FROM messages;");
            CHECK(s.step());
            CHECK(s.column_int64(0) == 2);
        }
    }

    // --- stop() дописывает хвост ---------------------------------------------
    {
        std::string p = tmp_path("broker_test_pm_stop_flush.db");
        {
            Database db(p);
            PersistenceManager pm(db, 5000, 1000);  // большой интервал
            pm.start();
            pm.enqueue_message(1, "t", "m1");
            pm.enqueue_message(2, "t", "m2");
            // Не вызываем flush — stop() должен дописать.
        }
        Database db(p);
        Statement s(db.conn(), "SELECT COUNT(*) FROM messages;");
        CHECK(s.step());
        CHECK(s.column_int64(0) == 2);
    }

    // --- ack: enqueue_ack + flush → acked_at выставлен ----------------------
    {
        std::string p = tmp_path("broker_test_pm_ack.db");
        {
            Database db(p);
            PersistenceManager pm(db, 50, 10);
            pm.start();
            pm.enqueue_message(1, "t", "m");
            pm.flush();
            pm.enqueue_ack(1);
            pm.flush();

            Statement s(db.thread_local_connection(),
                "SELECT acked_at FROM messages WHERE id = 1;");
            CHECK(s.step());
            CHECK(!s.column_is_null(0));
        }
    }

    // --- enqueue_ack несуществующего — no-op ---------------------------------
    {
        std::string p = tmp_path("broker_test_pm_ack_missing.db");
        Database db(p);
        PersistenceManager pm(db, 50, 10);
        pm.start();
        pm.enqueue_ack(999);  // не падает
        pm.flush();
        ++g_checks;
    }

    // --- recover: только неподтверждённые -----------------------------------
    {
        std::string p = tmp_path("broker_test_pm_recover.db");
        {
            Database db(p);
            PersistenceManager pm(db, 50, 10);
            pm.start();
            pm.enqueue_message(1, "t", "m1");
            pm.enqueue_message(2, "t", "m2");
            pm.enqueue_message(3, "t", "m3");
            pm.flush();
            pm.enqueue_ack(2);
            pm.flush();
        }
        Database db(p);
        PersistenceManager pm(db, 50, 10);
        auto pending = pm.recover();
        CHECK(pending.size() == 2);
        CHECK(pending[0].id == 1);
        CHECK(pending[0].payload == "m1");
        CHECK(pending[1].id == 3);
    }

    // --- next_message_id: монотонный и восстанавливается из MAX(id) ---------
    {
        std::string p = tmp_path("broker_test_pm_nextid.db");
        {
            Database db(p);
            PersistenceManager pm(db, 50, 10);
            pm.start();
            CHECK(pm.next_message_id() == 1);
            CHECK(pm.next_message_id() == 2);
            CHECK(pm.next_message_id() == 3);
            pm.enqueue_message(1, "t", "m1");
            pm.enqueue_message(2, "t", "m2");
            pm.enqueue_message(3, "t", "m3");
            pm.flush();
        }
        // Переоткрытие: следующий id = 4 (MAX был 3).
        {
            Database db(p);
            PersistenceManager pm(db, 50, 10);
            pm.start();
            CHECK(pm.next_message_id() == 4);
        }
    }

    // --- topic upsert: два PUBLISH в один topic — один topic в БД ----------
    {
        std::string p = tmp_path("broker_test_pm_upsert.db");
        Database db(p);
        PersistenceManager pm(db, 50, 10);
        pm.start();
        pm.enqueue_message(1, "news", "a");
        pm.enqueue_message(2, "news", "b");
        pm.enqueue_message(3, "sports", "c");
        pm.flush();

        Statement s(db.thread_local_connection(),
            "SELECT COUNT(*) FROM topics;");
        CHECK(s.step());
        CHECK(s.column_int64(0) == 2);
    }

    // --- batch_size: 100 сообщений при batch_size=10 — все записаны ---------
    {
        std::string p = tmp_path("broker_test_pm_batch.db");
        Database db(p);
        PersistenceManager pm(db, 10, 10);
        pm.start();
        for (int i = 1; i <= 100; ++i) {
            pm.enqueue_message(static_cast<uint64_t>(i), "t",
                               "m" + std::to_string(i));
        }
        pm.flush();

        Statement s(db.thread_local_connection(),
            "SELECT COUNT(*) FROM messages;");
        CHECK(s.step());
        CHECK(s.column_int64(0) == 100);
    }

    // --- многопоточный enqueue -----------------------------------------------
    // 4 потока × 100 сообщений, все должны записаться. Под TSan —
    // ловит гонку в очереди writer'а.
    {
        std::string p = tmp_path("broker_test_pm_mt.db");
        Database db(p);
        PersistenceManager pm(db, 20, 20);
        pm.start();

        constexpr int kThreads = 4;
        constexpr int kPerThread = 100;
        std::vector<std::thread> threads;
        for (int t = 0; t < kThreads; ++t) {
            threads.emplace_back([&pm, t] {
                for (int i = 0; i < kPerThread; ++i) {
                    uint64_t id = static_cast<uint64_t>(t * 1000 + i + 1);
                    pm.enqueue_message(id, "t",
                        "m" + std::to_string(id));
                }
            });
        }
        for (auto& th : threads) th.join();
        pm.flush();

        Statement s(db.thread_local_connection(),
            "SELECT COUNT(*) FROM messages;");
        CHECK(s.step());
        CHECK(s.column_int64(0) == kThreads * kPerThread);
    }

    // --- enqueue после stop — no-op с логом ----------------------------------
    {
        std::string p = tmp_path("broker_test_pm_after_stop.db");
        Database db(p);
        PersistenceManager pm(db, 50, 10);
        pm.start();
        pm.stop();
        pm.enqueue_message(1, "t", "m");  // no-op
        ++g_checks;
    }
}
