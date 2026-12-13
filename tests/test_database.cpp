#include "core/storage/Database.h"
#include "core/storage/Statement.h"

#include <cstdio>
#include <filesystem>
#include <cstdint>
#include <filesystem>
#include <sqlite3.h>
#include <vector>
#include <stdexcept>
#include <string>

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

std::string tmp_db_path(const char* name) {
    fs::path p = fs::temp_directory_path() / name;
    std::error_code ec;
    fs::remove(p, ec);  // на случай, если остался с прошлого прогона
    return p.string();
}

// Прочитать PRAGMA как строку через Statement.
std::string read_pragma(sqlite3* db, const char* pragma) {
    Statement s(db, std::string("PRAGMA ") + pragma + ";");
    if (s.step()) return s.column_text(0);
    return {};
}

int read_pragma_int(sqlite3* db, const char* pragma) {
    Statement s(db, std::string("PRAGMA ") + pragma + ";");
    if (s.step()) return static_cast<int>(s.column_int64(0));
    return -1;
}

}  // namespace

void test_database() {
    // --- Открытие + схема -----------------------------------------------------
    {
        std::string path = tmp_db_path("broker_test_db_basic.db");
        Database db(path);

        // PRAGMA journal_mode == "wal"
        CHECK(read_pragma(db.conn(), "journal_mode") == "wal");

        // PRAGMA foreign_keys == 1
        CHECK(read_pragma_int(db.conn(), "foreign_keys") == 1);

        // Таблицы созданы
        {
            Statement s(db.conn(),
                "SELECT name FROM sqlite_master WHERE type='table' "
                "AND name IN ('topics','subscriptions','messages') "
                "ORDER BY name;");
            std::vector<std::string> names;
            while (s.step()) names.push_back(s.column_text(0));
            CHECK(names.size() == 3);
            CHECK(names[0] == "messages");
            CHECK(names[1] == "subscriptions");
            CHECK(names[2] == "topics");
        }

        // Индексы созданы
        {
            Statement s(db.conn(),
                "SELECT name FROM sqlite_master WHERE type='index' "
                "AND name LIKE 'idx_%' ORDER BY name;");
            std::vector<std::string> names;
            while (s.step()) names.push_back(s.column_text(0));
            CHECK(names.size() == 2);
            CHECK(names[0] == "idx_messages_acked");
            CHECK(names[1] == "idx_messages_topic_acked");
        }
    }

    // --- INSERT + SELECT ------------------------------------------------------
    {
        std::string path = tmp_db_path("broker_test_db_insert.db");
        Database db(path);

        // INSERT topic
        {
            Statement s(db.conn(), "INSERT INTO topics(name) VALUES (?);");
            s.bind(1, std::string("news"));
            CHECK(!s.step());  // SQLITE_DONE
        }

        // INSERT message
        {
            Statement s(db.conn(),
                "INSERT INTO messages(topic_id, payload, created_at) "
                "VALUES (1, ?, 1700000000);");
            s.bind(1, std::string("hello"));
            CHECK(!s.step());
        }

        // SELECT
        {
            Statement s(db.conn(),
                "SELECT id, payload, created_at, acked_at, delivered_count "
                "FROM messages WHERE topic_id = 1;");
            CHECK(s.step());
            CHECK(s.column_int64(0) == 1);
            CHECK(s.column_text(1) == "hello");
            CHECK(s.column_int64(2) == 1700000000);
            CHECK(s.column_is_null(3));       // acked_at IS NULL
            CHECK(s.column_int64(4) == 0);    // delivered_count default 0
            CHECK(!s.step());                  // одна строка
        }
    }

    // --- UPDATE acked_at + SELECT WHERE acked_at IS NULL ----------------------
    {
        std::string path = tmp_db_path("broker_test_db_ack.db");
        Database db(path);

        {
            Statement s(db.conn(), "INSERT INTO topics(name) VALUES ('t');");
            s.step();
        }
        for (int i = 0; i < 3; ++i) {
            Statement s(db.conn(),
                "INSERT INTO messages(topic_id, payload, created_at) "
                "VALUES (1, ?, 0);");
            s.bind(1, std::string("m") + std::to_string(i));
            s.step();
        }

        // Пометить #2 как acked
        {
            Statement s(db.conn(),
                "UPDATE messages SET acked_at = 12345 WHERE id = 2;");
            s.step();
        }

        // WHERE acked_at IS NULL → #1, #3
        {
            Statement s(db.conn(),
                "SELECT id FROM messages WHERE acked_at IS NULL ORDER BY id;");
            std::vector<int64_t> ids;
            while (s.step()) ids.push_back(s.column_int64(0));
            CHECK(ids.size() == 2);
            CHECK(ids[0] == 1);
            CHECK(ids[1] == 3);
        }
    }

    // --- foreign_keys реально работает ---------------------------------------
    // Ловит: забыли PRAGMA foreign_keys=ON → SQLite проглотит
    // несуществующий topic_id. Плохо: messages будет ссылаться в никуда.
    {
        std::string path = tmp_db_path("broker_test_db_fk.db");
        Database db(path);

        Statement s(db.conn(),
            "INSERT INTO messages(topic_id, payload, created_at) "
            "VALUES (999, 'x', 0);");  // topic_id=999 не существует
        CHECK_THROWS(s.step());
    }

    // --- UNIQUE(topic.name) --------------------------------------------------
    {
        std::string path = tmp_db_path("broker_test_db_unique.db");
        Database db(path);
        {
            Statement s(db.conn(), "INSERT INTO topics(name) VALUES ('t');");
            s.step();
        }
        Statement s(db.conn(), "INSERT INTO topics(name) VALUES ('t');");
        CHECK_THROWS(s.step());
    }

    // --- persist: переоткрытие файла ------------------------------------------
    // Ловит: "данные пишутся в память, не на диск" — классическая ошибка
    // при работе с SQLite (autocommit выключен, commit забыт).
    {
        std::string path = tmp_db_path("broker_test_db_persist.db");
        {
            Database db(path);
            Statement s(db.conn(), "INSERT INTO topics(name) VALUES ('persist');");
            s.step();
        }
        // Переоткрываем — данные должны быть на месте.
        {
            Database db(path);
            Statement s(db.conn(), "SELECT COUNT(*) FROM topics;");
            CHECK(s.step());
            CHECK(s.column_int64(0) == 1);
        }
    }

    // --- thread_local_connection ---------------------------------------------
    {
        std::string path = tmp_db_path("broker_test_db_tls.db");
        Database db(path);
        sqlite3* tl = db.thread_local_connection();
        CHECK(tl != nullptr);
        CHECK(tl != db.conn());  // отдельное соединение
        // Повторный вызов — то же соединение (кэш).
        CHECK(db.thread_local_connection() == tl);
        // PRAGMA foreign_keys выставлен и на TLS-соединении.
        CHECK(read_pragma_int(tl, "foreign_keys") == 1);
    }

    // --- два Database — независимые файлы ------------------------------------
    {
        std::string p1 = tmp_db_path("broker_test_db_indep1.db");
        std::string p2 = tmp_db_path("broker_test_db_indep2.db");
        Database d1(p1);
        Database d2(p2);
        {
            Statement s(d1.conn(), "INSERT INTO topics(name) VALUES ('a');");
            s.step();
        }
        {
            Statement s(d2.conn(), "INSERT INTO topics(name) VALUES ('b');");
            s.step();
        }
        {
            Statement s(d1.conn(), "SELECT COUNT(*) FROM topics;");
            CHECK(s.step());
            CHECK(s.column_int64(0) == 1);
        }
        {
            Statement s(d2.conn(), "SELECT COUNT(*) FROM topics;");
            CHECK(s.step());
            CHECK(s.column_int64(0) == 1);
        }
    }

    // --- Statement: RAII, move, reset ----------------------------------------
    {
        std::string path = tmp_db_path("broker_test_db_stmt.db");
        Database db(path);
        {
            Statement s(db.conn(), "INSERT INTO topics(name) VALUES (?);");
            s.bind(1, std::string("x"));
            CHECK(!s.step());
            s.reset();
            s.bind(1, std::string("y"));
            CHECK(!s.step());
        }
        {
            Statement s(db.conn(), "SELECT COUNT(*) FROM topics;");
            CHECK(s.step());
            CHECK(s.column_int64(0) == 2);
        }
    }

    // --- Statement: prepare с ошибкой бросает --------------------------------
    {
        std::string path = tmp_db_path("broker_test_db_badsql.db");
        Database db(path);
        CHECK_THROWS(Statement(db.conn(), "THIS IS NOT SQL;"));
    }

    // --- exec с ошибкой бросает ----------------------------------------------
    {
        std::string path = tmp_db_path("broker_test_db_badexec.db");
        Database db(path);
        CHECK_THROWS(db.exec("NOT A VALID SQL;"));
    }
}
