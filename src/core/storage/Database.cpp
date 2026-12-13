#include "core/storage/Database.h"
#include "core/storage/Statement.h"
#include "core/util/Logger.h"

#include <sqlite3.h>
#include <stdexcept>
#include <unordered_map>

namespace {
thread_local std::unordered_map<const Database*, sqlite3*> g_tls_connections;

void apply_pragmas(sqlite3* db) {
    char* err = nullptr;
    int rc = sqlite3_exec(db, "PRAGMA foreign_keys=ON;", nullptr, nullptr, &err);
    if (rc != SQLITE_OK) {
        std::string msg = err ? err : "unknown";
        sqlite3_free(err);
        throw std::runtime_error("PRAGMA foreign_keys: " + msg);
    }
}
}  // namespace

Database::Database(const std::string& path) : path_(path) {
    db_ = open_connection();

    char* err = nullptr;
    int rc = sqlite3_exec(db_, "PRAGMA journal_mode=WAL;", nullptr, nullptr, &err);
    if (rc != SQLITE_OK) {
        std::string msg = err ? err : "unknown";
        sqlite3_free(err);
        sqlite3_close(db_);
        db_ = nullptr;
        throw std::runtime_error("PRAGMA journal_mode=WAL: " + msg);
    }
    migrate();
    LOG_INFO("storage", "Database opened: " << path_);
}

Database::~Database() {
    auto it = g_tls_connections.find(this);
    if (it != g_tls_connections.end()) {
        sqlite3_close(it->second);
        g_tls_connections.erase(it);
    }
    if (db_) { sqlite3_close(db_); db_ = nullptr; }
    LOG_INFO("storage", "Database closed: " << path_);
}

sqlite3* Database::open_connection() const {
    sqlite3* db = nullptr;
    int rc = sqlite3_open_v2(path_.c_str(), &db,
                             SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE, nullptr);
    if (rc != SQLITE_OK) {
        std::string msg = db ? sqlite3_errmsg(db) : "open failed";
        if (db) sqlite3_close(db);
        throw std::runtime_error("sqlite3_open_v2(" + path_ + "): " + msg);
    }
    apply_pragmas(db);
    return db;
}

sqlite3* Database::thread_local_connection() const {
    auto it = g_tls_connections.find(this);
    if (it != g_tls_connections.end()) return it->second;
    sqlite3* db = open_connection();
    g_tls_connections.emplace(this, db);
    return db;
}

void Database::exec(const std::string& sql) {
    char* err = nullptr;
    int rc = sqlite3_exec(db_, sql.c_str(), nullptr, nullptr, &err);
    if (rc != SQLITE_OK) {
        std::string msg = err ? err : "unknown";
        sqlite3_free(err);
        throw std::runtime_error("exec: " + msg + " | sql: " + sql);
    }
}

void Database::add_column_if_missing(const std::string& table,
                                     const std::string& column,
                                     const std::string& type) {
    Statement s(db_, "PRAGMA table_info(" + table + ");");
    while (s.step()) {
        if (s.column_text(1) == column) return;  // уже есть
    }
    exec("ALTER TABLE " + table + " ADD COLUMN " + column + " " + type + ";");
    LOG_INFO("storage", "migrated: added column " << table << "." << column);
}

void Database::migrate() {
    exec(R"(
        CREATE TABLE IF NOT EXISTS topics (
            id   INTEGER PRIMARY KEY AUTOINCREMENT,
            name TEXT NOT NULL UNIQUE
        );
    )");
    exec(R"(
        CREATE TABLE IF NOT EXISTS subscriptions (
            id        INTEGER PRIMARY KEY AUTOINCREMENT,
            topic_id  INTEGER NOT NULL,
            client_id INTEGER NOT NULL,
            FOREIGN KEY(topic_id) REFERENCES topics(id)
        );
    )");
    exec(R"(
        CREATE TABLE IF NOT EXISTS messages (
            id              INTEGER PRIMARY KEY AUTOINCREMENT,
            topic_id        INTEGER NOT NULL,
            payload         TEXT NOT NULL,
            created_at      INTEGER NOT NULL,
            acked_at        INTEGER,
            delivered_count INTEGER NOT NULL DEFAULT 0,
            reply_to        TEXT,
            correlation_id  TEXT,
            FOREIGN KEY(topic_id) REFERENCES topics(id)
        );
    )");
    exec("CREATE INDEX IF NOT EXISTS idx_messages_topic_acked "
         "ON messages(topic_id, acked_at);");
    exec("CREATE INDEX IF NOT EXISTS idx_messages_acked "
         "ON messages(acked_at);");

    // Миграция для БД, созданных до фазы 8: добавляем колонки, если их нет.
    add_column_if_missing("messages", "reply_to", "TEXT");
    add_column_if_missing("messages", "correlation_id", "TEXT");
}
