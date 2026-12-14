// Database (.h/.cpp) — обёртка над SQLite-соединением, миграцией схемы и потоковыми подключениями.
//
// Назначение: открытие БД, настройка WAL/foreign_keys, создание таблиц и миграции.
//
// Особенности реализации (.cpp): thread_local map хранит соединения по (поток, Database*);
// localtime/ошибки SQLite освобождаются sqlite3_free; миграция проверяет наличие колонок
// через PRAGMA table_info и выполняет ALTER TABLE ADD COLUMN при необходимости.

#include "core/storage/Database.h"
#include "core/storage/Statement.h"
#include "core/util/Logger.h"
#include <sqlite3.h>
#include <stdexcept>
#include <unordered_map>

namespace {
thread_local std::unordered_map<const Database*, sqlite3*> g_tls_connections; // кэш соединений: (поток × Database) -> sqlite3*

void apply_pragmas(sqlite3* db) { // выставляет обязательные PRAGMA на новом соединении
    char* err = nullptr;
    int rc = sqlite3_exec(db, "PRAGMA foreign_keys=ON;", nullptr, nullptr, &err); // включает проверку внешних ключей (per-connection)
    if (rc != SQLITE_OK) {
        std::string msg = err ? err : "unknown";
        sqlite3_free(err); // освобождает текст ошибки SQLite
        throw std::runtime_error("PRAGMA foreign_keys: " + msg); // ошибка настройки соединения
    }
}
}  // namespace

Database::Database(const std::string& path) : path_(path) { // конструктор: открывает БД, включает WAL и делает миграцию
    db_ = open_connection(); // создаёт основное соединение с pragma foreign_keys
    char* err = nullptr;
    int rc = sqlite3_exec(db_, "PRAGMA journal_mode=WAL;", nullptr, nullptr, &err); // включает WAL для параллельного чтения и записи
    if (rc != SQLITE_OK) {
        std::string msg = err ? err : "unknown";
        sqlite3_free(err);
        sqlite3_close(db_); // закрывает соединение при ошибке
        db_ = nullptr;
        throw std::runtime_error("PRAGMA journal_mode=WAL: " + msg);
    }
    migrate(); // создаёт таблицы, индексы и применяет недостающие колонки
    LOG_INFO("storage", "Database opened: " << path_); // логирует успешное открытие
}

Database::~Database() { // деструктор: закрывает TLS-соединения текущего потока и основное соединение
    auto it = g_tls_connections.find(this); // ищет соединение текущего потока для этой БД
    if (it != g_tls_connections.end()) {
        sqlite3_close(it->second); // закрывает TLS-соединение
        g_tls_connections.erase(it); // удаляет запись из кэша
    }
    if (db_) { sqlite3_close(db_); db_ = nullptr; } // закрывает основное соединение
    LOG_INFO("storage", "Database closed: " << path_); // логирует закрытие
}

sqlite3* Database::open_connection() const { // открывает новое SQLite-соединение
    sqlite3* db = nullptr;
    int rc = sqlite3_open_v2(path_.c_str(), &db, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE, nullptr); // открывает/создаёт файл БД
    if (rc != SQLITE_OK) {
        std::string msg = db ? sqlite3_errmsg(db) : "open failed";
        if (db) sqlite3_close(db); // закрывает частично открытое соединение
        throw std::runtime_error("sqlite3_open_v2(" + path_ + "): " + msg);
    }
    apply_pragmas(db); // настраивает соединение (foreign_keys)
    return db; // возвращает готовое соединение
}

sqlite3* Database::thread_local_connection() const { // возвращает соединение для текущего потока (лениво создаёт)
    auto it = g_tls_connections.find(this); // ищет уже открытое соединение потока
    if (it != g_tls_connections.end()) return it->second; // возвращает из кэша
    sqlite3* db = open_connection(); // создаёт новое соединение с pragma
    g_tls_connections.emplace(this, db); // сохраняет в thread_local кэше
    return db; // возвращает новое соединение
}

void Database::exec(const std::string& sql) { // выполняет SQL без параметров
    char* err = nullptr;
    int rc = sqlite3_exec(db_, sql.c_str(), nullptr, nullptr, &err); // запускает запрос на основном соединении
    if (rc != SQLITE_OK) {
        std::string msg = err ? err : "unknown";
        sqlite3_free(err);
        throw std::runtime_error("exec: " + msg + " | sql: " + sql); // ошибка с текстом SQL
    }
}

void Database::add_column_if_missing(const std::string& table, const std::string& column, const std::string& type) { // добавляет колонку, если её нет
    Statement s(db_, "PRAGMA table_info(" + table + ");"); // читает список колонок таблицы
    while (s.step()) {
        if (s.column_text(1) == column) return;  // колонка уже есть — выходит
    }
    exec("ALTER TABLE " + table + " ADD COLUMN " + column + " " + type + ";"); // добавляет недостающую колонку
    LOG_INFO("storage", "migrated: added column " << table << "." << column); // логирует миграцию
}

void Database::migrate() { // создаёт схему и докатывает миграции
    exec(R"(CREATE TABLE IF NOT EXISTS topics (id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT NOT NULL UNIQUE);)"); // таблица топиков с уникальными именами
    exec(R"(CREATE TABLE IF NOT EXISTS subscriptions (id INTEGER PRIMARY KEY AUTOINCREMENT, 
        topic_id INTEGER NOT NULL, client_id INTEGER NOT NULL, FOREIGN KEY(topic_id) REFERENCES topics(id));)"); // таблица подписок с FK на топики
    exec(R"(CREATE TABLE IF NOT EXISTS messages (id INTEGER PRIMARY KEY AUTOINCREMENT, topic_id INTEGER NOT NULL, 
        payload TEXT NOT NULL, created_at INTEGER NOT NULL, acked_at INTEGER, delivered_count INTEGER NOT NULL DEFAULT 0, 
        reply_to TEXT, correlation_id TEXT, FOREIGN KEY(topic_id) REFERENCES topics(id));)"); // таблица сообщений с RPC-полями и FK
    exec("CREATE INDEX IF NOT EXISTS idx_messages_topic_acked ON messages(topic_id, acked_at);"); // индекс для выборок по топику и неподтверждённым
    exec("CREATE INDEX IF NOT EXISTS idx_messages_acked ON messages(acked_at);"); // индекс для быстрого поиска неподтверждённых
    add_column_if_missing("messages", "reply_to", "TEXT"); // миграция старых БД: добавляет reply_to
    add_column_if_missing("messages", "correlation_id", "TEXT"); // миграция старых БД: добавляет correlation_id
}