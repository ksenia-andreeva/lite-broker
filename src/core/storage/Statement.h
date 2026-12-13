#pragma once

// Statement — RAII-обёртка над sqlite3_stmt.
//
//   Statement stmt(db, "INSERT INTO t VALUES (?)");
//   stmt.bind(1, 42);
//   stmt.step();   // деструктор: sqlite3_finalize
//
// Без RAII забудешь finalize на одной из веток (особенно при исключении) —
// утечка памяти и statement'ов (SQLite имеет лимит на их число).
//
// step() возвращает true при SQLITE_ROW (есть строка), false при SQLITE_DONE.
// Ошибка — std::runtime_error.

#include <cstdint>
#include <string>

struct sqlite3;
struct sqlite3_stmt;

class Statement {
public:
    Statement(sqlite3* db, const std::string& sql);
    ~Statement();

    Statement(const Statement&) = delete;
    Statement& operator=(const Statement&) = delete;
    Statement(Statement&& other) noexcept;
    Statement& operator=(Statement&& other) noexcept;

    // Индексы 1-based (SQLite).
    void bind(int index, int64_t value);
    void bind(int index, const std::string& value);
    void bind(int index, const char* value);   // nullptr → SQL NULL
    void bind_null(int index);

    // true = SQLITE_ROW, false = SQLITE_DONE. Иначе std::runtime_error.
    bool step();

    // Для повторного использования: bind + step заново.
    void reset();

    // Чтение колонок (0-based).
    int64_t     column_int64(int col) const;
    std::string column_text(int col) const;
    bool        column_is_null(int col) const;

    sqlite3_stmt* raw() const noexcept { return stmt_; }

private:
    sqlite3_stmt* stmt_ = nullptr;
};
