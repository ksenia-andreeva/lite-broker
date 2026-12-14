// Statement (.h/.cpp) — RAII-обёртка над sqlite3_stmt (подготовленный SQL-запрос).
//
// Назначение: безопасная компиляция SQL, привязка параметров, пошаговое выполнение
// и чтение колонок с автоматическим освобождением ресурса.
//
// Особенности реализации (.cpp): SQLITE_TRANSIENT при bind текста копирует строку
// в буфер SQLite (защита от use-after-free); reset() вызывает reset+clear_bindings;
// ошибки prepare/bind/step транслируются в std::runtime_error.

#include "core/storage/Statement.h"
#include <sqlite3.h>
#include <stdexcept>

Statement::Statement(sqlite3* db, const std::string& sql) { // компилирует подготовленный запрос
    int rc = sqlite3_prepare_v2(db, sql.c_str(), -1, &stmt_, nullptr); // парсит SQL в sqlite3_stmt
    if (rc != SQLITE_OK) throw std::runtime_error(std::string("prepare: ") + sqlite3_errmsg(db)); // ошибка компиляции SQL
}

Statement::~Statement() { // освобождает statement при уничтожении
    if (stmt_) { sqlite3_finalize(stmt_); stmt_ = nullptr; } // финализирует и обнуляет указатель
}

Statement::Statement(Statement&& other) noexcept : stmt_(other.stmt_) { // перемещающий конструктор: забирает владение
    other.stmt_ = nullptr; // обнуляет источник
}

Statement& Statement::operator=(Statement&& other) noexcept { // перемещающее присваивание
    if (this != &other) {
        if (stmt_) sqlite3_finalize(stmt_); // освобождает текущий statement
        stmt_ = other.stmt_; // забирает владение
        other.stmt_ = nullptr; // обнуляет источник
    }
    return *this;
}

void Statement::bind(int index, int64_t value) { // привязывает int64 по индексу 1-based
    int rc = sqlite3_bind_int64(stmt_, index, value); // выполняет привязку
    if (rc != SQLITE_OK) throw std::runtime_error("bind(int64): rc=" + std::to_string(rc)); // ошибка привязки
}

void Statement::bind(int index, const std::string& value) { // привязывает строку с копированием
    int rc = sqlite3_bind_text(stmt_, index, value.c_str(), static_cast<int>(value.size()), SQLITE_TRANSIENT); // SQLITE_TRANSIENT копирует строку в SQLite
    if (rc != SQLITE_OK) throw std::runtime_error("bind(text): rc=" + std::to_string(rc)); // ошибка привязки
}

void Statement::bind(int index, const char* value) { // привязывает C-строку
    if (value == nullptr) { bind_null(index); return; } // nullptr трактуется как SQL NULL
    int rc = sqlite3_bind_text(stmt_, index, value, -1, SQLITE_TRANSIENT); // копирует строку до нулевого байта
    if (rc != SQLITE_OK) throw std::runtime_error("bind(text): rc=" + std::to_string(rc)); // ошибка привязки
}

void Statement::bind_null(int index) { // привязывает SQL NULL
    int rc = sqlite3_bind_null(stmt_, index); // выполняет привязку
    if (rc != SQLITE_OK) throw std::runtime_error("bind(null): rc=" + std::to_string(rc)); // ошибка привязки
}

bool Statement::step() { // выполняет следующий шаг запроса
    int rc = sqlite3_step(stmt_); // шаг выполнения
    if (rc == SQLITE_ROW)  return true; // есть строка результата
    if (rc == SQLITE_DONE) return false; // выполнение завершено
    throw std::runtime_error("step: rc=" + std::to_string(rc)); // любая другая ошибка
}

void Statement::reset() { // сбрасывает statement для повторного использования
    sqlite3_reset(stmt_); // возвращает в начальное состояние
    sqlite3_clear_bindings(stmt_); // очищает привязанные параметры
}

int64_t Statement::column_int64(int col) const { return sqlite3_column_int64(stmt_, col); } // читает int64 из колонки (0-based)

std::string Statement::column_text(int col) const { // читает текст из колонки
    const unsigned char* p = sqlite3_column_text(stmt_, col); // получает указатель на строку SQLite
    if (p == nullptr) return {}; // NULL -> пустая строка
    int n = sqlite3_column_bytes(stmt_, col); // длина строки в байтах
    return std::string(reinterpret_cast<const char*>(p), static_cast<size_t>(n)); // копирует в std::string
}

bool Statement::column_is_null(int col) const { return sqlite3_column_type(stmt_, col) == SQLITE_NULL; } // проверяет SQL NULL в колонке