// Statement (.h) — RAII-обёртка над sqlite3_stmt (подготовленный SQL-запрос).
//
// Назначение: привязка параметров, выполнение шагов, чтение колонок и автоматический
// sqlite3_finalize в деструкторе (защита от утечек statement'ов).
//
// Особенности реализации (.h): только перемещение (move-only), индексы bind — 1-based,
// индексы колонок — 0-based; step() возвращает true на SQLITE_ROW и false на SQLITE_DONE.

#pragma once

#include <cstdint>
#include <string>

struct sqlite3; // предварительное объявление
struct sqlite3_stmt; // предварительное объявление

class Statement { // RAII-обёртка для sqlite3_stmt
public:
    Statement(sqlite3* db, const std::string& sql); // компилирует SQL, бросает при ошибке prepare
    ~Statement(); // освобождает statement через sqlite3_finalize
    Statement(const Statement&) = delete; // запрет копирования (владеет stmt_)
    Statement& operator=(const Statement&) = delete; // запрет присваивания
    Statement(Statement&& other) noexcept; // перемещение владения stmt_
    Statement& operator=(Statement&& other) noexcept; // перемещающее присваивание с финализацией старого

    void bind(int index, int64_t value); // привязывает 64-битное целое (индекс 1-based)
    void bind(int index, const std::string& value); // привязывает строку с копированием
    void bind(int index, const char* value); // привязывает C-строку (nullptr -> SQL NULL)
    void bind_null(int index); // привязывает SQL NULL

    bool step(); // выполняет шаг: true при SQLITE_ROW, false при SQLITE_DONE, иначе исключение
    void reset(); // сбрасывает statement и очищает привязки для повторного использования

    int64_t     column_int64(int col) const; // читает колонку как int64 (индекс 0-based)
    std::string column_text(int col) const; // читает колонку как строку (NULL -> "")
    bool        column_is_null(int col) const; // проверяет, что колонка равна SQL NULL

    sqlite3_stmt* raw() const noexcept { return stmt_; } // доступ к сырому указателю sqlite3_stmt

private:
    sqlite3_stmt* stmt_ = nullptr; // указатель на подготовленный запрос
};