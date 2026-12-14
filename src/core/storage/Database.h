// Database (.h) — обёртка над SQLite-соединением, миграцией схемы и потоковыми подключениями.
//
// Назначение: открывает/создаёт БД, включает WAL и внешние ключи, создаёт таблицы
// и индексы, отдаёт основное и thread-local соединения для чтения.
//
// Особенности реализации (.h/.cpp): WAL включается один раз в конструкторе, а
// PRAGMA foreign_keys=ON — на каждом открываемом соединении; для чтения из разных
// потоков используется thread_local-кэш соединений по указателю на Database.

#pragma once

#include <cstdint>
#include <string>

struct sqlite3; // предварительное объявление типа SQLite

class Database { // владелец соединения с файлом SQLite
public:
    explicit Database(const std::string& path); // открывает/создаёт БД и выполняет миграцию
    ~Database(); // закрывает соединения текущего потока и основное соединение
    Database(const Database&) = delete; // запрет копирования (владеет сырым sqlite3*)
    Database& operator=(const Database&) = delete; // запрет присваивания

    sqlite3* conn() const noexcept { return db_; } // основное соединение (для writer и тестов)
    sqlite3* thread_local_connection() const; // отдельное ленивое соединение для текущего потока (читатели)
    const std::string& path() const noexcept { return path_; } // путь к файлу БД
    void exec(const std::string& sql); // выполнение SQL без параметров (DDL/PRAGMA), бросает при ошибке

private:
    void migrate(); // создаёт таблицы/индексы и докатывает отсутствующие колонки
    void add_column_if_missing(const std::string& table, const std::string& column, const std::string& type); // миграция ALTER TABLE при отсутствии колонки
    sqlite3* open_connection() const; // открывает соединение и выставляет PRAGMA foreign_keys

    std::string path_; // путь к файлу БД
    sqlite3* db_ = nullptr; // основное соединение (writer)
};