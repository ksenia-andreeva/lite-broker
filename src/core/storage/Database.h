#pragma once

#include <cstdint>
#include <string>

struct sqlite3;

class Database {
public:
    explicit Database(const std::string& path);
    ~Database();
    Database(const Database&) = delete;
    Database& operator=(const Database&) = delete;

    sqlite3* conn() const noexcept { return db_; }
    sqlite3* thread_local_connection() const;
    const std::string& path() const noexcept { return path_; }
    void exec(const std::string& sql);

private:
    void migrate();
    void add_column_if_missing(const std::string& table,
                               const std::string& column,
                               const std::string& type);
    sqlite3* open_connection() const;

    std::string path_;
    sqlite3* db_ = nullptr;
};
