#include "core/storage/Statement.h"

#include <sqlite3.h>
#include <stdexcept>

Statement::Statement(sqlite3* db, const std::string& sql) {
    int rc = sqlite3_prepare_v2(db, sql.c_str(), -1, &stmt_, nullptr);
    if (rc != SQLITE_OK) {
        throw std::runtime_error(std::string("prepare: ") + sqlite3_errmsg(db));
    }
}

Statement::~Statement() {
    if (stmt_) {
        sqlite3_finalize(stmt_);
        stmt_ = nullptr;
    }
}

Statement::Statement(Statement&& other) noexcept : stmt_(other.stmt_) {
    other.stmt_ = nullptr;
}

Statement& Statement::operator=(Statement&& other) noexcept {
    if (this != &other) {
        if (stmt_) sqlite3_finalize(stmt_);
        stmt_ = other.stmt_;
        other.stmt_ = nullptr;
    }
    return *this;
}

void Statement::bind(int index, int64_t value) {
    int rc = sqlite3_bind_int64(stmt_, index, value);
    if (rc != SQLITE_OK) {
        throw std::runtime_error("bind(int64): rc=" + std::to_string(rc));
    }
}

void Statement::bind(int index, const std::string& value) {
    // SQLITE_TRANSIENT: sqlite КОПИРУЕТ строку в свой буфер. Без этого
    // sqlite хранил бы указатель на value.data(), который умрёт при выходе
    // из bind() — use-after-free в недрах sqlite. Классическая ловушка.
    int rc = sqlite3_bind_text(stmt_, index, value.c_str(),
                               static_cast<int>(value.size()),
                               SQLITE_TRANSIENT);
    if (rc != SQLITE_OK) {
        throw std::runtime_error("bind(text): rc=" + std::to_string(rc));
    }
}

void Statement::bind(int index, const char* value) {
    if (value == nullptr) { bind_null(index); return; }
    int rc = sqlite3_bind_text(stmt_, index, value, -1, SQLITE_TRANSIENT);
    if (rc != SQLITE_OK) {
        throw std::runtime_error("bind(text): rc=" + std::to_string(rc));
    }
}

void Statement::bind_null(int index) {
    int rc = sqlite3_bind_null(stmt_, index);
    if (rc != SQLITE_OK) {
        throw std::runtime_error("bind(null): rc=" + std::to_string(rc));
    }
}

bool Statement::step() {
    int rc = sqlite3_step(stmt_);
    if (rc == SQLITE_ROW)  return true;
    if (rc == SQLITE_DONE) return false;
    throw std::runtime_error("step: rc=" + std::to_string(rc));
}

void Statement::reset() {
    sqlite3_reset(stmt_);
    sqlite3_clear_bindings(stmt_);
}

int64_t Statement::column_int64(int col) const {
    return sqlite3_column_int64(stmt_, col);
}

std::string Statement::column_text(int col) const {
    const unsigned char* p = sqlite3_column_text(stmt_, col);
    if (p == nullptr) return {};
    int n = sqlite3_column_bytes(stmt_, col);
    return std::string(reinterpret_cast<const char*>(p),
                       static_cast<size_t>(n));
}

bool Statement::column_is_null(int col) const {
    return sqlite3_column_type(stmt_, col) == SQLITE_NULL;
}
