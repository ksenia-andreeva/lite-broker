#include "core/util/Config.h"

#include <cctype>      // std::isspace
#include <fstream>     // std::ifstream
#include <sstream>     // std::ostringstream
#include <stdexcept>   // std::runtime_error, std::invalid_argument, std::out_of_range
#include <vector>      // std::vector

namespace {

// Обрезать пробелы (в т.ч. \t\r\n) с обеих сторон.
// static_cast<unsigned char> обязателен: std::isspace с отрицательным char — UB.
std::string trim(const std::string& s) {
    size_t b = 0;
    while (b < s.size() && std::isspace(static_cast<unsigned char>(s[b]))) ++b;
    size_t e = s.size();
    while (e > b && std::isspace(static_cast<unsigned char>(s[e - 1]))) --e;
    return s.substr(b, e - b);
}

// Бросить ошибку с контекстом. Если line > 0 — "path:line: what",
// иначе "path: what" (для CLI line не нужен).
[[noreturn]] void throw_parse(const std::string& path, size_t line,
                              const std::string& what) {
    std::ostringstream os;
    if (line > 0) os << path << ":" << line << ": ";
    else          os << path << ": ";
    os << what;
    throw std::runtime_error(os.str());
}

// Разобрать целое. std::stoi сам по себе коварен: "123abc" даст 123,
// а нам нужно "всё или ничего". Поэтому проверяем, что распарсилось
// ровно len символов.
int parse_int(const std::string& path, size_t line,
              const std::string& key, const std::string& val) {
    try {
        size_t pos = 0;
        int v = std::stoi(val, &pos);
        if (pos != val.size()) {
            throw_parse(path, line,
                "key '" + key + "' expects integer, got '" + val + "'");
        }
        return v;
    } catch (const std::invalid_argument&) {
        throw_parse(path, line,
            "key '" + key + "' expects integer, got '" + val + "'");
    } catch (const std::out_of_range&) {
        throw_parse(path, line,
            "key '" + key + "' value out of range: '" + val + "'");
    }
}

// Применить одну пару key=value к cfg.
// Используется и из from_file (path=<файл>, line=N),
// и из apply_cli (path="<cli>", line=0).
void apply_kv(Config& cfg, const std::string& key, const std::string& val,
              const std::string& path, size_t line) {
    if (key == "port") {
        int v = parse_int(path, line, key, val);
        // uint16_t не переживёт выхода за диапазон при static_cast —
        // ловим здесь, а не в validate(), чтобы не молча обрезать.
        if (v < 0 || v > 65535) {
            throw_parse(path, line,
                "port must be in 0..65535, got " + val);
        }
        cfg.port = static_cast<uint16_t>(v);
    } else if (key == "db_path") {
        cfg.db_path = val;
    } else if (key == "pool_size") {
        cfg.pool_size = parse_int(path, line, key, val);
    } else if (key == "queue_capacity") {
        cfg.queue_capacity = parse_int(path, line, key, val);
    } else if (key == "log_level") {
        cfg.log_level = val;
    } else if (key == "log_file") {
        cfg.log_file = val;
    } else if (key == "ack_timeout_ms") {
        cfg.ack_timeout_ms = parse_int(path, line, key, val);
    } else if (key == "batch_interval_ms") {
        cfg.batch_interval_ms = parse_int(path, line, key, val);
    } else if (key == "batch_size") {
        cfg.batch_size = parse_int(path, line, key, val);
    } else {
        throw_parse(path, line, "unknown key '" + key + "'");
    }
}

} // namespace

Config Config::from_file(const std::string& path) {
    std::ifstream in(path);
    if (!in.is_open()) {
        throw std::runtime_error("cannot open config file: " + path);
    }

    Config cfg;
    std::vector<std::string> seen_keys;

    std::string line;
    size_t lineno = 0;
    while (std::getline(in, line)) {
        ++lineno;
        std::string s = trim(line);

        // Пустые строки и строки-комментарии.
        if (s.empty() || s[0] == '#') continue;

        size_t eq = s.find('=');
        if (eq == std::string::npos) {
            throw_parse(path, lineno, "expected 'key=value'");
        }

        std::string key = trim(s.substr(0, eq));
        std::string val = trim(s.substr(eq + 1));
        if (key.empty()) {
            throw_parse(path, lineno, "empty key");
        }

        // Дубликат ключа — ошибка: почти всегда это копипаст.
        for (const auto& sk : seen_keys) {
            if (sk == key) {
                throw_parse(path, lineno, "duplicate key '" + key + "'");
            }
        }
        seen_keys.push_back(key);

        apply_kv(cfg, key, val, path, lineno);
    }

    return cfg;
}

void Config::apply_cli(int argc, char** argv) {
    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];

        // --config и --config=<path> обрабатывает main (он решает,
        // какой файл читать); здесь просто пропускаем, чтобы не ругаться
        // "unknown key 'config'".
        if (arg == "--config") {
            if (i + 1 >= argc) {
                throw std::runtime_error("cli: --config requires value");
            }
            ++i;
            continue;
        }
        if (arg.rfind("--config=", 0) == 0) {
            continue;
        }

        // Ожидаем --key value или --key=value.
        if (arg.rfind("--", 0) != 0) {
            throw std::runtime_error(
                "cli: unexpected argument '" + arg + "' (expected --key value)");
        }
        std::string rest = arg.substr(2);

        std::string key, val;
        size_t eq = rest.find('=');
        if (eq != std::string::npos) {
            // --key=value
            key = rest.substr(0, eq);
            val = rest.substr(eq + 1);
        } else {
            // --key value
            key = rest;
            if (i + 1 >= argc) {
                throw std::runtime_error(
                    "cli: missing value for --" + key);
            }
            val = argv[++i];
        }
        if (key.empty()) {
            throw std::runtime_error("cli: empty key in '" + arg + "'");
        }

        // apply_kv бросит с контекстом "<cli>: ..." (line=0 → без номера строки).
        apply_kv(*this, key, val, "<cli>", 0);
    }
}

void Config::validate() const {
    // Дефолт 5555 проходит, но если пользователь явно выставил 0 — ловим.
    if (port == 0) {
        throw std::runtime_error("validate: port must be in 1..65535");
    }
    if (pool_size < 1) {
        throw std::runtime_error("validate: pool_size must be >= 1");
    }
    if (queue_capacity < 1) {
        throw std::runtime_error("validate: queue_capacity must be >= 1");
    }
    if (batch_size < 1) {
        throw std::runtime_error("validate: batch_size must be >= 1");
    }
    if (batch_interval_ms < 1) {
        throw std::runtime_error("validate: batch_interval_ms must be >= 1");
    }
    if (ack_timeout_ms < 0) {
        throw std::runtime_error("validate: ack_timeout_ms must be >= 0");
    }
    if (log_level.empty()) {
        throw std::runtime_error("validate: log_level must not be empty");
    }
    // Допустимые значения log_level проверяет Logger::parse_level в фазе 0.2 —
    // Config не должен знать про enum LogLevel, иначе util/Config и util/Logger
    // сцепятся взаимно.
}

std::string Config::to_string() const {
    std::ostringstream os;
    os << "port=" << port
       << " db_path=" << db_path
       << " pool_size=" << pool_size
       << " queue_capacity=" << queue_capacity
       << " log_level=" << log_level
       << " log_file=" << log_file
       << " ack_timeout_ms=" << ack_timeout_ms
       << " batch_interval_ms=" << batch_interval_ms
       << " batch_size=" << batch_size;
    return os.str();
}