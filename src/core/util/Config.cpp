// Config (.h/.cpp) — загрузка, валидация и сериализация конфигурации брокера.
//
// Назначение: парсинг файла конфигурации и CLI-аргументов с приоритетом CLI > файл > дефолт.
//
// Особенности реализации (.cpp): строгий разбор key=value (trim, '#' комментарии, запрет
// дубликатов и неизвестных ключей); ошибки содержат путь и номер строки; parse_int
// отклоняет мусор после числа; apply_kv используется общим кодом для файла и CLI.

#include "core/util/Config.h"
#include <cctype>
#include <fstream>
#include <sstream>
#include <stdexcept>
#include <vector>

namespace {
std::string trim(const std::string& s) { // обрезает пробельные символы с обеих сторон строки
    size_t b = 0;
    while (b < s.size() && std::isspace(static_cast<unsigned char>(s[b]))) ++b; // ищет первый непробельный символ
    size_t e = s.size();
    while (e > b && std::isspace(static_cast<unsigned char>(s[e - 1]))) --e; // ищет последний непробельный символ
    return s.substr(b, e - b); // возвращает обрезанный срез
}

[[noreturn]] void throw_parse(const std::string& path, size_t line, const std::string& what) { // бросает ошибку парсинга с контекстом
    std::ostringstream os;
    if (line > 0) os << path << ":" << line << ": "; // формат с номером строки для файла
    else          os << path << ": "; // формат без строки для CLI
    os << what;
    throw std::runtime_error(os.str()); // бросает сформированное сообщение
}

int parse_int(const std::string& path, size_t line, const std::string& key, const std::string& val) { // строгий разбор целого числа
    try {
        size_t pos = 0;
        int v = std::stoi(val, &pos); // парсит число
        if (pos != val.size()) throw_parse(path, line, "key '" + key + "' expects integer, got '" + val + "'"); // отклоняет хвостовые символы
        return v; // возвращает значение
    } catch (const std::invalid_argument&) {
        throw_parse(path, line, "key '" + key + "' expects integer, got '" + val + "'"); // нечисловая строка
    } catch (const std::out_of_range&) {
        throw_parse(path, line, "key '" + key + "' value out of range: '" + val + "'"); // переполнение int
    }
}

void apply_kv(Config& cfg, const std::string& key, const std::string& val, const std::string& path, size_t line) { // применяет пару key=value к конфигу
    if (key == "port") { // обработка порта с проверкой uint16-диапазона
        int v = parse_int(path, line, key, val);
        if (v < 0 || v > 65535) throw_parse(path, line, "port must be in 0..65535, got " + val); // защита от обрезки static_cast
        cfg.port = static_cast<uint16_t>(v);
    } else if (key == "db_path") { cfg.db_path = val; } // путь к БД
    else if (key == "pool_size") { cfg.pool_size = parse_int(path, line, key, val); } // размер пула
    else if (key == "queue_capacity") { cfg.queue_capacity = parse_int(path, line, key, val); } // ёмкость очереди
    else if (key == "log_level") { cfg.log_level = val; } // уровень лога
    else if (key == "log_file") { cfg.log_file = val; } // файл лога
    else if (key == "ack_timeout_ms") { cfg.ack_timeout_ms = parse_int(path, line, key, val); } // таймаут ACK
    else if (key == "batch_interval_ms") { cfg.batch_interval_ms = parse_int(path, line, key, val); } // интервал батча
    else if (key == "batch_size") { cfg.batch_size = parse_int(path, line, key, val); } // размер батча
    else { throw_parse(path, line, "unknown key '" + key + "'"); } // неизвестный ключ — ошибка
}
} // namespace

Config Config::from_file(const std::string& path) { // читает и валидирует конфиг из файла
    std::ifstream in(path); // открывает файл на чтение
    if (!in.is_open()) throw std::runtime_error("cannot open config file: " + path); // ошибка открытия
    Config cfg; // конфиг с дефолтами
    std::vector<std::string> seen_keys; // для отслеживания дубликатов ключей
    std::string line;
    size_t lineno = 0;
    while (std::getline(in, line)) { // построчное чтение файла
        ++lineno; // номер текущей строки
        std::string s = trim(line); // убирает пробелы по краям
        if (s.empty() || s[0] == '#') continue; // пропускает пустые строки и комментарии
        size_t eq = s.find('='); // ищет разделитель
        if (eq == std::string::npos) throw_parse(path, lineno, "expected 'key=value'"); // строка без '='
        std::string key = trim(s.substr(0, eq)); // ключ без пробелов
        std::string val = trim(s.substr(eq + 1)); // значение без пробелов
        if (key.empty()) throw_parse(path, lineno, "empty key"); // пустой ключ запрещён
        for (const auto& sk : seen_keys) { // проверка дубликата ключа
            if (sk == key) throw_parse(path, lineno, "duplicate key '" + key + "'"); // дубликат — ошибка
        }
        seen_keys.push_back(key); // запоминает ключ
        apply_kv(cfg, key, val, path, lineno); // применяет пару к конфигу
    }
    return cfg; // возвращает заполненный конфиг
}

void Config::apply_cli(int argc, char** argv) { // перекрывает поля значениями из командной строки
    for (int i = 1; i < argc; ++i) { // обход аргументов
        std::string arg = argv[i];
        if (arg == "--config") { // пропускает --config <path> (обрабатывается в main)
            if (i + 1 >= argc) throw std::runtime_error("cli: --config requires value"); // нет значения
            ++i;
            continue;
        }
        if (arg.rfind("--config=", 0) == 0) continue; // пропускает --config=<path>
        if (arg.rfind("--", 0) != 0) throw std::runtime_error("cli: unexpected argument '" + arg + "' (expected --key value)"); // не флаг --...
        std::string rest = arg.substr(2); // убирает "--"
        std::string key, val;
        size_t eq = rest.find('='); // проверяет стиль --key=value
        if (eq != std::string::npos) {
            key = rest.substr(0, eq);
            val = rest.substr(eq + 1);
        } else { // стиль --key value
            key = rest;
            if (i + 1 >= argc) throw std::runtime_error("cli: missing value for --" + key); // нет значения
            val = argv[++i];
        }
        if (key.empty()) throw std::runtime_error("cli: empty key in '" + arg + "'"); // пустой ключ
        apply_kv(*this, key, val, "<cli>", 0); // применяет параметр (line=0 без номера строки)
    }
}

void Config::validate() const { // проверяет диапазоны итоговых параметров
    if (port == 0) throw std::runtime_error("validate: port must be in 1..65535"); // порт не может быть 0
    if (pool_size < 1) throw std::runtime_error("validate: pool_size must be >= 1"); // хотя бы один воркер
    if (queue_capacity < 1) throw std::runtime_error("validate: queue_capacity must be >= 1"); // ненулевая очередь
    if (batch_size < 1) throw std::runtime_error("validate: batch_size must be >= 1"); // ненулевой батч
    if (batch_interval_ms < 1) throw std::runtime_error("validate: batch_interval_ms must be >= 1"); // положительный интервал
    if (ack_timeout_ms < 0) throw std::runtime_error("validate: ack_timeout_ms must be >= 0"); // retry-таймаут >= 0
    if (log_level.empty()) throw std::runtime_error("validate: log_level must not be empty"); // уровень лога не пустой
}

std::string Config::to_string() const { // сериализует конфиг в строку для лога
    std::ostringstream os;
    os << "port=" << port << " db_path=" << db_path // базовые параметры
       << " pool_size=" << pool_size << " queue_capacity=" << queue_capacity // размеры пула и очереди
       << " log_level=" << log_level << " log_file=" << log_file // логирование
       << " ack_timeout_ms=" << ack_timeout_ms // таймаут ACK
       << " batch_interval_ms=" << batch_interval_ms << " batch_size=" << batch_size; // параметры батчинга
    return os.str(); // итоговая строка
}