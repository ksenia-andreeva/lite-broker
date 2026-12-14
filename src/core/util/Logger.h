// Logger (.h) — потокобезопасный синглтон-логгер с уровнями логирования и макросами.
//
// Назначение: единая точка записи логов в stdout и файл; фильтрация по уровню
// (Debug < Info < Warn < Error); макросы LOG_* для удобного форматирования.
//
// Особенности реализации (.h): паттерн Singleton через локальный static;
// уровень хранится в std::atomic для быстрой проверки без блокировки;
// запись защищена std::mutex; макросы проверяют уровень до создания ostringstream.

#pragma once

#include <atomic>
#include <fstream>
#include <mutex>
#include <sstream>
#include <string>

enum class LogLevel { Debug = 0, Info = 1, Warn = 2, Error = 3 }; // порядок важен для сравнения уровней

LogLevel parse_level(const std::string& s); // парсит строку в LogLevel (регистронезависимо, бросает при ошибке)
const char* level_name(LogLevel l); // возвращает строковое имя уровня для формата лога

class Logger { // синглтон-логгер, потокобезопасный
public:
    static Logger& instance(); // возвращает единственный экземпляр логгера
    void init(LogLevel level, const std::string& file_path, bool stdout_duplicate = true); // открывает файл и задаёт уровень (бросает при ошибке открытия)
    void set_level(LogLevel l); // меняет минимальный уровень логирования
    LogLevel level() const; // возвращает текущий минимальный уровень
    void log(LogLevel l, const std::string& component, const std::string& msg); // фильтрует, форматирует и пишет строку лога
    void debug(const std::string& c, const std::string& m) { log(LogLevel::Debug, c, m); } // обёртка для DEBUG
    void info (const std::string& c, const std::string& m) { log(LogLevel::Info,  c, m); } // обёртка для INFO
    void warn (const std::string& c, const std::string& m) { log(LogLevel::Warn,  c, m); } // обёртка для WARN
    void error(const std::string& c, const std::string& m) { log(LogLevel::Error, c, m); } // обёртка для ERROR
    ~Logger(); // деструктор: флашит открытый файл
    Logger(const Logger&) = delete; // запрет копирования (синглтон и мьютекс)
    Logger& operator=(const Logger&) = delete; // запрет присваивания

private:
    Logger() = default; // приватный конструктор для Singleton
    mutable std::mutex mtx_; // мьютекс для защиты записи в файл/stdout
    std::atomic<LogLevel> level_{LogLevel::Info}; // текущий уровень логирования (атомарный для быстрого чтения)
    std::ofstream file_; // поток файла лога
    bool to_stdout_ = true; // флаг дублирования в stdout
};

#define LOG_DEBUG(comp, expr) do { \ // макрос DEBUG: проверяет уровень до форматирования
    if (::Logger::instance().level() <= ::LogLevel::Debug) { \ // быстрый отсев по уровню
        std::ostringstream _log_os; _log_os << expr; \ // форматирование сообщения
        ::Logger::instance().debug((comp), _log_os.str()); \
    } \
} while (0)

#define LOG_INFO(comp, expr) do { \ // макрос INFO
    if (::Logger::instance().level() <= ::LogLevel::Info) { \
        std::ostringstream _log_os; _log_os << expr; \
        ::Logger::instance().info((comp), _log_os.str()); \
    } \
} while (0)

#define LOG_WARN(comp, expr) do { \ // макрос WARN
    if (::Logger::instance().level() <= ::LogLevel::Warn) { \
        std::ostringstream _log_os; _log_os << expr; \
        ::Logger::instance().warn((comp), _log_os.str()); \
    } \
} while (0)

#define LOG_ERROR(comp, expr) do { \ // макрос ERROR
    if (::Logger::instance().level() <= ::LogLevel::Error) { \
        std::ostringstream _log_os; _log_os << expr; \
        ::Logger::instance().error((comp), _log_os.str()); \
    } \
} while (0)