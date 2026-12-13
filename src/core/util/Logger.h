#pragma once

// Порядок: сначала ВСЕ #include, потом объявления.
#include <atomic>
#include <fstream>
#include <mutex>
#include <sstream>
#include <string>

// Уровни логирования. Debug < Info < Warn < Error.
enum class LogLevel { Debug = 0, Info = 1, Warn = 2, Error = 3 };

// Парсит строку в LogLevel, case-insensitive. Бросает std::runtime_error.
LogLevel parse_level(const std::string& s);

// Строковое имя уровня для лога: "DEBUG"/"INFO"/"WARN"/"ERROR".
const char* level_name(LogLevel l);

// Логгер-синглтон. Потокобезопасен: записи в файл/stdout под мьютексом.
class Logger {
public:
    static Logger& instance();

    // Открывает файл на дозапись. Бросает std::runtime_error при ошибке.
    void init(LogLevel level, const std::string& file_path,
              bool stdout_duplicate = true);

    void set_level(LogLevel l);
    LogLevel level() const;

    // Основной метод: фильтрует по уровню, форматирует, пишет.
    void log(LogLevel l, const std::string& component, const std::string& msg);

    void debug(const std::string& c, const std::string& m) { log(LogLevel::Debug, c, m); }
    void info (const std::string& c, const std::string& m) { log(LogLevel::Info,  c, m); }
    void warn (const std::string& c, const std::string& m) { log(LogLevel::Warn,  c, m); }
    void error(const std::string& c, const std::string& m) { log(LogLevel::Error, c, m); }

    ~Logger();

    Logger(const Logger&) = delete;
    Logger& operator=(const Logger&) = delete;

private:
    Logger() = default;

    mutable std::mutex mtx_;
    std::atomic<LogLevel> level_{LogLevel::Info};
    std::ofstream file_;
    bool to_stdout_ = true;
};

// Макросы. Проверка уровня стоит ДО ostringstream — если сообщение
// отфильтруется, не тратим время на форматирование.
#define LOG_DEBUG(comp, expr) do { \
    if (::Logger::instance().level() <= ::LogLevel::Debug) { \
        std::ostringstream _log_os; _log_os << expr; \
        ::Logger::instance().debug((comp), _log_os.str()); \
    } \
} while (0)

#define LOG_INFO(comp, expr) do { \
    if (::Logger::instance().level() <= ::LogLevel::Info) { \
        std::ostringstream _log_os; _log_os << expr; \
        ::Logger::instance().info((comp), _log_os.str()); \
    } \
} while (0)

#define LOG_WARN(comp, expr) do { \
    if (::Logger::instance().level() <= ::LogLevel::Warn) { \
        std::ostringstream _log_os; _log_os << expr; \
        ::Logger::instance().warn((comp), _log_os.str()); \
    } \
} while (0)

#define LOG_ERROR(comp, expr) do { \
    if (::Logger::instance().level() <= ::LogLevel::Error) { \
        std::ostringstream _log_os; _log_os << expr; \
        ::Logger::instance().error((comp), _log_os.str()); \
    } \
} while (0)
