#include "core/util/Logger.h"

#include <chrono>      // system_clock
#include <cctype>      // std::toupper
#include <ctime>       // std::localtime_r, std::tm
#include <iomanip>     // std::put_time, std::setw, std::setfill
#include <iostream>    // std::cout
#include <stdexcept>   // std::runtime_error
#include <thread>      // std::this_thread::get_id

namespace {

// Текущее время в формате "YYYY-MM-DD HH:MM:SS.mmm".
// localtime_r — POSIX (Linux), потокобезопасная версия localtime.
// Используем localtime_r, а не localtime, потому что localtime возвращает
// указатель на общий буфер — гонка данных при параллельных вызовах.
std::string timestamp_now() {
    using namespace std::chrono;
    auto now = system_clock::now();
    auto t   = system_clock::to_time_t(now);
    auto ms  = duration_cast<milliseconds>(now.time_since_epoch()) % 1000;

    std::tm tm_buf{};
    localtime_r(&t, &tm_buf);

    std::ostringstream os;
    os << std::put_time(&tm_buf, "%Y-%m-%d %H:%M:%S")
       << "." << std::setfill('0') << std::setw(3) << ms.count();
    return os.str();
}

std::string to_upper(const std::string& s) {
    std::string r = s;
    for (auto& c : r) {
        c = static_cast<char>(std::toupper(static_cast<unsigned char>(c)));
    }
    return r;
}

} // namespace

LogLevel parse_level(const std::string& s) {
    std::string u = to_upper(s);
    if (u == "DEBUG") return LogLevel::Debug;
    if (u == "INFO")  return LogLevel::Info;
    if (u == "WARN")  return LogLevel::Warn;
    if (u == "ERROR") return LogLevel::Error;
    throw std::runtime_error("unknown log level: '" + s + "'");
}

const char* level_name(LogLevel l) {
    switch (l) {
        case LogLevel::Debug: return "DEBUG";
        case LogLevel::Info:  return "INFO";
        case LogLevel::Warn:  return "WARN";
        case LogLevel::Error: return "ERROR";
    }
    return "?";
}

Logger& Logger::instance() {
    // Локальный static инициализируется ровно один раз, потокобезопасно
    // (C++11 гарантирует это). Деструктор вызовется при выходе из main.
    static Logger l;
    return l;
}

void Logger::init(LogLevel level, const std::string& file_path,
                  bool stdout_duplicate) {
    std::lock_guard<std::mutex> lk(mtx_);
    level_.store(level);
    to_stdout_ = stdout_duplicate;

    if (file_.is_open()) file_.close();
    file_.open(file_path, std::ios::out | std::ios::app);
    if (!file_.is_open()) {
        throw std::runtime_error("cannot open log file: " + file_path);
    }
}

void Logger::set_level(LogLevel l) {
    level_.store(l);
}

LogLevel Logger::level() const {
    return level_.load();
}

void Logger::log(LogLevel l, const std::string& component, const std::string& msg) {
    // Быстрый выход: не форматируем строку, если всё равно отфильтруется.
    if (l < level_.load()) return;

    std::ostringstream os;
    os << "[" << timestamp_now() << "]"
       << " [" << level_name(l) << "]"
       << " [" << std::this_thread::get_id() << "]"
       << " [" << component << "] "
       << msg;
    std::string line = os.str();

    std::lock_guard<std::mutex> lk(mtx_);
    if (to_stdout_) {
        std::cout << line << "\n";
        std::cout.flush();  // flush сразу: см. политику в шапке файла
    }
    if (file_.is_open()) {
        file_ << line << "\n";
        // Файл флашим только на Warn+: Debug/Info копятся в буфере,
        // это ускоряет горячий путь. Хвост допишется в деструкторе.
        if (l >= LogLevel::Warn) file_.flush();
    }
}

Logger::~Logger() {
    std::lock_guard<std::mutex> lk(mtx_);
    if (file_.is_open()) file_.flush();
}