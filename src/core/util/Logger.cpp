// Logger (.h/.cpp) — потокобезопасный синглтон-логгер.
//
// Назначение: запись отформатированных логов с временем, уровнем, thread_id
// и компонентом в stdout и/или файл.
//
// Особенности реализации (.cpp): localtime_r вместо localtime (потокобезопасность);
// мьютекс защищает файл и stdout; stdout флашится всегда, файл — только на Warn+
// и при завершении; проверка уровня атомарная до захвата мьютекса.

#include "core/util/Logger.h"
#include <chrono>
#include <cctype>
#include <ctime>
#include <iomanip>
#include <iostream>
#include <stdexcept>
#include <thread>

namespace {
std::string timestamp_now() { // формирует текущую метку времени с миллисекундами
    using namespace std::chrono;
    auto now = system_clock::now();
    auto t = system_clock::to_time_t(now);
    auto ms = duration_cast<milliseconds>(now.time_since_epoch()) % 1000; // миллисекунды
    std::tm tm_buf{};
    localtime_r(&t, &tm_buf); // потокобезопасное преобразование времени
    std::ostringstream os;
    os << std::put_time(&tm_buf, "%Y-%m-%d %H:%M:%S") << "." << std::setfill('0') << std::setw(3) << ms.count(); // формат YYYY-MM-DD HH:MM:SS.mmm
    return os.str();
}

std::string to_upper(const std::string& s) { // приводит строку к верхнему регистру
    std::string r = s;
    for (auto& c : r) c = static_cast<char>(std::toupper(static_cast<unsigned char>(c))); // безопасное toupper
    return r;
}
} // namespace

LogLevel parse_level(const std::string& s) { // разбирает строку уровня логирования
    std::string u = to_upper(s); // регистронезависимое сравнение
    if (u == "DEBUG") return LogLevel::Debug;
    if (u == "INFO")  return LogLevel::Info;
    if (u == "WARN")  return LogLevel::Warn;
    if (u == "ERROR") return LogLevel::Error;
    throw std::runtime_error("unknown log level: '" + s + "'"); // неизвестный уровень
}

const char* level_name(LogLevel l) { // возвращает строковое имя уровня
    switch (l) {
        case LogLevel::Debug: return "DEBUG";
        case LogLevel::Info:  return "INFO";
        case LogLevel::Warn:  return "WARN";
        case LogLevel::Error: return "ERROR";
    }
    return "?"; // недостижимо при корректном enum
}

Logger& Logger::instance() { // возвращает синглтон-логгер
    static Logger l; // потокобезопасная инициализация (C++11)
    return l;
}

void Logger::init(LogLevel level, const std::string& file_path, bool stdout_duplicate) { // инициализация логгера
    std::lock_guard<std::mutex> lk(mtx_); // блокирует смену состояния
    level_.store(level); // сохраняет уровень
    to_stdout_ = stdout_duplicate; // настраивает дублирование в stdout
    if (file_.is_open()) file_.close(); // закрывает предыдущий файл, если был
    file_.open(file_path, std::ios::out | std::ios::app); // открывает файл на дозапись
    if (!file_.is_open()) throw std::runtime_error("cannot open log file: " + file_path); // ошибка открытия файла
}

void Logger::set_level(LogLevel l) { level_.store(l); } // атомарно меняет уровень логирования
LogLevel Logger::level() const { return level_.load(); } // атомарно читает текущий уровень

void Logger::log(LogLevel l, const std::string& component, const std::string& msg) { // запись одной строки лога
    if (l < level_.load()) return; // быстрый выход, если сообщение отфильтровано
    std::ostringstream os;
    os << "[" << timestamp_now() << "]" // временная метка
       << " [" << level_name(l) << "]" // уровень
       << " [" << std::this_thread::get_id() << "]" // ID потока
       << " [" << component << "] " << msg; // компонент и сообщение
    std::string line = os.str();
    std::lock_guard<std::mutex> lk(mtx_); // блокирует запись
    if (to_stdout_) { std::cout << line << "\n"; std::cout.flush(); } // вывод в stdout с немедленным flush
    if (file_.is_open()) { // запись в файл, если открыт
        file_ << line << "\n";
        if (l >= LogLevel::Warn) file_.flush(); // файл флашится на Warn+ (компромисс производительности)
    }
}

Logger::~Logger() { // деструктор: дожидается сброса буфера файла
    std::lock_guard<std::mutex> lk(mtx_);
    if (file_.is_open()) file_.flush(); // дописывает буферизованные строки на диск
}
