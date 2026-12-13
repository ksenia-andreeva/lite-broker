#include "core/util/Logger.h"

#include <cstdio>
#include <filesystem>
#include <fstream>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

extern int g_checks;
extern int g_failures;
#define CHECK(cond) do { \
    ++g_checks; \
    if (!(cond)) { ++g_failures; \
        std::fprintf(stderr, "FAIL %s:%d: %s\n", __FILE__, __LINE__, #cond); } \
} while (0)
#define CHECK_THROWS(expr) do { \
    ++g_checks; bool _threw = false; \
    try { (void)(expr); } catch (...) { _threw = true; } \
    if (!_threw) { ++g_failures; \
        std::fprintf(stderr, "FAIL %s:%d: expected throw: %s\n", \
                     __FILE__, __LINE__, #expr); } \
} while (0)

namespace fs = std::filesystem;

namespace {

// Прочитать весь файл в строку. Пустая строка, если файла нет.
std::string slurp(const std::string& path) {
    std::ifstream in(path);
    std::ostringstream os;
    os << in.rdbuf();
    return os.str();
}

// Закрыть текущий лог-файл (это flush'ит буфер) и открыть новый.
// Хак для тестов: без него после LOG_INFO данные могут сидеть в буфере
// std::ofstream и тест прочитает пустой файл. В фазе 5 добавим
// Logger::flush() для graceful shutdown — тогда заменим на flush().
void flush_via_reopen(const std::string& new_path) {
    Logger::instance().init(LogLevel::Info, new_path, false);
}

} // namespace

void test_logger() {
    // --- parse_level: все уровни, case-insensitive ----------------------------
    // Ловит: кто-то захочет "Warn" в конфиге — должно работать.
    CHECK(parse_level("DEBUG") == LogLevel::Debug);
    CHECK(parse_level("info")  == LogLevel::Info);
    CHECK(parse_level("Warn")  == LogLevel::Warn);
    CHECK(parse_level("ERROR") == LogLevel::Error);

    // --- parse_level: неизвестное значение ------------------------------------
    // Ловит: опечатка "verbose" тихо трактуется как Info.
    CHECK_THROWS(parse_level("verbose"));
    CHECK_THROWS(parse_level(""));

    // --- level_name -----------------------------------------------------------
    CHECK(std::string(level_name(LogLevel::Debug)) == "DEBUG");
    CHECK(std::string(level_name(LogLevel::Info))  == "INFO");
    CHECK(std::string(level_name(LogLevel::Warn))  == "WARN");
    CHECK(std::string(level_name(LogLevel::Error)) == "ERROR");

    // --- базовый формат строки ------------------------------------------------
    // Ловит: компонент/сообщение/уровень не попадают в вывод.
    {
        fs::path p = fs::temp_directory_path() / "broker_test_logger_fmt.log";
        Logger::instance().init(LogLevel::Debug, p.string(), false);

        LOG_INFO("net", "hello " << 42);
        LOG_WARN("pool", "warn-msg");

        // Закрываем файл через переоткрытие — это flush'ит std::ofstream.
        flush_via_reopen((fs::temp_directory_path() / "broker_test_logger_tmp.log").string());

        std::string s = slurp(p.string());
        CHECK(s.find("[INFO]")    != std::string::npos);
        CHECK(s.find("[WARN]")    != std::string::npos);
        CHECK(s.find("[net]")     != std::string::npos);
        CHECK(s.find("hello 42")  != std::string::npos);
        CHECK(s.find("warn-msg")  != std::string::npos);
        // thread_id — просто проверяем, что формат "[digits]" присутствует
        // (в скобках непустое число; конкретное значение платформозависимо).
        CHECK(s.find("] [")       != std::string::npos);
        // timestamp — что-то в формате YYYY-...
        CHECK(s.find("[20")       != std::string::npos);

        std::error_code ec;
        fs::remove(p, ec);
    }

    // --- фильтр по уровню -----------------------------------------------------
    // Ловит: LOG_INFO пишется при уровне Warn. Это критично для горячего
    // пути в фазе 1+ (тысячи DEBUG-сообщений в секунду).
    {
        fs::path p = fs::temp_directory_path() / "broker_test_logger_filter.log";
        Logger::instance().init(LogLevel::Warn, p.string(), false);

        LOG_DEBUG("t", "dbg-should-not-appear");
        LOG_INFO ("t", "info-should-not-appear");
        LOG_WARN ("t", "warn-should-appear");
        LOG_ERROR("t", "err-should-appear");

        flush_via_reopen((fs::temp_directory_path() / "broker_test_logger_tmp2.log").string());

        std::string s = slurp(p.string());
        CHECK(s.find("dbg-should-not-appear")  == std::string::npos);
        CHECK(s.find("info-should-not-appear") == std::string::npos);
        CHECK(s.find("warn-should-appear")     != std::string::npos);
        CHECK(s.find("err-should-appear")      != std::string::npos);

        std::error_code ec;
        fs::remove(p, ec);
    }

    // --- set_level в рантайме -------------------------------------------------
    // Ловит: set_level не влияет на фильтр (например, если level_ не atomic
    // и не читается в log()).
    {
        fs::path p = fs::temp_directory_path() / "broker_test_logger_setlevel.log";
        Logger::instance().init(LogLevel::Error, p.string(), false);

        LOG_INFO("t", "before-setlevel");
        Logger::instance().set_level(LogLevel::Debug);
        LOG_INFO("t", "after-setlevel");

        flush_via_reopen((fs::temp_directory_path() / "broker_test_logger_tmp3.log").string());

        std::string s = slurp(p.string());
        CHECK(s.find("before-setlevel") == std::string::npos);
        CHECK(s.find("after-setlevel")  != std::string::npos);

        std::error_code ec;
        fs::remove(p, ec);
    }

    // --- многопоточность ------------------------------------------------------
    // Ловит: гонку данных в log(). Если мьютекс не стоит — под TSan будет
    // race; без TSan — строки в файле будут рваться ("[IN[INFO]...").
    // 4 потока × 250 сообщений = 1000 строк, каждая должна быть целой.
    {
        fs::path p = fs::temp_directory_path() / "broker_test_logger_mt.log";
        Logger::instance().init(LogLevel::Debug, p.string(), false);

        constexpr int kThreads = 4;
        constexpr int kPerThread = 250;
        std::vector<std::thread> threads;
        for (int t = 0; t < kThreads; ++t) {
            threads.emplace_back([t]() {
                for (int i = 0; i < kPerThread; ++i) {
                    LOG_INFO("mt", "BEGIN-" << t << "-" << i
                                        << "-payload-END-" << t << "-" << i);
                }
            });
        }
        for (auto& th : threads) th.join();

        flush_via_reopen((fs::temp_directory_path() / "broker_test_logger_tmp4.log").string());

        std::ifstream in(p.string());
        std::string line;
        int lines = 0;
        int bad   = 0;
        while (std::getline(in, line)) {
            if (line.empty()) continue;
            ++lines;
            size_t b = line.find("BEGIN-");
            size_t e = line.find("END-");
            // В целой строке ровно один BEGIN- и один END-.
            // Два BEGIN- (или ни одного) = склейка двух сообщений = гонка.
            if (b == std::string::npos || e == std::string::npos) { ++bad; continue; }
            if (line.find("BEGIN-", b + 1) != std::string::npos)   { ++bad; continue; }
            if (line.find("END-",   e + 1) != std::string::npos)   { ++bad; continue; }
        }
        CHECK(lines == kThreads * kPerThread);
        CHECK(bad == 0);

        std::error_code ec;
        fs::remove(p, ec);
    }
}
