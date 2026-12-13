#include "core/util/Config.h"

#include <cstdio>
#include <filesystem>
#include <fstream>
#include <initializer_list>
#include <string>
#include <vector>

// Макросы из test_main.cpp — объявлены в этом TU через extern-подобный трюк
// нельзя, поэтому просто копируем сигнатуры. Оба .cpp компилируются в один
// бинарь; g_checks/g_failures — общие линкованные символы.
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

// Записать содержимое в temp-файл и вернуть путь.
// Уникальное имя на основе счётчика — чтобы подтесты не мешали друг другу.
std::string write_tmp(const std::string& name, const std::string& content) {
    fs::path p = fs::temp_directory_path() / name;
    std::ofstream(p) << content;
    return p.string();
}

void remove_tmp(const std::string& path) {
    std::error_code ec;
    fs::remove(path, ec);  // не бросает, если файла нет
}

// Прогнать apply_cli с заданным набором аргументов.
// apply_cli хочет argc/argv, а нам удобнее initializer_list<string>.
void run_cli(Config& c, std::initializer_list<std::string> args) {
    std::vector<std::string> v{"prog"};
    v.insert(v.end(), args.begin(), args.end());
    std::vector<char*> argv;
    for (auto& s : v) argv.push_back(const_cast<char*>(s.c_str()));
    c.apply_cli(static_cast<int>(argv.size()), argv.data());
}

} // namespace

void test_config() {
    // --- from_file: happy path ------------------------------------------------
    // Ловит: парсер не читает какое-то из полей, или портит значение.
    {
        std::string p = write_tmp("broker_test_cfg_ok.conf",
            "port=6001\n"
            "db_path=/tmp/x.db\n"
            "pool_size=8\n"
            "queue_capacity=500\n"
            "log_level=DEBUG\n"
            "log_file=/tmp/x.log\n"
            "ack_timeout_ms=1000\n"
            "batch_interval_ms=50\n"
            "batch_size=20\n");
        Config c = Config::from_file(p);
        CHECK(c.port == 6001);
        CHECK(c.db_path == "/tmp/x.db");
        CHECK(c.pool_size == 8);
        CHECK(c.queue_capacity == 500);
        CHECK(c.log_level == "DEBUG");
        CHECK(c.log_file == "/tmp/x.log");
        CHECK(c.ack_timeout_ms == 1000);
        CHECK(c.batch_interval_ms == 50);
        CHECK(c.batch_size == 20);
        remove_tmp(p);
    }

    // --- from_file: пробелы и комментарии -------------------------------------
    // Ловит: парсер не триммит пробелы вокруг '=' или не пропускает '#'.
    {
        std::string p = write_tmp("broker_test_cfg_space.conf",
            "# comment line\n"
            "   port = 7000   \n"
            "\n"
            "  # indented comment\n"
            "pool_size = 2\n");
        Config c = Config::from_file(p);
        CHECK(c.port == 7000);
        CHECK(c.pool_size == 2);
        remove_tmp(p);
    }

    // --- from_file: неизвестный ключ ------------------------------------------
    // Ловит: опечатка 'pool_sise' молча игнорируется, потом полдня гадаешь,
    // почему пул не вырос. Хотим громко падать.
    {
        std::string p = write_tmp("broker_test_cfg_unknown.conf",
            "pool_sise=8\n");
        CHECK_THROWS(Config::from_file(p));
        remove_tmp(p);
    }

    // --- from_file: битый формат (нет '=') ------------------------------------
    // Ловит: строка "port 5555" тихо принимается как ключ без значения.
    {
        std::string p = write_tmp("broker_test_cfg_noeq.conf", "port 5555\n");
        CHECK_THROWS(Config::from_file(p));
        remove_tmp(p);
    }

    // --- from_file: пустой ключ -----------------------------------------------
    // Ловит: "=5555" трактуется как ключ "".
    {
        std::string p = write_tmp("broker_test_cfg_emptykey.conf", "=5555\n");
        CHECK_THROWS(Config::from_file(p));
        remove_tmp(p);
    }

    // --- from_file: дубликат ключа --------------------------------------------
    // Ловит: "последний выигрывает" — почти всегда признак копипаста,
    // лучше явная ошибка.
    {
        std::string p = write_tmp("broker_test_cfg_dup.conf",
            "port=5555\nport=6000\n");
        CHECK_THROWS(Config::from_file(p));
        remove_tmp(p);
    }

    // --- from_file: нечисловое значение для числового поля --------------------
    // Ловит: наивный std::stoi("123abc") вернёт 123, мусор молча съестся.
    {
        std::string p = write_tmp("broker_test_cfg_badint.conf", "port=abc\n");
        CHECK_THROWS(Config::from_file(p));
        remove_tmp(p);
    }

    // --- from_file: port вне диапазона ----------------------------------------
    // Ловит: static_cast<uint16_t>(70000) даст мусор.
    {
        std::string p = write_tmp("broker_test_cfg_bigport.conf", "port=70000\n");
        CHECK_THROWS(Config::from_file(p));
        remove_tmp(p);
    }

    // --- from_file: отсутствующий файл ----------------------------------------
    // Ловит: молчаливое падение с дефолтами вместо явной ошибки.
    {
        CHECK_THROWS(Config::from_file("/tmp/broker_test_no_such_file_xyz.conf"));
    }

    // --- apply_cli: перекрывает файл ------------------------------------------
    // Ловит: неправильный приоритет источников (файл затирает CLI).
    {
        std::string p = write_tmp("broker_test_cfg_cli.conf", "port=5555\n");
        Config c = Config::from_file(p);
        run_cli(c, {"--port", "6000"});
        CHECK(c.port == 6000);
        remove_tmp(p);
    }

    // --- apply_cli: --key=value тоже работает ---------------------------------
    // Ловит: поддержку только одного стиля.
    {
        Config c;
        run_cli(c, {"--port=6000", "--log_level=WARN"});
        CHECK(c.port == 6000);
        CHECK(c.log_level == "WARN");
    }

    // --- apply_cli: --config пропускается -------------------------------------
    // Ловит: "unknown key 'config'" — apply_cli не должен пытаться
    // трактовать --config как параметр конфига. Это работа main.
    {
        Config c;
        run_cli(c, {"--config", "/tmp/some.conf", "--port", "6000"});
        CHECK(c.port == 6000);
    }
    {
        Config c;
        run_cli(c, {"--config=/tmp/some.conf", "--port", "6000"});
        CHECK(c.port == 6000);
    }

    // --- apply_cli: неизвестный ключ ------------------------------------------
    {
        Config c;
        CHECK_THROWS(run_cli(c, {"--nosuch", "1"}));
    }

    // --- apply_cli: --key без значения ----------------------------------------
    {
        Config c;
        CHECK_THROWS(run_cli(c, {"--port"}));
    }

    // --- validate: диапазоны --------------------------------------------------
    // Ловит: отрицательный pool_size, нулевой port. validate() — последний
    // барьер перед запуском, должен ловить всё, что не поймал apply_kv.
    {
        Config c; c.pool_size = 0;     CHECK_THROWS(c.validate());
    }
    {
        Config c; c.port = 0;          CHECK_THROWS(c.validate());
    }
    {
        Config c; c.queue_capacity = 0; CHECK_THROWS(c.validate());
    }
    {
        Config c; c.batch_size = 0;    CHECK_THROWS(c.validate());
    }
    {
        Config c; c.ack_timeout_ms = -1; CHECK_THROWS(c.validate());
    }
    {
        // Дефолтный Config проходит validate — иначе main не запустится.
        Config c;
        c.validate();  // не бросает
        ++g_checks;    // отмечаем, что дошли
    }

    // --- to_string ------------------------------------------------------------
    // Ловит: забытое поле в форматтере — в логе не увидишь параметр,
    // по которому потом сравниваешь замеры.
    {
        Config c;
        std::string s = c.to_string();
        CHECK(s.find("port=5555")          != std::string::npos);
        CHECK(s.find("db_path=./broker.db")!= std::string::npos);
        CHECK(s.find("pool_size=4")        != std::string::npos);
        CHECK(s.find("queue_capacity=1000")!= std::string::npos);
        CHECK(s.find("log_level=INFO")     != std::string::npos);
        CHECK(s.find("log_file=./broker.log") != std::string::npos);
        CHECK(s.find("ack_timeout_ms=5000")!= std::string::npos);
        CHECK(s.find("batch_interval_ms=100") != std::string::npos);
        CHECK(s.find("batch_size=50")      != std::string::npos);
    }
}
