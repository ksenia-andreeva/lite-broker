#pragma once

#include <cstdint>   // uint16_t
#include <string>    // std::string

// Config — простая структура параметров запуска.
// Поля с дефолтами: Config{} уже валиден, но обычно создаётся через from_file().
//
// Методы бросают std::runtime_error при ошибке (с контекстом "file:line: ..."
// или "cli: ..."). Это осознанный выбор: без валидного конфига процесс
// продолжать бессмысленно, а std::optional / коды возврата заставили бы
// каждого вызывающего писать проверки.
struct Config {
    uint16_t    port              = 5555;
    std::string db_path           = "./broker.db";
    int         pool_size         = 4;
    int         queue_capacity    = 1000;
    std::string log_level         = "INFO";
    std::string log_file          = "./broker.log";
    int         ack_timeout_ms    = 5000;
    int         batch_interval_ms = 100;
    int         batch_size        = 50;

    // Читает key=value из файла. Бросает при: файл не открылся,
    // битая строка, неизвестный ключ, дубликат, нечисловое значение.
    static Config from_file(const std::string& path);

    // Перекрывает поля из argv: --key value или --key=value.
    // Пара --config <path> (и --config=<path>) ПРОПУСКАЕТСЯ —
    // её обрабатывает main, потому что main решает, какой файл читать.
    // Бросает при: неизвестный ключ, отсутствует значение.
    void apply_cli(int argc, char** argv);

    // Проверка диапазонов итогового конфига (после мерджа источников).
    // Вызывать один раз, после from_file + apply_cli.
    void validate() const;

    // "port=5555 db_path=... ..." в одну строку. Для лога;
    // сам ничего не логирует, чтобы не зависеть от Logger.
    std::string to_string() const;
};