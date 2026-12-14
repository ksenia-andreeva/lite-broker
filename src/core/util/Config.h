// Config (.h) — структура параметров запуска брокера и методы её загрузки/валидации.
//
// Назначение: хранит все настройки с дефолтными значениями; умеет читать key=value
// из файла, перекрывать значениями CLI, проверять диапазоны и форматировать в строку.
//
// Особенности реализации (.h): агрегатная структура с дефолтами (Config{} уже валиден);
// методы бросают std::runtime_error с контекстом "file:line: ..." или "cli: ...".

#pragma once

#include <cstdint>
#include <string>

struct Config { // структура параметров запуска брокера
    uint16_t port = 5555; // порт прослушивания TCP
    std::string db_path = "./broker.db"; // путь к файлу SQLite
    int pool_size = 4; // число рабочих потоков пула
    int queue_capacity = 1000; // ёмкость очереди сообщений
    std::string log_level = "INFO"; // минимальный уровень логирования
    std::string log_file = "./broker.log"; // путь к файлу лога
    int ack_timeout_ms = 5000; // таймаут ожидания ACK (мс)
    int batch_interval_ms = 100; // интервал сброса батча в БД (мс)
    int batch_size = 50; // максимальный размер батча записи

    static Config from_file(const std::string& path); // читает key=value из файла (бросает при ошибке формата/открытия)
    void apply_cli(int argc, char** argv); // перекрывает поля из argv (--key value / --key=value), пропускает --config
    void validate() const; // проверяет диапазоны итогового конфига после мерджа источников
    std::string to_string() const; // возвращает строку со всеми параметрами для логирования
};