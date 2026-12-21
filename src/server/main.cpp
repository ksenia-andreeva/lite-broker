// main (.cpp) — точка входа исполняемого файла broker_server.
//
// Назначение: читает конфигурацию (файл + CLI), инициализирует логгер, создаёт и
// запускает BrokerServer, обрабатывает SIGINT/SIGTERM и выполняет плавную остановку.
//
// Особенности реализации (.cpp): тонкая обёртка без бизнес-логики; флаг остановки
// хранится в volatile sig_atomic_t (безопасен в обработчике сигнала); цикл ожидания
// периодически проверяет флаг; любые исключения перехватываются и выводятся в stderr.

#include "core/broker/BrokerServer.h"
#include "core/util/Config.h"
#include "core/util/Logger.h"
#include <chrono>
#include <csignal>
#include <exception>
#include <iostream>
#include <string>
#include <thread>

namespace {
volatile std::sig_atomic_t g_stop = 0; // флаг остановки, безопасный в signal handler
void on_signal(int) { g_stop = 1; } // обработчик SIGINT/SIGTERM
}  // namespace

int main(int argc, char** argv) { // точка входа
    try {
        std::string cfg_path = "config/broker.conf"; // путь к конфигу по умолчанию
        for (int i = 1; i < argc; ++i) { // поиск --config в аргументах
            std::string a = argv[i];
            if (a == "--config") {
                if (i + 1 < argc) { cfg_path = argv[i + 1]; break; } // значение следующего аргумента
            } else if (a.rfind("--config=", 0) == 0) {
                cfg_path = a.substr(9); // значение после "--config="
                break;
            }
        }

        Config cfg = Config::from_file(cfg_path); // загрузка файла конфигурации
        cfg.apply_cli(argc, argv); // перекрытие параметров из CLI
        cfg.validate(); // проверка диапазонов итогового конфига

        Logger::instance().init(parse_level(cfg.log_level), cfg.log_file); // инициализация логгера
        LOG_INFO("main", "starting broker: " << cfg.to_string()); // лог стартовых параметров

        BrokerServer server(cfg); // создание брокера (открытие БД, TcpServer и т.д.)

        server.start(); // запуск фоновых потоков и приёма соединений
        std::signal(SIGINT,  on_signal); // обработка Ctrl+C
        std::signal(SIGTERM, on_signal); // обработка SIGTERM

        LOG_INFO("main", "broker listening on port " << server.port() << ", press Ctrl+C to stop"); // сообщение о готовности
        while (!g_stop) { // ожидание сигнала остановки
            std::this_thread::sleep_for(std::chrono::milliseconds(100)); // периодическая проверка флага
        }
        LOG_INFO("main", "shutdown signal received"); // лог получения сигнала

        server.stop(); // плавная остановка всех подсистем
        LOG_INFO("main", "broker stopped cleanly"); // лог успешной остановки

    } catch (const std::exception& e) { // обработка фатальных ошибок запуска
        std::cerr << "fatal: " << e.what() << "\n"; // вывод в stderr
        return 1; // ненулевой код возврата
    }
    return 0; // успешное завершение
}