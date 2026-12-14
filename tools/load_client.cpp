// broker_load_client (.cpp) — консольная утилита для тестирования брокера (4 режима работы).
//
// Назначение: имитирует реальных клиентов — публикацию (sensor), подписку и чтение (logger),
// а также request-reply (rpc-service и rpc-client).
//
// Особенности реализации (.cpp): использует Socket и Framing (length-prefix) из libbroker_core;
// неблокирующее ожидание ответа реализовано через poll(); корректно обрабатывает SIGINT/SIGTERM
// через атомарный флаг g_stop; для RPC извлекает correlation_id и reply_to из кадра MESSAGE.

#include "core/net/Socket.h"
#include "core/net/Framing.h"
#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdlib>
#include <iostream>
#include <poll.h>
#include <sstream>
#include <stdexcept>
#include <string>
#include <thread>
#include <arpa/inet.h>
#include <sys/socket.h>
#include <unistd.h>

namespace {
std::atomic<bool> g_stop{false}; // флаг остановки по сигналу
void on_signal(int) { g_stop = true; } // обработчик SIGINT/SIGTERM

Socket tcp_connect(const std::string& host, uint16_t port) { // создаёт TCP-подключение к брокеру
    int fd = ::socket(AF_INET, SOCK_STREAM, 0); // создаёт IPv4 TCP-сокет
    if (fd < 0) throw std::runtime_error("socket()"); // ошибка создания сокета
    sockaddr_in addr{}; // адрес сервера
    addr.sin_family = AF_INET; // IPv4
    addr.sin_port = htons(port); // порт в сетевом порядке байтов
    if (::inet_pton(AF_INET, host.c_str(), &addr.sin_addr) != 1) { // преобразует IP из строки
        ::close(fd); throw std::runtime_error("inet_pton"); // закрывает сокет и бросает ошибку
    }
    if (::connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) { // устанавливает соединение
        ::close(fd); throw std::runtime_error("connect()"); // закрывает сокет при ошибке
    }
    return Socket(fd); // оборачивает fd в RAII-объект
}

std::string recv_str(int fd) { // читает один кадр и возвращает его как строку
    auto f = read_frame(fd); // читает length-prefix кадр
    if (!f.has_value()) throw std::runtime_error("connection closed"); // EOF считается ошибкой соединения
    return std::string(f->begin(), f->end()); // преобразует байты в строку
}

void send_str(int fd, const std::string& s) { write_frame(fd, s); } // отправляет строку как кадр

bool recv_str_timeout(int fd, int timeout_ms, std::string& out) { // читает кадр с таймаутом через poll
    struct pollfd p{fd, POLLIN, 0}; // структура опроса дескриптора
    if (::poll(&p, 1, timeout_ms) <= 0) return false; // таймаут или ошибка
    try { out = recv_str(fd); } catch (...) { return false; } // ошибка чтения — возвращает false
    return true; // кадр успешно прочитан
}

std::string extract_field(const std::string& msg, const std::string& key) { // извлекает значение поля key=... из MESSAGE
    std::string needle = " " + key + "="; // шаблон поиска поля
    size_t pos = msg.find(needle); // позиция начала поля
    if (pos == std::string::npos) return ""; // поле отсутствует
    pos += needle.size(); // сдвиг на длину шаблона
    size_t end = msg.find(' ', pos); // конец значения
    if (end == std::string::npos) end = msg.size(); // значение до конца строки
    return msg.substr(pos, end - pos); // возвращает срез значения
}

std::string ack_for_message(const std::string& msg) { // формирует команду ACK <id> по кадру MESSAGE
    std::istringstream is(msg); // поток для разбора строки
    std::string tag, id_s; is >> tag >> id_s; // первое слово — MESSAGE, второе — id
    return "ACK " + id_s; // возвращает команду подтверждения
}

int run_sensor(int argc, char** argv) { // режим producer: отправляет N сообщений в топик
    if (argc < 7) { std::cerr << "usage: sensor <port> <topic> <count> <interval_ms> <payload>\n"; return 1; } // проверка аргументов
    auto port = static_cast<uint16_t>(std::stoi(argv[2])); // порт брокера
    std::string topic = argv[3]; // топик публикации
    int count = std::stoi(argv[4]); // число сообщений
    int interval_ms = std::stoi(argv[5]); // интервал между сообщениями
    std::string payload = argv[6]; // префикс payload
    Socket sock = tcp_connect("127.0.0.1", port); // подключается к брокеру
    auto t0 = std::chrono::steady_clock::now(); // старт замера времени
    int sent = 0; // счётчик отправленных
    for (int i = 0; i < count && !g_stop.load(); ++i) { // цикл отправки
        std::string body = "PUBLISH " + topic + " " + payload + ":" + std::to_string(i); // формирует PUBLISH с уникальным payload
        send_str(sock.fd(), body); // отправляет команду
        if (recv_str(sock.fd()) != "OK") { std::cerr << "unexpected reply\n"; return 2; } // ждёт OK на PUBLISH
        ++sent; // увеличивает счётчик
        if (interval_ms > 0) std::this_thread::sleep_for(std::chrono::milliseconds(interval_ms)); // задержка при ненулевом интервале
    }
    auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - t0).count(); // длительность
    std::cout << "[sensor] sent=" << sent << " topic=" << topic << " elapsed=" << ms << "ms"; // вывод статистики
    if (ms > 0) std::cout << " rate=" << (sent * 1000.0 / ms) << " msg/s"; // скорость отправки
    std::cout << "\n";
    return 0;
}

int run_logger(int argc, char** argv) { // режим consumer: подписка, чтение и ACK в течение duration_s
    if (argc < 5) { std::cerr << "usage: logger <port> <topic> <duration_sec>\n"; return 1; } // проверка аргументов
    auto port = static_cast<uint16_t>(std::stoi(argv[2])); // порт
    std::string topic = argv[3]; // топик подписки
    int duration_s = std::stoi(argv[4]); // длительность работы
    Socket sock = tcp_connect("127.0.0.1", port); // подключается к брокеру
    send_str(sock.fd(), "SUBSCRIBE " + topic); // отправляет SUBSCRIBE
    if (recv_str(sock.fd()) != "OK") { std::cerr << "SUBSCRIBE failed\n"; return 2; } // ждёт OK
    auto t_end = std::chrono::steady_clock::now() + std::chrono::seconds(duration_s); // время окончания работы
    auto t0 = std::chrono::steady_clock::now(); // старт замера
    int received = 0; // счётчик полученных MESSAGE
    while (!g_stop.load() && std::chrono::steady_clock::now() < t_end) { // цикл чтения до таймаута/сигнала
        std::string msg;
        if (!recv_str_timeout(sock.fd(), 200, msg)) continue; // таймаут чтения — продолжаем
        if (msg.rfind("MESSAGE ", 0) != 0) continue; // пропускает не-MESSAGE кадры
        ++received; // учитывает доставленное сообщение
        try { send_str(sock.fd(), ack_for_message(msg)); (void)recv_str(sock.fd()); } // отправляет ACK и читает OK
        catch (...) {}
    }
    auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - t0).count(); // длительность
    std::cout << "[logger] topic=" << topic << " received=" << received << " in " << ms << "ms"; // вывод статистики
    if (ms > 0) std::cout << " rate=" << (received * 1000.0 / ms) << " msg/s"; // скорость получения
    std::cout << "\n";
    return 0;
}

int run_rpc_service(int argc, char** argv) { // режим responder: принимает запросы и отвечает в reply_to
    if (argc < 5) { std::cerr << "usage: rpc-service <port> <req_topic> <reply_topic>\n"; return 1; } // проверка аргументов
    auto port = static_cast<uint16_t>(std::stoi(argv[2])); // порт
    std::string req_topic = argv[3], reply_topic = argv[4]; // топики запроса и ответа (reply_topic резервный)
    Socket sock = tcp_connect("127.0.0.1", port); // подключение к брокеру
    send_str(sock.fd(), "SUBSCRIBE " + req_topic); // подписка на топик запросов
    if (recv_str(sock.fd()) != "OK") { std::cerr << "SUBSCRIBE failed\n"; return 2; } // ожидание OK
    int handled = 0; // счётчик обработанных запросов
    while (!g_stop.load()) { // цикл обработки до сигнала
        std::string msg;
        if (!recv_str_timeout(sock.fd(), 200, msg)) continue; // таймаут — повторяем
        if (msg.rfind("MESSAGE ", 0) != 0) continue; // игнорируем не-MESSAGE
        std::string corr = extract_field(msg, "correlation_id"); // извлекает correlation_id
        std::string reply_to = extract_field(msg, "reply_to"); // извлекает reply_to
        try { send_str(sock.fd(), ack_for_message(msg)); (void)recv_str(sock.fd()); } // подтверждает получение запроса
        catch (...) {}
        if (corr.empty() || reply_to.empty()) continue; // без RPC-полей отвечать некуда
        try {
            send_str(sock.fd(), "PUBLISH " + reply_to + " pong correlation_id=" + corr); // отправляет ответ в reply_to
            (void)recv_str(sock.fd()); // читает OK
            ++handled; // учитывает обработанный запрос
        } catch (...) {}
    }
    std::cout << "[rpc-service] handled=" << handled << "\n"; // итог работы сервиса
    return 0;
}

int run_rpc_client(int argc, char** argv) { // режим requester: шлёт запросы и ждёт ответы по correlation_id
    if (argc < 6) { std::cerr << "usage: rpc-client <port> <req_topic> <reply_topic> <count>\n"; return 1; } // проверка аргументов
    auto port = static_cast<uint16_t>(std::stoi(argv[2])); // порт
    std::string req_topic = argv[3], reply_topic = argv[4]; // топики запросов и ответов
    int count = std::stoi(argv[5]); // число запросов
    Socket sock = tcp_connect("127.0.0.1", port); // подключение к брокеру
    send_str(sock.fd(), "SUBSCRIBE " + reply_topic); // подписка на топик ответов
    if (recv_str(sock.fd()) != "OK") { std::cerr << "SUBSCRIBE failed\n"; return 2; } // ожидание OK
    auto t0 = std::chrono::steady_clock::now(); // старт замера
    int matched = 0; // счётчик успешно сопоставленных ответов
    for (int i = 0; i < count && !g_stop.load(); ++i) { // цикл отправки запросов
        std::string corr = "corr-" + std::to_string(i); // уникальный correlation_id
        try {
            send_str(sock.fd(), "PUBLISH " + req_topic + " ping reply_to=" + reply_topic + " correlation_id=" + corr); // публикует запрос
            (void)recv_str(sock.fd()); // читает OK на PUBLISH
        } catch (...) { break; } // обрыв — выходим
        auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(3); // дедлайн ожидания ответа
        bool got = false; // флаг получения ответа
        while (!g_stop.load() && std::chrono::steady_clock::now() < deadline) { // ждёт ответ до дедлайна
            std::string msg;
            if (!recv_str_timeout(sock.fd(), 200, msg)) continue; // таймаут чтения — повторяем
            if (msg.rfind("MESSAGE ", 0) != 0) continue; // игнорируем не-MESSAGE
            try { send_str(sock.fd(), ack_for_message(msg)); (void)recv_str(sock.fd()); } // подтверждает полученный ответ
            catch (...) {}
            if (extract_field(msg, "correlation_id") == corr) { got = true; break; } // ответ совпал по correlation_id
        }
        if (got) ++matched; // учитывает успешный запрос
        else std::cerr << "[rpc-client] timeout corr=" << corr << "\n"; // логирует таймаут ответа
    }
    auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - t0).count(); // общее время
    std::cout << "[rpc-client] matched=" << matched << "/" << count << " elapsed=" << ms << "ms\n"; // итог
    return matched == count ? 0 : 4; // код 0 только если получены все ответы
}
}  // namespace

int main(int argc, char** argv) { // точка входа утилиты
    if (argc < 3) { // проверка минимального числа аргументов
        std::cerr << "usage: broker_load_client <mode> <port> [args]\n" // подсказка по использованию
                     "  modes: sensor | logger | rpc-service | rpc-client\n";
        return 1;
    }
    std::signal(SIGINT, on_signal); // обработка Ctrl+C
    std::signal(SIGTERM, on_signal); // обработка SIGTERM
    std::string mode = argv[1]; // выбранный режим
    try {
        if (mode == "sensor")      return run_sensor(argc, argv); // запуск режима producer
        if (mode == "logger")      return run_logger(argc, argv); // запуск режима consumer
        if (mode == "rpc-service") return run_rpc_service(argc, argv); // запуск режима responder
        if (mode == "rpc-client")  return run_rpc_client(argc, argv); // запуск режима requester
        std::cerr << "unknown mode: " << mode << "\n"; // неизвестный режим
        return 1;
    } catch (const std::exception& e) {
        std::cerr << "fatal: " << e.what() << "\n"; // фатальная ошибка
        return 1;
    }
}