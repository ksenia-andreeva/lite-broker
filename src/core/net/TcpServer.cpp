// TcpServer (.h/.cpp) — acceptor-поток и пул воркеров для обслуживания TCP-соединений.
//
// Назначение: приём входящих подключений и асинхронная передача их в пул обработчиков.
//
// Особенности реализации (.cpp): acceptor блокируется в accept(), stop() пробуждает
// его через ::shutdown(listener_.fd(), SHUT_RDWR); stop_ проверяется через atomic
// compare_exchange для идемпотентности; Socket заворачивается в std::shared_ptr, чтобы
// лямбда была copy-constructible для std::function (Socket — move-only).

#include "core/net/TcpServer.h"
#include "core/util/Logger.h"
#include <memory>
#include <stdexcept>
#include <sys/socket.h>

TcpServer::TcpServer(const std::string& host, uint16_t port, std::size_t n_workers, ClientHandler handler) // конструктор: создаёт слушающий сокет и пул
    : host_(host), port_(port), n_workers_(n_workers), handler_(std::move(handler)), pool_(n_workers) { // инициализация полей
    if (!handler_) throw std::invalid_argument("TcpServer: empty handler"); // пустой колбэк недопустим
    listener_.set_reuse_addr(); // SO_REUSEADDR для перезапуска на том же порту
    listener_.bind(host_, port_); // привязка к адресу и порту
    listener_.listen(); // переход в режим прослушивания
    port_ = listener_.local_port(); // получение фактического порта (при port=0 — эфемерный)
    LOG_INFO("net", "TcpServer constructed: " << host_ << ":" << port_ << " workers=" << n_workers_); // лог параметров
}

TcpServer::~TcpServer() { stop(); } // деструктор гарантирует остановку и join потоков

void TcpServer::start() { // запуск acceptor-потока
    if (acceptor_thread_.joinable()) return; // идемпотентность
    acceptor_thread_ = std::thread([this] { acceptor_loop(); }); // запуск потока acceptor
    LOG_INFO("net", "TcpServer started"); // лог запуска
}

void TcpServer::stop() { // плавная остановка сервера
    bool expected = false;
    if (!stop_.compare_exchange_strong(expected, true)) return; // идемпотентность
    if (listener_.valid()) ::shutdown(listener_.fd(), SHUT_RDWR); // будит accept() (fd остаётся открытым до деструктора)
    if (acceptor_thread_.joinable()) acceptor_thread_.join(); // ждёт выхода acceptor-потока
    pool_.shutdown(); // дожидается завершения in-flight обработчиков
    LOG_INFO("net", "TcpServer stopped"); // лог остановки
}

void TcpServer::acceptor_loop() { // цикл приёма соединений
    while (!stop_.load(std::memory_order_relaxed)) { // работает до выставления stop_
        Socket client;
        try {
            client = listener_.accept(); // блокирующий accept
        } catch (const std::exception& e) {
            if (stop_.load(std::memory_order_relaxed)) break; // accept прерван shutdown при остановке — штатный выход
            LOG_WARN("net", "accept failed: " << e.what()); // логирует ошибку accept
            continue; // продолжает приём
        }
        auto client_sp = std::make_shared<Socket>(std::move(client)); // обёртка для copy-constructible лямбды (Socket move-only)
        try {
            pool_.submit([this, client_sp]() { // ставит задачу обработки в пул
                try {
                    handler_(std::move(*client_sp)); // вызывает пользовательский обработчик с перемещением сокета
                } catch (const std::exception& e) {
                    LOG_ERROR("net", "handler threw: " << e.what()); // логирует исключение обработчика
                    throw; // пробрасывает для учёта в ThreadPool
                }
            });
        } catch (const std::exception& e) {
            if (stop_.load(std::memory_order_relaxed)) break; // пул уже остановлен при shutdown
            LOG_WARN("net", "submit failed: " << e.what()); // логирует ошибку постановки задачи
        }
    }
    LOG_DEBUG("net", "acceptor loop exited"); // логирует выход из цикла
}