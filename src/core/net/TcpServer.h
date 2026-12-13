#pragma once

// TcpServer — acceptor-поток + пул worker'ов для обслуживания соединений.
//
// Модель:
//   1. Конструктор: bind + listen на host:port. Порт можно узнать через port()
//      (полезно для port=0 в тестах — ядро выделит эфемерный).
//   2. start(): запустить acceptor-поток, который в цикле вызывает accept()
//      и передаёт каждый Socket в pool.submit(...).
//   3. stop(): graceful shutdown. Выставляет stop_, "будит" accept() через
//      shutdown(), join'ит acceptor-поток, потом дожидается завершения
//      in-flight handler'ов через pool.shutdown().
//
// Handler — std::function<void(Socket)>. TcpServer не знает, что делать
// с клиентом: он передаёт владение Socket в worker, handler делает всё
// остальное (читает кадры, парсит команды, отвечает). В фазе 5
// BrokerServer подсунет туда ConnectionHandler.
//
// RAII: деструктор вызывает stop(). Порядок членов важен: listener_
// объявлен до pool_, поэтому при выходе из конструктора (например,
// bind() бросил) pool_ уничтожается ПЕРВЫМ — успевает shutdown'нуться,
// пока listener_ ещё валиден.

#include "core/concurrency/ThreadPool.h"
#include "core/net/Socket.h"

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <string>
#include <thread>

class TcpServer {
public:
    using ClientHandler = std::function<void(Socket)>;

    // Создаёт слушающий сокет, bind, listen. НЕ запускает acceptor-поток
    // (это start()). Бросает std::runtime_error при ошибке bind/listen
    // или std::invalid_argument для пустого handler / n_workers == 0.
    TcpServer(const std::string& host, uint16_t port,
              std::size_t n_workers, ClientHandler handler);

    ~TcpServer();

    TcpServer(const TcpServer&) = delete;
    TcpServer& operator=(const TcpServer&) = delete;

    // Запустить acceptor-поток. Идемпотентно (второй вызов — no-op).
    void start();

    // Graceful shutdown. Идемпотентно.
    //   1. stop_ = true
    //   2. ::shutdown(listen_fd, SHUT_RDWR) — разбудить accept()
    //   3. join acceptor-поток
    //   4. pool.shutdown() — дождаться in-flight handler'ов
    void stop();

    // Реальный порт (после bind port=0 — эфемерный).
    uint16_t port() const noexcept { return port_; }

private:
    void acceptor_loop();

    const std::string host_;
    uint16_t          port_;          // не const: обновляется в конструкторе после local_port()
    const std::size_t n_workers_;
    ClientHandler     handler_;

    Socket            listener_;      // объявлен ДО pool_ — см. RAII выше
    ThreadPool        pool_;
    std::thread       acceptor_thread_;
    std::atomic<bool> stop_{false};
};
