// TcpServer (.h) — сетевой сервер: acceptor-поток и пул воркеров для обработки соединений.
//
// Назначение: приём TCP-подключений через listen/accept и передача каждого соединения
// в ThreadPool через пользовательский колбэк ClientHandler; управление жизненным циклом
// (start/stop) с graceful shutdown.
//
// Особенности реализации (.h): порядок объявления полей гарантирует, что pool_ будет
// уничтожен раньше listener_ (важно при исключении в конструкторе); stop() идемпотентен;
// для пробуждения accept() используется ::shutdown(listener_.fd(), SHUT_RDWR).

#pragma once

#include "core/concurrency/ThreadPool.h"
#include "core/net/Socket.h"
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <string>
#include <thread>

class TcpServer { // принимает соединения и отправляет их в пул потоков
public:
    using ClientHandler = std::function<void(Socket)>; // колбэк обработки одного клиента

    TcpServer(const std::string& host, uint16_t port, std::size_t n_workers, ClientHandler handler); // bind+listen, без запуска acceptor (бросает при ошибке)
    ~TcpServer(); // деструктор вызывает stop()
    TcpServer(const TcpServer&) = delete; // запрет копирования (владеет потоками и сокетом)
    TcpServer& operator=(const TcpServer&) = delete; // запрет присваивания

    void start(); // запускает acceptor-поток (идемпотентно)
    void stop(); // graceful shutdown: будит accept, join acceptor, останавливает пул (идемпотентно)
    uint16_t port() const noexcept { return port_; } // фактический порт прослушивания (актуально при port=0)

private:
    void acceptor_loop(); // цикл acceptor: accept и submit задач в пул

    const std::string host_; // адрес привязки
    uint16_t port_; // фактический порт (обновляется после local_port)
    const std::size_t n_workers_; // число воркеров пула
    ClientHandler handler_; // пользовательский обработчик клиента
    Socket listener_; // слушающий сокет (объявлен до pool_ для порядка разрушения)
    ThreadPool pool_; // пул рабочих потоков
    std::thread acceptor_thread_; // поток-acceptor
    std::atomic<bool> stop_{false}; // флаг остановки (потокобезопасный)
};