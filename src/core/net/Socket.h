// Socket (.h) — RAII-обёртка над файловым дескриптором TCP-сокета (IPv4).
//
// Назначение: инкапсулирует системные вызовы socket/bind/listen/accept/close;
// автоматически закрывает дескриптор в деструкторе (RAII) и поддерживает перемещение.
//
// Особенности реализации (.h): копирование запрещено (один владелец fd); SO_REUSEADDR
// для быстрого перезапуска; accept() обрабатывает EINTR; local_port() позволяет узнать
// эфемерный порт после bind(0); класс не потокобезопасен для параллельного I/O.

#pragma once

#include <cstdint>
#include <string>

class Socket { // RAII-владелец файлового дескриптора TCP-сокета
public:
    Socket(); // создаёт fd через socket(AF_INET, SOCK_STREAM, 0), бросает при ошибке
    explicit Socket(int fd) noexcept; // принимает владение готовым fd (например, из accept)
    ~Socket(); // закрывает fd при уничтожении
    Socket(const Socket&) = delete; // запрет копирования (двойной close)
    Socket& operator=(const Socket&) = delete; // запрет присваивания
    Socket(Socket&& other) noexcept; // перемещающий конструктор (передача владения)
    Socket& operator=(Socket&& other) noexcept; // перемещающее присваивание (закрывает старый fd)

    int  fd()    const noexcept { return fd_; } // возвращает дескриптор
    bool valid() const noexcept { return fd_ >= 0; } // проверяет валидность дескриптора
    void close() noexcept; // закрывает дескриптор (идемпотентно)

    void set_reuse_addr(); // включает SO_REUSEADDR (перезапуск без TIME_WAIT)
    void bind(const std::string& host, uint16_t port); // привязывает к адресу/порту ("" или "0.0.0.0" — INADDR_ANY)
    void listen(int backlog = 128); // переводит сокет в режим прослушивания
    Socket accept(); // принимает одно соединение (блокирующе, повторяет при EINTR)
    uint16_t local_port() const; // возвращает фактический порт привязки (для bind(0))

private:
    int fd_ = -1; // файловый дескриптор сокета (-1 — невалиден)
};