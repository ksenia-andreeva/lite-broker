#pragma once

// Socket — RAII-обёртка над файловым дескриптором TCP-сокета (IPv4).
//
// Семантика:
//   Socket()          — создать fd через socket(AF_INET, SOCK_STREAM, 0).
//   Socket(int fd)    — принять владение существующим fd (используется accept()).
//   ~Socket()         — close(fd), если fd валиден.
//
// Копирование запрещено (два владельца одного fd = двойной close = UB).
// Перемещение разрешено: исходный объект становится невалидным.
//
// Использование (сервер):
//   Socket server;
//   server.set_reuse_addr();       // перезапуск без TIME_WAIT
//   server.bind("0.0.0.0", 5555);  // "" или "0.0.0.0" = INADDR_ANY
//   server.listen();
//   Socket client = server.accept();  // блокируется, пока не придёт клиент
//   // работа с client.fd() через Framing...
//   // при выходе из области — оба сокета закроются сами
//
// ВАЖНО: сам по себе Socket не потокобезопасен. Если два потока одновременно
// делают send() в один fd, байты могут перемешаться. Защита — задача
// вызывающего кода (в брокере — per-client мьютекс в ConnectionHandler, фаза 3).

#include <cstdint>
#include <string>

class Socket {
public:
    // Создать fd. Бросает std::runtime_error, если socket() не удался.
    Socket();

    // Принять владение fd (например, из accept). Деструктор закроет его.
    // Не проверяет валидность fd — вызывающий отвечает за это.
    explicit Socket(int fd) noexcept;

    ~Socket();

    Socket(const Socket&) = delete;
    Socket& operator=(const Socket&) = delete;
    Socket(Socket&& other) noexcept;
    Socket& operator=(Socket&& other) noexcept;

    int      fd()    const noexcept { return fd_; }
    bool     valid() const noexcept { return fd_ >= 0; }
    void     close() noexcept;

    // SO_REUSEADDR. Вызывать после конструктора, до bind().
    // Без него перезапуск на том же порту падает с EADDRINUSE ~60 секунд.
    void set_reuse_addr();

    // bind на host:port. host == "" или "0.0.0.0" — INADDR_ANY (все интерфейсы).
    // Иначе — IPv4 в точечной нотации, например "127.0.0.1".
    // Бросает std::runtime_error при ошибке.
    void bind(const std::string& host, uint16_t port);

    // listen с заданным backlog (очередь pending-соединений). Обычно 128.
    void listen(int backlog = 128);

    // Принять одно соединение. Блокируется до появления клиента.
    // EINTR (сигнал) — повторяет попытку. Бросает std::runtime_error при
    // реальной ошибке (например, если fd закрыт из другого потока при shutdown).
    Socket accept();

    // Порт, к которому привязан сокет. Для bind(port=0) — реальный
    // выделенный эфемерный порт (полезно в тестах).
    uint16_t local_port() const;

private:
    int fd_ = -1;
};
