// Socket (.h/.cpp) — RAII-обёртка над файловым дескриптором TCP-сокета (IPv4).
//
// Назначение: безопасное управление сетевым сокетом через POSIX-вызовы и RAII.
//
// Особенности реализации (.cpp): системные вызовы обёрнуты с проверкой errno и
// формированием понятных сообщений; accept() повторяет попытку при EINTR;
// inet_pton проверяется на точное равенство 1 (различает невалидный формат и ошибку).

#include "core/net/Socket.h"
#include <arpa/inet.h>
#include <cerrno>
#include <cstring>
#include <netinet/in.h>
#include <stdexcept>
#include <string>
#include <sys/socket.h>
#include <unistd.h>

namespace {
std::string errno_str(const char* what) { // форматирует сообщение об ошибке с strerror
    return std::string(what) + ": " + std::strerror(errno);
}
}  // namespace

Socket::Socket() { // создаёт IPv4 TCP-сокет
    fd_ = ::socket(AF_INET, SOCK_STREAM, 0); // системный вызов создания сокета
    if (fd_ < 0) throw std::runtime_error(errno_str("socket()")); // ошибка создания
}

Socket::Socket(int fd) noexcept : fd_(fd) {} // оборачивает существующий дескриптор без системных вызовов

Socket::~Socket() { close(); } // закрывает дескриптор при уничтожении

Socket::Socket(Socket&& other) noexcept : fd_(other.fd_) { // забирает владение дескриптором
    other.fd_ = -1; // обнуляет источник
}

Socket& Socket::operator=(Socket&& other) noexcept { // перемещающее присваивание
    if (this != &other) {
        close(); // закрывает текущий дескриптор
        fd_ = other.fd_; // забирает владение
        other.fd_ = -1; // обнуляет источник
    }
    return *this;
}

void Socket::close() noexcept { // закрывает дескриптор, если он валиден
    if (fd_ >= 0) { ::close(fd_); fd_ = -1; } // системный close и сброс в -1
}

void Socket::set_reuse_addr() { // включает SO_REUSEADDR
    int one = 1;
    if (::setsockopt(fd_, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one)) < 0) { // установка опции сокета
        throw std::runtime_error(errno_str("setsockopt(SO_REUSEADDR)")); // ошибка установки опции
    }
}

void Socket::bind(const std::string& host, uint16_t port) { // привязывает сокет к IP:порту
    sockaddr_in addr{}; // структура адреса IPv4
    addr.sin_family = AF_INET; // семейство IPv4
    addr.sin_port   = htons(port); // порт в сетевом порядке байтов
    if (host.empty() || host == "0.0.0.0") { // пустой хост или 0.0.0.0 — все интерфейсы
        addr.sin_addr.s_addr = htonl(INADDR_ANY); // INADDR_ANY
    } else {
        if (::inet_pton(AF_INET, host.c_str(), &addr.sin_addr) != 1) { // строгое преобразование IP из строки
            throw std::runtime_error("bind: invalid host '" + host + "'"); // невалидный IP
        }
    }
    if (::bind(fd_, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) { // системный bind
        throw std::runtime_error(errno_str("bind()")); // ошибка привязки
    }
}

void Socket::listen(int backlog) { // переводит сокет в режим прослушивания
    if (::listen(fd_, backlog) < 0) throw std::runtime_error(errno_str("listen()")); // ошибка listen
}

Socket Socket::accept() { // принимает входящее соединение
    int client_fd;
    do {
        client_fd = ::accept(fd_, nullptr, nullptr); // блокирующий accept
    } while (client_fd < 0 && errno == EINTR); // повтор при прерывании сигналом
    if (client_fd < 0) throw std::runtime_error(errno_str("accept()")); // реальная ошибка accept
    return Socket(client_fd); // возвращает RAII-обёртку нового сокета
}

uint16_t Socket::local_port() const { // возвращает фактический порт привязки
    sockaddr_in addr{}; // буфер для адреса
    socklen_t len = sizeof(addr); // размер буфера
    if (::getsockname(fd_, reinterpret_cast<sockaddr*>(&addr), &len) < 0) { // системный getsockname
        throw std::runtime_error(errno_str("getsockname()")); // ошибка получения адреса
    }
    return ntohs(addr.sin_port); // порт из сетевого порядка в host
}