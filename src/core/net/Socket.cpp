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

// "bind(): Address already in use" — внятное сообщение вместо голого errno.
std::string errno_str(const char* what) {
    return std::string(what) + ": " + std::strerror(errno);
}

}  // namespace

Socket::Socket() {
    fd_ = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd_ < 0) {
        throw std::runtime_error(errno_str("socket()"));
    }
}

Socket::Socket(int fd) noexcept : fd_(fd) {}

Socket::~Socket() {
    close();
}

Socket::Socket(Socket&& other) noexcept : fd_(other.fd_) {
    other.fd_ = -1;
}

Socket& Socket::operator=(Socket&& other) noexcept {
    if (this != &other) {
        close();
        fd_ = other.fd_;
        other.fd_ = -1;
    }
    return *this;
}

void Socket::close() noexcept {
    if (fd_ >= 0) {
        ::close(fd_);
        fd_ = -1;
    }
}

void Socket::set_reuse_addr() {
    int one = 1;
    if (::setsockopt(fd_, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one)) < 0) {
        throw std::runtime_error(errno_str("setsockopt(SO_REUSEADDR)"));
    }
}

void Socket::bind(const std::string& host, uint16_t port) {
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port   = htons(port);

    if (host.empty() || host == "0.0.0.0") {
        addr.sin_addr.s_addr = htonl(INADDR_ANY);
    } else {
        // inet_pton возвращает 1 при успехе, 0 при невалидном формате,
        // -1 при ошибке семейства. Проверяем == 1.
        if (::inet_pton(AF_INET, host.c_str(), &addr.sin_addr) != 1) {
            throw std::runtime_error("bind: invalid host '" + host + "'");
        }
    }

    if (::bind(fd_, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
        throw std::runtime_error(errno_str("bind()"));
    }
}

void Socket::listen(int backlog) {
    if (::listen(fd_, backlog) < 0) {
        throw std::runtime_error(errno_str("listen()"));
    }
}

Socket Socket::accept() {
    int client_fd;
    // EINTR: сисколл прерван сигналом (например SIGINT). Это не ошибка —
    // повторяем. Без этого брокер упадёт на первом же Ctrl+C вместо того,
    // чтобы корректно завершиться.
    do {
        client_fd = ::accept(fd_, nullptr, nullptr);
    } while (client_fd < 0 && errno == EINTR);

    if (client_fd < 0) {
        // Реальная ошибка: например, fd закрыт из другого потока (shutdown)
        // или ресурсы кончились.
        throw std::runtime_error(errno_str("accept()"));
    }
    return Socket(client_fd);
}

uint16_t Socket::local_port() const {
    sockaddr_in addr{};
    socklen_t len = sizeof(addr);
    if (::getsockname(fd_, reinterpret_cast<sockaddr*>(&addr), &len) < 0) {
        throw std::runtime_error(errno_str("getsockname()"));
    }
    return ntohs(addr.sin_port);
}
