#include "core/net/Framing.h"

#include <arpa/inet.h>
#include <cerrno>
#include <cstring>
#include <stdexcept>
#include <string>
#include <sys/socket.h>

namespace {

std::string errno_str(const char* what) {
    return std::string(what) + ": " + std::strerror(errno);
}

// Дочитать ровно len байт в buf. Возвращает:
//   true  — прочитали ровно len;
//   false — чистый EOF в самом начале (клиент закрыл соединение, байт не было).
// Бросает при EOF посреди буфера (битый протокол) или ошибке recv.
//
// EINTR (прерывание сигналом) — повторяем.
// ECONNRESET в самом начале — тоже считаем «клиент ушёл» (клиент крашнулся,
// это не ошибка брокера).
bool read_all(int fd, void* buf, size_t len) {
    char* p = static_cast<char*>(buf);
    size_t got = 0;
    while (got < len) {
        ssize_t n = ::recv(fd, p + got, len - got, 0);
        if (n == 0) {
            if (got == 0) return false;  // чистый EOF на границе кадра
            throw std::runtime_error("read_all: EOF in middle of frame");
        }
        if (n < 0) {
            if (errno == EINTR) continue;
            // Клиент оборвал соединение до отправки первого байта — это
            // штатный сценарий «клиент ушёл», не ошибка брокера.
            if (errno == ECONNRESET && got == 0) return false;
            throw std::runtime_error(errno_str("recv()"));
        }
        got += static_cast<size_t>(n);
    }
    return true;
}

// Отправить ровно len байт. Цикл нужен потому, что send() может отправить
// МЕНЬШЕ, чем просили (когда TCP-буфер полон).
// MSG_NOSIGNAL: не слать SIGPIPE при записи в оборванный сокет — иначе
// процесс умрёт. Вместо этого send вернёт -1 / EPIPE, и мы бросим исключение.
void write_all(int fd, const void* data, size_t len) {
    const char* p = static_cast<const char*>(data);
    size_t sent = 0;
    while (sent < len) {
        ssize_t n = ::send(fd, p + sent, len - sent, MSG_NOSIGNAL);
        if (n < 0) {
            if (errno == EINTR) continue;
            throw std::runtime_error(errno_str("send()"));
        }
        sent += static_cast<size_t>(n);
    }
}

}  // namespace

void write_frame(int fd, const void* data, size_t len) {
    if (len > kMaxFrameSize) {
        throw std::runtime_error("write_frame: frame too large: "
                                 + std::to_string(len));
    }
    // htonl: host → network (big-endian). Длина — uint32_t.
    uint32_t net_len = htonl(static_cast<uint32_t>(len));
    write_all(fd, &net_len, sizeof(net_len));
    if (len > 0) {
        write_all(fd, data, len);
    }
}

std::optional<std::vector<uint8_t>> read_frame(int fd) {
    uint8_t header[4];
    if (!read_all(fd, header, sizeof(header))) {
        return std::nullopt;
    }
    uint32_t net_len;
    std::memcpy(&net_len, header, sizeof(net_len));
    uint32_t len = ntohl(net_len);

    if (len > kMaxFrameSize) {
        throw std::runtime_error("read_frame: frame too large: "
                                 + std::to_string(len));
    }

    std::vector<uint8_t> body(len);
    if (len > 0 && !read_all(fd, body.data(), len)) {
        // EOF посреди тела. read_all вернул false только если got==0,
        // но мы уже требуем len>0 — значит, это ошибка протокола:
        // заголовок обещал len байт, а клиент закрыл соединение раньше.
        throw std::runtime_error("read_frame: unexpected EOF in body");
    }
    return body;
}
