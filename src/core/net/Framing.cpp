// Framing (.h/.cpp) — кадрирование сообщений по протоколу length-prefix.
//
// Назначение: надёжная передача сообщений поверх TCP-потока с обработкой частичных
// чтений/записей и корректной обработкой обрывов соединения.
//
// Особенности реализации (.cpp): read_all и write_all работают в циклах до полного
// объёма; EINTR повторяется; MSG_NOSIGNAL предотвращает SIGPIPE; ECONNRESET в начале
// кадра трактуется как штатный уход клиента; проверка kMaxFrameSize выполняется при
// записи и чтении.

#include "core/net/Framing.h"
#include <arpa/inet.h>
#include <cerrno>
#include <cstring>
#include <stdexcept>
#include <string>
#include <sys/socket.h>

namespace {
std::string errno_str(const char* what) { // формирует сообщение об ошибке с текстом errno
    return std::string(what) + ": " + std::strerror(errno);
}

bool read_all(int fd, void* buf, size_t len) { // дочитывает ровно len байт (true — успех, false — чистый EOF в начале)
    char* p = static_cast<char*>(buf);
    size_t got = 0; // сколько уже прочитано
    while (got < len) { // цикл до полного чтения (TCP может отдавать частями)
        ssize_t n = ::recv(fd, p + got, len - got, 0); // читает оставшуюся часть
        if (n == 0) { // EOF
            if (got == 0) return false; // чистый EOF на границе кадра — штатный уход клиента
            throw std::runtime_error("read_all: EOF in middle of frame"); // обрыв посреди кадра — битый протокол
        }
        if (n < 0) { // ошибка recv
            if (errno == EINTR) continue; // прерывание сигналом — повторяем
            if (errno == ECONNRESET && got == 0) return false; // сброс соединения до первого байта — клиент ушёл
            throw std::runtime_error(errno_str("recv()")); // прочие ошибки сокета
        }
        got += static_cast<size_t>(n); // увеличивает счётчик прочитанного
    }
    return true; // прочитано ровно len байт
}

void write_all(int fd, const void* data, size_t len) { // отправляет ровно len байт
    const char* p = static_cast<const char*>(data);
    size_t sent = 0; // сколько уже отправлено
    while (sent < len) { // цикл до полной отправки (send может отправить меньше)
        ssize_t n = ::send(fd, p + sent, len - sent, MSG_NOSIGNAL); // MSG_NOSIGNAL предотвращает убийство процесса по SIGPIPE
        if (n < 0) {
            if (errno == EINTR) continue; // прерывание сигналом — повторяем
            throw std::runtime_error(errno_str("send()")); // ошибка отправки (EPIPE и др.)
        }
        sent += static_cast<size_t>(n); // увеличивает счётчик отправленного
    }
}
}  // namespace

void write_frame(int fd, const void* data, size_t len) { // формирует и отправляет кадр
    if (len > kMaxFrameSize) { // защита от слишком большого кадра
        throw std::runtime_error("write_frame: frame too large: " + std::to_string(len));
    }
    uint32_t net_len = htonl(static_cast<uint32_t>(len)); // длина в сетевом порядке байтов (big-endian)
    write_all(fd, &net_len, sizeof(net_len)); // отправляет 4-байтовый заголовок длины
    if (len > 0) {
        write_all(fd, data, len); // отправляет тело, если оно непустое
    }
}

std::optional<std::vector<uint8_t>> read_frame(int fd) { // читает один кадр
    uint8_t header[4];
    if (!read_all(fd, header, sizeof(header))) return std::nullopt; // чистый EOF до заголовка — клиент ушёл
    uint32_t net_len;
    std::memcpy(&net_len, header, sizeof(net_len)); // безопасное копирование байтов заголовка
    uint32_t len = ntohl(net_len); // преобразование из сетевого порядка
    if (len > kMaxFrameSize) { // защита от переполнения памяти
        throw std::runtime_error("read_frame: frame too large: " + std::to_string(len));
    }
    std::vector<uint8_t> body(len); // буфер под тело
    if (len > 0 && !read_all(fd, body.data(), len)) { // дочитывает тело
        throw std::runtime_error("read_frame: unexpected EOF in body"); // обрыв посреди тела — битый протокол
    }
    return body; // возвращает тело кадра
}