// Framing (.h) — кадрирование сообщений по протоколу length-prefix.
//
// Назначение: разделение непрерывного TCP-потока байтов на сообщения вида
// «4 байта длины (big-endian) + тело»; предоставляет функции write_frame и read_frame.
//
// Особенности реализации (.h): kMaxFrameSize ограничивает размер кадра (защита от
// выделения гигантского буфера); read_frame возвращает std::nullopt при чистом EOF
// на границе кадра; write_frame не потокобезопасен для одного fd (сериализация —
// на стороне вызывающего кода).

#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string_view>
#include <vector>

inline constexpr uint32_t kMaxFrameSize = 16u * 1024u * 1024u; // максимальный допустимый размер кадра (16 МБ)

void write_frame(int fd, const void* data, size_t len); // отправляет кадр: заголовок длины + тело (бросает при ошибке)

inline void write_frame(int fd, std::string_view sv) { // перегрузка для string_view
    write_frame(fd, sv.data(), sv.size()); // передаёт указатель и длину
}
inline void write_frame(int fd, const std::vector<uint8_t>& v) { // перегрузка для вектора байтов
    write_frame(fd, v.data(), v.size()); // передаёт буфер и размер
}

std::optional<std::vector<uint8_t>> read_frame(int fd); // читает кадр; nullopt при чистом EOF, бросает при ошибке/битом протоколе