#pragma once

// Length-prefix framing: 4 байта длины (big-endian) + ровно length байт тела.
//
// Зачем: TCP — это поток байтов, а не сообщений. Два сообщения подряд могут
// прийти одним куском или по байту. Без границ брокер не поймёт, где кончается
// команда. Length-prefix — стандартное решение (используется в gRPC, Kafka
// и десятках других протоколов).
//
// write_frame  — гарантирует полную отправку (цикл на send, MSG_NOSIGNAL).
// read_frame   — гарантирует полное чтение (цикл на recv).
//                Возвращает std::nullopt при чистом EOF (клиент закрыл
//                соединение на границе кадра) — это НЕ ошибка.
//
// Максимальный размер кадра — kMaxFrameSize. Защита от клиента, который
// пришлёт length=1GB и заставит брокера выделить гигабайт под пустое сообщение.
// На Linux выделение 1GB не убьёт процесс (overcommit), но 16MB — разумный
// потолок для учебного брокера.
//
// ВАЖНО: write_frame НЕ потокобезопасен для одного fd. Если два потока
// одновременно пишут в один fd, байты перемешаются. В брокере это решается
// per-client мьютексом в ConnectionHandler (фаза 3).

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string_view>
#include <vector>

inline constexpr uint32_t kMaxFrameSize = 16u * 1024u * 1024u;

// Отправить кадр. Бросает std::runtime_error при ошибке (EPIPE, кадр
// слишком большой, fd закрыт).
void write_frame(int fd, const void* data, size_t len);

// Удобные перегрузки — в заголовке, inline, чтобы не плодить .cpp.
inline void write_frame(int fd, std::string_view sv) {
    write_frame(fd, sv.data(), sv.size());
}
inline void write_frame(int fd, const std::vector<uint8_t>& v) {
    write_frame(fd, v.data(), v.size());
}

// Прочитать кадр. Блокируется до полного кадра.
// Возвращает:
//   - кадр (возможно пустой vector, если length==0) — успех;
//   - std::nullopt — чистый EOF в начале кадра (клиент закрыл соединение);
//   - бросает std::runtime_error — ошибка сокета или EOF посреди кадра.
std::optional<std::vector<uint8_t>> read_frame(int fd);
