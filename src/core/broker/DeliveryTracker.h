// DeliveryTracker (.h) — учёт доставленных, но не подтверждённых сообщений (для retry).
//
// Назначение: объявляет потокобезопасный трекер, хранящий сообщения, ожидающие ACK,
// и предоставляющий выборку просроченных записей для повторной рассылки.
//
// Особенности реализации (.h): внутреннее хранилище — std::unordered_map по ID
// сообщения; время отправки хранится как steady_clock::time_point (монотонные часы);
// мьютекс объявлен mutable для доступа из const-методов (in_flight).

#pragma once

#include <chrono>
#include <cstdint>
#include <mutex>
#include <string>
#include <unordered_map>
#include <vector>

class DeliveryTracker { // отслеживает доставленные сообщения до получения ACK
public:
    struct Expired { // данные просроченного сообщения для повторной доставки
        uint64_t id; // идентификатор сообщения
        std::string topic; // топик сообщения
        std::string payload; // тело сообщения
        int64_t delivered_count; // число попыток доставки после инкремента
        std::string reply_to; // топик ответа (RPC, опционально)
        std::string correlation_id; // идентификатор запроса (RPC, опционально)
    };

    void track(uint64_t id, const std::string& topic, const std::string& payload, // регистрирует сообщение для контроля ACK
               const std::string& reply_to = "", const std::string& correlation_id = ""); // опциональные RPC-поля

    bool ack(uint64_t id); // удаляет сообщение из трекера при получении подтверждения; true если запись была
    std::vector<Expired> scan_expired(int64_t timeout_ms); // возвращает сообщения без ACK дольше таймаута (и обновляет их таймер и счётчик)

    size_t in_flight() const; // возвращает число сообщений, ожидающих подтверждения
    void clear(); // очищает все отслеживаемые записи

private:
    struct Entry { // внутренняя запись трекера
        uint64_t id; // идентификатор сообщения
        std::string topic; // топик
        std::string payload; // тело
        std::chrono::steady_clock::time_point sent_at; // время последней отправки (монотонные часы)
        int64_t delivered_count = 0; // счётчик попыток доставки
        std::string reply_to; // топик ответа (RPC)
        std::string correlation_id; // идентификатор запроса (RPC)
    };

    mutable std::mutex mtx_; // мьютекс для потокобезопасного доступа (mutable для const-метода in_flight)
    std::unordered_map<uint64_t, Entry> map_; // таблица активных доставок: ID сообщения -> запись
};