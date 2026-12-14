// DeliveryTracker (.h/.cpp) — учёт доставленных, но не подтверждённых сообщений (для retry).
//
// Назначение: хранит записи о сообщениях, ожидающих ACK; по истечении таймаута
// возвращает их для повторной рассылки; удаляет запись при получении ACK.
//
// Особенности реализации (.cpp): потокобезопасен (std::mutex на все операции);
// время измеряется через std::chrono::steady_clock (монотонные часы, не зависят
// от изменения системного времени); scan_expired сбрасывает таймер и инкрементирует
// delivered_count, чтобы не переотправлять сообщение слишком часто.

#include "core/broker/DeliveryTracker.h"

void DeliveryTracker::track(uint64_t id, const std::string& topic, // регистрирует сообщение для отслеживания ACK
                            const std::string& payload, const std::string& reply_to, const std::string& correlation_id) {
    std::lock_guard<std::mutex> lk(mtx_); // блокирует доступ к таблице
    if (map_.count(id)) return; // если сообщение уже отслеживается — выходим (идемпотентность)
    map_.emplace(id, Entry{id, topic, payload, std::chrono::steady_clock::now(), 0, // добавляет запись с текущим временем и счётчиком 0
                            reply_to, correlation_id}); // сохраняет RPC-поля для возможной переотправки
}

bool DeliveryTracker::ack(uint64_t id) { // подтверждает получение: удаляет запись из трекера
    std::lock_guard<std::mutex> lk(mtx_); // блокирует доступ к таблице
    return map_.erase(id) > 0; // возвращает true, если запись существовала и была удалена
}

std::vector<DeliveryTracker::Expired> DeliveryTracker::scan_expired(int64_t timeout_ms) { // находит сообщения, не подтверждённые дольше таймаута
    std::vector<Expired> result; // вектор просроченных сообщений
    auto now = std::chrono::steady_clock::now(); // фиксирует текущий момент времени
    std::lock_guard<std::mutex> lk(mtx_); // блокирует доступ к таблице
    for (auto& [id, e] : map_) { // проходит по всем активным записям
        auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(now - e.sent_at).count(); // вычисляет прошедшее время в мс
        if (elapsed >= timeout_ms) { // если прошло больше таймаута
            e.sent_at = now; // сбрасывает таймер ожидания на текущий момент
            ++e.delivered_count; // увеличивает счётчик попыток доставки
            result.push_back({e.id, e.topic, e.payload, e.delivered_count, e.reply_to, e.correlation_id}); // добавляет данные для повторной рассылки
        }
    }
    return result; // возвращает список просроченных сообщений
}

size_t DeliveryTracker::in_flight() const { // возвращает количество сообщений, ожидающих подтверждения
    std::lock_guard<std::mutex> lk(mtx_); // блокирует доступ к таблице
    return map_.size(); // размер таблицы активных доставок
}

void DeliveryTracker::clear() { // очищает все отслеживаемые сообщения
    std::lock_guard<std::mutex> lk(mtx_); // блокирует доступ к таблице
    map_.clear(); // удаляет все записи из таблицы
}