#pragma once

// TopicRegistry — реестр подписок topic → [Subscriber].
//
// Subscriber:
//   - id:   уникальный идентификатор клиента (для unsubscribe по id);
//   - send: функция отправки сообщения этому клиенту. ДОЛЖНА быть
//           потокобезопасной: два издателя могут одновременно
//           broadcast'ить в один топик, и send одного подписчика
//           может вызываться из двух потоков одновременно. Защита —
//           внутри send (per-client мьютекс в ConnectionHandler, фаза 3.3).
//
// ГЛАВНОЕ ПРАВИЛО (из проектной записки):
//   broadcast() копирует список подписчиков ПОД мьютексом, отпускает
//   мьютекс и только потом вызывает send. Иначе один медленный клиент
//   заблокирует регистрацию/дерегистрацию всех остальных. Это осознанное
//   решение в пользу пропускной способности; риск — если send бросает
//   или зависает, это не блокирует реестр.
//
// Семантика:
//   subscribe(topic, sub)     — добавить. Возвращает false, если sub.id уже
//                                подписан на этот topic (no-op).
//   unsubscribe(topic, id)    — удалить по id. No-op, если нет.
//   unsubscribe_all(id)       — удалить со ВСЕХ топиков (при обрыве соединения).
//   subscribers_of(topic)     — КОПИЯ вектора (не ссылка!).
//   broadcast(topic, message) — отправить всем; возвращает число попыток.
//                                Исключения в send ловятся и логируются.
//   subscriber_count(topic)   — размер вектора (для STATS).
//   total_subscriptions()     — суммарное число подписок (для STATS).
//   topics()                  — список топиков (для отладки/STATS).

#include <cstdint>
#include <functional>
#include <map>
#include <mutex>
#include <string>
#include <string_view>
#include <vector>

struct Subscriber {
    uint64_t id;
    std::function<void(std::string_view)> send;  // потокобезопасна
};

class TopicRegistry {
public:
    bool subscribe(const std::string& topic, Subscriber sub);
    void unsubscribe(const std::string& topic, uint64_t client_id);
    void unsubscribe_all(uint64_t client_id);

    std::vector<Subscriber> subscribers_of(const std::string& topic) const;

    // Возвращает число подписчиков, которым send был ВЫЗВАН (не обязательно
    // успешно доставлено — send сам решает, что делать с ошибкой).
    size_t broadcast(const std::string& topic, std::string_view message);

    size_t subscriber_count(const std::string& topic) const;
    size_t total_subscriptions() const;
    std::vector<std::string> topics() const;

    // Для тестов и graceful shutdown.
    void clear();

private:
    mutable std::mutex mtx_;
    std::map<std::string, std::vector<Subscriber>> subs_;
};
