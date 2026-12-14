// TopicRegistry (.h) — потокобезопасный реестр подписок по топикам (topic -> [Subscriber]).
//
// Назначение: хранит подписчиков каждого топика, поддерживает подписку/отписку и
// рассылку сообщений (broadcast) всем подписчикам выбранного топика.
//
// Особенности реализации (.h): Subscriber содержит ID клиента и потокобезопасную
// функцию send; broadcast копирует список подписчиков под мьютексом и вызывает send
// уже вне блокировки, чтобы медленный клиент не блокировал остальных.

#pragma once

#include <cstdint>
#include <functional>
#include <map>
#include <mutex>
#include <string>
#include <string_view>
#include <vector>

struct Subscriber { // описание одного подписчика топика
    uint64_t id; // уникальный идентификатор клиента
    std::function<void(std::string_view)> send; // потокобезопасная функция отправки сообщения клиенту
};

class TopicRegistry { // реестр подписок: имя топика -> вектор подписчиков
public:
    bool subscribe(const std::string& topic, Subscriber sub); // добавляет подписчика; false если уже подписан
    void unsubscribe(const std::string& topic, uint64_t client_id); // удаляет подписчика из указанного топика
    void unsubscribe_all(uint64_t client_id); // удаляет подписчика из всех топиков (при обрыве соединения)
    std::vector<Subscriber> subscribers_of(const std::string& topic) const; // возвращает копию списка подписчиков топика
    size_t broadcast(const std::string& topic, std::string_view message); // рассылает сообщение подписчикам; возвращает число вызовов send
    size_t subscriber_count(const std::string& topic) const; // число подписчиков топика (для STATS)
    size_t total_subscriptions() const; // суммарное число подписок во всех топиках (для STATS)
    std::vector<std::string> topics() const; // список существующих топиков
    void clear(); // полная очистка реестра (для тестов и shutdown)

private:
    mutable std::mutex mtx_; // мьютекс для защиты subs_ (mutable для const-методов)
    std::map<std::string, std::vector<Subscriber>> subs_; // таблица: имя топика -> список подписчиков
};