// PendingBuffer (.h) — in-memory буфер неподтверждённых сообщений по топикам.
//
// Назначение: хранит восстановленные при старте сообщения (acked_at IS NULL)
// до их подтверждения клиентами; при SUBSCRIBE отдаёт pending-сообщения топика,
// при ACK удаляет запись.
//
// Особенности реализации (.h): header-only; потокобезопасен (std::mutex объявлен
// mutable для доступа из const-методов); messages_for возвращает копию вектора,
// чтобы вызывающий код не зависел от внутренней блокировки; используется идиома
// erase-remove для удаления записей по ID.

#pragma once

#include "core/storage/PersistenceManager.h"
#include <algorithm>
#include <cstdint>
#include <map>
#include <mutex>
#include <string>
#include <vector>

class PendingBuffer { // буфер восстановленных сообщений, сгруппированных по топикам
public:
    void add(const PendingMessage& pm) { // добавляет восстановленное сообщение в буфер
        std::lock_guard<std::mutex> lk(mtx_); // блокирует доступ к контейнеру
        by_topic_[pm.topic].push_back(pm); // кладёт сообщение в вектор его топика
    }

    void remove(uint64_t id) { // удаляет сообщение из буфера по ID (при получении ACK)
        std::lock_guard<std::mutex> lk(mtx_); // блокирует доступ к контейнеру
        for (auto& [topic, v] : by_topic_) { // проходит по всем топикам
            v.erase(std::remove_if(v.begin(), v.end(), // удаляет совпадения по ID через erase-remove
                [id](const PendingMessage& p) { return p.id == id; }), v.end());
        }
    }

    std::vector<PendingMessage> messages_for(const std::string& topic) const { // возвращает копию pending-сообщений указанного топика
        std::lock_guard<std::mutex> lk(mtx_); // блокирует доступ к контейнеру
        auto it = by_topic_.find(topic); // ищет топик в таблице
        return it == by_topic_.end() ? std::vector<PendingMessage>{} : it->second; // пустой вектор, если топика нет, иначе копия списка
    }

    void clear() { // очищает буфер полностью
        std::lock_guard<std::mutex> lk(mtx_); // блокирует доступ к контейнеру
        by_topic_.clear(); // удаляет все топики и сообщения
    }

    size_t total() const { // возвращает общее число pending-сообщений во всех топиках
        std::lock_guard<std::mutex> lk(mtx_); // блокирует доступ к контейнеру
        size_t n = 0; // счётчик сообщений
        for (const auto& [t, v] : by_topic_) n += v.size(); // суммирует размеры векторов
        return n; // итоговое количество
    }

private:
    mutable std::mutex mtx_; // мьютекс для потокобезопасного доступа (mutable для const-методов)
    std::map<std::string, std::vector<PendingMessage>> by_topic_; // таблица: имя топика -> список сообщений
};