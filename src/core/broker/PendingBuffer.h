#pragma once

// PendingBuffer — in-memory буфер неподтверждённых сообщений по топикам.
//
// Наполняется в BrokerServer::start() из PersistenceManager::recover()
// (все сообщения с acked_at IS NULL после рестарта).
//
// При SUBSCRIBE клиент получает все pending-сообщения своего топика.
// При ACK сообщение удаляется из буфера (и помечается acked в БД).
//
// Потокобезопасен: мьютекс на все операции.

#include "core/storage/PersistenceManager.h"

#include <algorithm>
#include <cstdint>
#include <map>
#include <mutex>
#include <string>
#include <vector>

class PendingBuffer {
public:
    void add(const PendingMessage& pm) {
        std::lock_guard<std::mutex> lk(mtx_);
        by_topic_[pm.topic].push_back(pm);
    }

    void remove(uint64_t id) {
        std::lock_guard<std::mutex> lk(mtx_);
        for (auto& [topic, v] : by_topic_) {
            v.erase(std::remove_if(v.begin(), v.end(),
                [id](const PendingMessage& p) { return p.id == id; }),
                v.end());
        }
    }

    std::vector<PendingMessage> messages_for(const std::string& topic) const {
        std::lock_guard<std::mutex> lk(mtx_);
        auto it = by_topic_.find(topic);
        return it == by_topic_.end() ? std::vector<PendingMessage>{} : it->second;
    }

    void clear() {
        std::lock_guard<std::mutex> lk(mtx_);
        by_topic_.clear();
    }

    size_t total() const {
        std::lock_guard<std::mutex> lk(mtx_);
        size_t n = 0;
        for (const auto& [t, v] : by_topic_) n += v.size();
        return n;
    }

private:
    mutable std::mutex mtx_;
    std::map<std::string, std::vector<PendingMessage>> by_topic_;
};
