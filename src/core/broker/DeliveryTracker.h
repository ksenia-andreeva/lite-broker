#pragma once

#include <chrono>
#include <cstdint>
#include <mutex>
#include <string>
#include <unordered_map>
#include <vector>

class DeliveryTracker {
public:
    struct Expired {
        uint64_t    id;
        std::string topic;
        std::string payload;
        int64_t     delivered_count;
        std::string reply_to;
        std::string correlation_id;
    };

    void track(uint64_t id, const std::string& topic,
               const std::string& payload,
               const std::string& reply_to = "",
               const std::string& correlation_id = "");

    bool ack(uint64_t id);
    std::vector<Expired> scan_expired(int64_t timeout_ms);

    size_t in_flight() const;
    void clear();

private:
    struct Entry {
        uint64_t    id;
        std::string topic;
        std::string payload;
        std::chrono::steady_clock::time_point sent_at;
        int64_t     delivered_count = 0;
        std::string reply_to;
        std::string correlation_id;
    };

    mutable std::mutex mtx_;
    std::unordered_map<uint64_t, Entry> map_;
};
