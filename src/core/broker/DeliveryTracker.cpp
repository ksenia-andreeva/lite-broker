#include "core/broker/DeliveryTracker.h"

void DeliveryTracker::track(uint64_t id, const std::string& topic,
                            const std::string& payload,
                            const std::string& reply_to,
                            const std::string& correlation_id) {
    std::lock_guard<std::mutex> lk(mtx_);
    if (map_.count(id)) return;
    map_.emplace(id, Entry{id, topic, payload,
                            std::chrono::steady_clock::now(), 0,
                            reply_to, correlation_id});
}

bool DeliveryTracker::ack(uint64_t id) {
    std::lock_guard<std::mutex> lk(mtx_);
    return map_.erase(id) > 0;
}

std::vector<DeliveryTracker::Expired>
DeliveryTracker::scan_expired(int64_t timeout_ms) {
    std::vector<Expired> result;
    auto now = std::chrono::steady_clock::now();
    std::lock_guard<std::mutex> lk(mtx_);
    for (auto& [id, e] : map_) {
        auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
            now - e.sent_at).count();
        if (elapsed >= timeout_ms) {
            e.sent_at = now;
            ++e.delivered_count;
            result.push_back({e.id, e.topic, e.payload, e.delivered_count,
                              e.reply_to, e.correlation_id});
        }
    }
    return result;
}

size_t DeliveryTracker::in_flight() const {
    std::lock_guard<std::mutex> lk(mtx_);
    return map_.size();
}

void DeliveryTracker::clear() {
    std::lock_guard<std::mutex> lk(mtx_);
    map_.clear();
}
