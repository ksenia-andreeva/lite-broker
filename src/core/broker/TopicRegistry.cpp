#include "core/broker/TopicRegistry.h"
#include "core/util/Logger.h"

#include <algorithm>   // std::remove_if

bool TopicRegistry::subscribe(const std::string& topic, Subscriber sub) {
    std::lock_guard<std::mutex> lk(mtx_);
    auto& v = subs_[topic];
    for (const auto& existing : v) {
        if (existing.id == sub.id) {
            return false;  // уже подписан — no-op
        }
    }
    v.push_back(std::move(sub));
    return true;
}

void TopicRegistry::unsubscribe(const std::string& topic, uint64_t client_id) {
    std::lock_guard<std::mutex> lk(mtx_);
    auto it = subs_.find(topic);
    if (it == subs_.end()) return;

    auto& v = it->second;
    v.erase(
        std::remove_if(v.begin(), v.end(),
                       [client_id](const Subscriber& s) { return s.id == client_id; }),
        v.end());
    // Не удаляем пустой топик из map: это микрооптимизация, а tópicos
    // в курсовой немного. В проде — удалять, чтобы map не рос бесконечно.
}

void TopicRegistry::unsubscribe_all(uint64_t client_id) {
    std::lock_guard<std::mutex> lk(mtx_);
    for (auto& [topic, v] : subs_) {
        v.erase(
            std::remove_if(v.begin(), v.end(),
                           [client_id](const Subscriber& s) { return s.id == client_id; }),
            v.end());
    }
}

std::vector<Subscriber> TopicRegistry::subscribers_of(const std::string& topic) const {
    std::lock_guard<std::mutex> lk(mtx_);
    auto it = subs_.find(topic);
    if (it == subs_.end()) return {};
    return it->second;  // копия: caller может мутировать, реестр не пострадает
}

size_t TopicRegistry::broadcast(const std::string& topic, std::string_view message) {
    // 1. КОПИЯ под локом. Дальше лок отпущен.
    std::vector<Subscriber> subs_copy;
    {
        std::lock_guard<std::mutex> lk(mtx_);
        auto it = subs_.find(topic);
        if (it == subs_.end() || it->second.empty()) {
            return 0;
        }
        subs_copy = it->second;
    }

    // 2. Отправка ВНЕ лока. Медленный клиент не блокирует subscribe.
    size_t attempted = 0;
    for (auto& s : subs_copy) {
        try {
            s.send(message);
        } catch (const std::exception& e) {
            // send может бросить (сокет закрыт, клиент отвалился).
            // Не роняем broadcast: остальные подписчики должны получить.
            LOG_WARN("registry", "broadcast: send to client " << s.id
                                  << " threw: " << e.what());
        } catch (...) {
            LOG_WARN("registry", "broadcast: send to client " << s.id
                                  << " threw unknown exception");
        }
        ++attempted;
    }
    return attempted;
}

size_t TopicRegistry::subscriber_count(const std::string& topic) const {
    std::lock_guard<std::mutex> lk(mtx_);
    auto it = subs_.find(topic);
    return it == subs_.end() ? 0 : it->second.size();
}

size_t TopicRegistry::total_subscriptions() const {
    std::lock_guard<std::mutex> lk(mtx_);
    size_t total = 0;
    for (const auto& [topic, v] : subs_) total += v.size();
    return total;
}

std::vector<std::string> TopicRegistry::topics() const {
    std::lock_guard<std::mutex> lk(mtx_);
    std::vector<std::string> result;
    result.reserve(subs_.size());
    for (const auto& [topic, v] : subs_) result.push_back(topic);
    return result;
}

void TopicRegistry::clear() {
    std::lock_guard<std::mutex> lk(mtx_);
    subs_.clear();
}
