// TopicRegistry (.h/.cpp) — потокобезопасный реестр подписок по топикам.
//
// Назначение: управление подписками клиентов на топики и рассылка сообщений.
//
// Особенности реализации (.cpp): доступ к std::map защищён std::mutex; удаление
// записей выполняется идиомой erase-remove; broadcast копирует вектор подписчиков
// под локом и отправляет сообщения вне блокировки с перехватом исключений send,
// чтобы сбой или медленный клиент не нарушали работу реестра.

#include "core/broker/TopicRegistry.h"
#include "core/util/Logger.h"
#include <algorithm> // std::remove_if

bool TopicRegistry::subscribe(const std::string& topic, Subscriber sub) { // добавляет подписчика в топик
    std::lock_guard<std::mutex> lk(mtx_); // блокирует доступ к реестру
    auto& v = subs_[topic]; // получает (или создаёт) вектор подписчиков топика
    for (const auto& existing : v) { // проверяет дубликат по ID клиента
        if (existing.id == sub.id) {
            return false; // уже подписан — no-op
        }
    }
    v.push_back(std::move(sub)); // добавляет подписчика в конец списка
    return true; // подписка выполнена
}

void TopicRegistry::unsubscribe(const std::string& topic, uint64_t client_id) { // удаляет клиента из конкретного топика
    std::lock_guard<std::mutex> lk(mtx_); // блокирует доступ к реестру
    auto it = subs_.find(topic); // ищет топик
    if (it == subs_.end()) return; // если топика нет — выходит
    auto& v = it->second; // вектор подписчиков топика
    v.erase(std::remove_if(v.begin(), v.end(), [client_id](const Subscriber& s) { return s.id == client_id; }), v.end()); // удаляет по ID через erase-remove
    // пустой топик не удаляется из map: это микрооптимизация для учебного проекта
}

void TopicRegistry::unsubscribe_all(uint64_t client_id) { // удаляет клиента из всех топиков (при обрыве)
    std::lock_guard<std::mutex> lk(mtx_); // блокирует доступ к реестру
    for (auto& [topic, v] : subs_) { // проходит по всем топикам
        v.erase(std::remove_if(v.begin(), v.end(), [client_id](const Subscriber& s) { return s.id == client_id; }), v.end()); // удаляет подписки клиента
    }
}

std::vector<Subscriber> TopicRegistry::subscribers_of(const std::string& topic) const { // возвращает копию списка подписчиков
    std::lock_guard<std::mutex> lk(mtx_); // блокирует доступ к реестру
    auto it = subs_.find(topic); // ищет топик
    if (it == subs_.end()) return {}; // если топика нет — пустой вектор
    return it->second; // копия вектора (caller не может повредить реестр)
}

size_t TopicRegistry::broadcast(const std::string& topic, std::string_view message) { // рассылает сообщение подписчикам топика
    std::vector<Subscriber> subs_copy;
    {
        std::lock_guard<std::mutex> lk(mtx_); // 1) копирует список подписчиков под мьютексом
        auto it = subs_.find(topic); // ищет топик
        if (it == subs_.end() || it->second.empty()) {
            return 0; // нет подписчиков — выходит
        }
        subs_copy = it->second; // копия списка для безопасной отправки вне лока
    }
    size_t attempted = 0; // счётчик попыток вызова send
    for (auto& s : subs_copy) { // 2) отправка вне блокировки: медленный клиент не блокирует реестр
        try {
            s.send(message); // вызывает функцию отправки подписчика
        } catch (const std::exception& e) {
            LOG_WARN("registry", "broadcast: send to client " << s.id << " threw: " << e.what()); // логирует ошибку отправки конкретному клиенту
        } catch (...) {
            LOG_WARN("registry", "broadcast: send to client " << s.id << " threw unknown exception"); // логирует неизвестное исключение
        }
        ++attempted; // увеличивает счётчик попыток
    }
    return attempted; // возвращает число попыток рассылки
}

size_t TopicRegistry::subscriber_count(const std::string& topic) const { // возвращает число подписчиков топика
    std::lock_guard<std::mutex> lk(mtx_); // блокирует доступ к реестру
    auto it = subs_.find(topic); // ищет топик
    return it == subs_.end() ? 0 : it->second.size(); // 0 если топика нет
}

size_t TopicRegistry::total_subscriptions() const { // возвращает суммарное число подписок
    std::lock_guard<std::mutex> lk(mtx_); // блокирует доступ к реестру
    size_t total = 0;
    for (const auto& [topic, v] : subs_) total += v.size(); // суммирует размеры всех векторов
    return total;
}

std::vector<std::string> TopicRegistry::topics() const { // возвращает список имён топиков
    std::lock_guard<std::mutex> lk(mtx_); // блокирует доступ к реестру
    std::vector<std::string> result;
    result.reserve(subs_.size()); // резервирует память под число топиков
    for (const auto& [topic, v] : subs_) result.push_back(topic); // копирует имена топиков
    return result;
}

void TopicRegistry::clear() { // полностью очищает реестр
    std::lock_guard<std::mutex> lk(mtx_); // блокирует доступ к реестру
    subs_.clear(); // удаляет все топики и подписчиков
}