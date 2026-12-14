// ConnectionHandler (.h/.cpp) — обработчик сессии одного клиента.
//
// Назначение: читает кадры из клиентского сокета, парсит команды протокола,
// выполняет подписку, публикацию, ACK, статистику и дисконнект; при завершении
// снимает все подписки клиента.
//
// Особенности реализации (.cpp): рассылка защищена от use-after-free через
// weak_ptr<SharedState> в лямбде подписчика; мьютекс send_mtx сериализует запись
// в сокет; PUBLISH идёт через MessageQueue (или напрямую в тестовом режиме);
// при SUBSCRIBE доставляются восстановленные pending-сообщения из PendingBuffer.

#include "core/broker/ConnectionHandler.h"
#include "core/broker/DeliveryTracker.h"
#include "core/broker/MessageQueue.h"
#include "core/broker/PendingBuffer.h"
#include "core/broker/Protocol.h"
#include "core/net/Framing.h"
#include "core/storage/PersistenceManager.h"
#include "core/util/Logger.h"
#include <chrono>
#include <string>
#include <vector>

namespace {
std::atomic<uint64_t> g_next_message_id{1}; // fallback-счётчик ID, если pm не передан (тесты)
int64_t now_ms() { // текущее время в миллисекундах Unix
    using namespace std::chrono;
    return duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
}
}  // namespace

ConnectionHandler::ConnectionHandler(Socket client, TopicRegistry& registry, BrokerContext ctx, uint64_t client_id) // конструктор обработчика сессии
    : state_(std::make_shared<SharedState>(std::move(client), client_id)) // общее состояние с сокетом и мьютексом отправки
    , registry_(registry), ctx_(ctx), client_id_(client_id) {} // ссылка на реестр, контекст зависимостей, ID клиента

ConnectionHandler::~ConnectionHandler() { registry_.unsubscribe_all(client_id_); } // гарантированно снимает все подписки при уничтожении

void ConnectionHandler::send_raw(std::string_view msg) { // потокобезопасная отправка кадра клиенту
    std::lock_guard<std::mutex> lk(state_->send_mtx); // блокирует параллельную запись в этот сокет
    if (state_->closed.load(std::memory_order_relaxed)) return; // не пишет в уже закрытое соединение
    try {
        write_frame(state_->client.fd(), msg); // отправляет length-prefix кадр
    } catch (const std::exception& e) {
        state_->closed.store(true, std::memory_order_relaxed); // помечает соединение закрытым при ошибке записи
        LOG_WARN("handler", "client " << client_id_ << " send failed: " << e.what()); // логирует ошибку отправки
    }
}

bool ConnectionHandler::make_subscriber_and_subscribe(const std::string& topic) { // создаёт Subscriber и регистрирует подписку
    std::weak_ptr<SharedState> weak_state = state_; // слабая ссылка для безопасного захвата в лямбде
    Subscriber sub{
        .id = client_id_, // ID клиента для unsubscribe
        .send = [weak_state](std::string_view msg) { // лямбда рассылки сообщений этому клиенту
            auto sp = weak_state.lock(); // пытается получить сильную ссылку на живое состояние
            if (!sp) return; // обработчик уже уничтожен — безопасный выход
            std::lock_guard<std::mutex> lk(sp->send_mtx); // сериализует запись
            if (sp->closed.load(std::memory_order_relaxed)) return; // не пишет в закрытый сокет
            try { write_frame(sp->client.fd(), msg); } // отправляет MESSAGE
            catch (...) { sp->closed.store(true, std::memory_order_relaxed); } // при ошибке помечает сокет закрытым
        },
    };
    if (registry_.subscribe(topic, std::move(sub))) { // пытается добавить подписчика в реестр
        LOG_DEBUG("handler", "client " << client_id_ << " subscribed to " << topic); // логирует успешную подписку
        send_raw("OK"); // подтверждает клиенту подписку
        return true;
    }
    send_raw(format_error("ALREADY_SUBSCRIBED", "already subscribed to " + topic)); // сообщает о дубликате подписки
    return false;
}

void ConnectionHandler::run() { // основной цикл обслуживания клиента
    LOG_INFO("handler", "client " << client_id_ << " connected"); // логирует подключение
    while (!state_->closed.load(std::memory_order_relaxed)) { // цикл до закрытия/дисконнекта
        std::optional<std::vector<uint8_t>> frame;
        try { frame = read_frame(state_->client.fd()); } // читает один length-prefix кадр (блокирующе)
        catch (const std::exception& e) {
            LOG_WARN("handler", "client " << client_id_ << " read failed: " << e.what()); // логирует ошибку чтения
            break;
        }
        if (!frame.has_value()) { // чистый EOF — клиент закрыл соединение
            LOG_INFO("handler", "client " << client_id_ << " EOF"); // логирует обрыв
            break;
        }
        Command cmd;
        try {
            cmd = parse_command({reinterpret_cast<const char*>(frame->data()), frame->size()}); // парсит команду из кадра
        } catch (const ProtocolError& e) {
            send_raw(format_error(e.code(), e.what())); // отвечает ERROR <code> <text> на ошибку протокола
            continue;
        }
        try { handle_command(cmd); } // выполняет команду
        catch (const std::exception& e) {
            LOG_ERROR("handler", "client " << client_id_ << " command failed: " << e.what()); // логирует ошибку выполнения
            send_raw(format_error("INTERNAL", "command failed")); // сообщает клиенту о внутренней ошибке
        }
    }
    registry_.unsubscribe_all(client_id_); // снимает все подписки клиента перед выходом
    { std::lock_guard<std::mutex> lk(state_->send_mtx); state_->closed.store(true); } // выставляет closed под мьютексом
    LOG_INFO("handler", "client " << client_id_ << " disconnected"); // логирует отключение
}

void ConnectionHandler::handle_command(const Command& cmd) { // диспетчеризация разобранной команды
    switch (cmd.type) {
        case CommandType::Subscribe: { // обработка SUBSCRIBE
            if (make_subscriber_and_subscribe(cmd.topic) && ctx_.pb) { // если подписка успешна и есть буфер recovery
                auto pending = ctx_.pb->messages_for(cmd.topic); // забирает восстановленные pending-сообщения топика
                if (!pending.empty()) {
                    LOG_INFO("handler", "client " << client_id_ << " gets " << pending.size() << " pending messages"); // логирует количество pending
                }
                for (const auto& pm : pending) { // доставляет каждое pending-сообщение
                    send_raw(format_message(pm.id, pm.topic, pm.payload, pm.reply_to, pm.correlation_id)); // отправляет MESSAGE клиенту
                    if (ctx_.tracker) {
                        ctx_.tracker->track(pm.id, pm.topic, pm.payload, pm.reply_to, pm.correlation_id); // ставит pending под контроль ACK/retry
                    }
                }
            }
            break;
        }
        case CommandType::Publish: { // обработка PUBLISH
            uint64_t id = ctx_.pm ? ctx_.pm->next_message_id() : g_next_message_id.fetch_add(1); // получает монотонный ID сообщения
            if (ctx_.mq) { // production-режим: публикация через асинхронную очередь
                PendingMessage msg;
                msg.id              = id; // ID сообщения
                msg.topic           = cmd.topic; // топик
                msg.payload         = cmd.payload; // тело
                msg.created_at      = now_ms(); // метка времени
                msg.delivered_count = 0; // начальное число доставок
                msg.reply_to        = cmd.reply_to; // топик ответа (RPC)
                msg.correlation_id  = cmd.correlation_id; // ID запроса (RPC)
                try { ctx_.mq->push(std::move(msg)); } // ставит сообщение в ограниченную очередь (backpressure)
                catch (const std::runtime_error&) { state_->closed.store(true); return; } // при закрытой очереди завершает сессию
            } else { // прямой режим для юнит-тестов без очереди
                std::string formatted = format_message(id, cmd.topic, cmd.payload, cmd.reply_to, cmd.correlation_id); // формирует кадр MESSAGE
                registry_.broadcast(cmd.topic, formatted); // сразу рассылает подписчикам
                if (ctx_.pm) ctx_.pm->enqueue_message(id, cmd.topic, cmd.payload, cmd.reply_to, cmd.correlation_id); // ставит запись в БД
                if (ctx_.tracker) ctx_.tracker->track(id, cmd.topic, cmd.payload, cmd.reply_to, cmd.correlation_id); // регистрирует для retry
            }
            send_raw("OK"); // подтверждает приём PUBLISH
            break;
        }
        case CommandType::Ack: // обработка ACK
            if (ctx_.pb)      ctx_.pb->remove(cmd.message_id); // удаляет из буфера recovery, если было оттуда
            if (ctx_.pm)      ctx_.pm->enqueue_ack(cmd.message_id); // ставит обновление acked_at в БД
            if (ctx_.tracker) ctx_.tracker->ack(cmd.message_id); // снимает сообщение с контроля повторной доставки
            send_raw("OK"); // подтверждает ACK
            break;
        case CommandType::Stats: { // обработка STATS
            std::string s = "STATS topics=" + std::to_string(registry_.topics().size()) // число топиков
                          + " subs="   + std::to_string(registry_.total_subscriptions()); // общее число подписок
            send_raw(s); // отправляет строку статистики
            break;
        }
        case CommandType::Disconnect: // обработка DISCONNECT
            LOG_INFO("handler", "client " << client_id_ << " DISCONNECT"); // логирует явный разрыв
            state_->closed.store(true, std::memory_order_relaxed); // завершает цикл run()
            break;
    }
}