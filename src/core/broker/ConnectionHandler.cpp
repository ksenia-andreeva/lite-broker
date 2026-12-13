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
std::atomic<uint64_t> g_next_message_id{1};
int64_t now_ms() {
    using namespace std::chrono;
    return duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
}
}  // namespace

ConnectionHandler::ConnectionHandler(Socket client, TopicRegistry& registry,
                                     BrokerContext ctx, uint64_t client_id)
    : state_(std::make_shared<SharedState>(std::move(client), client_id))
    , registry_(registry)
    , ctx_(ctx)
    , client_id_(client_id) {}

ConnectionHandler::~ConnectionHandler() { registry_.unsubscribe_all(client_id_); }

void ConnectionHandler::send_raw(std::string_view msg) {
    std::lock_guard<std::mutex> lk(state_->send_mtx);
    if (state_->closed.load(std::memory_order_relaxed)) return;
    try {
        write_frame(state_->client.fd(), msg);
    } catch (const std::exception& e) {
        state_->closed.store(true, std::memory_order_relaxed);
        LOG_WARN("handler", "client " << client_id_ << " send failed: " << e.what());
    }
}

bool ConnectionHandler::make_subscriber_and_subscribe(const std::string& topic) {
    std::weak_ptr<SharedState> weak_state = state_;
    Subscriber sub{
        .id = client_id_,
        .send = [weak_state](std::string_view msg) {
            auto sp = weak_state.lock();
            if (!sp) return;
            std::lock_guard<std::mutex> lk(sp->send_mtx);
            if (sp->closed.load(std::memory_order_relaxed)) return;
            try { write_frame(sp->client.fd(), msg); }
            catch (...) { sp->closed.store(true, std::memory_order_relaxed); }
        },
    };
    if (registry_.subscribe(topic, std::move(sub))) {
        LOG_DEBUG("handler", "client " << client_id_ << " subscribed to " << topic);
        send_raw("OK");
        return true;
    }
    send_raw(format_error("ALREADY_SUBSCRIBED", "already subscribed to " + topic));
    return false;
}

void ConnectionHandler::run() {
    LOG_INFO("handler", "client " << client_id_ << " connected");
    while (!state_->closed.load(std::memory_order_relaxed)) {
        std::optional<std::vector<uint8_t>> frame;
        try { frame = read_frame(state_->client.fd()); }
        catch (const std::exception& e) {
            LOG_WARN("handler", "client " << client_id_ << " read failed: " << e.what());
            break;
        }
        if (!frame.has_value()) {
            LOG_INFO("handler", "client " << client_id_ << " EOF");
            break;
        }
        Command cmd;
        try {
            cmd = parse_command({reinterpret_cast<const char*>(frame->data()), frame->size()});
        } catch (const ProtocolError& e) {
            send_raw(format_error(e.code(), e.what()));
            continue;
        }
        try { handle_command(cmd); }
        catch (const std::exception& e) {
            LOG_ERROR("handler", "client " << client_id_ << " command failed: " << e.what());
            send_raw(format_error("INTERNAL", "command failed"));
        }
    }
    registry_.unsubscribe_all(client_id_);
    { std::lock_guard<std::mutex> lk(state_->send_mtx); state_->closed.store(true); }
    LOG_INFO("handler", "client " << client_id_ << " disconnected");
}

void ConnectionHandler::handle_command(const Command& cmd) {
    switch (cmd.type) {
        case CommandType::Subscribe: {
            if (make_subscriber_and_subscribe(cmd.topic) && ctx_.pb) {
                auto pending = ctx_.pb->messages_for(cmd.topic);
                if (!pending.empty()) {
                    LOG_INFO("handler", "client " << client_id_ << " gets "
                             << pending.size() << " pending messages");
                }
                for (const auto& pm : pending) {
                    send_raw(format_message(pm.id, pm.topic, pm.payload,
                                            pm.reply_to, pm.correlation_id));
                    if (ctx_.tracker) {
                        ctx_.tracker->track(pm.id, pm.topic, pm.payload,
                                            pm.reply_to, pm.correlation_id);
                    }
                }
            }
            break;
        }
        case CommandType::Publish: {
            uint64_t id = ctx_.pm ? ctx_.pm->next_message_id()
                                  : g_next_message_id.fetch_add(1);
            if (ctx_.mq) {
                PendingMessage msg;
                msg.id              = id;
                msg.topic           = cmd.topic;
                msg.payload         = cmd.payload;
                msg.created_at      = now_ms();
                msg.delivered_count = 0;
                msg.reply_to        = cmd.reply_to;
                msg.correlation_id  = cmd.correlation_id;
                try { ctx_.mq->push(std::move(msg)); }
                catch (const std::runtime_error&) {
                    state_->closed.store(true); return;
                }
            } else {
                std::string formatted = format_message(id, cmd.topic, cmd.payload,
                                                        cmd.reply_to, cmd.correlation_id);
                registry_.broadcast(cmd.topic, formatted);
                if (ctx_.pm) ctx_.pm->enqueue_message(id, cmd.topic, cmd.payload,
                                                       cmd.reply_to, cmd.correlation_id);
                if (ctx_.tracker) ctx_.tracker->track(id, cmd.topic, cmd.payload,
                                                       cmd.reply_to, cmd.correlation_id);
            }
            send_raw("OK");
            break;
        }
        case CommandType::Ack:
            if (ctx_.pb)      ctx_.pb->remove(cmd.message_id);
            if (ctx_.pm)      ctx_.pm->enqueue_ack(cmd.message_id);
            if (ctx_.tracker) ctx_.tracker->ack(cmd.message_id);
            send_raw("OK");
            break;
        case CommandType::Stats: {
            std::string s = "STATS topics=" + std::to_string(registry_.topics().size())
                          + " subs="   + std::to_string(registry_.total_subscriptions());
            send_raw(s);
            break;
        }
        case CommandType::Disconnect:
            LOG_INFO("handler", "client " << client_id_ << " DISCONNECT");
            state_->closed.store(true, std::memory_order_relaxed);
            break;
    }
}
