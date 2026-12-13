#include "core/broker/BrokerServer.h"
#include "core/broker/BrokerContext.h"
#include "core/broker/ConnectionHandler.h"
#include "core/broker/Protocol.h"
#include "core/util/Logger.h"

#include <algorithm>
#include <stdexcept>

BrokerServer::BrokerServer(const Config& cfg)
    : cfg_(cfg)
    , db_(cfg_.db_path)
    , pm_(db_, cfg_.batch_interval_ms, cfg_.batch_size)
    , message_queue_(static_cast<size_t>(cfg_.queue_capacity)) {
    if (cfg_.queue_capacity < 1) throw std::invalid_argument("queue_capacity must be >= 1");

    BrokerContext ctx{&pm_, &message_queue_, &pending_buffer_, &tracker_};

    server_ = std::make_unique<TcpServer>(
        "0.0.0.0", cfg_.port, cfg_.pool_size,
        [this, ctx](Socket client) {
            uint64_t id = next_client_id_.fetch_add(1);
            ConnectionHandler handler(std::move(client), registry_, ctx, id);
            handler.run();
        });
    LOG_INFO("broker", "BrokerServer constructed on port " << server_->port());
}

BrokerServer::~BrokerServer() { stop(); }

void BrokerServer::start() {
    if (dispatcher_thread_.joinable()) return;
    pm_.start();
    auto pending = pm_.recover();
    for (auto& p : pending) pending_buffer_.add(p);
    if (!pending.empty()) {
        LOG_INFO("broker", "recovered " << pending.size() << " pending messages");
    }
    dispatcher_thread_ = std::thread([this] { dispatcher_loop(); });
    retry_thread_      = std::thread([this] { retry_loop(); });
    server_->start();
    LOG_INFO("broker", "BrokerServer started");
}

void BrokerServer::stop() {
    bool expected = false;
    if (!stopped_.compare_exchange_strong(expected, true)) return;

    // 1. Закрываем очередь ПЕРВОЙ. Это разбудит потоки, застрявшие в mq->push()
    //    (они получат исключение и выйдут), и даст dispatcher'у команду
    //    дочитать остатки и завершиться.
    message_queue_.close();

    // 2. Только теперь останавливаем acceptor и пул. Гарантированно не будет
    //    вечного ожидания в pool_.shutdown().
    if (server_) server_->stop();

    if (dispatcher_thread_.joinable()) dispatcher_thread_.join();

    { std::lock_guard<std::mutex> lk(retry_mtx_); retry_stop_ = true; }
    retry_cv_.notify_all();
    if (retry_thread_.joinable()) retry_thread_.join();

    pm_.stop();
    LOG_INFO("broker", "BrokerServer stopped");
}

uint16_t BrokerServer::port() const { return server_ ? server_->port() : 0; }

void BrokerServer::dispatcher_loop() {
    while (true) {
        std::optional<PendingMessage> msg;
        try { msg = message_queue_.pop(); }
        catch (const std::runtime_error&) { break; }
        try {
            std::string formatted = format_message(msg->id, msg->topic, msg->payload,
                                                    msg->reply_to, msg->correlation_id);
            registry_.broadcast(msg->topic, formatted);
            pm_.enqueue_message(msg->id, msg->topic, msg->payload,
                                msg->reply_to, msg->correlation_id);
            tracker_.track(msg->id, msg->topic, msg->payload,
                           msg->reply_to, msg->correlation_id);
        } catch (const std::exception& e) {
            LOG_ERROR("dispatcher", "failed: " << e.what());
        }
    }
    LOG_INFO("broker", "dispatcher loop exited");
}

void BrokerServer::retry_loop() {
    if (cfg_.ack_timeout_ms <= 0) {
        LOG_INFO("retry", "ack_timeout_ms <= 0, retry disabled");
        return;
    }
    const int poll_ms = std::max(10, cfg_.ack_timeout_ms / 4);
    while (true) {
        {
            std::unique_lock<std::mutex> lk(retry_mtx_);
            retry_cv_.wait_for(lk, std::chrono::milliseconds(poll_ms),
                               [this] { return retry_stop_; });
            if (retry_stop_) break;
        }
        auto expired = tracker_.scan_expired(cfg_.ack_timeout_ms);
        for (const auto& e : expired) {
            std::string msg = format_message(e.id, e.topic, e.payload,
                                              e.reply_to, e.correlation_id);
            size_t n = registry_.broadcast(e.topic, msg);
            pm_.enqueue_delivered(e.id);
            LOG_WARN("retry", "redelivered id=" << e.id
                              << " attempt=" << e.delivered_count << " to " << n);
        }
    }
    LOG_INFO("broker", "retry loop exited");
}
