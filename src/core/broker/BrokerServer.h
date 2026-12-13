#pragma once

#include "core/broker/DeliveryTracker.h"
#include "core/broker/MessageQueue.h"
#include "core/broker/PendingBuffer.h"
#include "core/broker/TopicRegistry.h"
#include "core/net/TcpServer.h"
#include "core/storage/Database.h"
#include "core/storage/PersistenceManager.h"
#include "core/util/Config.h"

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <memory>
#include <mutex>
#include <thread>

class BrokerServer {
public:
    explicit BrokerServer(const Config& cfg);
    ~BrokerServer();

    BrokerServer(const BrokerServer&) = delete;
    BrokerServer& operator=(const BrokerServer&) = delete;

    void start();
    void stop();

    uint16_t port() const;

private:
    void dispatcher_loop();
    void retry_loop();

    Config cfg_;
    Database db_;
    PersistenceManager pm_;
    MessageQueue message_queue_;
    PendingBuffer pending_buffer_;
    DeliveryTracker tracker_;
    TopicRegistry registry_;
    std::unique_ptr<TcpServer> server_;

    std::thread dispatcher_thread_;
    std::thread retry_thread_;
    std::mutex retry_mtx_;
    std::condition_variable retry_cv_;
    bool retry_stop_ = false;

    std::atomic<bool> stopped_{false};
    std::atomic<uint64_t> next_client_id_{1};
};
