#pragma once

#include "core/broker/BrokerContext.h"
#include "core/broker/Protocol.h"
#include "core/broker/TopicRegistry.h"
#include "core/net/Socket.h"

#include <atomic>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string_view>

class ConnectionHandler {
public:
    ConnectionHandler(Socket client, TopicRegistry& registry,
                      BrokerContext ctx, uint64_t client_id);
    ~ConnectionHandler();

    ConnectionHandler(const ConnectionHandler&) = delete;
    ConnectionHandler& operator=(const ConnectionHandler&) = delete;

    void run();

private:
    struct SharedState {
        SharedState(Socket s, uint64_t id) : client(std::move(s)), client_id(id) {}
        std::mutex send_mtx;
        Socket client;
        uint64_t client_id;
        std::atomic<bool> closed{false};
    };

    void send_raw(std::string_view msg);
    void handle_command(const Command& cmd);
    bool make_subscriber_and_subscribe(const std::string& topic);

    std::shared_ptr<SharedState> state_;
    TopicRegistry& registry_;
    BrokerContext ctx_;
    uint64_t client_id_;
};
