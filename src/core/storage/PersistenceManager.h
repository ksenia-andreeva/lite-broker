#pragma once

#include "core/storage/Database.h"

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

class Statement;

struct PendingMessage {
    uint64_t    id              = 0;
    std::string topic;
    std::string payload;
    int64_t     created_at      = 0;
    int64_t     delivered_count = 0;
    std::string reply_to;         // "" = нет
    std::string correlation_id;   // "" = нет
};

class PersistenceManager {
public:
    PersistenceManager(Database& db, int batch_interval_ms, int batch_size);
    ~PersistenceManager();

    PersistenceManager(const PersistenceManager&) = delete;
    PersistenceManager& operator=(const PersistenceManager&) = delete;

    void start();
    void stop();
    void flush();

    uint64_t next_message_id() { return next_id_.fetch_add(1); }

    void enqueue_message(uint64_t id, const std::string& topic,
                         const std::string& payload,
                         const std::string& reply_to = "",
                         const std::string& correlation_id = "");
    void enqueue_ack(uint64_t id);
    void enqueue_delivered(uint64_t id);

    std::vector<PendingMessage> recover();

private:
    enum class OpKind { InsertMessage, AckMessage, IncrementDelivered };

    struct WriteOp {
        OpKind      kind;
        uint64_t    id = 0;
        std::string topic;
        std::string payload;
        int64_t     created_at = 0;
        std::string reply_to;
        std::string correlation_id;
    };

    void writer_loop();
    void write_batch(const std::vector<WriteOp>& batch);
    int64_t get_or_create_topic_id(const std::string& name);

    Database&  db_;
    const int  batch_interval_ms_;
    const int  batch_size_;

    std::atomic<uint64_t> next_id_{1};

    std::mutex               mtx_;
    std::condition_variable  cv_;
    std::condition_variable  flush_cv_;
    std::deque<WriteOp>      queue_;
    bool                     stop_ = false;
    bool                     flush_requested_ = false;
    bool                     stopped_ = false;

    std::thread writer_;

    std::unique_ptr<Statement> stmt_insert_topic_;
    std::unique_ptr<Statement> stmt_select_topic_;
    std::unique_ptr<Statement> stmt_insert_message_;
    std::unique_ptr<Statement> stmt_ack_;
    std::unique_ptr<Statement> stmt_inc_delivered_;

    std::unordered_map<std::string, int64_t> topic_ids_;
};
