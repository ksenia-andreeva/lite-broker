#include "core/storage/PersistenceManager.h"
#include "core/storage/Statement.h"
#include "core/util/Logger.h"

#include <chrono>
#include <stdexcept>

namespace {
int64_t now_ms() {
    using namespace std::chrono;
    return duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
}
}  // namespace

PersistenceManager::PersistenceManager(Database& db, int batch_interval_ms,
                                       int batch_size)
    : db_(db)
    , batch_interval_ms_(batch_interval_ms)
    , batch_size_(batch_size) {
    if (batch_interval_ms_ < 1) throw std::invalid_argument("batch_interval_ms must be >= 1");
    if (batch_size_ < 1)        throw std::invalid_argument("batch_size must be >= 1");

    {
        Statement s(db_.conn(), "SELECT COALESCE(MAX(id), 0) FROM messages;");
        if (s.step()) next_id_.store(static_cast<uint64_t>(s.column_int64(0)) + 1);
    }

    stmt_insert_topic_ = std::make_unique<Statement>(
        db_.conn(), "INSERT OR IGNORE INTO topics(name) VALUES (?);");
    stmt_select_topic_ = std::make_unique<Statement>(
        db_.conn(), "SELECT id FROM topics WHERE name = ?;");
    stmt_insert_message_ = std::make_unique<Statement>(
        db_.conn(),
        "INSERT INTO messages(id, topic_id, payload, created_at, reply_to, correlation_id) "
        "VALUES (?, ?, ?, ?, ?, ?);");
    stmt_ack_ = std::make_unique<Statement>(
        db_.conn(), "UPDATE messages SET acked_at = ? WHERE id = ?;");
    stmt_inc_delivered_ = std::make_unique<Statement>(
        db_.conn(),
        "UPDATE messages SET delivered_count = delivered_count + 1 WHERE id = ?;");

    LOG_INFO("storage", "PersistenceManager constructed: batch_interval="
                      << batch_interval_ms_ << "ms batch_size=" << batch_size_);
}

PersistenceManager::~PersistenceManager() { stop(); }

void PersistenceManager::start() {
    if (writer_.joinable()) return;
    writer_ = std::thread([this] { writer_loop(); });
}

void PersistenceManager::stop() {
    {
        std::lock_guard<std::mutex> lk(mtx_);
        if (stopped_) return;
        stop_ = true;
    }
    cv_.notify_all();
    if (writer_.joinable()) writer_.join();
    { std::lock_guard<std::mutex> lk(mtx_); stopped_ = true; }
    LOG_INFO("storage", "PersistenceManager stopped");
}

void PersistenceManager::flush() {
    std::unique_lock<std::mutex> lk(mtx_);
    if (stopped_ || (queue_.empty() && !writer_.joinable())) return;
    if (queue_.empty()) return;
    flush_requested_ = true;
    cv_.notify_all();
    flush_cv_.wait(lk, [this] { return !flush_requested_; });
}

void PersistenceManager::enqueue_message(uint64_t id, const std::string& topic,
                                         const std::string& payload,
                                         const std::string& reply_to,
                                         const std::string& correlation_id) {
    WriteOp op;
    op.kind           = OpKind::InsertMessage;
    op.id             = id;
    op.topic          = topic;
    op.payload        = payload;
    op.created_at     = now_ms();
    op.reply_to       = reply_to;
    op.correlation_id = correlation_id;
    {
        std::lock_guard<std::mutex> lk(mtx_);
        if (stopped_) return;
        queue_.push_back(std::move(op));
    }
    cv_.notify_one();
}

void PersistenceManager::enqueue_ack(uint64_t id) {
    WriteOp op; op.kind = OpKind::AckMessage; op.id = id;
    { std::lock_guard<std::mutex> lk(mtx_); if (stopped_) return; queue_.push_back(std::move(op)); }
    cv_.notify_one();
}

void PersistenceManager::enqueue_delivered(uint64_t id) {
    WriteOp op; op.kind = OpKind::IncrementDelivered; op.id = id;
    { std::lock_guard<std::mutex> lk(mtx_); if (stopped_) return; queue_.push_back(std::move(op)); }
    cv_.notify_one();
}

std::vector<PendingMessage> PersistenceManager::recover() {
    std::vector<PendingMessage> result;
    Statement s(db_.thread_local_connection(),
        "SELECT m.id, t.name, m.payload, m.created_at, m.delivered_count, "
        "       m.reply_to, m.correlation_id "
        "FROM messages m JOIN topics t ON m.topic_id = t.id "
        "WHERE m.acked_at IS NULL ORDER BY m.id;");
    while (s.step()) {
        PendingMessage pm;
        pm.id              = static_cast<uint64_t>(s.column_int64(0));
        pm.topic           = s.column_text(1);
        pm.payload         = s.column_text(2);
        pm.created_at      = s.column_int64(3);
        pm.delivered_count = s.column_int64(4);
        pm.reply_to        = s.column_text(5);   // NULL → ""
        pm.correlation_id  = s.column_text(6);
        result.push_back(std::move(pm));
    }
    return result;
}

void PersistenceManager::writer_loop() {
    while (true) {
        std::vector<WriteOp> batch;
        bool signal_flush_done = false;
        bool should_stop = false;
        {
            std::unique_lock<std::mutex> lk(mtx_);
            cv_.wait_for(lk, std::chrono::milliseconds(batch_interval_ms_),
                         [this] { return stop_ || flush_requested_ || !queue_.empty(); });

            while (!queue_.empty() && batch.size() < static_cast<size_t>(batch_size_)) {
                batch.push_back(std::move(queue_.front()));
                queue_.pop_front();
            }

            if (flush_requested_ && queue_.empty() && batch.empty()) signal_flush_done = true;
            if (stop_ && queue_.empty() && batch.empty()) {
                if (flush_requested_) { flush_requested_ = false; flush_cv_.notify_all(); }
                should_stop = true;
            }
        }

        if (!batch.empty()) {
            try { write_batch(batch); }
            catch (const std::exception& e) {
                LOG_ERROR("storage", "write_batch failed: " << e.what());
            }
        }
        if (signal_flush_done) {
            std::lock_guard<std::mutex> lk(mtx_);
            flush_requested_ = false;
            flush_cv_.notify_all();
        }
        if (should_stop) break;
    }
}

void PersistenceManager::write_batch(const std::vector<WriteOp>& batch) {
    db_.exec("BEGIN;");
    try {
        for (const auto& op : batch) {
            switch (op.kind) {
                case OpKind::InsertMessage: {
                    int64_t topic_id = get_or_create_topic_id(op.topic);
                    stmt_insert_message_->reset();
                    stmt_insert_message_->bind(1, static_cast<int64_t>(op.id));
                    stmt_insert_message_->bind(2, topic_id);
                    stmt_insert_message_->bind(3, op.payload);
                    stmt_insert_message_->bind(4, op.created_at);
                    if (op.reply_to.empty()) stmt_insert_message_->bind_null(5);
                    else                     stmt_insert_message_->bind(5, op.reply_to);
                    if (op.correlation_id.empty()) stmt_insert_message_->bind_null(6);
                    else                           stmt_insert_message_->bind(6, op.correlation_id);
                    stmt_insert_message_->step();
                    break;
                }
                case OpKind::AckMessage: {
                    stmt_ack_->reset();
                    stmt_ack_->bind(1, now_ms());
                    stmt_ack_->bind(2, static_cast<int64_t>(op.id));
                    stmt_ack_->step();
                    break;
                }
                case OpKind::IncrementDelivered: {
                    stmt_inc_delivered_->reset();
                    stmt_inc_delivered_->bind(1, static_cast<int64_t>(op.id));
                    stmt_inc_delivered_->step();
                    break;
                }
            }
        }
        db_.exec("COMMIT;");
    } catch (...) {
        try { db_.exec("ROLLBACK;"); } catch (...) {}
        throw;
    }
}

int64_t PersistenceManager::get_or_create_topic_id(const std::string& name) {
    auto it = topic_ids_.find(name);
    if (it != topic_ids_.end()) return it->second;

    stmt_insert_topic_->reset();
    stmt_insert_topic_->bind(1, name);
    stmt_insert_topic_->step();

    stmt_select_topic_->reset();
    stmt_select_topic_->bind(1, name);
    int64_t id = 0;
    if (stmt_select_topic_->step()) id = stmt_select_topic_->column_int64(0);
    else throw std::runtime_error("topic_id not found after insert: " + name);
    topic_ids_.emplace(name, id);
    return id;
}
