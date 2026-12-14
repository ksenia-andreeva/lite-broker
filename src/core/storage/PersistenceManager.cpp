// PersistenceManager (.h/.cpp) — фоновый писатель в SQLite с батчингом и восстановлением.
//
// Назначение: пакетная запись сообщений/ACK/счётчиков доставки в БД, flush/stop и recovery.
//
// Особенности реализации (.cpp): writer копит до batch_size_ операций или ждёт batch_interval_ms;
// весь батч выполняется в одной транзакции BEGIN/COMMIT (ROLLBACK при исключении); topic_id
// кэшируется в map; flush синхронизирован через отдельную CV; recover читает через TLS-соединение.

#include "core/storage/PersistenceManager.h"
#include "core/storage/Statement.h"
#include "core/util/Logger.h"
#include <chrono>
#include <stdexcept>

namespace {
int64_t now_ms() { // текущее время в миллисекундах Unix
    using namespace std::chrono;
    return duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
}
}  // namespace

PersistenceManager::PersistenceManager(Database& db, int batch_interval_ms, int batch_size) // конструктор: валидирует параметры и готовит statements
    : db_(db), batch_interval_ms_(batch_interval_ms), batch_size_(batch_size) {
    if (batch_interval_ms_ < 1) throw std::invalid_argument("batch_interval_ms must be >= 1"); // положительный интервал
    if (batch_size_ < 1)        throw std::invalid_argument("batch_size must be >= 1"); // ненулевой размер батча
    {
        Statement s(db_.conn(), "SELECT COALESCE(MAX(id), 0) FROM messages;"); // инициализация счётчика по БД
        if (s.step()) next_id_.store(static_cast<uint64_t>(s.column_int64(0)) + 1); // следующий ID = MAX(id)+1
    }
    stmt_insert_topic_ = std::make_unique<Statement>(db_.conn(), "INSERT OR IGNORE INTO topics(name) VALUES (?);"); // подготовка upsert топика
    stmt_select_topic_ = std::make_unique<Statement>(db_.conn(), "SELECT id FROM topics WHERE name = ?;"); // подготовка SELECT id топика
    stmt_insert_message_ = std::make_unique<Statement>(db_.conn(), "INSERT INTO messages(id, topic_id, payload, created_at, reply_to, correlation_id) VALUES (?, ?, ?, ?, ?, ?);"); // подготовка INSERT сообщения
    stmt_ack_ = std::make_unique<Statement>(db_.conn(), "UPDATE messages SET acked_at = ? WHERE id = ?;"); // подготовка UPDATE acked_at
    stmt_inc_delivered_ = std::make_unique<Statement>(db_.conn(), "UPDATE messages SET delivered_count = delivered_count + 1 WHERE id = ?;"); // подготовка инкремента delivered_count
    LOG_INFO("storage", "PersistenceManager constructed: batch_interval=" << batch_interval_ms_ << "ms batch_size=" << batch_size_); // лог параметров
}

PersistenceManager::~PersistenceManager() { stop(); } // деструктор гарантирует остановку writer-потока

void PersistenceManager::start() { // запуск фонового потока записи
    if (writer_.joinable()) return; // идемпотентность
    writer_ = std::thread([this] { writer_loop(); }); // запуск цикла писателя
}

void PersistenceManager::stop() { // плавная остановка писателя с дописыванием очереди
    {
        std::lock_guard<std::mutex> lk(mtx_); // блокировка при смене флага
        if (stopped_) return; // идемпотентность
        stop_ = true; // сигнал writer-потоку завершиться после опустошения очереди
    }
    cv_.notify_all(); // будит writer
    if (writer_.joinable()) writer_.join(); // дожидается завершения и дописывания хвоста
    { std::lock_guard<std::mutex> lk(mtx_); stopped_ = true; } // помечает завершение
    LOG_INFO("storage", "PersistenceManager stopped"); // лог остановки
}

void PersistenceManager::flush() { // ожидание записи всех операций, уже находящихся в очереди
    std::unique_lock<std::mutex> lk(mtx_); // блокировка состояния
    if (stopped_ || (queue_.empty() && !writer_.joinable())) return; // уже остановлен или писать нечего
    if (queue_.empty()) return; // пустая очередь — возврат сразу
    flush_requested_ = true; // выставляет запрос flush
    cv_.notify_all(); // будит writer
    flush_cv_.wait(lk, [this] { return !flush_requested_; }); // ждёт, пока writer не подтвердит опустошение и запись
}

void PersistenceManager::enqueue_message(uint64_t id, const std::string& topic, const std::string& payload, const std::string& reply_to, const std::string& correlation_id) { // ставит операцию INSERT сообщения
    WriteOp op;
    op.kind = OpKind::InsertMessage; // тип операции
    op.id = id; // ID сообщения
    op.topic = topic; // топик
    op.payload = payload; // тело
    op.created_at = now_ms(); // метка времени
    op.reply_to = reply_to; // RPC reply_to
    op.correlation_id = correlation_id; // RPC correlation_id
    {
        std::lock_guard<std::mutex> lk(mtx_); // блокирует очередь
        if (stopped_) return; // после stop операция игнорируется
        queue_.push_back(std::move(op)); // добавляет операцию в конец очереди
    }
    cv_.notify_one(); // будит writer
}

void PersistenceManager::enqueue_ack(uint64_t id) { // ставит операцию UPDATE acked_at
    WriteOp op; op.kind = OpKind::AckMessage; op.id = id; // заполняет операцию
    { std::lock_guard<std::mutex> lk(mtx_); if (stopped_) return; queue_.push_back(std::move(op)); } // добавление под локом
    cv_.notify_one(); // будит writer
}

void PersistenceManager::enqueue_delivered(uint64_t id) { // ставит операцию инкремента delivered_count
    WriteOp op; op.kind = OpKind::IncrementDelivered; op.id = id; // заполняет операцию
    { std::lock_guard<std::mutex> lk(mtx_); if (stopped_) return; queue_.push_back(std::move(op)); } // добавление под локом
    cv_.notify_one(); // будит writer
}

std::vector<PendingMessage> PersistenceManager::recover() { // читает все неподтверждённые сообщения из БД
    std::vector<PendingMessage> result;
    Statement s(db_.thread_local_connection(), "SELECT m.id, t.name, m.payload, m.created_at, m.delivered_count, m.reply_to, m.correlation_id FROM messages m JOIN topics t ON m.topic_id = t.id WHERE m.acked_at IS NULL ORDER BY m.id;"); // запрос на TLS-соединении
    while (s.step()) { // построчное чтение результата
        PendingMessage pm;
        pm.id = static_cast<uint64_t>(s.column_int64(0)); // ID
        pm.topic = s.column_text(1); // имя топика
        pm.payload = s.column_text(2); // тело
        pm.created_at = s.column_int64(3); // время создания
        pm.delivered_count = s.column_int64(4); // число доставок
        pm.reply_to = s.column_text(5);   // NULL -> ""
        pm.correlation_id  = s.column_text(6); // NULL -> ""
        result.push_back(std::move(pm)); // добавляет сообщение в результат
    }
    return result; // возвращает список неподтверждённых сообщений
}

void PersistenceManager::writer_loop() { // цикл фонового потока записи
    while (true) {
        std::vector<WriteOp> batch;
        bool signal_flush_done = false;
        bool should_stop = false;
        {
            std::unique_lock<std::mutex> lk(mtx_); // захват мьютекса для ожидания
            cv_.wait_for(lk, std::chrono::milliseconds(batch_interval_ms_), [this] { return stop_ || flush_requested_ || !queue_.empty(); }); // ждёт появления задач или таймаута
            while (!queue_.empty() && batch.size() < static_cast<size_t>(batch_size_)) { // набирает батч до batch_size_
                batch.push_back(std::move(queue_.front())); // берёт операцию из очереди
                queue_.pop_front(); // удаляет её из очереди
            }
            if (flush_requested_ && queue_.empty() && batch.empty()) signal_flush_done = true; // всё записано — можно сигналить flush
            if (stop_ && queue_.empty() && batch.empty()) { // условия завершения writer
                if (flush_requested_) { flush_requested_ = false; flush_cv_.notify_all(); } // разблокирует ожидающий flush
                should_stop = true; // выходит после записи текущего батча
            }
        }
        if (!batch.empty()) { // если батч не пуст
            try { write_batch(batch); } // записывает батч в одной транзакции
            catch (const std::exception& e) {
                LOG_ERROR("storage", "write_batch failed: " << e.what()); // логирует ошибку, writer продолжает работу
            }
        }
        if (signal_flush_done) { // уведомляет flush о завершении
            std::lock_guard<std::mutex> lk(mtx_); // блокировка состояния
            flush_requested_ = false; // сбрасывает флаг
            flush_cv_.notify_all(); // будит ожидающий flush()
        }
        if (should_stop) break; // штатный выход из цикла
    }
}

void PersistenceManager::write_batch(const std::vector<WriteOp>& batch) { // выполняет батч в одной транзакции
    db_.exec("BEGIN;"); // начало транзакции
    try {
        for (const auto& op : batch) { // обход операций батча
            switch (op.kind) {
                case OpKind::InsertMessage: { // вставка сообщения
                    int64_t topic_id = get_or_create_topic_id(op.topic); // получает/создаёт id топика
                    stmt_insert_message_->reset(); // сброс statement
                    stmt_insert_message_->bind(1, static_cast<int64_t>(op.id)); // id сообщения
                    stmt_insert_message_->bind(2, topic_id); // topic_id
                    stmt_insert_message_->bind(3, op.payload); // payload
                    stmt_insert_message_->bind(4, op.created_at); // created_at
                    if (op.reply_to.empty()) stmt_insert_message_->bind_null(5); else stmt_insert_message_->bind(5, op.reply_to); // reply_to или NULL
                    if (op.correlation_id.empty()) stmt_insert_message_->bind_null(6); else stmt_insert_message_->bind(6, op.correlation_id); // correlation_id или NULL
                    stmt_insert_message_->step(); // выполняет INSERT
                    break;
                }
                case OpKind::AckMessage: { // обновление acked_at
                    stmt_ack_->reset(); // сброс statement
                    stmt_ack_->bind(1, now_ms()); // текущее время
                    stmt_ack_->bind(2, static_cast<int64_t>(op.id)); // id сообщения
                    stmt_ack_->step(); // выполняет UPDATE
                    break;
                }
                case OpKind::IncrementDelivered: { // инкремент delivered_count
                    stmt_inc_delivered_->reset(); // сброс statement
                    stmt_inc_delivered_->bind(1, static_cast<int64_t>(op.id)); // id сообщения
                    stmt_inc_delivered_->step(); // выполняет UPDATE
                    break;
                }
            }
        }
        db_.exec("COMMIT;"); // фиксация транзакции
    } catch (...) {
        try { db_.exec("ROLLBACK;"); } catch (...) {} // откат при любой ошибке
        throw; // пробрасывает ошибку вызывающему (writer залогирует)
    }
}

int64_t PersistenceManager::get_or_create_topic_id(const std::string& name) { // возвращает id топика, создавая запись при необходимости
    auto it = topic_ids_.find(name); // проверка кэша
    if (it != topic_ids_.end()) return it->second; // возврат из кэша
    stmt_insert_topic_->reset(); // сброс statement
    stmt_insert_topic_->bind(1, name); // имя топика
    stmt_insert_topic_->step(); // INSERT OR IGNORE
    stmt_select_topic_->reset(); // сброс statement
    stmt_select_topic_->bind(1, name); // имя топика
    int64_t id = 0;
    if (stmt_select_topic_->step()) id = stmt_select_topic_->column_int64(0); // читает id
    else throw std::runtime_error("topic_id not found after insert: " + name); // защита: топик должен существовать
    topic_ids_.emplace(name, id); // кэширует id
    return id; // возвращает id
}