// PersistenceManager (.h) — фоновый писатель в SQLite с батчингом и восстановлением.
//
// Назначение: принимает операции записи (insert message, ack, increment delivered) в
// неблокирующую очередь, выполняет их пакетами в отдельном потоке в одной транзакции,
// поддерживает flush/stop и восстанавливает неподтверждённые сообщения при старте.
//
// Особенности реализации (.h/.cpp): очередь защищена mutex + CV; счётчик ID инициализируется
// как MAX(id)+1; prepared statements переиспользуются через reset(); flush ждёт отдельной CV;
// stop() дописывает хвост батча и join'ит поток; recover() читает через thread_local соединение.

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

class Statement; // предварительное объявление

struct PendingMessage { // сообщение для очереди/восстановления
    uint64_t id = 0; // ID сообщения
    std::string topic; // имя топика
    std::string payload; // тело сообщения
    int64_t created_at = 0; // время создания (мс)
    int64_t delivered_count = 0; // число попыток доставки
    std::string reply_to; // топик ответа (RPC; "" = нет)
    std::string correlation_id; // ID запроса (RPC; "" = нет)
};

class PersistenceManager { // фоновый пакетный writer в БД
public:
    PersistenceManager(Database& db, int batch_interval_ms, int batch_size); // конструктор (бросает при невалидных параметрах)
    ~PersistenceManager(); // деструктор: вызывает stop()
    PersistenceManager(const PersistenceManager&) = delete; // запрет копирования
    PersistenceManager& operator=(const PersistenceManager&) = delete; // запрет присваивания

    void start(); // запускает поток-писатель (идемпотентно)
    void stop(); // останавливает писатель, дописывая остаток очереди (идемпотентно)
    void flush(); // ждёт записи всех уже поставленных в очередь операций

    uint64_t next_message_id() { return next_id_.fetch_add(1); } // атомарно выдаёт следующий ID сообщения

    void enqueue_message(uint64_t id, const std::string& topic, const std::string& payload, const std::string& reply_to = "", const std::string& correlation_id = ""); // ставит INSERT сообщения в очередь
    void enqueue_ack(uint64_t id); // ставит UPDATE acked_at в очередь
    void enqueue_delivered(uint64_t id); // ставит инкремент delivered_count в очередь

    std::vector<PendingMessage> recover(); // читает из БД все неподтверждённые сообщения (acked_at IS NULL)

private:
    enum class OpKind { InsertMessage, AckMessage, IncrementDelivered }; // типы операций записи

    struct WriteOp { // элемент очереди записи
        OpKind kind; // тип операции
        uint64_t id = 0; // ID сообщения
        std::string topic; // топик (для InsertMessage)
        std::string payload; // тело (для InsertMessage)
        int64_t created_at = 0; // время создания (для InsertMessage)
        std::string reply_to; // RPC-поле reply_to
        std::string correlation_id; // RPC-поле correlation_id
    };

    void writer_loop(); // цикл фонового потока: ждёт/набирает батч и пишет в БД
    void write_batch(const std::vector<WriteOp>& batch); // пишет батч в одной транзакции BEGIN/COMMIT
    int64_t get_or_create_topic_id(const std::string& name); // возвращает id топика, при необходимости создаёт запись

    Database&  db_; // ссылка на БД
    const int  batch_interval_ms_; // максимальное время ожидания накопления батча
    const int  batch_size_; // максимальный размер батча

    std::atomic<uint64_t> next_id_{1}; // счётчик ID сообщений (инициализируется из MAX(id)+1)

    std::mutex mtx_; // защищает queue_ и флаги
    std::condition_variable  cv_; // будит writer при появлении задач/stop/flush
    std::condition_variable  flush_cv_; // будит flush() после опустошения очереди и записи батча
    std::deque<WriteOp> queue_; // очередь операций записи
    bool stop_ = false; // флаг остановки writer
    bool flush_requested_ = false; // флаг запроса flush
    bool stopped_ = false; // признак завершённого stop()

    std::thread writer_; // фоновый поток записи

    std::unique_ptr<Statement> stmt_insert_topic_; // INSERT OR IGNORE INTO topics(name)
    std::unique_ptr<Statement> stmt_select_topic_; // SELECT id FROM topics WHERE name=?
    std::unique_ptr<Statement> stmt_insert_message_; // INSERT INTO messages(...)
    std::unique_ptr<Statement> stmt_ack_; // UPDATE messages SET acked_at=? WHERE id=?
    std::unique_ptr<Statement> stmt_inc_delivered_; // UPDATE messages SET delivered_count=delivered_count+1 WHERE id=?

    std::unordered_map<std::string, int64_t> topic_ids_; // кэш topic -> id (используется только writer-потоком)
};