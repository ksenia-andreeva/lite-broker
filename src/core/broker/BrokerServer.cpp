// BrokerServer (.h/.cpp) — верхнеуровневый координатор подсистем брокера.
//
// Назначение: владеет БД, фоновым писателем, очередью сообщений, буфером recovery,
// трекером доставки, реестром подписок и TcpServer; запускает фоновые потоки
// (dispatcher, retry) и выполняет восстановление неподтверждённых сообщений при старте.
//
// Особенности реализации (.cpp): зависимости передаются через BrokerContext;
// stop() идемпотентен (atomic compare_exchange) и закрывает очередь до остановки пула
// для предотвращения дедлока на push(); retry-поток синхронизирован через mutex + CV.

#include "core/broker/BrokerServer.h"
#include "core/broker/BrokerContext.h"
#include "core/broker/ConnectionHandler.h"
#include "core/broker/Protocol.h"
#include "core/util/Logger.h"
#include <algorithm>
#include <stdexcept>

BrokerServer::BrokerServer(const Config& cfg) : cfg_(cfg), db_(cfg_.db_path) // конструктор: инициализация подсистем по порядку полей
    , pm_(db_, cfg_.batch_interval_ms, cfg_.batch_size), message_queue_(static_cast<size_t>(cfg_.queue_capacity)) { // writer с параметрами батчинга и ограниченная очередь
    if (cfg_.queue_capacity < 1) throw std::invalid_argument("queue_capacity must be >= 1"); // проверка валидности ёмкости очереди

    BrokerContext ctx{&pm_, &message_queue_, &pending_buffer_, &tracker_}; // контекст зависимостей для обработчиков

    server_ = std::make_unique<TcpServer>( // сетевой сервер: acceptor и пул воркеров
        "0.0.0.0", cfg_.port, cfg_.pool_size,
        [this, ctx](Socket client) { // колбэк на новое TCP-подключение
            uint64_t id = next_client_id_.fetch_add(1); // атомарно выдаёт уникальный ID клиента
            ConnectionHandler handler(std::move(client), registry_, ctx, id); // обработчик сессии забирает владение сокетом
            handler.run(); // блокирующий цикл обслуживания клиента
        });
    LOG_INFO("broker", "BrokerServer constructed on port " << server_->port()); // логирует фактический порт (важно при port=0)
}

BrokerServer::~BrokerServer() { stop(); } // деструктор гарантирует остановку и join всех потоков

void BrokerServer::start() { // запуск брокера
    if (dispatcher_thread_.joinable()) return; // защита от повторного запуска
    pm_.start(); // запуск фонового потока записи в БД
    auto pending = pm_.recover(); // чтение неподтверждённых сообщений (acked_at IS NULL)
    for (auto& p : pending) pending_buffer_.add(p); // загрузка восстановленных сообщений в буфер для SUBSCRIBE
    if (!pending.empty()) {
        LOG_INFO("broker", "recovered " << pending.size() << " pending messages"); // логирует число восстановленных
    }
    dispatcher_thread_ = std::thread([this] { dispatcher_loop(); }); // запуск потока рассылки и записи
    retry_thread_ = std::thread([this] { retry_loop(); }); // запуск потока повторной доставки
    server_->start(); // запуск acceptor-потока и приёма соединений
    LOG_INFO("broker", "BrokerServer started"); // логирует успешный старт
}

void BrokerServer::stop() { // плавная остановка всех подсистем
    bool expected = false;

    if (!stopped_.compare_exchange_strong(expected, true)) return; // идемпотентность: тело выполнится один раз
    message_queue_.close(); // 1) закрывает очередь: будит потоки на push() и даёт диспетчеру дочитать остатки
    if (server_) server_->stop(); // 2) останавливает acceptor и пул потоков
    if (dispatcher_thread_.joinable()) dispatcher_thread_.join(); // дожидается завершения диспетчера

    { std::lock_guard<std::mutex> lk(retry_mtx_); retry_stop_ = true; } // выставляет флаг остановки retry-потока под мьютексом
    retry_cv_.notify_all(); // будит retry_loop из wait_for
    if (retry_thread_.joinable()) retry_thread_.join(); // дожидается завершения retry-потока

    pm_.stop(); // 3) флашит хвост батча в SQLite и останавливает writer
    LOG_INFO("broker", "BrokerServer stopped"); // логирует завершение остановки
}

uint16_t BrokerServer::port() const { return server_ ? server_->port() : 0; } // возвращает реальный порт прослушивания

void BrokerServer::dispatcher_loop() { // фоновый цикл обработки входящих публикаций
    while (true) {
        std::optional<PendingMessage> msg;
        try { msg = message_queue_.pop(); } // блокирующее извлечение сообщения из очереди
        catch (const std::runtime_error&) { break; } // очередь закрыта и пуста — штатный выход
        try {
            std::string formatted = format_message(msg->id, msg->topic, msg->payload,msg->reply_to, msg->correlation_id); // формирует кадр MESSAGE
            registry_.broadcast(msg->topic, formatted); // рассылает подписчикам топика
            pm_.enqueue_message(msg->id, msg->topic, msg->payload, msg->reply_to, msg->correlation_id); // ставит запись сообщения в БД
            tracker_.track(msg->id, msg->topic, msg->payload, msg->reply_to, msg->correlation_id); // регистрирует для контроля ACK/retry
        } catch (const std::exception& e) {
            LOG_ERROR("dispatcher", "failed: " << e.what()); // логирует ошибку и продолжает работу
        }
    }
    LOG_INFO("broker", "dispatcher loop exited"); // фиксирует штатный выход диспетчера
}

void BrokerServer::retry_loop() { // фоновый цикл повторной доставки по таймауту ACK
    if (cfg_.ack_timeout_ms <= 0) {
        LOG_INFO("retry", "ack_timeout_ms <= 0, retry disabled"); // retry отключён в конфиге
        return;
    }
    const int poll_ms = std::max(10, cfg_.ack_timeout_ms / 4); // период опроса: четверть таймаута, минимум 10 мс
    while (true) {
        {
            std::unique_lock<std::mutex> lk(retry_mtx_);
            retry_cv_.wait_for(lk, std::chrono::milliseconds(poll_ms), [this] { return retry_stop_; }); // сон до таймаута или флага остановки
            if (retry_stop_) break; // штатный выход по флагу
        }
        auto expired = tracker_.scan_expired(cfg_.ack_timeout_ms); // находит просроченные без ACK и инкрементит попытки
        for (const auto& e : expired) {
            std::string msg = format_message(e.id, e.topic, e.payload, e.reply_to, e.correlation_id); // кадр для повторной отправки
            size_t n = registry_.broadcast(e.topic, msg); // повторная рассылка активным подписчикам
            pm_.enqueue_delivered(e.id); // ставит инкремент delivered_count в очередь БД
            LOG_WARN("retry", "redelivered id=" << e.id << " attempt=" << e.delivered_count << " to " << n); // логирует повторную доставку
        }
    }
    LOG_INFO("broker", "retry loop exited"); // фиксирует штатный выход retry-потока
}