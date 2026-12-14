// BrokerServer (.h) — верхнеуровневый координатор подсистем брокера.
//
// Назначение: объявляет класс-сборщик, который владеет БД, фоновым писателем,
// очередью сообщений, буфером recovery, трекером доставки, реестром подписок
// и сетевым сервером, а также управляет фоновыми потоками (dispatcher, retry).
//
// Особенности реализации (.h): порядок объявления полей задаёт порядок их
// уничтожения (message_queue_ и pending_buffer_ объявлены до потоков, чтобы
// избежать обращения к разрушенным объектам при выходе); используется unique_ptr
// для TcpServer и atomic-флаги для потокобезопасного управления жизненным циклом.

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

class BrokerServer { // главный класс брокера: собирает и связывает подсистемы
public:
    explicit BrokerServer(const Config& cfg); // конструктор: создаёт подсистемы и TcpServer, может бросить исключение
    ~BrokerServer(); // деструктор: вызывает stop() для корректного завершения потоков

    BrokerServer(const BrokerServer&) = delete; // запрет копирования (владеет потоками и уникальными ресурсами)
    BrokerServer& operator=(const BrokerServer&) = delete; // запрет присваивания

    void start(); // запускает recovery, фоновые потоки и сетевой сервер (идемпотентно)
    void stop(); // плавно останавливает все компоненты в безопасном порядке (идемпотентно)
    uint16_t port() const; // возвращает фактический порт прослушивания (актуально при port=0)

private:
    void dispatcher_loop(); // поток: забирает сообщения из очереди, рассылает подписчикам и ставит на запись в БД
    void retry_loop(); // поток: проверяет таймауты ACK и переотправляет неподтверждённые сообщения

    Config cfg_; // копия конфигурации брокера
    Database db_; // соединение с SQLite и схема БД
    PersistenceManager pm_; // фоновый поток пакетной записи в БД и recovery
    MessageQueue message_queue_; // ограниченная очередь входящих публикаций (backpressure)
    PendingBuffer pending_buffer_; // in-memory буфер восстановленных неподтверждённых сообщений
    DeliveryTracker tracker_; // реестр доставленных, но не подтверждённых сообщений (для retry)
    TopicRegistry registry_; // потокобезопасный реестр подписок по топикам
    std::unique_ptr<TcpServer> server_; // сетевой сервер (acceptor + пул потоков); указатель для поздней инициализации в конструкторе

    std::thread dispatcher_thread_; // поток рассылки и постановки на запись
    std::thread retry_thread_; // поток повторной доставки по таймауту
    std::mutex retry_mtx_; // мьютекс для синхронизации ожидания/остановки retry-потока
    std::condition_variable retry_cv_; // условная переменная для сна retry-потока с таймаутом
    bool retry_stop_ = false; // флаг остановки retry-потока (защищён retry_mtx_)

    std::atomic<bool> stopped_{false}; // флаг идемпотентной остановки сервера
    std::atomic<uint64_t> next_client_id_{1}; // атомарный счётчик уникальных ID подключающихся клиентов
};