// ConnectionHandler (.h) — обработчик сессии одного клиента.
//
// Назначение: объявляет класс, обслуживающий одно TCP-подключение: читает кадры,
// разбирает команды протокола, вызывает бизнес-логику и отправляет ответы клиенту.
//
// Особенности реализации (.h): состояние соединения вынесено в SharedState,
// которым владеет std::shared_ptr, а лямбды в реестре подписок получают
// std::weak_ptr (защита от use-after-free); мьютекс send_mtx сериализует запись
// в сокет; копирование класса запрещено, так как он владеет уникальной сессией.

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

class ConnectionHandler { // обслуживает жизненный цикл одного клиента
public:
    ConnectionHandler(Socket client, TopicRegistry& registry, BrokerContext ctx, uint64_t client_id); // конструктор сессии: забирает сокет и сохраняет зависимости
    ~ConnectionHandler(); // деструктор: гарантированно снимает все подписки клиента

    ConnectionHandler(const ConnectionHandler&) = delete; // запрет копирования (владеет уникальной сессией и сокетом)
    ConnectionHandler& operator=(const ConnectionHandler&) = delete; // запрет присваивания

    void run(); // блокирующий цикл чтения команд и отправки ответов до обрыва/дисконнекта

private:
    struct SharedState { // общее состояние для безопасного доступа из фоновых лямбд рассылки
        SharedState(Socket s, uint64_t id) : client(std::move(s)), client_id(id) {} // инициализирует сокет и ID
        std::mutex send_mtx; // сериализует запись в сокет из разных потоков
        Socket client; // владение клиентским сокетом (RAII)
        uint64_t client_id; // уникальный идентификатор клиента
        std::atomic<bool> closed{false}; // флаг закрытия соединения (потокобезопасный)
    };

    void send_raw(std::string_view msg); // потокобезопасная отправка кадра клиенту
    void handle_command(const Command& cmd); // диспетчеризация разобранной команды
    bool make_subscriber_and_subscribe(const std::string& topic); // создаёт Subscriber и регистрирует подписку в реестре

    std::shared_ptr<SharedState> state_; // владение общим состоянием сессии (для weak_ptr в реестре)
    TopicRegistry& registry_; // ссылка на реестр подписок
    BrokerContext ctx_; // набор указателей на подсистемы (DI)
    uint64_t client_id_; // ID текущего клиента
};