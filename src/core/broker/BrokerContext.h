#pragma once

// BrokerContext — набор зависимостей ConnectionHandler'а.
// Один struct вместо растущего списка параметров.
//
// Все поля nullable: в юнит-тестах ConnectionHandler работает
// в изоляции (всё nullptr), в проде — все заполнены BrokerServer'ом.

#include <cstdint>

class PersistenceManager;
class MessageQueue;
class PendingBuffer;
class DeliveryTracker;

struct BrokerContext {
    PersistenceManager* pm      = nullptr;  // persist message/ack
    MessageQueue*       mq      = nullptr;  // push PUBLISH (production)
    PendingBuffer*      pb      = nullptr;  // recovered pending на SUBSCRIBE
    DeliveryTracker*    tracker = nullptr;  // retry tracking
};
