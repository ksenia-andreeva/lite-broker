// BrokerContext (.h) — контейнер зависимостей для ConnectionHandler (внедрение зависимостей).
//
// Назначение: объединяет указатели на подсистемы брокера в одну структуру,
// заменяя растущий список параметров конструктора; в юнит-тестах поля равны nullptr.
//
// Особенности реализации (.h): агрегатная структура с дефолтной инициализацией nullptr;
// используются предварительные объявления классов вместо включения заголовков
// для снижения связности и ускорения компиляции.

#pragma once

#include <cstdint>

class PersistenceManager; 
class MessageQueue; 
class PendingBuffer; 
class DeliveryTracker; 

struct BrokerContext { // структура зависимостей обработчика клиента
    PersistenceManager* pm = nullptr; // указатель на менеджер персистентности (запись сообщений и ACK)
    MessageQueue* mq = nullptr; // указатель на очередь сообщений (постановка PUBLISH в рабочем режиме)
    PendingBuffer* pb = nullptr; // указатель на буфер восстановленных сообщений (доставка при SUBSCRIBE)
    DeliveryTracker* tracker = nullptr; // указатель на трекер доставки (учёт ACK и повторных отправок)
};