// MessageQueue (.h) — ограниченная очередь сообщений брокера.
//
// Назначение: специализирует шаблон BoundedQueue для типа PendingMessage,
// реализуя буфер между приёмом публикаций и их асинхронной обработкой с backpressure.
//
// Особенности реализации (.h): оформлен как класс-наследник (а не using-alias),
// чтобы допускать предварительное объявление (forward declaration) в заголовках;
// конструктор базового класса наследуется через using.

#pragma once

#include "core/concurrency/BoundedQueue.h"
#include "core/storage/PersistenceManager.h"

class MessageQueue : public BoundedQueue<PendingMessage> { // очередь сообщений с ограничением ёмкости и блокировкой при переполнении
public:
    using BoundedQueue<PendingMessage>::BoundedQueue; // наследует конструктор базового класса (принимает capacity)
};