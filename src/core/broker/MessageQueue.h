#pragma once

// MessageQueue — ограниченная очередь сообщений с backpressure.
// Класс (не alias), чтобы можно было forward-декларировать в заголовках.

#include "core/concurrency/BoundedQueue.h"
#include "core/storage/PersistenceManager.h"

class MessageQueue : public BoundedQueue<PendingMessage> {
public:
    using BoundedQueue<PendingMessage>::BoundedQueue;  // наследует конструктор
};
