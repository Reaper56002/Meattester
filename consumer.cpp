// consumer.cpp
#include "dineseating.h"

// Consumer thread function
void *consumerThread(void *arg) {
    ConsumerArgs *c = static_cast<ConsumerArgs*>(arg);

    while (true) {
        RequestType type;
        bool isLast = false;

        bool ok = c->monitor->consume(c->consumer, type, isLast);
        if (!ok) {
            break;  // production finished and queue empty
        }

        // Simulate consumption time OUTSIDE the critical section
        sleep_ms(c->sleepMs);

        if (isLast && c->doneSemaphore != nullptr) {
            // Signal main that the last request has been processed
            sem_post(c->doneSemaphore);
        }
    }

    return nullptr;
}
