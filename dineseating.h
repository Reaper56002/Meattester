// dineseating.h
#ifndef DINESEATING_H
#define DINESEATING_H

#include <pthread.h>
#include <semaphore.h>
#include <unistd.h>   // usleep

#include "log.h"      // also includes seating.h

// ----- Named constants (no magic numbers) -----

// Maximum total seating requests allowed in the queue at any time
#define DS_MAX_QUEUE_SIZE          20U

// Maximum VIP requests allowed in the queue at any time
#define DS_MAX_VIP_IN_QUEUE        6U

// Default total number of requests to produce if -s is not given
#define DS_DEFAULT_PRODUCTION_LIMIT 110U

// Default sleep time (ms) when no timing option is given
#define DS_DEFAULT_SLEEP_MS        0U


// Small helper for sleeping in milliseconds (outside critical sections).
inline void sleep_ms(unsigned int ms) {
    if (ms > 0U) {
        usleep(ms * 1000U);  // convert ms to microseconds
    }
}

// Forward declaration
class RequestQueueMonitor;

// Arguments passed to producer / consumer threads
struct ProducerArgs {
    RequestQueueMonitor *monitor;
    RequestType          type;     // GeneralTable or VIPRoom
    unsigned int         sleepMs;  // per-request sleep time (ms)
};

struct ConsumerArgs {
    RequestQueueMonitor *monitor;
    ConsumerType         consumer;       // TX or Rev9
    unsigned int         sleepMs;        // per-request sleep time (ms)
    sem_t               *doneSemaphore;  // barrier semaphore, signaled on last request
};

// Monitor class interface
class RequestQueueMonitor {
public:
    explicit RequestQueueMonitor(unsigned int productionLimit);
    ~RequestQueueMonitor();

    // Producer entry: returns false if global production limit is reached.
    bool produce(RequestType type);

    // Consumer entry:
    //  - returns false if production finished AND queue empty (time to exit)
    //  - returns true if an item was consumed; typeOut set; isLastOut true
    //    if this was the last request overall.
    bool consume(ConsumerType consumer,
                 RequestType &typeOut,
                 bool &isLastOut);

    // Copy counters for final report
    void getProductionStats(unsigned int outProduced[RequestTypeN],
                            unsigned int outConsumed[ConsumerTypeN][RequestTypeN]);

private:
    // non-copyable
    RequestQueueMonitor(const RequestQueueMonitor &) = delete;
    RequestQueueMonitor &operator=(const RequestQueueMonitor &) = delete;

    // internal fields – defined in monitor_producer.cpp
    struct Impl;
    Impl *impl_;
};

// Thread functions
void *producerThread(void *arg);
void *consumerThread(void *arg);

#endif // DINESEATING_H
