// monitor_producer.cpp
#include <queue>
#include <cstdlib>

#include "dineseating.h"

// Internal representation of a request
struct Request {
    RequestType  type;
    unsigned int id;
};

// Implementation struct hidden behind RequestQueueMonitor
struct RequestQueueMonitor::Impl {
    std::queue<Request> requestQueue;

    pthread_mutex_t mutex;
    pthread_cond_t  notEmpty;   // "unconsumed"
    pthread_cond_t  notFull;    // "availableSlots"

    unsigned int productionLimit;   // -s N
    unsigned int totalProduced;     // across both types
    unsigned int totalConsumed;     // across both consumers

    unsigned int produced[RequestTypeN];                  // per RequestType
    unsigned int inRequestQueue[RequestTypeN];            // per RequestType
    unsigned int consumed[ConsumerTypeN][RequestTypeN];   // per consumer/type

    Impl(unsigned int limit)
        : productionLimit(limit),
          totalProduced(0U),
          totalConsumed(0U)
    {
        pthread_mutex_init(&mutex, nullptr);
        pthread_cond_init(&notEmpty, nullptr);
        pthread_cond_init(&notFull, nullptr);

        for (int t = 0; t < RequestTypeN; ++t) {
            produced[t]       = 0U;
            inRequestQueue[t] = 0U;
        }
        for (int c = 0; c < ConsumerTypeN; ++c) {
            for (int t = 0; t < RequestTypeN; ++t) {
                consumed[c][t] = 0U;
            }
        }
    }

    ~Impl() {
        pthread_mutex_destroy(&mutex);
        pthread_cond_destroy(&notEmpty);
        pthread_cond_destroy(&notFull);
    }
};

// ----- RequestQueueMonitor public methods -----

RequestQueueMonitor::RequestQueueMonitor(unsigned int productionLimit)
    : impl_(new Impl(productionLimit)) {}

RequestQueueMonitor::~RequestQueueMonitor() {
    delete impl_;
}

bool RequestQueueMonitor::produce(RequestType type) {
    Impl &d = *impl_;

    pthread_mutex_lock(&d.mutex);

    // Wait until there is room AND production limit not reached
    while (true) {
        if (d.totalProduced >= d.productionLimit) {
            pthread_mutex_unlock(&d.mutex);
            return false; // stop producing
        }

        bool queueHasSpace = (d.requestQueue.size() < DS_MAX_QUEUE_SIZE);
        bool vipHasSpace   = !(type == VIPRoom &&
                               d.inRequestQueue[VIPRoom] >= DS_MAX_VIP_IN_QUEUE);

        if (queueHasSpace && vipHasSpace) {
            break; // can produce now
        }

        // Wait for a consumer to free space
        pthread_cond_wait(&d.notFull, &d.mutex);
    }

    // Insert new request
    Request req;
    req.type = type;
    req.id   = d.totalProduced + 1U;

    d.requestQueue.push(req);

    ++d.produced[type];
    ++d.inRequestQueue[type];
    ++d.totalProduced;

    // Log inside critical section
    output_request_added(type, d.produced, d.inRequestQueue);

    // Wake a consumer, if any
    pthread_cond_signal(&d.notEmpty);

    pthread_mutex_unlock(&d.mutex);
    return true;
}

bool RequestQueueMonitor::consume(ConsumerType consumer,
                                  RequestType &typeOut,
                                  bool &isLastOut)
{
    Impl &d = *impl_;

    pthread_mutex_lock(&d.mutex);

    while (d.requestQueue.empty()) {
        // If nothing left and production finished, exit
        if (d.totalProduced >= d.productionLimit && d.requestQueue.empty()) {
            pthread_mutex_unlock(&d.mutex);
            return false;
        }

        pthread_cond_wait(&d.notEmpty, &d.mutex);
    }

    // There is at least one request
    Request req = d.requestQueue.front();
    d.requestQueue.pop();

    typeOut = req.type;

    --d.inRequestQueue[req.type];
    ++d.consumed[consumer][req.type];
    ++d.totalConsumed;

    // Log inside critical section
    output_request_removed(consumer,
                           req.type,
                           d.consumed[consumer],
                           d.inRequestQueue);

    // Removing always frees space
    pthread_cond_signal(&d.notFull);

    isLastOut = (d.totalConsumed == d.productionLimit);

    pthread_mutex_unlock(&d.mutex);
    return true;
}

void RequestQueueMonitor::getProductionStats(
        unsigned int outProduced[RequestTypeN],
        unsigned int outConsumed[ConsumerTypeN][RequestTypeN])
{
    Impl &d = *impl_;
    pthread_mutex_lock(&d.mutex);

    for (int t = 0; t < RequestTypeN; ++t) {
        outProduced[t] = d.produced[t];
    }
    for (int c = 0; c < ConsumerTypeN; ++c) {
        for (int t = 0; t < RequestTypeN; ++t) {
            outConsumed[c][t] = d.consumed[c][t];
        }
    }

    pthread_mutex_unlock(&d.mutex);
}

// ----- Producer thread -----

void *producerThread(void *arg) {
    ProducerArgs *p = static_cast<ProducerArgs*>(arg);

    while (true) {
        bool ok = p->monitor->produce(p->type);
        if (!ok) {
            break;  // production limit reached
        }

        // Simulate production time OUTSIDE the critical section
        sleep_ms(p->sleepMs);
    }

    return nullptr;
}
