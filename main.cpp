// main.cpp
#include <pthread.h>
#include <semaphore.h>
#include <unistd.h>   // getopt
#include <cstdlib>    // atoi

#include "dineseating.h"

int main(int argc, char *argv[]) {
    // Default values (symbolic, not magic)
    unsigned int totalRequests = DS_DEFAULT_PRODUCTION_LIMIT; // -s
    unsigned int sleepTX       = DS_DEFAULT_SLEEP_MS;         // -x
    unsigned int sleepRev9     = DS_DEFAULT_SLEEP_MS;         // -r
    unsigned int sleepGeneral  = DS_DEFAULT_SLEEP_MS;         // -g
    unsigned int sleepVIP      = DS_DEFAULT_SLEEP_MS;         // -v

    int opt;
    while ((opt = getopt(argc, argv, "s:x:r:g:v:")) != -1) {
        int value = atoi(optarg);
        if (value < 0) value = 0;

        switch (opt) {
            case 's':
                totalRequests = static_cast<unsigned int>(value);
                break;
            case 'x':
                sleepTX = static_cast<unsigned int>(value);
                break;
            case 'r':
                sleepRev9 = static_cast<unsigned int>(value);
                break;
            case 'g':
                sleepGeneral = static_cast<unsigned int>(value);
                break;
            case 'v':
                sleepVIP = static_cast<unsigned int>(value);
                break;
            default:
                // ignore unknown flags for this assignment
                break;
        }
    }

    // Barrier semaphore: signaled by consumer that handles last request
    sem_t doneSemaphore;
    sem_init(&doneSemaphore, 0, 0);

    // Create monitor with total production limit
    RequestQueueMonitor monitor(totalRequests);

    // Thread handles
    pthread_t producerThreads[RequestTypeN];
    pthread_t consumerThreads[ConsumerTypeN];

    // Arguments
    ProducerArgs prodArgs[RequestTypeN];
    ConsumerArgs consArgs[ConsumerTypeN];

    // Producers (greeter robots)
    // Requirement: create general table producer before VIP producer
    prodArgs[GeneralTable].monitor = &monitor;
    prodArgs[GeneralTable].type    = GeneralTable;
    prodArgs[GeneralTable].sleepMs = sleepGeneral;

    prodArgs[VIPRoom].monitor = &monitor;
    prodArgs[VIPRoom].type    = VIPRoom;
    prodArgs[VIPRoom].sleepMs = sleepVIP;

    // Consumers (concierge robots)
    // Requirement: create T-X consumer before Rev-9 consumer
    consArgs[TX].monitor        = &monitor;
    consArgs[TX].consumer       = TX;
    consArgs[TX].sleepMs        = sleepTX;
    consArgs[TX].doneSemaphore  = &doneSemaphore;

    consArgs[Rev9].monitor         = &monitor;
    consArgs[Rev9].consumer        = Rev9;
    consArgs[Rev9].sleepMs         = sleepRev9;
    consArgs[Rev9].doneSemaphore   = &doneSemaphore;

    // Create threads (all from main)
    pthread_create(&producerThreads[GeneralTable], nullptr, producerThread,
                   &prodArgs[GeneralTable]);
    pthread_create(&producerThreads[VIPRoom], nullptr, producerThread,
                   &prodArgs[VIPRoom]);

    pthread_create(&consumerThreads[TX], nullptr, consumerThread,
                   &consArgs[TX]);
    pthread_create(&consumerThreads[Rev9], nullptr, consumerThread,
                   &consArgs[Rev9]);

    // Wait for producers to finish (they stop at the production limit)
    for (int t = 0; t < RequestTypeN; ++t) {
        pthread_join(producerThreads[t], nullptr);
    }

    // Wait until the last request has been consumed
    sem_wait(&doneSemaphore);

    // Consumers should eventually exit; join them
    for (int c = 0; c < ConsumerTypeN; ++c) {
        pthread_join(consumerThreads[c], nullptr);
    }

    // Gather statistics and print production history
    unsigned int produced[RequestTypeN];
    unsigned int consumed[ConsumerTypeN][RequestTypeN];
    unsigned int *consumedPtrs[ConsumerTypeN];

    monitor.getProductionStats(produced, consumed);

    for (int c = 0; c < ConsumerTypeN; ++c) {
        consumedPtrs[c] = consumed[c];
    }

    output_production_history(produced, consumedPtrs);

    sem_destroy(&doneSemaphore);

    return 0;
}
