#include "shm_service.hpp"
#include "multicast_ringbuffer.hpp"
#include "types.hpp"
#include <chrono>
#include <cstdlib>
#include <iostream>
#include <thread>
#include <signal.h>

using namespace mpmc;

constexpr const char* kShmName = "multicast_test_buffer";

int g_id = -1;
MulticastRingBuffer<ElementType>* g_rb = nullptr;

void cleanup(int) {
    if (g_rb && g_id != -1) {
        std::cout << "\nUnregistering consumer " << g_id << "...\n";
        g_rb->unregister_consumer(g_id);
    }
    exit(0);
}

int main(int argc, char* argv[]) {
    std::size_t count = 10000;
    if (argc > 1) {
        count = std::stoul(argv[1]);
    }

    signal(SIGINT, cleanup);
    signal(SIGTERM, cleanup);
    
    std::cout << "Multicast Consumer: Attaching to buffer...\n";
    
    try {
        auto [segment, rb] = ShmService::attach<MulticastRingBuffer<ElementType>>(kShmName);
        g_rb = rb;
        
        g_id = rb->register_consumer();
        if (g_id == -1) {
            std::cerr << "Multicast Consumer: Failed to register (buffer full)\n";
            return 1;
        }

        std::cout << "Multicast Consumer: Registered with ID " << g_id << ", capacity=" << rb->capacity() << "\n";
        std::cout << "Multicast Consumer: Consuming " << count << " items...\n";
        
        auto start = std::chrono::high_resolution_clock::now();
        std::uint64_t sum = 0;
        std::size_t received = 0;

        while (received < count) {
            ElementType value;
            if (rb->try_pop(g_id, value)) {
                sum += value;
                received++;
                if (received % 10000 == 0) {
                    std::cout << "Multicast Consumer [" << g_id << "]: Received " << received << "/" << count << "\r" << std::flush;
                }
            } else {
                std::this_thread::yield();
            }
        }
        
        auto end = std::chrono::high_resolution_clock::now();
        std::chrono::duration<double, std::milli> diff = end - start;
        
        std::cout << "\nMulticast Consumer [" << g_id << "]: Done!\n";
        std::cout << "Multicast Consumer [" << g_id << "]: Sum = " << sum << "\n";
        std::cout << "Multicast Consumer [" << g_id << "]: Time = " << diff.count() << " ms\n";
        std::cout << "Multicast Consumer [" << g_id << "]: Throughput = " << (count / (diff.count() / 1000.0)) / 1000000.0 << " M ops/sec\n";
        
        rb->unregister_consumer(g_id);
        g_id = -1;

    } catch (const std::exception& e) {
        std::cerr << "Multicast Consumer Error: " << e.what() << "\n";
        return 1;
    }
    
    return 0;
}
