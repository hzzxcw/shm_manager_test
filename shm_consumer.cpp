#include "shm_service.hpp"
#include "shared_ringbuffer.hpp"
#include "types.hpp"
#include <chrono>
#include <cstdlib>
#include <iostream>
#include <thread>

using namespace mpmc;

constexpr const char* kShmName = "mpmc_test_buffer";

int main(int argc, char* argv[]) {
    std::size_t count = 10000;
    if (argc > 1) {
        count = std::stoul(argv[1]);
    }
    
    std::cout << "Consumer: Attaching to shared ring buffer...\n";
    
    auto [segment, rb] = ShmService::attach<SharedRingBuffer<ElementType>>(kShmName);
    
    std::cout << "Consumer: Attached, capacity=" << rb->capacity() << "\n";
    std::cout << "Consumer: Consuming " << count << " items...\n\n";
    
    auto start = std::chrono::high_resolution_clock::now();
    
    std::uint64_t sum = 0;
    std::uint64_t received = 0;
    
    while (received < count) {
        std::uint64_t value;
        if (rb->try_pop(value)) {
            sum += value;
            ++received;
            
            if (received % (count / 10) == 0) {
                std::cout << "Consumer: Received " << received << "/" << count << "\n";
            }
        } else {
            std::this_thread::yield();
        }
    }
    
    auto end = std::chrono::high_resolution_clock::now();
    double elapsed = std::chrono::duration<double>(end - start).count();
    
    std::cout << "\nConsumer: Done!\n";
    std::cout << "Consumer: Sum = " << sum << "\n";
    std::cout << "Consumer: Time = " << elapsed * 1000 << " ms\n";
    std::cout << "Consumer: Throughput = " << count / elapsed / 1e6 << " M ops/sec\n";
    
    return 0;
}
