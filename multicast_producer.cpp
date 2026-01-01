#include "shm_service.hpp"
#include "multicast_ringbuffer.hpp"
#include "types.hpp"
#include <chrono>
#include <cstdlib>
#include <iostream>
#include <thread>

using namespace mpmc;

constexpr const char* kShmName = "multicast_test_buffer";

int main(int argc, char* argv[]) {
    std::size_t count = 10000;
    if (argc > 1) {
        count = std::stoul(argv[1]);
    }
    
    std::cout << "Multicast Producer: Attaching to buffer...\n";
    
    try {
        auto [segment, rb] = ShmService::attach<MulticastRingBuffer<ElementType>>(kShmName);
        
        std::cout << "Multicast Producer: Attached, capacity=" << rb->capacity() << "\n";
        std::cout << "Multicast Producer: Producing " << count << " items...\n";
        
        auto start = std::chrono::high_resolution_clock::now();
        std::uint64_t sum = 0;

        for (std::uint64_t i = 1; i <= count; ++i) {
            // Producer will block or return false if ANY consumer is too slow
            while (!rb->try_push(i)) {
                std::this_thread::yield();
            }
            sum += i;
            if (i % 10000 == 0) {
                std::cout << "Multicast Producer: Sent " << i << "/" << count << "\r" << std::flush;
            }
        }
        
        auto end = std::chrono::high_resolution_clock::now();
        std::chrono::duration<double, std::milli> diff = end - start;
        
        std::cout << "\nMulticast Producer: Done!\n";
        std::cout << "Multicast Producer: Sum = " << sum << "\n";
        std::cout << "Multicast Producer: Time = " << diff.count() << " ms\n";
        std::cout << "Multicast Producer: Throughput = " << (count / (diff.count() / 1000.0)) / 1000000.0 << " M ops/sec\n";
        
    } catch (const std::exception& e) {
        std::cerr << "Multicast Producer Error: " << e.what() << "\n";
        return 1;
    }
    
    return 0;
}
