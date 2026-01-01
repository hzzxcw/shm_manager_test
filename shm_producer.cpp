#include "shm_service.hpp"
#include "shared_ringbuffer.hpp"
#include "types.hpp"
#include <chrono>
#include <cstdlib>
#include <iostream>
#include <thread>

using namespace mpmc;

constexpr const char* kShmName = "mpmc_test_buffer";
constexpr std::size_t kCapacity = 1024;

int main(int argc, char* argv[]) {
    std::size_t count = 10000;
    if (argc > 1) {
        count = std::stoul(argv[1]);
    }
    
    std::cout << "Producer: Attaching to shared ring buffer...\n";
    
    // Use ShmService to attach. It returns a segment management object and the pointer.
    auto [segment, rb] = ShmService::attach<SharedRingBuffer<ElementType>>(kShmName);
    
    std::cout << "Producer: Attached, capacity=" << rb->capacity() << "\n";
    std::cout << "Producer: Producing " << count << " items...\n";
    std::cout << "Producer: Start consumer in another terminal:\n";
    std::cout << "          ./shm_consumer " << count << "\n\n";
    
    // Wait for consumer to attach
    std::this_thread::sleep_for(std::chrono::seconds(2));
    
    auto start = std::chrono::high_resolution_clock::now();
    
    std::uint64_t sum = 0;
    for (std::uint64_t i = 1; i <= count; ++i) {
        while (!rb->try_push(i)) {
            std::this_thread::yield();
        }
        sum += i;
        
        if (i % (count / 10) == 0) {
            std::cout << "Producer: Sent " << i << "/" << count << "\n";
        }
    }
    
    auto end = std::chrono::high_resolution_clock::now();
    double elapsed = std::chrono::duration<double>(end - start).count();
    
    std::cout << "\nProducer: Done!\n";
    std::cout << "Producer: Sum = " << sum << "\n";
    std::cout << "Producer: Time = " << elapsed * 1000 << " ms\n";
    std::cout << "Producer: Throughput = " << count / elapsed / 1e6 << " M ops/sec\n";
    
    // Keep alive for consumer to finish
    std::cout << "\nProducer: Waiting for consumer to finish (5 seconds)...\n";
    std::this_thread::sleep_for(std::chrono::seconds(5));
    
    // We don't need to explicitly clean up here if we want the segment to persist,
    // or we can use ShmService::remove(kShmName) if we want to destroy it.
    std::cout << "Producer: Finished producing.\n";
    
    return 0;
}
