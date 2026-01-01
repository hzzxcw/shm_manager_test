#include "shared_ringbuffer.hpp"
#include <iostream>
#include <thread>
#include <vector>
#include <atomic>

using namespace mpmc;

constexpr const char* kShmName = "/mpmc_test_shared";

int main() {
    std::cout << "Shared RingBuffer Test (same process, simulates IPC)\n";
    std::cout << std::string(50, '=') << "\n\n";
    
    // Cleanup any existing
    SharedRingBuffer<std::uint64_t>::destroy(kShmName, nullptr);
    
    // Create
    constexpr std::size_t kCapacity = 1024;
    constexpr std::size_t kCount = 100000;
    constexpr int kProducers = 2;
    constexpr int kConsumers = 2;
    
    auto* rb = SharedRingBuffer<std::uint64_t>::create(kShmName, kCapacity);
    if (!rb) {
        std::cerr << "Failed to create shared buffer: " << std::strerror(errno) << "\n";
        return 1;
    }
    
    std::cout << "Created buffer, capacity=" << rb->capacity() << "\n";
    
    // Simulate attaching (like another process would)
    auto* rb_attached = SharedRingBuffer<std::uint64_t>::attach(kShmName);
    if (!rb_attached) {
        std::cerr << "Failed to attach to shared buffer: " << std::strerror(errno) << "\n";
        SharedRingBuffer<std::uint64_t>::destroy(kShmName, rb);
        return 1;
    }
    
    std::cout << "Attached to buffer successfully\n\n";
    
    std::atomic<std::uint64_t> push_sum{0};
    std::atomic<std::uint64_t> pop_sum{0};
    std::atomic<std::uint64_t> pop_count{0};
    std::atomic<bool> done{false};
    
    // Producers use original handle
    std::vector<std::thread> producers;
    for (int p = 0; p < kProducers; ++p) {
        producers.emplace_back([&, p]() {
            std::uint64_t local_sum = 0;
            std::size_t per_producer = kCount / kProducers;
            for (std::size_t i = 0; i < per_producer; ++i) {
                std::uint64_t val = p * per_producer + i + 1;
                while (!rb->try_push(val)) {
                    std::this_thread::yield();
                }
                local_sum += val;
            }
            push_sum.fetch_add(local_sum, std::memory_order_relaxed);
        });
    }
    
    // Consumers use attached handle (simulates different process)
    std::vector<std::thread> consumers;
    for (int c = 0; c < kConsumers; ++c) {
        consumers.emplace_back([&]() {
            std::uint64_t local_sum = 0;
            while (!done.load(std::memory_order_acquire) ||
                   pop_count.load(std::memory_order_relaxed) < kCount) {
                std::uint64_t val;
                if (rb_attached->try_pop(val)) {
                    local_sum += val;
                    pop_count.fetch_add(1, std::memory_order_relaxed);
                } else {
                    std::this_thread::yield();
                }
            }
            pop_sum.fetch_add(local_sum, std::memory_order_relaxed);
        });
    }
    
    for (auto& t : producers) t.join();
    done.store(true, std::memory_order_release);
    for (auto& t : consumers) t.join();
    
    std::cout << "[TEST] Producers pushed " << kCount << " items\n";
    std::cout << "[TEST] Consumers popped " << pop_count.load() << " items\n";
    std::cout << "[TEST] Push sum = " << push_sum.load() << "\n";
    std::cout << "[TEST] Pop sum  = " << pop_sum.load() << "\n";
    
    bool passed = (pop_count.load() == kCount && push_sum.load() == pop_sum.load());
    std::cout << "\n" << (passed ? "✓ PASSED" : "✗ FAILED") << "\n";
    
    // Cleanup
    SharedRingBuffer<std::uint64_t>::detach(rb_attached);
    SharedRingBuffer<std::uint64_t>::destroy(kShmName, rb);
    
    return passed ? 0 : 1;
}
