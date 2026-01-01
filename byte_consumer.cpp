#include "shm_service.hpp"
#include "multicast_byte_ringbuffer.hpp"
#include <iostream>
#include <vector>
#include <chrono>
#include <thread>
#include <signal.h>

using namespace mpmc;

namespace {
    volatile sig_atomic_t g_keep_running = 1;
    void signal_handler(int) { g_keep_running = 0; }
}

int main(int argc, char* argv[]) {
    if (argc < 2) {
        std::cout << "Usage: " << argv[0] << " <expected_count> [shm_name]\n";
        return 1;
    }

    std::size_t expected_count = std::stoul(argv[1]);
    std::string name = (argc > 2) ? argv[2] : "multicast_byte_buffer";

    signal(SIGINT, signal_handler);
    signal(SIGTERM, signal_handler);

    try {
        auto [segment, rb] = ShmService::attach<MulticastByteRingBuffer<>>(name);
        int id = rb->register_consumer();
        if (id < 0) {
            std::cerr << "Failed to register consumer\n";
            return 1;
        }

        std::cout << "Byte Consumer: Registered with ID " << id << ", capacity=" << rb->capacity() << "\n";
        std::cout << "Consuming " << expected_count << " messages...\n";

        std::uint64_t received = 0;
        std::size_t total_bytes = 0;
        std::uint8_t buffer[2048];
        uint32_t type = 0;

        auto start = std::chrono::high_resolution_clock::now();

        while (received < expected_count && g_keep_running) {
            std::size_t n = rb->try_pop(id, buffer, sizeof(buffer), type);
            if (n > 0) {
                // Verify first 8 bytes (sequence number)
                std::uint64_t seq;
                std::memcpy(&seq, buffer, sizeof(seq));
                
                if (seq != received) {
                    std::cerr << "\n[!] Sequence mismatch! Expected " << received << ", got " << seq << "\n";
                    // In a real app we might want to resync, here we just count it.
                }

                total_bytes += n;
                received++;

                if (received % 10000 == 0) {
                    std::cout << "Received " << received << " messages...\r" << std::flush;
                }
            } else {
                std::this_thread::yield();
            }
        }

        auto end = std::chrono::high_resolution_clock::now();
        std::chrono::duration<double> diff = end - start;

        std::cout << "\nByte Consumer [" << id << "]: Done!\n";
        std::cout << "  Received: " << received << "\n";
        std::cout << "  Total Bytes: " << total_bytes << "\n";
        std::cout << "  Time: " << diff.count() * 1000 << " ms\n";
        if (diff.count() > 0) {
            std::cout << "  Throughput: " << (received / diff.count() / 1e6) << " M ops/sec\n";
        }

        rb->unregister_consumer(id);
        std::cout << "Unregistered consumer " << id << ".\n";

    } catch (const std::exception& e) {
        std::cerr << "Error: " << e.what() << "\n";
        return 1;
    }

    return 0;
}
