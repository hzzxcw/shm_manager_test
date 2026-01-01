#include "shm_service.hpp"
#include "multicast_byte_ringbuffer.hpp"
#include <iostream>
#include <vector>
#include <random>
#include <chrono>
#include <thread>

using namespace mpmc;

int main(int argc, char* argv[]) {
    if (argc < 2) {
        std::cout << "Usage: " << argv[0] << " <count> [shm_name]\n";
        return 1;
    }

    std::size_t count = std::stoul(argv[1]);
    std::string name = (argc > 2) ? argv[2] : "multicast_byte_buffer";

    try {
        auto [segment, rb] = ShmService::attach<MulticastByteRingBuffer<>>(name);
        std::cout << "Byte Producer (Zero-copy): Attached, capacity=" << rb->capacity() << "\n";

        std::mt19937 rng(std::random_device{}());
        std::uniform_int_distribution<std::size_t> dist(100, 512);

        auto start = std::chrono::high_resolution_clock::now();
        std::uint64_t total_bytes = 0;

        for (std::size_t i = 0; i < count; ++i) {
            std::size_t msg_size = dist(rng);
            std::size_t reserved_size = 0;
            
            void* ptr = nullptr;
            while (!(ptr = rb->reserve(msg_size, reserved_size))) {
                std::this_thread::yield();
            }

            // Zero-copy: Write directly into the reserved memory
            // For demo: fill with some pattern
            std::uint8_t* data = static_cast<std::uint8_t*>(ptr);
            // First 8 bytes could be a sequence number
            std::memcpy(data, &i, sizeof(i));
            // Fill the rest with some identifiable byte
            if (msg_size > 8) {
                std::memset(data + 8, static_cast<uint8_t>(i & 0xFF), msg_size - 8);
            }

            // Commit the message
            rb->commit(reserved_size, 0, msg_size);
            total_bytes += msg_size;

            if ((i + 1) % 10000 == 0) {
                std::cout << "Sent " << (i + 1) << " messages...\r" << std::flush;
            }
        }

        auto end = std::chrono::high_resolution_clock::now();
        std::chrono::duration<double> diff = end - start;

        std::cout << "\nByte Producer: Done!\n";
        std::cout << "  Count: " << count << "\n";
        std::cout << "  Total Bytes: " << total_bytes << "\n";
        std::cout << "  Time: " << diff.count() * 1000 << " ms\n";
        std::cout << "  Throughput: " << (count / diff.count() / 1e6) << " M ops/sec\n";
        std::cout << "  Bandwidth: " << (total_bytes / diff.count() / (1024 * 1024)) << " MB/s\n";

    } catch (const std::exception& e) {
        std::cerr << "Error: " << e.what() << "\n";
        return 1;
    }

    return 0;
}
