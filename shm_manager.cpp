#include "shm_service.hpp"
#include "shared_ringbuffer.hpp"
#include "multicast_ringbuffer.hpp"
#include "multicast_byte_ringbuffer.hpp"
#include "types.hpp"
#include <iostream>
#include <string>
#include <thread>
#include <chrono>
#include <vector>
#include <csignal>
#include <condition_variable>
#include <mutex>

using namespace mpmc;

namespace {
    std::condition_variable g_cv;
    std::mutex g_mutex;
    bool g_exit = false;

    void signal_handler(int) {
        {
            std::lock_guard<std::mutex> lock(g_mutex);
            g_exit = true;
        }
        g_cv.notify_all();
    }
}

void print_usage(const char* prog) {
    std::cout << "Usage: " << prog << " [create|mcreate|bcreate|remove|status|mstatus|bstatus|service] [name] [capacity] [type (for service)]\n";
    std::cout << "Commands:\n";
    std::cout << "  create   : Create MPMC ring buffer\n";
    std::cout << "  mcreate  : Create Multicast ring buffer (slot-based)\n";
    std::cout << "  bcreate  : Create Multicast Byte ring buffer (variable-length)\n";
    std::cout << "  remove   : Remove SHM segment\n";
    std::cout << "  status   : MPMC status\n";
    std::cout << "  mstatus  : Multicast status\n";
    std::cout << "  bstatus  : Byte Multicast status\n";
    std::cout << "  service  : Run as SHM management service\n";
    std::cout << "             Usage: " << prog << " service [name] [capacity] [mpmc|multicast|byte]\n";
}

int main(int argc, char* argv[]) {
    if (argc < 3) {
        print_usage(argv[0]);
        return 1;
    }

    std::string cmd = argv[1];
    std::string name = argv[2];

    try {
        if (cmd == "create") {
            if (argc < 4) {
                print_usage(argv[0]);
                return 1;
            }
            std::size_t capacity = std::stoul(argv[3]);
            std::size_t size = SharedRingBuffer<ElementType>::get_required_size(capacity);
            
            std::cout << "Creating SHM segment '" << name << "' with capacity " << capacity << " (" << size << " bytes)...\n";
            ShmService::create<SharedRingBuffer<ElementType>>(name, size, capacity);
            std::cout << "Success.\n";
        } 
        else if (cmd == "mcreate") {
            if (argc < 4) {
                print_usage(argv[0]);
                return 1;
            }
            std::size_t capacity = std::stoul(argv[3]);
            std::size_t size = MulticastRingBuffer<ElementType>::get_required_size(capacity);
            
            std::cout << "Creating Multicast SHM segment '" << name << "' with capacity " << capacity << " (" << size << " bytes)...\n";
            ShmService::create<MulticastRingBuffer<ElementType>>(name, size, capacity);
            std::cout << "Success.\n";
        }
        else if (cmd == "bcreate") {
            if (argc < 4) {
                print_usage(argv[0]);
                return 1;
            }
            std::size_t capacity = std::stoul(argv[3]);
            std::size_t size = MulticastByteRingBuffer<>::get_required_size(capacity);
            
            std::cout << "Creating Byte Multicast SHM segment '" << name << "' with capacity " << capacity << " (" << size << " bytes)...\n";
            ShmService::create<MulticastByteRingBuffer<>>(name, size, capacity);
            std::cout << "Success.\n";
        }
        else if (cmd == "remove") {
            std::cout << "Removing SHM segment '" << name << "'...\n";
            ShmService::remove(name);
            std::cout << "Success.\n";
        }
        else if (cmd == "status") {
            auto [segment, rb] = ShmService::attach<SharedRingBuffer<ElementType>>(name);
            std::cout << "MPMC SHM segment '" << name << "' exists.\n";
            std::cout << "  Capacity: " << rb->capacity() << "\n";
            std::cout << "  Approx Size: " << rb->size_approx() << "\n";
        }
        else if (cmd == "mstatus") {
            auto [segment, rb] = ShmService::attach<MulticastRingBuffer<ElementType>>(name);
            std::cout << "Multicast SHM segment '" << name << "' exists.\n";
            std::cout << "  Capacity: " << rb->capacity() << "\n";
            std::cout << "  Approx Size: " << rb->size_approx() << "\n";
        }
        else if (cmd == "bstatus") {
            auto [segment, rb] = ShmService::attach<MulticastByteRingBuffer<>>(name);
            std::cout << "Byte Multicast SHM segment '" << name << "' exists.\n";
            std::cout << "  Capacity: " << rb->capacity() << "\n";
        }
        else if (cmd == "mtest") {
            std::size_t capacity = 1024;
            std::size_t count = 10000;
            std::size_t req_size = MulticastRingBuffer<ElementType>::get_required_size(capacity);
            
            auto res = ShmService::create<MulticastRingBuffer<ElementType>>(name, req_size, capacity);
            auto* rb = res.second;
            
            std::cout << "Starting mtest with capacity " << capacity << " and count " << count << "\n";
            
            auto consumer_func = [rb, count](int id) {
                std::uint64_t sum = 0;
                std::size_t received = 0;
                while (received < count) {
                    ElementType val;
                    if (rb->try_pop(id, val)) {
                        sum += val;
                        received++;
                    } else {
                        std::this_thread::yield();
                    }
                }
                std::cout << "Consumer " << id << " done. Sum = " << sum << "\n";
            };
            
            int id0 = rb->register_consumer();
            int id1 = rb->register_consumer();
            
            std::thread c0(consumer_func, id0);
            std::thread c1(consumer_func, id1);
            
            std::uint64_t p_sum = 0;
            for (std::uint64_t i = 1; i <= count; ++i) {
                while (!rb->try_push(i)) {
                    std::this_thread::yield();
                }
                p_sum += i;
            }
            std::cout << "Producer done. Sum = " << p_sum << "\n";
            
            c0.join();
            c1.join();
            
            rb->unregister_consumer(id0);
            rb->unregister_consumer(id1);
            std::cout << "mtest success!\n";
        }
        else if (cmd == "service") {
            if (argc < 5) {
                print_usage(argv[0]);
                return 1;
            }
            std::size_t capacity = std::stoul(argv[3]);
            std::string type = argv[4];

            std::signal(SIGINT, signal_handler);
            std::signal(SIGTERM, signal_handler);

            if (type == "multicast") {
                std::size_t size = MulticastRingBuffer<ElementType>::get_required_size(capacity);
                auto res = ShmService::create<MulticastRingBuffer<ElementType>>(name, size, capacity);
                std::cout << "SHM Service started: Multicast (slot) '" << name << "' created.\n";
            } 
            else if (type == "byte") {
                std::size_t size = MulticastByteRingBuffer<>::get_required_size(capacity);
                auto res = ShmService::create<MulticastByteRingBuffer<>>(name, size, capacity);
                std::cout << "SHM Service started: Multicast (byte) '" << name << "' created.\n";
            }
            else {
                std::size_t size = SharedRingBuffer<ElementType>::get_required_size(capacity);
                auto res = ShmService::create<SharedRingBuffer<ElementType>>(name, size, capacity);
                std::cout << "SHM Service started: MPMC '" << name << "' created.\n";
            }

            std::cout << "Press Ctrl+C to terminate and cleanup SHM.\n";
            
            std::unique_lock<std::mutex> lock(g_mutex);
            g_cv.wait(lock, [] { return g_exit; });

            std::cout << "\nTerminating service and removing SHM '" << name << "'...\n";
            ShmService::remove(name);
            std::cout << "Cleanup successful.\n";
        }
        else {
            print_usage(argv[0]);
            return 1;
        }
    } catch (const std::exception& e) {
        std::cerr << "Error: " << e.what() << "\n";
        return 1;
    }

    return 0;
}
