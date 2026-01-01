#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <type_traits>
#include <algorithm>
#include <array>
#include <limits>

#include "utils.hpp"

namespace mpmc {

/**
 * MulticastSlot: Used to coordinate producer and multiple consumers.
 * Since every consumer needs all data, we use a reference-count-like logic or 
 * simply ensure the producer doesn't overwrite until ALL consumers have read it.
 */
template <typename T>
struct MulticastSlot {
    T data;
    // seq tracks the "publish version".
    // When seq == head, it's ready to be written.
    // When seq == head + 1, it's ready to be read.
    std::atomic<std::size_t> seq;
};

/**
 * MulticastRingBuffer: A broadcast ring buffer.
 * One producer, Multiple consumers. Each consumer reads all messages.
 */
template <typename T, std::size_t MaxConsumers = 8>
class MulticastRingBuffer {
    static_assert(std::is_trivially_copyable_v<T>,
                  "T must be trivially copyable for shared memory safety");

public:
    MulticastRingBuffer(std::size_t capacity)
        : capacity_(detail::is_power_of_two(capacity) ? capacity : detail::next_power_of_two(capacity)),
          mask_(capacity_ - 1),
          head_(0),
          active_consumers_(0) {
        
        for (auto& t : tails_) {
            t.store(0, std::memory_order_relaxed);
        }
        for (auto& s : consumer_status_) {
            s.store(false, std::memory_order_relaxed);
        }

        auto* slots = get_slots_base();
        for (std::size_t i = 0; i < capacity_; ++i) {
            slots[i].seq.store(i, std::memory_order_relaxed);
        }
    }

    static std::size_t get_required_size(std::size_t capacity) noexcept {
        capacity = detail::is_power_of_two(capacity) ? capacity : detail::next_power_of_two(capacity);
        return sizeof(MulticastRingBuffer<T, MaxConsumers>) + capacity * sizeof(MulticastSlot<T>);
    }

    /**
     * Register a new consumer. Returns a consumer ID (0 to MaxConsumers-1) or -1 if full.
     */
    int register_consumer() {
        for (int i = 0; i < (int)MaxConsumers; ++i) {
            bool expected = false;
            if (consumer_status_[i].compare_exchange_strong(expected, true)) {
                // Sync this consumer's tail to current head to start from next message
                tails_[i].store(head_.load(std::memory_order_relaxed), std::memory_order_release);
                active_consumers_.fetch_add(1, std::memory_order_relaxed);
                return i;
            }
        }
        return -1;
    }

    void unregister_consumer(int id) {
        if (id >= 0 && id < (int)MaxConsumers) {
            if (consumer_status_[id].exchange(false)) {
                active_consumers_.fetch_sub(1, std::memory_order_relaxed);
            }
        }
    }

    /**
     * try_push: Producer adds a message.
     * Fails if any active consumer hasn't read the slot yet.
     */
    bool try_push(const T& value) noexcept {
        std::size_t head = head_.load(std::memory_order_relaxed);
        
        // Before writing, we must ensure we don't overwrite data that 
        // hasn't been read by the slowest consumer.
        std::size_t min_tail = head;
        bool any_consumer = false;
        for (int i = 0; i < (int)MaxConsumers; ++i) {
            if (consumer_status_[i].load(std::memory_order_relaxed)) {
                any_consumer = true;
                std::size_t t = tails_[i].load(std::memory_order_relaxed);
                if (t < min_tail) min_tail = t;
            }
        }

        if (any_consumer && (head - min_tail) >= capacity_) {
            return false; // Buffer full (slowest consumer is blocking)
        }

        std::size_t idx = head & mask_;
        auto* slot = &get_slots_base()[idx];
        
        slot->data = value;
        // Signal to consumers that data is ready at this tail position
        slot->seq.store(head + 1, std::memory_order_release);
        head_.store(head + 1, std::memory_order_relaxed); 
        return true;
    }

    /**
     * try_pop: Consumer with specific ID reads the next message.
     */
    bool try_pop(int consumer_id, T& value) noexcept {
        if (consumer_id < 0 || consumer_id >= (int)MaxConsumers || 
            !consumer_status_[consumer_id].load(std::memory_order_relaxed)) {
            return false;
        }

        std::size_t tail = tails_[consumer_id].load(std::memory_order_relaxed);
        std::size_t idx = tail & mask_;
        auto* slot = &get_slots_base()[idx];
        std::size_t seq = slot->seq.load(std::memory_order_acquire);

        // If seq == tail + 1, data is ready for this consumer.
        // We use a signed diff to handle wrap-around correctly.
        std::ptrdiff_t diff = static_cast<std::ptrdiff_t>(seq) - static_cast<std::ptrdiff_t>(tail + 1);

        if (diff >= 0) {
            value = slot->data;
            tails_[consumer_id].store(tail + 1, std::memory_order_release);
            return true;
        }
        
        return false;
    }

    std::size_t capacity() const noexcept { return capacity_; }
    std::size_t size_approx() const noexcept {
        std::size_t head = head_.load(std::memory_order_relaxed);
        std::size_t min_tail = head;
        for (int i = 0; i < (int)MaxConsumers; ++i) {
            if (consumer_status_[i].load(std::memory_order_relaxed)) {
                min_tail = std::min(min_tail, tails_[i].load(std::memory_order_relaxed));
            }
        }
        return head - min_tail;
    }

private:
    MulticastSlot<T>* get_slots_base() noexcept {
        return reinterpret_cast<MulticastSlot<T>*>(
            reinterpret_cast<uint8_t*>(this) + sizeof(MulticastRingBuffer<T, MaxConsumers>));
    }

    alignas(detail::kCacheLineSize) const std::size_t capacity_;
    const std::size_t mask_;
    
    alignas(detail::kCacheLineSize) std::atomic<std::size_t> head_;
    
    alignas(detail::kCacheLineSize) std::array<std::atomic<std::size_t>, MaxConsumers> tails_;
    std::array<std::atomic<bool>, MaxConsumers> consumer_status_;
    std::atomic<std::size_t> active_consumers_;
};

} // namespace mpmc
