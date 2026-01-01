#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <type_traits>
#include "utils.hpp"

namespace mpmc {

/**
 * Slot structure for shared memory (POD type)
 */
template <typename T>
struct alignas(detail::kCacheLineSize) SharedSlot {
    std::atomic<std::size_t> seq;
    T data;
};

/**
 * Lock-free MPMC Ring Buffer logic and data layout
 */
template <typename T>
class SharedRingBuffer {
    static_assert(std::is_trivially_copyable_v<T>,
                  "T must be trivially copyable for shared memory safety");

public:
    /**
     * Constructor for in-place construction in shared memory
     */
    SharedRingBuffer(std::size_t capacity) 
        : capacity_(detail::is_power_of_two(capacity) ? capacity : detail::next_power_of_two(capacity)),
          mask_(capacity_ - 1),
          head_(0),
          tail_(0) {
        
        SharedSlot<T>* slots = get_slots_base();
        for (std::size_t i = 0; i < capacity_; ++i) {
            slots[i].seq.store(i, std::memory_order_relaxed);
        }
    }

    /**
     * Calculate exact memory needed for the ring buffer
     */
    static std::size_t get_required_size(std::size_t capacity) noexcept {
        capacity = detail::is_power_of_two(capacity) ? capacity : detail::next_power_of_two(capacity);
        return sizeof(SharedRingBuffer<T>) + capacity * sizeof(SharedSlot<T>);
    }

    /**
     * Try to push an element (non-blocking)
     */
    bool try_push(const T& value) noexcept {
        std::size_t head = head_.load(std::memory_order_relaxed);
        
        for (;;) {
            std::size_t idx = head & mask_;
            auto* slot = &get_slots_base()[idx];
            std::size_t seq = slot->seq.load(std::memory_order_acquire);
            
            std::ptrdiff_t diff = static_cast<std::ptrdiff_t>(seq) -
                                   static_cast<std::ptrdiff_t>(head);
            
            if (diff == 0) {
                if (head_.compare_exchange_weak(head, head + 1,
                        std::memory_order_relaxed, std::memory_order_relaxed)) {
                    slot->data = value;
                    slot->seq.store(head + 1, std::memory_order_release);
                    return true;
                }
            } else if (diff < 0) {
                return false; // Full
            } else {
                head = head_.load(std::memory_order_relaxed);
            }
        }
    }
    
    /**
     * Try to pop an element (non-blocking)
     */
    bool try_pop(T& out) noexcept {
        std::size_t tail = tail_.load(std::memory_order_relaxed);
        
        for (;;) {
            std::size_t idx = tail & mask_;
            auto* slot = &get_slots_base()[idx];
            std::size_t seq = slot->seq.load(std::memory_order_acquire);
            
            std::ptrdiff_t diff = static_cast<std::ptrdiff_t>(seq) -
                                   static_cast<std::ptrdiff_t>(tail + 1);
            
            if (diff == 0) {
                if (tail_.compare_exchange_weak(tail, tail + 1,
                        std::memory_order_relaxed, std::memory_order_relaxed)) {
                    out = slot->data;
                    slot->seq.store(tail + capacity_, std::memory_order_release);
                    return true;
                }
            } else if (diff < 0) {
                return false; // Empty
            } else {
                tail = tail_.load(std::memory_order_relaxed);
            }
        }
    }
    
    [[nodiscard]] std::size_t capacity() const noexcept { return capacity_; }
    
    [[nodiscard]] std::size_t size_approx() const noexcept {
        std::size_t head = head_.load(std::memory_order_relaxed);
        std::size_t tail = tail_.load(std::memory_order_relaxed);
        return head >= tail ? head - tail : 0;
    }

private:
    // Slots follow immediately in the same memory block
    SharedSlot<T>* get_slots_base() noexcept {
        return reinterpret_cast<SharedSlot<T>*>(
            reinterpret_cast<uint8_t*>(this) + sizeof(SharedRingBuffer<T>));
    }

    const std::size_t capacity_;
    const std::size_t mask_;
    
    alignas(detail::kCacheLineSize) std::atomic<std::size_t> head_;
    alignas(detail::kCacheLineSize) std::atomic<std::size_t> tail_;
};

} // namespace mpmc
