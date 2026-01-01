#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <type_traits>
#include <algorithm>
#include <array>
#include <cstring>
#include "utils.hpp"

namespace mpmc {

/**
 * MsgHeader: Dynamic message header in the byte stream.
 */
struct MsgHeader {
    // length > 0: Data message of 'length' bytes
    // length == -1: Padding message (skip to start of next lap)
    // length == 0: Message in progress (not yet committed)
    std::atomic<int32_t> length;
    uint32_t type;
};

/**
 * MulticastByteRingBuffer: A byte-oriented broadcast ring buffer.
 * Supports variable length messages and zero-copy.
 * One Producer, Multiple Consumers.
 */
template <std::size_t MaxConsumers = 8>
class MulticastByteRingBuffer {
public:
    static constexpr std::size_t kAlignment = 8;

    MulticastByteRingBuffer(std::size_t capacity)
        : capacity_(detail::is_power_of_two(capacity) ? capacity : detail::next_power_of_two(capacity)),
          mask_(capacity_ - 1),
          head_(0),
          active_consumers_(0) {
        
        for (auto& t : tails_) t.store(0, std::memory_order_relaxed);
        for (auto& s : consumer_status_) s.store(false, std::memory_order_relaxed);
        
        // Zero out the first few bytes to ensure initial headers are 0 (incomplete)
        std::memset(get_data_base(), 0, std::min(capacity_, (std::size_t)1024));
    }

    static std::size_t get_required_size(std::size_t capacity) noexcept {
        capacity = detail::is_power_of_two(capacity) ? capacity : detail::next_power_of_two(capacity);
        return sizeof(MulticastByteRingBuffer<MaxConsumers>) + capacity;
    }

    /**
     * register_consumer: Start from current head.
     */
    int register_consumer() {
        for (int i = 0; i < (int)MaxConsumers; ++i) {
            bool expected = false;
            if (consumer_status_[i].compare_exchange_strong(expected, true)) {
                // Sync to current head
                tails_[i].store(head_.load(std::memory_order_acquire), std::memory_order_release);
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
     * reserve: Zero-copy reservation.
     * Returns pointer to write data into, or nullptr if no space.
     * total_reserved_size out-parameter is needed for commit.
     */
    void* reserve(std::size_t size, std::size_t& total_reserved_size) noexcept {
        std::size_t head = head_.load(std::memory_order_relaxed);
        std::size_t msg_total = align(sizeof(MsgHeader) + size);
        
        // 1. Check for end-of-buffer wrap
        std::size_t offset = head & mask_;
        if (offset + msg_total > capacity_) {
            // Not enough space at the end. Insert padding.
            std::size_t padding_size = capacity_ - offset;
            
            // Check if consumers allow skipping this padding
            if (!can_write(head, padding_size)) return nullptr;

            auto* hdr = reinterpret_cast<MsgHeader*>(get_data_base() + offset);
            hdr->length.store(-1, std::memory_order_release); // Mark as padding
            
            // IMPORTANT: Move head_ past the padding now, so commit() 
            // starts from the beginning of the next lap.
            head += padding_size;
            head_.store(head, std::memory_order_release);
            offset = 0; 
        }

        // 2. Check if we can write the actual message
        if (!can_write(head, msg_total)) return nullptr;

        auto* hdr = reinterpret_cast<MsgHeader*>(get_data_base() + offset);
        hdr->length.store(0, std::memory_order_relaxed); // Marking as in-progress
        
        total_reserved_size = msg_total;
        return reinterpret_cast<uint8_t*>(hdr) + sizeof(MsgHeader);
    }

    /**
     * commit: Finalize the message reserved at current head.
     */
    void commit(std::size_t total_reserved_size, uint32_t type = 0, std::size_t actual_data_size = 0) noexcept {
        std::size_t head = head_.load(std::memory_order_relaxed);
        std::size_t offset = head & mask_;
        auto* hdr = reinterpret_cast<MsgHeader*>(get_data_base() + offset);
        
        hdr->type = type;
        // The length we store is the DATA length
        hdr->length.store(static_cast<int32_t>(actual_data_size), std::memory_order_release);
        
        // Move head forward
        head_.store(head + total_reserved_size, std::memory_order_release);
    }

    /**
     * try_pop: Consumer reads next message.
     * Returns data size or 0 if nothing ready.
     */
    std::size_t try_pop(int id, void* buffer, std::size_t buffer_size, uint32_t& type) noexcept {
        if (id < 0 || id >= (int)MaxConsumers || !consumer_status_[id].load(std::memory_order_relaxed)) 
            return 0;

        std::size_t tail = tails_[id].load(std::memory_order_relaxed);
        std::size_t head = head_.load(std::memory_order_acquire);

        while (tail < head) {
            std::size_t offset = tail & mask_;
            auto* hdr = reinterpret_cast<MsgHeader*>(get_data_base() + offset);
            int32_t len = hdr->length.load(std::memory_order_acquire);

            if (len == 0) return 0; // Producer still writing

            if (len == -1) {
                // Padding message, skip to start of next lap
                std::size_t padding_size = capacity_ - (tail & mask_);
                tail += padding_size;
                continue; 
            }

            // Data message
            std::size_t data_len = static_cast<std::size_t>(len);
            std::size_t to_copy = std::min(data_len, buffer_size);
            std::memcpy(buffer, reinterpret_cast<const uint8_t*>(hdr) + sizeof(MsgHeader), to_copy);
            
            type = hdr->type;
            
            // Advance tail by the total aligned size of the record
            std::size_t total_size = align(sizeof(MsgHeader) + data_len);
            tails_[id].store(tail + total_size, std::memory_order_release);
            return data_len;
        }

        return 0;
    }

    std::size_t capacity() const noexcept { return capacity_; }

private:
    static constexpr std::size_t align(std::size_t size) noexcept {
        return (size + kAlignment - 1) & ~(kAlignment - 1);
    }

    bool can_write(std::size_t head, std::size_t bytes_to_write) const noexcept {
        std::size_t min_tail = head;
        bool any = false;
        for (int i = 0; i < (int)MaxConsumers; ++i) {
            if (consumer_status_[i].load(std::memory_order_relaxed)) {
                any = true;
                std::size_t t = tails_[i].load(std::memory_order_relaxed);
                if (t < min_tail) min_tail = t;
            }
        }
        if (!any) return true;
        return (head + bytes_to_write - min_tail) <= capacity_;
    }

    uint8_t* get_data_base() noexcept {
        return reinterpret_cast<uint8_t*>(this) + sizeof(MulticastByteRingBuffer<MaxConsumers>);
    }

    alignas(detail::kCacheLineSize) const std::size_t capacity_;
    const std::size_t mask_;
    
    alignas(detail::kCacheLineSize) std::atomic<std::size_t> head_;
    alignas(detail::kCacheLineSize) std::array<std::atomic<std::size_t>, MaxConsumers> tails_;
    std::array<std::atomic<bool>, MaxConsumers> consumer_status_;
    std::atomic<std::size_t> active_consumers_;
};

} // namespace mpmc
