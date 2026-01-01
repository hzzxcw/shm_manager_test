#pragma once

#include <boost/interprocess/managed_shared_memory.hpp>
#include <string>
#include <memory>
#include <type_traits>
#include <iostream>
#include <stdexcept>

namespace mpmc {

namespace bi = boost::interprocess;

/**
 * ShmService: A generic abstraction for managing shared memory objects.
 * It hides the boilerplate of Boost.Interprocess and memory size calculations.
 */
class ShmService {
public:
    // Disallow copying
    ShmService(const ShmService&) = delete;
    ShmService& operator=(const ShmService&) = delete;

    // Allow moving
    ShmService(ShmService&&) = default;
    ShmService& operator=(ShmService&&) = default;

    /**
     * Create or open a shared memory object of type T
     * This version handles objects that need extra tailing space (like our RingBuffer)
     */
    template <typename T, typename... Args>
    static auto create(const std::string& name, std::size_t required_size, Args&&... args) {
        bi::shared_memory_object::remove(name.c_str());
        std::size_t total_segment_size = required_size + 65536;
        
        auto segment = std::make_unique<bi::managed_shared_memory>(bi::create_only, name.c_str(), total_segment_size);
        
        // Allocate named raw bytes to ensure we have enough space for the object and its trailing data
        // Using an array of char ensures the entire block is allocated under one name.
        char* ptr = segment->construct<char>("SharedObject")[required_size]();
        
        // Construct the object at the allocated location
        T* obj = new (ptr) T(std::forward<Args>(args)...);
        
        return std::make_pair(std::move(segment), obj);
    }

    /**
     * Attach to an existing shared memory object of type T
     */
    template <typename T>
    static auto attach(const std::string& name) {
        auto segment = std::make_unique<bi::managed_shared_memory>(bi::open_only, name.c_str());
        auto res = segment->find<char>("SharedObject");
        char* ptr = res.first;
        
        if (!ptr) {
            throw std::runtime_error("Shared object 'SharedObject' not found in segment '" + name + "'");
        }
        
        return std::make_pair(std::move(segment), reinterpret_cast<T*>(ptr));
    }

    /**
     * Remove the shared memory segment from the system
     */
    static void remove(const std::string& name) {
        bi::shared_memory_object::remove(name.c_str());
    }
};

/**
 * A wrapper that maintains ownership of the memory segment and provides access to the object.
 */
template <typename T>
class ShmObject {
public:
    ShmObject(std::unique_ptr<bi::managed_shared_memory> segment, T* obj)
        : segment_(std::move(segment)), obj_(obj) {}

    T* operator->() const noexcept { return obj_; }
    T& operator*() const noexcept { return *obj_; }
    T* get() const noexcept { return obj_; }

    explicit operator bool() const noexcept { return obj_ != nullptr; }

private:
    std::unique_ptr<bi::managed_shared_memory> segment_;
    T* obj_;
};

} // namespace mpmc
