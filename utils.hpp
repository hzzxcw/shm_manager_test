#pragma once

#include <cstddef>

namespace mpmc {
namespace detail {

inline constexpr bool is_power_of_two(std::size_t n) noexcept {
    return n > 0 && (n & (n - 1)) == 0;
}

inline constexpr std::size_t next_power_of_two(std::size_t n) noexcept {
    if (n == 0) return 1;
    --n;
    n |= n >> 1;
    n |= n >> 2;
    n |= n >> 4;
    n |= n >> 8;
    n |= n >> 16;
    n |= n >> 32;
    return n + 1;
}

inline constexpr std::size_t kCacheLineSize = 64;

} // namespace detail
} // namespace mpmc
