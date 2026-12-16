#pragma once
#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <cstddef>
#include <span>
#include <type_traits>

namespace dt {
// Exactly one producer and one consumer. No overwrite, no allocation, no
// blocking inside try_*; the caller decides what to do under backpressure.
template<class T, std::size_t Capacity>
class SpscRing {
    static_assert(std::has_single_bit(Capacity));
    static_assert(std::atomic<std::size_t>::is_always_lock_free);
    static_assert(std::is_trivially_copyable_v<T> && std::is_nothrow_copy_assignable_v<T>);
    struct alignas(64) Cursor {
        std::atomic<std::size_t> published{};
        std::size_t cached_peer{}; // accessed only by this cursor's owner
    };
    Cursor producer_, consumer_;
    std::array<T, Capacity> slots_{};
public:
    // Producer only. The consumer can only increase available space.
    bool writable() const noexcept {
        return producer_.published.load(std::memory_order_relaxed)-
               consumer_.published.load(std::memory_order_acquire)<Capacity;
    }
    [[nodiscard]] bool try_push(const T& value) noexcept {
        const auto tail = producer_.published.load(std::memory_order_relaxed);
        // Unsigned difference stays in [0, Capacity], even across wraparound.
        if (tail - producer_.cached_peer == Capacity) {
            producer_.cached_peer = consumer_.published.load(std::memory_order_acquire);
            if (tail - producer_.cached_peer == Capacity) return false;
        }
        slots_[tail & (Capacity - 1)] = value;
        producer_.published.store(tail + 1, std::memory_order_release);
        return true;
    }

    // Only the returned prefix is committed. The input must not alias the ring.
    [[nodiscard]] std::size_t try_push_bulk(std::span<const T> input) noexcept {
        const auto tail = producer_.published.load(std::memory_order_relaxed);
        auto free = Capacity - (tail - producer_.cached_peer);
        if (free < input.size()) {
            producer_.cached_peer = consumer_.published.load(std::memory_order_acquire);
            free = Capacity - (tail - producer_.cached_peer);
        }
        const auto count = std::min(free, input.size());
        if (!count) return 0;
        const auto start = tail & (Capacity - 1);
        const auto first = std::min(count, Capacity - start);
        std::copy_n(input.data(), first, slots_.data() + start);
        if (count > first) std::copy_n(input.data() + first, count - first, slots_.data());
        // Both segments become visible at the same publication point.
        producer_.published.store(tail + count, std::memory_order_release);
        return count;
    }

    [[nodiscard]] bool try_pop(T& value) noexcept {
        const auto head = consumer_.published.load(std::memory_order_relaxed);
        if (head == consumer_.cached_peer) {
            consumer_.cached_peer = producer_.published.load(std::memory_order_acquire);
            if (head == consumer_.cached_peer) return false;
        }
        value = slots_[head & (Capacity - 1)];
        // The producer may reuse this slot only after the read is complete.
        consumer_.published.store(head + 1, std::memory_order_release);
        return true;
    }

    // Copy to consumer-owned storage before releasing the entire prefix. The
    // caller may process it after publication, concurrently with slot reuse.
    [[nodiscard]] std::size_t try_pop_bulk(std::span<T> output) noexcept {
        const auto head = consumer_.published.load(std::memory_order_relaxed);
        auto available = consumer_.cached_peer - head;
        if (available < output.size()) {
            consumer_.cached_peer = producer_.published.load(std::memory_order_acquire);
            available = consumer_.cached_peer - head;
        }
        const auto count = std::min(output.size(), available);
        if (!count) return 0;
        const auto start = head & (Capacity - 1);
        const auto first = std::min(count, Capacity - start);
        std::copy_n(slots_.data() + start, first, output.data());
        if (count > first) std::copy_n(slots_.data(), count - first, output.data() + first);
        consumer_.published.store(head + count, std::memory_order_release);
        return count;
    }
};
} // namespace dt
