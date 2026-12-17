#pragma once
#include "dualtrade/limits.hpp"
#include <atomic>

namespace dt {
// The process spacing gate is separate. Reserve and settle measure capital
// accounting even when tests exercise it without a clock gate.
template<Fixed Cap> class Quota {
    alignas(64) std::atomic<Fixed> used_{};
public:
    Fixed charged() const noexcept {return used_.load();}
    bool take(Fixed amount) noexcept {
        if (amount<=0 || amount>Cap) return false;
        auto used=used_.load(std::memory_order_relaxed);
        do {
            if (used>Cap-amount) return false;
        } while (!used_.compare_exchange_weak(used,used+amount));
        return true;
    }
    void settle(Fixed returned) noexcept {used_.fetch_sub(returned);}
};
} // namespace dt
