#pragma once
#include "limits.hpp"
#include <atomic>
#include <algorithm>

namespace dt {
// The process spacing gate is separate. Reserve and settle measure capital
// accounting even when tests exercise it without a clock gate.
template<Fixed Cap> class Quota {
    alignas(64) std::atomic<Fixed> used_{};
public:
    Fixed charged() const noexcept {return used_.load();}
    bool take(Fixed amount,Fixed limit=Cap) noexcept {
        if (amount<=0 || amount>Cap) return false;
        auto used=used_.load(std::memory_order_relaxed);
        do {
            if (used>std::min(Cap,limit)-amount) return false;
        } while (!used_.compare_exchange_weak(used,used+amount));
        return true;
    }
    void settle(Fixed returned) noexcept {used_.fetch_sub(returned);}
};
// One writer per lane. The global counter includes both used and idle
// leased funds. Remove credit locally before making it available globally.
template<Fixed Cap,Fixed Chunk> class alignas(64) Credit {
    Quota<Cap>& pool_;
    Fixed free_{};
public:
    explicit Credit(Quota<Cap>& pool):pool_(pool) {}
    Credit(const Credit&)=delete;
    ~Credit(){release();}
    Fixed available() const noexcept {return free_;}
    void release() noexcept {
        auto amount=free_;
        free_=0;
        if (amount) pool_.settle(amount);
    }
    bool take(Fixed amount) noexcept {
        if (amount<=0 || amount>Cap) return false;
        if (free_<amount) {
            auto missing=amount-free_;
            auto chunk=std::max(missing,Chunk);
            if (pool_.take(chunk)) free_+=chunk;
            else if (chunk==missing || !pool_.take(missing)) return false;
            else free_+=missing;
        }
        free_-=amount;
        return true;
    }
    void settle(Fixed amount) noexcept {
        free_+=amount;
        if (free_>2*Chunk) {
            auto excess=free_-Chunk;
            free_=Chunk;
            pool_.settle(excess);
        }
    }
};
} // namespace dt
