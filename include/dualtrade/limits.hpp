#pragma once
#include "market.hpp"
#include <atomic>
namespace dt {
// Shared by all strategy workers and by their final write gates. A concurrent
// resume can only clear the operator bit, never a fault raised by another lane.
class RunStop {
    static_assert(std::atomic<unsigned>::is_always_lock_free);
    std::atomic<unsigned> flags_{};
    static constexpr unsigned manual=1,fatal=2;
public:
    void pause() noexcept {flags_.fetch_or(manual);}
    void fail() noexcept {flags_.fetch_or(fatal);}
    void resume() noexcept {flags_.fetch_and(~manual);}
    bool load(std::memory_order order=std::memory_order_seq_cst) const noexcept {return flags_.load(order)!=0;}
    explicit operator bool() const noexcept {return load();}
};
inline constexpr Fixed demo_cap=250*unit;
namespace safety {
inline constexpr Fixed process_cap=demo_cap, position_cap=demo_cap, parent_cap=demo_cap;
inline constexpr unsigned deviation_pct=3, working=8, parents=8, children=64, pool=256;
inline constexpr auto interval=std::chrono::milliseconds(200);
inline constexpr auto stale=std::chrono::seconds(2);
// OKX v5, Order Book Trading / Trade / WS. Non-option, normal accounts.
// Singles and batches of one share 60/2s with REST. Batches count orders.
inline constexpr unsigned single=60,batch=300,batch_size=20;
inline constexpr auto period=std::chrono::seconds(2);
} // namespace safety
} // namespace dt
