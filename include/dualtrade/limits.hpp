#pragma once
#include "market.hpp"
namespace dt {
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
