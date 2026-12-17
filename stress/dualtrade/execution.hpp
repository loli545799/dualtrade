#pragma once
#include <dualtrade/limits.hpp>

// Only the loopback target has this include root. Immutable after startup.
namespace dt::execution {
inline constexpr unsigned working=64,pool=65536,token_capacity=safety::single*100;
inline constexpr Fixed process_cap=100000000*unit;
inline Fixed capital=process_cap,position_cap=process_cap;
inline std::chrono::microseconds interval{};
inline unsigned active=working,tokens=safety::single;
inline bool priority=true,merge=true;
// Allow for differential transport delay between two adjacent windows.
inline constexpr auto refill=safety::period+std::chrono::milliseconds(10);
} // namespace dt::execution
