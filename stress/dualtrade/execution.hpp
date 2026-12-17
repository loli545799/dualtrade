#pragma once
#if !defined(DT_BUILD_LOOPBACK) || defined(DT_LIMITS_PRODUCTION) || defined(DT_CONTEXT_PRODUCTION)
#error "Incompatible loopback execution policy"
#endif
#define DT_LIMITS_LOOPBACK 1
#include <dualtrade/limits.hpp>

// Only the loopback target has this include root. Immutable after startup.
namespace dt::execution {
inline constexpr unsigned working=64,pool=65536,token_capacity=safety::single*100;
inline constexpr Fixed process_cap=100000000*unit;
inline Fixed capital=process_cap,position_cap=process_cap;
inline std::chrono::microseconds interval{};
inline unsigned active=working,tokens=safety::single;
inline bool priority=true,merge=true;
// Both token capacities use the same guard interval in Tokens.
inline constexpr auto refill=safety::period;
} // namespace dt::execution
