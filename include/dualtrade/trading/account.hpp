#pragma once
#include <dualtrade/market.hpp>
#include <vector>

namespace dt {
// Keep source precision for read-only account data. Missing fields are not zero.
struct Balance {
    std::string asset;
    std::optional<std::string> available, wallet, locked;
};
enum class PositionUnit { base, contracts };
struct Position {
    std::string symbol, quantity;
    PositionUnit unit;
    std::string average{};
};
struct AccountSnapshot {
    std::vector<Balance> balances;
    std::vector<Position> positions; // current instrument only, signed net quantity
    Clock::time_point started{}, completed{};
};
} // namespace dt
