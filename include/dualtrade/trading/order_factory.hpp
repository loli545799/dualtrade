#pragma once
#include <dualtrade/market.hpp>
#include <dualtrade/trading/order_state.hpp>

namespace dt {
ClientId make_client_id();
inline std::string new_id() { return std::string(make_client_id()); }
Order sample_order(const Market&, const Rules&, const Quote&, ClientId id = make_client_id());
} // namespace dt
