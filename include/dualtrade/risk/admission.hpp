#pragma once
#include <dualtrade/market.hpp>
#include <dualtrade/trading/order_state.hpp>

namespace dt {
const char* order_error(const Market&, const Order&, const Rules&, const Quote&, Clock::time_point) noexcept;
void check_order(const Market&, const Order&, const Rules&, const Quote&);
void check_paper_ioc(const Market&, const Order&, const Rules&, const Quote&);
} // namespace dt
