#pragma once
#include "orders.hpp"
#include "trading/oms.hpp"

namespace dt {
std::string okx_ws_login(const Keys&, std::int64_t timestamp_ms);
bool login_ok(std::string_view);
enum class OrderEvent { subscribe, notice, update, malformed };
using OnOrder = std::function<void(const ManagedOrder&)>;
OrderEvent apply_order_frame(const Market&, OrderManager&, std::string_view, const OnOrder&);
void apply_pending(const Market&, OrderManager&, const Reply&, const OnOrder&);
void watch_orders(const Market&, const Keys&, OrderManager&, std::chrono::seconds duration,
                  const std::function<void()>& synchronize, const OnOrder&, unsigned retries = 3);
} // namespace dt
