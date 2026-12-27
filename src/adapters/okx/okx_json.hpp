#pragma once
#include "dualtrade/manager.hpp"
#include "adapters/json.hpp"

namespace dt {
OrderEvent apply_order_message(const Market&, OrderManager&, const json::value&, const OnOrder&, Order&);
void validate_okx_ack(const json::value&, std::string_view client_id);
[[noreturn]] void throw_okx_error(std::int64_t code);
}
