#pragma once
#include "dualtrade/builtin.hpp"
#include "json.hpp"
#include <array>
#include <limits>

namespace dt::protocol {
using Digest = std::array<unsigned char, 32>;
Digest mac(std::string_view secret, std::string_view data);
bool valid_header(const std::string&);

inline std::string amount(std::string_view text) {
    auto digits=text;
    if (digits.starts_with('-')) digits.remove_prefix(1);
    require(!digits.empty() && digits.front()!='.' && digits.back()!='.' &&
            digits.find_first_not_of("0123456789.")==digits.npos &&
            digits.find('.')==digits.rfind('.'), "invalid account quantity");
    return std::string(text);
}
inline std::optional<std::string> optional_amount(const json::value& row, std::string_view key) {
    const auto* field=row.as_object().if_contains(key);
    if (!field || field->is_null() || field->as_string().empty()) return {};
    return amount(field->as_string());
}
// Some demo instruments advertise limits larger than any representable order.
// Only upper bounds may be lowered to the local maximum.
inline Fixed upper_limit(const json::value& row, std::string_view key) {
    auto s = str(row, key);
    try {
        return decimal(s);
    } catch (const std::overflow_error&) {
        if (s.find_first_not_of("0123456789.") != s.npos || s.find('.') != s.rfind('.')) throw;
        return std::numeric_limits<Fixed>::max();
    }
}


inline void check_status(const Reply& reply) {
    if (reply.status == 418 || reply.status == 429)
        throw Throttled("HTTP " + std::to_string(reply.status) + " stop and reconcile after cooldown");
}
} // namespace dt::protocol
