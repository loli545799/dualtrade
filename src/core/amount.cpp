#include "digits.hpp"
#include <algorithm>
#include <limits>

namespace dt {
AmountError parse_amount(std::string_view s, Fixed& output) noexcept {
    // Unscaled nonnegative integer, rejecting precision loss and overflow.
    constexpr auto limit = std::numeric_limits<Fixed>::max();
    if (!(!s.empty() && s.front() != '.' && s.back() != '.')) return AmountError::invalid;
    Fixed result = 0;
    int fractional = -1;
    for (char c : s) {
        if (c == '.' && fractional == -1) {
            fractional = 0;
            continue;
        }
        if (!(c >= '0' && c <= '9')) return AmountError::invalid;
        if (fractional == 8) {
            if (!(c == '0')) return AmountError::invalid;
            continue;
        }
        const int digit = c - '0';
        if (result > (limit - digit) / 10) return AmountError::overflow;
        result = result * 10 + digit;
        if (fractional >= 0) ++fractional;
    }
    constexpr Fixed scale[]{unit, 10000000, 1000000, 100000, 10000, 1000, 100, 10, 1};
    auto factor = scale[std::max(fractional, 0)];
    if (result > limit / factor) return AmountError::overflow;
    output = result * factor;
    return AmountError::none;
}

Fixed decimal(std::string_view s) {
    Fixed result;
    auto code=parse_amount(s,result);
    if (code==AmountError::overflow) throw std::overflow_error("decimal overflow");
    if (code!=AmountError::none) throw std::runtime_error("invalid decimal");
    return result;
}

std::string format(Fixed x) {
    return std::string(detail::Digits{}.amount(x));
}

std::int64_t now_ms() {
    using namespace std::chrono;
    return duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
}
} // namespace dt
