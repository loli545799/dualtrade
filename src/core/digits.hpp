#pragma once
#include <dualtrade/core/types.hpp>
#include <charconv>
#include <stdexcept>

namespace dt::detail {
// Positive int64 needs at most 19 digits, plus one decimal point.
// The returned view is valid until the caller reuses the buffer.
struct Digits {
    char data[24];
    std::string_view integer(std::int64_t n) {
        auto end = std::to_chars(data, data + sizeof data, n).ptr;
        return {data, static_cast<std::size_t>(end - data)};
    }
    std::string_view amount(Fixed x) {
        if (x < 0) throw std::runtime_error("negative amount");
        static_assert(unit == 100'000'000);
        auto end = std::to_chars(data, data + sizeof data, x / unit).ptr;
        if (auto rem = x % unit) {
            // The leading 1 supplies all eight fractional positions.
            auto dot = end;
            end = std::to_chars(dot, data + sizeof data, unit + rem).ptr;
            *dot = '.';
            while (end[-1] == '0') --end;
        }
        return {data, static_cast<std::size_t>(end - data)};
    }
};
} // namespace dt::detail
