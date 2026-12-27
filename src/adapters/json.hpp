#pragma once
#include "dualtrade/market.hpp"
#include <boost/json.hpp>
#include <charconv>
#include <stdexcept>

namespace dt {
namespace json = boost::json;
inline void require(bool ok, const char* error) {
    if (!ok) throw std::runtime_error(error);
}
inline std::string_view str(const json::value& v, std::string_view key) {
    return v.at(key).as_string();
}
inline Fixed number(const json::value& v, std::string_view key) {
    return decimal(str(v, key));
}
inline std::int64_t integer(const json::value& v) {
    if (!v.is_string()) return v.to_number<std::int64_t>();
    std::string_view s = v.as_string();
    std::int64_t i{};
    auto r = std::from_chars(s.data(), s.data() + s.size(), i);
    require(r.ec == std::errc{} && r.ptr == s.data() + s.size(), "invalid integer");
    return i;
}
inline const json::value& only_row(const json::value& root) {
    const auto& rows = root.at("data").as_array();
    require(rows.size() == 1, "expected one data row");
    return rows.at(0);
}
inline const json::value& okx_data(const json::value& root) {
    require(str(root, "code") == "0", "OKX request failed");
    return only_row(root);
}
} // namespace dt
