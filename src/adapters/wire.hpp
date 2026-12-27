#pragma once
#include "json.hpp"
#include <limits>

namespace dt::wire {
// Missing fields, wrong types and invalid decimal encodings never become zero.
inline const json::value* field(const json::value& value, std::string_view key) noexcept {
    auto obj=value.if_object();
    return obj ? obj->if_contains(key) : nullptr;
}
inline std::string_view text(const json::value* value) noexcept {
    if (value && value->is_string()) return value->as_string();
    return {};
}
inline std::string_view text(const json::value& value,std::string_view key) noexcept {
    return text(field(value,key));
}
inline const json::array* array(const json::value& value,std::string_view key) noexcept {
    auto v=field(value,key);
    return v ? v->if_array() : nullptr;
}
inline const json::value* single(const json::value& root) noexcept {
    auto rows=array(root,"data");
    return rows && rows->size()==1 ? &rows->front() : nullptr;
}
template<class T>
bool integer(const json::value* value,T& result) noexcept {
    if (!value) return false;
    if (value->is_int64() || value->is_uint64()) {
        boost::system::error_code ec;
        result=value->to_number<T>(ec);
        return !ec;
    }
    auto s=text(value);
    if (s.empty()) return false;
    auto end=s.data()+s.size();
    auto parsed=std::from_chars(s.data(),end,result);
    return parsed.ec==std::errc{} && parsed.ptr==end;
}
inline bool amount(std::string_view s,Fixed& result) noexcept {
    return parse_amount(s,result)==AmountError::none;
}
inline bool matches(const json::value& root,const Market& m,std::string_view channel) noexcept {
    auto arg=field(root,"arg");
    return arg && text(*arg,"instId")==m.symbol && text(*arg,"channel")==channel;
}
// On OKX book feeds the envelope is mandatory and the row may repeat the ID.
// A present, non-string ID is malformed too. Never relabel it with the envelope.
inline bool matches_optional_instrument(const json::value& row,const Market& m) noexcept {
    auto id=field(row,"instId");
    return !id || text(id)==m.symbol;
}
}
