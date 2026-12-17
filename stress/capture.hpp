#pragma once
#include <array>
#include <bit>
#include <chrono>
#include <cstdint>
#include <string_view>

namespace lab {
using namespace std::chrono_literals;
using Timer=std::chrono::steady_clock;
inline std::int64_t ns(Timer::time_point t=Timer::now()) {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(t.time_since_epoch()).count();
}
inline constexpr std::array<std::string_view,8> bases={"BTC","ETH","SOL","XRP","DOGE","ADA","LINK","LTC"};
inline constexpr std::array<std::string_view,4> channels={"bbo-tbt","books","books5","trades-all"};
inline constexpr unsigned max_frame=256*1024;
enum : unsigned { begin_window=4,end_window=5 };
struct Header {
    std::int64_t monotonic,wall;
    std::uint32_t size,symbol,channel,source;
    std::uint32_t version=0x31525444,checksum{};
};
static_assert(sizeof(Header)==40 && std::endian::native==std::endian::little);
inline std::uint32_t checksum(const Header& h,std::string_view payload) {
    std::uint32_t result=2166136261U;
    for (auto bytes:{std::string_view(reinterpret_cast<const char*>(&h),36),payload})
        for (unsigned char b:bytes) result=(result^b)*16777619U;
    return result;
}
} // namespace lab
