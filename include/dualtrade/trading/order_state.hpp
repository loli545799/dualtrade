#pragma once
#include <dualtrade/market.hpp>
#include <algorithm>
#include <boost/static_string.hpp>
#include <stdexcept>

namespace dt {
enum class Side { buy, sell };
enum class Block { none,recovering,risk,stale,stopping,invalid,capacity,unknown };
constexpr bool temporary(Block b) noexcept {
    return b==Block::risk || b==Block::stale || b==Block::recovering;
}
enum class OrderType { post_only, limit, ioc, fok };
constexpr std::string_view name(OrderType type) noexcept {
    switch (type) {
        case OrderType::post_only: return "post_only";
        case OrderType::limit: return "limit";
        case OrderType::ioc: return "ioc";
        case OrderType::fok: return "fok";
    }
    return {};
}

enum class State { unknown, accepted, live, partial, filled, canceled, expired, rejected };
inline std::string_view name(State s) {
    switch (s) {
        case State::unknown: return "unknown";
        case State::accepted: return "accepted";
        case State::live: return "live";
        case State::partial: return "partial";
        case State::filled: return "filled";
        case State::canceled: return "canceled";
        case State::expired: return "expired";
        case State::rejected: return "rejected";
    }
    throw std::invalid_argument("invalid order state");
}
constexpr bool terminal(State s) noexcept {
    return s == State::filled || s == State::canceled || s == State::expired || s == State::rejected;
}
using ClientId = boost::static_string<26>;
bool valid_id(std::string_view) noexcept;
void check_id(std::string_view);

struct Order {
    ClientId id;
    Side side{Side::buy};
    Fixed price{}, size{};
    bool reduce_only{};
    OrderType type{OrderType::post_only};
    std::uint64_t parent{};
    Order() = default;
    Order(std::string_view key,Side direction=Side::buy,Fixed px=0,Fixed qty=0,bool reduce=false)
        :id(key),side(direction),price(px),size(qty),reduce_only(reduce) {}
};
const char* order_error(const Market&,const Order&,const Rules&,const Quote&,Clock::time_point) noexcept;
struct Report {
    State state{State::unknown};
    Fixed filled{};
    Fixed average{},fill_price{},fill_size{},fee{};
    std::int64_t fill_time{};
    boost::static_string<32> exchange_id{},trade_id{};
    boost::static_string<20> fee_ccy{};
    bool has_fee{};
    __int128_t value{}; // cumulative price * quantity, scale 1e16
    Block local_rejection{}; // Set only for a proven unsent order.
};

struct ManagedOrder {
    Order order;
    Report report;
    std::int64_t update_ms{};
};

// Size zero denotes an ID-only order restored from the journal. Its last
// cumulative fill is known even when the outcome of the placement is not.
constexpr bool valid_report(const Report& report, Fixed size) noexcept {
    if (size < 0 || report.filled < 0 || (size && report.filled > size)) return false;
    switch (report.state) {
        case State::accepted:
        case State::live:
        case State::rejected: return !report.filled;
        case State::partial: return report.filled && (!size || report.filled < size);
        case State::filled: return report.filled && (!size || report.filled == size);
        case State::unknown:
        case State::canceled:
        case State::expired: return true;
    }
    return false;
}

// Apply one normalized observation. An invalid report (nullopt) cannot
// advance the clock or enrich an ID-only order. Only true emits an event.
inline std::optional<bool> merge_report(ManagedOrder& current, const Order& order,
                                        Report next, std::int64_t time = 0) noexcept {
    auto& known = current.order;
    const auto& previous = current.report;
    if (known.id != order.id || time < 0) return {};
    if (known.size && order.size &&
        (known.side != order.side || known.price != order.price || known.size != order.size)) return {};
    if (!valid_report(next, known.size ? known.size : order.size)) return {};
    if (terminal(previous.state) || (time && time < current.update_ms) ||
        next.filled < previous.filled || next.state == State::unknown ||
        (next.state == State::accepted && previous.state != State::unknown)) return false;

    if (!next.exchange_id.empty() && !previous.exchange_id.empty() &&
        previous.exchange_id != next.exchange_id) return {};
    if (!next.fee_ccy.empty() && previous.fee && previous.fee_ccy != next.fee_ccy) return {};

    if (!known.size && order.size) known = order;
    current.update_ms = std::max(current.update_ms, time);
    if (previous.state == next.state && previous.filled == next.filled) return false;

    if (next.exchange_id.empty()) next.exchange_id = previous.exchange_id;
    if (next.fee_ccy.empty()) next.fee_ccy = previous.fee_ccy;
    if (!next.has_fee && !next.fee) next.fee = previous.fee;
    if (!next.average && previous.filled == next.filled) {
        next.average = previous.average;
        next.value = previous.value;
    }
    current.report = next;
    return true;
}
} // namespace dt
