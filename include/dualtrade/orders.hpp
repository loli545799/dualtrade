#pragma once
#include "network.hpp"
#include <dualtrade/execution.hpp>
#include <stdexcept>
#include <boost/static_string.hpp>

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
enum class Action { place, query, cancel, account, mode, pending, positions };
enum class State { unknown, accepted, live, partial, filled, canceled, expired, rejected };
std::string_view name(State);
std::optional<State> try_state(std::string_view);
State parse_state(std::string_view);
bool terminal(State);
using ClientId = boost::static_string<26>;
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
struct Keys {
    std::string key, secret, passphrase;
};

// Keep source precision for read-only account data. Missing fields are not zero.
struct Balance {
    std::string asset;
    std::optional<std::string> available, wallet, locked;
};
enum class PositionUnit { base, contracts };
struct Position {
    std::string symbol, quantity;
    PositionUnit unit;
    std::string average{};
};
struct AccountSnapshot {
    std::vector<Balance> balances;
    std::vector<Position> positions; // current instrument only, signed net quantity
    Clock::time_point started{}, completed{};
};
struct ApiError : std::runtime_error {
    using std::runtime_error::runtime_error;
};
struct Throttled : ApiError { using ApiError::ApiError; };
struct Refused : ApiError { using ApiError::ApiError; };

const char* order_error(const Market&,const Order&,const Rules&,const Quote&,Clock::time_point) noexcept;
ClientId make_client_id();
inline std::string new_id() { return std::string(make_client_id()); }
bool valid_id(std::string_view) noexcept;
void check_id(std::string_view);
void check_order(const Market&, const Order&, const Rules&, const Quote&);
void check_paper_ioc(const Market&, const Order&, const Rules&, const Quote&);
Order sample_order(const Market&, const Rules&, const Quote&, ClientId id = make_client_id());
Report paper_match(const Order&, Report, const Quote&);

Request sign(const Market&, const Keys&, Action, const Order&, std::int64_t timestamp_ms);
Report parse_report(const Market&, Action, const Order&, const Reply&);
void check_account(Venue, Action, const Reply&);
void check_account(const Market&, Action, const Reply&);
} // namespace dt
