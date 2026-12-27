#pragma once
#include "network.hpp"
#include "order_state.hpp"
#include <dualtrade/execution.hpp>
#include <stdexcept>

namespace dt {
enum class Action { place, query, cancel, account, mode, pending, positions };
std::optional<State> try_state(std::string_view);
State parse_state(std::string_view);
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
