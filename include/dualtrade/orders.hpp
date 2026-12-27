#pragma once
#include "network.hpp"
#include <dualtrade/trading/order_state.hpp>
#include "trading/account.hpp"
#include <dualtrade/execution.hpp>
#include "core/errors.hpp"

namespace dt {
enum class Action { place, query, cancel, account, mode, pending, positions };
std::optional<State> try_state(std::string_view);
State parse_state(std::string_view);
struct Keys {
    std::string key, secret, passphrase;
};

ClientId make_client_id();
inline std::string new_id() { return std::string(make_client_id()); }
void check_order(const Market&, const Order&, const Rules&, const Quote&);
void check_paper_ioc(const Market&, const Order&, const Rules&, const Quote&);
Order sample_order(const Market&, const Rules&, const Quote&, ClientId id = make_client_id());
Report paper_match(const Order&, Report, const Quote&);

Request sign(const Market&, const Keys&, Action, const Order&, std::int64_t timestamp_ms);
Report parse_report(const Market&, Action, const Order&, const Reply&);
void check_account(Venue, Action, const Reply&);
void check_account(const Market&, Action, const Reply&);
} // namespace dt
