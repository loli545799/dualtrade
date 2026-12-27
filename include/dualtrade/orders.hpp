#pragma once
#include "network.hpp"
#include <dualtrade/execution.hpp>
#include "risk/admission.hpp"
#include "trading/order_factory.hpp"
#include "trading/account.hpp"
#include "core/errors.hpp"

namespace dt {
enum class Action { place, query, cancel, account, mode, pending, positions };
std::optional<State> try_state(std::string_view);
State parse_state(std::string_view);
struct Keys {
    std::string key, secret, passphrase;
};

Report paper_match(const Order&, Report, const Quote&);

Request sign(const Market&, const Keys&, Action, const Order&, std::int64_t timestamp_ms);
Report parse_report(const Market&, Action, const Order&, const Reply&);
void check_account(Venue, Action, const Reply&);
void check_account(const Market&, Action, const Reply&);
} // namespace dt
