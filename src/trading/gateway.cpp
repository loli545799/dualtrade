#include "dualtrade/gateway.hpp"
#include "dualtrade/exchange.hpp"
#include "adapters/adapter_support.hpp"
#include "dualtrade/journal.hpp"
#include <iostream>
#include <stdexcept>
#include <syncstream>
#include <thread>

namespace dt {
std::string PublicApi::get(std::string path) const {
    auto reply = http.send(Request(std::move(path)));
    protocol::check_status(reply);
    if (reply.status != 200) throw std::runtime_error("public HTTP " + std::to_string(reply.status));
    return std::move(reply.body);
}

std::int64_t PublicApi::clock_offset() const {
    const auto begin = now_ms();
    const auto stamp = server_time(market, get(market.time_path()));
    const auto end = now_ms();
    if (end < begin || end - begin > 3000) throw std::runtime_error("unreliable clock sample");
    return stamp - (begin + (end - begin) / 2);
}
Rules PublicApi::rules() const { return parse_rules(market, get(market.rules_path())); }
Quote PublicApi::quote() const {
    const auto begin = Clock::now();
    auto q = parse_quote(market, get(market.quote_path()));
    q.received = begin;
    return q;
}

Gateway::Gateway(PublicApi api, Keys keys) : api_(std::move(api)), keys_(std::move(keys)) {
    if (api_.market.live_data()) throw std::invalid_argument("live data cannot create a trading gateway");
    if (!api_.market.supports_trading()) throw std::invalid_argument("trading unsupported");
}

Reply Gateway::call(Action action, const Order& order) {
    if (synced_ == Clock::time_point{} || Clock::now() - synced_ > std::chrono::minutes(3)) {
        offset_ = api_.clock_offset();
        synced_ = Clock::now();
    }
    auto request = sign(api_.market, keys_, action, order, now_ms() + offset_);
    return api_.http.send(request);
}

void Gateway::authenticate() {
    const auto& m = api_.market;
    check_account(m, Action::account, call(Action::account, {}));
    if (m.traits().perpetual) check_account(m, Action::mode, call(Action::mode, {}));
}

AccountSnapshot Gateway::account_snapshot() {
    const auto& m=api_.market;
    const auto start=Clock::now();
    auto balances=call(Action::account,{});
    check_account(m,Action::account,balances);
    if (m.traits().perpetual) check_account(m,Action::mode,call(Action::mode,{}));
    std::optional<Reply> positions;
    if (m.traits().separate_positions) positions=call(Action::positions,{});
    auto result=m.adapter().snapshot(m,balances,positions ? &*positions : nullptr);
    result.started=start;
    result.completed=Clock::now();
    return result;
}

const Rules& Gateway::prepare() {
    ready_ = false;
    prepared_ = Clock::now();
    rules_ = api_.rules();
    authenticate();
    ready_ = true;
    return rules_;
}

bool Gateway::refresh_from(const Gateway& src) noexcept {
    if (!ready_ || !src.preparation_current(Clock::now()) || src.prepared_<=prepared_ ||
        !api_.market.same_instrument(src.api_.market) || rules_!=src.rules_ ||
        keys_.key!=src.keys_.key || keys_.secret!=src.keys_.secret ||
        keys_.passphrase!=src.keys_.passphrase) return false;
    offset_=src.offset_;
    synced_=src.synced_;
    prepared_=src.prepared_;
    return true;
}

Report Gateway::query(const Order& order) {
    auto state = parse_report(api_.market, Action::query, order, call(Action::query, order));
    if (state.state==State::unknown || state.state==State::accepted)
        throw ApiError("inconclusive order query");
    if (const auto* known=orders_.find(order.id); known && state.filled<known->report.filled)
        throw ApiError("order query has stale cumulative fill");
    orders_.apply(order, state);
    return orders_.at(order.id).report;
}

void Gateway::sync_orders(const OnOrder& changed) {
    if (!api_.market.adapter().pending) throw ApiError("pending orders unsupported");
    recover(changed);
}

std::size_t Gateway::restore(const Journal& journal, const OnOrder& changed) {
    if (synchronizing_) throw ApiError("nested order synchronization");
    recovery_required_=true;
    journal_unread_=true;
    if (!api_.market.same_instrument(journal.market())) throw ApiError("journal market mismatch");
    auto records=journal.unresolved(); // release file lock before any network I/O
    for (const auto& row:records) {
        if (auto* known=orders_.find(row.id)) {
            if (known->report.filled<row.filled)
                throw ApiError("restore the journal into a fresh gateway");
        } else {
            // The journal stores no original price, quantity or side. Only
            // query by ID. An absent order is never evidence for a new POST.
            orders_.apply(Order{row.id},{State::unknown,row.filled});
        }
    }
    journal_unread_=false;
    recover(changed);
    return records.size();
}

void Gateway::recover(const OnOrder& changed) {
    if (journal_unread_) throw ApiError("journal restore required");
    if (synchronizing_) throw ApiError("nested order synchronization");
    recovery_required_=true;
    synchronizing_=true;
    struct Reset { bool& flag; ~Reset() { flag=false; } } reset{synchronizing_};
    const OnOrder notify=changed ? changed : [](const ManagedOrder&){};
    auto known = orders_.active();
    if (api_.market.adapter().pending)
        apply_pending(api_.market, orders_, call(Action::pending, {}), notify);
    // Pending orders exclude those that closed while the socket was down.
    for (const auto& order : known) {
        auto before = orders_.at(order.id).report;
        auto current = query(order);
        if (current.state != before.state || current.filled != before.filled)
            notify(orders_.at(order.id));
    }
    recovery_required_=false;
}

static void uncertain(const Order& order, const char* operation, const std::exception& error) {
    std::osyncstream(std::cerr) << operation << " unconfirmed id=" << order.id
                               << " reason=" << error.what() << '\n';
}

Report Gateway::reconcile(const Order& order, Report previous, bool closing) {
    // Only GET is retried. Missing immediately after a timeout is not proof of rejection.
    for (int attempt = 0; attempt < 3; ++attempt) {
        if (attempt) std::this_thread::sleep_for(std::chrono::milliseconds(100 * attempt));
        try {
            auto current = query(order);
            if (current.filled < previous.filled) continue;
            if (terminal(current.state) || !closing) return current;
            previous = current;
        } catch (const Throttled&) {
            recovery_required_=true;
            throw;
        } catch (const std::exception& e) {
            uncertain(order, "query", e);
        }
    }
    recovery_required_=true;
    return {State::unknown, previous.filled};
}

Report Gateway::cancel(const Order& order, Report previous) {
    if (auto* known = orders_.find(order.id)) {
        if (terminal(known->report.state)) return known->report;
        if (known->report.filled > previous.filled) previous = known->report;
    }
    if (terminal(previous.state)) return previous;
    check_id(order.id);
    // A cancel by ID may be the first observation after a process restart.
    if (!orders_.find(order.id)) orders_.apply(order,previous);
    std::exception_ptr unconfirmed;
    try {
        auto reply = call(Action::cancel, order);
        auto ack = parse_report(api_.market, Action::cancel, order, reply);
        if (terminal(ack.state) && ack.filled >= previous.filled) {
            orders_.apply(order, ack);
            return orders_.at(order.id).report;
        }
    } catch (const Throttled&) {
        recovery_required_=true;
        throw;
    } catch (const std::exception&) {
        unconfirmed=std::current_exception();
    }
    // A cancellation rejection can race with a terminal push. Report an
    // error only when the authoritative query could not settle the order.
    auto result=reconcile(order,previous,true);
    if (unconfirmed && !terminal(result.state)) {
        try {std::rethrow_exception(unconfirmed);}
        catch (const std::exception& e) {uncertain(order,"cancel",e);}
    }
    return result;
}

void Gateway::validate_place(const Order& order, const Quote& quote) const {
    const auto now = Clock::now();
    if (recovery_required_) throw ApiError("new orders paused until recover() succeeds");
    if (!preparation_current(now))
        throw std::runtime_error("refresh rules and account with prepare() first");
    if (quote.source != api_.market.key()) throw ApiError("unbound or wrong instrument quote");
    check_order(api_.market, order, rules_, quote);
    if (orders_.find(order.id)) throw std::invalid_argument("duplicate client ID");
    if (now < next_order_) throw std::runtime_error("demo placement limit (5/s)");
}

Block Gateway::check_admission(const Order& o,const Quote& q,Clock::time_point at) const noexcept {
    if (recovery_required_ || !preparation_current(at)) return Block::recovering;
    if (orders_.find(o.id) || q.source!=api_.market.key()) return Block::invalid;
    if (at<next_order_) return Block::risk;
    if (q.received>at || q.received<at-safety::stale) return Block::stale;
    return order_error(api_.market,o,rules_,q,at) ? Block::invalid : Block::none;
}

void Gateway::register_place(const Order& order,Clock::time_point admitted) {
    orders_.submit(order);
    next_order_ = admitted + execution::interval;
}

Report Gateway::place(const Order& order, const Quote& quote) {
    validate_place(order, quote);
    // Build before recording the attempt. Any send error after this point is ambiguous.
    auto request = sign(api_.market, keys_, Action::place, order, now_ms() + offset_);
    register_place(order,Clock::now());
    try {
        auto reply = api_.http.send(request);
        auto report = parse_report(api_.market, Action::place, order, reply);
        orders_.apply(order, report);
        if (report.state==State::unknown) recovery_required_=true;
        return orders_.at(order.id).report;
    } catch (const Throttled&) {
        recovery_required_=true;
        throw;
    } catch (const Refused& e) {
        std::osyncstream(std::cerr) << "place rejected id=" << order.id << " " << e.what() << '\n';
        orders_.apply(order, {State::rejected, 0});
        return {State::rejected, 0};
    } catch (const std::exception& e) {
        uncertain(order, "place", e);
        return reconcile(order, {}, false);
    }
}

Report Gateway::cycle(const Order& order, const Quote& quote) {
    auto state = place(order, quote);
    if (terminal(state.state)) return state;
    if (state.state != State::unknown) {
        try {
            auto current = query(order);
            if (current.filled >= state.filled) state = current;
        } catch (const Throttled&) {
            recovery_required_=true;
            throw;
        } catch (const std::exception& e) {
            uncertain(order, "pre-cancel query", e);
        }
    }
    // Even if all reads failed, try a targeted cancel for this one new ID.
    return cancel(order, state);
}
} // namespace dt
