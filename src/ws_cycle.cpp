#include "ws_cycle.hpp"
#include "dualtrade/builtin.hpp"
#include "dualtrade/journal.hpp"
#include "dualtrade/ws_orders.hpp"

#include <chrono>
#include <iostream>

namespace dt {
namespace {
using namespace std::chrono;
using Time = Clock::time_point;

struct Sample {
    Order order;
    Time trigger{}, start{}, queued{}, ack{}, live{}, cancel{}, cancel_ack{}, end{};
    std::int64_t server_us{}, bbo_ms{}, local_us{};

    bool complete() const {
        return live != Time{} && ack != Time{} && cancel_ack != Time{} && end != Time{};
    }
};

auto elapsed(Time start, Time stop) {
    return duration_cast<nanoseconds>(stop - start).count() / 1000.0;
}

void print(const Market& m, const Sample& s) {
    std::cout << "WS_CYCLE " << name(m.venue) << " " << m.symbol << " id=" << s.order.id
        << " status=canceled filled=0"
        << " bbo_ms=" << s.bbo_ms << " local_us=" << s.local_us
        << " prepare_us=" << elapsed(s.trigger, s.start)
        << " enqueue_us=" << elapsed(s.trigger, s.queued)
        << " ack_us=" << elapsed(s.start, s.ack)
        << " live_us=" << elapsed(s.start, s.live)
        << " trigger_live_us=" << elapsed(s.trigger, s.live)
        << " cancel_ack_us=" << elapsed(s.cancel, s.cancel_ack)
        << " cancel_ws_us=" << elapsed(s.cancel, s.end)
        << " cycle_us=" << elapsed(s.start, s.end)
        << " server_us=" << s.server_us << '\n';
}

// A connection failure need not mean the order failed. Only consider the
// current batch's IDs, never retry a placement, and never touch unrelated orders.
void recover(Gateway& rest, const Order& order,bool cancel_attempted) {
    std::cerr << "WS interrupted, reconciling id=" << order.id << '\n';
    try {
        auto report = rest.query(order);
        if (terminal(report.state)) return;
    } catch (const Throttled&) {
        throw;
    } catch (const std::exception&) {
        // A just-submitted order may not be visible to REST yet.
    }
    if (cancel_attempted) {
        std::cerr<<"cancel already attempted, inspect order with recover, no automatic retry\n";
        return;
    }
    auto result = rest.cancel(order);
    if (!terminal(result.state) || result.filled)
        std::cerr << "inspect demo order id=" << order.id << " status=" << name(result.state)
                  << " filled=" << format(result.filled) << '\n';
}
} // namespace

void ws_cycle(const Market& market, const Keys& keys, int count,unsigned sources) {
    if (!okx(market) || count < 1 || count > 20)
        throw std::invalid_argument("invalid OKX demo batch");
    Https http(market);
    PublicApi api(market, http);
    Gateway gateway(api, keys);
    const auto rules = gateway.prepare();
    if (!rules.inst_id_code) throw std::runtime_error("missing OKX instrument code");
    gateway.sync_orders([](const ManagedOrder&){});
    if (gateway.orders().active_size()) throw std::runtime_error("existing dualtrade orders, skipped");
    gateway.orders().reserve(gateway.orders().size() + count, 1);

    Journal journal(market);
    const auto ids = journal.reserve(count);
    std::vector<Sample> samples(count);
    size_t index = 0;
    Time next{};
    auto done = [&] { return index == ids.size(); };
    auto active = [&] { return !done() && samples[index].start != Time{}; };
    auto advance = [&] {
        if (active() && samples[index].complete()) ++index;
    };
    WsHooks hooks;
    hooks.sources=sources;
    hooks.done = done;
    hooks.waiting = active;
    hooks.quote = [&](WsOrders& ws, const Quote& quote) {
        const auto trigger = Clock::now();
        if (active() || done() || trigger < next) return;
        auto& s = samples[index];
        s.trigger = trigger;
        s.bbo_ms = quote.exchange_ms;
        s.local_us = duration_cast<microseconds>(system_clock::now().time_since_epoch()).count();
        s.order = sample_order(market, rules, quote, ClientId(ids[index]));
        s.start = Clock::now();
        ws.place(s.order, quote);
        s.queued = Clock::now();
        next = trigger + 700ms;
    };
    hooks.ack = [&](WsOrders&, const WsAck& ack) {
        if (!active() || ack.id != ids[index]) return;
        auto& s = samples[index];
        if (ack.action == Action::place) {
            s.ack = Clock::now();
            s.server_us = ack.out_us - ack.in_us;
        } else s.cancel_ack = Clock::now();
        advance();
    };
    hooks.order = [&](WsOrders& ws, const ManagedOrder& entry) {
        if (!active() || entry.order.id != ids[index]) return;
        auto& s = samples[index];
        const auto state = entry.report.state;
        if (terminal(state)) {
            s.end = Clock::now();
            if (state != State::canceled || entry.report.filled || s.cancel == Time{})
                throw ApiError("unexpected terminal state; check demo order and position");
        } else if ((state == State::live || state == State::partial) && s.cancel == Time{}) {
            s.live = Clock::now();
            s.cancel = Clock::now();
            ws.cancel(entry.order.id);
        }
        advance();
    };

    auto persist = [&] {
        std::vector<JournalRecord> records;
        for (const auto& id : ids) {
            const auto* item = gateway.orders().find(id);
            if (item) records.push_back({id, std::string(name(item->report.state)), item->report.filled});
            else records.push_back({id, "unused"});
        }
        journal.append(records);
    };
    try {
        WsOrders::run(gateway, hooks, seconds(12 + 3 * count));
    } catch (const Throttled&) {
        persist();
        throw;
    } catch (...) {
        if (active()) {
            const auto* known = gateway.orders().find(ids[index]);
            if (known && !terminal(known->report.state)) {
                try {
                    recover(gateway, known->order,samples[index].cancel!=Time{});
                } catch (...) {
                    persist();
                    throw;
                }
            }
        }
        persist();
        throw;
    }
    persist();
    for (const auto& s : samples) print(market, s);
}
} // namespace dt
