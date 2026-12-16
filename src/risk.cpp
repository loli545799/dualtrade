#include "dualtrade/orders.hpp"
#include <boost/multiprecision/cpp_int.hpp>
#include <openssl/rand.h>
#include <algorithm>

namespace dt {
using Wide = boost::multiprecision::int256_t;

static void check(bool valid, const char* reason) {
    if (!valid) throw std::invalid_argument(reason);
}

std::string new_id() {
    unsigned char bytes[12];
    if (RAND_bytes(bytes, sizeof bytes) != 1) throw std::runtime_error("order ID generation failed");
    constexpr char hex[] = "0123456789abcdef";
    std::string id = "dt";
    id.reserve(26);
    for (auto b : bytes) {
        id += hex[b >> 4];
        id += hex[b & 15];
    }
    return id;
}

bool valid_id(std::string_view id) noexcept {
    if (id.size() != 26 || !id.starts_with("dt")) return false;
    // A fixed-size reduction lets the compiler vectorize the hex check.
    unsigned bad = 0;
    for (unsigned char c : id.substr(2))
        bad |= (unsigned(c - '0') > 9u) & (unsigned(c - 'a') > 5u);
    return !bad;
}

void check_id(std::string_view id) {
    check(valid_id(id), "invalid dualtrade client ID");
}

static void validate(const Market& m, const Order& o, const Rules& r, const Quote& q, bool passive) {
    check_id(o.id);
    check(!q.source.exchange || q.source == m.key(), "quote instrument mismatch");
    check(o.side == Side::buy || o.side == Side::sell, "invalid side");
    check(!o.reduce_only || m.traits().perpetual, "reduce-only is for perpetuals");
    check(r.tick > 0 && r.step > 0 && r.contract > 0 && r.min_qty > 0 &&
          r.min_notional >= 0 && r.max_notional >= 0, "missing rules");
    auto now = Clock::now();
    check(q.bid > 0 && q.ask > q.bid && q.received <= now &&
          q.received >= now - std::chrono::seconds(2), "invalid or stale quote");
    check(o.price > 0 && o.price % r.tick == 0 && o.price >= r.min_px &&
        (!r.max_px || o.price <= r.max_px), "price outside tick or range");
    check(o.size >= r.min_qty && o.size <= r.max_qty && o.size % r.step == 0, "invalid size or step");
    const bool buy = o.side == Side::buy;
    if (passive) check(buy ? o.price < q.ask : o.price > q.bid, "post-only would cross");
    // A sweep's executable reference is the opposite best quote.
    const auto ref = passive ? (buy ? q.bid : q.ask) : (buy ? q.ask : q.bid);
    // Positive Fixed operands fit in 63 bits. The deviation and the two
    // scaled limits fit into 128 bits. An overflowing product is above any cap.
    using U = __uint128_t;
    const auto diff = o.price>ref ? o.price-ref : ref-o.price;
    check(U(diff)*100 <= U(ref)*3, "price deviation exceeds 3%");
    U total;
    const bool overflow=__builtin_mul_overflow(U(o.price)*U(o.size), U(r.contract), &total);
    const auto cap = r.max_notional ? std::min(demo_cap, r.max_notional) : demo_cap;
    check(!overflow && total <= U(cap)*unit*unit, "above demo notional cap");
    check(total >= U(r.min_notional)*unit*unit, "below minimum notional");
}

void check_order(const Market& m, const Order& o, const Rules& r, const Quote& q) {
    validate(m, o, r, q, true);
}

void check_paper_ioc(const Market& m, const Order& o, const Rules& r, const Quote& q) {
    validate(m, o, r, q, false);
}

Order sample_order(const Market& m, const Rules& r, const Quote& q, std::string id) {
    check(r.tick > 0 && r.step > 0 && r.contract > 0 && q.bid > 0, "invalid instrument");
    const auto px = Fixed(Wide(q.bid) * 99 / 100 / r.tick * r.tick);
    check(px > 0, "sample price too low");
    const auto per_lot = Wide(px) * r.step * r.contract;
    const auto target = Wide(std::max(r.min_notional, 5 * unit)) * unit * unit;
    const auto lots = std::max((target + per_lot - 1) / per_lot,
                               (Wide(r.min_qty) + r.step - 1) / r.step);
    check(lots * r.step <= r.max_qty, "sample size too large");
    Order o{std::move(id), Side::buy, px, Fixed(lots * r.step)};
    check_order(m, o, r, q);
    return o;
}

Report paper_match(const Order& o, Report previous, const Quote& q) {
    if (terminal(previous.state)) return previous;
    check(previous.filled >= 0 && previous.filled < o.size, "invalid paper order");
    const bool buy = o.side == Side::buy;
    if (buy ? q.ask > o.price : q.bid < o.price) return previous;
    auto available = buy ? q.ask_size : q.bid_size;
    check(available > 0, "empty liquidity");
    auto filled = previous.filled + std::min(available, o.size - previous.filled);
    return {filled == o.size ? State::filled : State::partial, filled};
}
} // namespace dt
