#include "dualtrade/orders.hpp"
#include <boost/multiprecision/cpp_int.hpp>
#include <openssl/rand.h>
#include <algorithm>

namespace dt {
using Wide = boost::multiprecision::int256_t;

static void check(bool valid, const char* reason) {
    if (!valid) throw std::invalid_argument(reason);
}

ClientId make_client_id() {
    unsigned char bytes[12];
    if (RAND_bytes(bytes, sizeof bytes) != 1) throw std::runtime_error("order ID generation failed");
    constexpr char hex[] = "0123456789abcdef";
    ClientId id = "dt";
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

static const char* validate(const Market& m,const Order& o,const Rules& r,const Quote& q,
                            bool passive,Clock::time_point now) noexcept {
    if (!valid_id(o.id)) return "invalid dualtrade client ID";
    if (name(o.type).empty() || (!okx(m.venue) && o.type!=OrderType::post_only)) return "unsupported order type";
    if (q.source.exchange && q.source != m.key()) return "quote instrument mismatch";
    if (!(o.side == Side::buy || o.side == Side::sell)) return "invalid side";
    if (o.reduce_only && !m.traits().perpetual) return "reduce-only is for perpetuals";
    if (!(r.tick > 0 && r.step > 0 && r.contract > 0 && r.min_qty > 0 &&
          r.min_notional >= 0 && r.max_notional >= 0)) return "missing rules";
    if (!(q.bid > 0 && q.ask > q.bid && q.received <= now &&
          q.received >= now - safety::stale)) return "invalid or stale quote";
    if (!(o.price > 0 && o.price % r.tick == 0 && o.price >= r.min_px &&
        (!r.max_px || o.price <= r.max_px))) return "price outside tick or range";
    if (!(o.size >= r.min_qty && o.size <= r.max_qty && o.size % r.step == 0)) return "invalid size or step";
    const bool buy = o.side == Side::buy;
    if (passive && !(buy ? o.price < q.ask : o.price > q.bid)) return "post-only would cross";
    // A sweep's executable reference is the opposite best quote.
    const auto ref = passive ? (buy ? q.bid : q.ask) : (buy ? q.ask : q.bid);
    // Positive Fixed operands fit in 63 bits. The deviation and the two
    // scaled limits fit into 128 bits. An overflowing product is above any cap.
    using U = __uint128_t;
    const auto diff = o.price>ref ? o.price-ref : ref-o.price;
    if (!(U(diff)*100 <= U(ref)*safety::deviation_pct)) return "price deviation exceeds 3%";
    U total;
    const bool overflow=__builtin_mul_overflow(U(o.price)*U(o.size), U(r.contract), &total);
    const auto cap = r.max_notional ? std::min(demo_cap, r.max_notional) : demo_cap;
    if (overflow || total > U(cap)*unit*unit) return "above demo notional cap";
    if (!(total >= U(r.min_notional)*unit*unit)) return "below minimum notional";
    return nullptr;
}

const char* order_error(const Market& m,const Order& o,const Rules& r,const Quote& q,Clock::time_point now) noexcept {
    return validate(m,o,r,q,o.type==OrderType::post_only,now);
}
void check_order(const Market& m, const Order& o, const Rules& r, const Quote& q) {
    if (auto error=order_error(m,o,r,q,Clock::now())) throw std::invalid_argument(error);
}

void check_paper_ioc(const Market& m, const Order& o, const Rules& r, const Quote& q) {
    if (auto error=validate(m,o,r,q,false,Clock::now())) throw std::invalid_argument(error);
}

Order sample_order(const Market& m, const Rules& r, const Quote& q, ClientId id) {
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
