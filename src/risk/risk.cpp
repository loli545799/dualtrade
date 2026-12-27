#include <dualtrade/risk/checks.hpp>

namespace dt {
bool valid_id(std::string_view id) noexcept {
    if (id.size() != 26 || !id.starts_with("dt")) return false;
    // A fixed-size reduction lets the compiler vectorize the hex check.
    unsigned bad = 0;
    for (unsigned char c : id.substr(2))
        bad |= (unsigned(c - '0') > 9u) & (unsigned(c - 'a') > 5u);
    return !bad;
}

void check_id(std::string_view id) {
    if (!valid_id(id)) throw std::invalid_argument("invalid dualtrade client ID");
}

namespace risk {
const char* market_error(const Market& m,const Order& o,const Rules& r,const Quote& q,
                         Clock::time_point now) noexcept {
    if (name(o.type).empty() || (o.type!=OrderType::post_only && !m.supports_limit_orders()))
        return "unsupported order type";
    if (q.source.exchange && q.source != m.key()) return "quote instrument mismatch";
    if (!(o.side == Side::buy || o.side == Side::sell)) return "invalid side";
    if (o.reduce_only && !m.perpetual()) return "reduce-only is for perpetuals";
    if (!(r.tick > 0 && r.step > 0 && r.contract > 0 && r.min_qty > 0 &&
          r.min_notional >= 0 && r.max_notional >= 0)) return "missing rules";
    if (!(q.bid > 0 && q.ask > q.bid && fresh(q,now))) return "invalid or stale quote";
    if (!(o.price > 0 && o.price % r.tick == 0 && o.price >= r.min_px &&
        (!r.max_px || o.price <= r.max_px))) return "price outside tick or range";
    if (!(o.size >= r.min_qty && o.size <= r.max_qty && o.size % r.step == 0)) return "invalid size or step";
    return nullptr;
}

// Positive Fixed operands fit in 63 bits. The deviation and both scaled
// limits fit into 128 bits. An overflowing product is above any cap.
using U=__uint128_t;
static bool within_deviation(Fixed price,Fixed ref) noexcept {
    if (price<=0 || ref<=0) return false;
    const auto diff=price>ref ? price-ref : ref-price;
    return U(diff)*100<=U(ref)*safety::deviation_pct;
}
// Parent and child admission validate signed inputs before widening them.
static bool notional_within_cap(Fixed price,Fixed size,Fixed contract,Fixed cap,U& total) noexcept {
    return !__builtin_mul_overflow(U(price)*U(size),U(contract),&total) && total<=U(cap)*unit*unit;
}
bool parent_within_limits(Fixed price,Fixed quantity,Fixed contract,Fixed reference) noexcept {
    static_assert(safety::parent_cap>0);
    U total;
    return quantity>0 && contract>0 && within_deviation(price,reference) &&
           notional_within_cap(price,quantity,contract,safety::parent_cap,total);
}
const char* limit_error(const Order& o,const Rules& r,Fixed reference) noexcept {
    if (!within_deviation(o.price,reference)) return "price deviation exceeds 3%";
    U total;
    const auto cap = r.max_notional ? std::min(demo_cap, r.max_notional) : demo_cap;
    if (o.size<=0 || r.contract<=0 || cap<=0 || !notional_within_cap(o.price,o.size,r.contract,cap,total))
        return "above demo notional cap";
    if (!(total >= U(r.min_notional)*unit*unit)) return "below minimum notional";
    return nullptr;
}
} // namespace risk

static const char* validate(const Market& m,const Order& o,const Rules& r,const Quote& q,
                            bool passive,Clock::time_point now) noexcept {
    if (!valid_id(o.id)) return "invalid dualtrade client ID";
    if (auto error=risk::market_error(m,o,r,q,now)) return error;
    const bool buy=o.side==Side::buy;
    if (passive && !(buy ? o.price<q.ask : o.price>q.bid)) return "post-only would cross";
    // A sweep's executable reference is the opposite best quote.
    const auto ref=passive ? (buy ? q.bid : q.ask) : (buy ? q.ask : q.bid);
    return risk::limit_error(o,r,ref);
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
} // namespace dt
