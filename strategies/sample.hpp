#pragma once
#include "dualtrade/strategy.hpp"
#include <algorithm>

namespace dt::strategy {
// Same target as sample_order. Reject before narrowing instead of throwing.
struct Sample {
    static constexpr std::string_view name="sample";
    explicit Sample(const Parameters&) {}
    ChildRequest warm(const Quote& q,const Rules& r) const noexcept {
        using U=__uint128_t;
        if (r.tick<=0 || r.step<=0 || r.contract<=0 || q.bid<=0 || r.min_qty<=0) return {};
        auto px=Fixed(U(q.bid)*99/100/r.tick*r.tick);
        U lot;
        if (!px || __builtin_mul_overflow(U(px)*r.step,U(r.contract),&lot)) return {};
        U target=U(std::max(r.min_notional,5*unit))*unit*unit;
        auto lots=std::max((target-1)/lot+1,(U(r.min_qty)-1)/r.step+1);
        if (r.max_qty<=0 || lots>U(r.max_qty/r.step)) return {};
        return {Side::buy,px,Fixed(lots)*r.step,OrderType::post_only};
    }
    void on_quote(Context& c,const Quote& q) noexcept {
        if (c.trading_status().ready() && c.orders().empty()) c.place(warm(q,c.rules()));
    }
};
} // namespace dt::strategy
