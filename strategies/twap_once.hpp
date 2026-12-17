#pragma once
#include "sample.hpp"
namespace dt::strategy {
struct TwapOnce {
    static constexpr std::string_view name="twap_once";
    Parameters p;
    bool sent{};
    explicit TwapOnce(Parameters params):p(params) {}
    void on_quote(Context& c,const Quote& q) noexcept {
        if (sent || !c.trading_status().ready()) return;
        auto& r=c.rules();
        auto lot=Sample(p).warm(q,r).size;
        if (lot>INT64_MAX/Fixed(p.slices)) return;
        auto qty=p.quantity ? p.quantity : lot*p.slices;
        bool buy=p.side==Side::buy;
        auto cap=__int128_t(buy ? q.ask:q.bid)*(buy ? 101:99)/100/r.tick*r.tick;
        if (cap>INT64_MAX) return;
        sent=c.submit_parent({1,p.algo,p.side,qty,p.limit ? p.limit : Fixed(cap),
            p.display ? p.display : lot,c.now(),c.now()+std::chrono::milliseconds(p.duration_ms),
            p.slices,p.ticks,p.sweep});
    }
};
} // namespace dt::strategy
