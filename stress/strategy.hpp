#pragma once
#include "common.hpp"
#include "dualtrade/strategy.hpp"
namespace lab {
using namespace dt;
using namespace dt::strategy;
struct Load {
    View mode;
    unsigned rate,burst,period;
    explicit Load(Args& a):mode(a.get("--mode","read")),rate(a.num("--rate",500,1000000)),
        burst(a.num("--burst",8,16,1)),period(a.num("--period-ms",100,60000,1)) {
        if (mode!="read" && mode!="chase" && mode!="burst" && mode!="twap")
            throw std::invalid_argument("mode");
    }
};
struct Stress {
    static constexpr View name="stress";
    const Load* config{};
    Time next{};
    unsigned cycles{};
    explicit Stress(Parameters) {}
    void on_book(Context&,const DepthBook&,BookEvent) noexcept {}
    void on_trade(Context&,const Trade&) noexcept {}
    void on_quote(Context& c,const Quote&) noexcept { if (c.now()>=next) fire(c); }
    void on_timer(Context& c) noexcept { if (c.now()>=next) fire(c); }
    void fire(Context& c) noexcept {
        if (!c.trading_status().ready()) return;
        const auto& q=c.quote();
        const auto& r=c.rules();
        if (config->mode=="twap") {
            if (!cycles++) c.submit_parent({1,Algorithm::twap,Side::buy,8*r.min_qty,
                q.ask,r.min_qty,c.now(),c.now()+2s,8,1,true});
            return;
        }
        const bool burst=config->mode=="burst";
        // Rate denotes placements/s across all eight products. A timer can
        // replenish against the last fresh BBO even in a quiet recording.
        unsigned n=std::min(execution::active,burst ? config->burst : config->rate ? 4u : 8u);
        auto step=burst ? std::chrono::nanoseconds(config->period*1000000LL) :
            config->rate ? std::chrono::nanoseconds(8000000000LL*n/config->rate) : 1ms;
        if (next==Time{} || c.now()-next>step) next=c.now();
        next+=step;
        c.set_timer(next);
        auto cancel=[&] {
            for (auto& old:c.orders()) if (!c.cancel(old.id)) break;
        };
        if (!burst) cancel();
        if (c.orders().size()+n<=execution::active) {
            auto buy=++cycles%2;
            for (unsigned i=0;i<n;++i)
                if (!c.place({buy ? Side::buy : Side::sell,buy ? q.bid : q.ask,r.min_qty,OrderType::post_only})) break;
        }
        // In burst tests old cancels arrive behind queued placements.
        if (burst) cancel();
    }
};
} // namespace lab
