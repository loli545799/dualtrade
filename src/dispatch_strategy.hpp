#pragma once
#include "parent.hpp"
#include "shadow_port.hpp"
#include "contention.hpp"
#include "../strategies/twap_once.hpp"
#include "../strategies/imbalance.hpp"
#include <variant>
namespace dt::strategy {
using Registry=StrategyRegistry<Sample,TwapOnce,Imbalance>;
struct Timer {};
using Input=std::variant<Quote,BookEvent,Trade,ExecEvent,ParentEvent,FeedStatus,TradingStatus,Timer,Command>;
inline std::int64_t nanos(Clock::duration d) noexcept {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(d).count();
}
struct Metrics {
    profile::Contention contention;
    profile::Histogram<> latency,idle[5],callbacks[9],large;
    std::uint64_t over[9]{},rejected{},orders{},epochs{},warm{};
    static constexpr std::string_view names[]={"on_quote","on_book","on_trade","on_exec","on_parent",
        "on_feed","on_status","on_timer","on_command"};
    void merge(const Metrics& m) {
        latency.merge(m.latency);
        contention.merge(m.contention);
        large.merge(m.large);
        for (int i=0;i<5;++i) idle[i].merge(m.idle[i]);
        for (int i=0;i<9;++i) {callbacks[i].merge(m.callbacks[i]);over[i]+=m.over[i];}
        rejected+=m.rejected; orders+=m.orders; epochs+=m.epochs; warm+=m.warm;
    }
    void print(std::ostream& out,std::string_view symbol) const {
        contention.print(out,symbol);
        latency.print(out,symbol,"t0-t2");
        large.print(out,symbol,"on_book_200");
        for (int i=0;i<5;++i) idle[i].print(out,symbol,"idle"+std::to_string(i));
        for (int i=0;i<9;++i) if (callbacks[i].count()) {
            callbacks[i].print(out,symbol,names[i]);
            out<<"BUDGET "<<symbol<<" callback="<<names[i]<<" exceeded="<<over[i]<<'\n';
        }
        out<<"DECISIONS "<<symbol<<" orders="<<orders<<" rejected="<<rejected<<" epochs="<<epochs<<" warm="<<warm<<'\n';
    }
};

template<Strategy S> struct Dispatcher {
    const Market& market;
    Rules rules;
    Parameters params;
    S strategy;
    DepthBook book;
    Quote quote{};
    PositionBook position{};
    std::array<WorkingOrder,safety::working> working{};
    unsigned active{};
    TradingStatus status;
    Intents intents;
    Time timer=Time::max();
    Dispatcher(const Market& m,Rules r,Parameters p):market(m),rules(r),params(p),strategy(p),book(m) {
        if constexpr (Books<S>) if (p.incremental) book.track_changes(p.levels);
    }

    template<class T> void deliver(const T& e,Time now,Metrics* stats,unsigned rows=0) noexcept {
        intents.clear();
        Context c(now,rules,quote,book,position,{working.data(),active},status,intents,timer);
        auto measure=[&](unsigned i,auto call) {
            if (!stats) {call();return;}
            auto begin=Clock::now();
            call();
            auto elapsed=nanos(Clock::now()-begin);
            stats->callbacks[i].add(elapsed);
            stats->over[i]+=elapsed>params.budget_ns;
            if (i==1 && rows>=200) stats->large.add(elapsed);
        };
        if constexpr (std::same_as<T,Quote>) {
            quote=e;
            if constexpr (requires{strategy.on_quote(c,e);}) measure(0,[&]{strategy.on_quote(c,e);});
        } else if constexpr (std::same_as<T,BookEvent>) {
            if constexpr (Books<S>) measure(1,[&]{strategy.on_book(c,book,e);});
        } else if constexpr (std::same_as<T,Trade>) {
            if constexpr (Trades<S>) measure(2,[&]{strategy.on_trade(c,e);});
        } else if constexpr (std::same_as<T,ExecEvent>) {
            if constexpr (requires{strategy.on_exec(c,e);}) measure(3,[&]{strategy.on_exec(c,e);});
        } else if constexpr (std::same_as<T,ParentEvent>) {
            if constexpr (requires{strategy.on_parent(c,e);}) measure(4,[&]{strategy.on_parent(c,e);});
        } else if constexpr (std::same_as<T,FeedStatus>) {
            if constexpr (requires{strategy.on_status(c,e);}) measure(5,[&]{strategy.on_status(c,e);});
        } else if constexpr (std::same_as<T,TradingStatus>) {
            // Notifications describe transitions. Context already holds the latest state.
            if constexpr (requires{strategy.on_status(c,e);}) measure(6,[&]{strategy.on_status(c,e);});
        } else if constexpr (std::same_as<T,Timer>) {
            timer=Time::max();
            if constexpr (requires{strategy.on_timer(c);}) measure(7,[&]{strategy.on_timer(c);});
        } else if constexpr (std::same_as<T,Command>) {
            if constexpr (requires{strategy.on_command(c,e);}) measure(8,[&]{strategy.on_command(c,e);});
        }
    }
};
} // namespace dt::strategy
