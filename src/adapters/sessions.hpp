#pragma once
#include "dualtrade/builtin.hpp"
#include "dualtrade/depth.hpp"
#include "okx/ws_cycle.hpp"
#include "runtime/strategy_run.hpp"

namespace dt {
namespace strategy {
void run_okx(std::span<const Symbol>,const Options&,ExecutionMode,const Keys*);
}
// Keep optional network bindings out of the offline trading library.
struct OkxSessions {
    static constexpr auto feed=okx_feed;
    static constexpr auto watch=watch_orders;
    static constexpr auto cycle=ws_cycle;
    static constexpr auto strategy=dt::strategy::run_okx;
};
struct SessionOps {
    void (*feed)(const Market&, const FeedHandler&, unsigned){};
    void (*watch)(const Market&, const Keys&, OrderManager&, std::chrono::seconds,
                  const std::function<void()>&, const OnOrder&, unsigned){};
    void (*cycle)(const Market&, const Keys&, int, unsigned, WsLoopOptions){};
    strategy::SessionRunner strategy{};
};

inline SessionOps sessions(const Market& market) {
    SessionOps ops;
    Exchanges::visit(market,[&]<class A> {
        if constexpr (requires { A::Sessions::feed; }) ops.feed=A::Sessions::feed;
        if constexpr (requires { A::Sessions::watch; }) ops.watch=A::Sessions::watch;
        if constexpr (requires { A::Sessions::cycle; }) ops.cycle=A::Sessions::cycle;
        if constexpr (requires { A::Sessions::strategy; }) ops.strategy=A::Sessions::strategy;
    });
    return ops;
}
} // namespace dt
