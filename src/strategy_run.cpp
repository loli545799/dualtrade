#include "strategy_run.hpp"
#include "dualtrade/builtin.hpp"

namespace dt::strategy {
// Resolve the transport and execution mode once, before any network or
// worker startup. An unsupported batch must not partially start sessions.
void run(std::span<const Symbol> symbols,const Options& o,const Keys* keys) {
    if (int(o.lanes.shadow)+o.paper+bool(keys)!=1) throw ApiError("invalid strategy mode");
    const auto mode=keys ? ExecutionMode::demo : o.paper ? ExecutionMode::paper : ExecutionMode::shadow;
    for (const auto& s:symbols) {
        if (keys && s.market.live_data()) throw ApiError("live data cannot submit orders");
        require_okx_session(s.market);
    }
    run_okx(symbols,o,mode,keys);
}
} // namespace dt::strategy
