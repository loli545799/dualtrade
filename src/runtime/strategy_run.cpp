#include "strategy_run.hpp"
#include "adapters/sessions.hpp"

namespace dt::strategy {
// Resolve the transport and execution mode once, before any network or
// worker startup. An unsupported batch must not partially start sessions.
void run(std::span<const Symbol> symbols,const Options& o,const Keys* keys) {
    if (int(o.lanes.shadow)+o.paper+bool(keys)!=1) throw ApiError("invalid strategy mode");
    const auto mode=keys ? ExecutionMode::demo : o.paper ? ExecutionMode::paper : ExecutionMode::shadow;
    if (symbols.empty()) throw std::invalid_argument("invalid multi options");
    SessionRunner start=nullptr;
    for (const auto& s:symbols) {
        if (keys && s.market.live_data()) throw ApiError("live data cannot submit orders");
        const auto binding=sessions(s.market).strategy;
        if (!binding || (start && binding!=start))
            throw std::invalid_argument("incompatible strategy session");
        start=binding;
    }
    start(symbols,o,mode,keys);
}
} // namespace dt::strategy
