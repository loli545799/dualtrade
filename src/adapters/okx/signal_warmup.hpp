#pragma once
#include "strategy/dispatch_strategy.hpp"
#include "dualtrade/ws_orders.hpp"
namespace dt::strategy {
// Only a const signal generator is reachable from the warmer. Its local
// intent buffer, parser input, encoder and wire storage never reach a port.
class SignalWarmup {
    const Market& market_;
    Rules rules_;
    WsOrderCodec codec_;
    WsFrame bytes_;
    Intents scratch_;
    boost::static_string<1024> recent_;
public:
    SignalWarmup(const Market& m,Rules r):market_(m),rules_(r),codec_(m,r) {}
    void remember(std::string_view frame) noexcept {
        recent_.clear();
        if (frame.size()<=recent_.capacity()) recent_.assign(frame.data(),frame.size());
    }
    template<Strategy S> bool run(const S& s) noexcept {
        if constexpr (Warmable<S> || requires(const S& v,const Quote& q){v.warm(q);}) {
            Quote q;
            if (recent_.empty() || try_quote(market_,recent_,q)!=WireStatus::ok) return false;
            auto child=[&] {
                if constexpr (Warmable<S>) return s.warm(q,rules_);
                else return s.warm(q);
            }();
            scratch_.clear();
            if (!scratch_.push({Operation::place,0,child,{}})) return false;
            auto order=materialize(scratch_.values().front().child);
            if (order_error(market_,order,rules_,q,q.received)) return false;
            codec_.encode(bytes_,Action::place,order,now_ms());
            return true;
        }
        return false;
    }
};
} // namespace dt::strategy
