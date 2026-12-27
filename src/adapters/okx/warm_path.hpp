#pragma once
#include "runtime/affinity.hpp"
#include "dualtrade/ws_orders.hpp"
#include <boost/asio/io_context.hpp>

namespace dt::okstream {
// This object cannot submit. It owns only a BBO copy, immutable rules, an
// encoder and scratch space. Never ask the order ID generator for a value.
class QuoteWarmup {
    const Market& market_;
    const Rules rules_;
    WsOrderCodec codec_;
    boost::static_string<4096> recent_;
    WsFrame scratch_;
    std::uint64_t runs_{}, skipped_{};
public:
    QuoteWarmup(const Market& m,const Rules& rules)
        :market_(m),rules_(rules),codec_(m,rules) {}
    void remember(std::string_view frame) {
        if (frame.size()>recent_.capacity()) {
            recent_.clear();
            return;
        }
        recent_.assign(frame.data(),frame.size());
    }
    bool warm() {
        if (recent_.empty()) return false;
        Quote q;
        if (try_quote(market_,{recent_.data(),recent_.size()},q)!=WireStatus::ok) {
            recent_.clear();
            ++skipped_;
            return false;
        }
        try {
            auto order=sample_order(market_,rules_,q,ClientId("dt000000000000000000000000"));
            codec_.encode(scratch_,Action::place,order,now_ms());
        } catch (const std::invalid_argument&) {
            // A rule failure on a stale input must not disturb the live session.
            recent_.clear();
            ++skipped_;
            return false;
        }
        ++runs_;
        return true;
    }
    std::uint64_t runs() const {return runs_;}
    std::uint64_t skipped() const {return skipped_;}
};

// No per-tick timer or posted handler. Never repay missed intervals with
// catch-up work. Polling must still dispatch the deadline and watchdog.
inline void run_ws_loop(boost::asio::io_context& io,const bool& stopped,
                        WsLoopOptions options,QuoteWarmup* warmer) {
    if (options.busy_poll) profile::require_pinned();
    if (!options.warm_us) {
        if (!options.busy_poll) io.run();
        else while (!io.stopped()) io.poll();
        return;
    }
    if (!warmer) throw std::invalid_argument("missing warm path");
    auto period=std::chrono::microseconds(options.warm_us);
    auto next=Clock::now()+period;
    while (!io.stopped()) {
        if (options.busy_poll) io.poll();
        else if (Clock::now()>=next) io.poll_one();
        else io.run_one_until(next);
        auto now=Clock::now();
        if (now<next) continue;
        if (!stopped && !io.stopped()) warmer->warm();
        next+=period;
        if (next<=now) next=now+period;
    }
}
} // namespace dt::okstream
