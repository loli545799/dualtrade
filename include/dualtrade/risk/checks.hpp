#pragma once
#include <dualtrade/trading/order_state.hpp>
#include <dualtrade/execution.hpp>
#include <algorithm>

namespace dt::risk {
inline bool fresh(const Quote& q,Clock::time_point now) noexcept {
    return q.received<=now && q.received>=now-safety::stale;
}

// Partial checks for offline diagnostics. Order admission uses order_error,
// which also checks the client ID and post-only crossing. Limit checks take
// a validated order and rules, with the appropriate best price as reference.
const char* market_error(const Market&,const Order&,const Rules&,const Quote&,Clock::time_point) noexcept;
const char* limit_error(const Order&,const Rules&,Fixed reference) noexcept;
bool parent_within_limits(Fixed price,Fixed quantity,Fixed contract,Fixed reference) noexcept;

// Snapshot only the spot wallet baseline. Perpetual exposure includes the
// opening position. Neither calculation changes the accounting cost basis.
class AccountExposure {
    Fixed opening_base_{};
public:
    AccountExposure()=default;
    AccountExposure(const Market& m,Fixed opening) noexcept
        :opening_base_(m.perpetual() ? 0 : opening) {}

    // Called after validating the order and quote. An opposite-side order
    // may never fill, so it cannot offset the worst case in this direction.
    template<class Working>
    bool allows(const Order& o,const Rules& r,const Quote& q,Fixed current,
                std::span<const Working> working) const noexcept {
        using I=__int128_t;
        const I net=I(current)-opening_base_;
        I exposure=(o.side==Side::buy ? net : -net)+o.size;
        for (const auto& w:working)
            if (w.order.side==o.side) exposure+=I(w.order.size)-w.filled;
        if (exposure<=0) return true;
        I value;
        return !__builtin_mul_overflow(exposure,I(std::max(o.price,q.ask)),&value) &&
               !__builtin_mul_overflow(value,I(r.contract),&value) &&
               value<=I(execution::position_cap)*unit*unit;
    }
};
} // namespace dt::risk
