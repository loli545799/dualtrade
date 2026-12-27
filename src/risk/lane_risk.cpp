#include <dualtrade/runtime/workers.hpp>
#include "dualtrade/core/errors.hpp"

namespace dt {
Fixed gross(Fixed price,Fixed size,Fixed contract) {
    using U=__uint128_t;
    U value;
    constexpr U scale=U(unit)*unit;
    if (price<=0 || size<0 || contract<=0 ||
        __builtin_mul_overflow(U(price)*size,U(contract),&value) || value>U(demo_cap)*scale)
        throw ApiError("invalid reservation");
    return Fixed((value+scale-1)/scale);
}

bool ProcessRisk::take(Fixed amount,Clock::time_point now,Local* credit) {
    using namespace std::chrono;
    const auto tick=duration_cast<nanoseconds>(now.time_since_epoch()).count();
    const auto spacing=duration_cast<nanoseconds>(execution::interval).count();
    auto next=next_ns_.load(std::memory_order_relaxed);
    if (amount<=0 || amount>demo_cap || tick<next || tick>INT64_MAX-spacing) return false;
    if (!(credit ? credit->take(amount) : capital_.take(amount,execution::capital))) return false;
    if (next_ns_.compare_exchange_strong(next,tick+spacing)) return true;
    if (credit) credit->settle(amount); else capital_.settle(amount);
    return false;
}

bool RiskLane::flush() {
    while (pending_.size() && pending_.flush(queue_)) {}
    return !pending_.size();
}
bool RiskLane::admit(unsigned symbol,Fixed amount,Clock::time_point now,std::uint64_t id) {
    return admit_if(symbol,amount,id,[&]{return process_.take(amount,now,split_ ? &credit_ : nullptr);});
}
void RiskLane::settle(unsigned symbol,Fixed retained,State state,std::uint64_t id) {
    auto& slots=open_.at(symbol);
    auto slot=std::find_if(slots.begin(),slots.end(),[&](auto h){return h.amount && h.id==id;});
    if (slot==slots.end()) throw ApiError("unknown reservation");
    auto& held=slot->amount;
    if (!held || retained<0 || retained>held || !terminal(state)) throw ApiError("invalid settlement");
    RiskReport report{symbol,retained-held,state};
    if (!flush() || !queue_.try_push(report)) {
        // Capacity covers all outstanding orders. No new admissions
        // until the entire prefix is published.
        if (!pending_.stage(report)) std::terminate();
    }
    if (split_) credit_.settle(held-retained);
    else process_.capital_.settle(held-retained);
    held=0;
}

} // namespace dt
