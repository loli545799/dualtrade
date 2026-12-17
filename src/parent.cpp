#include "parent.hpp"
#include <algorithm>

namespace dt::strategy {
namespace {
using I=__int128_t;
Fixed best(const ParentRequest& r,const Quote& q,bool cross=false) {
    return (r.side==Side::buy)!=cross ? q.bid : q.ask;
}
bool inside(const ParentRequest& r,Fixed px) {
    return r.side==Side::buy ? px<=r.limit : px>=r.limit;
}
}
Parent* Parents::submit(const ParentRequest& r,const Quote& q,const Rules& rules,Time now) noexcept {
    if (!r.id || find(r.id) || count_==pool_.size() || r.end<=now || r.end<=r.start ||
        r.start<Time{} || r.end-r.start>std::chrono::hours(24) ||
        (r.side!=Side::buy && r.side!=Side::sell) || rules.tick<=0 || rules.step<=0 ||
        r.quantity<=0 || r.quantity%rules.step || r.limit<=0 || r.limit%rules.tick ||
        rules.contract<=0 || q.bid<=0 || q.bid>=q.ask) return nullptr;
    auto ref=best(r,q);
    if (I(std::abs(r.limit-ref))*100>I(ref)*safety::deviation_pct) return nullptr;
    I amount;
    if (__builtin_mul_overflow(I(r.limit)*r.quantity,I(rules.contract),&amount) ||
        amount>I(safety::parent_cap)*unit*unit) return nullptr;
    if (r.algo==Algorithm::twap) {
        if (!r.slices || r.slices>safety::children || r.quantity/r.slices<rules.min_qty ||
            r.quantity/r.slices/rules.step*rules.step<rules.min_qty) return nullptr;
    } else if (r.algo!=Algorithm::iceberg || r.display<rules.min_qty || r.display%rules.step ||
               !r.ticks || I(r.display)*safety::children<r.quantity) return nullptr;
    auto& p=pool_[count_++];
    p.request=r;
    return &p;
}

Plan Twap::next(const Parent& p,Time now,const Quote& q,const Rules& rules) noexcept {
    const auto& r=p.request;
    auto index=unsigned(I((now-r.start).count())*r.slices/(r.end-r.start).count())+1;
    if (p.child) return index>p.slice ? Plan{Plan::cancel} : Plan{};
    if (index<=p.slice) return {};
    bool sweep=r.sweep && index==r.slices;
    auto px=best(r,q,sweep);
    if (!inside(r,px)) return {};
    auto target=Fixed(I(r.quantity/rules.step)*index/r.slices)*rules.step;
    if (target-p.filled<rules.min_qty) return {};
    return {Plan::place,{r.side,px,target-p.filled,sweep ? OrderType::ioc : OrderType::post_only},index};
}
Plan Iceberg::next(const Parent& p,Time,const Quote& q,const Rules& rules) noexcept {
    const auto& r=p.request;
    auto px=best(r,q);
    if (p.child)
        return std::abs(px-p.price)>=I(r.ticks)*rules.tick ? Plan{Plan::cancel} : Plan{};
    if (!inside(r,px)) return {};
    auto qty=std::min(r.display,r.quantity-p.filled);
    if (qty<rules.min_qty) return {};
    return {Plan::place,{r.side,px,qty,OrderType::post_only},0};
}
ParentEvent Parent::event(ParentKind kind) const noexcept {
    return {kind,request.id,filled,filled ? Fixed(value/filled) : 0,fee,working,phase,reason};
}
void Parent::stop(Reason why) noexcept {
    if (phase==Phase::done) return;
    if (phase!=Phase::canceling) reason=why;
    phase=child ? Phase::canceling : Phase::done;
}
Plan Parent::plan(Time now,const Quote& q,const Rules& rules,bool ready) noexcept {
    if (phase==Phase::done) return {};
    if (now>=request.end) stop(Reason::expired);
    if (phase==Phase::canceling) return {Plan::cancel};
    if (phase==Phase::done) return {};
    if (now<request.start) return {};
    if (!ready) {phase=Phase::paused; return {};}
    if (reason!=Reason::budget) phase=Phase::working;
    if (now<retry) return {};
    if (!child && children>=safety::children) {stop(Reason::failed); return {};}
    auto next=request.algo==Algorithm::twap ? Twap::next(*this,now,q,rules) : Iceberg::next(*this,now,q,rules);
    if (next.action!=Plan::place) return next;

    // One live child per parent. Keep the cumulative value in price x lots
    // until the last division, so rounding can never increase the budget.
    auto& order=next.order;
    const I available=I(safety::parent_cap)*unit*unit/rules.contract-value;
    const I maximum=std::max<I>(0,available)/order.price/rules.step*rules.step;
    if (maximum<order.size) {
        if (maximum<rules.min_qty || maximum*order.price*rules.contract<I(rules.min_notional)*unit*unit) {
            phase=Phase::paused;
            reason=Reason::budget;
            return {};
        }
        order.size=Fixed(maximum);
    }
    phase=Phase::working;
    reason=Reason::none;
    return next;
}
void Parent::placed(Id id,const Plan& p) noexcept {
    child=id;
    working=p.order.size;
    price=p.order.price;
    slice=p.slice;
    ++children;
}
bool Parent::update(Id id,const Report& previous,const Report& current) noexcept {
    if (!child || id!=child || terminal(previous.state) || current.filled<previous.filled ||
        current.filled-previous.filled>working) return false;
    auto delta=current.filled-previous.filled;
    if (delta) {
        auto d=execution_delta(previous,current);
        if (!d || (d->fee && !fee_ccy.empty() && fee_ccy!=current.fee_ccy) ||
            __builtin_add_overflow(fee,d->fee,&fee)) return false;
        if (d->fee) fee_ccy=current.fee_ccy;
        value+=d->value;
        filled+=delta;
        working-=delta;
    }
    if (terminal(current.state)) {
        child=0;
        working=0;
        if (filled==request.quantity) {reason=Reason::filled; phase=Phase::done;}
        else if (phase==Phase::canceling) phase=Phase::done;
        else if (current.state==State::rejected) {
            if (temporary(current.local_rejection)) slice=0;
            else stop(Reason::failed);
        }
    }
    return true;
}
void Parent::print(std::ostream& out,std::string_view symbol) const {
    constexpr std::string_view reasons[]={"unresolved","filled","canceled","expired","failed","budget"};
    out<<"PARENT "<<symbol<<" id="<<request.id<<" algo="<<(request.algo==Algorithm::twap ? "twap":"iceberg")
       <<" side="<<(request.side==Side::buy ? "buy":"sell")<<" quantity="<<format(request.quantity)
       <<" filled="<<format(filled)<<" avg="<<format(event(ParentKind::done).average)
       <<" fee="<<signed_format(fee)<<" fee_ccy="<<(fee_ccy.empty() ? "-" : fee_ccy.c_str())
       <<" children="<<children<<" cancels="<<cancels
       <<" working="<<format(working)<<" status="<<reasons[phase==Phase::done ? unsigned(reason) : 0]<<'\n';
}
} // namespace dt::strategy
